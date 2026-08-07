// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Integration tests for the Polymarket data client.
//!
//! Exercises selected `DataClient` subscription and request surfaces against axum mocks for the
//! Gamma, CLOB public, and Data API endpoints.

use std::{
    net::SocketAddr,
    num::NonZeroUsize,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Router,
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    response::{Json, Response},
    routing::{get, post},
};
use chrono::{Duration as ChronoDuration, Utc};
use futures_util::{SinkExt, StreamExt};
use nautilus_common::{
    clients::DataClient,
    live::runner::replace_data_event_sender,
    messages::{
        DataEvent, DataResponse,
        data::{
            BookRecoveryBatch, BookRecoveryCommit, RefreshBookSubscription, RequestBookSnapshot,
            RequestInstrument, RequestInstruments, RequestTrades, SubscribeBookDeltas,
            SubscribeBookDepth10, SubscribeInstrument, SubscribeInstrumentClose,
            SubscribeInstrumentStatus, SubscribeQuotes, SubscribeTrades, UnsubscribeBookDeltas,
            UnsubscribeInstrument, UnsubscribeQuotes,
        },
    },
    testing::wait_until_async,
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    data::Data as NautilusData, enums::BookType, identifiers::InstrumentId,
    instruments::InstrumentAny,
};
use nautilus_network::{retry::RetryConfig, websocket::TransportBackend};
use nautilus_polymarket::{
    common::consts::{POLYMARKET_CLIENT_ID, POLYMARKET_VENUE, WS_DEFAULT_SUBSCRIPTIONS},
    config::PolymarketDataClientConfig,
    data::PolymarketDataClient,
    http::{
        clob::PolymarketClobPublicClient, data_api::PolymarketDataApiHttpClient,
        gamma::PolymarketGammaHttpClient,
    },
    websocket::pool::PolymarketMarketConnectionPool,
};
use nautilus_testkit::events::{collect_data_events_until_response, drain_data_events};
use rstest::rstest;
use serde_json::Value;

const TEST_CONDITION_ID: &str =
    "0x78443f961b9a65869dcb39359de9960165c7e5cbad0904eac7f29cd77872a63b";
const TEST_TOKEN_ID_YES: &str =
    "104239898038807136052399800151408521467737075933964991162589336683346093173875";

fn data_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("test_data")
}

fn load_json(filename: &str) -> Value {
    let content = std::fs::read_to_string(data_path().join(filename))
        .unwrap_or_else(|_| panic!("failed to read {filename}"));
    serde_json::from_str(&content).expect("invalid json")
}

fn future_end_date_string() -> String {
    let future_date = (Utc::now() + ChronoDuration::days(365)).date_naive();
    format!("{}T00:00:00Z", future_date.format("%Y-%m-%d"))
}

fn set_future_end_date(value: &mut Value) {
    let end_date = future_end_date_string();
    let end_date_iso = end_date[..10].to_string();

    if let Some(root) = value.as_object_mut() {
        root.insert("endDate".to_string(), Value::String(end_date.clone()));
        root.insert("endDateIso".to_string(), Value::String(end_date_iso));

        if let Some(events) = root.get_mut("events").and_then(Value::as_array_mut) {
            for event in events {
                if let Some(event_obj) = event.as_object_mut() {
                    event_obj.insert("endDate".to_string(), Value::String(end_date.clone()));
                }
            }
        }
    }
}

fn gamma_market_request_fixture() -> Value {
    let mut value = load_json("gamma_market.json");
    set_future_end_date(&mut value);
    value
}

#[derive(Clone, Default)]
struct TestServerState {
    gamma_response: Arc<tokio::sync::Mutex<Option<Value>>>,
    gamma_request_count: Arc<AtomicUsize>,
    book_response: Arc<tokio::sync::Mutex<Option<Value>>>,
    books_response: Arc<tokio::sync::Mutex<Option<Value>>>,
    books_request_count: Arc<AtomicUsize>,
    trades_response: Arc<tokio::sync::Mutex<Option<Value>>>,
    market_payloads: Arc<tokio::sync::Mutex<Vec<Value>>>,
    market_sender: Arc<tokio::sync::Mutex<Option<tokio::sync::mpsc::UnboundedSender<Message>>>>,
}

async fn handle_gamma_markets(State(state): State<TestServerState>) -> Json<Value> {
    state.gamma_request_count.fetch_add(1, Ordering::Relaxed);
    let body = state
        .gamma_response
        .lock()
        .await
        .clone()
        .unwrap_or_else(|| serde_json::json!([]));
    Json(body)
}

async fn handle_gamma_markets_keyset(State(state): State<TestServerState>) -> Json<Value> {
    let Json(markets) = handle_gamma_markets(State(state)).await;
    Json(serde_json::json!({"markets": markets}))
}

async fn handle_book(State(state): State<TestServerState>) -> Json<Value> {
    let body = state
        .book_response
        .lock()
        .await
        .clone()
        .unwrap_or_else(|| load_json("clob_book_response.json"));
    Json(body)
}

async fn handle_books(State(state): State<TestServerState>) -> Json<Value> {
    state.books_request_count.fetch_add(1, Ordering::Relaxed);
    let body = state
        .books_response
        .lock()
        .await
        .clone()
        .unwrap_or_else(|| serde_json::json!([load_json("clob_book_response.json")]));
    Json(body)
}

async fn handle_trades(State(state): State<TestServerState>) -> Json<Value> {
    let body = state
        .trades_response
        .lock()
        .await
        .clone()
        .unwrap_or_else(|| load_json("data_api_trades_response.json"));
    Json(body)
}

async fn handle_market_upgrade(
    ws: WebSocketUpgrade,
    State(state): State<TestServerState>,
) -> Response {
    ws.on_upgrade(move |socket| handle_market_socket(socket, state))
}

async fn handle_market_socket(socket: WebSocket, state: TestServerState) {
    let (mut outgoing, mut incoming) = socket.split();
    let (sender, mut pushed) = tokio::sync::mpsc::unbounded_channel();
    *state.market_sender.lock().await = Some(sender);

    loop {
        tokio::select! {
            result = incoming.next() => {
                let Some(Ok(msg)) = result else { break };
                match msg {
                    Message::Text(text) => {
                        let Ok(payload) = serde_json::from_str::<Value>(&text) else {
                            continue;
                        };

                        if payload.get("type").and_then(Value::as_str) == Some("market")
                            || payload.get("operation").and_then(Value::as_str).is_some()
                        {
                            state.market_payloads.lock().await.push(payload);
                        }
                    }
                    Message::Close(_) => break,
                    _ => {}
                }
            }
            message = pushed.recv() => {
                let Some(message) = message else { break };
                if outgoing.send(message).await.is_err() {
                    break;
                }
            }
        }
    }
}

fn create_router(state: TestServerState) -> Router {
    Router::new()
        .route("/markets", get(handle_gamma_markets))
        .route("/markets/keyset", get(handle_gamma_markets_keyset))
        .route("/book", get(handle_book))
        .route("/books", post(handle_books))
        .route("/trades", get(handle_trades))
        .route("/ws/market", get(handle_market_upgrade))
        .with_state(state)
}

async fn start_mock_server(state: TestServerState) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind failed");
    let addr = listener.local_addr().expect("local_addr");
    let router = create_router(state);
    tokio::spawn(async move { axum::serve(listener, router).await.expect("serve failed") });
    addr
}

fn create_test_data_client(
    addr: SocketAddr,
) -> (
    PolymarketDataClient,
    tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
) {
    create_test_data_client_with_new_markets(addr, false)
}

fn create_test_data_client_with_new_markets(
    addr: SocketAddr,
    subscribe_new_markets: bool,
) -> (
    PolymarketDataClient,
    tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
) {
    create_test_data_client_with_config(addr, subscribe_new_markets, |_| {})
}

fn create_test_data_client_with_config(
    addr: SocketAddr,
    subscribe_new_markets: bool,
    configure: impl FnOnce(&mut PolymarketDataClientConfig),
) -> (
    PolymarketDataClient,
    tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
) {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    // Use replace_ rather than set_ so this test can run on a thread that
    // already had a sender installed by another test in the same harness.
    replace_data_event_sender(tx);

    let base_url = format!("http://{addr}");
    let gamma = PolymarketGammaHttpClient::new(Some(base_url.clone()), 5, RetryConfig::default())
        .expect("gamma client");
    let clob_public = PolymarketClobPublicClient::new(Some(base_url.clone()), 5).expect("clob");
    let data_api = PolymarketDataApiHttpClient::new(Some(base_url.clone()), 5).expect("data_api");
    let ws = PolymarketMarketConnectionPool::new(
        Some(format!("ws://{addr}/ws/market")),
        subscribe_new_markets,
        TransportBackend::default(),
        WS_DEFAULT_SUBSCRIPTIONS,
    );

    let mut config = PolymarketDataClientConfig {
        base_url_http: Some(base_url.clone()),
        base_url_ws: Some(format!("ws://{addr}/ws")),
        base_url_gamma: Some(base_url.clone()),
        base_url_data_api: Some(base_url),
        subscribe_new_markets,
        ..PolymarketDataClientConfig::default()
    };
    configure(&mut config);
    let client = PolymarketDataClient::new(
        *POLYMARKET_CLIENT_ID,
        config,
        gamma,
        clob_public,
        data_api,
        ws,
    );

    (client, rx)
}

async fn next_recovery_batch(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
    timeout: Duration,
) -> BookRecoveryBatch {
    tokio::time::timeout(timeout, async {
        loop {
            match rx.recv().await {
                Some(DataEvent::BookRecovery(batch)) => break batch,
                Some(_) => {}
                None => panic!("data event channel closed before recovery batch"),
            }
        }
    })
    .await
    .expect("timed out waiting for recovery batch")
}

fn acknowledge_recovery(batch: BookRecoveryBatch, instrument_id: InstrumentId) {
    batch
        .commit_ticket
        .try_claim()
        .expect("claim recovery commit ticket");
    batch
        .commit_ticket
        .complete_applied()
        .expect("complete recovery commit ticket");
    let commit = BookRecoveryCommit::Applied {
        instrument_id,
        recovery_epoch: batch.recovery_epoch,
        connection_epoch: batch.connection_epoch,
        ts_last: batch.expected_ts_last,
    };
    batch
        .completion
        .send(commit)
        .expect("recovery ACK receiver dropped");
}

fn yes_instrument_id() -> InstrumentId {
    InstrumentId::from(format!("{TEST_CONDITION_ID}-{TEST_TOKEN_ID_YES}.POLYMARKET").as_str())
}

#[derive(Clone, Copy)]
enum UnsupportedGenericSubscription {
    BookDepth10,
    InstrumentStatus,
    InstrumentClose,
}

async fn wait_for_market_payload_count(
    state: &TestServerState,
    expected: usize,
    empty_assets: bool,
    timeout: Duration,
) {
    wait_until_async(
        || {
            let state = state.clone();
            async move {
                state
                    .market_payloads
                    .lock()
                    .await
                    .iter()
                    .filter(|payload| {
                        payload
                            .get("assets_ids")
                            .and_then(Value::as_array)
                            .is_some_and(|ids| ids.is_empty() == empty_assets)
                    })
                    .count()
                    >= expected
            }
        },
        timeout,
    )
    .await;
}

async fn market_payload_count(state: &TestServerState, empty_assets: bool) -> usize {
    state
        .market_payloads
        .lock()
        .await
        .iter()
        .filter(|payload| {
            payload
                .get("assets_ids")
                .and_then(Value::as_array)
                .is_some_and(|ids| ids.is_empty() == empty_assets)
        })
        .count()
}

#[derive(Clone, Copy, Debug)]
enum LiveBookOwnerKind {
    Delta,
    Quote,
}

fn subscribe_deltas(client: &mut PolymarketDataClient, instrument_id: InstrumentId) {
    client
        .subscribe_book_deltas(SubscribeBookDeltas::new(
            instrument_id,
            BookType::L2_MBP,
            Some(*POLYMARKET_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            true,
            None,
            None,
        ))
        .expect("subscribe book deltas");
}

fn subscribe_quotes(client: &mut PolymarketDataClient, instrument_id: InstrumentId) {
    client
        .subscribe_quotes(SubscribeQuotes::new(
            instrument_id,
            Some(*POLYMARKET_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .expect("subscribe quotes");
}

fn unsubscribe_deltas(client: &mut PolymarketDataClient, instrument_id: InstrumentId) {
    client
        .unsubscribe_book_deltas(&UnsubscribeBookDeltas::new(
            instrument_id,
            Some(*POLYMARKET_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .expect("unsubscribe book deltas");
}

fn unsubscribe_quotes(client: &mut PolymarketDataClient, instrument_id: InstrumentId) {
    client
        .unsubscribe_quotes(&UnsubscribeQuotes::new(
            instrument_id,
            Some(*POLYMARKET_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .expect("unsubscribe quotes");
}

fn refresh_deltas(client: &mut PolymarketDataClient, instrument_id: InstrumentId) {
    client
        .refresh_book_subscription(RefreshBookSubscription::new(
            instrument_id,
            Some(*POLYMARKET_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .expect("refresh book subscription");
}

async fn prime_instrument(
    client: &PolymarketDataClient,
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
    instrument_id: InstrumentId,
) {
    let request_id = UUID4::new();
    client
        .request_instrument(RequestInstrument::new(
            instrument_id,
            None,
            None,
            Some(*POLYMARKET_CLIENT_ID),
            request_id,
            UnixNanos::default(),
            None,
        ))
        .expect("prime instrument cache");
    let _ = collect_data_events_until_response(rx, request_id, Duration::from_secs(5)).await;
}

async fn push_market_message(state: &TestServerState, mut message: Value, timestamp: &str) {
    match message.get("event_type").and_then(Value::as_str) {
        Some("book") => {
            message["asset_id"] = Value::String(TEST_TOKEN_ID_YES.to_string());
            message["market"] = Value::String(TEST_CONDITION_ID.to_string());
        }
        Some("price_change") => {
            message["market"] = Value::String(TEST_CONDITION_ID.to_string());
            message["price_changes"][0]["asset_id"] = Value::String(TEST_TOKEN_ID_YES.to_string());
        }
        other => panic!("unsupported market fixture type: {other:?}"),
    }
    message["timestamp"] = Value::String(timestamp.to_string());
    state
        .market_sender
        .lock()
        .await
        .clone()
        .expect("active market connection sender")
        .send(Message::Text(
            serde_json::json!([message]).to_string().into(),
        ))
        .expect("push market message");
}

async fn next_live_book_event_at(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
    instrument_id: InstrumentId,
    owner: LiveBookOwnerKind,
    timestamp_ms: u64,
    stage: &str,
) {
    let expected = UnixNanos::from(timestamp_ms * 1_000_000);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let Some(event) = rx.recv().await else {
                panic!("data event channel closed before live-book event");
            };
            let observed = match (owner, event) {
                (LiveBookOwnerKind::Delta, DataEvent::Data(NautilusData::Deltas(deltas))) => {
                    (deltas.instrument_id == instrument_id).then_some(deltas.ts_event)
                }
                (LiveBookOwnerKind::Quote, DataEvent::Data(NautilusData::Quote(quote))) => {
                    (quote.instrument_id == instrument_id).then_some(quote.ts_event)
                }
                _ => None,
            };
            if let Some(observed) = observed {
                assert_eq!(
                    observed, expected,
                    "unexpected live-book generation emitted at {stage}"
                );
                break;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for live-book event at {stage}"));
}

#[rstest]
#[tokio::test]
async fn test_request_instrument_fetches_fresh_definition() {
    let state = TestServerState::default();
    *state.gamma_response.lock().await = Some(serde_json::json!([gamma_market_request_fixture()]));
    let addr = start_mock_server(state.clone()).await;
    let (client, mut rx) = create_test_data_client(addr);

    let request_id = UUID4::new();
    let request = RequestInstrument::new(
        yes_instrument_id(),
        None,
        None,
        Some(*POLYMARKET_CLIENT_ID),
        request_id,
        nautilus_core::UnixNanos::default(),
        None,
    );
    client
        .request_instrument(request)
        .expect("request_instrument");

    let events =
        collect_data_events_until_response(&mut rx, request_id, Duration::from_secs(5)).await;

    let publish_count = events
        .iter()
        .filter(|e| matches!(e, DataEvent::Instrument(_)))
        .count();
    assert_eq!(
        publish_count, 1,
        "request_instrument must publish exactly one DataEvent::Instrument; events were: {events:?}"
    );

    let response_count = events
        .iter()
        .filter(|e| matches!(e, DataEvent::Response(DataResponse::Instrument(_))))
        .count();
    assert_eq!(
        response_count, 1,
        "request_instrument must also send a DataResponse::Instrument; events were: {events:?}"
    );

    let expected_description = "Fresh Gamma instrument definition";
    let mut updated_market = gamma_market_request_fixture();
    updated_market["question"] = Value::String(expected_description.to_string());
    *state.gamma_response.lock().await = Some(serde_json::json!([updated_market]));
    let second_request_id = UUID4::new();
    client
        .request_instrument(RequestInstrument::new(
            yes_instrument_id(),
            None,
            None,
            Some(*POLYMARKET_CLIENT_ID),
            second_request_id,
            UnixNanos::default(),
            None,
        ))
        .expect("second request_instrument");

    let second_events = [
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("second instrument event timeout")
            .expect("second instrument event"),
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("second instrument response timeout")
            .expect("second instrument response"),
    ];
    assert_eq!(state.gamma_request_count.load(Ordering::Relaxed), 2);
    let response = second_events
        .iter()
        .find_map(|event| match event {
            DataEvent::Response(DataResponse::Instrument(response)) => Some(response),
            _ => None,
        })
        .expect("second instrument response");
    assert_eq!(response.correlation_id, second_request_id);
    assert_eq!(response.client_id, *POLYMARKET_CLIENT_ID);
    assert_eq!(response.instrument_id, yes_instrument_id());
    match &response.data {
        InstrumentAny::BinaryOption(instrument) => {
            assert_eq!(instrument.description, Some(expected_description.into()));
        }
        other => panic!("expected BinaryOption response, received {other:?}"),
    }
}

#[rstest]
#[tokio::test]
async fn test_subscribe_instrument_does_not_replay_cached_definition() {
    let state = TestServerState::default();
    *state.gamma_response.lock().await = Some(serde_json::json!([gamma_market_request_fixture()]));
    let addr = start_mock_server(state).await;
    let (mut client, mut rx) = create_test_data_client(addr);
    let instrument_id = yes_instrument_id();

    let request_id = UUID4::new();
    client
        .request_instrument(RequestInstrument::new(
            instrument_id,
            None,
            None,
            Some(*POLYMARKET_CLIENT_ID),
            request_id,
            UnixNanos::default(),
            None,
        ))
        .expect("prime cache");
    let prime_events =
        collect_data_events_until_response(&mut rx, request_id, Duration::from_secs(5)).await;
    assert_eq!(
        prime_events
            .iter()
            .filter(|event| matches!(event, DataEvent::Instrument(_)))
            .count(),
        1,
    );

    client
        .subscribe_instrument(SubscribeInstrument::new(
            instrument_id,
            Some(*POLYMARKET_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .expect("subscribe instrument");

    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));

    client
        .unsubscribe_instrument(&UnsubscribeInstrument::new(
            instrument_id,
            Some(*POLYMARKET_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .expect("unsubscribe instrument");
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
}

#[rstest]
#[case::book_depth10(
    UnsupportedGenericSubscription::BookDepth10,
    "Polymarket does not support OrderBookDepth10 subscriptions; use managed L2_MBP order book deltas"
)]
#[case::instrument_status(
    UnsupportedGenericSubscription::InstrumentStatus,
    "Polymarket does not support generic instrument status subscriptions; resolution status is owned by position tracking"
)]
#[case::instrument_close(
    UnsupportedGenericSubscription::InstrumentClose,
    "Polymarket does not support generic instrument close subscriptions; resolution close is owned by position tracking"
)]
#[tokio::test]
async fn test_unsupported_generic_subscription_returns_exact_reason(
    #[case] subscription: UnsupportedGenericSubscription,
    #[case] expected: &str,
) {
    let state = TestServerState::default();
    let addr = start_mock_server(state).await;
    let (mut client, _rx) = create_test_data_client(addr);
    let instrument_id = yes_instrument_id();

    let result = match subscription {
        UnsupportedGenericSubscription::BookDepth10 => {
            client.subscribe_book_depth10(SubscribeBookDepth10::new(
                instrument_id,
                BookType::L2_MBP,
                Some(*POLYMARKET_CLIENT_ID),
                None,
                UUID4::new(),
                UnixNanos::default(),
                NonZeroUsize::new(10),
                true,
                None,
                None,
            ))
        }
        UnsupportedGenericSubscription::InstrumentStatus => {
            client.subscribe_instrument_status(SubscribeInstrumentStatus::new(
                instrument_id,
                Some(*POLYMARKET_CLIENT_ID),
                None,
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ))
        }
        UnsupportedGenericSubscription::InstrumentClose => {
            client.subscribe_instrument_close(SubscribeInstrumentClose::new(
                instrument_id,
                Some(*POLYMARKET_CLIENT_ID),
                None,
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ))
        }
    };

    let error = result.expect_err("subscription should be unsupported");
    assert_eq!(error.to_string(), expected);
}

#[rstest]
#[tokio::test]
async fn test_request_instrument_not_found_emits_no_publish() {
    let state = TestServerState::default();
    *state.gamma_response.lock().await = Some(serde_json::json!([]));
    let addr = start_mock_server(state).await;
    let (client, mut rx) = create_test_data_client(addr);

    let request = RequestInstrument::new(
        yes_instrument_id(),
        None,
        None,
        None,
        UUID4::new(),
        nautilus_core::UnixNanos::default(),
        None,
    );
    client
        .request_instrument(request)
        .expect("request_instrument");

    // A missing instrument produces no terminal response, so this is the one deliberate bounded
    // absence window in these tests.
    let events = drain_data_events(&mut rx, Duration::from_millis(500)).await;
    assert!(
        events.is_empty(),
        "missing instrument must not produce any DataEvents; events were: {events:?}",
    );
}

#[rstest]
#[tokio::test]
async fn test_request_instruments_emits_response() {
    let state = TestServerState::default();
    *state.gamma_response.lock().await = Some(serde_json::json!([gamma_market_request_fixture()]));
    let addr = start_mock_server(state.clone()).await;
    let (client, mut rx) = create_test_data_client(addr);

    let instrument_request_id = UUID4::new();
    let instrument_request = RequestInstrument::new(
        yes_instrument_id(),
        None,
        None,
        Some(*POLYMARKET_CLIENT_ID),
        instrument_request_id,
        nautilus_core::UnixNanos::default(),
        None,
    );
    client
        .request_instrument(instrument_request)
        .expect("request_instrument");
    let _ =
        collect_data_events_until_response(&mut rx, instrument_request_id, Duration::from_secs(5))
            .await;

    *state.gamma_response.lock().await = Some(serde_json::json!([]));

    let request_id = UUID4::new();
    let request = RequestInstruments::new(
        None,
        None,
        Some(*POLYMARKET_CLIENT_ID),
        None,
        request_id,
        nautilus_core::UnixNanos::default(),
        None,
    );
    client
        .request_instruments(request)
        .expect("request_instruments");

    let events =
        collect_data_events_until_response(&mut rx, request_id, Duration::from_secs(5)).await;

    let response_count = events
        .iter()
        .filter(|e| matches!(e, DataEvent::Response(DataResponse::Instruments(_))))
        .count();
    assert_eq!(
        response_count, 1,
        "request_instruments must send a DataResponse::Instruments; events were: {events:?}",
    );

    let publish_count = events
        .iter()
        .filter(|e| matches!(e, DataEvent::Instrument(_)))
        .count();
    assert_eq!(
        publish_count, 0,
        "request_instruments does not currently publish per-instrument events; \
         if it ever does, update this test deliberately",
    );

    let response = events
        .iter()
        .find_map(|event| match event {
            DataEvent::Response(DataResponse::Instruments(response)) => Some(response),
            _ => None,
        })
        .expect("instruments response");
    assert_eq!(response.correlation_id, request_id);
    assert_eq!(response.client_id, *POLYMARKET_CLIENT_ID);
    assert_eq!(response.venue, *POLYMARKET_VENUE);
    assert!(response.start.is_none());
    assert!(response.end.is_none());
    assert!(response.params.is_none());
    assert_eq!(
        response.data.len(),
        0,
        "request_instruments should return the fresh Gamma response instead of the cached instrument",
    );
}

#[rstest]
#[tokio::test]
async fn test_request_book_snapshot_returns_book_response() {
    let state = TestServerState::default();
    *state.gamma_response.lock().await = Some(serde_json::json!([gamma_market_request_fixture()]));
    let addr = start_mock_server(state).await;
    let (client, mut rx) = create_test_data_client(addr);

    let instrument_id = yes_instrument_id();

    let request_id = UUID4::new();
    let request = RequestInstrument::new(
        instrument_id,
        None,
        None,
        None,
        request_id,
        nautilus_core::UnixNanos::default(),
        None,
    );
    client.request_instrument(request).expect("prime cache");
    let _prime_events =
        collect_data_events_until_response(&mut rx, request_id, Duration::from_secs(5)).await;

    let snapshot_request_id = UUID4::new();
    let snapshot_request = RequestBookSnapshot::new(
        instrument_id,
        Some(NonZeroUsize::new(10).unwrap()),
        Some(*POLYMARKET_CLIENT_ID),
        snapshot_request_id,
        nautilus_core::UnixNanos::default(),
        None,
    );
    client
        .request_book_snapshot(snapshot_request)
        .expect("request_book_snapshot");

    let events =
        collect_data_events_until_response(&mut rx, snapshot_request_id, Duration::from_secs(5))
            .await;
    let book_response_count = events
        .iter()
        .filter(|e| matches!(e, DataEvent::Response(DataResponse::Book(_))))
        .count();
    assert_eq!(
        book_response_count, 1,
        "request_book_snapshot must send a DataResponse::Book; events were: {events:?}",
    );
}

#[rstest]
#[tokio::test]
async fn test_request_trades_returns_trades_response() {
    let other_token = "0".repeat(76);
    let trades_fixture = serde_json::json!([
        {
            "asset": TEST_TOKEN_ID_YES,
            "conditionId": TEST_CONDITION_ID,
            "side": "BUY",
            "price": 0.55,
            "size": 100.0,
            "timestamp": 1_710_000_000,
            "transactionHash": "0xabc123def456789012345678901234567890abcdef1234567890abcdef123456",
            "proxyWallet": "0x1111111111111111111111111111111111111111",
            "title": "GTA VI",
            "slug": "gta-vi"
        },
        {
            "asset": other_token,
            "conditionId": TEST_CONDITION_ID,
            "side": "SELL",
            "price": 0.45,
            "size": 50.0,
            "timestamp": 1_710_000_010,
            "transactionHash": "0xdef456789012345678901234567890abcdef1234567890abcdef123456789abc",
            "proxyWallet": "0x2222222222222222222222222222222222222222",
            "title": "GTA VI",
            "slug": "gta-vi"
        },
        {
            "asset": TEST_TOKEN_ID_YES,
            "conditionId": TEST_CONDITION_ID,
            "side": "SELL",
            "price": 0.53,
            "size": 25.0,
            "timestamp": 1_710_000_020,
            "transactionHash": "0xfeedface789012345678901234567890abcdef1234567890abcdef123456beef",
            "proxyWallet": "0x3333333333333333333333333333333333333333",
            "title": "GTA VI",
            "slug": "gta-vi"
        }
    ]);

    let state = TestServerState::default();
    *state.gamma_response.lock().await = Some(serde_json::json!([gamma_market_request_fixture()]));
    *state.trades_response.lock().await = Some(trades_fixture);
    let addr = start_mock_server(state).await;
    let (client, mut rx) = create_test_data_client(addr);

    let instrument_id = yes_instrument_id();

    let request_id = UUID4::new();
    let request = RequestInstrument::new(
        instrument_id,
        None,
        None,
        None,
        request_id,
        nautilus_core::UnixNanos::default(),
        None,
    );
    client.request_instrument(request).expect("prime cache");
    let _prime_events =
        collect_data_events_until_response(&mut rx, request_id, Duration::from_secs(5)).await;

    let trades_request_id = UUID4::new();
    let trades_request = RequestTrades::new(
        instrument_id,
        None,
        None,
        Some(NonZeroUsize::new(50).unwrap()),
        Some(*POLYMARKET_CLIENT_ID),
        trades_request_id,
        nautilus_core::UnixNanos::default(),
        None,
    );
    client
        .request_trades(trades_request)
        .expect("request_trades");

    let events =
        collect_data_events_until_response(&mut rx, trades_request_id, Duration::from_secs(5))
            .await;
    let trades_response = events
        .iter()
        .find_map(|e| match e {
            DataEvent::Response(DataResponse::Trades(r)) => Some(r),
            _ => None,
        })
        .unwrap_or_else(|| panic!("expected DataResponse::Trades; events were: {events:?}"));

    assert_eq!(
        trades_response.instrument_id, instrument_id,
        "response must carry the requested instrument_id",
    );
    assert_eq!(
        trades_response.data.len(),
        2,
        "response must contain exactly the two trades for the requested token",
    );
    let prices: Vec<f64> = trades_response
        .data
        .iter()
        .map(|t| t.price.as_f64())
        .collect();
    assert!(
        prices.contains(&0.55),
        "response missing 0.55 trade: {prices:?}"
    );
    assert!(
        prices.contains(&0.53),
        "response missing 0.53 trade: {prices:?}"
    );
    assert!(
        !prices.contains(&0.45),
        "response leaked sibling-token trade: {prices:?}",
    );
}

#[rstest]
#[tokio::test]
async fn test_request_trades_returns_empty_response_at_offset_ceiling() {
    let first_timestamp = (Utc::now() - ChronoDuration::days(100)).timestamp();
    let trades = (0..10_000)
        .map(|index| {
            serde_json::json!({
                "asset": TEST_TOKEN_ID_YES,
                "conditionId": TEST_CONDITION_ID,
                "side": "BUY",
                "price": 0.55,
                "size": 1.0,
                "timestamp": first_timestamp + index,
                "transactionHash": format!("0x{index:064x}"),
            })
        })
        .collect::<Vec<_>>();

    let state = TestServerState::default();
    *state.gamma_response.lock().await = Some(serde_json::json!([gamma_market_request_fixture()]));
    *state.trades_response.lock().await = Some(Value::Array(trades));
    let addr = start_mock_server(state).await;
    let (client, mut rx) = create_test_data_client(addr);
    let instrument_id = yes_instrument_id();

    let request_id = UUID4::new();
    client
        .request_instrument(RequestInstrument::new(
            instrument_id,
            None,
            None,
            None,
            request_id,
            UnixNanos::default(),
            None,
        ))
        .expect("prime cache");
    let _prime_events =
        collect_data_events_until_response(&mut rx, request_id, Duration::from_secs(5)).await;

    let trades_request_id = UUID4::new();
    client
        .request_trades(RequestTrades::new(
            instrument_id,
            Some(Utc::now() - ChronoDuration::days(365)),
            None,
            None,
            Some(*POLYMARKET_CLIENT_ID),
            trades_request_id,
            UnixNanos::default(),
            None,
        ))
        .expect("request_trades");

    let events =
        collect_data_events_until_response(&mut rx, trades_request_id, Duration::from_secs(5))
            .await;
    let trades_response = events.iter().find_map(|event| match event {
        DataEvent::Response(DataResponse::Trades(response)) => Some(response),
        _ => None,
    });

    assert!(trades_response.is_some());
    assert!(trades_response.unwrap().data.is_empty());
}

#[rstest]
#[tokio::test]
async fn silent_shard_uses_rest_recovery_then_accepts_websocket_snapshot_takeover() {
    let state = TestServerState::default();
    *state.gamma_response.lock().await = Some(serde_json::json!([gamma_market_request_fixture()]));

    let mut rest_snapshot = load_json("clob_book_response.json");
    rest_snapshot["asset_id"] = Value::String(TEST_TOKEN_ID_YES.to_string());
    rest_snapshot["market"] = Value::String(TEST_CONDITION_ID.to_string());
    rest_snapshot["timestamp"] = Value::String("1703875201000".to_string());
    *state.books_response.lock().await = Some(serde_json::json!([rest_snapshot]));

    let addr = start_mock_server(state.clone()).await;
    let (mut client, mut rx) = create_test_data_client_with_config(addr, false, |config| {
        config.book_recovery_snapshot_timeout_secs = 1;
        config.book_recovery_buffer_timeout_secs = 5;
        config.book_recovery_reconnect_backoff_secs = vec![1];
        config.book_recovery_rest_poll_interval_secs = 1;
        config.book_recovery_rest_poll_error_max_secs = 1;
    });
    let instrument_id = yes_instrument_id();

    let request_id = UUID4::new();
    client
        .request_instrument(RequestInstrument::new(
            instrument_id,
            None,
            None,
            Some(*POLYMARKET_CLIENT_ID),
            request_id,
            UnixNanos::default(),
            None,
        ))
        .expect("prime cache");
    let _ = collect_data_events_until_response(&mut rx, request_id, Duration::from_secs(5)).await;

    client.connect().await.expect("connect");
    client
        .subscribe_book_deltas(SubscribeBookDeltas::new(
            instrument_id,
            BookType::L2_MBP,
            Some(*POLYMARKET_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            true,
            None,
            None,
        ))
        .expect("subscribe book deltas");
    client
        .subscribe_quotes(SubscribeQuotes::new(
            instrument_id,
            Some(*POLYMARKET_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .expect("subscribe quotes for ACK observation");
    wait_for_market_payload_count(&state, 1, false, Duration::from_secs(5)).await;

    client
        .refresh_book_subscription(RefreshBookSubscription::new(
            instrument_id,
            Some(*POLYMARKET_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .expect("refresh book subscription");

    let rest_batch = next_recovery_batch(&mut rx, Duration::from_secs(10)).await;
    assert_eq!(state.books_request_count.load(Ordering::Relaxed), 1);
    acknowledge_recovery(rest_batch, instrument_id);

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match rx.recv().await {
                Some(DataEvent::Data(NautilusData::Quote(quote)))
                    if quote.instrument_id == instrument_id =>
                {
                    break;
                }
                Some(_) => {}
                None => panic!("data event channel closed before REST recovery commit"),
            }
        }
    })
    .await
    .expect("REST recovery commit was not observed");

    let mut ws_snapshot = load_json("ws_market_book_msg.json");
    ws_snapshot["asset_id"] = Value::String(TEST_TOKEN_ID_YES.to_string());
    ws_snapshot["market"] = Value::String(TEST_CONDITION_ID.to_string());
    ws_snapshot["timestamp"] = Value::String("1703875202000".to_string());
    let sender = state
        .market_sender
        .lock()
        .await
        .clone()
        .expect("active market connection sender");
    sender
        .send(Message::Text(
            serde_json::json!([ws_snapshot]).to_string().into(),
        ))
        .expect("push WebSocket takeover snapshot");

    let ws_batch = next_recovery_batch(&mut rx, Duration::from_secs(5)).await;
    assert_ne!(
        ws_batch.connection_epoch, 0,
        "takeover batch must belong to the replacement WebSocket connection"
    );
    acknowledge_recovery(ws_batch, instrument_id);

    client.disconnect().await.expect("disconnect");
}

#[rstest]
#[case::delta(LiveBookOwnerKind::Delta)]
#[case::quote(LiveBookOwnerKind::Quote)]
#[tokio::test]
async fn final_live_book_owner_readd_commits_new_snapshot_and_subsequent_delta(
    #[case] owner: LiveBookOwnerKind,
) {
    let state = TestServerState::default();
    *state.gamma_response.lock().await = Some(serde_json::json!([gamma_market_request_fixture()]));
    let addr = start_mock_server(state.clone()).await;
    let (mut client, mut rx) = create_test_data_client(addr);
    let instrument_id = yes_instrument_id();
    prime_instrument(&client, &mut rx, instrument_id).await;
    client.connect().await.expect("connect");

    subscribe_deltas(&mut client, instrument_id);
    if matches!(owner, LiveBookOwnerKind::Quote) {
        subscribe_quotes(&mut client, instrument_id);
    }
    wait_for_market_payload_count(&state, 1, false, Duration::from_secs(5)).await;

    push_market_message(
        &state,
        load_json("ws_market_book_msg.json"),
        "1703875201000",
    )
    .await;
    next_live_book_event_at(
        &mut rx,
        instrument_id,
        owner,
        1_703_875_201_000,
        "initial subscription",
    )
    .await;

    if matches!(owner, LiveBookOwnerKind::Quote) {
        unsubscribe_deltas(&mut client, instrument_id);
        unsubscribe_quotes(&mut client, instrument_id);
    } else {
        unsubscribe_deltas(&mut client, instrument_id);
    }
    wait_for_market_payload_count(&state, 2, false, Duration::from_secs(5)).await;

    match owner {
        LiveBookOwnerKind::Delta => subscribe_deltas(&mut client, instrument_id),
        LiveBookOwnerKind::Quote => subscribe_quotes(&mut client, instrument_id),
    }
    wait_for_market_payload_count(&state, 5, false, Duration::from_secs(5)).await;

    push_market_message(
        &state,
        load_json("ws_market_book_msg.json"),
        "1703875202000",
    )
    .await;
    let replacement_batch = next_recovery_batch(&mut rx, Duration::from_secs(5)).await;
    assert_eq!(replacement_batch.recovery_epoch, 1);
    acknowledge_recovery(replacement_batch, instrument_id);
    if matches!(owner, LiveBookOwnerKind::Quote) {
        next_live_book_event_at(
            &mut rx,
            instrument_id,
            owner,
            1_703_875_202_000,
            "replacement recovery",
        )
        .await;
    }

    push_market_message(
        &state,
        load_json("ws_market_price_change_msg.json"),
        "1703875203000",
    )
    .await;
    next_live_book_event_at(
        &mut rx,
        instrument_id,
        owner,
        1_703_875_203_000,
        "subsequent delta",
    )
    .await;

    client.disconnect().await.expect("disconnect");
}

#[rstest]
#[tokio::test]
async fn trade_owned_token_readd_supersedes_claimed_old_ack_and_commits_new_epoch() {
    let state = TestServerState::default();
    *state.gamma_response.lock().await = Some(serde_json::json!([gamma_market_request_fixture()]));
    let addr = start_mock_server(state.clone()).await;
    let (mut client, mut rx) = create_test_data_client(addr);
    let instrument_id = yes_instrument_id();
    prime_instrument(&client, &mut rx, instrument_id).await;
    client.connect().await.expect("connect");

    subscribe_deltas(&mut client, instrument_id);
    client
        .subscribe_trades(SubscribeTrades::new(
            instrument_id,
            Some(*POLYMARKET_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .expect("subscribe trades");
    wait_for_market_payload_count(&state, 1, false, Duration::from_secs(5)).await;

    refresh_deltas(&mut client, instrument_id);
    wait_for_market_payload_count(&state, 3, false, Duration::from_secs(5)).await;
    push_market_message(
        &state,
        load_json("ws_market_book_msg.json"),
        "1703875201000",
    )
    .await;
    let old_batch = next_recovery_batch(&mut rx, Duration::from_secs(5)).await;
    let old_epoch = old_batch.recovery_epoch;
    old_batch
        .commit_ticket
        .try_claim()
        .expect("claim old recovery before owner release");

    unsubscribe_deltas(&mut client, instrument_id);
    subscribe_deltas(&mut client, instrument_id);
    wait_for_market_payload_count(&state, 5, false, Duration::from_secs(5)).await;

    old_batch
        .commit_ticket
        .complete_applied()
        .expect("claimed old commit completes locally");
    old_batch
        .completion
        .send(BookRecoveryCommit::Applied {
            instrument_id,
            recovery_epoch: old_epoch,
            connection_epoch: old_batch.connection_epoch,
            ts_last: old_batch.expected_ts_last,
        })
        .expect("old ACK receiver remains available");

    push_market_message(
        &state,
        load_json("ws_market_book_msg.json"),
        "1703875202000",
    )
    .await;
    let replacement_batch = next_recovery_batch(&mut rx, Duration::from_secs(5)).await;
    assert!(replacement_batch.recovery_epoch > old_epoch);
    acknowledge_recovery(replacement_batch, instrument_id);

    push_market_message(
        &state,
        load_json("ws_market_price_change_msg.json"),
        "1703875203000",
    )
    .await;
    next_live_book_event_at(
        &mut rx,
        instrument_id,
        LiveBookOwnerKind::Delta,
        1_703_875_203_000,
        "subsequent delta after old ACK",
    )
    .await;

    assert_eq!(market_payload_count(&state, false).await, 5);
    client.disconnect().await.expect("disconnect");
}

#[rstest]
#[tokio::test]
async fn test_reset_reconnect_does_not_replay_stale_market_subscriptions() {
    let state = TestServerState::default();
    *state.gamma_response.lock().await = Some(serde_json::json!([gamma_market_request_fixture()]));
    let addr = start_mock_server(state.clone()).await;
    let (mut client, mut rx) = create_test_data_client_with_new_markets(addr, true);
    let instrument_id = yes_instrument_id();

    let prime_1_request_id = UUID4::new();
    let prime_1 = RequestInstrument::new(
        instrument_id,
        None,
        None,
        Some(*POLYMARKET_CLIENT_ID),
        prime_1_request_id,
        UnixNanos::default(),
        None,
    );
    client.request_instrument(prime_1).expect("prime cache #1");
    let _ = collect_data_events_until_response(&mut rx, prime_1_request_id, Duration::from_secs(5))
        .await;

    client.connect().await.expect("connect #1");

    let sub_1 = SubscribeQuotes::new(
        instrument_id,
        Some(*POLYMARKET_CLIENT_ID),
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    );
    client.subscribe_quotes(sub_1).expect("subscribe quotes #1");

    wait_for_market_payload_count(&state, 1, false, Duration::from_secs(5)).await;

    client.reset().expect("reset");
    client.connect().await.expect("connect #2");

    wait_for_market_payload_count(&state, 2, true, Duration::from_secs(5)).await;
    let replay_count = market_payload_count(&state, false).await;
    assert_eq!(
        replay_count, 1,
        "reset + reconnect must not replay stale market subscriptions, saw {replay_count} payload(s)",
    );

    let prime_2_request_id = UUID4::new();
    let prime_2 = RequestInstrument::new(
        instrument_id,
        None,
        None,
        Some(*POLYMARKET_CLIENT_ID),
        prime_2_request_id,
        UnixNanos::default(),
        None,
    );
    client.request_instrument(prime_2).expect("prime cache #2");
    let _ = collect_data_events_until_response(&mut rx, prime_2_request_id, Duration::from_secs(5))
        .await;

    let sub_2 = SubscribeQuotes::new(
        instrument_id,
        Some(*POLYMARKET_CLIENT_ID),
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    );
    client.subscribe_quotes(sub_2).expect("subscribe quotes #2");

    wait_for_market_payload_count(&state, 2, false, Duration::from_secs(5)).await;

    client.disconnect().await.expect("disconnect");
}
