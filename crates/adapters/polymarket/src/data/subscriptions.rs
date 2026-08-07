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

use std::sync::Arc;

use nautilus_common::cache::InstrumentLookupError;
use nautilus_core::{AtomicMap, AtomicSet};
use nautilus_model::{
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
};
use ustr::Ustr;

pub(crate) fn resolve_token_id_from(
    instruments: &Arc<AtomicMap<InstrumentId, InstrumentAny>>,
    instrument_id: InstrumentId,
) -> anyhow::Result<String> {
    let loaded = instruments.load();
    let instrument = loaded
        .get(&instrument_id)
        .ok_or_else(|| InstrumentLookupError::not_found(instrument_id))?;
    Ok(instrument.raw_symbol().as_str().to_string())
}

// Reconciles the WS subscription for `instrument_id` with the union of caller
// intents. Holds `ws_sub_mutex` across the async WS send so concurrent
// subscribe/unsubscribe calls arrive at the WS handler in mutex-release order;
// that makes the final wire state consistent with the last writer.
#[allow(
    clippy::too_many_arguments,
    reason = "shared state comes in as Arc refs"
)]
pub(crate) async fn sync_ws_subscription_async(
    instrument_id: InstrumentId,
    token_id_str: String,
    active_quote_subs: Arc<AtomicSet<InstrumentId>>,
    active_delta_subs: Arc<AtomicSet<InstrumentId>>,
    active_trade_subs: Arc<AtomicSet<InstrumentId>>,
    ws_open_tokens: Arc<AtomicSet<Ustr>>,
    ws_sub_mutex: Arc<tokio::sync::Mutex<()>>,
    ws: crate::websocket::pool::PolymarketMarketPoolHandle,
) {
    sync_ws_subscription_with_rearm_async(
        instrument_id,
        token_id_str,
        active_quote_subs,
        active_delta_subs,
        active_trade_subs,
        ws_open_tokens,
        ws_sub_mutex,
        false,
        ws,
    )
    .await;
}

#[allow(
    clippy::too_many_arguments,
    reason = "shared state comes in as Arc refs"
)]
pub(crate) async fn sync_ws_subscription_with_rearm_async(
    instrument_id: InstrumentId,
    token_id_str: String,
    active_quote_subs: Arc<AtomicSet<InstrumentId>>,
    active_delta_subs: Arc<AtomicSet<InstrumentId>>,
    active_trade_subs: Arc<AtomicSet<InstrumentId>>,
    ws_open_tokens: Arc<AtomicSet<Ustr>>,
    ws_sub_mutex: Arc<tokio::sync::Mutex<()>>,
    rearm_live_book: bool,
    ws: crate::websocket::pool::PolymarketMarketPoolHandle,
) {
    let token_id = Ustr::from(token_id_str.as_str());
    let _guard = ws_sub_mutex.lock().await;

    let wants_subscribe = active_quote_subs.contains(&instrument_id)
        || active_delta_subs.contains(&instrument_id)
        || active_trade_subs.contains(&instrument_id);
    let mut is_open = ws_open_tokens.contains(&token_id);

    if wants_subscribe && !is_open {
        ws_open_tokens.insert(token_id);

        if let Err(e) = ws.subscribe_market(vec![token_id_str]).await {
            log::error!("Failed to subscribe to market data: {e:?}");
            // Roll back tracked WS state so a retry can take effect.
            ws_open_tokens.remove(&token_id);
        } else {
            is_open = true;
        }
    } else if !wants_subscribe && is_open {
        ws_open_tokens.remove(&token_id);

        if let Err(e) = ws.unsubscribe_market(vec![token_id_str]).await {
            log::error!("Failed to unsubscribe from market data: {e:?}");
        }
    }

    let wants_live_book =
        active_quote_subs.contains(&instrument_id) || active_delta_subs.contains(&instrument_id);
    if rearm_live_book
        && wants_live_book
        && is_open
        && let Err(e) = ws.rearm_market(vec![token_id.as_str().to_string()]).await
    {
        log::error!("Failed to rearm market data after live-book owner re-add: {e:?}");
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::websocket::{handler::HandlerCommand, pool::PolymarketMarketPoolHandle};

    type ActiveSet = Arc<AtomicSet<InstrumentId>>;
    type OpenTokens = Arc<AtomicSet<Ustr>>;
    type WsMutex = Arc<tokio::sync::Mutex<()>>;

    fn make_handle() -> (
        PolymarketMarketPoolHandle,
        tokio::sync::mpsc::UnboundedReceiver<HandlerCommand>,
    ) {
        make_handle_with_assigned(&[])
    }

    // Builds a single-shard pool handle with `assigned` tokens pre-owned, matching
    // the pool state a prior subscribe would leave. Needed for unsubscribe cases,
    // which route only for tokens the pool already owns.
    fn make_handle_with_assigned(
        assigned: &[&str],
    ) -> (
        PolymarketMarketPoolHandle,
        tokio::sync::mpsc::UnboundedReceiver<HandlerCommand>,
    ) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        (
            PolymarketMarketPoolHandle::test_single_shard(tx, assigned),
            rx,
        )
    }

    fn make_state() -> (ActiveSet, ActiveSet, ActiveSet, OpenTokens, WsMutex) {
        (
            Arc::new(AtomicSet::new()),
            Arc::new(AtomicSet::new()),
            Arc::new(AtomicSet::new()),
            Arc::new(AtomicSet::new()),
            Arc::new(tokio::sync::Mutex::new(())),
        )
    }

    fn instrument_id() -> InstrumentId {
        InstrumentId::from("0xCOND-0xTOKEN.POLYMARKET")
    }

    fn token_ustr() -> Ustr {
        Ustr::from("0xCOND-0xTOKEN")
    }

    #[rstest]
    #[tokio::test]
    async fn sync_ws_subscribes_when_intent_present_and_ws_closed() {
        let (ws, mut rx) = make_handle();
        let (quotes, deltas, trades, open, mutex) = make_state();

        let inst = instrument_id();
        quotes.insert(inst);

        sync_ws_subscription_async(
            inst,
            inst.symbol.as_str().to_string(),
            quotes.clone(),
            deltas,
            trades,
            open.clone(),
            mutex,
            ws,
        )
        .await;

        assert!(open.contains(&token_ustr()));

        match rx.try_recv().expect("expected SubscribeMarket command") {
            HandlerCommand::SubscribeMarket(ids) => {
                assert_eq!(ids, vec![inst.symbol.as_str().to_string()]);
            }
            other => panic!("unexpected command: {other:?}"),
        }
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    #[tokio::test]
    async fn sync_ws_unsubscribes_when_intent_absent_and_ws_open() {
        let (ws, mut rx) = make_handle_with_assigned(&["0xCOND-0xTOKEN"]);
        let (quotes, deltas, trades, open, mutex) = make_state();

        let inst = instrument_id();
        open.insert(token_ustr());

        sync_ws_subscription_async(
            inst,
            inst.symbol.as_str().to_string(),
            quotes,
            deltas,
            trades,
            open.clone(),
            mutex,
            ws,
        )
        .await;

        assert!(!open.contains(&token_ustr()));

        match rx.try_recv().expect("expected UnsubscribeMarket command") {
            HandlerCommand::UnsubscribeMarket(ids) => {
                assert_eq!(ids, vec![inst.symbol.as_str().to_string()]);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[rstest]
    #[case::intent_matches_open(true, true, false)]
    #[case::no_intent_not_open(false, false, false)]
    #[tokio::test]
    async fn sync_ws_no_op_when_state_already_matches(
        #[case] want: bool,
        #[case] is_open_initial: bool,
        #[case] expect_command: bool,
    ) {
        let (ws, mut rx) = make_handle();
        let (quotes, deltas, trades, open, mutex) = make_state();

        let inst = instrument_id();

        if want {
            quotes.insert(inst);
        }

        if is_open_initial {
            open.insert(token_ustr());
        }

        sync_ws_subscription_async(
            inst,
            inst.symbol.as_str().to_string(),
            quotes,
            deltas,
            trades,
            open.clone(),
            mutex,
            ws,
        )
        .await;

        assert_eq!(open.contains(&token_ustr()), is_open_initial);
        assert_eq!(rx.try_recv().is_ok(), expect_command);
    }

    #[rstest]
    #[tokio::test]
    async fn sync_ws_rolls_back_open_tokens_on_send_failure() {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        drop(rx);
        let ws = PolymarketMarketPoolHandle::test_single_shard(tx, &[]);

        let (quotes, deltas, trades, open, mutex) = make_state();

        let inst = instrument_id();
        quotes.insert(inst);

        sync_ws_subscription_async(
            inst,
            inst.symbol.as_str().to_string(),
            quotes,
            deltas,
            trades,
            open.clone(),
            mutex,
            ws,
        )
        .await;

        assert!(!open.contains(&token_ustr()));
    }

    #[rstest]
    #[case::any_kind(true, false, false)]
    #[case::another_kind(false, true, false)]
    #[case::third_kind(false, false, true)]
    #[tokio::test]
    async fn sync_ws_opens_for_any_active_kind(#[case] q: bool, #[case] d: bool, #[case] t: bool) {
        let (ws, mut rx) = make_handle();
        let (quotes, deltas, trades, open, mutex) = make_state();

        let inst = instrument_id();

        if q {
            quotes.insert(inst);
        }

        if d {
            deltas.insert(inst);
        }

        if t {
            trades.insert(inst);
        }

        sync_ws_subscription_async(
            inst,
            inst.symbol.as_str().to_string(),
            quotes,
            deltas,
            trades,
            open.clone(),
            mutex,
            ws,
        )
        .await;

        assert!(open.contains(&token_ustr()));
        assert!(matches!(
            rx.try_recv(),
            Ok(HandlerCommand::SubscribeMarket(_))
        ));
    }

    #[rstest]
    #[tokio::test]
    async fn first_live_book_owner_does_not_refresh_without_prior_recovery() {
        let (ws, mut rx) = make_handle();
        let (quotes, deltas, trades, open, mutex) = make_state();
        let inst = instrument_id();
        quotes.insert(inst);

        sync_ws_subscription_with_rearm_async(
            inst,
            inst.symbol.as_str().to_string(),
            quotes,
            deltas,
            trades,
            open,
            mutex,
            true,
            ws,
        )
        .await;

        assert!(matches!(
            rx.try_recv(),
            Ok(HandlerCommand::SubscribeMarket(ids)) if ids == [inst.symbol.as_str()]
        ));
        assert!(rx.try_recv().is_err(), "initial owner must not refresh");
    }

    #[rstest]
    #[tokio::test]
    async fn readded_live_book_owner_subscribes_then_rearms_cancelled_recovery() {
        let (ws, mut rx) = make_handle();
        let recovery = ws.book_recovery_for_test();
        let _ = recovery.begin(
            vec![token_ustr().to_string()],
            1,
            0,
            0,
            std::time::Duration::ZERO,
        );
        recovery
            .cancel_current(token_ustr().as_str(), "final live-book owner released")
            .expect("cancel prior generation");
        recovery.remember_owner_release(token_ustr().as_str());
        let (quotes, deltas, trades, open, mutex) = make_state();
        let inst = instrument_id();
        quotes.insert(inst);

        let sync = tokio::spawn(sync_ws_subscription_with_rearm_async(
            inst,
            inst.symbol.as_str().to_string(),
            quotes,
            deltas,
            trades,
            open,
            mutex,
            true,
            ws,
        ));

        assert!(matches!(
            rx.recv().await,
            Some(HandlerCommand::SubscribeMarket(ids)) if ids == [inst.symbol.as_str()]
        ));
        let Some(HandlerCommand::RefreshMarket {
            asset_ids,
            completion,
        }) = rx.recv().await
        else {
            panic!("expected rearm after subscribe reconciliation");
        };
        assert_eq!(asset_ids, [inst.symbol.as_str()]);
        completion.send(Ok(())).expect("complete rearm command");
        sync.await.unwrap();
        assert!(rx.try_recv().is_err(), "one re-add needs one wire pair");
    }

    #[rstest]
    #[tokio::test]
    async fn readded_live_book_owner_rearms_when_trade_owner_keeps_token_open() {
        let (ws, mut rx) = make_handle_with_assigned(&["0xCOND-0xTOKEN"]);
        let recovery = ws.book_recovery_for_test();
        let _ = recovery.begin(
            vec![token_ustr().to_string()],
            1,
            0,
            0,
            std::time::Duration::ZERO,
        );
        recovery
            .cancel_current(token_ustr().as_str(), "final live-book owner released")
            .expect("cancel prior generation");
        recovery.remember_owner_release(token_ustr().as_str());
        let (quotes, deltas, trades, open, mutex) = make_state();
        let inst = instrument_id();
        quotes.insert(inst);
        trades.insert(inst);
        open.insert(token_ustr());

        let sync = tokio::spawn(sync_ws_subscription_with_rearm_async(
            inst,
            inst.symbol.as_str().to_string(),
            quotes,
            deltas,
            trades,
            open,
            mutex,
            true,
            ws,
        ));

        let Some(HandlerCommand::RefreshMarket {
            asset_ids,
            completion,
        }) = rx.recv().await
        else {
            panic!("expected rearm for already-open trade token");
        };
        assert_eq!(asset_ids, [inst.symbol.as_str()]);
        completion.send(Ok(())).expect("complete rearm command");
        sync.await.unwrap();
        assert!(
            rx.try_recv().is_err(),
            "trade-owned token must not be subscribed again"
        );
    }

    #[rstest]
    #[tokio::test]
    async fn readded_live_book_owner_retry_rearms_after_failed_subscribe() {
        let (failed_tx, failed_rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        drop(failed_rx);
        let failed_ws = PolymarketMarketPoolHandle::test_single_shard(failed_tx, &[]);
        let (quotes, deltas, trades, open, mutex) = make_state();
        let inst = instrument_id();
        quotes.insert(inst);

        sync_ws_subscription_with_rearm_async(
            inst,
            inst.symbol.as_str().to_string(),
            quotes.clone(),
            deltas.clone(),
            trades.clone(),
            open.clone(),
            mutex.clone(),
            true,
            failed_ws,
        )
        .await;
        assert!(!open.contains(&token_ustr()));

        let (ws, mut rx) = make_handle_with_assigned(&[token_ustr().as_str()]);
        let recovery = ws.book_recovery_for_test();
        recovery.remember_owner_release(token_ustr().as_str());
        let retry = tokio::spawn(sync_ws_subscription_with_rearm_async(
            inst,
            inst.symbol.as_str().to_string(),
            quotes,
            deltas,
            trades,
            open.clone(),
            mutex,
            true,
            ws,
        ));

        let Some(HandlerCommand::RefreshMarket {
            asset_ids,
            completion,
        }) = rx.recv().await
        else {
            panic!("expected retry to preserve rearm eligibility");
        };
        assert_eq!(asset_ids, [inst.symbol.as_str()]);
        completion.send(Ok(())).expect("complete retry rearm");
        retry.await.unwrap();
        assert!(open.contains(&token_ustr()));
        assert!(rx.try_recv().is_err());
    }
}
