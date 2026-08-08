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

//! Provides the WebSocket client for the Polymarket CLOB API.

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
};

use nautilus_common::live::get_runtime;
use nautilus_network::{
    Message,
    mode::ConnectionMode,
    websocket::{
        AuthTracker, MessageActivityFilter, MessageHandler, SubscriptionState, TransportBackend,
        WebSocketClient, WebSocketConfig, proxy::ProxyUrl,
    },
};

use super::{
    handler::{FeedHandler, HandlerCommand, TransportIngress, decode_market_messages},
    messages::{PolymarketBookSnapshot, PolymarketWsMessage},
    recovery::LiveBookRecovery,
};
use crate::common::{
    credential::Credential,
    urls::{clob_ws_market_url, clob_ws_user_url},
};

const POLYMARKET_HEARTBEAT_SECS: u64 = 10;
const POLYMARKET_HEARTBEAT_MESSAGE: &str = "PING";
const POLYMARKET_HEARTBEAT_RESPONSE: &str = "PONG";
static NEXT_SHARD_ID: AtomicU64 = AtomicU64::new(1);

/// Polymarket WebSocket channel: market data or authenticated user data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WsChannel {
    Market,
    User,
}

// Market channel streams continuously; user channel can legitimately be quiet
// when no orders or fills exist, so give it a longer window before treating
// silence as a zombie connection.
fn idle_timeout_ms_for(channel: WsChannel) -> u64 {
    match channel {
        WsChannel::Market => 60_000,
        WsChannel::User => 300_000,
    }
}

fn polymarket_message_is_application_activity(message: &Message) -> bool {
    !matches!(
        message.as_text(),
        Some(POLYMARKET_HEARTBEAT_RESPONSE | "NO NEW ASSETS")
    )
}

fn ordered_message_handler(
    channel: WsChannel,
    ingress_ordinal: Arc<AtomicU64>,
) -> (
    MessageHandler,
    tokio::sync::mpsc::UnboundedReceiver<TransportIngress>,
) {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let handler: MessageHandler = Arc::new(move |message: Message| {
        if message.as_text() == Some(POLYMARKET_HEARTBEAT_RESPONSE) {
            return;
        }
        let legacy = match tokio_tungstenite::tungstenite::Message::try_from(message) {
            Ok(legacy) => legacy,
            Err(e) => {
                log::debug!("Dropping message that failed legacy conversion: {e}");
                return;
            }
        };

        let ingress = match (&channel, &legacy) {
            (WsChannel::Market, tokio_tungstenite::tungstenite::Message::Text(text))
                if text.as_str() != nautilus_network::RECONNECTED =>
            {
                let messages = decode_market_messages(text);
                let count = u64::try_from(messages.len()).expect("market frame exceeds u64");
                if count == 0 {
                    TransportIngress::Market(Vec::new())
                } else {
                    let previous = ingress_ordinal
                        .fetch_update(Ordering::AcqRel, Ordering::Acquire, |ordinal| {
                            ordinal.checked_add(count)
                        })
                        .expect("market ingress ordinal overflow");
                    TransportIngress::Market(
                        messages
                            .into_iter()
                            .enumerate()
                            .map(|(offset, message)| {
                                let offset =
                                    u64::try_from(offset).expect("market frame exceeds u64");
                                (previous + offset + 1, message)
                            })
                            .collect(),
                    )
                }
            }
            _ => TransportIngress::Raw(legacy),
        };
        if let Err(e) = tx.send(ingress) {
            log::debug!("Failed to send ordered message to channel: {e}");
        }
    });
    (handler, rx)
}

/// Lightweight handle for subscribing/unsubscribing to market data.
///
/// `Clone` + `Send` safe for use in spawned async tasks.
#[derive(Clone, Debug)]
pub struct WsSubscriptionHandle {
    cmd_tx: Arc<tokio::sync::RwLock<tokio::sync::mpsc::UnboundedSender<HandlerCommand>>>,
    new_market_discovery_enabled: Arc<AtomicBool>,
}

impl WsSubscriptionHandle {
    /// Sends a market subscribe command to the handler.
    pub async fn subscribe_market(&self, asset_ids: Vec<String>) -> anyhow::Result<()> {
        if asset_ids.is_empty() {
            self.new_market_discovery_enabled
                .store(true, Ordering::SeqCst);
        }
        self.cmd_tx
            .read()
            .await
            .send(HandlerCommand::SubscribeMarket(asset_ids))
            .map_err(|e| anyhow::anyhow!("Failed to send SubscribeMarket: {e}"))
    }

    /// Sends a market unsubscribe command to the handler.
    pub async fn unsubscribe_market(&self, asset_ids: Vec<String>) -> anyhow::Result<()> {
        self.cmd_tx
            .read()
            .await
            .send(HandlerCommand::UnsubscribeMarket(asset_ids))
            .map_err(|e| anyhow::anyhow!("Failed to send UnsubscribeMarket: {e}"))
    }

    /// Requests fresh snapshots without changing reconnect subscription intent.
    pub async fn refresh_market(&self, asset_ids: Vec<String>) -> anyhow::Result<()> {
        let (completion_tx, completion_rx) = tokio::sync::oneshot::channel();
        self.cmd_tx
            .read()
            .await
            .send(HandlerCommand::RefreshMarket {
                asset_ids,
                completion: completion_tx,
            })
            .map_err(|e| anyhow::anyhow!("Failed to send RefreshMarket: {e}"))?;
        completion_rx
            .await
            .map_err(|e| anyhow::anyhow!("RefreshMarket handler closed: {e}"))?
    }

    /// Injects a recovery-only REST snapshot into the handler's ordered stream.
    pub(crate) async fn recovery_snapshot(
        &self,
        snapshot: PolymarketBookSnapshot,
        key: super::recovery::LiveBookRecoveryKey,
        snapshot_ordinal: u64,
    ) -> anyhow::Result<()> {
        let (completion_tx, completion_rx) = tokio::sync::oneshot::channel();
        self.cmd_tx
            .read()
            .await
            .send(HandlerCommand::RecoverySnapshot {
                snapshot,
                key,
                snapshot_ordinal,
                completion: completion_tx,
            })
            .map_err(|e| anyhow::anyhow!("Failed to send RecoverySnapshot: {e}"))?;
        completion_rx
            .await
            .map_err(|e| anyhow::anyhow!("RecoverySnapshot handler closed: {e}"))?
    }

    // Constructs a handle around a raw command sender. Test-only: lets unit
    // tests observe the commands the handle emits without spinning up the real
    // feed handler.
    #[cfg(test)]
    pub(crate) fn from_sender(sender: tokio::sync::mpsc::UnboundedSender<HandlerCommand>) -> Self {
        Self {
            cmd_tx: Arc::new(tokio::sync::RwLock::new(sender)),
            new_market_discovery_enabled: Arc::new(AtomicBool::new(false)),
        }
    }
}

/// Provides a WebSocket client for the Polymarket CLOB API.
///
/// A single instance targets one channel (market or user). Use
/// [`PolymarketWebSocketClient::new_market`] for public market data and
/// [`PolymarketWebSocketClient::new_user`] for authenticated order/trade streams.
#[derive(Debug)]
pub struct PolymarketWebSocketClient {
    channel: WsChannel,
    url: String,
    connection_mode: Arc<AtomicU8>,
    signal: Arc<AtomicBool>,
    cmd_tx: Arc<tokio::sync::RwLock<tokio::sync::mpsc::UnboundedSender<HandlerCommand>>>,
    out_rx: Option<tokio::sync::mpsc::UnboundedReceiver<PolymarketWsMessage>>,
    credential: Option<Credential>,
    subscriptions: SubscriptionState,
    auth_tracker: AuthTracker,
    // Survives disconnect() so that connect() can replay a prior subscribe_user() call.
    // Arc<AtomicBool> allows mutation from &self in subscribe_user().
    user_subscribed: Arc<AtomicBool>,
    new_market_discovery_enabled: Arc<AtomicBool>,
    connection_epoch: Arc<AtomicU64>,
    ingress_ordinal: Arc<AtomicU64>,
    shard_id: u64,
    recovery: LiveBookRecovery,
    recovery_origin: nautilus_common::live::dst::time::Instant,
    task_handle: Option<tokio::task::JoinHandle<()>>,
    subscribe_new_markets: bool,
    transport_backend: TransportBackend,
    proxy_url: Option<ProxyUrl>,
}

impl PolymarketWebSocketClient {
    /// Creates a new market-channel client (unauthenticated).
    ///
    /// If `base_url` is `None`, the default production URL is used.
    #[must_use]
    pub fn new_market(
        base_url: Option<String>,
        subscribe_new_markets: bool,
        transport_backend: TransportBackend,
    ) -> Self {
        Self::new_market_with_proxy(base_url, subscribe_new_markets, transport_backend, None)
    }

    /// Creates a new market-channel client with an optional validated proxy URL.
    #[must_use]
    pub fn new_market_with_proxy(
        base_url: Option<String>,
        subscribe_new_markets: bool,
        transport_backend: TransportBackend,
        proxy_url: Option<ProxyUrl>,
    ) -> Self {
        let url = base_url.unwrap_or_else(|| clob_ws_market_url().to_string());
        Self::new_inner(
            WsChannel::Market,
            url,
            None,
            subscribe_new_markets,
            transport_backend,
            proxy_url,
        )
    }

    /// Creates a new user-channel client (authenticated).
    ///
    /// If `base_url` is `None`, the default production URL is used.
    #[must_use]
    pub fn new_user(
        base_url: Option<String>,
        credential: Credential,
        transport_backend: TransportBackend,
    ) -> Self {
        Self::new_user_with_proxy(base_url, credential, transport_backend, None)
    }

    /// Creates a new user-channel client with an optional validated proxy URL.
    #[must_use]
    pub fn new_user_with_proxy(
        base_url: Option<String>,
        credential: Credential,
        transport_backend: TransportBackend,
        proxy_url: Option<ProxyUrl>,
    ) -> Self {
        let url = base_url.unwrap_or_else(|| clob_ws_user_url().to_string());
        Self::new_inner(
            WsChannel::User,
            url,
            Some(credential),
            false,
            transport_backend,
            proxy_url,
        )
    }

    fn new_inner(
        channel: WsChannel,
        url: String,
        credential: Option<Credential>,
        subscribe_new_markets: bool,
        transport_backend: TransportBackend,
        proxy_url: Option<ProxyUrl>,
    ) -> Self {
        let (placeholder_tx, _) = tokio::sync::mpsc::unbounded_channel();
        Self {
            channel,
            url,
            connection_mode: Arc::new(AtomicU8::new(ConnectionMode::Closed.as_u8())),
            signal: Arc::new(AtomicBool::new(false)),
            cmd_tx: Arc::new(tokio::sync::RwLock::new(placeholder_tx)),
            out_rx: None,
            credential,
            subscriptions: SubscriptionState::new(':'),
            auth_tracker: AuthTracker::new(),
            user_subscribed: Arc::new(AtomicBool::new(false)),
            new_market_discovery_enabled: Arc::new(AtomicBool::new(false)),
            connection_epoch: Arc::new(AtomicU64::new(0)),
            ingress_ordinal: Arc::new(AtomicU64::new(0)),
            shard_id: NEXT_SHARD_ID.fetch_add(1, Ordering::Relaxed),
            recovery: LiveBookRecovery::default(),
            recovery_origin: nautilus_common::live::dst::time::Instant::now(),
            task_handle: None,
            subscribe_new_markets,
            transport_backend,
            proxy_url,
        }
    }

    pub(super) fn configure_recovery(
        &mut self,
        shard_id: u64,
        connection_epoch: Arc<AtomicU64>,
        recovery: LiveBookRecovery,
        recovery_origin: nautilus_common::live::dst::time::Instant,
    ) {
        self.shard_id = shard_id;
        self.connection_epoch = connection_epoch;
        self.recovery = recovery;
        self.recovery_origin = recovery_origin;
    }

    pub(super) fn connection_epoch_state(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.connection_epoch)
    }

    pub(super) fn ingress_ordinal_state(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.ingress_ordinal)
    }

    #[cfg(test)]
    pub(crate) fn proxy_url(&self) -> Option<&ProxyUrl> {
        self.proxy_url.as_ref()
    }

    /// Establishes the WebSocket connection and spawns the message handler.
    ///
    /// # Errors
    ///
    pub async fn connect(&mut self) -> anyhow::Result<()> {
        let mode = ConnectionMode::from_atomic(&self.connection_mode);
        if mode.is_active() || mode.is_reconnect() {
            log::warn!("Polymarket WebSocket already connected or reconnecting");
            return Ok(());
        }

        let (message_handler, raw_rx) =
            ordered_message_handler(self.channel, Arc::clone(&self.ingress_ordinal));
        let cfg = self.websocket_config();

        let activity_filter: MessageActivityFilter =
            Arc::new(polymarket_message_is_application_activity);
        let client = WebSocketClient::connect_with_activity_filter(
            cfg,
            Some(message_handler),
            None,
            None,
            vec![],
            None,
            activity_filter,
        )
        .await?;

        let (cmd_tx, cmd_rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let (out_tx, out_rx) = tokio::sync::mpsc::unbounded_channel::<PolymarketWsMessage>();

        *self.cmd_tx.write().await = cmd_tx.clone();
        self.out_rx = Some(out_rx);

        let client_mode = client.connection_mode_atomic();
        self.connection_mode = client_mode;
        let connection_epoch = self.connection_epoch.fetch_add(1, Ordering::SeqCst) + 1;

        log::debug!("Polymarket WebSocket connected: {}", self.url);

        cmd_tx
            .send(HandlerCommand::SetClient(client))
            .map_err(|e| anyhow::anyhow!("Failed to send SetClient: {e}"))?;

        // Replay retained state onto the new session. Unlike the RECONNECTED sentinel
        // path, a fresh connect() never fires resubscribe_all() inside the handler, so
        // we must queue the commands here before the handler task is even spawned.
        match self.channel {
            WsChannel::Market => {
                let topics = self.subscriptions.all_topics();
                if self.new_market_discovery_enabled.load(Ordering::SeqCst) {
                    cmd_tx
                        .send(HandlerCommand::SubscribeMarket(vec![]))
                        .map_err(|e| anyhow::anyhow!("Failed to replay discovery: {e}"))?;
                }
                if !topics.is_empty() {
                    cmd_tx
                        .send(HandlerCommand::SubscribeMarket(topics))
                        .map_err(|e| anyhow::anyhow!("Failed to replay SubscribeMarket: {e}"))?;
                }
            }
            WsChannel::User => {
                if self.user_subscribed.load(Ordering::Relaxed) {
                    log::debug!("Replaying user subscribe onto new session");
                    cmd_tx
                        .send(HandlerCommand::SubscribeUser)
                        .map_err(|e| anyhow::anyhow!("Failed to replay SubscribeUser: {e}"))?;
                }
            }
        }

        let signal = Arc::clone(&self.signal);
        let channel = self.channel;
        let credential = self.credential.clone();
        let subscriptions = self.subscriptions.clone();
        let auth_tracker = self.auth_tracker.clone();
        let user_subscribed = self.user_subscribed.load(Ordering::Relaxed);
        let subscribe_new_markets = self.subscribe_new_markets;
        let discovery_enabled = Arc::clone(&self.new_market_discovery_enabled);
        let connection_epoch_state = Arc::clone(&self.connection_epoch);
        let shard_id = self.shard_id;
        let recovery = self.recovery.clone();
        let recovery_origin = self.recovery_origin;
        let ingress_ordinal_state = Arc::clone(&self.ingress_ordinal);

        let stream_handle = get_runtime().spawn(async move {
            let mut handler = FeedHandler::new(
                signal,
                channel,
                cmd_rx,
                raw_rx,
                out_tx,
                credential,
                subscriptions,
                auth_tracker,
                user_subscribed,
                subscribe_new_markets,
                discovery_enabled,
                connection_epoch_state,
                connection_epoch,
                shard_id,
                recovery,
                recovery_origin,
                ingress_ordinal_state,
            );

            loop {
                match handler.next().await {
                    Some(PolymarketWsMessage::Reconnected) => {
                        log::info!("Polymarket WebSocket reconnected");

                        if handler.send(PolymarketWsMessage::Reconnected).is_err() {
                            if handler.is_stopped() {
                                log::debug!("Output channel closed, stopping handler");
                            } else {
                                log::error!("Output channel closed, stopping handler");
                            }
                            break;
                        }
                    }
                    Some(msg) => {
                        if handler.send(msg).is_err() {
                            if handler.is_stopped() {
                                log::debug!("Output channel closed, stopping handler");
                            } else {
                                log::error!("Output channel closed, stopping handler");
                            }
                            break;
                        }
                    }
                    None => {
                        if handler.is_stopped() {
                            log::debug!("Stop signal received, ending handler task");
                        } else {
                            log::warn!("Polymarket WebSocket stream ended unexpectedly");
                        }
                        break;
                    }
                }
            }
            log::debug!("Polymarket WebSocket handler task completed");
        });
        self.task_handle = Some(stream_handle);
        Ok(())
    }

    fn websocket_config(&self) -> WebSocketConfig {
        WebSocketConfig {
            url: self.url.clone(),
            headers: vec![],
            heartbeat: Some(POLYMARKET_HEARTBEAT_SECS),
            heartbeat_msg: Some(POLYMARKET_HEARTBEAT_MESSAGE.to_string()),
            reconnect_timeout_ms: Some(15_000),
            reconnect_delay_initial_ms: Some(250),
            reconnect_delay_max_ms: Some(5_000),
            reconnect_backoff_factor: Some(2.0),
            reconnect_jitter_ms: Some(200),
            reconnect_max_attempts: None,
            idle_timeout_ms: Some(idle_timeout_ms_for(self.channel)),
            backend: self.transport_backend,
            proxy_url: self.proxy_url.as_ref().map(|url| url.expose().to_string()),
        }
    }

    /// Force-close fallback for the sync `stop()` path.
    /// Prefer `disconnect()` for graceful shutdown.
    pub(crate) fn abort(&mut self) {
        self.signal.store(true, Ordering::Relaxed);
        self.connection_mode
            .store(ConnectionMode::Closed.as_u8(), Ordering::SeqCst);

        if let Some(handle) = self.task_handle.take() {
            handle.abort();
        }
        self.auth_tracker.invalidate();
    }

    /// Disconnects the WebSocket connection.
    pub async fn disconnect(&mut self) -> anyhow::Result<()> {
        log::debug!("Disconnecting Polymarket WebSocket");
        self.signal.store(true, Ordering::Relaxed);

        if let Err(e) = self.cmd_tx.read().await.send(HandlerCommand::Disconnect) {
            log::debug!("Failed to send disconnect (handler may already be shut down): {e}");
        }

        if let Some(handle) = self.task_handle.take() {
            let abort_handle = handle.abort_handle();
            tokio::select! {
                result = handle => {
                    match result {
                        Ok(()) => log::debug!("Handler task completed"),
                        Err(e) if e.is_cancelled() => log::debug!("Handler task was cancelled"),
                        Err(e) => log::error!("Handler task error: {e:?}"),
                    }
                }
                () = tokio::time::sleep(tokio::time::Duration::from_secs(2)) => {
                    log::warn!("Timeout waiting for handler task, aborting");
                    abort_handle.abort();
                }
            }
        }
        // Invalidate after the task has stopped so any in-flight auth_tracker.succeed()
        // calls from the handler cannot race with and survive the invalidation.
        self.auth_tracker.invalidate();
        log::debug!("Polymarket WebSocket disconnected");
        Ok(())
    }

    /// Returns `true` if the WebSocket is actively connected.
    #[must_use]
    pub fn is_active(&self) -> bool {
        ConnectionMode::from_atomic(&self.connection_mode).is_active()
    }

    /// Returns the URL this client connects to.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Returns the number of active market asset subscriptions (pending + confirmed).
    #[must_use]
    pub fn subscription_count(&self) -> usize {
        self.subscriptions.all_topics().len()
    }

    /// Clears retained subscription/auth replay state.
    ///
    /// Useful for hard resets where the caller wants reconnect to start from a
    /// clean slate rather than replaying a previous generation's topics.
    pub(crate) fn clear_reconnect_state(&self) {
        self.subscriptions.clear();
        self.user_subscribed.store(false, Ordering::Relaxed);
        self.auth_tracker.invalidate();
    }

    /// Returns `true` if the user channel has been authenticated.
    #[must_use]
    pub fn is_authenticated(&self) -> bool {
        self.auth_tracker.is_authenticated()
    }

    /// Subscribe to market data for the given asset IDs.
    ///
    /// Sends a subscribe message immediately if connected; the IDs are also
    /// retained so they are re-sent automatically on reconnect.
    ///
    /// # Errors
    ///
    /// Returns an error if called on a user-channel client (incompatible channel).
    pub async fn subscribe_market(&self, asset_ids: Vec<String>) -> anyhow::Result<()> {
        if self.channel != WsChannel::Market {
            anyhow::bail!(
                "subscribe_market() requires a market-channel client (created with new_market())"
            );
        }
        if asset_ids.is_empty() {
            self.new_market_discovery_enabled
                .store(true, Ordering::SeqCst);
        }
        self.cmd_tx
            .read()
            .await
            .send(HandlerCommand::SubscribeMarket(asset_ids))
            .map_err(|e| anyhow::anyhow!("Failed to send SubscribeMarket: {e}"))
    }

    /// Remove asset IDs from the active subscription set.
    ///
    /// The IDs are dropped from the reconnect set so they will not be
    /// re-subscribed after a reconnect. No wire message is sent.
    ///
    /// # Errors
    ///
    /// Returns an error if called on a user-channel client (incompatible channel).
    pub async fn unsubscribe_market(&self, asset_ids: Vec<String>) -> anyhow::Result<()> {
        if self.channel != WsChannel::Market {
            anyhow::bail!(
                "unsubscribe_market() requires a market-channel client (created with new_market())"
            );
        }
        self.cmd_tx
            .read()
            .await
            .send(HandlerCommand::UnsubscribeMarket(asset_ids))
            .map_err(|e| anyhow::anyhow!("Failed to send UnsubscribeMarket: {e}"))
    }

    /// Refresh assigned market assets without changing retained subscriptions.
    ///
    /// # Errors
    ///
    /// Returns an error if called on a user-channel client or command delivery fails.
    pub async fn refresh_market(&self, asset_ids: Vec<String>) -> anyhow::Result<()> {
        if self.channel != WsChannel::Market {
            anyhow::bail!(
                "refresh_market() requires a market-channel client (created with new_market())"
            );
        }
        let (completion_tx, completion_rx) = tokio::sync::oneshot::channel();
        self.cmd_tx
            .read()
            .await
            .send(HandlerCommand::RefreshMarket {
                asset_ids,
                completion: completion_tx,
            })
            .map_err(|e| anyhow::anyhow!("Failed to send RefreshMarket: {e}"))?;
        completion_rx
            .await
            .map_err(|e| anyhow::anyhow!("RefreshMarket handler closed: {e}"))?
    }

    /// Authenticate and subscribe to the user channel.
    ///
    /// # Errors
    ///
    /// Returns an error if called on a market-channel client (no credentials available).
    pub async fn subscribe_user(&self) -> anyhow::Result<()> {
        if self.channel != WsChannel::User {
            anyhow::bail!(
                "subscribe_user() requires a user-channel client (created with new_user())"
            );
        }
        self.cmd_tx
            .read()
            .await
            .send(HandlerCommand::SubscribeUser)
            .map_err(|e| anyhow::anyhow!("Failed to send SubscribeUser: {e}"))?;
        // Set only after the command is successfully enqueued so a failed send does not
        // leave user_subscribed=true and cause an unintended replay on the next connect().
        self.user_subscribed.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// Returns a cloneable subscription handle for use in spawned tasks.
    #[must_use]
    pub fn clone_subscription_handle(&self) -> WsSubscriptionHandle {
        WsSubscriptionHandle {
            cmd_tx: Arc::clone(&self.cmd_tx),
            new_market_discovery_enabled: Arc::clone(&self.new_market_discovery_enabled),
        }
    }

    /// Takes the message receiver, leaving `None` in its place.
    ///
    /// This is useful when the data client needs to spawn its own handler
    /// task that reads messages independently of the WS client.
    /// Subscription methods (`subscribe_market`, etc.) remain usable on `&self`.
    #[must_use]
    pub fn take_message_receiver(
        &mut self,
    ) -> Option<tokio::sync::mpsc::UnboundedReceiver<PolymarketWsMessage>> {
        self.out_rx.take()
    }

    /// Receives the next message from the WebSocket handler.
    ///
    /// Returns `None` when the handler has disconnected or the receiver
    /// was not yet initialized (call `connect` first).
    pub async fn next_message(&mut self) -> Option<PolymarketWsMessage> {
        if let Some(ref mut rx) = self.out_rx {
            rx.recv().await
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        net::SocketAddr,
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering},
        },
        time::Duration,
    };

    use axum::{
        Router,
        extract::ws::{Message as AxumWsMessage, WebSocket, WebSocketUpgrade},
        response::Response,
        routing::get,
    };
    use nautilus_network::{
        Message, RECONNECTED,
        websocket::{TransportBackend, WebSocketConfig, proxy::ProxyUrl},
    };
    use rstest::rstest;

    use super::{
        PolymarketWebSocketClient, WsChannel, idle_timeout_ms_for, ordered_message_handler,
        polymarket_message_is_application_activity,
    };
    use crate::websocket::{
        handler::TransportIngress,
        messages::MarketWsMessage,
        recovery::{AcceptSnapshotResult, LiveBookRecovery, MarketIngress},
    };

    async fn handle_upgrade(ws: WebSocketUpgrade) -> Response {
        ws.on_upgrade(handle_socket)
    }

    async fn handle_socket(mut socket: WebSocket) {
        let _ = socket
            .send(AxumWsMessage::Text(RECONNECTED.to_string().into()))
            .await;
    }

    async fn start_test_server() -> SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test websocket server");
        let addr = listener.local_addr().expect("test websocket address");
        let router = Router::new().route("/ws", get(handle_upgrade));

        tokio::spawn(async move {
            axum::serve(listener, router)
                .await
                .expect("test websocket server failed");
        });

        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
        addr
    }

    #[rstest]
    #[case::market(WsChannel::Market, 60_000)]
    #[case::user(WsChannel::User, 300_000)]
    fn test_idle_timeout_ms_for_channel(#[case] channel: WsChannel, #[case] expected: u64) {
        assert_eq!(idle_timeout_ms_for(channel), expected);
    }

    #[rstest]
    #[case::market(WsChannel::Market)]
    #[case::user(WsChannel::User)]
    fn websocket_config_uses_polymarket_text_heartbeat(#[case] channel: WsChannel) {
        let client = match channel {
            WsChannel::Market => PolymarketWebSocketClient::new_market(
                Some("ws://market.example/ws".to_string()),
                false,
                TransportBackend::Tungstenite,
            ),
            WsChannel::User => PolymarketWebSocketClient::new_user(
                Some("ws://user.example/ws".to_string()),
                crate::common::credential::Credential::new(
                    "fixture-key",
                    "Zml4dHVyZQ==",
                    "fixture-passphrase".to_string(),
                )
                .unwrap(),
                TransportBackend::Tungstenite,
            ),
        };

        let config = client.websocket_config();
        assert_eq!(config.heartbeat, Some(10));
        assert_eq!(config.heartbeat_msg.as_deref(), Some("PING"));
    }

    #[rstest]
    #[case::market(WsChannel::Market)]
    #[case::user(WsChannel::User)]
    fn text_pong_is_consumed_before_feed_handler(#[case] channel: WsChannel) {
        let ingress_ordinal = Arc::new(AtomicU64::new(0));
        let (handler, mut rx) = ordered_message_handler(channel, Arc::clone(&ingress_ordinal));

        handler(Message::text("PONG"));

        assert!(rx.try_recv().is_err());
        assert_eq!(ingress_ordinal.load(Ordering::Acquire), 0);
    }

    #[rstest]
    #[case::pong("PONG", false)]
    #[case::new_market_ack("NO NEW ASSETS", false)]
    #[case::market_data(r#"{"event_type":"book"}"#, true)]
    fn market_protocol_text_has_explicit_activity_semantics(
        #[case] text: &str,
        #[case] expected: bool,
    ) {
        assert_eq!(
            polymarket_message_is_application_activity(&Message::text(text)),
            expected
        );
    }

    #[tokio::test]
    async fn queued_transport_snapshot_is_fenced_before_handler_drain() {
        let ingress_ordinal = Arc::new(AtomicU64::new(0));
        let (handler, mut rx) =
            ordered_message_handler(WsChannel::Market, Arc::clone(&ingress_ordinal));
        handler(Message::text(include_str!(
            "../../test_data/ws_market_book_msg.json"
        )));

        let barrier_ordinal = ingress_ordinal.load(Ordering::Acquire);
        assert_eq!(barrier_ordinal, 1);
        let TransportIngress::Market(mut messages) = rx.recv().await.expect("queued market frame")
        else {
            panic!("expected decoded market ingress");
        };
        let (ordinal, message) = messages.pop().expect("snapshot message");
        let MarketWsMessage::Book(snapshot) = &message else {
            panic!("fixture must decode as a book snapshot");
        };
        let recovery = LiveBookRecovery::default();
        let _ = recovery.begin(
            vec![snapshot.asset_id.as_str().to_string()],
            3,
            7,
            barrier_ordinal,
            Duration::ZERO,
        );

        assert!(matches!(
            recovery.accept_snapshot(
                MarketIngress {
                    message,
                    shard_id: 7,
                    connection_epoch: 3,
                    ingress_ordinal: ordinal,
                },
                Duration::ZERO,
            ),
            AcceptSnapshotResult::Stale(_)
        ));
    }

    #[rstest]
    #[tokio::test]
    async fn connect_forwards_reconnected_message_to_receiver() {
        let addr = start_test_server().await;
        let mut client = PolymarketWebSocketClient::new_market(
            Some(format!("ws://{addr}/ws")),
            false,
            TransportBackend::default(),
        );

        client.connect().await.expect("connect websocket client");

        let message =
            tokio::time::timeout(tokio::time::Duration::from_secs(2), client.next_message())
                .await
                .expect("wait for websocket message");

        assert!(matches!(
            message,
            Some(super::super::messages::PolymarketWsMessage::Reconnected)
        ));

        client
            .disconnect()
            .await
            .expect("disconnect websocket client");
    }

    #[rstest]
    #[tokio::test]
    async fn empty_market_subscription_retains_discovery_intent() {
        let client = PolymarketWebSocketClient::new_market(
            Some("ws://127.0.0.1:1/ws".to_string()),
            false,
            TransportBackend::default(),
        );

        let result = client.subscribe_market(vec![]).await;

        assert!(
            result.is_err(),
            "disconnected command sender must stay closed"
        );
        assert!(client.new_market_discovery_enabled.load(Ordering::SeqCst));
        assert_eq!(client.subscription_count(), 0);
    }

    #[rstest]
    fn proxy_url_is_retained_for_market_and_user_clients() {
        const MARKET_PROXY: &str = "http://market-user:market-proxy-secret@127.0.0.1:18086";
        const USER_PROXY: &str = "https://user-user:user-proxy-secret@127.0.0.1:18087";
        let market = PolymarketWebSocketClient::new_market_with_proxy(
            Some("ws://market.example/ws".to_string()),
            false,
            TransportBackend::Tungstenite,
            Some(ProxyUrl::parse(MARKET_PROXY).unwrap()),
        );
        let credential = crate::common::credential::Credential::new(
            "fixture-key",
            "Zml4dHVyZQ==",
            "fixture-passphrase".to_string(),
        )
        .unwrap();
        let user = PolymarketWebSocketClient::new_user_with_proxy(
            Some("ws://user.example/ws".to_string()),
            credential,
            TransportBackend::Tungstenite,
            Some(ProxyUrl::parse(USER_PROXY).unwrap()),
        );
        let market_config = market.websocket_config();
        let user_config = user.websocket_config();
        let market_debug = format!("{market:?}");
        let user_debug = format!("{user:?}");
        let assert_common = |config: &WebSocketConfig| {
            assert_eq!(config.headers, Vec::<(String, String)>::new());
            assert_eq!(config.heartbeat, Some(super::POLYMARKET_HEARTBEAT_SECS));
            assert_eq!(
                config.heartbeat_msg.as_deref(),
                Some(super::POLYMARKET_HEARTBEAT_MESSAGE)
            );
            assert_eq!(config.reconnect_timeout_ms, Some(15_000));
            assert_eq!(config.reconnect_delay_initial_ms, Some(250));
            assert_eq!(config.reconnect_delay_max_ms, Some(5_000));
            assert_eq!(config.reconnect_backoff_factor, Some(2.0));
            assert_eq!(config.reconnect_jitter_ms, Some(200));
            assert_eq!(config.reconnect_max_attempts, None);
            assert_eq!(config.backend, TransportBackend::Tungstenite);
        };

        assert_eq!(market.proxy_url.as_ref().unwrap().expose(), MARKET_PROXY);
        assert_eq!(user.proxy_url.as_ref().unwrap().expose(), USER_PROXY);
        assert_eq!(market_config.url, "ws://market.example/ws");
        assert_eq!(user_config.url, "ws://user.example/ws");
        assert_eq!(
            market_config.idle_timeout_ms,
            Some(idle_timeout_ms_for(WsChannel::Market))
        );
        assert_eq!(
            user_config.idle_timeout_ms,
            Some(idle_timeout_ms_for(WsChannel::User))
        );
        assert_eq!(market_config.proxy_url.as_deref(), Some(MARKET_PROXY));
        assert_eq!(user_config.proxy_url.as_deref(), Some(USER_PROXY));
        assert_common(&market_config);
        assert_common(&user_config);
        assert!(!market_debug.contains("market-proxy-secret"));
        assert!(!user_debug.contains("user-proxy-secret"));
    }
}
