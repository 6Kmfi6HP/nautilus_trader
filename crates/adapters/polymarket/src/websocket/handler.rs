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

//! WebSocket message handler for the Polymarket CLOB API.

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

use nautilus_network::{
    RECONNECTED,
    websocket::{AuthTracker, SubscriptionState, WebSocketClient},
};
use serde_json::value::RawValue;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender}; // tokio-import-ok
use tokio_tungstenite::tungstenite::Message;

use super::{
    client::WsChannel,
    messages::{
        MarketInitialSubscribeRequest, MarketSubscribeRequest, MarketUnsubscribeRequest,
        MarketWsMessage, PolymarketBookSnapshot, PolymarketWsAuth, PolymarketWsMessage,
        UserSubscribeRequest, UserWsMessage,
    },
    recovery::{
        AcceptSnapshotResult, BufferDeltaResult, LiveBookRecovery, LiveBookRecoveryAction,
        LiveBookRecoveryFailure, MarketIngress,
    },
};
use crate::common::credential::Credential;

#[derive(Debug)]
pub(super) enum TransportIngress {
    Market(Vec<(u64, MarketWsMessage)>),
    Raw(Message),
}

pub(super) fn decode_market_messages(text: &str) -> Vec<MarketWsMessage> {
    if text == "NO NEW ASSETS" {
        return Vec::new();
    }

    if let Ok(msgs) = serde_json::from_str::<Vec<&RawValue>>(text) {
        msgs.into_iter()
            .filter_map(
                |raw| match serde_json::from_str::<MarketWsMessage>(raw.get()) {
                    Ok(msg) => Some(msg),
                    Err(e) => {
                        log::warn!("Failed to parse market WS batch element: {e}");
                        None
                    }
                },
            )
            .flat_map(FeedHandler::expand_market_message)
            .collect()
    } else if let Ok(msg) = serde_json::from_str::<MarketWsMessage>(text) {
        FeedHandler::expand_market_message(msg)
    } else {
        log::warn!("Failed to parse market WS message: {text}");
        Vec::new()
    }
}

/// Commands sent from the outer client to the inner message handler.
#[derive(Debug)]
pub enum HandlerCommand {
    /// Set the WebSocketClient for the handler to use.
    SetClient(WebSocketClient),
    /// Disconnect the WebSocket connection.
    Disconnect,
    /// Add asset IDs to the market-channel subscription set and send a subscribe message.
    SubscribeMarket(Vec<String>),
    /// Remove asset IDs from the subscription set (no wire message needed).
    UnsubscribeMarket(Vec<String>),
    /// Refresh asset snapshots without changing retained reconnect intent.
    RefreshMarket {
        asset_ids: Vec<String>,
        completion: tokio::sync::oneshot::Sender<anyhow::Result<()>>,
    },
    /// Inject a recovery-only REST snapshot into the shard's ordered ingress stream.
    RecoverySnapshot {
        snapshot: PolymarketBookSnapshot,
        completion: tokio::sync::oneshot::Sender<anyhow::Result<()>>,
    },
    /// Send the authenticated subscribe message on the user channel.
    SubscribeUser,
}

pub(super) struct FeedHandler {
    signal: Arc<AtomicBool>,
    channel: WsChannel,
    client: Option<WebSocketClient>,
    cmd_rx: UnboundedReceiver<HandlerCommand>,
    raw_rx: UnboundedReceiver<TransportIngress>,
    out_tx: UnboundedSender<PolymarketWsMessage>,
    credential: Option<Credential>,
    subscriptions: SubscriptionState,
    auth_tracker: AuthTracker,
    // True once SubscribeUser has been explicitly requested by the caller
    user_subscribed: bool,
    // True once the current market-channel session has sent its initial subscribe payload.
    market_subscription_initialized: bool,
    // Overflow buffer for batched frames, drained before reading the next raw message
    message_buffer: Vec<PolymarketWsMessage>,
    // Whether to include `custom_feature_enabled: true` in the initial subscribe
    subscribe_new_markets: bool,
    new_market_discovery_enabled: Arc<AtomicBool>,
    connection_epoch_state: Arc<AtomicU64>,
    connection_epoch: u64,
    shard_id: u64,
    awaiting_feed_resume_epoch: Option<u64>,
    recovery: LiveBookRecovery,
    recovery_origin: nautilus_common::live::dst::time::Instant,
    ingress_ordinal_state: Arc<AtomicU64>,
}

impl FeedHandler {
    #[expect(clippy::too_many_arguments)]
    pub(super) fn new(
        signal: Arc<AtomicBool>,
        channel: WsChannel,
        cmd_rx: UnboundedReceiver<HandlerCommand>,
        raw_rx: UnboundedReceiver<TransportIngress>,
        out_tx: UnboundedSender<PolymarketWsMessage>,
        credential: Option<Credential>,
        subscriptions: SubscriptionState,
        auth_tracker: AuthTracker,
        user_subscribed: bool,
        subscribe_new_markets: bool,
        new_market_discovery_enabled: Arc<AtomicBool>,
        connection_epoch_state: Arc<AtomicU64>,
        connection_epoch: u64,
        shard_id: u64,
        recovery: LiveBookRecovery,
        recovery_origin: nautilus_common::live::dst::time::Instant,
        ingress_ordinal_state: Arc<AtomicU64>,
    ) -> Self {
        Self {
            signal,
            channel,
            client: None,
            cmd_rx,
            raw_rx,
            out_tx,
            credential,
            subscriptions,
            auth_tracker,
            user_subscribed,
            market_subscription_initialized: false,
            message_buffer: Vec::new(),
            subscribe_new_markets,
            new_market_discovery_enabled,
            connection_epoch_state,
            connection_epoch,
            shard_id,
            awaiting_feed_resume_epoch: None,
            recovery,
            recovery_origin,
            ingress_ordinal_state,
        }
    }

    pub(super) fn send(&self, msg: PolymarketWsMessage) -> Result<(), String> {
        self.out_tx
            .send(msg)
            .map_err(|e| format!("Failed to send message: {e}"))
    }

    pub(super) fn is_stopped(&self) -> bool {
        self.signal.load(Ordering::Relaxed)
    }

    fn replay_epoch_is_current(&self, expected_epoch: u64) -> bool {
        expected_epoch == self.connection_epoch
            && expected_epoch == self.connection_epoch_state.load(Ordering::SeqCst)
    }

    fn recovery_now(&self) -> std::time::Duration {
        self.recovery_origin.elapsed()
    }

    fn market_ingress(&self, message: MarketWsMessage, ingress_ordinal: u64) -> MarketIngress {
        MarketIngress {
            message,
            shard_id: self.shard_id,
            connection_epoch: self.connection_epoch,
            ingress_ordinal,
        }
    }

    fn failure_from_action(action: LiveBookRecoveryAction) -> LiveBookRecoveryFailure {
        match action {
            LiveBookRecoveryAction::ReconnectShard(failure)
            | LiveBookRecoveryAction::RestFallback(failure)
            | LiveBookRecoveryAction::Quarantined(failure)
            | LiveBookRecoveryAction::Cancelled(failure) => failure,
        }
    }

    fn route_market_ingress(&self, ingress: MarketIngress) -> Option<PolymarketWsMessage> {
        match ingress.message {
            MarketWsMessage::PriceChange(_) => {
                match self.recovery.buffer_delta_at(ingress, self.recovery_now()) {
                    BufferDeltaResult::Unmanaged(ingress) => {
                        Some(PolymarketWsMessage::Market(ingress))
                    }
                    BufferDeltaResult::Buffered => None,
                    BufferDeltaResult::Rejected(action) => {
                        Some(PolymarketWsMessage::BookRecoveryFailed(vec![
                            Self::failure_from_action(action),
                        ]))
                    }
                    BufferDeltaResult::Stale(failure) => {
                        log::debug!(
                            "Dropping stale recovery delta asset_id={} shard_id={} connection_epoch={}: {}",
                            failure.key.asset_id,
                            failure.key.shard_id,
                            failure.key.connection_epoch,
                            failure.reason,
                        );
                        None
                    }
                }
            }
            MarketWsMessage::Book(_) => {
                match self.recovery.accept_snapshot(ingress, self.recovery_now()) {
                    AcceptSnapshotResult::Unmanaged(ingress) => {
                        Some(PolymarketWsMessage::Market(ingress))
                    }
                    AcceptSnapshotResult::Commit(batch) => {
                        Some(PolymarketWsMessage::BookRecoveryBatch(batch))
                    }
                    AcceptSnapshotResult::Deferred => None,
                    AcceptSnapshotResult::Rejected(action) => {
                        Some(PolymarketWsMessage::BookRecoveryFailed(vec![
                            Self::failure_from_action(action),
                        ]))
                    }
                    AcceptSnapshotResult::Stale(failure) => {
                        log::debug!(
                            "Dropping stale recovery snapshot asset_id={} shard_id={} connection_epoch={}: {}",
                            failure.key.asset_id,
                            failure.key.shard_id,
                            failure.key.connection_epoch,
                            failure.reason,
                        );
                        None
                    }
                }
            }
            message => Some(PolymarketWsMessage::Market(MarketIngress {
                message,
                shard_id: ingress.shard_id,
                connection_epoch: ingress.connection_epoch,
                ingress_ordinal: ingress.ingress_ordinal,
            })),
        }
    }

    fn expand_market_message(message: MarketWsMessage) -> Vec<MarketWsMessage> {
        let MarketWsMessage::PriceChange(quotes) = message else {
            return vec![message];
        };
        quotes
            .price_changes
            .into_iter()
            .map(|change| {
                MarketWsMessage::PriceChange(super::messages::PolymarketQuotes {
                    market: quotes.market,
                    price_changes: vec![change],
                    timestamp: quotes.timestamp.clone(),
                })
            })
            .collect()
    }

    fn retry_recovery_keys(
        &self,
        keys: &[super::recovery::LiveBookRecoveryKey],
        reason: &str,
    ) -> Vec<LiveBookRecoveryFailure> {
        keys.iter()
            .filter_map(|key| self.recovery.retry(key, reason, self.recovery_now()))
            .map(Self::failure_from_action)
            .collect()
    }

    async fn send_subscribe_market(
        &mut self,
        asset_ids: &[String],
        expected_epoch: Option<u64>,
    ) -> bool {
        if expected_epoch.is_some_and(|epoch| !self.replay_epoch_is_current(epoch)) {
            let active_epoch = self.connection_epoch_state.load(Ordering::SeqCst);
            log::warn!(
                "replay_rejected shard_id={} channel={:?} expected_connection_epoch={:?} handler_connection_epoch={} active_connection_epoch={}",
                self.shard_id,
                self.channel,
                expected_epoch,
                self.connection_epoch,
                active_epoch,
            );
            return false;
        }
        let Some(ref client) = self.client else {
            log::warn!("No client available for market subscribe");
            return false;
        };

        if asset_ids.is_empty() {
            self.new_market_discovery_enabled
                .store(true, Ordering::SeqCst);
        }

        for id in asset_ids {
            self.subscriptions.mark_subscribe(id);
        }

        let payload = if self.market_subscription_initialized {
            serde_json::to_string(&MarketSubscribeRequest {
                assets_ids: asset_ids.to_vec(),
                operation: "subscribe",
                custom_feature_enabled: self.subscribe_new_markets,
            })
        } else {
            serde_json::to_string(&MarketInitialSubscribeRequest {
                assets_ids: asset_ids.to_vec(),
                msg_type: "market",
                custom_feature_enabled: self.subscribe_new_markets,
            })
        };

        match payload {
            Ok(payload) => {
                if let Err(e) = client.send_text(payload, None).await {
                    for id in asset_ids {
                        self.subscriptions.mark_failure(id);
                    }
                    log::error!("Failed to send market subscribe: {e}");
                    return false;
                } else {
                    self.market_subscription_initialized = true;
                    // Polymarket has no server ACK, treat successful send as confirmation
                    for id in asset_ids {
                        self.subscriptions.confirm_subscribe(id);
                    }
                    return true;
                }
            }
            Err(e) => {
                for id in asset_ids {
                    self.subscriptions.mark_failure(id);
                }
                log::error!("Failed to serialize market subscribe request: {e}");
            }
        }
        false
    }

    async fn send_unsubscribe_market(&self, asset_ids: &[String]) -> bool {
        let Some(ref client) = self.client else {
            log::warn!("No client available for market unsubscribe");
            return false;
        };

        let req = MarketUnsubscribeRequest {
            assets_ids: asset_ids.to_vec(),
            operation: "unsubscribe",
        };

        match serde_json::to_string(&req) {
            Ok(payload) => {
                if let Err(e) = client.send_text(payload, None).await {
                    log::error!("Failed to send market unsubscribe: {e}");
                    return false;
                }
            }
            Err(e) => {
                log::error!("Failed to serialize market unsubscribe request: {e}");
                return false;
            }
        }
        true
    }

    async fn send_subscribe_user(&self) {
        let Some(ref client) = self.client else {
            log::warn!("No client available for user subscribe");
            return;
        };
        let Some(cred) = &self.credential else {
            log::error!("User channel subscribe requires credential");
            return;
        };

        let req = UserSubscribeRequest {
            auth: PolymarketWsAuth {
                api_key: cred.api_key().to_string(),
                secret: cred.api_secret(),
                passphrase: cred.passphrase().to_string(),
            },
            markets: vec![],
            assets_ids: vec![],
            msg_type: "user",
        };

        // Begin auth tracking; discard receiver, state is queried via is_authenticated()
        drop(self.auth_tracker.begin());

        match serde_json::to_string(&req) {
            Ok(payload) => {
                // auth_tracker.succeed() is NOT called here; sending the request only
                // confirms delivery to the server, not that the credentials were accepted.
                // succeed() is called in next() when the server actually sends user-channel
                // data, which is the real confirmation that authentication worked.
                if let Err(e) = client.send_text(payload, None).await {
                    self.auth_tracker.fail(e.to_string());
                    log::error!("Failed to send user subscribe: {e}");
                }
            }
            Err(e) => {
                self.auth_tracker.fail(format!("Serialize error: {e}"));
                log::error!("Failed to serialize user subscribe request: {e}");
            }
        }
    }

    async fn resubscribe_all(&mut self) {
        match self.channel {
            WsChannel::Market => {
                let ids = self.subscriptions.all_topics();
                let discovery_enabled = self.new_market_discovery_enabled.load(Ordering::SeqCst);
                let mut replay_frame_count = 0;
                if discovery_enabled
                    && self
                        .send_subscribe_market(&[], Some(self.connection_epoch))
                        .await
                {
                    replay_frame_count += 1;
                }
                if !ids.is_empty()
                    && self
                        .send_subscribe_market(&ids, Some(self.connection_epoch))
                        .await
                {
                    replay_frame_count += 1;
                }
                self.awaiting_feed_resume_epoch =
                    (replay_frame_count > 0).then_some(self.connection_epoch);
                log::info!(
                    "replay_sent shard_id={} channel={:?} connection_epoch={} desired_asset_count={} discovery_enabled={} replay_frame_count={}",
                    self.shard_id,
                    self.channel,
                    self.connection_epoch,
                    ids.len(),
                    discovery_enabled,
                    replay_frame_count,
                );
            }
            WsChannel::User => {
                if self.user_subscribed {
                    log::info!("Re-authenticating user channel after reconnect");
                    self.send_subscribe_user().await;
                }
            }
        }
    }

    fn parse_messages(&self, text: &str) -> Vec<PolymarketWsMessage> {
        // When `subscribe_new_markets` is enabled, Polymarket's WSS periodically
        // sends the plain-text string "NO NEW ASSETS" as a heartbeat/ack.
        if text == "NO NEW ASSETS" {
            return vec![];
        }

        match self.channel {
            WsChannel::Market => decode_market_messages(text)
                .into_iter()
                .enumerate()
                .filter_map(|(offset, message)| {
                    let ordinal = u64::try_from(offset)
                        .expect("market message count exceeds u64")
                        .saturating_add(1);
                    let ingress = self.market_ingress(message, ordinal);
                    self.route_market_ingress(ingress)
                })
                .collect(),
            WsChannel::User => {
                if let Ok(msgs) = serde_json::from_str::<Vec<UserWsMessage>>(text) {
                    msgs.into_iter().map(PolymarketWsMessage::User).collect()
                } else if let Ok(msg) = serde_json::from_str::<UserWsMessage>(text) {
                    vec![PolymarketWsMessage::User(msg)]
                } else {
                    log::warn!("Failed to parse user WS message: {text}");
                    vec![]
                }
            }
        }
    }

    pub(super) async fn next(&mut self) -> Option<PolymarketWsMessage> {
        if !self.message_buffer.is_empty() {
            return Some(self.message_buffer.remove(0));
        }

        loop {
            tokio::select! {
                Some(cmd) = self.cmd_rx.recv() => {
                    match cmd {
                        HandlerCommand::SetClient(client) => {
                            log::debug!("Setting WebSocket client in handler");
                            self.client = Some(client);
                        }
                        HandlerCommand::Disconnect => {
                            log::debug!("Handler received disconnect command");

                            if let Some(ref client) = self.client {
                                client.disconnect().await;
                            }
                            self.signal.store(true, Ordering::SeqCst);
                            return None;
                        }
                        HandlerCommand::SubscribeMarket(ids) => {
                            self.send_subscribe_market(&ids, None).await;
                        }
                        HandlerCommand::UnsubscribeMarket(ids) => {
                            for id in &ids {
                                self.subscriptions.mark_unsubscribe(id);
                            }
                            let _ = self.send_unsubscribe_market(&ids).await;
                            for id in &ids {
                                self.subscriptions.confirm_unsubscribe(id);
                            }
                        }
                        HandlerCommand::RefreshMarket {
                            asset_ids: ids,
                            completion,
                        } => {
                            let keys = self.recovery.begin(
                                ids,
                                self.connection_epoch,
                                self.shard_id,
                                self.ingress_ordinal_state.load(Ordering::Acquire),
                                self.recovery_now(),
                            );
                            if keys.is_empty() {
                                let _ = completion.send(Ok(()));
                                continue;
                            }
                            for key in &keys {
                                log::info!(
                                    "book_recovery_request_accepted asset_id={} recovery_epoch={} connection_epoch={} shard_id={} source=websocket ordinal={} elapsed_ms=0",
                                    key.asset_id,
                                    key.recovery_epoch,
                                    key.connection_epoch,
                                    key.shard_id,
                                    key.barrier_ordinal,
                                );
                            }
                            let ids = keys
                                .iter()
                                .map(|key| key.asset_id.as_str().to_string())
                                .collect::<Vec<_>>();
                            let retained_count = self.subscriptions.all_topics().len();
                            if self
                                .send(PolymarketWsMessage::BookRecoveryStarted(keys.clone()))
                                .is_err()
                            {
                                self.retry_recovery_keys(
                                    &keys,
                                    "Failed to publish recovery barrier",
                                );
                                log::error!(
                                    "refresh_failed shard_id={} channel={:?} connection_epoch={} asset_count={} retained_desired_count={} stage=barrier",
                                    self.shard_id,
                                    self.channel,
                                    self.connection_epoch,
                                    ids.len(),
                                    retained_count,
                                );
                                let _ = completion.send(Err(anyhow::anyhow!(
                                    "Failed to publish refresh barrier"
                                )));
                                continue;
                            }
                            if self.market_subscription_initialized
                                && !self.send_unsubscribe_market(&ids).await
                            {
                                let failures = self.retry_recovery_keys(
                                    &keys,
                                    "Failed to send market recovery unsubscribe",
                                );
                                if !failures.is_empty() {
                                    let _ = self.send(PolymarketWsMessage::BookRecoveryFailed(
                                        failures,
                                    ));
                                }
                                log::error!(
                                    "refresh_failed shard_id={} channel={:?} connection_epoch={} asset_count={} retained_desired_count={} stage=unsubscribe",
                                    self.shard_id,
                                    self.channel,
                                    self.connection_epoch,
                                    ids.len(),
                                    retained_count,
                                );
                                let _ = completion.send(Err(anyhow::anyhow!(
                                    "Failed to send market refresh unsubscribe"
                                )));
                                continue;
                            }
                            let sent = self.send_subscribe_market(&ids, None).await;
                            if sent {
                                for key in &keys {
                                    log::info!(
                                        "book_recovery_wire_sent asset_id={} recovery_epoch={} connection_epoch={} shard_id={} source=websocket ordinal={} retained_desired_count={}",
                                        key.asset_id,
                                        key.recovery_epoch,
                                        key.connection_epoch,
                                        key.shard_id,
                                        key.barrier_ordinal,
                                        retained_count,
                                    );
                                }
                                let _ = completion.send(Ok(()));
                            } else {
                                let failures = self.retry_recovery_keys(
                                    &keys,
                                    "Failed to send refreshed market subscription",
                                );
                                if !failures.is_empty() {
                                    let _ = self.send(PolymarketWsMessage::BookRecoveryFailed(
                                        failures,
                                    ));
                                }
                                log::error!(
                                    "refresh_failed shard_id={} channel={:?} connection_epoch={} asset_count={} retained_desired_count={}",
                                    self.shard_id,
                                    self.channel,
                                    self.connection_epoch,
                                    ids.len(),
                                    retained_count,
                                );
                                let _ = completion.send(Err(anyhow::anyhow!(
                                    "Failed to send refreshed market subscription"
                                )));
                            }
                        }
                        HandlerCommand::RecoverySnapshot {
                            snapshot,
                            completion,
                        } => {
                            let previous = self
                                .ingress_ordinal_state
                                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |ordinal| {
                                    ordinal.checked_add(1)
                                })
                                .expect("market ingress ordinal overflow");
                            let result = match self.recovery.accept_rest_snapshot_current(
                                snapshot,
                                previous + 1,
                                self.recovery_now(),
                            ) {
                                Some(batch) => self
                                    .send(PolymarketWsMessage::BookRecoveryBatch(batch))
                                    .map_err(anyhow::Error::msg),
                                None => Err(anyhow::anyhow!(
                                    "No active recovery accepts the REST snapshot"
                                )),
                            };
                            let _ = completion.send(result);
                        }
                        HandlerCommand::SubscribeUser => {
                            self.user_subscribed = true;
                            self.send_subscribe_user().await;
                        }
                    }
                }
                Some(raw) = self.raw_rx.recv() => {
                    match raw {
                        TransportIngress::Market(messages) => {
                            let msgs = messages
                                .into_iter()
                                .filter_map(|(ordinal, message)| {
                                    let ingress = self.market_ingress(message, ordinal);
                                    self.route_market_ingress(ingress)
                                })
                                .collect::<Vec<_>>();
                            if msgs.is_empty() {
                                continue;
                            }
                            if let Some(epoch) = self.awaiting_feed_resume_epoch.take() {
                                log::info!(
                                    "feed_resumed shard_id={} channel={:?} connection_epoch={}",
                                    self.shard_id,
                                    self.channel,
                                    epoch,
                                );
                            }
                            let mut iter = msgs.into_iter();
                            let first = iter.next().expect("non-empty market message batch");
                            self.message_buffer.extend(iter);
                            return Some(first);
                        }
                        TransportIngress::Raw(Message::Text(text)) => {
                            if text == RECONNECTED {
                                self.connection_epoch += 1;
                                self.connection_epoch_state
                                    .store(self.connection_epoch, Ordering::SeqCst);
                                self.market_subscription_initialized = false;
                                let barrier_ordinal =
                                    self.ingress_ordinal_state.load(Ordering::Acquire);
                                let mut keys = self.recovery.resume_after_reconnect(
                                    self.shard_id,
                                    self.connection_epoch,
                                    barrier_ordinal,
                                    self.recovery_now(),
                                );
                                keys.extend(self.recovery.begin(
                                    self.subscriptions.all_topics(),
                                    self.connection_epoch,
                                    self.shard_id,
                                    barrier_ordinal,
                                    self.recovery_now(),
                                ));
                                keys.sort_by_key(|key| key.asset_id);
                                keys.dedup_by_key(|key| key.asset_id);
                                if !keys.is_empty() {
                                    let _ = self.send(PolymarketWsMessage::BookRecoveryStarted(
                                        keys,
                                    ));
                                }
                                self.resubscribe_all().await;
                                return Some(PolymarketWsMessage::Reconnected);
                            }
                            let msgs = self.parse_messages(&text);
                            if msgs.is_empty() {
                                continue;
                            }
                            // Receiving any user-channel data confirms the server accepted the
                            // credentials; mark auth as successful on the first delivery.
                            if self.channel == WsChannel::User {
                                self.auth_tracker.succeed();
                            } else if let Some(epoch) = self.awaiting_feed_resume_epoch.take() {
                                log::info!(
                                    "feed_resumed shard_id={} channel={:?} connection_epoch={}",
                                    self.shard_id,
                                    self.channel,
                                    epoch,
                                );
                            }
                            // Buffer msgs[1..] so they are returned in order on subsequent
                            // next() calls; returning first directly preserves 0,1,2,...,n order
                            let mut iter = msgs.into_iter();
                            let first = iter.next().unwrap();
                            self.message_buffer.extend(iter);
                            return Some(first);
                        }
                        TransportIngress::Raw(Message::Ping(data)) => {
                            if let Some(ref client) = self.client
                                && let Err(e) = client.send_pong(data.to_vec()).await
                            {
                                log::warn!("Failed to send pong: {e}");
                            }
                        }
                        TransportIngress::Raw(Message::Close(_)) => {
                            log::debug!("WebSocket close frame received");
                            return None;
                        }
                        _ => {}
                    }
                }
                else => return None,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use rstest::{fixture, rstest};

    use super::*;
    use crate::common::enums::PolymarketOrderSide;

    #[fixture]
    fn market_handler() -> FeedHandler {
        let (_cmd_tx, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
        let (_raw_tx, raw_rx) = tokio::sync::mpsc::unbounded_channel();
        let (out_tx, _out_rx) = tokio::sync::mpsc::unbounded_channel();

        FeedHandler::new(
            Arc::new(AtomicBool::new(false)),
            WsChannel::Market,
            cmd_rx,
            raw_rx,
            out_tx,
            None,
            SubscriptionState::new(':'),
            AuthTracker::new(),
            false,
            false,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(1)),
            1,
            1,
            LiveBookRecovery::default(),
            nautilus_common::live::dst::time::Instant::now(),
            Arc::new(AtomicU64::new(0)),
        )
    }

    #[rstest]
    #[tokio::test]
    async fn rejects_replay_from_old_connection_epoch(mut market_handler: FeedHandler) {
        assert!(
            !market_handler
                .send_subscribe_market(&["asset-1".to_string()], Some(0))
                .await
        );
        assert!(market_handler.subscriptions.all_topics().is_empty());
    }

    #[rstest]
    #[tokio::test]
    async fn rejects_replay_when_shared_connection_epoch_has_advanced(market_handler: FeedHandler) {
        market_handler
            .connection_epoch_state
            .store(2, Ordering::SeqCst);

        assert!(!market_handler.replay_epoch_is_current(1));
        assert!(market_handler.subscriptions.all_topics().is_empty());
    }

    #[rstest]
    fn test_parse_market_batch_skips_unknown_event(market_handler: FeedHandler) {
        let messages = market_handler.parse_messages(include_str!(
            "../../test_data/ws_market_mixed_known_unknown.json"
        ));

        assert_eq!(messages.len(), 2);

        let PolymarketWsMessage::Market(MarketIngress {
            message: MarketWsMessage::PriceChange(quotes),
            ..
        }) = &messages[0]
        else {
            panic!("Expected first message to be a price change");
        };
        assert_eq!(
            quotes.market.as_str(),
            "0x1111111111111111111111111111111111111111111111111111111111111111"
        );
        assert_eq!(quotes.timestamp, "1700000000001");
        assert_eq!(quotes.price_changes.len(), 1);

        let quote = &quotes.price_changes[0];
        assert_eq!(quote.asset_id.as_str(), "101");
        assert_eq!(quote.price, "0.37");
        assert_eq!(quote.side, PolymarketOrderSide::Buy);
        assert_eq!(quote.size, "12.5");
        assert_eq!(quote.hash, "price-change-hash");
        assert_eq!(quote.best_bid.as_deref(), Some("0.36"));
        assert_eq!(quote.best_ask.as_deref(), Some("0.38"));

        let PolymarketWsMessage::Market(MarketIngress {
            message: MarketWsMessage::LastTradePrice(trade),
            ..
        }) = &messages[1]
        else {
            panic!("Expected second message to be a last trade price");
        };
        assert_eq!(
            trade.market.as_str(),
            "0x2222222222222222222222222222222222222222222222222222222222222222"
        );
        assert_eq!(trade.asset_id.as_str(), "202");
        assert_eq!(trade.fee_rate_bps, "17");
        assert_eq!(trade.price, "0.63");
        assert_eq!(trade.side, PolymarketOrderSide::Sell);
        assert_eq!(trade.size, "4.25");
        assert_eq!(trade.timestamp, "1700000000003");
        assert_eq!(trade.transaction_hash.as_deref(), Some("0xtrade-hash"));
    }

    #[rstest]
    fn test_parse_market_single_message(market_handler: FeedHandler) {
        let messages = market_handler.parse_messages(include_str!(
            "../../test_data/ws_market_last_trade_msg.json"
        ));

        assert_eq!(messages.len(), 1);

        let PolymarketWsMessage::Market(MarketIngress {
            message: MarketWsMessage::LastTradePrice(trade),
            ..
        }) = &messages[0]
        else {
            panic!("Expected a last trade price");
        };
        assert_eq!(
            trade.market.as_str(),
            "0xdd22472e552920b8438158ea7238bfadfa4f736aa4cee91a6b86c39ead110917"
        );
        assert_eq!(
            trade.asset_id.as_str(),
            "71321045679252212594626385532706912750332728571942532289631379312455583992563"
        );
        assert_eq!(trade.fee_rate_bps, "0");
        assert_eq!(trade.price, "0.51");
        assert_eq!(trade.side, PolymarketOrderSide::Buy);
        assert_eq!(trade.size, "25.0");
        assert_eq!(trade.timestamp, "1703875202000");
        assert!(trade.transaction_hash.is_none());
    }
}
