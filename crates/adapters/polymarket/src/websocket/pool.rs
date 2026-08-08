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

//! Market-channel WebSocket connection pool for the Polymarket CLOB API.
//!
//! [`PolymarketWebSocketClient`] stays a single-channel, single-connection
//! primitive. This pool owns a set of market-channel connections (shards) and
//! spreads unique asset subscriptions across them so no single connection carries
//! more than `ws_max_subscriptions` assets. See [`WS_DEFAULT_SUBSCRIPTIONS`] for
//! why that bound exists.
//!
//! The pool grows lazily: it starts with one shard and opens another only when the
//! current shards are full at subscribe time. A secondary shard closes once it owns
//! no assets; the primary shard (which carries new-market discovery) always
//! persists. Each shard replays only its own subscriptions on reconnect because
//! that state lives inside its own [`PolymarketWebSocketClient`].

use std::sync::{
    Arc, Mutex as StdMutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

use ahash::{AHashMap, AHashSet};
use nautilus_common::live::get_runtime;
use nautilus_network::websocket::{TransportBackend, proxy::ProxyUrl};
use ustr::Ustr;

use super::{
    client::{PolymarketWebSocketClient, WsSubscriptionHandle},
    messages::{PolymarketBookSnapshot, PolymarketWsMessage},
    recovery::{LiveBookRecovery, LiveBookRecoveryConfig, LiveBookRecoveryTerminal},
};
use crate::common::consts::WS_DEFAULT_SUBSCRIPTIONS;

// Primary shard carries new-market discovery and never auto-closes.
const PRIMARY_SHARD_ID: usize = 0;

/// A pool of market-channel WebSocket connections that shards asset subscriptions.
#[derive(Debug)]
pub struct PolymarketMarketConnectionPool {
    inner: Arc<PoolInner>,
}

/// Cloneable routing handle used from spawned subscription tasks.
///
/// Routes each asset to its owning shard and grows the pool on demand.
#[derive(Clone, Debug)]
pub struct PolymarketMarketPoolHandle {
    inner: Arc<PoolInner>,
}

#[derive(Debug)]
struct PoolInner {
    base_url: Option<String>,
    proxy_url: Option<ProxyUrl>,
    transport_backend: TransportBackend,
    subscribe_new_markets: bool,
    max_subscriptions: usize,
    // Serializes routing and shard growth; held across the async wire sends.
    wire_mutex: tokio::sync::Mutex<()>,
    // Coalesces concurrent refresh intent before taking the wire lock.
    refresh_state: tokio::sync::Mutex<RefreshBatchState>,
    recovery: StdMutex<LiveBookRecovery>,
    recovery_origin: nautilus_common::live::dst::time::Instant,
    terminal_listener_started: AtomicBool,
    // Never locked across an await, so routing futures stay `Send`.
    state: StdMutex<PoolState>,
    out_tx: StdMutex<Option<tokio::sync::mpsc::UnboundedSender<PolymarketWsMessage>>>,
    out_rx: StdMutex<Option<tokio::sync::mpsc::UnboundedReceiver<PolymarketWsMessage>>>,
    closed: AtomicBool,
}

#[derive(Debug)]
struct PoolState {
    shards: AHashMap<usize, ShardEntry>,
    assignments: AHashMap<Ustr, usize>,
    next_shard_id: usize,
}

#[derive(Debug, Default)]
struct RefreshBatchState {
    pending: AHashSet<String>,
    pending_owner_rearms: AHashSet<String>,
    wire_in_flight: AHashSet<String>,
    active_recoveries: AHashMap<String, u64>,
    waiters: Vec<tokio::sync::oneshot::Sender<Result<(), SharedRefreshError>>>,
    draining: bool,
}

#[derive(Clone, Debug)]
struct SharedRefreshError(Arc<anyhow::Error>);

#[derive(Debug)]
pub(crate) enum RecoverySnapshotSubmissionOutcome {
    Submitted(Ustr),
    Skipped(Ustr),
    Failed {
        asset_id: Ustr,
        error: anyhow::Error,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct RecoverySnapshotRequest {
    pub(crate) key: super::recovery::LiveBookRecoveryKey,
    pub(crate) snapshot_ordinal: u64,
}

impl RecoverySnapshotSubmissionOutcome {
    pub(crate) fn asset_id(&self) -> Ustr {
        match self {
            Self::Submitted(asset_id) | Self::Skipped(asset_id) | Self::Failed { asset_id, .. } => {
                *asset_id
            }
        }
    }
}

impl std::fmt::Display for SharedRefreshError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for SharedRefreshError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref().as_ref())
    }
}

impl PoolState {
    fn new() -> Self {
        Self {
            shards: AHashMap::new(),
            assignments: AHashMap::new(),
            next_shard_id: PRIMARY_SHARD_ID + 1,
        }
    }
}

#[derive(Debug)]
struct ShardEntry {
    client: PolymarketWebSocketClient,
    handle: WsSubscriptionHandle,
    forwarder: Option<tokio::task::JoinHandle<()>>,
    owned: usize,
}

enum ReleaseOutcome {
    NotOwned,
    Unsubscribe(WsSubscriptionHandle),
    CloseShard(Box<ShardEntry>),
}

#[allow(
    clippy::missing_panics_doc,
    reason = "internal mutex locks and shard-state invariants are not expected to panic"
)]
impl PolymarketMarketConnectionPool {
    /// Creates a new market connection pool (unconnected).
    ///
    /// A `max_subscriptions` of `0` is invalid and clamps to
    /// [`WS_DEFAULT_SUBSCRIPTIONS`] with a warning.
    #[must_use]
    pub fn new(
        base_url: Option<String>,
        subscribe_new_markets: bool,
        transport_backend: TransportBackend,
        max_subscriptions: usize,
    ) -> Self {
        Self::new_with_proxy(
            base_url,
            subscribe_new_markets,
            transport_backend,
            max_subscriptions,
            None,
        )
    }

    /// Creates a new market connection pool with an optional validated proxy URL.
    #[must_use]
    pub fn new_with_proxy(
        base_url: Option<String>,
        subscribe_new_markets: bool,
        transport_backend: TransportBackend,
        max_subscriptions: usize,
        proxy_url: Option<ProxyUrl>,
    ) -> Self {
        Self {
            inner: Arc::new(PoolInner::new_with_proxy(
                base_url,
                transport_backend,
                subscribe_new_markets,
                max_subscriptions,
                proxy_url,
            )),
        }
    }

    #[cfg(test)]
    pub(crate) fn proxy_url(&self) -> Option<&ProxyUrl> {
        self.inner.proxy_url.as_ref()
    }

    /// Returns a cloneable routing handle for use in spawned subscription tasks.
    #[must_use]
    pub fn handle(&self) -> PolymarketMarketPoolHandle {
        PolymarketMarketPoolHandle {
            inner: Arc::clone(&self.inner),
        }
    }

    pub(crate) fn configure_book_recovery(&self, config: LiveBookRecoveryConfig) {
        assert!(
            self.inner
                .state
                .lock()
                .expect("pool state mutex poisoned")
                .shards
                .is_empty(),
            "book recovery must be configured before market shards connect",
        );
        *self
            .inner
            .recovery
            .lock()
            .expect("pool recovery mutex poisoned") = LiveBookRecovery::new(config);
    }

    pub(crate) fn book_recovery(&self) -> LiveBookRecovery {
        self.inner.book_recovery()
    }

    /// Opens the primary shard and prepares the merged message stream.
    ///
    /// # Errors
    ///
    /// Returns an error if the primary connection cannot be established.
    pub async fn connect(&self) -> anyhow::Result<()> {
        let _wire = self.inner.wire_mutex.lock().await;

        if !self.inner.closed.load(Ordering::Acquire)
            && !self
                .inner
                .state
                .lock()
                .expect("pool state mutex poisoned")
                .shards
                .is_empty()
        {
            log::warn!("Polymarket market pool already connected");
            return Ok(());
        }

        self.inner.closed.store(false, Ordering::Release);

        let (out_tx, out_rx) = tokio::sync::mpsc::unbounded_channel();
        *self
            .inner
            .out_tx
            .lock()
            .expect("pool out_tx mutex poisoned") = Some(out_tx);
        *self
            .inner
            .out_rx
            .lock()
            .expect("pool out_rx mutex poisoned") = Some(out_rx);

        {
            let mut state = self.inner.state.lock().expect("pool state mutex poisoned");
            state.next_shard_id = PRIMARY_SHARD_ID + 1;
        }

        self.inner.connect_new_shard(true).await?;
        Ok(())
    }

    /// Sends the new-market discovery subscribe on the primary shard.
    ///
    /// # Errors
    ///
    /// Returns an error if no primary shard is available.
    pub async fn subscribe_new_markets_feed(&self) -> anyhow::Result<()> {
        let _wire = self.inner.wire_mutex.lock().await;

        let handle = self
            .inner
            .state
            .lock()
            .expect("pool state mutex poisoned")
            .shards
            .get(&PRIMARY_SHARD_ID)
            .map(|shard| shard.handle.clone());

        match handle {
            Some(handle) => handle.subscribe_market(vec![]).await,
            None => anyhow::bail!("No primary market shard available for new-market discovery"),
        }
    }

    /// Takes the merged message receiver, leaving `None` in its place.
    #[must_use]
    pub fn take_message_receiver(
        &self,
    ) -> Option<tokio::sync::mpsc::UnboundedReceiver<PolymarketWsMessage>> {
        self.inner
            .out_rx
            .lock()
            .expect("pool out_rx mutex poisoned")
            .take()
    }

    /// Disconnects every shard and clears routing state.
    ///
    /// # Errors
    ///
    /// Never returns an error; per-shard failures are logged and disconnect continues.
    pub async fn disconnect(&self) -> anyhow::Result<()> {
        let _wire = self.inner.wire_mutex.lock().await;
        self.inner.closed.store(true, Ordering::Release);

        let shards = self.inner.drain_shards();
        for mut shard in shards {
            if let Some(forwarder) = shard.forwarder.take() {
                forwarder.abort();
            }

            if let Err(e) = shard.client.disconnect().await {
                log::debug!("Error disconnecting market shard: {e}");
            }
        }

        *self
            .inner
            .out_tx
            .lock()
            .expect("pool out_tx mutex poisoned") = None;
        *self
            .inner
            .out_rx
            .lock()
            .expect("pool out_rx mutex poisoned") = None;
        Ok(())
    }

    /// Force-closes every shard for the sync `stop()`/`reset()` path.
    ///
    /// Prefer [`Self::disconnect`] for graceful shutdown.
    pub(crate) fn abort(&self) {
        self.inner.closed.store(true, Ordering::Release);

        let shards = self.inner.drain_shards();
        for mut shard in shards {
            if let Some(forwarder) = shard.forwarder.take() {
                forwarder.abort();
            }
            shard.client.abort();
        }

        *self
            .inner
            .out_tx
            .lock()
            .expect("pool out_tx mutex poisoned") = None;
        *self
            .inner
            .out_rx
            .lock()
            .expect("pool out_rx mutex poisoned") = None;
    }

    /// Clears retained reconnect-replay state on any remaining shards.
    pub(crate) fn clear_reconnect_state(&self) {
        let state = self.inner.state.lock().expect("pool state mutex poisoned");
        for shard in state.shards.values() {
            shard.client.clear_reconnect_state();
        }
    }

    /// Returns the number of open shard connections.
    #[must_use]
    pub fn connection_count(&self) -> usize {
        self.inner
            .state
            .lock()
            .expect("pool state mutex poisoned")
            .shards
            .len()
    }

    /// Returns the number of unique assets assigned across all shards.
    #[must_use]
    pub fn subscription_count(&self) -> usize {
        self.inner
            .state
            .lock()
            .expect("pool state mutex poisoned")
            .assignments
            .len()
    }
}

#[allow(
    clippy::missing_panics_doc,
    reason = "internal mutex locks and shard-state invariants are not expected to panic"
)]
impl PolymarketMarketPoolHandle {
    /// Subscribes to market data for the given asset IDs, sharding across connections.
    ///
    /// # Errors
    ///
    /// Returns an error if a shard cannot be opened or a subscribe send fails.
    pub async fn subscribe_market(&self, asset_ids: Vec<String>) -> anyhow::Result<()> {
        let _wire = self.inner.wire_mutex.lock().await;
        for asset_id in asset_ids {
            self.inner.subscribe_one(asset_id).await?;
        }
        Ok(())
    }

    /// Removes asset IDs from their owning shards, closing emptied secondary shards.
    ///
    /// # Errors
    ///
    /// Returns an error if an unsubscribe send fails.
    pub async fn unsubscribe_market(&self, asset_ids: Vec<String>) -> anyhow::Result<()> {
        let _wire = self.inner.wire_mutex.lock().await;
        for asset_id in asset_ids {
            self.inner.unsubscribe_one(asset_id).await?;
        }
        Ok(())
    }

    /// Refreshes assigned assets without releasing their shard ownership.
    ///
    /// # Errors
    ///
    /// Returns an error when an asset is not currently assigned or a command cannot be sent.
    pub async fn refresh_market(&self, asset_ids: Vec<String>) -> anyhow::Result<()> {
        self.queue_refresh(asset_ids, false).await
    }

    /// Re-arms cancelled recovery after a live-book owner is added again.
    ///
    /// Assets without a cancelled recovery generation are ignored, so the first
    /// live-book owner does not add a redundant refresh to its initial subscribe.
    pub(crate) async fn rearm_market(&self, asset_ids: Vec<String>) -> anyhow::Result<()> {
        self.queue_refresh(asset_ids, true).await
    }

    async fn queue_refresh(
        &self,
        asset_ids: Vec<String>,
        owner_rearm_only: bool,
    ) -> anyhow::Result<()> {
        self.inner.ensure_terminal_listener();
        {
            let state = self.inner.state.lock().expect("pool state mutex poisoned");
            for asset_id in &asset_ids {
                let token = Ustr::from(asset_id.as_str());
                state
                    .assignments
                    .get(&token)
                    .ok_or_else(|| anyhow::anyhow!("Cannot refresh unassigned market asset"))?;
            }
        }

        let (completion_tx, completion_rx) = tokio::sync::oneshot::channel();
        let should_drain = {
            let recovery = self.inner.book_recovery();
            let mut refresh = self.inner.refresh_state.lock().await;
            let mut accepted = false;
            for asset_id in asset_ids {
                let owner_rearm = owner_rearm_only && recovery.take_owner_rearm(&asset_id);
                if owner_rearm_only && !owner_rearm {
                    continue;
                }
                if owner_rearm
                    || (!refresh.wire_in_flight.contains(&asset_id)
                        && !refresh.active_recoveries.contains_key(&asset_id))
                {
                    if owner_rearm_only {
                        refresh.active_recoveries.remove(&asset_id);
                    }
                    if owner_rearm {
                        refresh.pending_owner_rearms.insert(asset_id.clone());
                    }
                    refresh.pending.insert(asset_id);
                    accepted = true;
                }
            }
            if !accepted {
                return Ok(());
            }
            refresh.waiters.push(completion_tx);
            if refresh.draining {
                false
            } else {
                refresh.draining = true;
                true
            }
        };
        if should_drain {
            let inner = self.inner.clone();
            nautilus_common::live::dst::task::spawn(async move {
                inner.drain_refresh_batches().await;
            });
        }

        completion_rx
            .await
            .map_err(|error| anyhow::anyhow!("Refresh batch closed: {error}"))?
            .map_err(anyhow::Error::new)
    }

    pub(crate) fn recovery_now(&self) -> std::time::Duration {
        self.inner.recovery_origin.elapsed()
    }

    pub(crate) async fn reconnect_shard(&self, shard_id: u64) -> anyhow::Result<()> {
        self.inner.reconnect_shard(shard_id).await
    }

    pub(crate) async fn prepare_recovery_snapshot_requests(
        &self,
        shard_id: u64,
        asset_ids: &[String],
    ) -> anyhow::Result<Vec<RecoverySnapshotRequest>> {
        let _wire = self.inner.wire_mutex.lock().await;
        let recovery = self.inner.book_recovery();
        let mut keys = asset_ids
            .iter()
            .filter_map(|asset_id| recovery.current_state(asset_id))
            .filter(|(key, status)| {
                key.shard_id == shard_id
                    && matches!(
                        status,
                        super::recovery::LiveBookRecoveryStatus::AwaitingRest
                            | super::recovery::LiveBookRecoveryStatus::AwaitingWebSocketAfterRest
                    )
            })
            .map(|(key, _)| key)
            .collect::<Vec<_>>();
        keys.sort_by_key(|key| key.asset_id);
        if keys.is_empty() {
            return Ok(Vec::new());
        }

        let ingress_ordinal = {
            let state = self.inner.state.lock().expect("pool state mutex poisoned");
            let pool_shard_id = usize::try_from(shard_id)
                .map_err(|_| anyhow::anyhow!("Invalid market shard ID {shard_id}"))?;
            state
                .shards
                .get(&pool_shard_id)
                .ok_or_else(|| anyhow::anyhow!("Market shard {shard_id} is not connected"))?
                .client
                .ingress_ordinal_state()
        };
        let previous = ingress_ordinal
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |ordinal| {
                ordinal.checked_add(1)
            })
            .map_err(|_| anyhow::anyhow!("Market ingress ordinal overflow"))?;
        let snapshot_ordinal = previous + 1;
        Ok(keys
            .into_iter()
            .map(|key| RecoverySnapshotRequest {
                key,
                snapshot_ordinal,
            })
            .collect())
    }

    pub(crate) async fn submit_recovery_snapshots(
        &self,
        mut snapshots: Vec<(RecoverySnapshotRequest, PolymarketBookSnapshot)>,
    ) -> Vec<RecoverySnapshotSubmissionOutcome> {
        snapshots.sort_by_key(|(_, snapshot)| snapshot.asset_id);
        let mut outcomes = Vec::with_capacity(snapshots.len());
        for (request, snapshot) in snapshots {
            let asset_id = snapshot.asset_id;
            if request.key.asset_id != asset_id
                || !matches!(
                    self.inner.book_recovery().current_state(asset_id.as_str()),
                    Some((key, status))
                        if key == request.key
                            && matches!(
                                status,
                                super::recovery::LiveBookRecoveryStatus::AwaitingRest
                                    | super::recovery::LiveBookRecoveryStatus::AwaitingWebSocketAfterRest
                            )
                )
            {
                outcomes.push(RecoverySnapshotSubmissionOutcome::Skipped(asset_id));
                continue;
            }
            let handle = {
                let state = self.inner.state.lock().expect("pool state mutex poisoned");
                state
                    .assignments
                    .get(&asset_id)
                    .copied()
                    .and_then(|pool_shard_id| {
                        state
                            .shards
                            .get(&pool_shard_id)
                            .map(|shard| shard.handle.clone())
                    })
            };
            let Some(handle) = handle else {
                outcomes.push(RecoverySnapshotSubmissionOutcome::Failed {
                    asset_id,
                    error: anyhow::anyhow!(
                        "Recovery snapshot asset is unassigned or shard is missing"
                    ),
                });
                continue;
            };
            match handle
                .recovery_snapshot(snapshot, request.key, request.snapshot_ordinal)
                .await
            {
                Ok(()) => outcomes.push(RecoverySnapshotSubmissionOutcome::Submitted(asset_id)),
                Err(e) => {
                    outcomes.push(RecoverySnapshotSubmissionOutcome::Failed { asset_id, error: e });
                }
            }
        }
        outcomes
    }
}

impl PoolInner {
    async fn drain_refresh_batches(&self) {
        // Let commands from the same runner drain join this batch.
        nautilus_common::live::dst::task::yield_now().await;
        loop {
            let (mut ids, owner_rearm_ids) = {
                let mut refresh = self.refresh_state.lock().await;
                if refresh.pending.is_empty() {
                    refresh.draining = false;
                    let waiters = std::mem::take(&mut refresh.waiters);
                    drop(refresh);
                    for waiter in waiters {
                        let _ = waiter.send(Ok(()));
                    }
                    return;
                }
                let ids = refresh.pending.drain().collect::<Vec<_>>();
                let owner_rearm_ids = ids
                    .iter()
                    .filter(|id| refresh.pending_owner_rearms.remove(*id))
                    .cloned()
                    .collect::<Vec<_>>();
                refresh.wire_in_flight.extend(ids.iter().cloned());
                (ids, owner_rearm_ids)
            };
            ids.sort_unstable();

            let result = self.send_refresh_batch(ids.clone()).await;
            let mut refresh = self.refresh_state.lock().await;
            if let Err(e) = result {
                let recovery = self.book_recovery();
                for id in ids {
                    refresh.wire_in_flight.remove(&id);
                    if let Some((key, _)) = recovery.current_state(&id) {
                        refresh.active_recoveries.insert(id, key.recovery_epoch);
                    }
                }
                for id in owner_rearm_ids {
                    recovery.remember_owner_release(&id);
                }
                let deferred_owner_rearms =
                    refresh.pending_owner_rearms.drain().collect::<Vec<_>>();
                for id in deferred_owner_rearms {
                    recovery.remember_owner_release(&id);
                }
                refresh.pending.clear();
                refresh.draining = false;
                let waiters = std::mem::take(&mut refresh.waiters);
                drop(refresh);
                let shared_error = SharedRefreshError(Arc::new(e));
                for waiter in waiters {
                    let _ = waiter.send(Err(shared_error.clone()));
                }
                return;
            }
            let recovery = self.book_recovery();
            for id in ids {
                refresh.wire_in_flight.remove(&id);
                if let Some((key, _)) = recovery.current_state(&id) {
                    refresh.active_recoveries.insert(id, key.recovery_epoch);
                }
            }
        }
    }

    #[cfg(test)]
    fn new(
        base_url: Option<String>,
        transport_backend: TransportBackend,
        subscribe_new_markets: bool,
        max_subscriptions: usize,
    ) -> Self {
        Self::new_with_proxy(
            base_url,
            transport_backend,
            subscribe_new_markets,
            max_subscriptions,
            None,
        )
    }

    fn new_with_proxy(
        base_url: Option<String>,
        transport_backend: TransportBackend,
        subscribe_new_markets: bool,
        max_subscriptions: usize,
        proxy_url: Option<ProxyUrl>,
    ) -> Self {
        let max_subscriptions = if max_subscriptions == 0 {
            log::warn!(
                "PolymarketDataClientConfig.ws_max_subscriptions=0 is invalid, using {WS_DEFAULT_SUBSCRIPTIONS}"
            );
            WS_DEFAULT_SUBSCRIPTIONS
        } else {
            max_subscriptions
        };

        Self {
            base_url,
            proxy_url,
            transport_backend,
            subscribe_new_markets,
            max_subscriptions,
            wire_mutex: tokio::sync::Mutex::new(()),
            refresh_state: tokio::sync::Mutex::new(RefreshBatchState::default()),
            recovery: StdMutex::new(LiveBookRecovery::default()),
            recovery_origin: nautilus_common::live::dst::time::Instant::now(),
            terminal_listener_started: AtomicBool::new(false),
            state: StdMutex::new(PoolState::new()),
            out_tx: StdMutex::new(None),
            out_rx: StdMutex::new(None),
            closed: AtomicBool::new(false),
        }
    }

    async fn send_refresh_batch(&self, asset_ids: Vec<String>) -> anyhow::Result<()> {
        let _wire = self.wire_mutex.lock().await;
        let mut by_shard: AHashMap<usize, Vec<String>> = AHashMap::new();
        {
            let state = self.state.lock().expect("pool state mutex poisoned");
            for asset_id in asset_ids {
                let token = Ustr::from(asset_id.as_str());
                let shard_id = state
                    .assignments
                    .get(&token)
                    .copied()
                    .ok_or_else(|| anyhow::anyhow!("Cannot refresh unassigned market asset"))?;
                by_shard.entry(shard_id).or_default().push(asset_id);
            }
        }

        let mut by_shard = by_shard.into_iter().collect::<Vec<_>>();
        by_shard.sort_by_key(|(shard_id, _)| *shard_id);
        for (shard_id, mut ids) in by_shard {
            ids.sort_unstable();
            let handle = self
                .state
                .lock()
                .expect("pool state mutex poisoned")
                .shards
                .get(&shard_id)
                .map(|shard| shard.handle.clone())
                .ok_or_else(|| anyhow::anyhow!("Cannot refresh asset on missing market shard"))?;
            handle.refresh_market(ids).await?;
        }
        Ok(())
    }

    // Callers hold `wire_mutex`.
    async fn subscribe_one(&self, asset_id: String) -> anyhow::Result<()> {
        let token = Ustr::from(asset_id.as_str());

        let Some(handle) = self.assign(token).await? else {
            return Ok(());
        };

        if let Err(e) = handle.subscribe_market(vec![asset_id]).await {
            // Roll back so a failed send leaves no stale assignment or empty shard.
            if let ReleaseOutcome::CloseShard(shard) = self.release(token) {
                close_shard(*shard).await;
            }
            return Err(e);
        }
        Ok(())
    }

    // Callers hold `wire_mutex`.
    async fn unsubscribe_one(&self, asset_id: String) -> anyhow::Result<()> {
        let token = Ustr::from(asset_id.as_str());

        let outcome = self.release(token);
        if matches!(outcome, ReleaseOutcome::NotOwned) {
            return Ok(());
        }
        let recovery = self.book_recovery();
        let mut terminal_rx = recovery.subscribe_terminal();
        let cancelled =
            recovery.cancel_current(token.as_str(), "Final subscription owner released asset");
        {
            let mut refresh = self.refresh_state.lock().await;
            refresh.pending.remove(token.as_str());
            refresh.wire_in_flight.remove(token.as_str());
            refresh.active_recoveries.remove(token.as_str());
        }
        if let Some(failure) = cancelled {
            Self::wait_for_recovery_terminal(&recovery, &failure.key, &mut terminal_rx).await;
        }

        match outcome {
            ReleaseOutcome::NotOwned => unreachable!("handled above"),
            ReleaseOutcome::Unsubscribe(handle) => handle.unsubscribe_market(vec![asset_id]).await,
            ReleaseOutcome::CloseShard(shard) => {
                // Disconnect drops the shard's subscriptions; no unsubscribe send needed.
                close_shard(*shard).await;
                Ok(())
            }
        }
    }

    // Returns `None` when the token is already owned by a shard.
    async fn assign(&self, token: Ustr) -> anyhow::Result<Option<WsSubscriptionHandle>> {
        {
            let mut state = self.state.lock().expect("pool state mutex poisoned");
            if state.assignments.contains_key(&token) {
                return Ok(None);
            }

            if let Some(id) = smallest_shard_with_capacity(&state, self.max_subscriptions) {
                let handle = {
                    let shard = state.shards.get_mut(&id).expect("shard present");
                    shard.owned += 1;
                    shard.handle.clone()
                };
                state.assignments.insert(token, id);
                return Ok(Some(handle));
            }
        }

        let id = self.connect_new_shard(false).await?;

        let mut state = self.state.lock().expect("pool state mutex poisoned");
        let handle = {
            let shard = state.shards.get_mut(&id).expect("new shard present");
            shard.owned += 1;
            shard.handle.clone()
        };
        state.assignments.insert(token, id);
        Ok(Some(handle))
    }

    fn release(&self, token: Ustr) -> ReleaseOutcome {
        let mut state = self.state.lock().expect("pool state mutex poisoned");

        let Some(id) = state.assignments.remove(&token) else {
            return ReleaseOutcome::NotOwned;
        };

        let owned = {
            let Some(shard) = state.shards.get_mut(&id) else {
                return ReleaseOutcome::NotOwned;
            };
            shard.owned = shard.owned.saturating_sub(1);
            shard.owned
        };

        if id != PRIMARY_SHARD_ID && owned == 0 {
            let shard = state.shards.remove(&id).expect("shard present");
            ReleaseOutcome::CloseShard(Box::new(shard))
        } else {
            let handle = state.shards.get(&id).expect("shard present").handle.clone();
            ReleaseOutcome::Unsubscribe(handle)
        }
    }

    async fn connect_new_shard(&self, is_primary: bool) -> anyhow::Result<usize> {
        if self.closed.load(Ordering::Acquire) {
            anyhow::bail!("Market connection pool is closed");
        }

        let id = if is_primary {
            PRIMARY_SHARD_ID
        } else {
            let mut state = self.state.lock().expect("pool state mutex poisoned");
            let id = state.next_shard_id;
            state.next_shard_id += 1;
            id
        };
        let subscribe_new_markets = is_primary && self.subscribe_new_markets;
        let mut client = self.market_client(subscribe_new_markets, id, Arc::new(AtomicU64::new(0)));
        client.connect().await?;

        let handle = client.clone_subscription_handle();
        let rx = client
            .take_message_receiver()
            .ok_or_else(|| anyhow::anyhow!("Market shard receiver unavailable after connect"))?;
        let forwarder = self.spawn_forwarder(rx);

        let mut state = self.state.lock().expect("pool state mutex poisoned");
        state.shards.insert(
            id,
            ShardEntry {
                client,
                handle,
                forwarder: Some(forwarder),
                owned: 0,
            },
        );
        drop(state);

        log::debug!("Opened Polymarket market shard {id}");
        Ok(id)
    }

    fn market_client(
        &self,
        subscribe_new_markets: bool,
        shard_id: usize,
        connection_epoch: Arc<AtomicU64>,
    ) -> PolymarketWebSocketClient {
        let mut client = PolymarketWebSocketClient::new_market_with_proxy(
            self.base_url.clone(),
            subscribe_new_markets,
            self.transport_backend,
            self.proxy_url.clone(),
        );
        client.configure_recovery(
            shard_id as u64,
            connection_epoch,
            self.book_recovery(),
            self.recovery_origin,
        );
        client
    }

    fn book_recovery(&self) -> LiveBookRecovery {
        self.recovery
            .lock()
            .expect("pool recovery mutex poisoned")
            .clone()
    }

    async fn wait_for_recovery_terminal(
        recovery: &LiveBookRecovery,
        key: &super::recovery::LiveBookRecoveryKey,
        terminal_rx: &mut tokio::sync::broadcast::Receiver<LiveBookRecoveryTerminal>,
    ) {
        loop {
            if recovery
                .current_state(key.asset_id.as_str())
                .is_none_or(|(current, _)| current.recovery_epoch != key.recovery_epoch)
            {
                return;
            }
            match terminal_rx.recv().await {
                Ok(LiveBookRecoveryTerminal::Applied(current))
                    if current.recovery_epoch == key.recovery_epoch => {}
                Ok(LiveBookRecoveryTerminal::Failed(failure))
                    if failure.key.recovery_epoch == key.recovery_epoch => {}
                Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
            }
        }
    }

    fn ensure_terminal_listener(self: &Arc<Self>) {
        if self.terminal_listener_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let mut terminal_rx = self.book_recovery().subscribe_terminal();
        let inner = Arc::downgrade(self);
        get_runtime().spawn(async move {
            loop {
                let terminal = match terminal_rx.recv().await {
                    Ok(LiveBookRecoveryTerminal::Applied(key)) => Some(key),
                    Ok(LiveBookRecoveryTerminal::Failed(failure)) => Some(failure.key),
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        let Some(inner) = inner.upgrade() else {
                            break;
                        };
                        inner.reconcile_refresh_terminals().await;
                        None
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                };
                if let Some(key) = terminal {
                    let Some(inner) = inner.upgrade() else {
                        break;
                    };
                    inner.reconcile_refresh_terminal(&key).await;
                }
            }
            if let Some(inner) = inner.upgrade() {
                inner
                    .terminal_listener_started
                    .store(false, Ordering::Release);
            }
        });
    }

    async fn reconcile_refresh_terminal(&self, key: &super::recovery::LiveBookRecoveryKey) {
        let recovery = self.book_recovery();
        let mut refresh = self.refresh_state.lock().await;
        if refresh.active_recoveries.get(key.asset_id.as_str()) != Some(&key.recovery_epoch) {
            return;
        }
        if recovery
            .current_state(key.asset_id.as_str())
            .is_none_or(|(current, _)| current.recovery_epoch != key.recovery_epoch)
        {
            refresh.active_recoveries.remove(key.asset_id.as_str());
        }
    }

    async fn reconcile_refresh_terminals(&self) {
        let recovery = self.book_recovery();
        self.refresh_state
            .lock()
            .await
            .active_recoveries
            .retain(|asset_id, recovery_epoch| {
                recovery
                    .current_state(asset_id)
                    .is_some_and(|(key, _)| key.recovery_epoch == *recovery_epoch)
            });
    }

    async fn reconnect_shard(&self, shard_id: u64) -> anyhow::Result<()> {
        let _wire = self.wire_mutex.lock().await;
        let pool_shard_id = usize::try_from(shard_id)
            .map_err(|_| anyhow::anyhow!("Invalid market shard ID {shard_id}"))?;
        let (mut asset_ids, owned, previous_connection_epoch) = {
            let state = self.state.lock().expect("pool state mutex poisoned");
            let old = state
                .shards
                .get(&pool_shard_id)
                .ok_or_else(|| anyhow::anyhow!("Market shard {shard_id} is not connected"))?;
            let asset_ids = state
                .assignments
                .iter()
                .filter(|(_, owner)| **owner == pool_shard_id)
                .map(|(asset_id, _)| asset_id.as_str().to_string())
                .collect::<Vec<_>>();
            (
                asset_ids,
                old.owned,
                old.client.connection_epoch_state().load(Ordering::SeqCst),
            )
        };
        asset_ids.sort_unstable();

        let is_primary = pool_shard_id == PRIMARY_SHARD_ID;
        let connection_epoch = Arc::new(AtomicU64::new(previous_connection_epoch));
        let mut client = self.market_client(
            is_primary && self.subscribe_new_markets,
            pool_shard_id,
            connection_epoch,
        );
        client.connect().await?;
        let active_connection_epoch = client.connection_epoch_state().load(Ordering::SeqCst);
        let barrier_ordinal = client.ingress_ordinal_state().load(Ordering::SeqCst);

        let handle = client.clone_subscription_handle();
        let Some(rx) = client.take_message_receiver() else {
            let _ = client.disconnect().await;
            anyhow::bail!("Market shard receiver unavailable after reconnect");
        };
        let forwarder = self.spawn_forwarder(rx);
        let mut old = self
            .state
            .lock()
            .expect("pool state mutex poisoned")
            .shards
            .insert(
                pool_shard_id,
                ShardEntry {
                    client,
                    handle: handle.clone(),
                    forwarder: Some(forwarder),
                    owned,
                },
            )
            .expect("replacement target shard present");

        let recovery = self.book_recovery();
        let recovery_now = self.recovery_origin.elapsed();
        let mut resumed = recovery.resume_after_reconnect(
            shard_id,
            active_connection_epoch,
            barrier_ordinal,
            recovery_now,
        );
        resumed.extend(recovery.begin(
            asset_ids.clone(),
            active_connection_epoch,
            shard_id,
            barrier_ordinal,
            recovery_now,
        ));
        resumed.sort_by_key(|key| key.asset_id);
        resumed.dedup_by_key(|key| key.asset_id);

        if !resumed.is_empty()
            && let Some(tx) = self
                .out_tx
                .lock()
                .expect("pool out_tx mutex poisoned")
                .as_ref()
        {
            let _ = tx.send(PolymarketWsMessage::BookRecoveryStarted(resumed));
        }
        let replacement_subscribe = async {
            if !asset_ids.is_empty() {
                handle.subscribe_market(asset_ids).await?;
            }
            if is_primary && self.subscribe_new_markets {
                handle.subscribe_market(Vec::new()).await?;
            }
            anyhow::Ok(())
        }
        .await;
        if let Some(forwarder) = old.forwarder.take() {
            forwarder.abort();
        }
        if let Err(e) = old.client.disconnect().await {
            log::debug!("Error disconnecting replaced market shard {shard_id}: {e}");
        }
        replacement_subscribe
    }

    fn spawn_forwarder(
        &self,
        mut rx: tokio::sync::mpsc::UnboundedReceiver<PolymarketWsMessage>,
    ) -> tokio::task::JoinHandle<()> {
        let out_tx = self
            .out_tx
            .lock()
            .expect("pool out_tx mutex poisoned")
            .clone();

        get_runtime().spawn(async move {
            let Some(out_tx) = out_tx else {
                return;
            };

            while let Some(msg) = rx.recv().await {
                if out_tx.send(msg).is_err() {
                    break;
                }
            }
        })
    }

    fn drain_shards(&self) -> Vec<ShardEntry> {
        let mut state = self.state.lock().expect("pool state mutex poisoned");
        state.assignments.clear();
        state.next_shard_id = PRIMARY_SHARD_ID + 1;
        state.shards.drain().map(|(_, shard)| shard).collect()
    }

    #[cfg(test)]
    fn subscription_count_for_test(&self) -> usize {
        self.state
            .lock()
            .expect("pool state mutex poisoned")
            .assignments
            .len()
    }
}

fn smallest_shard_with_capacity(state: &PoolState, max_subscriptions: usize) -> Option<usize> {
    state
        .shards
        .iter()
        .filter(|(_, shard)| shard.owned < max_subscriptions)
        .map(|(id, _)| *id)
        .min()
}

async fn close_shard(mut shard: ShardEntry) {
    if let Some(forwarder) = shard.forwarder.take() {
        forwarder.abort();
    }

    if let Err(e) = shard.client.disconnect().await {
        log::debug!("Error disconnecting empty market shard: {e}");
    }
}

#[cfg(test)]
impl PolymarketMarketPoolHandle {
    /// In-memory single-shard handle backed by `sender`, `assigned` tokens
    /// pre-owned. Never connected, so growth is never triggered.
    pub(crate) fn test_single_shard(
        sender: tokio::sync::mpsc::UnboundedSender<super::handler::HandlerCommand>,
        assigned: &[&str],
    ) -> Self {
        let inner = PoolInner::new(
            None,
            TransportBackend::default(),
            false,
            WS_DEFAULT_SUBSCRIPTIONS,
        );
        {
            let mut state = inner.state.lock().expect("pool state mutex poisoned");
            state.shards.insert(
                PRIMARY_SHARD_ID,
                ShardEntry {
                    client: PolymarketWebSocketClient::new_market(
                        None,
                        false,
                        TransportBackend::default(),
                    ),
                    handle: WsSubscriptionHandle::from_sender(sender),
                    forwarder: None,
                    owned: assigned.len(),
                },
            );

            for token in assigned {
                state
                    .assignments
                    .insert(Ustr::from(token), PRIMARY_SHARD_ID);
            }
        }
        Self {
            inner: Arc::new(inner),
        }
    }

    pub(crate) fn book_recovery_for_test(&self) -> LiveBookRecovery {
        self.inner.book_recovery()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use PolymarketMarketPoolHandle as Handle;
    use nautilus_common::messages::data::BookRecoveryCommitState;
    use rstest::rstest;

    use super::*;
    use crate::websocket::{
        handler::HandlerCommand,
        messages::{MarketWsMessage, PolymarketBookLevel},
        recovery::{
            AcceptSnapshotResult, LiveBookRecoveryAck, LiveBookRecoverySource,
            LiveBookRecoveryStatus, MarketIngress,
        },
    };

    fn book_snapshot(asset_id: &str) -> PolymarketBookSnapshot {
        PolymarketBookSnapshot {
            market: Ustr::from("condition"),
            asset_id: Ustr::from(asset_id),
            bids: vec![PolymarketBookLevel {
                price: "0.49".to_string(),
                size: "10".to_string(),
            }],
            asks: vec![PolymarketBookLevel {
                price: "0.51".to_string(),
                size: "10".to_string(),
            }],
            timestamp: "1700000000000".to_string(),
            hash: None,
        }
    }

    // Bare state with unconnected shards for pure capacity-accounting tests.
    fn state_with_shards(owned: &[usize]) -> PoolState {
        let mut state = PoolState::new();

        for (id, owned) in owned.iter().enumerate() {
            let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
            state.shards.insert(
                id,
                ShardEntry {
                    client: PolymarketWebSocketClient::new_market(
                        None,
                        false,
                        TransportBackend::default(),
                    ),
                    handle: WsSubscriptionHandle::from_sender(tx),
                    forwarder: None,
                    owned: *owned,
                },
            );
        }
        state.next_shard_id = owned.len();
        state
    }

    #[rstest]
    fn zero_max_subscriptions_clamps_to_default() {
        let inner = PoolInner::new(None, TransportBackend::default(), false, 0);
        assert_eq!(inner.max_subscriptions, WS_DEFAULT_SUBSCRIPTIONS);
    }

    #[rstest]
    fn pool_retains_proxy_for_lazily_created_shards() {
        const PROXY_URL: &str = "http://pool-user:pool-proxy-secret@127.0.0.1:18088";
        let pool = PolymarketMarketConnectionPool::new_with_proxy(
            Some("ws://market.example/ws".to_string()),
            true,
            TransportBackend::Tungstenite,
            17,
            Some(ProxyUrl::parse(PROXY_URL).unwrap()),
        );
        let primary = pool
            .inner
            .market_client(true, PRIMARY_SHARD_ID, Arc::new(AtomicU64::new(0)));
        let secondary =
            pool.inner
                .market_client(false, PRIMARY_SHARD_ID + 1, Arc::new(AtomicU64::new(0)));
        let debug = format!("{pool:?}");

        assert_eq!(pool.inner.proxy_url.as_ref().unwrap().expose(), PROXY_URL);
        assert_eq!(primary.proxy_url().unwrap().expose(), PROXY_URL);
        assert_eq!(secondary.proxy_url().unwrap().expose(), PROXY_URL);
        assert_eq!(pool.inner.max_subscriptions, 17);
        assert!(!debug.contains("pool-proxy-secret"));
    }

    #[rstest]
    #[case::first_has_room(&[0, 200], 200, Some(0))]
    #[case::prefers_lowest_id(&[200, 5, 5], 200, Some(1))]
    #[case::all_full(&[200, 200], 200, None)]
    #[case::exact_boundary_is_full(&[1], 1, None)]
    fn smallest_shard_with_capacity_picks_lowest_open_id(
        #[case] owned: &[usize],
        #[case] max: usize,
        #[case] expected: Option<usize>,
    ) {
        let state = state_with_shards(owned);
        assert_eq!(smallest_shard_with_capacity(&state, max), expected);
    }

    #[rstest]
    #[tokio::test]
    async fn subscribe_routes_command_and_tracks_assignment() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &[]);

        handle
            .subscribe_market(vec!["token-a".to_string()])
            .await
            .expect("subscribe");

        match rx.try_recv().expect("expected SubscribeMarket") {
            HandlerCommand::SubscribeMarket(ids) => assert_eq!(ids, vec!["token-a".to_string()]),
            other => panic!("unexpected command: {other:?}"),
        }
        assert_eq!(handle.inner.subscription_count_for_test(), 1);
    }

    #[rstest]
    #[tokio::test]
    async fn refresh_routes_atomic_command_without_releasing_assignment() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &["token-a"]);

        let refresh = tokio::spawn({
            let handle = handle.clone();
            async move { handle.refresh_market(vec!["token-a".to_string()]).await }
        });
        let HandlerCommand::RefreshMarket {
            asset_ids,
            completion,
        } = rx.recv().await.expect("expected RefreshMarket")
        else {
            panic!("expected RefreshMarket command");
        };
        completion.send(Ok(())).expect("complete refresh");
        refresh.await.unwrap().expect("refresh");

        assert_eq!(handle.inner.subscription_count_for_test(), 1);
        assert_eq!(asset_ids, ["token-a"]);
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    #[tokio::test]
    async fn concurrent_strategy_refreshes_coalesce_unique_assets_per_shard() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &["token-a", "token-b"]);
        let mut tasks = Vec::new();

        for strategy_name in ["vwap-momentum", "late-consensus", "ptb-diff"] {
            for token in ["token-a", "token-b"] {
                let handle = handle.clone();
                tasks.push(tokio::spawn(async move {
                    handle
                        .refresh_market(vec![token.to_string()])
                        .await
                        .unwrap_or_else(|error| panic!("{strategy_name} refresh failed: {error}"));
                }));
            }
        }
        let HandlerCommand::RefreshMarket {
            asset_ids: mut ids,
            completion,
        } = rx.recv().await.expect("expected coalesced refresh")
        else {
            panic!("expected RefreshMarket command");
        };
        completion.send(Ok(())).expect("complete refresh");
        for task in tasks {
            task.await.unwrap();
        }

        ids.sort();
        assert_eq!(ids, ["token-a", "token-b"]);
        assert!(rx.try_recv().is_err(), "duplicates must not resend");
    }

    #[rstest]
    #[tokio::test]
    async fn refresh_completion_failure_rearms_batch_drain() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &["token-a"]);

        let first = tokio::spawn({
            let handle = handle.clone();
            async move { handle.refresh_market(vec!["token-a".to_string()]).await }
        });
        let HandlerCommand::RefreshMarket {
            completion: first_completion,
            ..
        } = rx.recv().await.expect("first refresh command")
        else {
            panic!("expected RefreshMarket command");
        };
        first_completion
            .send(Err(anyhow::anyhow!("wire send failed")))
            .expect("fail first refresh");
        let first_error = first.await.unwrap().expect_err("first refresh must fail");

        let second = tokio::spawn({
            let handle = handle.clone();
            async move { handle.refresh_market(vec!["token-a".to_string()]).await }
        });
        let HandlerCommand::RefreshMarket {
            completion: second_completion,
            ..
        } = rx.recv().await.expect("second refresh command")
        else {
            panic!("expected RefreshMarket command");
        };
        second_completion
            .send(Err(anyhow::anyhow!("wire send failed again")))
            .expect("fail second refresh");
        let second_error = second.await.unwrap().expect_err("second refresh must fail");

        assert!(first_error.to_string().contains("wire send failed"));
        assert!(second_error.to_string().contains("wire send failed again"));
        assert!(first_error.chain().count() >= 2);
        assert!(second_error.chain().count() >= 2);
    }

    #[rstest]
    #[tokio::test]
    async fn duplicate_refresh_during_wire_send_does_not_enqueue_another_command() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &["token-a"]);

        let first = tokio::spawn({
            let handle = handle.clone();
            async move { handle.refresh_market(vec!["token-a".to_string()]).await }
        });
        let HandlerCommand::RefreshMarket { completion, .. } =
            rx.recv().await.expect("first refresh command")
        else {
            panic!("expected RefreshMarket command");
        };
        let duplicate = tokio::spawn({
            let handle = handle.clone();
            async move { handle.refresh_market(vec!["token-a".to_string()]).await }
        });
        nautilus_common::live::dst::task::yield_now().await;

        assert!(
            rx.try_recv().is_err(),
            "in-flight refresh must be deduplicated"
        );
        completion.send(Ok(())).expect("complete refresh");
        first.await.unwrap().expect("first refresh");
        duplicate.await.unwrap().expect("duplicate refresh intent");
    }

    #[rstest]
    #[tokio::test]
    async fn duplicate_refresh_after_wire_completion_waits_for_replacement_snapshot() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &["token-a"]);

        let first = tokio::spawn({
            let handle = handle.clone();
            async move { handle.refresh_market(vec!["token-a".to_string()]).await }
        });
        let HandlerCommand::RefreshMarket { completion, .. } =
            rx.recv().await.expect("first refresh command")
        else {
            panic!("expected RefreshMarket command");
        };
        let started = handle.inner.book_recovery().begin(
            vec!["token-a".to_string()],
            0,
            PRIMARY_SHARD_ID as u64,
            0,
            Duration::ZERO,
        );
        assert_eq!(started.len(), 1);
        completion.send(Ok(())).expect("complete first wire pair");
        first.await.unwrap().expect("first refresh");

        let duplicate = tokio::spawn({
            let handle = handle.clone();
            async move { handle.refresh_market(vec!["token-a".to_string()]).await }
        });
        nautilus_common::live::dst::time::timeout(Duration::from_secs(1), async {
            tokio::select! {
                biased;
                command = rx.recv() => {
                    panic!(
                        "refresh must remain in-flight until a replacement snapshot, received {command:?}"
                    );
                }
                result = duplicate => {
                    result.unwrap().expect("coalesced refresh intent");
                }
            }
        })
        .await
        .expect("coalesced refresh intent did not complete");
    }

    #[rstest]
    #[tokio::test]
    async fn failed_in_flight_batch_notifies_waiters_and_clears_later_pending_assets() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &["token-a", "token-b"]);

        let first = tokio::spawn({
            let handle = handle.clone();
            async move { handle.refresh_market(vec!["token-a".to_string()]).await }
        });
        let HandlerCommand::RefreshMarket { completion, .. } =
            rx.recv().await.expect("first refresh command")
        else {
            panic!("expected RefreshMarket command");
        };
        let pending = tokio::spawn({
            let handle = handle.clone();
            async move { handle.refresh_market(vec!["token-b".to_string()]).await }
        });
        nautilus_common::live::dst::task::yield_now().await;
        completion
            .send(Err(anyhow::anyhow!("first wire batch failed")))
            .expect("fail first refresh");

        let first_error = first.await.unwrap().expect_err("first caller must fail");
        let pending_error = pending
            .await
            .unwrap()
            .expect_err("pending caller must share batch failure");
        assert!(
            rx.try_recv().is_err(),
            "failed drain must not send pending work"
        );

        let retry = tokio::spawn({
            let handle = handle.clone();
            async move { handle.refresh_market(vec!["token-b".to_string()]).await }
        });
        let HandlerCommand::RefreshMarket {
            asset_ids,
            completion,
        } = rx.recv().await.expect("retry command")
        else {
            panic!("expected RefreshMarket command");
        };
        completion.send(Ok(())).expect("complete retry");
        retry.await.unwrap().expect("retry succeeds");

        assert!(first_error.to_string().contains("first wire batch failed"));
        assert!(
            pending_error
                .to_string()
                .contains("first wire batch failed")
        );
        assert_eq!(asset_ids, ["token-b"]);
    }

    #[rstest]
    #[tokio::test]
    async fn unsubscribe_waits_for_in_flight_refresh_completion() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &["token-a"]);

        let refresh = tokio::spawn({
            let handle = handle.clone();
            async move { handle.refresh_market(vec!["token-a".to_string()]).await }
        });
        let HandlerCommand::RefreshMarket { completion, .. } =
            rx.recv().await.expect("refresh command")
        else {
            panic!("expected RefreshMarket command");
        };
        let unsubscribe = tokio::spawn({
            let handle = handle.clone();
            async move { handle.unsubscribe_market(vec!["token-a".to_string()]).await }
        });
        nautilus_common::live::dst::task::yield_now().await;

        assert!(
            rx.try_recv().is_err(),
            "rotation must wait for refresh wire pair"
        );
        completion.send(Ok(())).expect("complete refresh");
        refresh.await.unwrap().expect("refresh");
        unsubscribe.await.unwrap().expect("unsubscribe");
        assert!(matches!(
            rx.recv().await,
            Some(HandlerCommand::UnsubscribeMarket(ids)) if ids == ["token-a"]
        ));
        assert_eq!(handle.inner.subscription_count_for_test(), 0);
    }

    #[rstest]
    #[tokio::test]
    async fn refresh_rejects_unassigned_asset() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &["token-a"]);

        let error = handle
            .refresh_market(vec!["token-b".to_string()])
            .await
            .expect_err("unassigned refresh must fail");

        assert!(error.to_string().contains("unassigned"));
        assert_eq!(handle.inner.subscription_count_for_test(), 1);
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    #[tokio::test]
    async fn duplicate_subscribe_does_not_consume_capacity_or_resend() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &[]);

        handle
            .subscribe_market(vec!["token-a".to_string()])
            .await
            .expect("first subscribe");
        handle
            .subscribe_market(vec!["token-a".to_string()])
            .await
            .expect("duplicate subscribe");

        assert!(matches!(
            rx.try_recv(),
            Ok(HandlerCommand::SubscribeMarket(_))
        ));
        assert!(rx.try_recv().is_err(), "duplicate must not resend");
        assert_eq!(handle.inner.subscription_count_for_test(), 1);
    }

    #[rstest]
    #[tokio::test]
    async fn completed_ordinary_recovery_does_not_rearm_on_live_owner_subscribe() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &["token-a"]);
        let recovery = handle.inner.book_recovery();
        let key = recovery.begin(
            vec!["token-a".to_string()],
            1,
            PRIMARY_SHARD_ID as u64,
            0,
            Duration::ZERO,
        )[0]
        .clone();
        let AcceptSnapshotResult::Commit(batch) = recovery.accept_snapshot(
            MarketIngress {
                message: MarketWsMessage::Book(book_snapshot("token-a")),
                shard_id: PRIMARY_SHARD_ID as u64,
                connection_epoch: 1,
                ingress_ordinal: 1,
            },
            Duration::ZERO,
        ) else {
            panic!("ordinary recovery snapshot should create a commit");
        };
        batch.commit_ticket.try_claim().unwrap();
        batch.commit_ticket.complete_applied().unwrap();
        assert!(matches!(
            recovery.acknowledge(&key, 1, LiveBookRecoverySource::WebSocket, Duration::ZERO,),
            Some(LiveBookRecoveryAck::Released(_))
        ));

        handle
            .rearm_market(vec!["token-a".to_string()])
            .await
            .expect("duplicate or second-owner subscribe remains a no-op");

        assert!(!recovery.needs_owner_rearm("token-a"));
        assert!(
            rx.try_recv().is_err(),
            "ordinary recovery is not owner history"
        );
    }

    #[rstest]
    #[tokio::test]
    async fn owner_rearm_queues_behind_existing_wire_refresh() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &["token-a"]);
        let recovery = handle.inner.book_recovery();
        recovery.remember_owner_release("token-a");

        let first = tokio::spawn({
            let handle = handle.clone();
            async move { handle.refresh_market(vec!["token-a".to_string()]).await }
        });
        let HandlerCommand::RefreshMarket {
            completion: first_completion,
            ..
        } = rx.recv().await.expect("first wire refresh")
        else {
            panic!("expected first wire refresh");
        };

        let rearm = tokio::spawn({
            let handle = handle.clone();
            async move { handle.rearm_market(vec!["token-a".to_string()]).await }
        });
        nautilus_common::live::dst::task::yield_now().await;
        assert!(
            rx.try_recv().is_err(),
            "rearm must queue behind in-flight wire"
        );

        first_completion
            .send(Ok(()))
            .expect("complete first refresh");
        let HandlerCommand::RefreshMarket {
            asset_ids,
            completion: rearm_completion,
        } = rx.recv().await.expect("queued owner rearm")
        else {
            panic!("expected queued owner rearm");
        };
        assert_eq!(asset_ids, ["token-a"]);
        rearm_completion
            .send(Err(anyhow::anyhow!("owner rearm wire failed")))
            .expect("fail owner rearm");

        assert!(first.await.unwrap().is_err());
        assert!(rearm.await.unwrap().is_err());
        assert!(recovery.needs_owner_rearm("token-a"));
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    #[tokio::test]
    async fn unsubscribe_routes_command_and_releases_assignment() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &["token-a"]);

        handle
            .unsubscribe_market(vec!["token-a".to_string()])
            .await
            .expect("unsubscribe");

        match rx.try_recv().expect("expected UnsubscribeMarket") {
            HandlerCommand::UnsubscribeMarket(ids) => assert_eq!(ids, vec!["token-a".to_string()]),
            other => panic!("unexpected command: {other:?}"),
        }
        assert_eq!(handle.inner.subscription_count_for_test(), 0);
    }

    #[rstest]
    #[tokio::test]
    async fn recovery_snapshot_submission_continues_after_per_asset_failure() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &["token-b"]);
        let recovery = handle.inner.book_recovery();
        let started = recovery.begin(
            vec!["token-a".to_string(), "token-b".to_string()],
            1,
            PRIMARY_SHARD_ID as u64,
            0,
            Duration::ZERO,
        );
        assert_eq!(started.len(), 2);
        let first_timeouts = recovery.poll_timeouts(Duration::from_secs(10));
        assert_eq!(first_timeouts.len(), 2);
        let resumed =
            recovery.resume_after_reconnect(PRIMARY_SHARD_ID as u64, 2, 0, Duration::from_secs(11));
        assert_eq!(resumed.len(), 2);
        let second_timeouts = recovery.poll_timeouts(Duration::from_secs(21));
        assert_eq!(second_timeouts.len(), 2);
        assert!(matches!(
            recovery.status("token-a"),
            Some(LiveBookRecoveryStatus::AwaitingRest)
        ));
        assert!(matches!(
            recovery.status("token-b"),
            Some(LiveBookRecoveryStatus::AwaitingRest)
        ));

        let requests = handle
            .prepare_recovery_snapshot_requests(
                PRIMARY_SHARD_ID as u64,
                &["token-a".to_string(), "token-b".to_string()],
            )
            .await
            .expect("prepare recovery snapshot requests")
            .into_iter()
            .map(|request| (request.key.asset_id, request))
            .collect::<AHashMap<_, _>>();
        let submission = tokio::spawn({
            let handle = handle.clone();
            async move {
                handle
                    .submit_recovery_snapshots(vec![
                        (
                            requests[&Ustr::from("token-b")].clone(),
                            book_snapshot("token-b"),
                        ),
                        (
                            requests[&Ustr::from("token-a")].clone(),
                            book_snapshot("token-a"),
                        ),
                    ])
                    .await
            }
        });
        let HandlerCommand::RecoverySnapshot {
            snapshot,
            completion,
            ..
        } = rx.recv().await.expect("recovery snapshot command")
        else {
            panic!("expected RecoverySnapshot command");
        };
        assert_eq!(snapshot.asset_id, Ustr::from("token-b"));
        completion.send(Ok(())).expect("complete recovery snapshot");

        let outcomes = submission.await.expect("submission task");
        assert_eq!(outcomes.len(), 2);
        assert!(matches!(
            &outcomes[0],
            RecoverySnapshotSubmissionOutcome::Failed { asset_id, error }
                if *asset_id == Ustr::from("token-a")
                    && error.to_string().contains("unassigned")
        ));
        assert!(matches!(
            outcomes[1],
            RecoverySnapshotSubmissionOutcome::Submitted(asset_id)
                if asset_id == Ustr::from("token-b")
        ));
    }

    #[rstest]
    #[tokio::test]
    async fn recovery_snapshot_uses_request_time_cut_when_ws_advances_during_http() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &["token-a"]);
        let recovery = handle.inner.book_recovery();
        let _ = recovery.begin(
            vec!["token-a".to_string()],
            1,
            PRIMARY_SHARD_ID as u64,
            0,
            Duration::ZERO,
        );
        let _ = recovery.poll_timeouts(Duration::from_secs(10));
        let _ =
            recovery.resume_after_reconnect(PRIMARY_SHARD_ID as u64, 2, 0, Duration::from_secs(11));
        let _ = recovery.poll_timeouts(Duration::from_secs(21));

        let requests = handle
            .prepare_recovery_snapshot_requests(PRIMARY_SHARD_ID as u64, &["token-a".to_string()])
            .await
            .expect("reserve request-time recovery cut");
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].snapshot_ordinal, 1);

        let ingress_ordinal = {
            let state = handle
                .inner
                .state
                .lock()
                .expect("pool state mutex poisoned");
            state
                .shards
                .get(&PRIMARY_SHARD_ID)
                .expect("primary shard")
                .client
                .ingress_ordinal_state()
        };
        ingress_ordinal.fetch_add(5, Ordering::AcqRel);

        let submission = tokio::spawn({
            let handle = handle.clone();
            async move {
                handle
                    .submit_recovery_snapshots(vec![(
                        requests[0].clone(),
                        book_snapshot("token-a"),
                    )])
                    .await
            }
        });
        let HandlerCommand::RecoverySnapshot {
            key,
            snapshot_ordinal,
            completion,
            ..
        } = rx.recv().await.expect("recovery snapshot command")
        else {
            panic!("expected RecoverySnapshot command");
        };
        assert_eq!(key.connection_epoch, 2);
        assert_eq!(snapshot_ordinal, 1);
        assert_eq!(ingress_ordinal.load(Ordering::Acquire), 6);
        completion.send(Ok(())).expect("complete recovery snapshot");

        assert!(matches!(
            submission.await.expect("submission task").as_slice(),
            [RecoverySnapshotSubmissionOutcome::Submitted(asset_id)]
                if *asset_id == Ustr::from("token-a")
        ));
    }

    #[rstest]
    #[tokio::test]
    async fn unsubscribe_cancels_recovery_and_fences_pending_commit() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &["token-a"]);
        let recovery = handle.inner.book_recovery();
        let started = recovery.begin(
            vec!["token-a".to_string()],
            1,
            PRIMARY_SHARD_ID as u64,
            0,
            Duration::ZERO,
        );
        assert_eq!(started.len(), 1);
        let AcceptSnapshotResult::Commit(batch) = recovery.accept_snapshot(
            MarketIngress {
                message: MarketWsMessage::Book(book_snapshot("token-a")),
                shard_id: PRIMARY_SHARD_ID as u64,
                connection_epoch: 1,
                ingress_ordinal: 1,
            },
            Duration::ZERO,
        ) else {
            panic!("replacement snapshot should create a pending commit");
        };
        assert_eq!(
            batch.commit_ticket.state(),
            BookRecoveryCommitState::Pending
        );
        {
            let mut refresh = handle.inner.refresh_state.lock().await;
            refresh.pending.insert("token-a".to_string());
            refresh.wire_in_flight.insert("token-a".to_string());
            refresh
                .active_recoveries
                .insert("token-a".to_string(), started[0].recovery_epoch);
        }

        handle
            .unsubscribe_market(vec!["token-a".to_string()])
            .await
            .expect("unsubscribe");

        assert!(matches!(
            rx.try_recv(),
            Ok(HandlerCommand::UnsubscribeMarket(ids)) if ids == ["token-a"]
        ));
        assert!(matches!(
            recovery.status("token-a"),
            Some(LiveBookRecoveryStatus::Cancelled { .. })
        ));
        assert_eq!(
            batch.commit_ticket.try_claim(),
            Err(BookRecoveryCommitState::Cancelled)
        );
        let refresh = handle.inner.refresh_state.lock().await;
        assert!(!refresh.pending.contains("token-a"));
        assert!(!refresh.wire_in_flight.contains("token-a"));
        assert!(!refresh.active_recoveries.contains_key("token-a"));
    }

    #[rstest]
    #[tokio::test]
    async fn unsubscribe_waits_for_claimed_recovery_commit_terminal_before_wire_send() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &["token-a"]);
        let recovery = handle.inner.book_recovery();
        let started = recovery.begin(
            vec!["token-a".to_string()],
            1,
            PRIMARY_SHARD_ID as u64,
            0,
            Duration::ZERO,
        );
        assert_eq!(started.len(), 1);
        let AcceptSnapshotResult::Commit(batch) = recovery.accept_snapshot(
            MarketIngress {
                message: MarketWsMessage::Book(book_snapshot("token-a")),
                shard_id: PRIMARY_SHARD_ID as u64,
                connection_epoch: 1,
                ingress_ordinal: 1,
            },
            Duration::ZERO,
        ) else {
            panic!("replacement snapshot should create a pending commit");
        };
        batch
            .commit_ticket
            .try_claim()
            .expect("data engine claims recovery commit");

        let unsubscribe = tokio::spawn({
            let handle = handle.clone();
            async move { handle.unsubscribe_market(vec!["token-a".to_string()]).await }
        });
        nautilus_common::live::dst::task::yield_now().await;
        assert!(
            rx.try_recv().is_err(),
            "wire unsubscribe must wait for claimed recovery commit"
        );
        assert!(recovery.current_state("token-a").is_some());

        batch
            .commit_ticket
            .complete_applied()
            .expect("claimed commit applies");
        assert!(matches!(
            recovery.acknowledge(
                &batch.key,
                batch.snapshot.ingress_ordinal,
                LiveBookRecoverySource::WebSocket,
                Duration::from_secs(1),
            ),
            Some(LiveBookRecoveryAck::Discarded(_))
        ));

        nautilus_common::live::dst::time::timeout(Duration::from_secs(1), unsubscribe)
            .await
            .expect("unsubscribe must wake on exact recovery terminal")
            .expect("unsubscribe task")
            .expect("unsubscribe succeeds");
        assert!(matches!(
            rx.try_recv(),
            Ok(HandlerCommand::UnsubscribeMarket(ids)) if ids == ["token-a"]
        ));
    }

    #[rstest]
    #[tokio::test]
    async fn terminal_lag_reconciles_active_epochs_without_clearing_wire_in_flight() {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &[]);
        handle.inner.ensure_terminal_listener();
        let recovery = handle.inner.book_recovery();
        let asset_ids = (0..80)
            .map(|index| format!("token-{index}"))
            .collect::<Vec<_>>();
        let started = recovery.begin(asset_ids, 1, PRIMARY_SHARD_ID as u64, 0, Duration::ZERO);
        assert_eq!(started.len(), 80);
        {
            let mut refresh = handle.inner.refresh_state.lock().await;
            refresh
                .wire_in_flight
                .insert("pre-handler-token".to_string());
            refresh.active_recoveries.extend(
                started
                    .iter()
                    .map(|key| (key.asset_id.as_str().to_string(), key.recovery_epoch)),
            );
        }

        for key in &started {
            assert!(recovery.cancel(key, "test terminal burst").is_some());
        }

        nautilus_common::live::dst::time::timeout(Duration::from_secs(1), async {
            loop {
                if handle
                    .inner
                    .refresh_state
                    .lock()
                    .await
                    .active_recoveries
                    .is_empty()
                {
                    break;
                }
                nautilus_common::live::dst::task::yield_now().await;
            }
        })
        .await
        .expect("terminal listener did not reconcile broadcast lag");

        let refresh = handle.inner.refresh_state.lock().await;
        assert!(refresh.active_recoveries.is_empty());
        assert!(refresh.wire_in_flight.contains("pre-handler-token"));
    }

    #[rstest]
    #[tokio::test]
    async fn terminal_listener_does_not_retain_pool_inner() {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &[]);
        handle.inner.ensure_terminal_listener();
        let inner = Arc::downgrade(&handle.inner);

        drop(handle);

        assert!(inner.upgrade().is_none());
    }

    #[rstest]
    #[tokio::test]
    async fn reconnect_connect_failure_preserves_assignments_and_healthy_shards() {
        let inner = PoolInner::new(
            Some("not-a-websocket-url".to_string()),
            TransportBackend::default(),
            false,
            WS_DEFAULT_SUBSCRIPTIONS,
        );
        {
            let mut state = inner.state.lock().expect("pool state mutex poisoned");
            *state = state_with_shards(&[1, 1]);
            state
                .assignments
                .insert(Ustr::from("token-a"), PRIMARY_SHARD_ID);
            state
                .assignments
                .insert(Ustr::from("token-b"), PRIMARY_SHARD_ID + 1);
        }

        let error = tokio::time::timeout(Duration::from_secs(2), inner.reconnect_shard(0))
            .await
            .expect("invalid URL should fail without waiting")
            .expect_err("replacement connect must fail");

        assert!(!error.to_string().is_empty());
        let state = inner.state.lock().expect("pool state mutex poisoned");
        assert_eq!(state.shards.len(), 2);
        assert_eq!(state.shards.get(&PRIMARY_SHARD_ID).unwrap().owned, 1);
        assert_eq!(state.shards.get(&(PRIMARY_SHARD_ID + 1)).unwrap().owned, 1);
        assert_eq!(state.assignments.get(&Ustr::from("token-a")), Some(&0));
        assert_eq!(state.assignments.get(&Ustr::from("token-b")), Some(&1));
    }

    #[rstest]
    #[tokio::test]
    async fn unsubscribe_unknown_token_is_noop() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        let handle = Handle::test_single_shard(tx, &[]);

        handle
            .unsubscribe_market(vec!["token-a".to_string()])
            .await
            .expect("unsubscribe");

        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    #[tokio::test]
    async fn subscribe_send_failure_rolls_back_assignment() {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<HandlerCommand>();
        drop(rx);
        let handle = Handle::test_single_shard(tx, &[]);

        let result = handle.subscribe_market(vec!["token-a".to_string()]).await;

        assert!(result.is_err());
        assert_eq!(handle.inner.subscription_count_for_test(), 0);
    }
}
