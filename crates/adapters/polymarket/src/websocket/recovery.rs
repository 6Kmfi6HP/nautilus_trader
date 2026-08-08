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

//! Deterministic per-asset live order book recovery state.

use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use indexmap::{IndexMap, IndexSet};
use nautilus_common::messages::data::{BookRecoveryCommitState, BookRecoveryCommitTicket};
use ustr::Ustr;

use super::messages::{MarketWsMessage, PolymarketBookSnapshot};

/// Runtime bounds for one asset recovery epoch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveBookRecoveryConfig {
    pub max_buffered_frames: usize,
    pub max_buffered_bytes: usize,
    pub snapshot_timeout: Duration,
    pub buffer_timeout: Duration,
    pub commit_timeout: Duration,
    pub retry_backoff: Duration,
    /// Maximum failed WebSocket recovery generations before REST fallback.
    ///
    /// The field name is retained for configuration compatibility.
    pub max_snapshot_timeouts: u32,
}

impl Default for LiveBookRecoveryConfig {
    fn default() -> Self {
        Self {
            max_buffered_frames: 1_024,
            max_buffered_bytes: 4 * 1024 * 1024,
            snapshot_timeout: Duration::from_secs(10),
            buffer_timeout: Duration::from_secs(10),
            commit_timeout: Duration::from_secs(10),
            retry_backoff: Duration::from_secs(1),
            max_snapshot_timeouts: 2,
        }
    }
}

/// Canonical metadata attached to every decoded market element.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarketIngress {
    pub message: MarketWsMessage,
    pub shard_id: u64,
    pub connection_epoch: u64,
    pub ingress_ordinal: u64,
}

impl MarketIngress {
    /// Returns the decoded asset ID when the message is a per-asset book element.
    #[must_use]
    pub fn asset_id(&self) -> Option<Ustr> {
        match &self.message {
            MarketWsMessage::Book(snapshot) => Some(snapshot.asset_id),
            MarketWsMessage::PriceChange(quotes) => {
                quotes.price_changes.first().map(|change| change.asset_id)
            }
            MarketWsMessage::LastTradePrice(trade) => Some(trade.asset_id),
            MarketWsMessage::TickSizeChange(change) => Some(change.asset_id),
            MarketWsMessage::BestBidAsk(quote) => Some(quote.asset_id),
            MarketWsMessage::NewMarket(_) | MarketWsMessage::MarketResolved(_) => None,
        }
    }

    fn encoded_len(&self) -> usize {
        serde_json::to_vec(&self.message).map_or(usize::MAX, |bytes| bytes.len())
    }
}

/// Identifies one recovery attempt and its ordered ingress barrier.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveBookRecoveryKey {
    pub asset_id: Ustr,
    pub recovery_epoch: u64,
    pub connection_epoch: u64,
    pub shard_id: u64,
    pub barrier_ordinal: u64,
}

/// Snapshot transaction submitted to the managed-cache ACK path.
#[derive(Clone, Debug)]
pub struct LiveBookRecoveryBatch {
    pub key: LiveBookRecoveryKey,
    pub snapshot: MarketIngress,
    pub buffered_deltas: Vec<MarketIngress>,
    pub source: LiveBookRecoverySource,
    pub commit_ticket: BookRecoveryCommitTicket,
    pub recovery: LiveBookRecovery,
}

/// Snapshot source used to fence overlapping WebSocket and REST commits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LiveBookRecoverySource {
    WebSocket,
    Rest,
}

/// Terminal or control-plane recovery failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveBookRecoveryFailure {
    pub key: LiveBookRecoveryKey,
    pub reason: String,
}

/// Stable public state for one asset recovery record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LiveBookRecoveryStatus {
    AwaitingSnapshot,
    Backoff {
        retry_at: Duration,
    },
    AwaitingRest,
    AwaitingCommit {
        snapshot_ordinal: u64,
        source: LiveBookRecoverySource,
    },
    AwaitingWebSocketAfterRest,
    Quarantined {
        reason: String,
    },
    Cancelled {
        reason: String,
    },
}

/// Deterministic action returned to the shard lifecycle owner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LiveBookRecoveryAction {
    ReconnectShard(LiveBookRecoveryFailure),
    RestFallback(LiveBookRecoveryFailure),
    Quarantined(LiveBookRecoveryFailure),
    Cancelled(LiveBookRecoveryFailure),
}

/// Result of routing a decoded price-change element through the barrier.
#[derive(Clone, Debug)]
pub enum BufferDeltaResult {
    Unmanaged(MarketIngress),
    Buffered,
    Rejected(LiveBookRecoveryAction),
    Stale(LiveBookRecoveryFailure),
}

/// Result of routing a decoded snapshot through the barrier.
#[derive(Clone, Debug)]
pub enum AcceptSnapshotResult {
    Unmanaged(MarketIngress),
    Commit(LiveBookRecoveryBatch),
    Deferred,
    Rejected(LiveBookRecoveryAction),
    Stale(LiveBookRecoveryFailure),
}

/// Ordered deltas released only after the exact managed-cache commit ACK.
#[derive(Clone, Debug)]
pub struct LiveBookRecoveryRelease {
    pub key: LiveBookRecoveryKey,
    pub buffered_deltas: Vec<MarketIngress>,
}

/// Terminal notification consumed by pool-level refresh coalescing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LiveBookRecoveryTerminal {
    Applied(LiveBookRecoveryKey),
    Failed(LiveBookRecoveryFailure),
}

/// Result of an exact managed-cache commit acknowledgement.
#[derive(Clone, Debug)]
pub enum LiveBookRecoveryAck {
    Released(LiveBookRecoveryRelease),
    Takeover {
        release: LiveBookRecoveryRelease,
        batch: Box<LiveBookRecoveryBatch>,
    },
    Discarded(LiveBookRecoveryFailure),
}

#[derive(Clone, Debug)]
enum DeferredRecoveryAction {
    Retry {
        retry_at: Duration,
        reason: String,
    },
    Fence {
        connection_epoch: u64,
    },
    Reconnect {
        connection_epoch: u64,
        barrier_ordinal: u64,
        now: Duration,
    },
    Cancel {
        reason: String,
    },
}

#[derive(Clone, Debug)]
struct RecoveryRecord {
    key: LiveBookRecoveryKey,
    status: LiveBookRecoveryStatus,
    started_at: Duration,
    commit_started_at: Option<Duration>,
    buffer_started_at: Option<Duration>,
    buffered_deltas: Vec<MarketIngress>,
    buffered_bytes: usize,
    websocket_failures: u32,
    rest_fallback_started: bool,
    commit_ticket: Option<BookRecoveryCommitTicket>,
    rest_cut_ordinal: Option<u64>,
    pending_ws_takeover: Option<MarketIngress>,
    deferred_action: Option<DeferredRecoveryAction>,
}

#[derive(Debug, Default)]
struct RecoveryState {
    next_epoch: IndexMap<Ustr, u64>,
    records: IndexMap<Ustr, RecoveryRecord>,
    regression_episodes: IndexSet<Ustr>,
    pending_owner_rearms: IndexSet<Ustr>,
    reconnecting_shards: IndexSet<u64>,
    pending_actions: Vec<LiveBookRecoveryAction>,
}

/// Shared recovery coordinator used by pool, shard, and dispatch owners.
#[derive(Clone, Debug)]
pub struct LiveBookRecovery {
    config: LiveBookRecoveryConfig,
    state: Arc<Mutex<RecoveryState>>,
    terminal_tx: tokio::sync::broadcast::Sender<LiveBookRecoveryTerminal>,
}

impl Default for LiveBookRecovery {
    fn default() -> Self {
        Self::new(LiveBookRecoveryConfig::default())
    }
}

impl LiveBookRecovery {
    /// Creates a recovery coordinator with deterministic runtime bounds.
    ///
    /// # Panics
    ///
    /// Panics when any configured bound or timeout is zero.
    #[must_use]
    pub fn new(config: LiveBookRecoveryConfig) -> Self {
        assert!(config.max_buffered_frames > 0);
        assert!(config.max_buffered_bytes > 0);
        assert!(!config.snapshot_timeout.is_zero());
        assert!(!config.buffer_timeout.is_zero());
        assert!(!config.commit_timeout.is_zero());
        assert!(!config.retry_backoff.is_zero());
        assert!(config.max_snapshot_timeouts > 0);
        let (terminal_tx, _) = tokio::sync::broadcast::channel(64);
        Self {
            config,
            state: Arc::new(Mutex::new(RecoveryState::default())),
            terminal_tx,
        }
    }

    /// Subscribes to exact ACK and negative-terminal notifications.
    #[must_use]
    pub fn subscribe_terminal(&self) -> tokio::sync::broadcast::Receiver<LiveBookRecoveryTerminal> {
        self.terminal_tx.subscribe()
    }

    fn lock_state(&self) -> MutexGuard<'_, RecoveryState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Reserves per-asset epochs and coalesces all non-cancelled active records.
    #[must_use]
    pub fn begin(
        &self,
        asset_ids: Vec<String>,
        connection_epoch: u64,
        shard_id: u64,
        barrier_ordinal: u64,
        now: Duration,
    ) -> Vec<LiveBookRecoveryKey> {
        let mut state = self.lock_state();
        let (started, superseded) = Self::begin_locked(
            &mut state,
            asset_ids,
            connection_epoch,
            shard_id,
            barrier_ordinal,
            now,
        );
        drop(state);
        self.publish_superseded(superseded);
        started
    }

    fn begin_locked(
        state: &mut RecoveryState,
        asset_ids: Vec<String>,
        connection_epoch: u64,
        shard_id: u64,
        barrier_ordinal: u64,
        now: Duration,
    ) -> (Vec<LiveBookRecoveryKey>, Vec<LiveBookRecoveryFailure>) {
        let mut asset_ids = asset_ids;
        asset_ids.sort_unstable();
        asset_ids.dedup();
        let mut started = Vec::new();
        let mut superseded = Vec::new();

        for asset_id in asset_ids {
            let asset_id = Ustr::from(asset_id.as_str());
            let replacement = state.records.get(&asset_id).map(|record| {
                let terminal = matches!(
                    record.status,
                    LiveBookRecoveryStatus::Cancelled { .. }
                        | LiveBookRecoveryStatus::Quarantined { .. }
                );
                let deferred_cancel = matches!(
                    record.deferred_action,
                    Some(DeferredRecoveryAction::Cancel { .. })
                );
                (terminal, deferred_cancel)
            });
            if replacement.is_some_and(|(terminal, deferred_cancel)| terminal || deferred_cancel) {
                let Some(old) = state.records.shift_remove(&asset_id) else {
                    continue;
                };
                if replacement.is_some_and(|(_, deferred_cancel)| deferred_cancel) {
                    if let Some(ticket) = &old.commit_ticket {
                        let _ = ticket.try_cancel();
                    }
                    state
                        .pending_actions
                        .retain(|action| action_key(action) != action_key_for(&old.key));
                    let reason = match old.deferred_action {
                        Some(DeferredRecoveryAction::Cancel { reason }) => reason,
                        _ => unreachable!("checked deferred cancellation"),
                    };
                    superseded.push(LiveBookRecoveryFailure {
                        key: old.key,
                        reason,
                    });
                }
            } else if state.records.contains_key(&asset_id) {
                continue;
            }

            let recovery_epoch = state
                .next_epoch
                .entry(asset_id)
                .and_modify(|epoch| *epoch = epoch.saturating_add(1))
                .or_insert(1);
            let key = LiveBookRecoveryKey {
                asset_id,
                recovery_epoch: *recovery_epoch,
                connection_epoch,
                shard_id,
                barrier_ordinal,
            };
            state.records.insert(
                asset_id,
                RecoveryRecord {
                    key: key.clone(),
                    status: LiveBookRecoveryStatus::AwaitingSnapshot,
                    started_at: now,
                    commit_started_at: None,
                    buffer_started_at: None,
                    buffered_deltas: Vec::new(),
                    buffered_bytes: 0,
                    websocket_failures: 0,
                    rest_fallback_started: false,
                    commit_ticket: None,
                    rest_cut_ordinal: None,
                    pending_ws_takeover: None,
                    deferred_action: None,
                },
            );
            started.push(key);
        }
        (started, superseded)
    }

    fn publish_superseded(&self, superseded: Vec<LiveBookRecoveryFailure>) {
        for failure in superseded {
            let _ = self
                .terminal_tx
                .send(LiveBookRecoveryTerminal::Failed(failure));
        }
    }

    /// Starts at most one recovery for a sustained timestamp-regression episode.
    #[must_use]
    pub fn begin_regression_episode(
        &self,
        asset_ids: Vec<String>,
        connection_epoch: u64,
        shard_id: u64,
        barrier_ordinal: u64,
        now: Duration,
    ) -> Vec<LiveBookRecoveryKey> {
        let mut state = self.lock_state();
        let mut newly_latched = asset_ids
            .into_iter()
            .map(|asset_id| Ustr::from(asset_id.as_str()))
            .filter(|asset_id| state.regression_episodes.insert(*asset_id))
            .map(|asset_id| asset_id.to_string())
            .collect::<Vec<_>>();
        newly_latched.sort_unstable();
        let (started, superseded) = Self::begin_locked(
            &mut state,
            newly_latched,
            connection_epoch,
            shard_id,
            barrier_ordinal,
            now,
        );
        drop(state);
        self.publish_superseded(superseded);
        started
    }

    /// Closes a timestamp-regression episode after real non-regressing live progress.
    pub fn note_live_progress(&self, asset_id: &str) {
        self.lock_state()
            .regression_episodes
            .shift_remove(&Ustr::from(asset_id));
    }

    /// Buffers a canonical per-asset price change in both active recovery phases.
    #[must_use]
    pub fn buffer_delta(&self, ingress: MarketIngress) -> BufferDeltaResult {
        self.buffer_delta_at(ingress, Duration::ZERO)
    }

    /// Buffers a canonical delta using caller-supplied monotonic time.
    #[must_use]
    pub fn buffer_delta_at(&self, ingress: MarketIngress, now: Duration) -> BufferDeltaResult {
        let Some(asset_id) = ingress.asset_id() else {
            return BufferDeltaResult::Unmanaged(ingress);
        };
        if !matches!(ingress.message, MarketWsMessage::PriceChange(_)) {
            return BufferDeltaResult::Unmanaged(ingress);
        }

        let encoded_len = ingress.encoded_len();
        let mut state = self.lock_state();
        let Some(record) = state.records.get_mut(&asset_id) else {
            return BufferDeltaResult::Unmanaged(ingress);
        };
        let pending_reconnect = deferred_reconnect_accepts(record, &ingress);
        if !pending_reconnect
            && (ingress.shard_id != record.key.shard_id
                || ingress.connection_epoch != record.key.connection_epoch
                || ingress.ingress_ordinal <= record.key.barrier_ordinal)
        {
            return BufferDeltaResult::Stale(stale_failure(record, &ingress));
        }
        if !matches!(
            record.status,
            LiveBookRecoveryStatus::AwaitingSnapshot
                | LiveBookRecoveryStatus::AwaitingRest
                | LiveBookRecoveryStatus::AwaitingCommit { .. }
                | LiveBookRecoveryStatus::AwaitingWebSocketAfterRest
        ) {
            return BufferDeltaResult::Stale(LiveBookRecoveryFailure {
                key: record.key.clone(),
                reason: "Recovery epoch is not accepting deltas".to_string(),
            });
        }
        if record
            .buffered_deltas
            .last()
            .is_some_and(|last| ingress.ingress_ordinal <= last.ingress_ordinal)
        {
            let failure = LiveBookRecoveryFailure {
                key: record.key.clone(),
                reason: "Non-monotonic ingress ordinal".to_string(),
            };
            let action = schedule_websocket_failure(
                record,
                "Non-monotonic ingress ordinal",
                now,
                &self.config,
            );
            if let Some(action) = &action {
                state.pending_actions.push(action.clone());
            }
            let action = action.unwrap_or(LiveBookRecoveryAction::RestFallback(failure));
            return BufferDeltaResult::Rejected(action);
        }
        if record.buffered_deltas.len() == self.config.max_buffered_frames
            || encoded_len == usize::MAX
            || record.buffered_bytes.saturating_add(encoded_len) > self.config.max_buffered_bytes
        {
            let failure = LiveBookRecoveryFailure {
                key: record.key.clone(),
                reason: "Recovery delta buffer limit exceeded".to_string(),
            };
            let action = schedule_websocket_failure(
                record,
                "Recovery delta buffer limit exceeded",
                now,
                &self.config,
            );
            if let Some(action) = &action {
                state.pending_actions.push(action.clone());
            }
            let action = action.unwrap_or(LiveBookRecoveryAction::RestFallback(failure));
            return BufferDeltaResult::Rejected(action);
        }

        record.buffer_started_at.get_or_insert(now);
        record.buffered_bytes += encoded_len;
        record.buffered_deltas.push(ingress);
        BufferDeltaResult::Buffered
    }

    /// Accepts the exact replacement snapshot and establishes its ordinal fence.
    #[must_use]
    pub fn accept_snapshot(&self, ingress: MarketIngress, now: Duration) -> AcceptSnapshotResult {
        let MarketWsMessage::Book(snapshot) = &ingress.message else {
            return AcceptSnapshotResult::Unmanaged(ingress);
        };
        let asset_id = snapshot.asset_id;
        let mut state = self.lock_state();
        let Some(record) = state.records.get_mut(&asset_id) else {
            return AcceptSnapshotResult::Unmanaged(ingress);
        };
        if deferred_reconnect_accepts(record, &ingress) {
            if record
                .pending_ws_takeover
                .as_ref()
                .is_none_or(|pending| ingress.ingress_ordinal > pending.ingress_ordinal)
            {
                record.pending_ws_takeover = Some(ingress);
            }
            return AcceptSnapshotResult::Deferred;
        }
        if ingress.shard_id != record.key.shard_id
            || ingress.connection_epoch != record.key.connection_epoch
            || ingress.ingress_ordinal <= record.key.barrier_ordinal
            || record
                .rest_cut_ordinal
                .is_some_and(|cut| ingress.ingress_ordinal <= cut)
        {
            return AcceptSnapshotResult::Stale(stale_failure(record, &ingress));
        }
        if !matches!(
            record.status,
            LiveBookRecoveryStatus::AwaitingSnapshot
                | LiveBookRecoveryStatus::AwaitingRest
                | LiveBookRecoveryStatus::AwaitingCommit {
                    source: LiveBookRecoverySource::Rest,
                    ..
                }
                | LiveBookRecoveryStatus::AwaitingWebSocketAfterRest
        ) {
            return AcceptSnapshotResult::Stale(LiveBookRecoveryFailure {
                key: record.key.clone(),
                reason: "Recovery epoch is not awaiting a snapshot".to_string(),
            });
        }

        if matches!(
            record.status,
            LiveBookRecoveryStatus::AwaitingCommit {
                source: LiveBookRecoverySource::Rest,
                ..
            }
        ) {
            let Some(ticket) = record.commit_ticket.as_ref() else {
                return AcceptSnapshotResult::Stale(LiveBookRecoveryFailure {
                    key: record.key.clone(),
                    reason: "REST recovery commit is missing its permit".to_string(),
                });
            };
            match ticket.try_supersede() {
                Ok(()) => {}
                Err(BookRecoveryCommitState::Committing | BookRecoveryCommitState::Applied) => {
                    if record
                        .pending_ws_takeover
                        .as_ref()
                        .is_none_or(|pending| ingress.ingress_ordinal > pending.ingress_ordinal)
                    {
                        record.pending_ws_takeover = Some(ingress);
                    }
                    return AcceptSnapshotResult::Deferred;
                }
                Err(state) => {
                    return AcceptSnapshotResult::Stale(LiveBookRecoveryFailure {
                        key: record.key.clone(),
                        reason: format!(
                            "REST recovery commit cannot be superseded from state {}",
                            state.as_str(),
                        ),
                    });
                }
            }
            log::info!(
                "book_recovery_superseded asset_id={} recovery_epoch={} connection_epoch={} shard_id={} source=rest ordinal={} replacement_source=websocket elapsed_ms={}",
                record.key.asset_id,
                record.key.recovery_epoch,
                record.key.connection_epoch,
                record.key.shard_id,
                ingress.ingress_ordinal,
                now.saturating_sub(record.started_at).as_millis(),
            );
        }

        let snapshot_ordinal = ingress.ingress_ordinal;
        let buffered_bytes = record.buffered_bytes;
        let mut buffered_deltas = std::mem::take(&mut record.buffered_deltas);
        buffered_deltas.retain(|delta| delta.ingress_ordinal > snapshot_ordinal);
        buffered_deltas.sort_by_key(|delta| delta.ingress_ordinal);
        record.buffered_bytes = 0;
        record.buffer_started_at = None;
        record.status = LiveBookRecoveryStatus::AwaitingCommit {
            snapshot_ordinal,
            source: LiveBookRecoverySource::WebSocket,
        };
        record.commit_started_at = Some(now);
        let commit_ticket = BookRecoveryCommitTicket::new();
        record.commit_ticket = Some(commit_ticket.clone());
        record.rest_cut_ordinal = None;
        record.pending_ws_takeover = None;
        log::info!(
            "book_recovery_snapshot_received asset_id={} recovery_epoch={} connection_epoch={} shard_id={} source=websocket ordinal={} elapsed_ms={} buffered_count={} buffered_bytes={}",
            record.key.asset_id,
            record.key.recovery_epoch,
            record.key.connection_epoch,
            record.key.shard_id,
            snapshot_ordinal,
            now.saturating_sub(record.started_at).as_millis(),
            buffered_deltas.len(),
            buffered_bytes,
        );

        AcceptSnapshotResult::Commit(LiveBookRecoveryBatch {
            key: record.key.clone(),
            snapshot: ingress,
            buffered_deltas,
            source: LiveBookRecoverySource::WebSocket,
            commit_ticket,
            recovery: self.clone(),
        })
    }

    /// Accepts a REST snapshot only while the second-timeout fallback is current.
    #[must_use]
    pub fn accept_rest_snapshot(
        &self,
        key: &LiveBookRecoveryKey,
        snapshot: PolymarketBookSnapshot,
        snapshot_ordinal: u64,
        now: Duration,
    ) -> Option<LiveBookRecoveryBatch> {
        let mut state = self.lock_state();
        let record = state.records.get_mut(&key.asset_id)?;
        if record.key != *key
            || !matches!(
                record.status,
                LiveBookRecoveryStatus::AwaitingRest
                    | LiveBookRecoveryStatus::AwaitingWebSocketAfterRest
            )
        {
            return None;
        }
        if snapshot_ordinal < key.barrier_ordinal
            || record
                .rest_cut_ordinal
                .is_some_and(|cut| snapshot_ordinal <= cut)
        {
            return None;
        }
        let buffered_bytes = record.buffered_bytes;
        let mut buffered_deltas = std::mem::take(&mut record.buffered_deltas);
        buffered_deltas.retain(|delta| delta.ingress_ordinal > snapshot_ordinal);
        buffered_deltas.sort_by_key(|delta| delta.ingress_ordinal);
        record.buffered_bytes = 0;
        record.buffer_started_at = None;
        record.status = LiveBookRecoveryStatus::AwaitingCommit {
            snapshot_ordinal,
            source: LiveBookRecoverySource::Rest,
        };
        record.commit_started_at = Some(now);
        let commit_ticket = BookRecoveryCommitTicket::new();
        record.commit_ticket = Some(commit_ticket.clone());
        record.rest_cut_ordinal = Some(snapshot_ordinal);
        record.pending_ws_takeover = None;
        log::info!(
            "book_recovery_snapshot_received asset_id={} recovery_epoch={} connection_epoch={} shard_id={} source=rest ordinal={} elapsed_ms={} buffered_count={} buffered_bytes={}",
            record.key.asset_id,
            record.key.recovery_epoch,
            record.key.connection_epoch,
            record.key.shard_id,
            snapshot_ordinal,
            now.saturating_sub(record.started_at).as_millis(),
            buffered_deltas.len(),
            buffered_bytes,
        );
        Some(LiveBookRecoveryBatch {
            key: key.clone(),
            snapshot: MarketIngress {
                message: MarketWsMessage::Book(snapshot),
                shard_id: key.shard_id,
                connection_epoch: key.connection_epoch,
                ingress_ordinal: snapshot_ordinal,
            },
            buffered_deltas,
            source: LiveBookRecoverySource::Rest,
            commit_ticket,
            recovery: self.clone(),
        })
    }

    /// Accepts a REST snapshot for its currently waiting asset record.
    #[must_use]
    pub fn accept_rest_snapshot_current(
        &self,
        snapshot: PolymarketBookSnapshot,
        snapshot_ordinal: u64,
        now: Duration,
    ) -> Option<LiveBookRecoveryBatch> {
        let key = self
            .lock_state()
            .records
            .get(&snapshot.asset_id)?
            .key
            .clone();
        self.accept_rest_snapshot(&key, snapshot, snapshot_ordinal, now)
    }

    /// Returns whether no recovery record is currently active.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.lock_state().records.is_empty()
    }

    /// Releases post-snapshot deltas only after the exact managed-cache ACK.
    pub fn acknowledge(
        &self,
        key: &LiveBookRecoveryKey,
        snapshot_ordinal: u64,
        source: LiveBookRecoverySource,
        now: Duration,
    ) -> Option<LiveBookRecoveryAck> {
        let mut state = self.lock_state();
        let record = state.records.get(&key.asset_id)?;
        if record.key != *key
            || !matches!(
                record.status,
                LiveBookRecoveryStatus::AwaitingCommit {
                    snapshot_ordinal: active_ordinal,
                    source: active_source,
                } if active_ordinal == snapshot_ordinal && active_source == source
            )
        {
            return None;
        }
        if record.commit_ticket.as_ref()?.state() != BookRecoveryCommitState::Applied {
            return None;
        }

        if matches!(
            record.deferred_action,
            Some(DeferredRecoveryAction::Cancel { .. })
        ) {
            let record = state.records.shift_remove(&key.asset_id)?;
            let Some(DeferredRecoveryAction::Cancel { reason }) = record.deferred_action else {
                unreachable!("checked cancellation tombstone")
            };
            let failure = LiveBookRecoveryFailure {
                key: record.key,
                reason,
            };
            let _ = self
                .terminal_tx
                .send(LiveBookRecoveryTerminal::Failed(failure.clone()));
            return Some(LiveBookRecoveryAck::Discarded(failure));
        }

        if matches!(
            record.deferred_action,
            Some(DeferredRecoveryAction::Reconnect { .. })
        ) && record.pending_ws_takeover.is_some()
        {
            let record = state.records.get_mut(&key.asset_id)?;
            let snapshot = record
                .pending_ws_takeover
                .take()
                .expect("checked pending WebSocket takeover");
            let release = LiveBookRecoveryRelease {
                key: record.key.clone(),
                buffered_deltas: Vec::new(),
            };
            let mut deferred_release = LiveBookRecoveryRelease {
                key: release.key.clone(),
                buffered_deltas: Vec::new(),
            };
            let action = apply_deferred_action(record, &mut deferred_release, &self.config);
            debug_assert!(
                action.is_none(),
                "deferred reconnect does not emit an action"
            );
            let batch = begin_websocket_commit(record, snapshot, now, self.clone());
            return Some(LiveBookRecoveryAck::Takeover {
                release,
                batch: Box::new(batch),
            });
        }

        if source == LiveBookRecoverySource::Rest {
            let record = state.records.get_mut(&key.asset_id)?;
            if record.deferred_action.is_none()
                && let Some(snapshot) = record.pending_ws_takeover.take()
            {
                let release = LiveBookRecoveryRelease {
                    key: record.key.clone(),
                    buffered_deltas: Vec::new(),
                };
                let batch = begin_websocket_commit(record, snapshot, now, self.clone());
                return Some(LiveBookRecoveryAck::Takeover {
                    release,
                    batch: Box::new(batch),
                });
            }
            record.status = LiveBookRecoveryStatus::AwaitingWebSocketAfterRest;
            record.started_at = now;
            record.commit_started_at = None;
            record.commit_ticket = None;
            record
                .buffered_deltas
                .retain(|delta| delta.ingress_ordinal > snapshot_ordinal);
            record
                .buffered_deltas
                .sort_by_key(|delta| delta.ingress_ordinal);
            let mut release = LiveBookRecoveryRelease {
                key: record.key.clone(),
                buffered_deltas: Vec::new(),
            };
            if let Some(action) = apply_deferred_action(record, &mut release, &self.config) {
                state.pending_actions.push(action);
            }
            return Some(LiveBookRecoveryAck::Released(release));
        }

        if record.deferred_action.is_some() {
            let record = state.records.get_mut(&key.asset_id)?;
            let mut release = LiveBookRecoveryRelease {
                key: record.key.clone(),
                buffered_deltas: Vec::new(),
            };
            if let Some(action) = apply_deferred_action(record, &mut release, &self.config) {
                state.pending_actions.push(action);
            }
            return Some(LiveBookRecoveryAck::Released(release));
        }
        let mut record = state.records.shift_remove(&key.asset_id)?;
        record
            .buffered_deltas
            .sort_by_key(|delta| delta.ingress_ordinal);
        let release = LiveBookRecoveryRelease {
            key: record.key,
            buffered_deltas: record.buffered_deltas,
        };
        let _ = self
            .terminal_tx
            .send(LiveBookRecoveryTerminal::Applied(release.key.clone()));
        Some(LiveBookRecoveryAck::Released(release))
    }

    /// Schedules retry for the exact epoch after a transient commit-path failure.
    #[must_use]
    pub fn reject_commit(
        &self,
        key: &LiveBookRecoveryKey,
        snapshot_ordinal: u64,
        source: LiveBookRecoverySource,
        now: Duration,
        reason: impl Into<String>,
    ) -> Option<LiveBookRecoveryAction> {
        let mut state = self.lock_state();
        let record = state.records.get_mut(&key.asset_id)?;
        if record.key != *key
            || !matches!(
                record.status,
                LiveBookRecoveryStatus::AwaitingCommit {
                    snapshot_ordinal: active_ordinal,
                    source: active_source,
                } if active_ordinal == snapshot_ordinal && active_source == source
            )
        {
            return None;
        }
        let reason = reason.into();
        if matches!(
            record.deferred_action,
            Some(DeferredRecoveryAction::Cancel { .. })
        ) {
            let record = state.records.shift_remove(&key.asset_id)?;
            let Some(DeferredRecoveryAction::Cancel { reason }) = record.deferred_action else {
                unreachable!("checked cancellation tombstone")
            };
            let failure = LiveBookRecoveryFailure {
                key: record.key,
                reason,
            };
            let action = LiveBookRecoveryAction::Cancelled(failure.clone());
            let _ = self
                .terminal_tx
                .send(LiveBookRecoveryTerminal::Failed(failure));
            return Some(action);
        }
        if matches!(
            record.deferred_action,
            Some(DeferredRecoveryAction::Reconnect { .. })
        ) {
            let mut release = LiveBookRecoveryRelease {
                key: record.key.clone(),
                buffered_deltas: Vec::new(),
            };
            if let Some(action) = apply_deferred_action(record, &mut release, &self.config) {
                state.pending_actions.push(action);
            }
            return None;
        }
        if let Some(ticket) = &record.commit_ticket
            && ticket.state() == BookRecoveryCommitState::Pending
        {
            let _ = ticket.try_cancel();
        }
        if source == LiveBookRecoverySource::Rest {
            clear_transient_state(record);
            record.status = LiveBookRecoveryStatus::AwaitingRest;
            record.started_at = now;
            return None;
        }

        let action = schedule_websocket_failure(record, reason, now, &self.config);
        if let Some(action) = &action {
            state.pending_actions.push(action.clone());
        }
        action
    }

    /// Moves the exact still-desired recovery into adapter-owned reconnect backoff.
    #[must_use]
    pub fn retry(
        &self,
        key: &LiveBookRecoveryKey,
        reason: impl Into<String>,
        now: Duration,
    ) -> Option<LiveBookRecoveryAction> {
        let mut state = self.lock_state();
        let record = state.records.get_mut(&key.asset_id)?;
        if record.key != *key
            || matches!(
                record.status,
                LiveBookRecoveryStatus::Cancelled { .. }
                    | LiveBookRecoveryStatus::Quarantined { .. }
            )
        {
            return None;
        }
        let reason = reason.into();
        if record
            .commit_ticket
            .as_ref()
            .is_some_and(|ticket| ticket.state() != BookRecoveryCommitState::Pending)
        {
            defer_action(
                record,
                DeferredRecoveryAction::Retry {
                    retry_at: now.saturating_add(self.config.retry_backoff),
                    reason: reason.clone(),
                },
            );
            return Some(LiveBookRecoveryAction::ReconnectShard(
                LiveBookRecoveryFailure {
                    key: record.key.clone(),
                    reason,
                },
            ));
        }
        if let Some(ticket) = record.commit_ticket.take() {
            let _ = ticket.try_cancel();
        }
        let action = schedule_websocket_failure(record, reason, now, &self.config);
        if let Some(action) = &action {
            state.pending_actions.push(action.clone());
        }
        action
    }

    /// Cancels the exact epoch without releasing its buffered deltas.
    #[must_use]
    pub fn cancel(
        &self,
        key: &LiveBookRecoveryKey,
        reason: impl Into<String>,
    ) -> Option<LiveBookRecoveryAction> {
        let mut state = self.lock_state();
        let record = state.records.get_mut(&key.asset_id)?;
        if record.key != *key {
            return None;
        }
        let reason = reason.into();
        if let Some(ticket) = &record.commit_ticket {
            match ticket.try_cancel() {
                Ok(()) => {}
                Err(BookRecoveryCommitState::Committing | BookRecoveryCommitState::Applied) => {
                    record.deferred_action = Some(DeferredRecoveryAction::Cancel {
                        reason: reason.clone(),
                    });
                    record.buffered_deltas.clear();
                    record.buffered_bytes = 0;
                    record.buffer_started_at = None;
                    record.pending_ws_takeover = None;
                    return Some(LiveBookRecoveryAction::Cancelled(LiveBookRecoveryFailure {
                        key: record.key.clone(),
                        reason,
                    }));
                }
                Err(_) => {}
            }
        }
        record.status = LiveBookRecoveryStatus::Cancelled {
            reason: reason.clone(),
        };
        record.buffered_deltas.clear();
        record.buffered_bytes = 0;
        record.buffer_started_at = None;
        record.pending_ws_takeover = None;
        let failure = LiveBookRecoveryFailure {
            key: record.key.clone(),
            reason,
        };
        log::info!(
            "book_recovery_cancelled asset_id={} recovery_epoch={} connection_epoch={} shard_id={} source=unknown ordinal={} reason={}",
            failure.key.asset_id,
            failure.key.recovery_epoch,
            failure.key.connection_epoch,
            failure.key.shard_id,
            failure.key.barrier_ordinal,
            failure.reason,
        );
        let _ = self
            .terminal_tx
            .send(LiveBookRecoveryTerminal::Failed(failure.clone()));
        Some(LiveBookRecoveryAction::Cancelled(failure))
    }

    /// Cancels the active recovery for an asset released by its final owner.
    #[must_use]
    pub fn cancel_current(
        &self,
        asset_id: &str,
        reason: impl Into<String>,
    ) -> Option<LiveBookRecoveryFailure> {
        let key = {
            let mut state = self.lock_state();
            let asset_id = Ustr::from(asset_id);
            state.regression_episodes.shift_remove(&asset_id);
            state.records.get(&asset_id)?.key.clone()
        };
        match self.cancel(&key, reason)? {
            LiveBookRecoveryAction::Cancelled(failure) => Some(failure),
            _ => unreachable!("cancel returns only Cancelled actions"),
        }
    }

    /// Re-arms every active recovery on one shard for the newly installed connection.
    #[must_use]
    pub fn resume_after_reconnect(
        &self,
        shard_id: u64,
        connection_epoch: u64,
        barrier_ordinal: u64,
        now: Duration,
    ) -> Vec<LiveBookRecoveryKey> {
        let mut state = self.lock_state();
        let mut keys = Vec::new();
        for record in state.records.values_mut() {
            if record.key.shard_id != shard_id
                || matches!(
                    record.status,
                    LiveBookRecoveryStatus::Cancelled { .. }
                        | LiveBookRecoveryStatus::Quarantined { .. }
                )
            {
                continue;
            }
            if record
                .commit_ticket
                .as_ref()
                .is_some_and(|ticket| ticket.state() != BookRecoveryCommitState::Pending)
            {
                let replaced = defer_action(
                    record,
                    DeferredRecoveryAction::Reconnect {
                        connection_epoch,
                        barrier_ordinal,
                        now,
                    },
                );
                if replaced {
                    record.buffered_deltas.clear();
                    record.buffered_bytes = 0;
                    record.buffer_started_at = None;
                    record.pending_ws_takeover = None;
                }
                continue;
            }
            if let Some(ticket) = record.commit_ticket.take() {
                let _ = ticket.try_cancel();
            }
            record.key.connection_epoch = connection_epoch;
            record.key.barrier_ordinal = barrier_ordinal;
            record.status = LiveBookRecoveryStatus::AwaitingSnapshot;
            record.started_at = now;
            record.commit_started_at = None;
            record.buffered_deltas.clear();
            record.buffered_bytes = 0;
            record.buffer_started_at = None;
            record.rest_cut_ordinal = None;
            record.pending_ws_takeover = None;
            record.deferred_action = None;
            keys.push(record.key.clone());
        }
        keys.sort_by_key(|key| key.asset_id);
        keys
    }

    /// Fences all older epochs for a shard and returns deterministically sorted cancellations.
    #[must_use]
    pub fn fence_connection(
        &self,
        shard_id: u64,
        connection_epoch: u64,
    ) -> Vec<LiveBookRecoveryAction> {
        let mut state = self.lock_state();
        let mut asset_ids = state
            .records
            .iter()
            .filter_map(|(asset_id, record)| {
                (record.key.shard_id == shard_id && record.key.connection_epoch < connection_epoch)
                    .then_some(*asset_id)
            })
            .collect::<Vec<_>>();
        asset_ids.sort_unstable();

        let mut actions = Vec::with_capacity(asset_ids.len());
        for asset_id in asset_ids {
            if let Some(record) = state.records.get_mut(&asset_id) {
                if record
                    .commit_ticket
                    .as_ref()
                    .is_some_and(|ticket| ticket.state() != BookRecoveryCommitState::Pending)
                {
                    defer_action(record, DeferredRecoveryAction::Fence { connection_epoch });
                    continue;
                }
                let reason = format!("Connection superseded by epoch {connection_epoch}");
                record.status = LiveBookRecoveryStatus::Cancelled {
                    reason: reason.clone(),
                };
                record.buffered_deltas.clear();
                record.buffered_bytes = 0;
                record.buffer_started_at = None;
                record.pending_ws_takeover = None;
                if let Some(ticket) = record.commit_ticket.take() {
                    let _ = ticket.try_cancel();
                }
                actions.push(LiveBookRecoveryAction::Cancelled(LiveBookRecoveryFailure {
                    key: record.key.clone(),
                    reason,
                }));
            }
        }
        for action in &actions {
            if let LiveBookRecoveryAction::Cancelled(failure) = action {
                let _ = self
                    .terminal_tx
                    .send(LiveBookRecoveryTerminal::Failed(failure.clone()));
            }
        }
        actions
    }

    /// Advances timeout states using caller-supplied monotonic time.
    #[must_use]
    pub fn poll_timeouts(&self, now: Duration) -> Vec<LiveBookRecoveryAction> {
        let mut state = self.lock_state();
        let mut actions = std::mem::take(&mut state.pending_actions);

        for record in state.records.values_mut() {
            if matches!(
                record.deferred_action,
                Some(DeferredRecoveryAction::Cancel { .. })
            ) {
                continue;
            }
            if record.buffer_started_at.is_some_and(|started_at| {
                now.saturating_sub(started_at) >= self.config.buffer_timeout
            }) {
                if record
                    .commit_ticket
                    .as_ref()
                    .is_some_and(|ticket| ticket.state() != BookRecoveryCommitState::Pending)
                {
                    defer_action(
                        record,
                        DeferredRecoveryAction::Retry {
                            retry_at: now.saturating_add(self.config.retry_backoff),
                            reason: "Recovery delta buffer timed out".to_string(),
                        },
                    );
                } else {
                    if let Some(ticket) = record.commit_ticket.take() {
                        let _ = ticket.try_cancel();
                    }
                    if let Some(action) = schedule_websocket_failure(
                        record,
                        "Recovery delta buffer timed out",
                        now,
                        &self.config,
                    ) {
                        actions.push(action);
                    }
                }
                continue;
            }
            match record.status {
                LiveBookRecoveryStatus::AwaitingSnapshot
                | LiveBookRecoveryStatus::AwaitingWebSocketAfterRest
                    if now.saturating_sub(record.started_at) >= self.config.snapshot_timeout =>
                {
                    if let Some(action) = schedule_websocket_failure(
                        record,
                        "Replacement snapshot timed out",
                        now,
                        &self.config,
                    ) {
                        actions.push(action);
                    }
                }
                LiveBookRecoveryStatus::AwaitingCommit { .. }
                    if record.commit_started_at.is_some_and(|started_at| {
                        now.saturating_sub(started_at) >= self.config.commit_timeout
                    }) =>
                {
                    if record
                        .commit_ticket
                        .as_ref()
                        .is_some_and(|ticket| ticket.state() != BookRecoveryCommitState::Pending)
                    {
                        defer_action(
                            record,
                            DeferredRecoveryAction::Retry {
                                retry_at: now.saturating_add(self.config.retry_backoff),
                                reason: "Managed-cache recovery ACK timed out".to_string(),
                            },
                        );
                    } else {
                        if let Some(ticket) = record.commit_ticket.take() {
                            let _ = ticket.try_cancel();
                        }
                        if let Some(action) = schedule_websocket_failure(
                            record,
                            "Managed-cache recovery ACK timed out",
                            now,
                            &self.config,
                        ) {
                            actions.push(action);
                        }
                    }
                }
                _ => {}
            }
        }

        actions.sort_by_key(action_key);
        actions
    }

    /// Returns the stable status for `asset_id`.
    #[must_use]
    pub fn status(&self, asset_id: &str) -> Option<LiveBookRecoveryStatus> {
        self.lock_state()
            .records
            .get(&Ustr::from(asset_id))
            .map(|record| record.status.clone())
    }

    /// Returns whether a final-owner release still requires a new recovery generation.
    #[must_use]
    pub fn needs_owner_rearm(&self, asset_id: &str) -> bool {
        self.lock_state()
            .pending_owner_rearms
            .contains(&Ustr::from(asset_id))
    }

    /// Claims a pending final-owner rearm before its wire recovery is queued.
    pub fn take_owner_rearm(&self, asset_id: &str) -> bool {
        self.lock_state()
            .pending_owner_rearms
            .shift_remove(&Ustr::from(asset_id))
    }

    /// Remembers a real final live-book owner release until rearm is accepted.
    pub fn remember_owner_release(&self, asset_id: &str) {
        self.lock_state()
            .pending_owner_rearms
            .insert(Ustr::from(asset_id));
    }

    /// Claims the single reconnect owner for a shard.
    pub(crate) fn try_claim_shard_reconnect(&self, shard_id: u64) -> bool {
        self.lock_state().reconnecting_shards.insert(shard_id)
    }

    /// Releases a shard reconnect owner after its task exits.
    pub(crate) fn release_shard_reconnect(&self, shard_id: u64) {
        self.lock_state()
            .reconnecting_shards
            .shift_remove(&shard_id);
    }

    /// Atomically retains an owner when late backoff work exists, otherwise releases it.
    ///
    /// Returns `true` when the current owner must run another reconnect cycle.
    pub(crate) fn release_shard_reconnect_if_idle(&self, shard_id: u64) -> bool {
        let mut state = self.lock_state();
        let has_pending_backoff = state.records.values().any(|record| {
            record.key.shard_id == shard_id
                && matches!(record.status, LiveBookRecoveryStatus::Backoff { .. })
        });
        if !has_pending_backoff {
            state.reconnecting_shards.shift_remove(&shard_id);
        }
        has_pending_backoff
    }

    /// Returns the latest retry deadline for every active failure on a shard.
    #[must_use]
    pub(crate) fn shard_reconnect_deadline(&self, shard_id: u64) -> Option<Duration> {
        self.lock_state()
            .records
            .values()
            .filter_map(|record| (record.key.shard_id == shard_id).then_some(&record.status))
            .filter_map(|status| match status {
                LiveBookRecoveryStatus::Backoff { retry_at } => Some(*retry_at),
                _ => None,
            })
            .max()
    }

    /// Returns the exact active recovery key and status under one state lock.
    #[must_use]
    pub fn current_state(
        &self,
        asset_id: &str,
    ) -> Option<(LiveBookRecoveryKey, LiveBookRecoveryStatus)> {
        let state = self.lock_state();
        let record = state.records.get(&Ustr::from(asset_id))?;
        if matches!(
            record.status,
            LiveBookRecoveryStatus::Cancelled { .. } | LiveBookRecoveryStatus::Quarantined { .. }
        ) {
            return None;
        }
        Some((record.key.clone(), record.status.clone()))
    }
}

fn stale_failure(record: &RecoveryRecord, ingress: &MarketIngress) -> LiveBookRecoveryFailure {
    LiveBookRecoveryFailure {
        key: record.key.clone(),
        reason: format!(
            "Stale ingress shard={} connection_epoch={} ordinal={}",
            ingress.shard_id, ingress.connection_epoch, ingress.ingress_ordinal,
        ),
    }
}

fn clear_transient_state(record: &mut RecoveryRecord) {
    record.buffered_deltas.clear();
    record.buffered_bytes = 0;
    record.buffer_started_at = None;
    record.commit_started_at = None;
    record.commit_ticket = None;
    record.rest_cut_ordinal = None;
    record.pending_ws_takeover = None;
}

fn schedule_retry(
    record: &mut RecoveryRecord,
    reason: impl Into<String>,
    now: Duration,
    retry_backoff: Duration,
) -> LiveBookRecoveryAction {
    let reason = reason.into();
    let failure = LiveBookRecoveryFailure {
        key: record.key.clone(),
        reason,
    };
    clear_transient_state(record);
    record.status = LiveBookRecoveryStatus::Backoff {
        retry_at: now.saturating_add(retry_backoff),
    };
    record.deferred_action = None;
    LiveBookRecoveryAction::ReconnectShard(failure)
}

fn schedule_websocket_failure(
    record: &mut RecoveryRecord,
    reason: impl Into<String>,
    now: Duration,
    config: &LiveBookRecoveryConfig,
) -> Option<LiveBookRecoveryAction> {
    let reason = reason.into();
    record.websocket_failures = record.websocket_failures.saturating_add(1);
    if record.websocket_failures < config.max_snapshot_timeouts {
        return Some(schedule_retry(record, reason, now, config.retry_backoff));
    }

    let failure = LiveBookRecoveryFailure {
        key: record.key.clone(),
        reason,
    };
    clear_transient_state(record);
    record.status = LiveBookRecoveryStatus::AwaitingRest;
    record.started_at = now;
    if record.rest_fallback_started {
        None
    } else {
        record.rest_fallback_started = true;
        Some(LiveBookRecoveryAction::RestFallback(failure))
    }
}

fn defer_action(record: &mut RecoveryRecord, action: DeferredRecoveryAction) -> bool {
    let replace = match (&record.deferred_action, &action) {
        (Some(DeferredRecoveryAction::Cancel { .. }), _) => false,
        (_, DeferredRecoveryAction::Cancel { .. }) => true,
        (
            Some(DeferredRecoveryAction::Reconnect {
                connection_epoch: current,
                ..
            }),
            DeferredRecoveryAction::Reconnect {
                connection_epoch: replacement,
                ..
            },
        ) => replacement > current,
        (Some(DeferredRecoveryAction::Reconnect { .. }), _) => false,
        (_, DeferredRecoveryAction::Reconnect { .. }) => true,
        (Some(DeferredRecoveryAction::Fence { .. }), DeferredRecoveryAction::Retry { .. }) => false,
        _ => true,
    };
    if replace {
        record.deferred_action = Some(action);
    }
    replace
}

fn apply_deferred_action(
    record: &mut RecoveryRecord,
    release: &mut LiveBookRecoveryRelease,
    config: &LiveBookRecoveryConfig,
) -> Option<LiveBookRecoveryAction> {
    let action = record.deferred_action.take()?;
    release.buffered_deltas.clear();
    match action {
        DeferredRecoveryAction::Reconnect {
            connection_epoch,
            barrier_ordinal,
            now,
        } => {
            record.commit_started_at = None;
            record.commit_ticket = None;
            record.rest_cut_ordinal = None;
            record.key.connection_epoch = connection_epoch;
            record.key.barrier_ordinal = barrier_ordinal;
            record.status = LiveBookRecoveryStatus::AwaitingSnapshot;
            record.started_at = now;
            record.pending_ws_takeover = None;
            None
        }
        DeferredRecoveryAction::Fence { connection_epoch } => {
            let now = record.commit_started_at.unwrap_or(record.started_at);
            Some(schedule_retry(
                record,
                format!("Connection superseded by epoch {connection_epoch}"),
                now,
                config.retry_backoff,
            ))
        }
        DeferredRecoveryAction::Retry { retry_at, reason } => schedule_websocket_failure(
            record,
            reason,
            retry_at.saturating_sub(config.retry_backoff),
            config,
        ),
        DeferredRecoveryAction::Cancel { .. } => {
            unreachable!("cancellation tombstones are handled before deferred actions")
        }
    }
}

fn deferred_reconnect_accepts(record: &RecoveryRecord, ingress: &MarketIngress) -> bool {
    matches!(
        record.deferred_action,
        Some(DeferredRecoveryAction::Reconnect {
            connection_epoch,
            barrier_ordinal,
            ..
        }) if ingress.shard_id == record.key.shard_id
            && ingress.connection_epoch == connection_epoch
            && ingress.ingress_ordinal > barrier_ordinal
    )
}

fn begin_websocket_commit(
    record: &mut RecoveryRecord,
    snapshot: MarketIngress,
    now: Duration,
    recovery: LiveBookRecovery,
) -> LiveBookRecoveryBatch {
    let snapshot_ordinal = snapshot.ingress_ordinal;
    let buffered_bytes = record.buffered_bytes;
    let mut buffered_deltas = std::mem::take(&mut record.buffered_deltas);
    buffered_deltas.retain(|delta| delta.ingress_ordinal > snapshot_ordinal);
    buffered_deltas.sort_by_key(|delta| delta.ingress_ordinal);
    record.buffered_bytes = 0;
    record.buffer_started_at = None;
    record.status = LiveBookRecoveryStatus::AwaitingCommit {
        snapshot_ordinal,
        source: LiveBookRecoverySource::WebSocket,
    };
    record.commit_started_at = Some(now);
    let commit_ticket = BookRecoveryCommitTicket::new();
    record.commit_ticket = Some(commit_ticket.clone());
    record.rest_cut_ordinal = None;
    record.pending_ws_takeover = None;
    log::info!(
        "book_recovery_snapshot_received asset_id={} recovery_epoch={} connection_epoch={} shard_id={} source=websocket ordinal={} elapsed_ms={} buffered_count={} buffered_bytes={}",
        record.key.asset_id,
        record.key.recovery_epoch,
        record.key.connection_epoch,
        record.key.shard_id,
        snapshot_ordinal,
        now.saturating_sub(record.started_at).as_millis(),
        buffered_deltas.len(),
        buffered_bytes,
    );
    LiveBookRecoveryBatch {
        key: record.key.clone(),
        snapshot,
        buffered_deltas,
        source: LiveBookRecoverySource::WebSocket,
        commit_ticket,
        recovery,
    }
}

fn action_key(action: &LiveBookRecoveryAction) -> (Ustr, u64) {
    let failure = match action {
        LiveBookRecoveryAction::ReconnectShard(failure)
        | LiveBookRecoveryAction::RestFallback(failure)
        | LiveBookRecoveryAction::Quarantined(failure)
        | LiveBookRecoveryAction::Cancelled(failure) => failure,
    };
    (failure.key.asset_id, failure.key.recovery_epoch)
}

fn action_key_for(key: &LiveBookRecoveryKey) -> (Ustr, u64) {
    (key.asset_id, key.recovery_epoch)
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::common::enums::PolymarketOrderSide;
    use crate::websocket::messages::{PolymarketBookLevel, PolymarketQuote, PolymarketQuotes};

    fn config() -> LiveBookRecoveryConfig {
        LiveBookRecoveryConfig {
            max_buffered_frames: 2,
            max_buffered_bytes: 1_024,
            snapshot_timeout: Duration::from_secs(10),
            buffer_timeout: Duration::from_secs(10),
            commit_timeout: Duration::from_secs(5),
            retry_backoff: Duration::from_secs(2),
            max_snapshot_timeouts: 2,
        }
    }

    fn delta(asset_id: &str, ordinal: u64, epoch: u64) -> MarketIngress {
        MarketIngress {
            message: MarketWsMessage::PriceChange(PolymarketQuotes {
                market: Ustr::from("market"),
                price_changes: vec![PolymarketQuote {
                    asset_id: Ustr::from(asset_id),
                    price: "0.50".to_string(),
                    side: PolymarketOrderSide::Buy,
                    size: "10".to_string(),
                    hash: format!("hash-{ordinal}"),
                    best_bid: Some("0.50".to_string()),
                    best_ask: Some("0.51".to_string()),
                }],
                timestamp: ordinal.to_string(),
            }),
            shard_id: 7,
            connection_epoch: epoch,
            ingress_ordinal: ordinal,
        }
    }

    fn snapshot(asset_id: &str, ordinal: u64, epoch: u64) -> MarketIngress {
        MarketIngress {
            message: MarketWsMessage::Book(PolymarketBookSnapshot {
                market: Ustr::from("market"),
                asset_id: Ustr::from(asset_id),
                bids: vec![PolymarketBookLevel {
                    price: "0.49".to_string(),
                    size: "5".to_string(),
                }],
                asks: vec![PolymarketBookLevel {
                    price: "0.51".to_string(),
                    size: "6".to_string(),
                }],
                timestamp: ordinal.to_string(),
                hash: None,
            }),
            shard_id: 7,
            connection_epoch: epoch,
            ingress_ordinal: ordinal,
        }
    }

    #[test]
    fn coalesces_until_exact_commit_ack_and_buffers_both_phases() {
        let recovery = LiveBookRecovery::new(config());
        let key = recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO)[0].clone();

        assert!(matches!(
            recovery.buffer_delta(delta("asset-a", 11, 3)),
            BufferDeltaResult::Buffered
        ));
        let AcceptSnapshotResult::Commit(batch) =
            recovery.accept_snapshot(snapshot("asset-a", 12, 3), Duration::from_secs(1))
        else {
            panic!("expected recovery commit batch");
        };
        assert!(batch.buffered_deltas.is_empty());
        assert!(matches!(
            recovery.buffer_delta(delta("asset-a", 13, 3)),
            BufferDeltaResult::Buffered
        ));
        assert!(
            recovery
                .begin(
                    vec!["asset-a".to_string()],
                    3,
                    7,
                    13,
                    Duration::from_secs(2),
                )
                .is_empty()
        );
        batch.commit_ticket.try_claim().unwrap();
        batch.commit_ticket.complete_applied().unwrap();

        let LiveBookRecoveryAck::Released(release) = recovery
            .acknowledge(
                &key,
                12,
                LiveBookRecoverySource::WebSocket,
                Duration::from_secs(2),
            )
            .expect("exact ACK releases epoch")
        else {
            panic!("WebSocket ACK must release the epoch");
        };
        assert_eq!(release.buffered_deltas.len(), 1);
        assert_eq!(release.buffered_deltas[0].ingress_ordinal, 13);
        assert!(recovery.status("asset-a").is_none());
    }

    #[test]
    fn enforces_frame_and_byte_bounds_without_leaking_delta() {
        let mut limits = config();
        limits.max_buffered_frames = 1;
        let recovery = LiveBookRecovery::new(limits);
        let _ = recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO);

        assert!(matches!(
            recovery.buffer_delta(delta("asset-a", 11, 3)),
            BufferDeltaResult::Buffered
        ));
        assert!(matches!(
            recovery.buffer_delta(delta("asset-a", 12, 3)),
            BufferDeltaResult::Rejected(LiveBookRecoveryAction::ReconnectShard(_))
        ));
        assert!(matches!(
            recovery.status("asset-a"),
            Some(LiveBookRecoveryStatus::Backoff { .. })
        ));

        let mut byte_limits = config();
        byte_limits.max_buffered_bytes = 1;
        let byte_recovery = LiveBookRecovery::new(byte_limits);
        let _ = byte_recovery.begin(vec!["asset-b".to_string()], 3, 7, 10, Duration::ZERO);
        assert!(matches!(
            byte_recovery.buffer_delta(delta("asset-b", 11, 3)),
            BufferDeltaResult::Rejected(LiveBookRecoveryAction::ReconnectShard(_))
        ));
    }

    #[test]
    fn snapshot_ordinal_discards_only_pre_snapshot_and_replays_post_snapshot_in_order() {
        let recovery = LiveBookRecovery::new(config());
        let _ = recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO);
        assert!(matches!(
            recovery.buffer_delta(delta("asset-a", 11, 3)),
            BufferDeltaResult::Buffered
        ));
        assert!(matches!(
            recovery.buffer_delta(delta("asset-a", 13, 3)),
            BufferDeltaResult::Buffered
        ));

        let AcceptSnapshotResult::Commit(batch) =
            recovery.accept_snapshot(snapshot("asset-a", 12, 3), Duration::from_secs(1))
        else {
            panic!("expected recovery commit batch");
        };
        assert_eq!(
            batch
                .buffered_deltas
                .iter()
                .map(|delta| delta.ingress_ordinal)
                .collect::<Vec<_>>(),
            [13]
        );
    }

    #[test]
    fn fences_old_connection_and_returns_sorted_cancellations() {
        let recovery = LiveBookRecovery::new(config());
        let _ = recovery.begin(
            vec!["asset-z".to_string(), "asset-a".to_string()],
            3,
            7,
            10,
            Duration::ZERO,
        );

        let actions = recovery.fence_connection(7, 4);
        let assets = actions
            .iter()
            .map(|action| action_key(action).0)
            .collect::<Vec<_>>();
        assert_eq!(assets, [Ustr::from("asset-a"), Ustr::from("asset-z")]);
        assert!(matches!(
            recovery.status("asset-a"),
            Some(LiveBookRecoveryStatus::Cancelled { .. })
        ));
    }

    #[test]
    fn snapshot_timeout_requests_reconnect_then_rest_and_pending_commit_retries() {
        let recovery = LiveBookRecovery::new(config());
        let _ = recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO);
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(10)).as_slice(),
            [LiveBookRecoveryAction::ReconnectShard(_)]
        ));
        assert!(matches!(
            recovery.status("asset-a"),
            Some(LiveBookRecoveryStatus::Backoff { .. })
        ));
        assert!(
            recovery
                .begin(
                    vec!["asset-a".to_string()],
                    4,
                    7,
                    20,
                    Duration::from_secs(11),
                )
                .is_empty()
        );
        let restarted = recovery.resume_after_reconnect(7, 4, 20, Duration::from_secs(12));
        assert_eq!(restarted.len(), 1);
        assert_eq!(restarted[0].recovery_epoch, 1);
        assert_eq!(restarted[0].connection_epoch, 4);
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(22)).as_slice(),
            [LiveBookRecoveryAction::RestFallback(_)]
        ));
        assert!(matches!(
            recovery.status("asset-a"),
            Some(LiveBookRecoveryStatus::AwaitingRest)
        ));

        let commit_recovery = LiveBookRecovery::new(config());
        let _ = commit_recovery.begin(vec!["asset-b".to_string()], 3, 7, 10, Duration::ZERO);
        assert!(matches!(
            commit_recovery.accept_snapshot(snapshot("asset-b", 11, 3), Duration::from_secs(1),),
            AcceptSnapshotResult::Commit(_)
        ));
        assert!(matches!(
            commit_recovery
                .poll_timeouts(Duration::from_secs(6))
                .as_slice(),
            [LiveBookRecoveryAction::ReconnectShard(_)]
        ));
        assert!(matches!(
            commit_recovery.status("asset-b"),
            Some(LiveBookRecoveryStatus::Backoff { .. })
        ));
    }

    #[test]
    fn websocket_generation_budget_escalates_overflow_after_one_shard_reconnect() {
        let mut bounded = config();
        bounded.max_buffered_frames = 1;
        let recovery = LiveBookRecovery::new(bounded);
        let _ = recovery.begin(
            vec!["asset-b".to_string(), "asset-a".to_string()],
            3,
            7,
            10,
            Duration::ZERO,
        );

        let first_failures = recovery.poll_timeouts(Duration::from_secs(10));
        assert_eq!(first_failures.len(), 2);
        assert!(
            first_failures
                .iter()
                .all(|action| matches!(action, LiveBookRecoveryAction::ReconnectShard(_)))
        );
        assert_eq!(
            first_failures
                .iter()
                .map(|action| match action {
                    LiveBookRecoveryAction::ReconnectShard(failure) => failure.key.shard_id,
                    _ => unreachable!("all first failures request reconnect"),
                })
                .collect::<IndexSet<_>>()
                .len(),
            1,
            "same-shard failures must collapse to one wire reconnect",
        );

        let resumed = recovery.resume_after_reconnect(7, 4, 20, Duration::from_secs(12));
        assert_eq!(resumed.len(), 2);
        for asset_id in ["asset-a", "asset-b"] {
            assert!(matches!(
                recovery.buffer_delta_at(delta(asset_id, 21, 4), Duration::from_secs(13)),
                BufferDeltaResult::Buffered
            ));
            assert!(matches!(
                recovery.buffer_delta_at(delta(asset_id, 22, 4), Duration::from_secs(13)),
                BufferDeltaResult::Rejected(LiveBookRecoveryAction::RestFallback(_))
            ));
        }

        let second_failures = recovery.poll_timeouts(Duration::from_secs(13));
        assert_eq!(second_failures.len(), 2);
        assert!(
            second_failures
                .iter()
                .all(|action| matches!(action, LiveBookRecoveryAction::RestFallback(_)))
        );
        assert_eq!(
            second_failures
                .iter()
                .map(|action| match action {
                    LiveBookRecoveryAction::RestFallback(failure) => failure.key.shard_id,
                    _ => unreachable!("all second failures request REST fallback"),
                })
                .collect::<IndexSet<_>>()
                .len(),
            1,
            "same-shard fallbacks must share one batched REST request",
        );
    }

    #[test]
    fn websocket_generation_budget_escalates_ack_timeout_after_one_reconnect() {
        let recovery = LiveBookRecovery::new(config());
        let _ = recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO);
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(10)).as_slice(),
            [LiveBookRecoveryAction::ReconnectShard(_)]
        ));

        let _ = recovery.resume_after_reconnect(7, 4, 20, Duration::from_secs(12));
        assert!(matches!(
            recovery.accept_snapshot(snapshot("asset-a", 21, 4), Duration::from_secs(13)),
            AcceptSnapshotResult::Commit(_)
        ));
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(18)).as_slice(),
            [LiveBookRecoveryAction::RestFallback(_)]
        ));
        assert!(matches!(
            recovery.status("asset-a"),
            Some(LiveBookRecoveryStatus::AwaitingRest)
        ));
    }

    #[test]
    fn shard_reconnect_owner_coalesces_later_backoff_until_release() {
        let recovery = LiveBookRecovery::new(config());
        let _ = recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO);
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(10)).as_slice(),
            [LiveBookRecoveryAction::ReconnectShard(_)]
        ));
        assert!(recovery.try_claim_shard_reconnect(7));
        assert!(!recovery.try_claim_shard_reconnect(7));

        let _ = recovery.begin(
            vec!["asset-b".to_string()],
            3,
            7,
            10,
            Duration::from_secs(5),
        );
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(15)).as_slice(),
            [LiveBookRecoveryAction::ReconnectShard(_)]
        ));
        assert_eq!(
            recovery.shard_reconnect_deadline(7),
            Some(Duration::from_secs(17))
        );

        recovery.release_shard_reconnect(7);
        assert!(recovery.try_claim_shard_reconnect(7));
        recovery.release_shard_reconnect(7);
    }

    #[test]
    fn shard_reconnect_owner_retains_late_backoff_before_atomic_release() {
        let recovery = LiveBookRecovery::new(config());
        let _ = recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO);
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(10)).as_slice(),
            [LiveBookRecoveryAction::ReconnectShard(_)]
        ));
        assert!(recovery.try_claim_shard_reconnect(7));

        let resumed = recovery.resume_after_reconnect(7, 4, 20, Duration::from_secs(12));
        assert_eq!(resumed.len(), 1);

        let _ = recovery.begin(
            vec!["asset-b".to_string()],
            4,
            7,
            20,
            Duration::from_secs(5),
        );
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(15)).as_slice(),
            [LiveBookRecoveryAction::ReconnectShard(_)]
        ));

        assert!(
            recovery.release_shard_reconnect_if_idle(7),
            "late Backoff must retain the existing reconnect owner"
        );
        assert!(
            !recovery.try_claim_shard_reconnect(7),
            "the retained owner must remain exclusive"
        );

        let resumed = recovery.resume_after_reconnect(7, 5, 30, Duration::from_secs(17));
        assert_eq!(resumed.len(), 2);
        assert!(
            !recovery.release_shard_reconnect_if_idle(7),
            "owner releases only after the shard has no Backoff records"
        );
        assert!(recovery.try_claim_shard_reconnect(7));
        recovery.release_shard_reconnect(7);
    }

    #[test]
    fn stale_epoch_and_non_monotonic_delta_never_enter_commit_batch() {
        let recovery = LiveBookRecovery::new(config());
        let _ = recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO);

        assert!(matches!(
            recovery.buffer_delta(delta("asset-a", 11, 2)),
            BufferDeltaResult::Stale(_)
        ));
        assert!(matches!(
            recovery.buffer_delta(delta("asset-a", 12, 3)),
            BufferDeltaResult::Buffered
        ));
        assert!(matches!(
            recovery.buffer_delta(delta("asset-a", 11, 3)),
            BufferDeltaResult::Rejected(LiveBookRecoveryAction::ReconnectShard(_))
        ));
    }

    #[rstest]
    fn repeated_snapshot_rejection_escalates_to_rest_without_another_reconnect() {
        let recovery = LiveBookRecovery::new(config());
        let first_key =
            recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO)[0].clone();
        let AcceptSnapshotResult::Commit(first_batch) =
            recovery.accept_snapshot(snapshot("asset-a", 11, 3), Duration::from_secs(1))
        else {
            panic!("first snapshot must enter commit");
        };
        assert!(matches!(
            recovery.reject_commit(
                &first_key,
                first_batch.snapshot.ingress_ordinal,
                LiveBookRecoverySource::WebSocket,
                Duration::from_secs(1),
                "snapshot regressed behind adapter watermark",
            ),
            Some(LiveBookRecoveryAction::ReconnectShard(_))
        ));
        let _ = recovery.poll_timeouts(Duration::from_secs(1));

        let resumed = recovery.resume_after_reconnect(7, 4, 20, Duration::from_secs(3));
        assert_eq!(resumed.len(), 1);
        let second_key = resumed[0].clone();
        let AcceptSnapshotResult::Commit(second_batch) =
            recovery.accept_snapshot(snapshot("asset-a", 21, 4), Duration::from_secs(3))
        else {
            panic!("second snapshot must enter commit");
        };
        assert!(matches!(
            recovery.reject_commit(
                &second_key,
                second_batch.snapshot.ingress_ordinal,
                LiveBookRecoverySource::WebSocket,
                Duration::from_secs(3),
                "replacement snapshot still regressed",
            ),
            Some(LiveBookRecoveryAction::RestFallback(_))
        ));
        assert_eq!(
            recovery.status("asset-a"),
            Some(LiveBookRecoveryStatus::AwaitingRest)
        );
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(3)).as_slice(),
            [LiveBookRecoveryAction::RestFallback(_)]
        ));

        let MarketWsMessage::Book(rest_snapshot) = snapshot("asset-a", 22, 4).message else {
            panic!("snapshot helper must return a book");
        };
        let rest_batch = recovery
            .accept_rest_snapshot(&second_key, rest_snapshot, 22, Duration::from_secs(4))
            .expect("REST polling remains active after WebSocket escalation");
        assert!(
            recovery
                .reject_commit(
                    &second_key,
                    rest_batch.snapshot.ingress_ordinal,
                    LiveBookRecoverySource::Rest,
                    Duration::from_secs(4),
                    "REST snapshot also regressed",
                )
                .is_none(),
            "a REST rejection must not reconnect the shard"
        );
        assert_eq!(
            recovery.status("asset-a"),
            Some(LiveBookRecoveryStatus::AwaitingRest)
        );

        let AcceptSnapshotResult::Commit(takeover_batch) =
            recovery.accept_snapshot(snapshot("asset-a", 23, 4), Duration::from_secs(5))
        else {
            panic!("WebSocket takeover remains eligible while REST polling continues");
        };
        assert!(
            recovery
                .reject_commit(
                    &second_key,
                    takeover_batch.snapshot.ingress_ordinal,
                    LiveBookRecoverySource::WebSocket,
                    Duration::from_secs(5),
                    "WebSocket takeover still regressed",
                )
                .is_none(),
            "one recovery epoch must not launch a second REST poller"
        );
        assert!(
            recovery.poll_timeouts(Duration::from_secs(5)).is_empty(),
            "a repeated WebSocket rejection must not enqueue another fallback action"
        );
        assert_eq!(
            recovery.status("asset-a"),
            Some(LiveBookRecoveryStatus::AwaitingRest)
        );
    }

    #[rstest]
    fn timestamp_regression_episode_is_single_shot_until_progress_or_owner_reset() {
        let recovery = LiveBookRecovery::new(config());
        let first = recovery.begin_regression_episode(
            vec!["asset-a".to_string()],
            3,
            7,
            10,
            Duration::ZERO,
        );
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].recovery_epoch, 1);
        assert!(
            recovery
                .begin_regression_episode(
                    vec!["asset-a".to_string()],
                    3,
                    7,
                    11,
                    Duration::from_secs(1),
                )
                .is_empty(),
            "repeated stale ingress must join the active episode"
        );

        let AcceptSnapshotResult::Commit(batch) =
            recovery.accept_snapshot(snapshot("asset-a", 12, 3), Duration::from_secs(2))
        else {
            panic!("episode recovery must accept its replacement snapshot");
        };
        batch.commit_ticket.try_claim().unwrap();
        batch.commit_ticket.complete_applied().unwrap();
        assert!(matches!(
            recovery.acknowledge(
                &first[0],
                batch.snapshot.ingress_ordinal,
                LiveBookRecoverySource::WebSocket,
                Duration::from_secs(2),
            ),
            Some(LiveBookRecoveryAck::Released(_))
        ));
        assert!(recovery.status("asset-a").is_none());
        assert!(
            recovery
                .begin_regression_episode(
                    vec!["asset-a".to_string()],
                    3,
                    7,
                    13,
                    Duration::from_secs(3),
                )
                .is_empty(),
            "ACK completion must not let sustained stale ingress create another generation"
        );

        recovery.note_live_progress("asset-a");
        let second = recovery.begin_regression_episode(
            vec!["asset-a".to_string()],
            3,
            7,
            14,
            Duration::from_secs(4),
        );
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].recovery_epoch, 2);

        let _ = recovery.cancel_current("asset-a", "final live-book owner released");
        let third = recovery.begin_regression_episode(
            vec!["asset-a".to_string()],
            4,
            7,
            1,
            Duration::from_secs(5),
        );
        assert_eq!(third.len(), 1);
        assert_eq!(third[0].recovery_epoch, 3);
    }

    #[test]
    fn reconnect_fences_old_commit_key_and_rearms_entire_shard() {
        let recovery = LiveBookRecovery::new(config());
        let old_key =
            recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO)[0].clone();
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(10)).as_slice(),
            [LiveBookRecoveryAction::ReconnectShard(_)]
        ));
        let new_keys = recovery.resume_after_reconnect(7, 4, 0, Duration::from_secs(11));
        assert_eq!(new_keys.len(), 1);
        assert_eq!(new_keys[0].connection_epoch, 4);
        assert!(
            recovery
                .acknowledge(
                    &old_key,
                    12,
                    LiveBookRecoverySource::WebSocket,
                    Duration::from_secs(11),
                )
                .is_none()
        );
    }

    #[test]
    fn terminal_recovery_advances_asset_epoch_and_fences_old_key() {
        let recovery = LiveBookRecovery::new(config());
        let old_key =
            recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO)[0].clone();
        assert!(matches!(
            recovery.cancel(&old_key, "subscription released"),
            Some(LiveBookRecoveryAction::Cancelled(_))
        ));

        let new_key = recovery.begin(
            vec!["asset-a".to_string()],
            3,
            7,
            20,
            Duration::from_secs(1),
        )[0]
        .clone();

        assert_eq!(new_key.recovery_epoch, old_key.recovery_epoch + 1);
        assert!(
            recovery
                .acknowledge(
                    &old_key,
                    21,
                    LiveBookRecoverySource::WebSocket,
                    Duration::from_secs(2),
                )
                .is_none()
        );
        assert_eq!(
            recovery.status("asset-a"),
            Some(LiveBookRecoveryStatus::AwaitingSnapshot)
        );
    }

    #[test]
    fn rest_fallback_isolates_ws_deltas_until_a_fresh_ws_snapshot_commits() {
        let recovery = LiveBookRecovery::new(config());
        let _ = recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO);
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(10)).as_slice(),
            [LiveBookRecoveryAction::ReconnectShard(_)]
        ));
        let key = recovery.resume_after_reconnect(7, 4, 20, Duration::from_secs(12))[0].clone();
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(22)).as_slice(),
            [LiveBookRecoveryAction::RestFallback(_)]
        ));
        assert!(matches!(
            recovery.buffer_delta(delta("asset-a", 21, 4)),
            BufferDeltaResult::Buffered
        ));
        let MarketWsMessage::Book(rest_snapshot) = snapshot("asset-a", 99, 4).message else {
            panic!("snapshot helper must return a book");
        };
        let batch = recovery
            .accept_rest_snapshot(&key, rest_snapshot, 20, Duration::from_secs(23))
            .expect("current REST fallback accepts snapshot");
        assert_eq!(batch.buffered_deltas.len(), 1);
        assert_eq!(batch.buffered_deltas[0].ingress_ordinal, 21);
        assert!(matches!(
            recovery.buffer_delta(delta("asset-a", 23, 4)),
            BufferDeltaResult::Buffered
        ));
        batch.commit_ticket.try_claim().unwrap();
        batch.commit_ticket.complete_applied().unwrap();

        let LiveBookRecoveryAck::Released(release) = recovery
            .acknowledge(
                &key,
                20,
                LiveBookRecoverySource::Rest,
                Duration::from_secs(24),
            )
            .expect("exact REST ACK releases commit-phase deltas")
        else {
            panic!("REST ACK without takeover must release an empty batch");
        };
        assert!(release.buffered_deltas.is_empty());
        assert!(matches!(
            recovery.status("asset-a"),
            Some(LiveBookRecoveryStatus::AwaitingWebSocketAfterRest)
        ));

        let AcceptSnapshotResult::Commit(ws_batch) =
            recovery.accept_snapshot(snapshot("asset-a", 24, 4), Duration::from_secs(25))
        else {
            panic!("fresh WebSocket snapshot must take over after REST ACK");
        };
        assert!(ws_batch.buffered_deltas.is_empty());
        assert!(matches!(
            recovery.buffer_delta(delta("asset-a", 25, 4)),
            BufferDeltaResult::Buffered
        ));
        ws_batch.commit_ticket.try_claim().unwrap();
        ws_batch.commit_ticket.complete_applied().unwrap();
        let LiveBookRecoveryAck::Released(release) = recovery
            .acknowledge(
                &key,
                24,
                LiveBookRecoverySource::WebSocket,
                Duration::from_secs(26),
            )
            .expect("fresh WebSocket ACK finishes live recovery")
        else {
            panic!("fresh WebSocket ACK must finish recovery");
        };
        assert_eq!(release.buffered_deltas[0].ingress_ordinal, 25);
        assert!(recovery.status("asset-a").is_none());
    }

    #[test]
    fn websocket_snapshot_supersedes_only_pending_rest_generation() {
        let recovery = LiveBookRecovery::new(config());
        let _ = recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO);
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(10)).as_slice(),
            [LiveBookRecoveryAction::ReconnectShard(_)]
        ));
        let key = recovery.resume_after_reconnect(7, 4, 20, Duration::from_secs(12))[0].clone();
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(22)).as_slice(),
            [LiveBookRecoveryAction::RestFallback(_)]
        ));
        let MarketWsMessage::Book(rest_snapshot) = snapshot("asset-a", 99, 4).message else {
            panic!("snapshot helper must return a book");
        };
        let rest_batch = recovery
            .accept_rest_snapshot(&key, rest_snapshot, 20, Duration::from_secs(23))
            .expect("current REST generation accepts snapshot");

        let AcceptSnapshotResult::Commit(ws_batch) =
            recovery.accept_snapshot(snapshot("asset-a", 21, 4), Duration::from_secs(24))
        else {
            panic!("new websocket generation must supersede pending REST");
        };
        assert_eq!(
            rest_batch.commit_ticket.state(),
            BookRecoveryCommitState::Superseded
        );
        assert_eq!(ws_batch.source, LiveBookRecoverySource::WebSocket);
        assert_eq!(
            ws_batch.commit_ticket.state(),
            BookRecoveryCommitState::Pending
        );
    }

    #[test]
    fn claimed_rest_generation_retains_only_newest_ws_takeover_after_cut() {
        let recovery = LiveBookRecovery::new(config());
        let _ = recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO);
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(10)).as_slice(),
            [LiveBookRecoveryAction::ReconnectShard(_)]
        ));
        let key = recovery.resume_after_reconnect(7, 4, 20, Duration::from_secs(12))[0].clone();
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(22)).as_slice(),
            [LiveBookRecoveryAction::RestFallback(_)]
        ));
        let MarketWsMessage::Book(rest_snapshot) = snapshot("asset-a", 99, 4).message else {
            panic!("snapshot helper must return a book");
        };
        let rest_batch = recovery
            .accept_rest_snapshot(&key, rest_snapshot, 20, Duration::from_secs(23))
            .expect("current REST generation accepts snapshot");
        rest_batch.commit_ticket.try_claim().unwrap();

        assert!(matches!(
            recovery.accept_snapshot(snapshot("asset-a", 20, 4), Duration::from_secs(24)),
            AcceptSnapshotResult::Stale(_)
        ));
        assert!(matches!(
            recovery.accept_snapshot(snapshot("asset-a", 21, 4), Duration::from_secs(24)),
            AcceptSnapshotResult::Deferred
        ));
        assert!(matches!(
            recovery.accept_snapshot(snapshot("asset-a", 23, 4), Duration::from_secs(25)),
            AcceptSnapshotResult::Deferred
        ));
        assert!(matches!(
            recovery.status("asset-a"),
            Some(LiveBookRecoveryStatus::AwaitingCommit {
                snapshot_ordinal: 20,
                source: LiveBookRecoverySource::Rest,
            })
        ));
        rest_batch.commit_ticket.complete_applied().unwrap();
        let LiveBookRecoveryAck::Takeover { release, batch } = recovery
            .acknowledge(
                &key,
                20,
                LiveBookRecoverySource::Rest,
                Duration::from_secs(26),
            )
            .expect("REST ACK starts retained WebSocket takeover")
        else {
            panic!("REST ACK must immediately produce the newest WebSocket takeover");
        };
        assert!(release.buffered_deltas.is_empty());
        assert_eq!(batch.snapshot.ingress_ordinal, 23);
        assert_eq!(batch.source, LiveBookRecoverySource::WebSocket);
    }

    #[test]
    fn claimed_rest_commit_preserves_new_connection_takeover_during_shard_reconnect() {
        let recovery = LiveBookRecovery::new(config());
        let _ = recovery.begin(
            vec!["asset-a".to_string(), "asset-b".to_string()],
            3,
            7,
            10,
            Duration::ZERO,
        );
        assert_eq!(recovery.poll_timeouts(Duration::from_secs(10)).len(), 2);
        let keys = recovery.resume_after_reconnect(7, 4, 20, Duration::from_secs(12));
        let key = keys
            .into_iter()
            .find(|key| key.asset_id == Ustr::from("asset-a"))
            .expect("asset-a recovery key");
        assert_eq!(recovery.poll_timeouts(Duration::from_secs(22)).len(), 2);

        let MarketWsMessage::Book(rest_snapshot) = snapshot("asset-a", 99, 4).message else {
            panic!("snapshot helper must return a book");
        };
        let rest_batch = recovery
            .accept_rest_snapshot(&key, rest_snapshot, 20, Duration::from_secs(23))
            .expect("REST fallback accepts snapshot");
        rest_batch.commit_ticket.try_claim().unwrap();

        let resumed = recovery.resume_after_reconnect(7, 5, 30, Duration::from_secs(24));
        assert_eq!(
            resumed.iter().map(|key| key.asset_id).collect::<Vec<_>>(),
            [Ustr::from("asset-b")],
            "asset-a remains protected by its claimed REST commit"
        );
        assert!(matches!(
            recovery.accept_snapshot(snapshot("asset-a", 31, 5), Duration::from_secs(25)),
            AcceptSnapshotResult::Deferred
        ));
        assert!(matches!(
            recovery.buffer_delta_at(delta("asset-a", 32, 5), Duration::from_secs(25)),
            BufferDeltaResult::Buffered
        ));

        rest_batch.commit_ticket.complete_applied().unwrap();
        let LiveBookRecoveryAck::Takeover { release, batch } = recovery
            .acknowledge(
                &key,
                20,
                LiveBookRecoverySource::Rest,
                Duration::from_secs(26),
            )
            .expect("REST ACK starts the retained new-connection takeover")
        else {
            panic!("REST ACK must produce a WebSocket takeover");
        };
        assert!(release.buffered_deltas.is_empty());
        assert_eq!(batch.key.connection_epoch, 5);
        assert_eq!(batch.key.barrier_ordinal, 30);
        assert_eq!(batch.snapshot.ingress_ordinal, 31);
        assert_eq!(batch.buffered_deltas.len(), 1);
        assert_eq!(batch.buffered_deltas[0].ingress_ordinal, 32);
        assert_eq!(batch.source, LiveBookRecoverySource::WebSocket);
        assert!(matches!(
            recovery.status("asset-a"),
            Some(LiveBookRecoveryStatus::AwaitingCommit {
                snapshot_ordinal: 31,
                source: LiveBookRecoverySource::WebSocket,
            })
        ));
        assert!(recovery.poll_timeouts(Duration::from_secs(26)).is_empty());
    }

    #[test]
    fn claimed_commit_defers_reconnect_until_ack() {
        let recovery = LiveBookRecovery::new(config());
        let key = recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO)[0].clone();
        let AcceptSnapshotResult::Commit(batch) =
            recovery.accept_snapshot(snapshot("asset-a", 11, 3), Duration::from_secs(1))
        else {
            panic!("snapshot must enter commit");
        };
        batch.commit_ticket.try_claim().unwrap();

        assert!(
            recovery
                .resume_after_reconnect(7, 4, 20, Duration::from_secs(2))
                .is_empty()
        );
        assert_eq!(recovery.current_state("asset-a").unwrap().0, key);

        batch.commit_ticket.complete_applied().unwrap();
        assert!(matches!(
            recovery.acknowledge(
                &key,
                11,
                LiveBookRecoverySource::WebSocket,
                Duration::from_secs(3),
            ),
            Some(LiveBookRecoveryAck::Released(_))
        ));
        let (resumed, status) = recovery.current_state("asset-a").unwrap();
        assert_eq!(resumed.connection_epoch, 4);
        assert_eq!(resumed.barrier_ordinal, 20);
        assert_eq!(status, LiveBookRecoveryStatus::AwaitingSnapshot);
    }

    #[test]
    fn claimed_commit_defers_fence_and_timeout_until_ack() {
        let recovery = LiveBookRecovery::new(config());
        let key = recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO)[0].clone();
        let AcceptSnapshotResult::Commit(batch) =
            recovery.accept_snapshot(snapshot("asset-a", 11, 3), Duration::from_secs(1))
        else {
            panic!("snapshot must enter commit");
        };
        batch.commit_ticket.try_claim().unwrap();

        assert!(recovery.fence_connection(7, 4).is_empty());
        assert!(recovery.poll_timeouts(Duration::from_secs(6)).is_empty());
        assert!(matches!(
            recovery.status("asset-a"),
            Some(LiveBookRecoveryStatus::AwaitingCommit { .. })
        ));

        batch.commit_ticket.complete_applied().unwrap();
        assert!(matches!(
            recovery.acknowledge(
                &key,
                11,
                LiveBookRecoverySource::WebSocket,
                Duration::from_secs(6),
            ),
            Some(LiveBookRecoveryAck::Released(_))
        ));
        assert!(matches!(
            recovery.status("asset-a"),
            Some(LiveBookRecoveryStatus::Backoff { .. })
        ));
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(7)).as_slice(),
            [LiveBookRecoveryAction::ReconnectShard(_)]
        ));
    }

    #[test]
    fn claimed_commit_timeout_is_applied_only_after_ack() {
        let recovery = LiveBookRecovery::new(config());
        let key = recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO)[0].clone();
        let AcceptSnapshotResult::Commit(batch) =
            recovery.accept_snapshot(snapshot("asset-a", 11, 3), Duration::from_secs(1))
        else {
            panic!("snapshot must enter commit");
        };
        batch.commit_ticket.try_claim().unwrap();

        assert!(recovery.poll_timeouts(Duration::from_secs(6)).is_empty());
        assert!(matches!(
            recovery.status("asset-a"),
            Some(LiveBookRecoveryStatus::AwaitingCommit { .. })
        ));

        batch.commit_ticket.complete_applied().unwrap();
        assert!(matches!(
            recovery.acknowledge(
                &key,
                11,
                LiveBookRecoverySource::WebSocket,
                Duration::from_secs(6),
            ),
            Some(LiveBookRecoveryAck::Released(_))
        ));
        assert!(matches!(
            recovery.status("asset-a"),
            Some(LiveBookRecoveryStatus::Backoff { .. })
        ));
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(7)).as_slice(),
            [LiveBookRecoveryAction::ReconnectShard(_)]
        ));
    }

    #[test]
    fn unsubscribe_tombstone_discards_claimed_commit_ack() {
        let recovery = LiveBookRecovery::new(config());
        let mut terminal = recovery.subscribe_terminal();
        let key = recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO)[0].clone();
        let AcceptSnapshotResult::Commit(batch) =
            recovery.accept_snapshot(snapshot("asset-a", 11, 3), Duration::from_secs(1))
        else {
            panic!("snapshot must enter commit");
        };
        batch.commit_ticket.try_claim().unwrap();

        assert!(
            recovery
                .cancel_current("asset-a", "final owner released")
                .is_some()
        );
        assert_eq!(recovery.current_state("asset-a").unwrap().0, key);
        batch.commit_ticket.complete_applied().unwrap();
        assert!(matches!(
            recovery.acknowledge(
                &key,
                11,
                LiveBookRecoverySource::WebSocket,
                Duration::from_secs(2),
            ),
            Some(LiveBookRecoveryAck::Discarded(_))
        ));
        assert!(recovery.status("asset-a").is_none());
        assert!(matches!(
            terminal.try_recv(),
            Ok(LiveBookRecoveryTerminal::Failed(_))
        ));
    }

    #[test]
    fn owner_readd_supersedes_deferred_cancel_with_new_epoch() {
        let recovery = LiveBookRecovery::new(config());
        let mut terminal_rx = recovery.subscribe_terminal();
        let old_key =
            recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO)[0].clone();
        let AcceptSnapshotResult::Commit(old_batch) =
            recovery.accept_snapshot(snapshot("asset-a", 11, 3), Duration::from_secs(1))
        else {
            panic!("expected old recovery commit batch");
        };
        old_batch
            .commit_ticket
            .try_claim()
            .expect("old commit is claimed before final owner release");
        recovery
            .cancel_current("asset-a", "final owner released")
            .expect("final owner cancellation is deferred");

        let new_keys = recovery.begin(
            vec!["asset-a".to_string()],
            3,
            7,
            11,
            Duration::from_secs(2),
        );

        assert_eq!(new_keys.len(), 1);
        let new_key = &new_keys[0];
        assert!(new_key.recovery_epoch > old_key.recovery_epoch);
        assert!(matches!(
            terminal_rx.try_recv(),
            Ok(LiveBookRecoveryTerminal::Failed(failure)) if failure.key == old_key
        ));

        old_batch
            .commit_ticket
            .complete_applied()
            .expect("already claimed old commit can finish locally");
        assert!(
            recovery
                .acknowledge(
                    &old_key,
                    11,
                    LiveBookRecoverySource::WebSocket,
                    Duration::from_secs(2),
                )
                .is_none(),
            "the superseded ACK key must not install into the new epoch",
        );

        assert!(matches!(
            recovery.buffer_delta(delta("asset-a", 12, 3)),
            BufferDeltaResult::Buffered
        ));
        let AcceptSnapshotResult::Commit(new_batch) =
            recovery.accept_snapshot(snapshot("asset-a", 13, 3), Duration::from_secs(3))
        else {
            panic!("expected new recovery commit batch");
        };
        new_batch.commit_ticket.try_claim().unwrap();
        new_batch.commit_ticket.complete_applied().unwrap();
        assert!(matches!(
            recovery.acknowledge(
                new_key,
                13,
                LiveBookRecoverySource::WebSocket,
                Duration::from_secs(3),
            ),
            Some(LiveBookRecoveryAck::Released(_))
        ));
        assert!(recovery.status("asset-a").is_none());
    }

    #[test]
    fn buffer_timeout_uses_first_buffered_frame_time() {
        let mut bounds = config();
        bounds.snapshot_timeout = Duration::from_secs(100);
        bounds.buffer_timeout = Duration::from_secs(10);
        let recovery = LiveBookRecovery::new(bounds);
        let _ = recovery.begin(vec!["asset-a".to_string()], 3, 7, 10, Duration::ZERO);

        assert!(matches!(
            recovery.buffer_delta_at(delta("asset-a", 11, 3), Duration::from_secs(1)),
            BufferDeltaResult::Buffered
        ));
        assert!(recovery.poll_timeouts(Duration::from_secs(10)).is_empty());
        assert!(matches!(
            recovery.poll_timeouts(Duration::from_secs(11)).as_slice(),
            [LiveBookRecoveryAction::ReconnectShard(_)]
        ));
    }
}
