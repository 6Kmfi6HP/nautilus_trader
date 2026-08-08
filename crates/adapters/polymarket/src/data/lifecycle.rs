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

use std::time::Duration;

use ahash::{AHashMap, AHashSet};
use dashmap::DashMap;
use nautilus_common::{
    live::get_runtime,
    msgbus::{self, TypedHandler},
};
use nautilus_core::AtomicSet;
use nautilus_model::events::PositionEvent;

use super::{
    PolymarketDataClient,
    dispatch::{WsMessageContext, handle_ws_message_with_recovery},
    live_book_recovery_config,
    runtime::{
        live_book_lock, retire_expired_local_instruments, seed_token_meta_from_live_instruments,
    },
};
use crate::{
    data_types::register_polymarket_custom_data,
    resolve::{
        ResolveBatchErrorMode, ResolveWatchSelectionMode, collect_resolve_watch_selection,
        fetch_and_apply_resolutions_by_condition_ids, pause_resolve_watch_entries,
        update_resolve_watchlist_from_position_event,
    },
    websocket::{
        messages::{PolymarketBookLevel, PolymarketBookSnapshot, PolymarketWsMessage},
        pool::RecoverySnapshotSubmissionOutcome,
        recovery::{
            LiveBookRecovery, LiveBookRecoveryAction, LiveBookRecoveryStatus,
            LiveBookRecoveryTerminal,
        },
    },
};

const DEFAULT_BOOK_RECOVERY_RECONNECT_BACKOFF_SECS: [u64; 5] = [30, 60, 120, 240, 600];

fn normalized_reconnect_backoffs(configured: &[u64]) -> Vec<Duration> {
    let mut seconds = if configured.is_empty() {
        DEFAULT_BOOK_RECOVERY_RECONNECT_BACKOFF_SECS.to_vec()
    } else {
        configured.iter().map(|seconds| (*seconds).max(1)).collect()
    };
    seconds.sort_unstable();
    seconds.dedup();
    seconds.into_iter().map(Duration::from_secs).collect()
}

#[derive(Debug)]
struct ReconnectRetryState {
    backoffs: Vec<Duration>,
    next_delay_index: usize,
    deadline: Duration,
    attempts: usize,
}

impl ReconnectRetryState {
    fn new(backoffs: Vec<Duration>, first_deadline: Duration) -> Self {
        debug_assert!(!backoffs.is_empty());
        Self {
            backoffs,
            next_delay_index: 1,
            deadline: first_deadline,
            attempts: 0,
        }
    }

    fn advance_after_failure(&mut self, now: Duration) {
        self.attempts += 1;
        let index = self.next_delay_index.min(self.backoffs.len() - 1);
        self.deadline = now.saturating_add(self.backoffs[index]);
        self.next_delay_index = index.saturating_add(1).min(self.backoffs.len() - 1);
    }

    fn attempt_number(&self) -> usize {
        self.attempts
    }
}

#[derive(Clone, Copy, Debug)]
struct RestAssetPollState {
    recovery_epoch: u64,
    next_poll_at: Duration,
    error_backoff: Duration,
}

impl RestAssetPollState {
    fn new(recovery_epoch: u64, now: Duration, poll_interval: Duration) -> Self {
        Self {
            recovery_epoch,
            next_poll_at: now,
            error_backoff: poll_interval,
        }
    }

    fn mark_success(&mut self, now: Duration, poll_interval: Duration) {
        self.next_poll_at = now.saturating_add(poll_interval);
        self.error_backoff = poll_interval;
    }

    fn mark_error(&mut self, now: Duration, maximum: Duration) {
        self.next_poll_at = now.saturating_add(self.error_backoff);
        self.error_backoff = advance_rest_error_backoff(self.error_backoff, maximum);
    }
}

fn current_epoch_status(
    recovery: &LiveBookRecovery,
    asset_id: &str,
    recovery_epoch: u64,
) -> Option<LiveBookRecoveryStatus> {
    recovery
        .current_state(asset_id)
        .filter(|(key, _)| key.recovery_epoch == recovery_epoch)
        .map(|(_, status)| status)
}

fn rest_poll_owns_status(status: &LiveBookRecoveryStatus) -> bool {
    !matches!(
        status,
        LiveBookRecoveryStatus::Quarantined { .. } | LiveBookRecoveryStatus::Cancelled { .. }
    )
}

fn rest_poll_can_request(status: &LiveBookRecoveryStatus) -> bool {
    matches!(
        status,
        LiveBookRecoveryStatus::AwaitingRest | LiveBookRecoveryStatus::AwaitingWebSocketAfterRest
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecoveryRetryWake {
    Deadline,
    StateChanged,
    Stop,
}

async fn wait_for_recovery_retry(
    cancellation: &tokio_util::sync::CancellationToken,
    terminal_rx: &mut tokio::sync::broadcast::Receiver<LiveBookRecoveryTerminal>,
    delay: Duration,
) -> RecoveryRetryWake {
    tokio::select! {
        biased;
        () = cancellation.cancelled() => RecoveryRetryWake::Stop,
        terminal = terminal_rx.recv() => match terminal {
            Err(tokio::sync::broadcast::error::RecvError::Closed) => RecoveryRetryWake::Stop,
            Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                RecoveryRetryWake::StateChanged
            }
        },
        () = nautilus_common::live::dst::time::sleep(delay) => RecoveryRetryWake::Deadline,
    }
}

fn advance_rest_error_backoff(current: Duration, maximum: Duration) -> Duration {
    current.saturating_mul(2).min(maximum)
}

impl PolymarketDataClient {
    fn ensure_position_event_subscription(&mut self) {
        if self.position_event_handler.is_some() {
            return;
        }

        let watchlist = self.resolve_poll_watchlist.clone();
        let instruments = self.instruments.clone();
        let handler = TypedHandler::from(move |event: &PositionEvent| {
            update_resolve_watchlist_from_position_event(&watchlist, &instruments, event);
        });

        msgbus::subscribe_position_events("events.position.*".into(), handler.clone(), Some(10));
        self.position_event_handler = Some(handler);
    }

    fn clear_position_event_subscription(&mut self) {
        if let Some(handler) = self.position_event_handler.take() {
            msgbus::unsubscribe_position_events("events.position.*".into(), &handler);
        }
    }

    fn spawn_message_handler(
        &mut self,
        mut rx: tokio::sync::mpsc::UnboundedReceiver<PolymarketWsMessage>,
    ) {
        let cancellation = self.cancellation_token.clone();
        let book_recovery = self.book_recovery.clone();
        let ws = self.ws_client.handle();

        seed_token_meta_from_live_instruments(
            self.clock.get_time_ns(),
            &self.instruments,
            &self.token_meta,
        );

        let ctx = WsMessageContext {
            clock: self.clock,
            data_sender: self.data_sender.clone(),
            token_meta: self.token_meta.clone(),
            instruments: self.instruments.clone(),
            gamma_client: self.provider.http_client().clone(),
            clob_public_client: self.clob_public_client.clone(),
            filters: self.provider.filters(),
            order_books: self.order_books.clone(),
            last_quotes: self.last_quotes.clone(),
            live_book_locks: self.live_book_locks.clone(),
            active_quote_subs: self.active_quote_subs.clone(),
            active_delta_subs: self.active_delta_subs.clone(),
            active_trade_subs: self.active_trade_subs.clone(),
            resolve_poll_watchlist: self.resolve_poll_watchlist.clone(),
            resolve_watch_apply_mutex: self.resolve_watch_apply_mutex.clone(),
            pending_snapshot_after_tick_change: self.pending_snapshot_after_tick_change.clone(),
            new_market_inflight_keys: self.new_market_inflight_keys.clone(),
            new_market_fetch_semaphore: self.new_market_fetch_semaphore.clone(),
            rtds_feed: self.rtds_feed.clone(),
            subscribe_new_markets: self.config.subscribe_new_markets,
            drop_quotes_missing_side: self.config.drop_quotes_missing_side,
            new_market_filter: self.config.new_market_filter.clone(),
            cancellation_token: cancellation.clone(),
        };

        let handle = get_runtime().spawn(async move {
            log::debug!("Polymarket message handler started");

            loop {
                tokio::select! {
                    maybe_msg = rx.recv() => {
                        match maybe_msg {
                            Some(msg) => {
                                handle_ws_message_with_recovery(
                                    msg,
                                    &ctx,
                                    &book_recovery,
                                    ws.recovery_now(),
                                );
                            }
                            None => {
                                log::debug!("WebSocket message channel closed");
                                break;
                            }
                        }
                    }
                    () = cancellation.cancelled() => {
                        log::debug!("Polymarket message handler cancelled");
                        break;
                    }
                }
            }

            log::debug!("Polymarket message handler ended");
        });

        self.tasks.push(handle);
    }

    fn spawn_book_recovery_task(&mut self) {
        let cancellation = self.cancellation_token.clone();
        let recovery = self.book_recovery.clone();
        let ws = self.ws_client.handle();
        let clob = self.clob_public_client.clone();
        let reconnect_backoffs =
            normalized_reconnect_backoffs(&self.config.book_recovery_reconnect_backoff_secs);
        let rest_poll_interval = std::time::Duration::from_secs(
            self.config.book_recovery_rest_poll_interval_secs.max(1),
        );
        let rest_error_max = std::time::Duration::from_secs(
            self.config.book_recovery_rest_poll_error_max_secs.max(1),
        );

        let handle = get_runtime().spawn(async move {
            let mut interval = nautilus_common::live::dst::time::interval(
                std::time::Duration::from_millis(100),
            );
            interval.set_missed_tick_behavior(
                nautilus_common::live::dst::time::MissedTickBehavior::Skip,
            );
            loop {
                tokio::select! {
                    biased;
                    () = cancellation.cancelled() => break,
                    _ = interval.tick() => {
                        let actions = recovery.poll_timeouts(ws.recovery_now());
                        let mut reconnects = AHashMap::<u64, Vec<_>>::new();
                        let mut rest_fallbacks = AHashMap::<u64, Vec<_>>::new();
                        for action in actions {
                            match action {
                                LiveBookRecoveryAction::ReconnectShard(failure) => {
                                    reconnects.entry(failure.key.shard_id).or_default().push(failure);
                                }
                                LiveBookRecoveryAction::RestFallback(failure) => {
                                    rest_fallbacks
                                        .entry(failure.key.shard_id)
                                        .or_default()
                                        .push(failure);
                                }
                                LiveBookRecoveryAction::Quarantined(failure) => {
                                    log::error!(
                                        "book_recovery_quarantined asset_id={} recovery_epoch={}: {}",
                                        failure.key.asset_id,
                                        failure.key.recovery_epoch,
                                        failure.reason,
                                    );
                                }
                                LiveBookRecoveryAction::Cancelled(failure) => {
                                    log::debug!(
                                        "book_recovery_cancelled asset_id={} recovery_epoch={}: {}",
                                        failure.key.asset_id,
                                        failure.key.recovery_epoch,
                                        failure.reason,
                                    );
                                }
                            }
                        }

                        let mut reconnects = reconnects.into_iter().collect::<Vec<_>>();
                        reconnects.sort_by_key(|(shard_id, _)| *shard_id);
                        for (shard_id, _) in reconnects {
                            if !recovery.try_claim_shard_reconnect(shard_id) {
                                continue;
                            }
                            let ws = ws.clone();
                            let cancellation = cancellation.clone();
                            let reconnect_backoffs = reconnect_backoffs.clone();
                            let recovery = recovery.clone();
                            let mut terminal_rx = recovery.subscribe_terminal();
                            nautilus_common::live::dst::task::spawn(async move {
                                loop {
                                    'reconnect_attempt: {
                                        let Some(first_deadline) =
                                            recovery.shard_reconnect_deadline(shard_id)
                                        else {
                                            break 'reconnect_attempt;
                                        };
                                        let mut retry = ReconnectRetryState::new(
                                            reconnect_backoffs.clone(),
                                            first_deadline,
                                        );

                                        loop {
                                            let Some(shard_deadline) =
                                                recovery.shard_reconnect_deadline(shard_id)
                                            else {
                                                break 'reconnect_attempt;
                                            };
                                            retry.deadline = retry.deadline.max(shard_deadline);
                                            let delay =
                                                retry.deadline.saturating_sub(ws.recovery_now());
                                            match wait_for_recovery_retry(
                                                &cancellation,
                                                &mut terminal_rx,
                                                delay,
                                            )
                                            .await
                                            {
                                                RecoveryRetryWake::Stop => {
                                                    break 'reconnect_attempt;
                                                }
                                                RecoveryRetryWake::StateChanged => continue,
                                                RecoveryRetryWake::Deadline => {}
                                            }
                                            if cancellation.is_cancelled() {
                                                break 'reconnect_attempt;
                                            }
                                            let now = ws.recovery_now();
                                            let Some(shard_deadline) =
                                                recovery.shard_reconnect_deadline(shard_id)
                                            else {
                                                break 'reconnect_attempt;
                                            };
                                            if shard_deadline > now {
                                                retry.deadline = shard_deadline;
                                                continue;
                                            }
                                            match ws.reconnect_shard(shard_id).await {
                                                Ok(()) => break 'reconnect_attempt,
                                                Err(e) => {
                                                    retry.advance_after_failure(ws.recovery_now());
                                                    log::warn!(
                                                        "book_recovery_reconnect_failed shard_id={shard_id} attempt={}: {e}",
                                                        retry.attempt_number(),
                                                    );
                                                }
                                            }
                                        }
                                    }
                                    if cancellation.is_cancelled() {
                                        recovery.release_shard_reconnect(shard_id);
                                        return;
                                    }
                                    if !recovery.release_shard_reconnect_if_idle(shard_id) {
                                        return;
                                    }
                                }
                            });
                        }

                        let mut rest_fallbacks = rest_fallbacks.into_iter().collect::<Vec<_>>();
                        rest_fallbacks.sort_by_key(|(shard_id, _)| *shard_id);
                        for (shard_id, mut failures) in rest_fallbacks {
                            failures.sort_by_key(|failure| failure.key.asset_id);
                            let ws = ws.clone();
                            let clob = clob.clone();
                            let cancellation = cancellation.clone();
                            let recovery = recovery.clone();
                            let mut terminal_rx = recovery.subscribe_terminal();
                            nautilus_common::live::dst::task::spawn(async move {
                                let now = ws.recovery_now();
                                let mut polls = failures
                                    .iter()
                                    .map(|failure| {
                                        (
                                            failure.key.asset_id,
                                            RestAssetPollState::new(
                                                failure.key.recovery_epoch,
                                                now,
                                                rest_poll_interval,
                                            ),
                                        )
                                    })
                                    .collect::<AHashMap<_, _>>();
                                loop {
                                    if cancellation.is_cancelled() {
                                        return;
                                    }
                                    let now = ws.recovery_now();
                                    polls.retain(|asset_id, poll| {
                                        match current_epoch_status(
                                            &recovery,
                                            asset_id.as_str(),
                                            poll.recovery_epoch,
                                        ) {
                                            Some(status) if rest_poll_owns_status(&status) => {
                                                if !rest_poll_can_request(&status)
                                                    && poll.next_poll_at <= now
                                                {
                                                    poll.next_poll_at =
                                                        now.saturating_add(rest_poll_interval);
                                                }
                                                true
                                            }
                                            _ => false,
                                        }
                                    });
                                    if polls.is_empty() {
                                        return;
                                    }

                                    let mut asset_ids = polls
                                        .iter()
                                        .filter_map(|(asset_id, poll)| {
                                            (poll.next_poll_at <= now
                                                && matches!(
                                                    current_epoch_status(
                                                        &recovery,
                                                        asset_id.as_str(),
                                                        poll.recovery_epoch,
                                                    ),
                                                    Some(
                                                        LiveBookRecoveryStatus::AwaitingRest
                                                            | LiveBookRecoveryStatus::AwaitingWebSocketAfterRest
                                                    )
                                                ))
                                            .then_some(asset_id.as_str().to_string())
                                        })
                                        .collect::<Vec<_>>();
                                    asset_ids.sort_unstable();
                                    if asset_ids.is_empty() {
                                        let deadline = polls
                                            .values()
                                            .map(|poll| poll.next_poll_at)
                                            .min()
                                            .unwrap_or(now);
                                        let delay = deadline.saturating_sub(now);
                                        if matches!(
                                            wait_for_recovery_retry(
                                            &cancellation,
                                            &mut terminal_rx,
                                            delay,
                                            )
                                            .await,
                                            RecoveryRetryWake::Stop
                                        )
                                        {
                                            return;
                                        }
                                        continue;
                                    }

                                    let requests = match ws
                                        .prepare_recovery_snapshot_requests(shard_id, &asset_ids)
                                        .await
                                    {
                                        Ok(requests) => requests,
                                        Err(e) => {
                                            log::warn!(
                                                "book_recovery_rest_cut_failed shard_id={shard_id}: {e}"
                                            );
                                            let completed_at = ws.recovery_now();
                                            for asset_id in &asset_ids {
                                                if let Some(poll) = polls
                                                    .get_mut(&ustr::Ustr::from(asset_id.as_str()))
                                                {
                                                    poll.mark_error(completed_at, rest_error_max);
                                                }
                                            }
                                            continue;
                                        }
                                    };
                                    let mut requests = requests
                                        .into_iter()
                                        .map(|request| (request.key.asset_id, request))
                                        .collect::<AHashMap<_, _>>();
                                    let mut requested_asset_ids = requests
                                        .keys()
                                        .map(|asset_id| asset_id.as_str().to_string())
                                        .collect::<Vec<_>>();
                                    requested_asset_ids.sort_unstable();
                                    if requested_asset_ids.is_empty() {
                                        continue;
                                    }
                                    let refs = requested_asset_ids
                                        .iter()
                                        .map(String::as_str)
                                        .collect::<Vec<_>>();
                                    match clob.get_books(&refs).await {
                                        Ok(books) => {
                                            let snapshots = books
                                                .into_iter()
                                                .filter_map(|book| {
                                                    let asset_id =
                                                        ustr::Ustr::from(book.asset_id.as_str());
                                                    let request = requests.remove(&asset_id)?;
                                                    Some((request, PolymarketBookSnapshot {
                                                        market: ustr::Ustr::from(book.market.as_str()),
                                                        asset_id,
                                                        bids: book
                                                            .bids
                                                            .into_iter()
                                                            .map(|level| PolymarketBookLevel {
                                                                price: level.price,
                                                                size: level.size,
                                                            })
                                                            .collect(),
                                                        asks: book
                                                            .asks
                                                            .into_iter()
                                                            .map(|level| PolymarketBookLevel {
                                                                price: level.price,
                                                                size: level.size,
                                                            })
                                                            .collect(),
                                                        timestamp: book.timestamp,
                                                        hash: Some(book.hash),
                                                    }))
                                                })
                                                .collect();
                                            let outcomes = ws.submit_recovery_snapshots(snapshots).await;
                                            let mut returned_assets = ahash::AHashSet::new();
                                            let completed_at = ws.recovery_now();
                                            for outcome in outcomes {
                                                let asset_id = outcome.asset_id();
                                                returned_assets.insert(asset_id);
                                                match outcome {
                                                    RecoverySnapshotSubmissionOutcome::Submitted(asset_id) => {
                                                        if let Some(poll) = polls.get_mut(&asset_id) {
                                                            poll.mark_success(
                                                                completed_at,
                                                                rest_poll_interval,
                                                            );
                                                        }
                                                        log::debug!(
                                                            "book_recovery_rest_submitted shard_id={shard_id} asset_id={asset_id}"
                                                        );
                                                    }
                                                    RecoverySnapshotSubmissionOutcome::Skipped(asset_id) => {
                                                        if let Some(poll) = polls.get_mut(&asset_id) {
                                                            poll.mark_success(
                                                                completed_at,
                                                                rest_poll_interval,
                                                            );
                                                        }
                                                        log::debug!(
                                                            "REST recovery snapshot lost WS takeover race shard_id={shard_id} asset_id={asset_id}"
                                                        );
                                                    }
                                                    RecoverySnapshotSubmissionOutcome::Failed { asset_id, error: e } => {
                                                        if let Some(poll) = polls.get_mut(&asset_id) {
                                                            poll.mark_error(completed_at, rest_error_max);
                                                        }
                                                        log::warn!(
                                                            "book_recovery_rest_submit_failed shard_id={shard_id} asset_id={asset_id}: {e}"
                                                        );
                                                    }
                                                }
                                            }
                                            for asset_id in &requested_asset_ids {
                                                let asset_id = ustr::Ustr::from(asset_id.as_str());
                                                if !returned_assets.contains(&asset_id) {
                                                    if let Some(poll) = polls.get_mut(&asset_id) {
                                                        poll.mark_error(completed_at, rest_error_max);
                                                    }
                                                    log::warn!(
                                                        "book_recovery_rest_missing shard_id={shard_id} asset_id={asset_id}"
                                                    );
                                                }
                                            }
                                        }
                                        Err(e) => {
                                            log::warn!(
                                                "book_recovery_rest_failed shard_id={shard_id}: {e}"
                                            );
                                            let completed_at = ws.recovery_now();
                                            for asset_id in &requested_asset_ids {
                                                if let Some(poll) =
                                                    polls.get_mut(&ustr::Ustr::from(asset_id.as_str()))
                                                {
                                                    poll.mark_error(completed_at, rest_error_max);
                                                }
                                            }
                                        }
                                    }
                                }
                            });
                        }
                    }
                }
            }
        });
        self.tasks.push(handle);
    }

    pub(super) fn spawn_resolve_poll_task(&mut self) {
        let cancellation = self.cancellation_token.clone();
        let gamma_client = self.provider.http_client().clone();
        let clob_public_client = self.clob_public_client.clone();
        let clock = self.clock;
        let resolve_poll_enabled = self.config.resolve_poll_enabled;
        let interval_secs = self.config.resolve_poll_interval_secs.max(1);
        let grace_secs = self.config.resolve_poll_grace_secs;
        let max_wait_secs = self.config.resolve_poll_max_wait_secs.max(grace_secs);
        let instruments = self.instruments.clone();
        let token_meta = self.token_meta.clone();
        let order_books = self.order_books.clone();
        let last_quotes = self.last_quotes.clone();
        let live_book_locks = self.live_book_locks.clone();
        let book_recovery = self.book_recovery.clone();
        let active_quote_subs = self.active_quote_subs.clone();
        let active_delta_subs = self.active_delta_subs.clone();
        let active_trade_subs = self.active_trade_subs.clone();
        let pending_snapshot_after_tick_change = self.pending_snapshot_after_tick_change.clone();
        let pending_auto_loads = self.pending_auto_loads.clone();
        let ws_open_tokens = self.ws_open_tokens.clone();
        let ws_sub_mutex = self.ws_sub_mutex.clone();
        let ws = self.ws_client.handle();

        let ctx = WsMessageContext {
            clock: self.clock,
            data_sender: self.data_sender.clone(),
            token_meta: self.token_meta.clone(),
            instruments: self.instruments.clone(),
            gamma_client: gamma_client.clone(),
            clob_public_client: clob_public_client.clone(),
            filters: self.provider.filters(),
            order_books: self.order_books.clone(),
            last_quotes: self.last_quotes.clone(),
            live_book_locks: self.live_book_locks.clone(),
            active_quote_subs: self.active_quote_subs.clone(),
            active_delta_subs: self.active_delta_subs.clone(),
            active_trade_subs: self.active_trade_subs.clone(),
            resolve_poll_watchlist: self.resolve_poll_watchlist.clone(),
            resolve_watch_apply_mutex: self.resolve_watch_apply_mutex.clone(),
            pending_snapshot_after_tick_change: self.pending_snapshot_after_tick_change.clone(),
            new_market_inflight_keys: self.new_market_inflight_keys.clone(),
            new_market_fetch_semaphore: self.new_market_fetch_semaphore.clone(),
            rtds_feed: self.rtds_feed.clone(),
            subscribe_new_markets: self.config.subscribe_new_markets,
            drop_quotes_missing_side: self.config.drop_quotes_missing_side,
            new_market_filter: self.config.new_market_filter.clone(),
            cancellation_token: cancellation.clone(),
        };

        let watchlist = self.resolve_poll_watchlist.clone();

        if resolve_poll_enabled {
            log::debug!("Polymarket resolve poll task started");
        } else {
            log::debug!(
                "Polymarket resolve poll task started with resolution fetch disabled; expiry retirement remains active"
            );
        }

        let handle = get_runtime().spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    () = cancellation.cancelled() => break,
                    _ = interval.tick() => {
                        let now_ns = clock.get_time_ns();
                        retire_expired_local_instruments(
                            now_ns,
                            &instruments,
                            &token_meta,
                            &order_books,
                            &last_quotes,
                            &live_book_locks,
                            &book_recovery,
                            &active_quote_subs,
                            &active_delta_subs,
                            &active_trade_subs,
                            &watchlist,
                            &pending_snapshot_after_tick_change,
                            &pending_auto_loads,
                            &ws_open_tokens,
                            &ws_sub_mutex,
                            &ws,
                        )
                        .await;

                        if !resolve_poll_enabled {
                            continue;
                        }

                        let snapshot = watchlist.load();
                        let watched_conditions = snapshot.len();
                        let watched_instruments = snapshot
                            .values()
                            .map(|entry| entry.tracked.len())
                            .sum::<usize>();
                        let selection = collect_resolve_watch_selection(
                            &snapshot,
                            now_ns,
                            grace_secs,
                            max_wait_secs,
                            ResolveWatchSelectionMode::AutoPoll,
                        );
                        drop(snapshot);

                        if !selection.pause_condition_ids.is_empty() {
                            log::warn!(
                                "Polymarket resolve poll paused {} timed-out condition(s) for manual recovery",
                                selection.pause_condition_ids.len(),
                            );
                        }

                        if !selection.condition_ids.is_empty()
                            || !selection.pause_condition_ids.is_empty()
                        {
                            log::debug!(
                                "Polymarket resolve poll selected={} watched_conditions={} watched_instruments={} skipped_not_expired={} timed_out={} paused={} min_ready_in_secs={:?}",
                                selection.condition_ids.len(),
                                watched_conditions,
                                watched_instruments,
                                selection.skipped_not_expired,
                                selection.timed_out_watchlist,
                                selection.paused_watchlist,
                                selection.min_ready_in_secs,
                            );
                        } else if selection.timed_out_watchlist > 0
                            && selection.paused_watchlist > 0
                        {
                            log::debug!(
                                "Polymarket resolve poll waiting for manual recovery: timed_out={} paused={} watched_conditions={watched_conditions}",
                                selection.timed_out_watchlist,
                                selection.paused_watchlist,
                            );
                        }

                        pause_resolve_watch_entries(&watchlist, &selection.pause_condition_ids);

                        let _ = fetch_and_apply_resolutions_by_condition_ids(
                            &gamma_client,
                            &clob_public_client,
                            &ctx.resolve_context(),
                            &selection.condition_ids,
                            ResolveBatchErrorMode::Continue,
                        )
                        .await;
                    }
                }
            }
        });

        self.tasks.push(handle);
    }

    pub(super) async fn await_tasks_with_timeout(&mut self, timeout: tokio::time::Duration) {
        for handle in self.tasks.drain(..) {
            let _ = tokio::time::timeout(timeout, handle).await;
        }
    }

    pub(super) fn start_client(&mut self) {
        log::info!("Starting Polymarket data client: {}", self.client_id);
        self.ensure_position_event_subscription();
    }

    fn fence_live_book_recovery_acks(&self, clear_local_state: bool) {
        let mut instrument_ids = AHashSet::new();
        instrument_ids.extend(self.live_book_locks.iter().map(|entry| *entry.key()));
        instrument_ids.extend(self.order_books.iter().map(|entry| *entry.key()));
        instrument_ids.extend(self.last_quotes.iter().map(|entry| *entry.key()));
        instrument_ids.extend(self.active_quote_subs.load().iter().copied());
        instrument_ids.extend(self.active_delta_subs.load().iter().copied());
        instrument_ids.extend(
            self.pending_snapshot_after_tick_change
                .load()
                .iter()
                .copied(),
        );
        let mut instrument_ids = instrument_ids.into_iter().collect::<Vec<_>>();
        instrument_ids.sort_unstable();

        for instrument_id in instrument_ids {
            let asset_id = self.resolve_token_id(instrument_id).ok();
            let asset_lock = live_book_lock(&self.live_book_locks, instrument_id);
            let _guard = asset_lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(asset_id) = asset_id {
                let _ = self
                    .book_recovery
                    .cancel_current(&asset_id, "Data-client generation cancelled");
            }
            if clear_local_state {
                self.order_books.remove(&instrument_id);
                self.last_quotes.remove(&instrument_id);
                self.active_quote_subs.remove(&instrument_id);
                self.active_delta_subs.remove(&instrument_id);
                self.active_trade_subs.remove(&instrument_id);
                self.pending_snapshot_after_tick_change
                    .remove(&instrument_id);
                self.pending_auto_loads
                    .lock()
                    .expect("pending_auto_loads mutex poisoned")
                    .remove(&instrument_id);
            }
        }
    }

    pub(super) fn stop_client(&mut self) {
        log::info!("Stopping Polymarket data client: {}", self.client_id);
        self.cancellation_token.cancel();
        self.fence_live_book_recovery_acks(false);
        self.is_connected
            .store(false, std::sync::atomic::Ordering::Relaxed);
        self.clear_position_event_subscription();
    }

    pub(super) fn reset_client(&mut self) {
        log::debug!("Resetting Polymarket data client: {}", self.client_id);
        self.cancellation_token.cancel();
        self.fence_live_book_recovery_acks(true);
        self.is_connected
            .store(false, std::sync::atomic::Ordering::Relaxed);

        // Hard reset contract: discard all retained reconnect replay state from
        // the previous generation. Callers must rebuild instrument/data
        // subscriptions after connect().
        // Stop the WS handler path even when reset is called without a graceful disconnect.
        self.ws_client.abort();
        self.ws_client.clear_reconnect_state();
        self.ws_client
            .configure_book_recovery(live_book_recovery_config(&self.config));
        self.book_recovery = self.ws_client.book_recovery();
        self.rtds_feed.abort();
        self.resolve_poll_watchlist.store(AHashMap::new());
        self.clear_position_event_subscription();

        for handle in self.tasks.drain(..) {
            handle.abort();
        }

        self.instruments.store(AHashMap::new());
        self.token_meta.clear();
        self.order_books = std::sync::Arc::new(DashMap::new());
        self.last_quotes = std::sync::Arc::new(DashMap::new());
        self.live_book_locks = std::sync::Arc::new(DashMap::new());

        self.active_quote_subs = std::sync::Arc::new(AtomicSet::new());
        self.active_delta_subs = std::sync::Arc::new(AtomicSet::new());
        self.active_trade_subs = std::sync::Arc::new(AtomicSet::new());
        self.pending_snapshot_after_tick_change = std::sync::Arc::new(AtomicSet::new());
        self.new_market_inflight_keys = std::sync::Arc::new(DashMap::new());
        self.ws_open_tokens = std::sync::Arc::new(AtomicSet::new());
        self.rtds_feed = crate::rtds::PolymarketRtdsFeed::new_with_proxy(
            self.config.rtds_url(),
            self.config.transport_backend,
            self.clock,
            self.data_sender.clone(),
            self.proxy_url.clone(),
        );

        self.pending_auto_loads
            .lock()
            .expect("pending_auto_loads mutex poisoned")
            .clear();
        self.auto_load_scheduled
            .store(false, std::sync::atomic::Ordering::Release);

        self.cancellation_token = tokio_util::sync::CancellationToken::new();
    }

    pub(super) async fn connect_client(&mut self) -> anyhow::Result<()> {
        if self.is_connected() {
            return Ok(());
        }

        self.cancellation_token = tokio_util::sync::CancellationToken::new();
        self.ensure_position_event_subscription();
        register_polymarket_custom_data();

        log::info!("Connecting Polymarket data client");

        log::debug!("Bootstrapping instruments from Gamma API...");
        self.bootstrap_instruments().await?;
        log::debug!(
            "Bootstrap complete, {} instruments loaded",
            self.instruments.load().len(),
        );

        self.ws_client.connect().await?;

        if self.config.subscribe_new_markets {
            log::debug!("Subscribing to new markets...");
            self.ws_client.subscribe_new_markets_feed().await?;
        }

        let rx = self
            .ws_client
            .take_message_receiver()
            .ok_or_else(|| anyhow::anyhow!("WS message receiver not available after connect"))?;

        self.spawn_message_handler(rx);
        self.spawn_book_recovery_task();
        self.spawn_instrument_refresh_task();
        self.spawn_resolve_poll_task();

        // Connect unconditionally: this clears the feed's closing latch from a prior
        // disconnect; without retained subscriptions no RTDS socket is opened.
        self.rtds_feed.connect().await?;

        self.is_connected
            .store(true, std::sync::atomic::Ordering::Relaxed);
        log::info!("Connected Polymarket data client");

        Ok(())
    }

    pub(super) async fn disconnect_client(&mut self) -> anyhow::Result<()> {
        if !self.is_connected() {
            return Ok(());
        }

        log::info!("Disconnecting Polymarket data client");

        self.cancellation_token.cancel();
        self.fence_live_book_recovery_acks(false);
        self.await_tasks_with_timeout(tokio::time::Duration::from_secs(5))
            .await;

        self.ws_client.disconnect().await?;
        self.rtds_feed.disconnect().await;

        self.is_connected
            .store(false, std::sync::atomic::Ordering::Relaxed);
        self.clear_position_event_subscription();
        log::info!("Disconnected Polymarket data client");

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        cell::RefCell,
        rc::Rc,
        sync::{Arc, atomic::Ordering},
    };

    use nautilus_common::{
        cache::Cache,
        clients::{DataClient, ExecutionClient},
        clock::{Clock, TestClock},
        live::runner::{replace_data_event_sender, replace_exec_event_sender},
        messages::{
            DataEvent, ExecutionEvent,
            data::{SubscribeCustomData, UnsubscribeCustomData},
        },
        testing::wait_until_async,
    };
    use nautilus_core::{Params, UUID4, UnixNanos, datetime::NANOSECONDS_IN_SECOND};
    use nautilus_execution::client::core::ExecutionClientCore;
    use nautilus_model::{
        data::{DataType, QuoteTick},
        enums::BookType,
        identifiers::{ClientId, InstrumentId, PositionId, Symbol},
        instruments::{Instrument, InstrumentAny, stubs::binary_option},
        orderbook::OrderBook,
        types::{Currency, Price, Quantity},
    };
    use nautilus_network::{
        retry::RetryConfig,
        websocket::{TransportBackend, proxy::ProxyUrl},
    };
    use nautilus_sandbox::{SandboxExecutionClient, SandboxExecutionClientConfig};
    use rstest::rstest;
    use serde_json::Value;
    use ustr::Ustr;

    use super::{super::NEW_MARKET_FETCH_MAX_CONCURRENCY_CAP, *};
    use crate::{
        common::consts::{POLYMARKET_CLIENT_ID, POLYMARKET_VENUE, WS_DEFAULT_SUBSCRIPTIONS},
        config::PolymarketDataClientConfig,
        data::{instruments::cache_instrument, runtime::retire_local_instrument_state},
        http::{
            clob::PolymarketClobPublicClient, data_api::PolymarketDataApiHttpClient,
            gamma::PolymarketGammaHttpClient,
        },
        resolve::upsert_resolve_watch_entry_from_instrument,
        websocket::{
            messages::PolymarketWsMessage, pool::PolymarketMarketConnectionPool,
            recovery::LiveBookRecoverySource,
        },
    };

    fn make_client_for_reset_test() -> PolymarketDataClient {
        make_client_for_reset_test_with_proxy(None)
    }

    fn make_client_for_reset_test_with_proxy(proxy_url: Option<ProxyUrl>) -> PolymarketDataClient {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
        replace_data_event_sender(tx);

        let gamma = PolymarketGammaHttpClient::new_with_proxy(
            Some("http://localhost".to_string()),
            1,
            RetryConfig::default(),
            proxy_url.clone(),
        )
        .expect("gamma client");
        let clob = PolymarketClobPublicClient::new_with_proxy(
            Some("http://localhost".to_string()),
            1,
            proxy_url.clone(),
        )
        .expect("clob client");
        let data_api = PolymarketDataApiHttpClient::new_with_proxy(
            Some("http://localhost".to_string()),
            1,
            proxy_url.clone(),
        )
        .expect("data api client");
        let ws = PolymarketMarketConnectionPool::new_with_proxy(
            Some("ws://localhost/ws/market".to_string()),
            false,
            TransportBackend::default(),
            WS_DEFAULT_SUBSCRIPTIONS,
            proxy_url.clone(),
        );
        let config = PolymarketDataClientConfig {
            proxy_url: proxy_url
                .as_ref()
                .map(|proxy_url| proxy_url.expose().to_string()),
            ..PolymarketDataClientConfig::default()
        };

        PolymarketDataClient::new_with_proxy(
            ClientId::from("POLY-TEST"),
            config,
            gamma,
            clob,
            data_api,
            ws,
            proxy_url,
        )
    }

    fn make_client_with_fetch_concurrency(concurrency: usize) -> PolymarketDataClient {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
        replace_data_event_sender(tx);

        let gamma = PolymarketGammaHttpClient::new(
            Some("http://localhost".to_string()),
            1,
            RetryConfig::default(),
        )
        .expect("gamma client");
        let clob = PolymarketClobPublicClient::new(Some("http://localhost".to_string()), 1)
            .expect("clob client");
        let data_api = PolymarketDataApiHttpClient::new(Some("http://localhost".to_string()), 1)
            .expect("data api client");
        let ws = PolymarketMarketConnectionPool::new(
            Some("ws://localhost/ws/market".to_string()),
            false,
            TransportBackend::default(),
            WS_DEFAULT_SUBSCRIPTIONS,
        );

        let config = PolymarketDataClientConfig {
            new_market_fetch_max_concurrency: concurrency,
            ..PolymarketDataClientConfig::default()
        };

        PolymarketDataClient::new(
            ClientId::from("POLY-TEST"),
            config,
            gamma,
            clob,
            data_api,
            ws,
        )
    }

    fn rtds_crypto_data_type(symbol: &str) -> DataType {
        let mut metadata = Params::new();
        metadata.insert("symbol".to_string(), Value::String(symbol.to_string()));
        DataType::new("PolymarketRtdsCryptoPrice", Some(metadata), None)
    }

    fn rtds_equity_data_type(symbol: &str) -> DataType {
        let mut metadata = Params::new();
        metadata.insert("symbol".to_string(), Value::String(symbol.to_string()));
        DataType::new("PolymarketRtdsEquityPrice", Some(metadata), None)
    }

    fn seed_expired_instrument(
        client: &PolymarketDataClient,
        raw_symbol: &str,
        condition_id: &str,
    ) -> InstrumentAny {
        let expiration_ns = UnixNanos::from(
            client
                .clock
                .get_time_ns()
                .as_u64()
                .saturating_sub(1_000_000_000),
        );

        seed_instrument(client, raw_symbol, condition_id, expiration_ns)
    }

    fn seed_instrument(
        client: &PolymarketDataClient,
        raw_symbol: &str,
        condition_id: &str,
        expiration_ns: UnixNanos,
    ) -> InstrumentAny {
        let mut binary = binary_option();
        binary.id = InstrumentId::from(format!("{raw_symbol}.POLYMARKET").as_str());
        binary.raw_symbol = Symbol::new(raw_symbol);
        binary.currency = Currency::pUSD();
        binary.activation_ns = UnixNanos::default();
        binary.expiration_ns = expiration_ns;

        let mut info = Params::new();
        info.insert(
            "token_id".to_string(),
            serde_json::Value::String(raw_symbol.to_string()),
        );
        info.insert(
            "condition_id".to_string(),
            serde_json::Value::String(condition_id.to_string()),
        );
        binary.info = Some(info);

        let inst = InstrumentAny::BinaryOption(binary);
        cache_instrument(&client.instruments, &client.token_meta, &inst);
        inst
    }

    fn seed_expired_runtime_state(client: &PolymarketDataClient, inst: &InstrumentAny) {
        let instrument_id = inst.id();

        client.active_quote_subs.insert(instrument_id);
        client.active_delta_subs.insert(instrument_id);
        client.active_trade_subs.insert(instrument_id);
        client
            .ws_open_tokens
            .insert(Ustr::from(inst.raw_symbol().as_str()));
        client
            .pending_snapshot_after_tick_change
            .insert(instrument_id);
        client
            .pending_auto_loads
            .lock()
            .expect("pending_auto_loads mutex poisoned")
            .insert(instrument_id);
        client.order_books.insert(
            instrument_id,
            OrderBook::new(instrument_id, BookType::L2_MBP),
        );
        client.last_quotes.insert(
            instrument_id,
            QuoteTick::new(
                instrument_id,
                Price::from("0.504"),
                Price::from("0.506"),
                Quantity::from("5.00"),
                Quantity::from("8.00"),
                UnixNanos::default(),
                UnixNanos::default(),
            ),
        );
    }

    #[rstest]
    fn reset_cancels_old_generation_and_clears_connection_state() {
        let mut client = make_client_for_reset_test();
        let old_token = client.cancellation_token.clone();
        let instrument = seed_expired_instrument(&client, "0xTOKEN-RESET", "0xCOND-RESET");
        let asset_id = instrument.raw_symbol().as_str().to_string();
        seed_expired_runtime_state(&client, &instrument);
        let old_recovery = client.book_recovery.clone();
        let _ = old_recovery.begin(vec![asset_id.clone()], 3, 7, 10, Duration::ZERO);
        let old_order_books = client.order_books.clone();
        let old_last_quotes = client.last_quotes.clone();
        let old_live_book_locks = client.live_book_locks.clone();
        let old_active_delta_subs = client.active_delta_subs.clone();
        client
            .new_market_inflight_keys
            .insert("btc-updown-5m-1".to_string(), ());
        client.auto_load_scheduled.store(true, Ordering::Release);

        client
            .reset()
            .expect("reset should succeed for in-memory state");

        assert!(old_token.is_cancelled());
        assert!(!client.cancellation_token.is_cancelled());
        assert!(matches!(
            old_recovery.status(&asset_id),
            Some(LiveBookRecoveryStatus::Cancelled { .. })
        ));
        assert!(old_order_books.is_empty());
        assert!(old_last_quotes.is_empty());
        assert!(old_active_delta_subs.is_empty());
        assert!(!Arc::ptr_eq(&old_order_books, &client.order_books));
        assert!(!Arc::ptr_eq(&old_last_quotes, &client.last_quotes));
        assert!(!Arc::ptr_eq(&old_live_book_locks, &client.live_book_locks));

        assert!(client.active_quote_subs.is_empty());
        assert!(client.active_delta_subs.is_empty());
        assert!(client.active_trade_subs.is_empty());
        assert!(client.ws_open_tokens.is_empty());
        assert!(client.new_market_inflight_keys.is_empty());
        assert!(client.pending_snapshot_after_tick_change.is_empty());
        assert!(
            client
                .pending_auto_loads
                .lock()
                .expect("pending_auto_loads mutex poisoned")
                .is_empty()
        );
        assert!(!client.auto_load_scheduled.load(Ordering::Acquire));
    }

    #[rstest]
    fn new_market_fetch_concurrency_clamps_zero_to_one() {
        let client = make_client_with_fetch_concurrency(0);
        assert_eq!(client.new_market_fetch_semaphore.available_permits(), 1);
        assert_eq!(client.config.new_market_fetch_max_concurrency, 1);
    }

    #[rstest]
    fn new_market_fetch_concurrency_clamps_high_value_to_cap() {
        let client = make_client_with_fetch_concurrency(1_000);
        assert_eq!(
            client.new_market_fetch_semaphore.available_permits(),
            NEW_MARKET_FETCH_MAX_CONCURRENCY_CAP,
        );
        assert_eq!(
            client.config.new_market_fetch_max_concurrency,
            NEW_MARKET_FETCH_MAX_CONCURRENCY_CAP,
        );
    }

    #[rstest]
    fn reset_replaces_new_market_inflight_keys_generation() {
        let mut client = make_client_for_reset_test();
        let old_inflight_keys = client.new_market_inflight_keys.clone();

        old_inflight_keys.insert("cond:0xold".to_string(), ());
        client.reset().expect("reset should succeed");

        client
            .new_market_inflight_keys
            .insert("cond:0xold".to_string(), ());
        old_inflight_keys.remove("cond:0xold");

        assert!(
            client.new_market_inflight_keys.contains_key("cond:0xold"),
            "old-generation guard cleanup should not remove reset-generation dedupe keys",
        );
        assert!(
            !Arc::ptr_eq(&old_inflight_keys, &client.new_market_inflight_keys),
            "reset should replace in-flight dedupe map generation",
        );
    }

    #[rstest]
    fn subscribe_unsupported_custom_data_is_ignored() {
        let mut client = make_client_for_reset_test();
        let data_type = DataType::new("UnsupportedPolymarketCustomData", None, None);

        client
            .subscribe(SubscribeCustomData::new(
                Some(*POLYMARKET_CLIENT_ID),
                None,
                data_type,
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ))
            .expect("unsupported custom data subscribe should be ignored");

        assert_eq!(client.rtds_feed.tracked_subscription_count(), 0);
    }

    #[rstest]
    fn unsubscribe_unsupported_custom_data_is_ignored() {
        let mut client = make_client_for_reset_test();
        let data_type = DataType::new("UnsupportedPolymarketCustomData", None, None);

        client
            .unsubscribe(&UnsubscribeCustomData::new(
                Some(*POLYMARKET_CLIENT_ID),
                None,
                data_type,
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ))
            .expect("unsupported custom data unsubscribe should be ignored");

        assert_eq!(client.rtds_feed.tracked_subscription_count(), 0);
    }

    #[rstest]
    fn subscribe_custom_rtds_reuses_single_wire_subscription_for_same_symbol() {
        let mut client = make_client_for_reset_test();
        let crypto_upper = rtds_crypto_data_type("BTCUSDT");
        let crypto_lower = rtds_crypto_data_type("btcusdt");

        client
            .subscribe(SubscribeCustomData::new(
                Some(*POLYMARKET_CLIENT_ID),
                None,
                crypto_upper,
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ))
            .expect("first RTDS subscribe");
        client
            .subscribe(SubscribeCustomData::new(
                Some(*POLYMARKET_CLIENT_ID),
                None,
                crypto_lower,
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ))
            .expect("second RTDS subscribe");

        assert_eq!(client.rtds_feed.tracked_subscription_count(), 1);
        assert_eq!(
            client
                .rtds_feed
                .tracked_data_type_count("crypto_prices:btcusdt"),
            2,
        );
    }

    #[rstest]
    fn unsubscribe_custom_rtds_last_reference_removes_wire_subscription() {
        let mut client = make_client_for_reset_test();
        let equity_data_type = rtds_equity_data_type("AAPL");

        client
            .subscribe(SubscribeCustomData::new(
                Some(*POLYMARKET_CLIENT_ID),
                None,
                equity_data_type.clone(),
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ))
            .expect("RTDS subscribe");

        client
            .unsubscribe(&UnsubscribeCustomData::new(
                Some(*POLYMARKET_CLIENT_ID),
                None,
                equity_data_type,
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ))
            .expect("RTDS unsubscribe");

        assert_eq!(client.rtds_feed.tracked_subscription_count(), 0);
    }

    #[rstest]
    fn reset_replaces_rtds_feed_generation() {
        let mut client = make_client_for_reset_test();
        let old_feed = client.rtds_feed.clone();
        let data_type = rtds_crypto_data_type("btcusdt");

        client
            .subscribe(SubscribeCustomData::new(
                Some(*POLYMARKET_CLIENT_ID),
                None,
                data_type,
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ))
            .expect("RTDS subscribe");

        assert_eq!(old_feed.tracked_subscription_count(), 1);

        client.reset().expect("reset should succeed");

        assert_eq!(client.rtds_feed.tracked_subscription_count(), 0);
        assert_eq!(
            old_feed.tracked_subscription_count(),
            1,
            "old-generation RTDS state should remain isolated from the reset generation",
        );
    }

    #[rstest]
    fn reset_preserves_rtds_proxy_url() {
        const PROXY_URL: &str = "http://reset-user:reset-proxy-secret@127.0.0.1:18090";
        let proxy_url = ProxyUrl::parse(PROXY_URL).unwrap();
        let mut client = make_client_for_reset_test_with_proxy(Some(proxy_url));
        let debug = format!("{client:?}");

        assert_eq!(client.rtds_feed.proxy_url().unwrap().expose(), PROXY_URL);
        assert!(!debug.contains("reset-proxy-secret"));

        client.reset().expect("reset should succeed");

        assert_eq!(client.proxy_url.as_ref().unwrap().expose(), PROXY_URL);
        assert_eq!(client.rtds_feed.proxy_url().unwrap().expose(), PROXY_URL);
    }

    #[rstest]
    #[tokio::test]
    async fn resolve_poll_task_retires_expired_runtime_state_when_auto_poll_disabled() {
        let mut client = make_client_for_reset_test();
        client.config.resolve_poll_enabled = false;
        client.config.resolve_poll_interval_secs = 1;

        let inst = seed_expired_instrument(&client, "0xTOKEN_YES", "0xCOND-POLL");
        upsert_resolve_watch_entry_from_instrument(
            &client.resolve_poll_watchlist,
            &inst,
            PositionId::new("P-1"),
        );

        let instrument_id = inst.id();
        let token_id = Ustr::from(inst.raw_symbol().as_str());
        seed_expired_runtime_state(&client, &inst);

        client.spawn_resolve_poll_task();

        wait_until_async(
            || async { !client.token_meta.contains_key(&Ustr::from("0xTOKEN_YES")) },
            tokio::time::Duration::from_secs(5),
        )
        .await;

        client.cancellation_token.cancel();
        client
            .await_tasks_with_timeout(tokio::time::Duration::from_secs(1))
            .await;

        assert!(!client.active_quote_subs.contains(&instrument_id));
        assert!(!client.active_delta_subs.contains(&instrument_id));
        assert!(!client.active_trade_subs.contains(&instrument_id));
        assert!(!client.ws_open_tokens.contains(&token_id));
        assert!(
            !client
                .pending_snapshot_after_tick_change
                .contains(&instrument_id)
        );
        assert!(
            client
                .pending_auto_loads
                .lock()
                .expect("pending_auto_loads mutex poisoned")
                .is_empty()
        );
        assert!(!client.order_books.contains_key(&instrument_id));
        assert!(!client.last_quotes.contains_key(&instrument_id));
        assert!(!client.token_meta.contains_key(&Ustr::from("0xTOKEN_YES")));
        assert!(client.instruments.load().contains_key(&instrument_id));
        assert!(
            client
                .resolve_poll_watchlist
                .contains_key(&"0xCOND-POLL".to_string())
        );
    }

    #[rstest]
    #[tokio::test]
    async fn resolve_poll_task_removes_unwatched_expired_instrument_from_cache() {
        let mut client = make_client_for_reset_test();
        client.config.resolve_poll_enabled = false;
        client.config.resolve_poll_interval_secs = 1;

        let inst = seed_expired_instrument(&client, "0xTOKEN_PURGED", "0xCOND-PURGED");
        let instrument_id = inst.id();

        seed_expired_runtime_state(&client, &inst);

        client.spawn_resolve_poll_task();

        wait_until_async(
            || async { !client.instruments.load().contains_key(&instrument_id) },
            tokio::time::Duration::from_secs(5),
        )
        .await;

        client.cancellation_token.cancel();
        client
            .await_tasks_with_timeout(tokio::time::Duration::from_secs(1))
            .await;

        assert!(!client.instruments.load().contains_key(&instrument_id));
        assert!(
            !client
                .token_meta
                .contains_key(&Ustr::from("0xTOKEN_PURGED"))
        );
        assert!(!client.order_books.contains_key(&instrument_id));
        assert!(!client.last_quotes.contains_key(&instrument_id));
        assert!(client.resolve_poll_watchlist.load().is_empty());
    }

    #[rstest]
    #[tokio::test]
    async fn resolve_poll_task_bulk_retirement_keeps_only_watchlist_required_state() {
        let mut client = make_client_for_reset_test();
        client.config.resolve_poll_enabled = false;
        client.config.resolve_poll_interval_secs = 1;

        let watched_count = 8usize;
        let unwatched_count = 5usize;

        for index in 0..watched_count {
            let raw_symbol = format!("0xTOKEN_WATCHED_{index}");
            let condition_id = format!("0xCOND-WATCHED-{index}");
            let position_id = format!("P-WATCHED-{index}");
            let inst = seed_expired_instrument(&client, &raw_symbol, &condition_id);

            upsert_resolve_watch_entry_from_instrument(
                &client.resolve_poll_watchlist,
                &inst,
                PositionId::new(position_id.as_str()),
            );

            seed_expired_runtime_state(&client, &inst);
        }

        for index in 0..unwatched_count {
            let raw_symbol = format!("0xTOKEN_PURGED_{index}");
            let condition_id = format!("0xCOND-PURGED-{index}");
            let inst = seed_expired_instrument(&client, &raw_symbol, &condition_id);

            seed_expired_runtime_state(&client, &inst);
        }

        client.spawn_resolve_poll_task();

        wait_until_async(
            || async {
                client.token_meta.is_empty()
                    && client.order_books.is_empty()
                    && client.last_quotes.is_empty()
                    && client.active_quote_subs.is_empty()
                    && client.active_delta_subs.is_empty()
                    && client.active_trade_subs.is_empty()
                    && client.ws_open_tokens.is_empty()
                    && client.pending_snapshot_after_tick_change.is_empty()
                    && client
                        .pending_auto_loads
                        .lock()
                        .expect("pending_auto_loads mutex poisoned")
                        .is_empty()
                    && client.instruments.load().len() == watched_count
                    && client.resolve_poll_watchlist.load().len() == watched_count
            },
            tokio::time::Duration::from_secs(5),
        )
        .await;

        client.cancellation_token.cancel();
        client
            .await_tasks_with_timeout(tokio::time::Duration::from_secs(1))
            .await;

        assert!(client.token_meta.is_empty());
        assert!(client.order_books.is_empty());
        assert!(client.last_quotes.is_empty());
        assert!(client.active_quote_subs.is_empty());
        assert!(client.active_delta_subs.is_empty());
        assert!(client.active_trade_subs.is_empty());
        assert!(client.ws_open_tokens.is_empty());
        assert!(client.pending_snapshot_after_tick_change.is_empty());
        assert!(
            client
                .pending_auto_loads
                .lock()
                .expect("pending_auto_loads mutex poisoned")
                .is_empty()
        );
        assert_eq!(client.instruments.load().len(), watched_count);
        assert_eq!(client.resolve_poll_watchlist.load().len(), watched_count);
    }

    #[rstest]
    #[tokio::test]
    async fn spawn_message_handler_does_not_reseed_token_meta_for_watched_expired_instrument() {
        let mut client = make_client_for_reset_test();
        let inst = seed_expired_instrument(&client, "0xTOKEN_RETAINED", "0xCOND-RETAINED");

        upsert_resolve_watch_entry_from_instrument(
            &client.resolve_poll_watchlist,
            &inst,
            PositionId::new("P-1"),
        );

        let instrument_id = inst.id();
        let token_id = Ustr::from(inst.raw_symbol().as_str());

        retire_local_instrument_state(
            instrument_id,
            &client.instruments,
            &client.token_meta,
            &client.order_books,
            &client.last_quotes,
            &client.live_book_locks,
            &client.book_recovery,
            &client.active_quote_subs,
            &client.active_delta_subs,
            &client.active_trade_subs,
            &client.resolve_poll_watchlist,
            &client.pending_snapshot_after_tick_change,
            &client.pending_auto_loads,
            &client.ws_open_tokens,
            &client.ws_sub_mutex,
            &client.ws_client.handle(),
        )
        .await;

        assert!(client.instruments.load().contains_key(&instrument_id));
        assert!(!client.token_meta.contains_key(&token_id));

        for startup in 1..=2 {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<PolymarketWsMessage>();
            drop(tx);
            client.spawn_message_handler(rx);
            client
                .await_tasks_with_timeout(tokio::time::Duration::from_secs(1))
                .await;

            assert!(
                client.instruments.load().contains_key(&instrument_id),
                "watched expired instrument metadata should remain available until resolution",
            );
            assert!(
                !client.token_meta.contains_key(&token_id),
                "message-handler startup #{startup} must not re-seed token_meta for retained expired instruments",
            );
        }
    }

    // Matches EXPIRED_ENGINE_SWEEP_INTERVAL_NS in crates/adapters/sandbox/src/execution.rs.
    const SANDBOX_SWEEP_INTERVAL_NS: u64 = 60 * NANOSECONDS_IN_SECOND;
    const CHURN_CYCLES: u64 = 5;
    const CHURN_INSTRUMENTS_PER_CYCLE: usize = 4;

    struct ChurnSandbox {
        client: SandboxExecutionClient,
        cache: Rc<RefCell<Cache>>,
        test_clock: Rc<RefCell<TestClock>>,
        rx: tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    }

    fn setup_churn_sandbox() -> ChurnSandbox {
        let cache = Rc::new(RefCell::new(Cache::default()));
        let test_clock = Rc::new(RefCell::new(TestClock::new()));
        let clock: Rc<RefCell<dyn Clock>> = test_clock.clone();

        let config = SandboxExecutionClientConfig::builder()
            .venue(*POLYMARKET_VENUE)
            .build();
        let core = ExecutionClientCore::new(
            config.trader_id,
            ClientId::new("SANDBOX"),
            config.venue,
            config.oms_type,
            config.account_id,
            config.account_type,
            config.base_currency,
            cache.clone(),
        );
        let mut client = SandboxExecutionClient::new(core, config, clock, cache.clone());

        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        replace_exec_event_sender(tx);
        client.start().expect("sandbox client should start");

        ChurnSandbox {
            client,
            cache,
            test_clock,
            rx,
        }
    }

    fn churn_quote(instrument_id: InstrumentId) -> QuoteTick {
        QuoteTick::new(
            instrument_id,
            Price::from("0.504"),
            Price::from("0.506"),
            Quantity::from("5.00"),
            Quantity::from("8.00"),
            UnixNanos::default(),
            UnixNanos::default(),
        )
    }

    // The data-runtime maps and sets that a retired Polymarket instrument must vacate, labelled so
    // a count mismatch names the owner that retained state.
    fn data_runtime_owner_counts(client: &PolymarketDataClient) -> Vec<(&'static str, usize)> {
        vec![
            ("instruments", client.instruments.len()),
            ("token_meta", client.token_meta.len()),
            ("order_books", client.order_books.len()),
            ("last_quotes", client.last_quotes.len()),
            ("active_quote_subs", client.active_quote_subs.len()),
            ("active_delta_subs", client.active_delta_subs.len()),
            ("active_trade_subs", client.active_trade_subs.len()),
            ("ws_open_tokens", client.ws_open_tokens.len()),
            (
                "pending_snapshot_after_tick_change",
                client.pending_snapshot_after_tick_change.len(),
            ),
            (
                "pending_auto_loads",
                client
                    .pending_auto_loads
                    .lock()
                    .expect("pending_auto_loads mutex poisoned")
                    .len(),
            ),
        ]
    }

    // Deterministic owner-count regression for the reported high-churn topology: Polymarket data
    // plus Sandbox execution, streaming quote-only short-lived instruments. Each cycle loads a
    // fresh batch, creates Sandbox matching engines from quotes, advances past expiry, and runs
    // both the Sandbox periodic sweep and the Polymarket expiry retirement. Owner counts (not
    // allocator RSS) are the assertion: `develop` enables mimalloc, whose segment caching means a
    // logical release need not lower resident memory.
    #[rstest]
    #[tokio::test]
    async fn instrument_churn_returns_data_runtime_cache_and_engine_owners_to_baseline() {
        let client = make_client_for_reset_test();
        let mut sandbox = setup_churn_sandbox();

        for cycle in 0..CHURN_CYCLES {
            let sweep_ns = SANDBOX_SWEEP_INTERVAL_NS * (cycle + 1);
            let mut cycle_ids = Vec::with_capacity(CHURN_INSTRUMENTS_PER_CYCLE);

            for index in 0..CHURN_INSTRUMENTS_PER_CYCLE {
                let raw_symbol = format!("0xTOKEN_CHURN_{cycle}_{index}");
                let condition_id = format!("0xCOND-CHURN-{cycle}-{index}");
                let instrument = seed_instrument(
                    &client,
                    &raw_symbol,
                    &condition_id,
                    UnixNanos::from(sweep_ns - 1),
                );
                let instrument_id = instrument.id();

                seed_expired_runtime_state(&client, &instrument);

                let quote = churn_quote(instrument_id);
                sandbox
                    .cache
                    .borrow_mut()
                    .add_instrument(instrument)
                    .expect("instrument should enter the global cache");
                sandbox
                    .client
                    .process_quote_tick(&quote)
                    .expect("quote should create a sandbox matching engine");
                sandbox
                    .cache
                    .borrow_mut()
                    .add_quote(quote)
                    .expect("quote should enter the global cache");

                cycle_ids.push(instrument_id);
            }

            assert_eq!(
                sandbox.client.matching_engine_count(),
                CHURN_INSTRUMENTS_PER_CYCLE,
                "cycle {cycle} should hold one matching engine per streamed instrument",
            );
            assert_eq!(
                sandbox.cache.borrow().instrument_ids(None).len(),
                CHURN_INSTRUMENTS_PER_CYCLE,
                "cycle {cycle} global-cache instruments must not carry earlier cycles",
            );

            // Pins the quote before the sweep so the post-sweep absence check cannot pass vacuously.
            for instrument_id in &cycle_ids {
                assert_eq!(
                    sandbox.cache.borrow().quote(instrument_id),
                    Some(&churn_quote(*instrument_id)),
                    "cycle {cycle} cache should hold the streamed quote for {instrument_id}",
                );
            }

            for (owner, count) in data_runtime_owner_counts(&client) {
                assert_eq!(
                    count, CHURN_INSTRUMENTS_PER_CYCLE,
                    "cycle {cycle} data-runtime {owner} should hold one entry per streamed instrument",
                );
            }

            // Quote-only churn opens no position, so nothing reaches the resolution watchlist and
            // no instrument is retained as watchlist metadata.
            assert_eq!(client.resolve_poll_watchlist.len(), 0);

            let sweep_events = sandbox
                .test_clock
                .borrow_mut()
                .advance_time(UnixNanos::from(sweep_ns), true);
            assert_eq!(
                sweep_events.len(),
                1,
                "cycle {cycle} should release exactly one sandbox expiry sweep",
            );

            for handler in sandbox.test_clock.borrow().match_handlers(sweep_events) {
                handler.run();
            }

            assert_eq!(
                sandbox.client.matching_engine_count(),
                0,
                "cycle {cycle} sandbox sweep should retire every expired quote-only engine",
            );
            assert_eq!(
                sandbox.cache.borrow().instrument_ids(None).len(),
                0,
                "cycle {cycle} sandbox sweep should purge every expired instrument from the cache",
            );

            for instrument_id in &cycle_ids {
                assert!(
                    sandbox.cache.borrow().quote(instrument_id).is_none(),
                    "cycle {cycle} cache quotes should be purged with {instrument_id}",
                );
            }

            retire_expired_local_instruments(
                UnixNanos::from(sweep_ns),
                &client.instruments,
                &client.token_meta,
                &client.order_books,
                &client.last_quotes,
                &client.live_book_locks,
                &client.book_recovery,
                &client.active_quote_subs,
                &client.active_delta_subs,
                &client.active_trade_subs,
                &client.resolve_poll_watchlist,
                &client.pending_snapshot_after_tick_change,
                &client.pending_auto_loads,
                &client.ws_open_tokens,
                &client.ws_sub_mutex,
                &client.ws_client.handle(),
            )
            .await;

            for (owner, count) in data_runtime_owner_counts(&client) {
                assert_eq!(
                    count, 0,
                    "cycle {cycle} retirement should release data-runtime {owner}",
                );
            }

            assert_eq!(client.resolve_poll_watchlist.len(), 0);
        }

        // Neither sweep settles: an expired quote-only instrument has no exposure to close.
        let execution_events: Vec<ExecutionEvent> =
            std::iter::from_fn(|| sandbox.rx.try_recv().ok()).collect();
        assert!(
            execution_events.is_empty(),
            "quote-only churn must not emit execution events, was {execution_events:?}",
        );

        sandbox.client.stop().expect("sandbox client should stop");
    }

    #[rstest]
    fn reconnect_backoff_defaults_keep_full_normalized_schedule() {
        assert_eq!(
            normalized_reconnect_backoffs(&[]),
            [30, 60, 120, 240, 600].map(Duration::from_secs),
        );
        assert_eq!(
            normalized_reconnect_backoffs(&[120, 0, 60, 60]),
            [1, 60, 120].map(Duration::from_secs),
        );
    }

    #[rstest]
    fn reconnect_retry_state_caps_at_final_delay_without_exhausting() {
        let backoffs = normalized_reconnect_backoffs(&[]);
        let mut retry = ReconnectRetryState::new(backoffs, Duration::from_secs(30));

        assert_eq!(retry.deadline, Duration::from_secs(30));
        retry.advance_after_failure(Duration::from_secs(30));
        assert_eq!(retry.deadline, Duration::from_secs(90));
        retry.advance_after_failure(Duration::from_secs(90));
        assert_eq!(retry.deadline, Duration::from_secs(210));
        retry.advance_after_failure(Duration::from_secs(210));
        assert_eq!(retry.deadline, Duration::from_secs(450));
        retry.advance_after_failure(Duration::from_secs(450));
        assert_eq!(retry.deadline, Duration::from_secs(1_050));
        retry.advance_after_failure(Duration::from_secs(1_050));
        assert_eq!(retry.deadline, Duration::from_secs(1_650));
        retry.advance_after_failure(Duration::from_secs(1_650));
        assert_eq!(retry.deadline, Duration::from_secs(2_250));
        assert_eq!(retry.attempt_number(), 6);
    }

    #[rstest]
    fn rest_error_backoff_doubles_from_five_seconds_and_caps_at_sixty() {
        let maximum = Duration::from_secs(60);
        let mut backoff = Duration::from_secs(5);
        let mut observed = Vec::new();
        for _ in 0..5 {
            backoff = advance_rest_error_backoff(backoff, maximum);
            observed.push(backoff.as_secs());
        }

        assert_eq!(observed, [10, 20, 40, 60, 60]);
    }

    #[rstest]
    fn rest_poll_deadlines_advance_independently_and_success_resets_backoff() {
        let poll_interval = Duration::from_secs(5);
        let maximum = Duration::from_secs(60);
        let mut healthy = RestAssetPollState::new(1, Duration::ZERO, poll_interval);
        let mut failing = RestAssetPollState::new(2, Duration::ZERO, poll_interval);

        healthy.mark_success(Duration::from_secs(1), poll_interval);
        failing.mark_error(Duration::from_secs(1), maximum);
        assert_eq!(healthy.next_poll_at, Duration::from_secs(6));
        assert_eq!(healthy.error_backoff, Duration::from_secs(5));
        assert_eq!(failing.next_poll_at, Duration::from_secs(6));
        assert_eq!(failing.error_backoff, Duration::from_secs(10));

        failing.mark_error(Duration::from_secs(6), maximum);
        healthy.mark_success(Duration::from_secs(6), poll_interval);
        assert_eq!(healthy.next_poll_at, Duration::from_secs(11));
        assert_eq!(failing.next_poll_at, Duration::from_secs(16));
        assert_eq!(failing.error_backoff, Duration::from_secs(20));

        failing.mark_success(Duration::from_secs(16), poll_interval);
        assert_eq!(failing.next_poll_at, Duration::from_secs(21));
        assert_eq!(failing.error_backoff, Duration::from_secs(5));
    }

    #[rstest]
    #[case(LiveBookRecoveryStatus::AwaitingRest)]
    #[case(LiveBookRecoveryStatus::AwaitingWebSocketAfterRest)]
    #[case(LiveBookRecoveryStatus::AwaitingSnapshot)]
    #[case(LiveBookRecoveryStatus::Backoff {
        retry_at: Duration::from_secs(30),
    })]
    #[case(LiveBookRecoveryStatus::AwaitingCommit {
        snapshot_ordinal: 10,
        source: LiveBookRecoverySource::Rest,
    })]
    #[case(LiveBookRecoveryStatus::AwaitingCommit {
        snapshot_ordinal: 11,
        source: LiveBookRecoverySource::WebSocket,
    })]
    fn rest_poll_owner_survives_all_current_epoch_commit_states(
        #[case] status: LiveBookRecoveryStatus,
    ) {
        assert!(rest_poll_owns_status(&status));
    }

    #[rstest]
    #[case(LiveBookRecoveryStatus::AwaitingRest)]
    #[case(LiveBookRecoveryStatus::AwaitingWebSocketAfterRest)]
    fn rest_poll_requests_only_in_fallback_states(#[case] status: LiveBookRecoveryStatus) {
        assert!(rest_poll_can_request(&status));
    }

    #[rstest]
    #[tokio::test]
    async fn recovery_terminal_wakes_long_retry_sleep() {
        let recovery = LiveBookRecovery::default();
        let key = recovery
            .begin(vec!["token-a".to_string()], 1, 0, 0, Duration::ZERO)
            .into_iter()
            .next()
            .expect("recovery key");
        let mut terminal_rx = recovery.subscribe_terminal();
        let cancellation = tokio_util::sync::CancellationToken::new();
        let waiter = tokio::spawn(async move {
            wait_for_recovery_retry(&cancellation, &mut terminal_rx, Duration::from_secs(600)).await
        });

        assert!(
            recovery
                .cancel(&key, "Final subscription owner released asset")
                .is_some()
        );
        let wake = nautilus_common::live::dst::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("terminal must wake retry task")
            .expect("retry waiter task");

        assert_eq!(wake, RecoveryRetryWake::StateChanged);
        assert!(current_epoch_status(&recovery, "token-a", key.recovery_epoch).is_none());
    }
}
