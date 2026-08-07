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

//! Runtime-only order book recovery commit protocol.
//!
//! [`BookRecoveryBatch`] carries immutable market-data and epoch fields together with two
//! single-use runtime capabilities: [`BookRecoveryCommitTicket`] arbitrates ownership of the
//! cache commit, and the completion channel returns its terminal result. These capabilities are
//! neither domain payload nor serialized/replayed messages. The ticket's atomic state is the
//! synchronization protocol between the recovery source and data engine; it never mutates the
//! batch's market-data fields.

use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};

use futures::channel::oneshot;
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{data::OrderBookDeltas, identifiers::InstrumentId};

const COMMIT_PENDING: u8 = 0;
const COMMITTING: u8 = 1;
const COMMIT_APPLIED: u8 = 2;
const COMMIT_REJECTED: u8 = 3;
const COMMIT_SUPERSEDED: u8 = 4;
const COMMIT_CANCELLED: u8 = 5;

/// Runtime state of a one-shot recovery commit ticket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BookRecoveryCommitState {
    Pending,
    Committing,
    Applied,
    Rejected,
    Superseded,
    Cancelled,
}

impl BookRecoveryCommitState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Committing => "committing",
            Self::Applied => "applied",
            Self::Rejected => "rejected",
            Self::Superseded => "superseded",
            Self::Cancelled => "cancelled",
        }
    }
}

impl From<u8> for BookRecoveryCommitState {
    fn from(value: u8) -> Self {
        match value {
            COMMIT_PENDING => Self::Pending,
            COMMITTING => Self::Committing,
            COMMIT_APPLIED => Self::Applied,
            COMMIT_REJECTED => Self::Rejected,
            COMMIT_SUPERSEDED => Self::Superseded,
            COMMIT_CANCELLED => Self::Cancelled,
            _ => unreachable!("invalid recovery commit state {value}"),
        }
    }
}

#[derive(Debug)]
struct BookRecoveryCommitTicketInner {
    id: UUID4,
    state: AtomicU8,
}

/// Shared runtime-only, single-use capability for committing a recovery candidate.
///
/// A source may supersede or cancel a pending ticket. Once the data engine has
/// claimed it, ownership cannot be taken over and the claimant must complete it.
/// Clones retain one immutable identity and share only the atomic ownership state;
/// the recovery batch's market-data and epoch fields remain immutable.
#[derive(Clone, Debug)]
pub struct BookRecoveryCommitTicket {
    inner: Arc<BookRecoveryCommitTicketInner>,
}

impl BookRecoveryCommitTicket {
    /// Creates a pending commit ticket with a unique runtime identity.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(BookRecoveryCommitTicketInner {
                id: UUID4::new(),
                state: AtomicU8::new(COMMIT_PENDING),
            }),
        }
    }

    /// Returns the unique identity shared by all clones of this ticket.
    #[must_use]
    pub fn id(&self) -> UUID4 {
        self.inner.id
    }

    /// Returns the current ticket state.
    #[must_use]
    pub fn state(&self) -> BookRecoveryCommitState {
        self.inner.state.load(Ordering::Acquire).into()
    }

    /// Claims a pending ticket for the sole commit attempt.
    ///
    /// # Errors
    ///
    /// Returns the current state when the ticket is no longer pending.
    pub fn try_claim(&self) -> Result<(), BookRecoveryCommitState> {
        self.transition(COMMIT_PENDING, COMMITTING)
    }

    /// Supersedes a pending candidate before it can commit.
    ///
    /// # Errors
    ///
    /// Returns the current state when the ticket is no longer pending.
    pub fn try_supersede(&self) -> Result<(), BookRecoveryCommitState> {
        self.transition(COMMIT_PENDING, COMMIT_SUPERSEDED)
    }

    /// Cancels a pending candidate before it can commit.
    ///
    /// # Errors
    ///
    /// Returns the current state when the ticket is no longer pending.
    pub fn try_cancel(&self) -> Result<(), BookRecoveryCommitState> {
        self.transition(COMMIT_PENDING, COMMIT_CANCELLED)
    }

    /// Marks a claimed ticket as successfully applied.
    ///
    /// # Errors
    ///
    /// Returns the current state when the ticket is not being committed.
    pub fn complete_applied(&self) -> Result<(), BookRecoveryCommitState> {
        self.transition(COMMITTING, COMMIT_APPLIED)
    }

    /// Marks a claimed ticket as rejected without a cache mutation.
    ///
    /// # Errors
    ///
    /// Returns the current state when the ticket is not being committed.
    pub fn complete_rejected(&self) -> Result<(), BookRecoveryCommitState> {
        self.transition(COMMITTING, COMMIT_REJECTED)
    }

    fn transition(&self, current: u8, next: u8) -> Result<(), BookRecoveryCommitState> {
        self.inner
            .state
            .compare_exchange(current, next, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| ())
            .map_err(BookRecoveryCommitState::from)
    }
}

impl Default for BookRecoveryCommitTicket {
    fn default() -> Self {
        Self::new()
    }
}

/// Atomically replaces a managed order book from a recovery snapshot and buffered deltas.
#[derive(Debug)]
pub struct BookRecoveryBatch {
    pub deltas: OrderBookDeltas,
    pub recovery_epoch: u64,
    pub connection_epoch: u64,
    pub expected_ts_last: UnixNanos,
    pub commit_ticket: BookRecoveryCommitTicket,
    pub completion: oneshot::Sender<BookRecoveryCommit>,
}

impl BookRecoveryBatch {
    /// Creates a recovery batch and its completion receiver.
    pub fn new(
        deltas: OrderBookDeltas,
        recovery_epoch: u64,
        connection_epoch: u64,
        expected_ts_last: UnixNanos,
    ) -> (Self, oneshot::Receiver<BookRecoveryCommit>) {
        Self::with_ticket(
            deltas,
            recovery_epoch,
            connection_epoch,
            expected_ts_last,
            BookRecoveryCommitTicket::new(),
        )
    }

    /// Creates a recovery batch with a ticket retained by its source.
    pub fn with_ticket(
        deltas: OrderBookDeltas,
        recovery_epoch: u64,
        connection_epoch: u64,
        expected_ts_last: UnixNanos,
        commit_ticket: BookRecoveryCommitTicket,
    ) -> (Self, oneshot::Receiver<BookRecoveryCommit>) {
        let (completion, receiver) = oneshot::channel();
        (
            Self {
                deltas,
                recovery_epoch,
                connection_epoch,
                expected_ts_last,
                commit_ticket,
                completion,
            },
            receiver,
        )
    }
}

/// Terminal result returned after the managed cache transaction finishes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BookRecoveryCommit {
    Applied {
        instrument_id: InstrumentId,
        recovery_epoch: u64,
        connection_epoch: u64,
        ts_last: UnixNanos,
    },
    Rejected {
        instrument_id: InstrumentId,
        recovery_epoch: u64,
        connection_epoch: u64,
        reason: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cloned_ticket_retains_one_immutable_runtime_identity() {
        let ticket = BookRecoveryCommitTicket::new();
        let retained = ticket.clone();
        let identity = ticket.id();

        assert_eq!(retained.id(), identity);
        assert_ne!(BookRecoveryCommitTicket::new().id(), identity);

        retained.try_cancel().unwrap();
        assert_eq!(ticket.id(), identity);
        assert_eq!(ticket.state(), BookRecoveryCommitState::Cancelled);
        assert_eq!(ticket.try_claim(), Err(BookRecoveryCommitState::Cancelled));
    }

    #[test]
    fn pending_ticket_can_be_superseded_only_once() {
        let ticket = BookRecoveryCommitTicket::new();
        let retained = ticket.clone();

        assert_eq!(ticket.state(), BookRecoveryCommitState::Pending);
        retained.try_supersede().unwrap();
        assert_eq!(ticket.state(), BookRecoveryCommitState::Superseded);
        assert_eq!(ticket.try_claim(), Err(BookRecoveryCommitState::Superseded));
        assert_eq!(
            retained.try_supersede(),
            Err(BookRecoveryCommitState::Superseded)
        );
    }

    #[test]
    fn committing_ticket_cannot_be_superseded_or_cancelled() {
        let ticket = BookRecoveryCommitTicket::new();
        let retained = ticket.clone();

        ticket.try_claim().unwrap();
        assert_eq!(
            retained.try_supersede(),
            Err(BookRecoveryCommitState::Committing)
        );
        assert_eq!(
            retained.try_cancel(),
            Err(BookRecoveryCommitState::Committing)
        );
        ticket.complete_applied().unwrap();
        assert_eq!(retained.state(), BookRecoveryCommitState::Applied);
        assert_eq!(
            ticket.complete_rejected(),
            Err(BookRecoveryCommitState::Applied)
        );
    }
}
