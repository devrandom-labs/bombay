//! The turn a resident lends to a transaction.

use mnesis_store::table::TableEntry;
use tokio::sync::oneshot;

use super::super::sharding::TurnSeat;
use super::super::state_table::CommitEnd;

/// How a transaction gives a turn back.
#[derive(Debug)]
pub(crate) enum LeaseSettlement {
    /// Nothing was written. The resident's row still stands.
    RollbackClean,
    /// The row may have changed, or has a revision the store did not report. The resident
    /// reads it again before its next turn.
    EvictUncertain,
    /// The transaction was dropped while the store may still be applying its commit. A row
    /// read before the commit's end may be outdated by it.
    EvictAbandoned(CommitEnd),
    /// The row as the transaction committed it.
    Commit(Option<TableEntry>),
}

/// What a resident lends: its row, and its right to write it.
pub(crate) struct TurnGrant {
    pub(crate) entry: Option<TableEntry>,
    pub(crate) seat: TurnSeat,
}

/// A transaction's request for a resident's next turn.
pub(crate) struct TurnLeaseRequest {
    granted: oneshot::Sender<TurnGrant>,
    settlement: oneshot::Receiver<LeaseSettlement>,
}

/// The transaction's end of a [`TurnLeaseRequest`].
pub(super) struct AwaitedTurn {
    pub(super) granted: oneshot::Receiver<TurnGrant>,
    pub(super) settlement: oneshot::Sender<LeaseSettlement>,
}

impl TurnLeaseRequest {
    pub(super) fn pair() -> TurnLeasePair {
        let (granted, awaited) = oneshot::channel();
        let (settle, settlement) = oneshot::channel();
        TurnLeasePair {
            request: Self {
                granted,
                settlement,
            },
            awaited: AwaitedTurn {
                granted: awaited,
                settlement: settle,
            },
        }
    }

    /// Whether the transaction ended before the turn began.
    pub(crate) fn is_abandoned(&self) -> bool {
        self.granted.is_closed()
    }

    /// Lend the turn and wait until it is given back.
    pub(crate) async fn lend(self, grant: TurnGrant) -> LeaseSettlement {
        if self.granted.send(grant).is_err() {
            return LeaseSettlement::RollbackClean;
        }
        // A transaction settles every turn it was granted, also when it is dropped. One that
        // was lost some other way may have written.
        match self.settlement.await {
            Ok(LeaseSettlement::EvictAbandoned(commit)) => {
                commit.reached().await;
                LeaseSettlement::EvictUncertain
            }
            Ok(settlement) => settlement,
            Err(_lost) => LeaseSettlement::EvictUncertain,
        }
    }
}

pub(super) struct TurnLeasePair {
    pub(super) request: TurnLeaseRequest,
    pub(super) awaited: AwaitedTurn,
}

/// How far the transaction that holds a turn has got.
#[derive(Clone, Debug)]
enum LeaseStage {
    /// Nothing was sent to the store, or the store refused all of it.
    PreCommit,
    /// The store may be applying the commit.
    CommitInFlight(CommitEnd),
}

/// Whether the row the resident lent is still what the store holds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LentRow {
    Current,
    /// Another writer changed a row of the transaction.
    Outdated,
}

/// One resident's turn, held by a transaction. Dropping it settles by how far the
/// transaction got, so cancelling a transaction anywhere leaves no stale resident.
pub(super) struct EntityTurnLease {
    settlement: Option<oneshot::Sender<LeaseSettlement>>,
    stage: LeaseStage,
    lent: LentRow,
    seat: TurnSeat,
}

impl EntityTurnLease {
    pub(super) const fn new(settlement: oneshot::Sender<LeaseSettlement>, seat: TurnSeat) -> Self {
        Self {
            settlement: Some(settlement),
            stage: LeaseStage::PreCommit,
            lent: LentRow::Current,
            seat,
        }
    }

    pub(super) const fn seat(&self) -> &TurnSeat {
        &self.seat
    }

    pub(super) fn commit_started(&mut self, commit: CommitEnd) {
        self.stage = LeaseStage::CommitInFlight(commit);
    }

    /// The store proved that it applied nothing.
    pub(super) fn commit_refused(&mut self) {
        self.stage = LeaseStage::PreCommit;
    }

    /// The store refused the commit because a row had changed.
    pub(super) fn row_outdated(&mut self) {
        self.stage = LeaseStage::PreCommit;
        self.lent = LentRow::Outdated;
    }

    pub(super) fn settle(mut self, settlement: LeaseSettlement) {
        self.send(settlement);
    }

    fn send(&mut self, settlement: LeaseSettlement) {
        if let Some(resident) = self.settlement.take() {
            // A resident that is gone reads its row again when it is next activated.
            let _resident_gone = resident.send(settlement);
        }
    }
}

impl Drop for EntityTurnLease {
    fn drop(&mut self) {
        self.send(match (self.stage.clone(), self.lent) {
            (LeaseStage::PreCommit, LentRow::Current) => LeaseSettlement::RollbackClean,
            (LeaseStage::PreCommit, LentRow::Outdated) => LeaseSettlement::EvictUncertain,
            (LeaseStage::CommitInFlight(commit), _) => LeaseSettlement::EvictAbandoned(commit),
        });
    }
}
