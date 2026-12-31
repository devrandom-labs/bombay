//! Deciding and committing a transaction, again after every lost race.

use core::num::NonZeroU32;

use mnesis_store::table::TableRejection;
use tokio::time::sleep;

use super::super::error_cause::SharedError;
use super::super::follow::process_seed;
use super::super::sharding::{ShardGuard, ShardRefusal};
use super::super::state_table::{CommitPresence, CommitTablesError, commit_present};
use super::TransactionError;
use super::lease::{EntityTurnLease, LeaseSettlement};
use super::rows::{CommittedRow, WorkspaceRows};
use crate::domain::durable::RetryPolicy;

/// How often a transaction that lost a race is decided again.
#[derive(Clone, Copy, Debug)]
pub(super) struct ConflictRetries {
    limit: u32,
}

impl ConflictRetries {
    pub(super) const fn new(limit: u32) -> Self {
        Self { limit }
    }

    /// As many as a job queue grants its own writes.
    pub(super) const fn standard() -> Self {
        Self {
            limit: RetryPolicy::contention().max_attempts().get(),
        }
    }
}

/// The rows of a transaction and the turns it holds on their entities, in the same order.
/// Rows of plain tables have no turns.
pub(super) struct TransactionRows {
    pub(super) rows: WorkspaceRows,
    pub(super) turns: Vec<EntityTurnLease>,
}

impl TransactionRows {
    /// The guard of the one shard all entities are on.
    fn guard(&self) -> Option<&ShardGuard> {
        self.turns.iter().find_map(|turn| turn.seat().guard())
    }

    fn each_turn(&mut self, mark: impl Fn(&mut EntityTurnLease)) {
        self.turns.iter_mut().for_each(mark);
    }

    /// Decide until a decision commits.
    pub(super) async fn run<Out, E, Decide>(
        mut self,
        retries: ConflictRetries,
        mut decide: Decide,
    ) -> Result<Out, TransactionError<E>>
    where
        E: core::error::Error + 'static,
        Decide: FnMut(&mut WorkspaceRows) -> Result<Out, E>,
    {
        let seed = process_seed();
        let mut tries = NonZeroU32::MIN;
        loop {
            self.rows.begin();
            let out = match decide(&mut self.rows) {
                Ok(out) => out,
                Err(rejection) => {
                    // A refusal, too, must rest on the current state.
                    if let Some(guard) = self.guard() {
                        guard.confirm().await?;
                    }
                    return Err(TransactionError::Rejected(rejection));
                }
            };
            match self.commit().await? {
                CommitRace::Won => return Ok(out),
                CommitRace::Lost => {}
            }
            if tries.get() > retries.limit {
                return Err(TransactionError::Conflict { tries });
            }
            sleep(RetryPolicy::contention().delay(seed, tries)).await;
            self.rows.reload().await?;
            tries = tries
                .checked_add(1)
                .ok_or(TransactionError::Conflict { tries })?;
        }
    }

    async fn commit<E>(&mut self) -> Result<CommitRace, TransactionError<E>>
    where
        E: core::error::Error + 'static,
    {
        self.rows.drop_expired();
        let mut batches = self.rows.row_batches()?;
        let tables = batches.len();
        batches.extend(self.rows.job_batches().await?);
        if let Some(guard) = self.guard() {
            batches.push(guard.precondition()?);
        }
        let (presence, end) = CommitPresence::watched();
        self.each_turn(|turn| turn.commit_started(end.clone()));
        let refused = match commit_present(batches, presence).await {
            Ok(committed) => {
                let revisions: Vec<_> = committed
                    .iter()
                    .take(tables)
                    .map(|table| table.last_revision)
                    .collect();
                let rows = self.rows.committed(&revisions);
                for (turn, row) in self.turns.drain(..).zip(rows) {
                    turn.settle(settlement(row));
                }
                return Ok(CommitRace::Won);
            }
            Err(refused) => refused,
        };
        let error = match refused {
            CommitTablesError::Rejected {
                table,
                rejection: TableRejection::Conflict { .. },
            } => {
                self.each_turn(EntityTurnLease::row_outdated);
                return match self.guard().filter(|guard| guard.guards(&table)) {
                    Some(guard) => Err(ShardRefusal::Moved {
                        shard: guard.shard(),
                    }
                    .into()),
                    None => Ok(CommitRace::Lost),
                };
            }
            // The turns stay in flight, so their residents read their rows again. The commit has
            // ended, so they do not wait for it.
            CommitTablesError::Uncertain(cause) => return Err(TransactionError::Uncertain(cause)),
            CommitTablesError::NotApplied(cause) => TransactionError::NotApplied(cause),
            CommitTablesError::Stopped => TransactionError::Stopped,
            CommitTablesError::DifferentStores => TransactionError::DifferentStores,
            lasting @ (CommitTablesError::Rejected { .. }
            | CommitTablesError::DuplicateTable { .. }) => {
                TransactionError::Unstorable(SharedError::new(lasting))
            }
        };
        self.each_turn(EntityTurnLease::commit_refused);
        Err(error)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CommitRace {
    Won,
    Lost,
}

fn settlement(row: CommittedRow) -> LeaseSettlement {
    match row {
        // An earlier try may have found the row changed, so it is handed back as read.
        CommittedRow::Unchanged(entry) | CommittedRow::Known(entry) => {
            LeaseSettlement::Commit(entry)
        }
        CommittedRow::RevisionUnknown => LeaseSettlement::EvictUncertain,
    }
}
