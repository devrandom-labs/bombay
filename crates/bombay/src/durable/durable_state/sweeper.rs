//! Deletes the expired rows of a state table.
//!
//! This is garbage collection: no command and no read depends on it.

use core::future::Future;
use core::pin::Pin;
use core::time::Duration;
use std::panic::AssertUnwindSafe;

use futures_util::FutureExt;
use mnesis_store::table::{
    ExpectedEntry, ExpiredCursor, ScanLimit, TableBatch, TableEntry, TableRejection,
};
use tokio::time::sleep;

use super::super::follow::{Paused, Setback, store_backoff};
use super::super::job::PlanStop;
use super::super::job::codec::expiry_of;
use super::super::projection::worker::{FollowEnd, ProjectionFailure};
use super::super::retry::Backoff;
use super::super::state_table::{StateTableError, TableRoute};
use crate::ports::job::PersistentClock;

/// How long an expired row may stay before a sweep looks for it.
const SWEEP_EVERY: Duration = Duration::from_secs(60);

/// How far the clocks of two nodes may differ. A row that this node sees as expired may
/// still be live at another one, which must not lose it.
const MAX_CLOCK_SKEW: Duration = Duration::from_secs(60);

/// Sweeps one [`DurableState`](super::DurableState) family's table.
pub(crate) struct StateSweeper {
    table: TableRoute,
    clock: PersistentClock,
    /// Never more rows than one batch may name.
    page: ScanLimit,
    backoff: Backoff,
}

impl StateSweeper {
    pub(super) fn new(table: TableRoute, clock: PersistentClock, page: ScanLimit) -> Self {
        Self {
            table,
            clock,
            page,
            backoff: store_backoff(),
        }
    }

    /// Sweep until `stop` resolves.
    pub(crate) async fn run<Stop: Future<Output = ()> + Send>(
        self,
        stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, ProjectionFailure> {
        AssertUnwindSafe(self.run_until(stop))
            .catch_unwind()
            .await
            .unwrap_or_else(|payload| Err(ProjectionFailure::worker_panicked(&*payload)))
    }

    async fn run_until<Stop: Future<Output = ()> + Send>(
        mut self,
        mut stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, ProjectionFailure> {
        let mut after = None;
        loop {
            // Dropping a deletion half way is safe: every row is deleted under its revision.
            let swept = tokio::select! {
                biased;
                () = stop.as_mut() => return Ok(FollowEnd::StopRequested),
                swept = self.sweep_page(after.take()) => swept,
            };
            let wait = match swept {
                Ok(next) => {
                    self.backoff.succeeded();
                    after = next;
                    if after.is_some() {
                        Duration::ZERO
                    } else {
                        SWEEP_EVERY
                    }
                }
                Err(Setback::Conflict | Setback::Refused) => self.backoff.failed(),
                Err(Setback::Failed(failure)) => return Err(failure),
            };
            let paused = tokio::select! {
                biased;
                () = stop.as_mut() => Paused::StopRequested,
                () = sleep(wait) => Paused::Elapsed,
            };
            if paused == Paused::StopRequested {
                return Ok(FollowEnd::StopRequested);
            }
        }
    }

    /// Delete one page of expired rows and return where the next one starts.
    async fn sweep_page(
        &self,
        after: Option<ExpiredCursor>,
    ) -> Result<Option<ExpiredCursor>, Setback> {
        let now = expiry_of(self.clock.passed_everywhere(MAX_CLOCK_SKEW));
        let page = self
            .table
            .scan_expired(now, after, self.page)
            .await
            .map_err(PlanStop::from)?;
        self.delete(page.entries).await?;
        Ok(page.next_after)
    }

    /// Delete `rows`, leaving out those another writer changes first.
    async fn delete(&self, mut rows: Vec<TableEntry>) -> Result<(), Setback> {
        while !rows.is_empty() {
            let refused = match self.table.commit(deletion(&rows)?).await {
                Ok(_deleted) => return Ok(()),
                Err(refused) => refused,
            };
            let conflict = match refused {
                StateTableError::Rejected(conflict @ TableRejection::Conflict { .. }) => conflict,
                StateTableError::Rejected(rejection) => {
                    return Err(PlanStop::Rejected(rejection).into());
                }
                StateTableError::NotApplied(cause) => {
                    return Err(PlanStop::NotApplied(cause).into());
                }
                StateTableError::Uncertain(_cause) => return Err(Setback::Refused),
                StateTableError::Stopped => return Err(PlanStop::Stopped.into()),
            };
            // Each round drops at least the first conflicting row, so this ends.
            rows.retain(|row| !conflict.conflicts().any(|lost| lost.key == row.key));
        }
        Ok(())
    }
}

fn deletion(rows: &[TableEntry]) -> Result<TableBatch, PlanStop> {
    let mut batch = TableBatch::builder();
    for row in rows {
        batch.expect(row.key.clone(), ExpectedEntry::Revision(row.revision));
        batch.delete(row.key.clone());
    }
    batch.build().map_err(PlanStop::Unbuildable)
}
