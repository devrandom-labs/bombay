//! Claims a queue's due rows, runs them and settles them.

use core::future::Future;
use core::num::{NonZeroU64, NonZeroU128, NonZeroUsize};
use core::pin::{Pin, pin};
use core::time::Duration;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, StreamExt};
use mnesis_store::table::{ExpiredCursor, ScanLimit, TableEntry, TableKey, TableRejection};
use serde::de::DeserializeOwned;
use tokio::time::{Instant, sleep};

use super::super::follow::{DrainWindow, Paused, process_seed, store_backoff};
use super::super::projection::worker::{FollowEnd, ProjectionFailure};
use super::super::retry::Backoff;
use super::attempt::{AttemptContext, ClaimedJob, RunnerStop, lease_end_after};
use super::change_plan::{ChangePlan, PlanStop, WriteRace};
use super::codec::{JobRowError, StoredJob, decode_job, expiry_of};
use super::keys::{job_id_of, unique_key};
use crate::domain::durable::{
    Attention, ClaimToken, JobId, JobRow, JobStep, KeyAdmission, KeyBudget, PersistentTimestamp,
    RowFate, ScanFloor, UniqueFate,
};
use crate::ports::job::{JobQueueSchema, JobWorker};

/// The longest a due row of another process waits to be noticed.
const POLL_CEILING: Duration = Duration::from_secs(1);
/// How often a scan starts at the first row. A row written below the scan floor is
/// delayed by at most this long.
const FULL_RESCAN: Duration = Duration::from_secs(60);

/// What a page decided about one row.
enum RowAction {
    Claim { row: JobRow, token: ClaimToken },
    Settle(JobStep),
    Remove,
}

/// One due row that will change.
struct RowDecision {
    /// Its place in the page.
    position: usize,
    id: JobId,
    revision: NonZeroU64,
    job: StoredJob,
    action: RowAction,
}

impl RowDecision {
    /// How many keys the change touches.
    const fn keys(&self) -> usize {
        match &self.action {
            RowAction::Settle(JobStep {
                unique: UniqueFate::Release,
                ..
            }) => 2,
            RowAction::Claim { .. } | RowAction::Settle(_) | RowAction::Remove => 1,
        }
    }

    fn names(&self, key: &TableKey) -> bool {
        job_id_of(key) == Some(self.id)
            || self
                .job
                .row
                .fields()
                .unique
                .key()
                .is_some_and(|unique| unique_key(unique) == *key)
    }
}

/// Where the scan goes after a page.
enum AfterPage {
    More(ExpiredCursor),
    /// Every due row was seen. The next one needs attention at this instant, if it is near.
    Idle(Option<PersistentTimestamp>),
    /// The store applied nothing. Wait and scan again.
    Refused,
}

struct PageEnd {
    claimed: Vec<ClaimedJob>,
    after: AfterPage,
}

/// How the changes of one page ended.
enum PageWrite {
    /// These decisions are stored.
    Stored(Vec<RowDecision>),
    /// Nothing is stored: every try lost a race.
    Abandoned,
}

/// Runs the due jobs of one queue in this process.
pub(crate) struct JobRunner<Q: JobQueueSchema, Worker> {
    context: Arc<AttemptContext<Q, Worker>>,
    max_running: NonZeroUsize,
    budget: KeyBudget,
    page: ScanLimit,
    drain: DrainWindow,
    floor: ScanFloor<ExpiredCursor>,
    /// When a job that ended here is due for removal. A full runner scans for nothing
    /// else.
    prune_at: Option<PersistentTimestamp>,
    backoff: Backoff,
}

impl<Q, Worker> JobRunner<Q, Worker>
where
    Q: JobQueueSchema<Payload: DeserializeOwned>,
    Worker: JobWorker<Q>,
{
    pub(super) fn new(
        context: AttemptContext<Q, Worker>,
        max_running: NonZeroUsize,
        budget: KeyBudget,
        page: ScanLimit,
        drain: DrainWindow,
    ) -> Self {
        Self {
            floor: ScanFloor::new(FULL_RESCAN, context.timings.max_clock_skew()),
            context: Arc::new(context),
            prune_at: None,
            max_running,
            budget,
            page,
            drain,
            backoff: store_backoff(),
        }
    }

    /// Run due jobs until `stop` resolves.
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
        let context = Arc::clone(&self.context);
        let start = |claimed: ClaimedJob| {
            let context = Arc::clone(&context);
            async move { context.run(claimed).await }
        };
        let changed = Arc::clone(self.context.access.table.changed());
        let mut attempts = FuturesUnordered::new();
        // Where the cycle continues; `None` begins a new one.
        let mut cursor = None;
        let mut held = 0;
        loop {
            // An attempt that ended gives its slot back before the next page counts them.
            reap(&mut attempts)?;
            let running = attempts.len();
            let now = self.context.access.clock.now();
            if running < held {
                self.remember_prune(now);
            }
            held = running;
            let pruning = self.prune_at.is_some_and(|prune_at| prune_at <= now);
            if running >= self.max_running.get() && !pruning {
                if self.wait_for_slot(stop.as_mut(), &mut attempts).await? == Paused::StopRequested
                {
                    break;
                }
                // The row that waited longest is the first of a new cycle.
                cursor = None;
                continue;
            }
            let from = cursor.take().or_else(|| self.floor.begin_cycle(now));
            let page = beside(&mut attempts, self.page(from, running)).await?;
            if attempts.len() < held {
                self.remember_prune(now);
            }
            attempts.extend(page.claimed.into_iter().map(start));
            held = attempts.len();
            let wait = match page.after {
                AfterPage::More(next) => {
                    cursor = Some(next);
                    Duration::ZERO
                }
                AfterPage::Idle(next) => {
                    self.renew_prune(now);
                    self.until(next)
                }
                AfterPage::Refused => self.backoff.failed(),
            };
            tokio::select! {
                biased;
                () = stop.as_mut() => break,
                () = sleep(wait) => {}
                () = changed.notified(), if cursor.is_none() => {}
                Some(ended) = attempts.next() => ended?,
            }
        }
        drain(attempts, &self.drain).await
    }

    /// Wait while every slot is taken: for an attempt to end, or for a job to remove.
    async fn wait_for_slot<Stop, Attempt>(
        &self,
        stop: Pin<&mut Stop>,
        attempts: &mut FuturesUnordered<Attempt>,
    ) -> Result<Paused, ProjectionFailure>
    where
        Stop: Future<Output = ()> + Send,
        Attempt: Future<Output = Result<(), ProjectionFailure>>,
    {
        let prune = self.prune_at.map(|prune_at| self.until(Some(prune_at)));
        tokio::select! {
            biased;
            () = stop => Ok(Paused::StopRequested),
            Some(ended) = attempts.next() => ended.map(|()| Paused::Elapsed),
            () = sleep(prune.unwrap_or(POLL_CEILING)), if prune.is_some() => Ok(Paused::Elapsed),
        }
    }

    /// An attempt ended at about `now`. The first such job is the first to remove.
    fn remember_prune(&mut self, now: PersistentTimestamp) {
        if self.prune_at.is_none() {
            self.prune_at = now.checked_add(self.context.timings.retain_settled());
        }
    }

    /// Every row due at `now` was handled. Jobs that ended after the first one are due
    /// once `retain_settled` has passed again.
    fn renew_prune(&mut self, now: PersistentTimestamp) {
        if self.prune_at.is_some_and(|prune_at| prune_at <= now) {
            self.prune_at = None;
            self.remember_prune(now);
        }
    }

    /// How long to wait for a row that needs attention at `next`.
    fn until(&self, next: Option<PersistentTimestamp>) -> Duration {
        let now = self.context.access.clock.now();
        next.map_or(POLL_CEILING, |next| {
            next.checked_since(now)
                .map_or(Duration::ZERO, |wait| wait.min(POLL_CEILING))
        })
    }

    /// Handle one page of due rows while `running` attempts hold a slot. Without a free
    /// slot it claims nothing, and still prunes and settles.
    async fn page(
        &mut self,
        after: Option<ExpiredCursor>,
        running: usize,
    ) -> Result<PageEnd, ProjectionFailure> {
        match self.try_page(after, running).await {
            Ok(end) => {
                self.backoff.succeeded();
                Ok(end)
            }
            Err(RunnerStop::Failed(failure)) => Err(failure),
            Err(RunnerStop::Repeat | RunnerStop::Uncertain | RunnerStop::TableStopped) => {
                Ok(PageEnd {
                    claimed: Vec::new(),
                    after: AfterPage::Refused,
                })
            }
        }
    }

    async fn try_page(
        &mut self,
        after: Option<ExpiredCursor>,
        running: usize,
    ) -> Result<PageEnd, RunnerStop> {
        let access = &self.context.access;
        // Both clocks are read before the claims are written, so a lease ends here no
        // later than its row says.
        let lease_end = lease_end_after(Instant::now(), &self.context.timings)?;
        let now = access.clock.now();
        // Looking a little ahead finds the next instant to wake at with the same read.
        let horizon = now.checked_add(POLL_CEILING).unwrap_or(now);
        let page = access
            .table
            .scan_expired(expiry_of(horizon), after, self.page)
            .await
            .map_err(PlanStop::from)?;
        let due = page
            .entries
            .partition_point(|entry| entry.is_expired_at(expiry_of(now)));
        let next = page
            .entries
            .get(due)
            .and_then(|entry| entry.expires_at)
            .map(|expiry| PersistentTimestamp::from_unix_millis(expiry.as_raw()));
        let entries = page.entries.get(..due).unwrap_or_default();

        let judged = self.judge(entries, now, running)?;
        let mut fates = judged.fates;
        let stored = match self.write(judged.decisions, now).await? {
            PageWrite::Stored(stored) => stored,
            PageWrite::Abandoned => Vec::new(),
        };
        let mut claimed = Vec::new();
        for decision in stored {
            if let Some(fate) = fates.get_mut(decision.position) {
                *fate = RowFate::Left;
            }
            if let RowAction::Claim { row, token } = decision.action {
                claimed.push(ClaimedJob {
                    id: decision.id,
                    job: StoredJob {
                        row,
                        payload: decision.job.payload,
                    },
                    token,
                    lease_end,
                });
            }
        }
        for (entry, fate) in entries.iter().zip(fates) {
            let Some(expires_at) = entry.expires_at else {
                continue;
            };
            self.floor.record(
                ExpiredCursor {
                    expires_at,
                    key: entry.key.clone(),
                },
                PersistentTimestamp::from_unix_millis(expires_at.as_raw()),
                fate,
                now,
            );
        }
        let after = match page.next_after {
            Some(cursor) if next.is_none() => AfterPage::More(cursor),
            _ => AfterPage::Idle(next),
        };
        Ok(PageEnd { claimed, after })
    }

    /// Decide what to do about each due row, from a random place in the page: runners
    /// that share a store then mostly pick different rows.
    fn judge(
        &self,
        entries: &[TableEntry],
        now: PersistentTimestamp,
        running: usize,
    ) -> Result<JudgedPage, ProjectionFailure> {
        let free_slots = self
            .max_running
            .get()
            .checked_sub(running)
            .expect("no more attempts run than there are slots");
        let mut judged = JudgedPage {
            fates: vec![RowFate::Stayed; entries.len()],
            decisions: Vec::new(),
            keys: 0,
            free_slots,
        };
        let start = process_seed()
            .checked_rem(entries.len() as u64)
            .and_then(|row| usize::try_from(row).ok())
            .unwrap_or(0);
        let order = (start..entries.len()).chain(0..start);
        for position in order {
            let Some(entry) = entries.get(position) else {
                continue;
            };
            if let Some(decision) = self.decide(position, entry, now)? {
                judged.admit(decision, self.budget);
            }
        }
        Ok(judged)
    }

    fn decide(
        &self,
        position: usize,
        entry: &TableEntry,
        now: PersistentTimestamp,
    ) -> Result<Option<RowDecision>, ProjectionFailure> {
        let (id, job) = read_due_row(entry)?;
        let token = claim_token()?;
        let attention = job
            .row
            .on_attention(now, &self.context.timings, token)
            .map_err(ProjectionFailure::read_side)?;
        let action = match attention {
            Attention::Wait => return Ok(None),
            // A newer replica wrote the payload and will run it. The row stays due for it.
            Attention::Run { .. } | Attention::Reclaim { .. }
                if job
                    .payload
                    .as_ref()
                    .is_some_and(|stored| stored.schema > Q::SCHEMA_VERSION) =>
            {
                return Ok(None);
            }
            Attention::Run { claimed } | Attention::Reclaim { claimed } => RowAction::Claim {
                row: claimed,
                token,
            },
            Attention::Prune => RowAction::Remove,
            Attention::Exhausted { step } => RowAction::Settle(step),
        };
        Ok(Some(RowDecision {
            position,
            id,
            revision: entry.revision,
            job,
            action,
        }))
    }

    /// Commit the decisions in one batch. After a lost race the rows that lost it are
    /// dropped and the rest is tried once more.
    async fn write(
        &self,
        decisions: Vec<RowDecision>,
        now: PersistentTimestamp,
    ) -> Result<PageWrite, RunnerStop> {
        let mut kept = decisions;
        let Some(lost) = self.try_write(&kept).await? else {
            return Ok(PageWrite::Stored(kept));
        };
        kept.retain(|decision| {
            !lost
                .conflicts()
                .any(|conflict| decision.names(&conflict.key))
        });
        // The first try took time. A claim must not promise a lease that it has used up.
        let elapsed = self.context.access.clock.now().checked_since(now);
        if elapsed.is_none_or(|elapsed| elapsed >= self.context.timings.lease() / 2) {
            return Ok(PageWrite::Abandoned);
        }
        Ok(match self.try_write(&kept).await? {
            None => PageWrite::Stored(kept),
            Some(_) => PageWrite::Abandoned,
        })
    }

    /// The rejection when a race was lost.
    async fn try_write(
        &self,
        decisions: &[RowDecision],
    ) -> Result<Option<TableRejection>, RunnerStop> {
        let mut plan = ChangePlan::new(&self.context.access.table);
        for RowDecision {
            id,
            revision,
            job,
            action,
            ..
        } in decisions
        {
            plan.know_job(id, *revision, job.clone());
            match action {
                RowAction::Claim { row, .. } => plan.write_job(
                    id,
                    Some(StoredJob {
                        row: row.clone(),
                        payload: job.payload.clone(),
                    }),
                ),
                RowAction::Settle(step) => plan.apply_step(id, job, step.clone()).await?,
                RowAction::Remove => plan.write_job(id, None),
            }
        }
        Ok(match plan.commit().await? {
            WriteRace::Won => None,
            WriteRace::Lost(rejection) => Some(rejection),
        })
    }
}

/// Why a due row of the queue's table is not a job this binary can run or settle.
#[derive(Debug, thiserror::Error)]
enum UnreadableDueRow {
    #[error("a due row of the job queue's table has a key that names no job")]
    Key,
    #[error("a due job row cannot be read")]
    Row(#[from] JobRowError),
}

/// The job a due row holds.
///
/// The queue alone writes its table, so a row it cannot read is damage in the store, or
/// the row of a format this binary does not know. Skipping it would leave it due for
/// ever and would let the scan floor pass a job that never ran, so it stops the runner
/// as a storage fault instead.
fn read_due_row(entry: &TableEntry) -> Result<(JobId, StoredJob), ProjectionFailure> {
    let id = job_id_of(&entry.key)
        .ok_or(UnreadableDueRow::Key)
        .map_err(ProjectionFailure::store)?;
    let job = decode_job(&entry.value)
        .map_err(UnreadableDueRow::from)
        .map_err(ProjectionFailure::store)?;
    Ok((id, job))
}

/// The decisions about one page, within the batch and the free slots.
struct JudgedPage {
    /// What the scan floor is told about each row of the page.
    fates: Vec<RowFate>,
    decisions: Vec<RowDecision>,
    keys: usize,
    free_slots: usize,
}

impl JudgedPage {
    /// Take `decision` if it fits. Only a claim needs a slot, so prunes and discards still
    /// fit after the last slot of the page is taken.
    fn admit(&mut self, decision: RowDecision, budget: KeyBudget) {
        let Some(keys) = self.keys.checked_add(decision.keys()) else {
            return;
        };
        if budget.admit(keys) == KeyAdmission::Exceeds {
            return;
        }
        if matches!(decision.action, RowAction::Claim { .. }) {
            let Some(left) = self.free_slots.checked_sub(1) else {
                return;
            };
            self.free_slots = left;
        }
        self.keys = keys;
        self.decisions.push(decision);
    }
}

fn claim_token() -> Result<ClaimToken, ProjectionFailure> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(ProjectionFailure::read_side)?;
    // Zero is one value in 2^128, and any other names the claim as well.
    Ok(ClaimToken::new(
        NonZeroU128::new(u128::from_ne_bytes(bytes)).unwrap_or(NonZeroU128::MAX),
    ))
}

/// Take out every attempt that has already ended.
fn reap<Attempt>(attempts: &mut FuturesUnordered<Attempt>) -> Result<(), ProjectionFailure>
where
    Attempt: Future<Output = Result<(), ProjectionFailure>>,
{
    while let Some(Some(ended)) = attempts.next().now_or_never() {
        ended?;
    }
    Ok(())
}

/// Run `work` while the attempts make progress.
async fn beside<Attempt, Work>(
    attempts: &mut FuturesUnordered<Attempt>,
    work: Work,
) -> Result<PageEnd, ProjectionFailure>
where
    Attempt: Future<Output = Result<(), ProjectionFailure>>,
    Work: Future<Output = Result<PageEnd, ProjectionFailure>>,
{
    let mut work = pin!(work);
    loop {
        tokio::select! {
            biased;
            end = work.as_mut() => return end,
            Some(ended) = attempts.next() => ended?,
        }
    }
}

/// Let the running attempts finish while `window` is open. One that does not is dropped,
/// and its claim lapses with its lease.
async fn drain<Attempt>(
    mut attempts: FuturesUnordered<Attempt>,
    window: &DrainWindow,
) -> Result<FollowEnd, ProjectionFailure>
where
    Attempt: Future<Output = Result<(), ProjectionFailure>>,
{
    let finished = window
        .finish(async {
            while let Some(ended) = attempts.next().await {
                ended?;
            }
            Ok(())
        })
        .await;
    match finished {
        Some(Err(failure)) => Err(failure),
        Some(Ok(())) | None => Ok(FollowEnd::StopRequested),
    }
}

#[cfg(test)]
#[path = "../../../tests/durable_whitebox/job_runner.rs"]
mod tests;
