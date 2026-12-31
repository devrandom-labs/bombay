//! The caller's handle to one queue, and the jobs a state change carries.

use core::fmt;
use core::marker::PhantomData;
use core::num::{NonZeroU32, NonZeroU64};
use core::time::Duration;

use mnesis_store::StreamKey;
use mnesis_store::table::{TableKey, TableRejection};
use serde::Serialize;
use tokio::time::sleep;

use super::super::error_cause::SharedError;
use super::super::follow::process_seed;
use super::super::state_table::{RoutedBatch, StateTableReadError, TableRoute};
use super::change_plan::{ChangePlan, CommitStop, PlanStop, WriteRace};
use super::codec::{StoredJob, decode_job};
use super::draft::{JobChange, JobDraft, NewJob, PreparedChange};
use super::keys::job_key;
use crate::domain::durable::{JobRow, RetryPolicy};
use crate::ports::job::{
    IdempotencyKey, JobId, JobOrigin, JobQueueName, JobQueueSchema, PersistentClock, RowOrigin,
    UniqueKey,
};

/// What [`JobQueue::enqueue`] did.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Enqueued {
    Created(JobId),
    /// The job took over the unique key of a live one, which was removed.
    Replaced {
        created: JobId,
        replaced: JobId,
    },
    /// A job with this idempotency key is scheduled or running. Nothing was written.
    AlreadyQueued(JobId),
    /// A job with this idempotency key has finished and its row is still kept. Nothing
    /// was written.
    AlreadySettled(JobId),
}

/// What [`JobQueue::cancel`] did.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cancelled {
    Removed(JobId),
    /// No live job holds the key. Nothing was written.
    NotQueued,
}

/// Why a call to a [`JobQueue`] failed.
#[derive(Debug, thiserror::Error)]
pub enum JobQueueError {
    #[error("job payload could not be encoded")]
    Encode(#[source] SharedError),
    #[error("job queue write was rejected: {0}")]
    Rejected(#[from] TableRejection),
    /// Other writers changed the same rows on each of the bounded tries. Nothing was written.
    #[error("job queue write lost {tries} races for the same rows")]
    Contended { tries: NonZeroU32 },
    /// Nothing was written, for a passing cause. The same call may be repeated.
    #[error("job queue call was not applied: {0}")]
    NotApplied(#[source] SharedError),
    /// A row could not be read, or is not one this binary understands. Nothing was written.
    #[error("job queue row could not be read: {0}")]
    Read(#[source] SharedError),
    /// The write may have committed.
    #[error("job queue write outcome is uncertain: {0}")]
    Uncertain(#[source] SharedError),
    #[error("the application stopped before the job queue admitted the request")]
    Stopped,
}

impl From<PlanStop> for JobQueueError {
    fn from(stop: PlanStop) -> Self {
        match stop {
            PlanStop::NotApplied(cause) => Self::NotApplied(cause),
            PlanStop::Store(cause) => Self::Read(cause),
            PlanStop::Row(cause) => Self::Read(SharedError::new(cause)),
            PlanStop::Encode(cause) => Self::Encode(cause),
            PlanStop::Unbuildable(cause) => Self::Encode(SharedError::new(cause)),
            PlanStop::Rejected(rejection) => Self::Rejected(rejection),
            PlanStop::Stopped => Self::Stopped,
        }
    }
}

impl From<CommitStop> for JobQueueError {
    fn from(stop: CommitStop) -> Self {
        match stop {
            CommitStop::Plan(stop) => stop.into(),
            CommitStop::Uncertain(cause) => Self::Uncertain(cause),
        }
    }
}

impl From<StateTableReadError> for JobQueueError {
    fn from(error: StateTableReadError) -> Self {
        PlanStop::from(error).into()
    }
}

/// One job as its queue stores it.
#[derive(Clone, Debug, PartialEq)]
pub struct JobStatus {
    job: StoredJob,
}

impl JobStatus {
    #[must_use]
    pub const fn row(&self) -> &JobRow {
        &self.job.row
    }

    /// The encoded payload. A finished job keeps none; a discarded one does.
    #[must_use]
    pub fn payload(&self) -> Option<&[u8]> {
        self.job.payload.as_ref().map(|payload| &*payload.bytes)
    }
}

/// What every writer of one queue needs.
#[derive(Clone)]
pub(super) struct QueueAccess {
    pub(super) name: JobQueueName,
    pub(super) table: TableRoute,
    pub(super) retry: RetryPolicy,
    pub(super) clock: PersistentClock,
}

/// How often the writers of one row have given way to each other in a row.
pub(in crate::durable) struct Contention {
    seed: u64,
    lost: Option<NonZeroU32>,
}

impl Contention {
    pub(in crate::durable) fn new() -> Self {
        Self {
            seed: process_seed(),
            lost: None,
        }
    }

    /// The pause before the next try, or the error that ends them.
    pub(in crate::durable) fn lost_again(&mut self) -> Result<Duration, JobQueueError> {
        let policy = RetryPolicy::contention();
        let tries = match self.lost {
            None => NonZeroU32::MIN,
            Some(lost) if lost >= policy.max_attempts() => {
                return Err(JobQueueError::Contended { tries: lost });
            }
            Some(lost) => lost
                .checked_add(1)
                .ok_or(JobQueueError::Contended { tries: lost })?,
        };
        if tries >= policy.max_attempts() {
            return Err(JobQueueError::Contended { tries });
        }
        self.lost = Some(tries);
        Ok(policy.delay(self.seed, tries))
    }
}

/// A handle to one hosted queue.
///
/// Obtain it from [`OpenApp::job_queue`](crate::OpenApp::job_queue).
pub struct JobQueue<Q: JobQueueSchema> {
    pub(super) access: QueueAccess,
    schema: PhantomData<fn() -> Q>,
}

impl<Q: JobQueueSchema> JobQueue<Q> {
    pub(super) const fn new(access: QueueAccess) -> Self {
        Self {
            access,
            schema: PhantomData,
        }
    }

    /// A queue without a runner, whose rows a test reads itself.
    #[cfg(test)]
    pub(in crate::durable) fn stored_in(table: TableRoute, clock: PersistentClock) -> Self {
        Self::new(QueueAccess {
            name: JobQueueName::new(Q::NAME).expect("a test's queue name is valid"),
            table,
            retry: RetryPolicy::standard(),
            clock,
        })
    }

    /// Enqueue one job in its own atomic write.
    ///
    /// # Errors
    /// After [`JobQueueError::Uncertain`] the job may exist. Repeating the call with the
    /// same [`IdempotencyKey`] answers whether it does, and never creates a second one.
    pub async fn enqueue(&self, draft: JobDraft<Q>) -> Result<Enqueued, JobQueueError>
    where
        Q::Payload: Serialize,
    {
        let mut draft = draft;
        let key = match draft.idempotency.take() {
            Some(key) => key,
            None => random_key()?,
        };
        let prepared = draft
            .prepare(self.access.retry)
            .map_err(JobQueueError::Encode)?;
        let job = NewJob::new(&self.access.name, JobOrigin::Caller(key), prepared);
        let mut contention = Contention::new();
        loop {
            let mut plan = ChangePlan::new(&self.access.table);
            let enqueued = plan.create(&job, self.access.clock.now()).await?;
            if let WriteRace::Won = plan.commit().await? {
                return Ok(enqueued);
            }
            sleep(contention.lost_again()?).await;
        }
    }

    /// Remove the live job with this unique key. An attempt that is already running is not
    /// interrupted, but its outcome no longer matters.
    ///
    /// # Errors
    /// After [`JobQueueError::Uncertain`] the job may be gone. The call may be repeated.
    pub async fn cancel(&self, unique: &UniqueKey) -> Result<Cancelled, JobQueueError> {
        let mut contention = Contention::new();
        loop {
            let mut plan = ChangePlan::new(&self.access.table);
            let cancelled = plan.cancel(unique).await?;
            if let WriteRace::Won = plan.commit().await? {
                return Ok(cancelled);
            }
            sleep(contention.lost_again()?).await;
        }
    }

    /// Read one job, or `None` when it never existed, was cancelled or replaced, or
    /// settled longer ago than the queue keeps it.
    ///
    /// # Errors
    /// Any [`JobQueueError`] of a read.
    pub async fn status(&self, id: &JobId) -> Result<Option<JobStatus>, JobQueueError> {
        self.access
            .table
            .get(&job_key(id))
            .await?
            .map(|entry| decode_job(&entry.value))
            .transpose()
            .map(|job| job.map(|job| JobStatus { job }))
            .map_err(|cause| JobQueueError::Read(SharedError::new(cause)))
    }

    /// `change` as part of another write.
    pub(in crate::durable) const fn table(&self) -> &TableRoute {
        &self.access.table
    }

    pub(in crate::durable) fn attach(&self, change: JobChange<Q>) -> Result<StateJob, SharedError>
    where
        Q::Payload: Serialize,
    {
        Ok(StateJob {
            access: self.access.clone(),
            change: change.prepare(self.access.retry)?,
        })
    }
}

impl<Q: JobQueueSchema> Clone for JobQueue<Q> {
    fn clone(&self) -> Self {
        Self::new(self.access.clone())
    }
}

impl<Q: JobQueueSchema> fmt::Debug for JobQueue<Q> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JobQueue")
            .field("queue", &self.access.name)
            .finish_non_exhaustive()
    }
}

fn random_key() -> Result<IdempotencyKey, JobQueueError> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes)
        .map_err(|cause| JobQueueError::NotApplied(SharedError::new(cause)))?;
    Ok(IdempotencyKey::from_random(bytes))
}

/// One change of a queue that commits together with a state row.
#[derive(Clone)]
pub(in crate::durable) struct StateJob {
    access: QueueAccess,
    change: PreparedChange,
}

/// The state row change that carries a [`StateJob`].
pub(in crate::durable) struct StateChangeOrigin<'row> {
    pub(in crate::durable) table: &'row StreamKey,
    pub(in crate::durable) key: &'row TableKey,
    /// As [`RowOrigin`] documents it.
    pub(in crate::durable) revision: NonZeroU64,
}

/// Plan `jobs`, one batch per queue, to commit beside the change at `origin`.
pub(in crate::durable) async fn plan_state_jobs(
    jobs: &[StateJob],
    origin: &StateChangeOrigin<'_>,
) -> Result<Vec<RoutedBatch>, PlanStop> {
    let mut plans: Vec<ChangePlan> = Vec::new();
    for (index, StateJob { access, change }) in (0_u32..).zip(jobs) {
        let known = plans
            .iter()
            .position(|plan| plan.table().table() == access.table.table());
        let position = known.unwrap_or(plans.len());
        if known.is_none() {
            plans.push(ChangePlan::new(&access.table));
        }
        let plan = &mut plans[position];
        match change {
            PreparedChange::Cancel(key) => {
                let _removed_or_absent = plan.cancel(key).await?;
            }
            PreparedChange::Enqueue(prepared) => {
                let row = RowOrigin::new(
                    origin.table.as_bytes(),
                    origin.key.as_bytes(),
                    origin.revision,
                    index,
                );
                let job = NewJob::new(&access.name, JobOrigin::StateRow(row), prepared.clone());
                let _created_or_replaced = plan.create(&job, access.clock.now()).await?;
            }
        }
    }
    plans
        .iter()
        .filter_map(|plan| {
            plan.batch().transpose().map(|batch| {
                batch.map(|batch| RoutedBatch {
                    route: plan.table().clone(),
                    batch,
                })
            })
        })
        .collect()
}
