//! One claimed attempt: the worker's future, its lease and its settlement.

use core::error::Error;
use core::iter::successors;
use core::marker::PhantomData;
use core::num::NonZeroU32;
use core::pin::pin;
use core::time::Duration;
use std::panic::AssertUnwindSafe;

use futures_util::FutureExt;
use serde::de::DeserializeOwned;
use tokio::time::{Instant, sleep, sleep_until, timeout_at};

use super::super::follow::{Setback, store_backoff};
use super::super::projection::worker::ProjectionFailure;
use super::JobRefusal;
use super::change_plan::{ChangePlan, CommitStop, PlanStop, WriteRace};
use super::codec::{OlderPayloadDecoder, StoredJob, StoredPayload, decode};
use super::queue::QueueAccess;
use crate::domain::durable::{
    AttemptEnd, ClaimToken, DiscardReason, JobRow, JobSettleRefusal, JobStep, JobTimings,
};
use crate::ports::job::{
    AttemptEvidence, JobAttempt, JobDelivery, JobId, JobOutcome, JobQueueSchema, JobWorker,
    PriorAttempt,
};

/// A committed claim. Its row is `Running` under `token`.
pub(super) struct ClaimedJob {
    pub(super) id: JobId,
    pub(super) job: StoredJob,
    pub(super) token: ClaimToken,
    /// When the lease ends on this process's own monotonic clock.
    pub(super) lease_end: Instant,
}

/// Why the runner of an attempt must let its job go.
enum HoldEnd {
    /// Another writer took the job, or its lease ended.
    Lost,
    Failed(ProjectionFailure),
}

/// What the store said about one write to a claimed row.
enum HeldWrite {
    Written,
    /// The claim no longer holds the row, so nothing may be written.
    ClaimLost,
}

/// Why the runner's write was not answered with a win or a loss.
pub(super) enum RunnerStop {
    /// The store applied nothing. Wait and repeat.
    Repeat,
    /// The commit outcome is unknown (`StoreFaultMonitor` has already been notified).
    /// Do not run an unconfirmed claim, and release any held lease so lease expiry
    /// reclaims the row as `PriorAttempt::Unresolved` without killing the runner.
    Uncertain,
    /// The table no longer admits requests.
    TableStopped,
    Failed(ProjectionFailure),
}

impl From<ProjectionFailure> for RunnerStop {
    fn from(failure: ProjectionFailure) -> Self {
        Self::Failed(failure)
    }
}

impl From<PlanStop> for RunnerStop {
    fn from(stop: PlanStop) -> Self {
        if matches!(stop, PlanStop::Stopped) {
            return Self::TableStopped;
        }
        match Setback::from(stop) {
            Setback::Failed(failure) => Self::Failed(failure),
            Setback::Conflict | Setback::Refused => Self::Repeat,
        }
    }
}

impl From<CommitStop> for RunnerStop {
    fn from(stop: CommitStop) -> Self {
        match stop {
            CommitStop::Plan(stop) => stop.into(),
            CommitStop::Uncertain(_cause) => Self::Uncertain,
        }
    }
}

/// A decision about a claimed row.
enum HeldChange {
    Renewal(JobRow),
    Step(JobStep),
}

/// What every attempt of one runner shares.
pub(super) struct AttemptContext<Q: JobQueueSchema, Worker> {
    pub(super) access: QueueAccess,
    pub(super) timings: JobTimings,
    pub(super) worker: Worker,
    pub(super) decode_older: Option<OlderPayloadDecoder<Q::Payload>>,
    pub(super) schema: PhantomData<fn() -> Q>,
}

impl<Q, Worker> AttemptContext<Q, Worker>
where
    Q: JobQueueSchema<Payload: DeserializeOwned>,
    Worker: JobWorker<Q>,
{
    /// Run `claimed` to its settlement, unless the claim is lost first.
    pub(super) async fn run(&self, claimed: ClaimedJob) -> Result<(), ProjectionFailure> {
        let end = {
            let mut lease = pin!(self.hold_lease(&claimed));
            let mut attempt = pin!(self.attempt(&claimed));
            tokio::select! {
                biased;
                end = attempt.as_mut() => end,
                hold = lease.as_mut() => {
                    return match hold {
                        HoldEnd::Lost => Ok(()),
                        HoldEnd::Failed(failure) => Err(failure),
                    };
                }
            }
        };
        self.settle(&claimed, &end).await
    }

    async fn attempt(&self, claimed: &ClaimedJob) -> AttemptEnd {
        let undecodable = AttemptEnd::Reported(JobOutcome::Discard(DiscardReason::Undecodable));
        let Some(stored) = &claimed.job.payload else {
            return undecodable;
        };
        let Some(payload) = self.decoded(stored) else {
            return undecodable;
        };
        let fields = claimed.job.row.fields();
        let Some(number) = NonZeroU32::new(fields.attempt) else {
            unreachable!("a claim counts its own attempt");
        };
        let delivery = JobDelivery::issued(
            self.access.name.clone(),
            fields.origin.clone(),
            claimed.id,
            fields.occurrence,
            &stored.bytes[..],
        );
        let evidence = AttemptEvidence::default();
        let attempt =
            JobAttempt::new(delivery, payload, number, fields.prior).observed_by(&evidence);
        let work = AssertUnwindSafe(async { self.worker.run(attempt).await }).catch_unwind();
        // A timeout past the end of the clock never fires.
        let deadline = Instant::now().checked_add(self.timings.attempt_timeout());
        let ended = match deadline {
            Some(deadline) => match timeout_at(deadline, work).await {
                Ok(ended) => ended,
                Err(_elapsed) => return AttemptEnd::TimedOut,
            },
            None => work.await,
        };
        match ended {
            Ok(Ok(outcome)) => match evidence.seen() {
                PriorAttempt::Resolved => AttemptEnd::Reported(outcome),
                PriorAttempt::Unresolved => AttemptEnd::Uncertain(outcome),
            },
            Ok(Err(error)) if intake_behind(&error) => match evidence.seen() {
                PriorAttempt::Resolved => AttemptEnd::Reported(JobOutcome::Retry),
                PriorAttempt::Unresolved => AttemptEnd::Uncertain(JobOutcome::Retry),
            },
            Ok(Err(_worker_error)) => AttemptEnd::Failed,
            Err(_panic) => AttemptEnd::Panicked,
        }
    }

    /// Renew the lease twice per lease until the claim is lost.
    async fn hold_lease(&self, claimed: &ClaimedJob) -> HoldEnd {
        let mut lease_end = claimed.lease_end;
        loop {
            let renewal = async {
                sleep(self.timings.lease() / 2).await;
                self.renew(claimed).await
            };
            tokio::select! {
                biased;
                () = sleep_until(lease_end) => return HoldEnd::Lost,
                renewed = renewal => match renewed {
                    Ok(Some(renewed_until)) => lease_end = renewed_until,
                    Ok(None) => return HoldEnd::Lost,
                    Err(failure) => return HoldEnd::Failed(failure),
                },
            }
        }
    }

    /// Extend the lease and return its new end, or `None` when the claim is lost.
    async fn renew(&self, claimed: &ClaimedJob) -> Result<Option<Instant>, ProjectionFailure> {
        let renewed_at = Instant::now();
        let written = self
            .write_held(claimed, |held| {
                let now = self.access.clock.now();
                let row = held.row.renewed(claimed.token, now, &self.timings)?;
                Ok(HeldChange::Renewal(row))
            })
            .await?;
        match written {
            HeldWrite::ClaimLost => Ok(None),
            HeldWrite::Written => lease_end_after(renewed_at, &self.timings).map(Some),
        }
    }

    async fn settle(
        &self,
        claimed: &ClaimedJob,
        end: &AttemptEnd,
    ) -> Result<(), ProjectionFailure> {
        let written = self
            .write_held(claimed, |held| {
                let fields = held.row.fields();
                let delay = NonZeroU32::new(fields.attempt).map_or(Duration::ZERO, |attempt| {
                    fields.retry.delay(claimed.id.seed(), attempt)
                });
                let now = self.access.clock.now();
                held.row
                    .on_end(claimed.token, end, delay, now, &self.timings)
                    .map(HeldChange::Step)
            })
            .await?;
        match written {
            HeldWrite::Written | HeldWrite::ClaimLost => Ok(()),
        }
    }

    /// Read the claimed row, decide on it and write the decision, until the store
    /// answers or the claim is gone.
    ///
    /// The row is read every time because a batch does not report the revision of each
    /// of its rows. The claim's token proves that the row is still this attempt's.
    async fn write_held(
        &self,
        claimed: &ClaimedJob,
        decide: impl Fn(&StoredJob) -> Result<HeldChange, JobSettleRefusal> + Send + Sync,
    ) -> Result<HeldWrite, ProjectionFailure> {
        let mut backoff = store_backoff();
        loop {
            match self.try_write_held(claimed, &decide).await {
                Ok(Some(written)) => return Ok(written),
                // Another writer changed the row. What it wrote decides what happens next.
                Ok(None) => {}
                Err(RunnerStop::Repeat) => sleep(backoff.failed()).await,
                Err(RunnerStop::Uncertain | RunnerStop::TableStopped) => {
                    return Ok(HeldWrite::ClaimLost);
                }
                Err(RunnerStop::Failed(failure)) => return Err(failure),
            }
        }
    }

    /// One try of [`Self::write_held`]; `None` when it lost a race.
    async fn try_write_held(
        &self,
        claimed: &ClaimedJob,
        decide: &(impl Fn(&StoredJob) -> Result<HeldChange, JobSettleRefusal> + Send + Sync),
    ) -> Result<Option<HeldWrite>, RunnerStop> {
        let mut plan = ChangePlan::new(&self.access.table);
        let Some(held) = plan.job(&claimed.id).await? else {
            return Ok(Some(HeldWrite::ClaimLost));
        };
        match decide(&held) {
            Ok(HeldChange::Renewal(row)) => plan.write_job(
                &claimed.id,
                Some(StoredJob {
                    row,
                    payload: held.payload.clone(),
                }),
            ),
            Ok(HeldChange::Step(step)) => plan.apply_step(&claimed.id, &held, step).await?,
            Err(
                JobSettleRefusal::NotRunning
                | JobSettleRefusal::OtherClaim { .. }
                | JobSettleRefusal::LeaseEnded { .. },
            ) => return Ok(Some(HeldWrite::ClaimLost)),
            Err(JobSettleRefusal::Schedule(cause)) => {
                return Err(ProjectionFailure::read_side(cause).into());
            }
        }
        Ok(match plan.commit().await? {
            WriteRace::Won => Some(HeldWrite::Written),
            WriteRace::Lost(_) => None,
        })
    }
    /// Decode `stored` under the current schema or an earlier one.
    fn decoded(&self, stored: &StoredPayload) -> Option<Q::Payload> {
        match stored.schema.cmp(&Q::SCHEMA_VERSION) {
            core::cmp::Ordering::Equal => decode(&stored.bytes).ok(),
            core::cmp::Ordering::Less => self.decode_older.map_or_else(
                || decode(&stored.bytes).ok(),
                |upcast| upcast(stored.schema, &stored.bytes),
            ),
            core::cmp::Ordering::Greater => None,
        }
    }
}

/// Whether the worker failed because an Entity refused the job until its queue caught up,
/// which writes nothing.
fn intake_behind(error: &(dyn Error + 'static)) -> bool {
    successors(Some(error), |&cause| cause.source())
        .any(|cause| cause.downcast_ref() == Some(&JobRefusal::IntakeBehind))
}

/// When a lease taken at `since` ends on the monotonic clock.
pub(super) fn lease_end_after(
    since: Instant,
    timings: &JobTimings,
) -> Result<Instant, ProjectionFailure> {
    since
        .checked_add(timings.lease())
        .ok_or_else(|| ProjectionFailure::read_side(LeaseTooLong(timings.lease())))
}

#[derive(Debug, thiserror::Error)]
#[error("a lease of {0:?} ends past the end of the monotonic clock")]
struct LeaseTooLong(Duration);
