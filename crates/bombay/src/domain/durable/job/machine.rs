use std::error::Error;
use std::fmt;
use std::num::NonZeroU128;
use std::time::Duration;

use super::identity::{JobOrigin, UniqueKey};
use super::schedule::{
    Advance, FinishedOccurrence, JobSchedule, NextOccurrence, Occurrence, PersistentTimestamp,
};
use super::timings::{JobTimings, RetryPolicy};

/// Whether every earlier attempt of this occurrence reported what it did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PriorAttempt {
    /// This occurrence had no earlier attempt, or each one reported its outcome.
    Resolved,
    /// An earlier attempt ended without a report: its worker failed or panicked,
    /// its lease lapsed, its deadline passed, or its runner stopped. Its effects
    /// are unknown, and stay so until the occurrence finishes.
    Unresolved,
}

/// Why a job will never run again without having finished.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DiscardReason {
    /// The worker judged the job permanently unprocessable.
    Rejected(Box<str>),
    /// The retry budget is spent.
    AttemptsExhausted,
    /// The payload could not be decoded by this binary.
    Undecodable,
    /// The next occurrence or retry instant is not representable.
    ScheduleOverflow,
}

/// What a worker learned from one attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
#[must_use]
pub enum JobOutcome {
    /// The effect happened, or was already recorded. This occurrence is finished.
    Done,
    /// The effect did not happen or is unknown. Try again after the retry delay.
    Retry,
    /// Nothing was attempted. Run again after this delay. The attempt is given
    /// back, up to the queue's deferral limit.
    Later(Duration),
    /// Never run this job again.
    Discard(DiscardReason),
}

/// How one attempt ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AttemptEnd {
    /// The worker reported.
    Reported(JobOutcome),
    /// The worker reported, but a recipient it sent the job to may have run it
    /// without saying so.
    Uncertain(JobOutcome),
    /// The worker returned an error, so what it did is unknown.
    Failed,
    /// The attempt's deadline passed and its future was dropped.
    TimedOut,
    /// The worker panicked, so what it did is unknown.
    Panicked,
}

/// Whether a job competes with others of its queue for one key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UniquePolicy {
    /// The job lives independently of every other job.
    Independent,
    /// The job replaces the live job holding this key and can be cancelled by it.
    OnePerKey(UniqueKey),
}

impl UniquePolicy {
    #[must_use]
    pub const fn key(&self) -> Option<&UniqueKey> {
        match self {
            Self::Independent => None,
            Self::OnePerKey(key) => Some(key),
        }
    }
}

/// Random per claim; proves which claim a settlement belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClaimToken(NonZeroU128);

impl ClaimToken {
    #[must_use]
    pub const fn new(token: NonZeroU128) -> Self {
        Self(token)
    }

    #[must_use]
    pub const fn get(self) -> NonZeroU128 {
        self.0
    }
}

/// Where a job stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JobPhase {
    /// Waiting for its attention instant.
    Scheduled,
    /// Claimed. The claimant may run it until `lease_end` by its own clock.
    Running {
        claim: ClaimToken,
        lease_end: PersistentTimestamp,
    },
    /// Finished; kept until its retention ends, then pruned. Its payload is gone.
    Done,
    /// Abandoned; kept with its payload until its retention ends, then pruned.
    Discarded(DiscardReason),
}

/// Every stored value of a [`JobRow`], named.
#[derive(Clone, Debug, PartialEq)]
pub struct JobRowFields {
    pub origin: JobOrigin,
    pub schedule: JobSchedule,
    pub retry: RetryPolicy,
    pub unique: UniquePolicy,
    pub phase: JobPhase,
    pub occurrence: Occurrence,
    /// The due time of `occurrence` on the schedule's grid.
    pub due: PersistentTimestamp,
    /// When the row next needs attention. It is stored as the row's expiry.
    pub attention: PersistentTimestamp,
    /// Attempts of this occurrence, claimed and not given back.
    pub attempt: u32,
    /// `Later` outcomes since the last other outcome of this occurrence.
    pub deferrals: u32,
    /// Runs spent on the current backlog of missed occurrences.
    pub backlog_runs: u32,
    pub prior: PriorAttempt,
}

/// One job's row and the decisions about it.
#[derive(Clone, Debug, PartialEq)]
pub struct JobRow(JobRowFields);

/// Why stored fields do not form a [`JobRow`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvalidJobRow {
    /// A repeating schedule holds a single occurrence, or the reverse.
    OccurrenceOffSchedule,
    /// The row is claimed but counts no attempt.
    RunningWithoutAttempt,
    /// The claim would be taken over before its own lease ends.
    AttentionBeforeLeaseEnd,
}

impl fmt::Display for InvalidJobRow {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::OccurrenceOffSchedule => "the job's occurrence does not belong to its schedule",
            Self::RunningWithoutAttempt => "the job is running but counts no attempt",
            Self::AttentionBeforeLeaseEnd => "the job would be reclaimed before its lease ends",
        })
    }
}

impl Error for InvalidJobRow {}

/// An instant this decision needs is not representable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobScheduleError {
    pub from: PersistentTimestamp,
    pub delay: Duration,
}

impl fmt::Display for JobScheduleError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "the instant {:?} after {} ms is not representable",
            self.delay,
            self.from.unix_millis()
        )
    }
}

impl Error for JobScheduleError {}

/// Why a claim may no longer change its row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobSettleRefusal {
    /// The row is not claimed.
    NotRunning,
    /// Another claim holds the row.
    OtherClaim {
        holder: ClaimToken,
    },
    /// The lease ended, so another runner may hold the job already.
    LeaseEnded {
        lease_end: PersistentTimestamp,
    },
    Schedule(JobScheduleError),
}

impl fmt::Display for JobSettleRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotRunning => formatter.write_str("the job is not running"),
            Self::OtherClaim { .. } => formatter.write_str("another claim holds the job"),
            Self::LeaseEnded { lease_end } => write!(
                formatter,
                "the claim's lease ended at {} ms",
                lease_end.unix_millis()
            ),
            Self::Schedule(cause) => cause.fmt(formatter),
        }
    }
}

impl Error for JobSettleRefusal {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Schedule(cause) => Some(cause),
            Self::NotRunning | Self::OtherClaim { .. } | Self::LeaseEnded { .. } => None,
        }
    }
}

impl From<JobScheduleError> for JobSettleRefusal {
    fn from(cause: JobScheduleError) -> Self {
        Self::Schedule(cause)
    }
}

/// What happens to the stored payload in a write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PayloadFate {
    Keep,
    Drop,
}

/// What the same batch does to the job's unique row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UniqueFate {
    /// The job has no unique key, or keeps it.
    Untouched,
    /// Delete the unique row, conditioned on the revision at which it names this job.
    Release,
}

/// The write a decision asks for, always conditioned on the revision read.
#[must_use]
#[derive(Clone, Debug, PartialEq)]
pub struct JobStep {
    /// The row as it is after the write.
    pub row: JobRow,
    /// What happens to the stored payload.
    pub payload: PayloadFate,
    /// What the same batch does to the job's unique row.
    pub unique: UniqueFate,
}

/// What a runner must do about a row it found.
///
/// Ignoring it leaves the row due, so the scan returns it again.
#[must_use]
#[derive(Clone, Debug, PartialEq)]
pub enum Attention {
    /// Nothing to do yet.
    Wait,
    /// Claim and run: a first attempt, or one whose delay elapsed.
    Run { claimed: JobRow },
    /// A lease lapsed with no settlement. Claim again; the earlier attempt is unresolved.
    Reclaim { claimed: JobRow },
    /// A settled row passed its retention.
    Prune,
    /// The retry budget is spent.
    Exhausted { step: JobStep },
}

fn after(
    from: PersistentTimestamp,
    delay: Duration,
) -> Result<PersistentTimestamp, JobScheduleError> {
    from.checked_add(delay)
        .ok_or(JobScheduleError { from, delay })
}

impl JobRow {
    /// A new job, runnable at `max(due, now)`.
    #[must_use]
    pub fn scheduled(
        origin: JobOrigin,
        schedule: JobSchedule,
        retry: RetryPolicy,
        unique: UniquePolicy,
        now: PersistentTimestamp,
    ) -> Self {
        let due = schedule.first_due(now);
        Self(JobRowFields {
            origin,
            schedule,
            retry,
            unique,
            phase: JobPhase::Scheduled,
            occurrence: schedule.first_occurrence(),
            due,
            attention: due.max(now),
            attempt: 0,
            deferrals: 0,
            backlog_runs: 0,
            prior: PriorAttempt::Resolved,
        })
    }

    /// Rebuild a stored row.
    ///
    /// # Errors
    /// Refuses fields that no sequence of decisions produces.
    pub fn restore(fields: JobRowFields) -> Result<Self, InvalidJobRow> {
        let repeats = matches!(fields.schedule, JobSchedule::Every { .. });
        if repeats != matches!(fields.occurrence, Occurrence::Repeat(_)) {
            return Err(InvalidJobRow::OccurrenceOffSchedule);
        }
        if let JobPhase::Running { lease_end, .. } = fields.phase {
            if fields.attempt == 0 {
                return Err(InvalidJobRow::RunningWithoutAttempt);
            }
            if fields.attention < lease_end {
                return Err(InvalidJobRow::AttentionBeforeLeaseEnd);
            }
        }
        Ok(Self(fields))
    }

    #[must_use]
    pub const fn fields(&self) -> &JobRowFields {
        &self.0
    }

    /// Whether the job is scheduled or running, and so still owns its unique key.
    #[must_use]
    pub const fn is_live(&self) -> bool {
        matches!(self.0.phase, JobPhase::Scheduled | JobPhase::Running { .. })
    }

    /// Whether the job is claimed to run exactly `occurrence`.
    #[must_use]
    pub fn runs(&self, occurrence: Occurrence) -> bool {
        matches!(self.0.phase, JobPhase::Running { .. }) && self.0.occurrence == occurrence
    }

    /// A runner found this row in the attention scan at `now`.
    ///
    /// # Errors
    /// Returns `JobScheduleError` when the lease or the retention ends at an instant
    /// that is not representable.
    pub fn on_attention(
        &self,
        now: PersistentTimestamp,
        timings: &JobTimings,
        claim: ClaimToken,
    ) -> Result<Attention, JobScheduleError> {
        if now < self.0.attention {
            return Ok(Attention::Wait);
        }
        let prior = match self.0.phase {
            JobPhase::Done | JobPhase::Discarded(_) => return Ok(Attention::Prune),
            JobPhase::Scheduled => self.0.prior,
            JobPhase::Running { .. } => PriorAttempt::Unresolved,
        };
        let spent = self.0.attempt >= self.0.retry.max_attempts().get();
        let Some(attempt) = self.0.attempt.checked_add(1).filter(|_| !spent) else {
            return Ok(Attention::Exhausted {
                step: self.discard(DiscardReason::AttemptsExhausted, prior, now, timings)?,
            });
        };
        let claimed = self
            .leased(claim, now, timings)?
            .with_attempt(attempt, prior);
        Ok(match self.0.phase {
            JobPhase::Running { .. } => Attention::Reclaim { claimed },
            _ => Attention::Run { claimed },
        })
    }

    /// Extend the lease of claim `claim` from `now`.
    ///
    /// # Errors
    /// Refuses a claim that no longer holds the row or whose lease ended.
    pub fn renewed(
        &self,
        claim: ClaimToken,
        now: PersistentTimestamp,
        timings: &JobTimings,
    ) -> Result<Self, JobSettleRefusal> {
        let lease_end = self.held_by(claim)?;
        if now >= lease_end {
            return Err(JobSettleRefusal::LeaseEnded { lease_end });
        }
        Ok(self.leased(claim, now, timings)?)
    }

    /// The attempt of claim `claim` ended at `now`. `retry_delay` applies when
    /// the occurrence is tried again.
    ///
    /// # Errors
    /// Refuses a claim that no longer holds the row, and an instant that is not
    /// representable.
    pub fn on_end(
        &self,
        claim: ClaimToken,
        end: &AttemptEnd,
        retry_delay: Duration,
        now: PersistentTimestamp,
        timings: &JobTimings,
    ) -> Result<JobStep, JobSettleRefusal> {
        self.held_by(claim)?;
        let step = match end {
            AttemptEnd::Reported(outcome) => {
                self.on_report(outcome, self.0.prior, retry_delay, now, timings)
            }
            AttemptEnd::Uncertain(outcome) => {
                self.on_report(outcome, PriorAttempt::Unresolved, retry_delay, now, timings)
            }
            AttemptEnd::Failed | AttemptEnd::TimedOut | AttemptEnd::Panicked => {
                self.retry(PriorAttempt::Unresolved, retry_delay, now, timings)
            }
        }?;
        Ok(step)
    }

    /// Only a finished occurrence settles what earlier attempts did. Every other
    /// report says nothing about them, so `prior` stays.
    fn on_report(
        &self,
        outcome: &JobOutcome,
        prior: PriorAttempt,
        retry_delay: Duration,
        now: PersistentTimestamp,
        timings: &JobTimings,
    ) -> Result<JobStep, JobScheduleError> {
        let row = Self(JobRowFields {
            prior,
            ..self.0.clone()
        });
        match outcome {
            JobOutcome::Done => row.finish(now, timings),
            JobOutcome::Later(delay) => row.defer(*delay, retry_delay, now, timings),
            JobOutcome::Discard(reason) => row.discard(reason.clone(), prior, now, timings),
            JobOutcome::Retry => row.retry(prior, retry_delay, now, timings),
        }
    }

    const fn held_by(&self, claim: ClaimToken) -> Result<PersistentTimestamp, JobSettleRefusal> {
        match self.0.phase {
            JobPhase::Running {
                claim: holder,
                lease_end,
            } => {
                if holder.0.get() == claim.0.get() {
                    Ok(lease_end)
                } else {
                    Err(JobSettleRefusal::OtherClaim { holder })
                }
            }
            JobPhase::Scheduled | JobPhase::Done | JobPhase::Discarded(_) => {
                Err(JobSettleRefusal::NotRunning)
            }
        }
    }

    fn leased(
        &self,
        claim: ClaimToken,
        now: PersistentTimestamp,
        timings: &JobTimings,
    ) -> Result<Self, JobScheduleError> {
        let lease_end = after(now, timings.lease())?;
        // Another runner acts only when its own clock passes this instant, which is
        // at or after `lease_end` on this clock for any two clocks within the skew.
        let attention = after(lease_end, timings.max_clock_skew())?;
        Ok(Self(JobRowFields {
            phase: JobPhase::Running { claim, lease_end },
            attention,
            ..self.0.clone()
        }))
    }

    fn with_attempt(self, attempt: u32, prior: PriorAttempt) -> Self {
        Self(JobRowFields {
            attempt,
            prior,
            ..self.0
        })
    }

    fn finish(
        &self,
        now: PersistentTimestamp,
        timings: &JobTimings,
    ) -> Result<JobStep, JobScheduleError> {
        match self.0.schedule.after(FinishedOccurrence {
            occurrence: self.0.occurrence,
            due: self.0.due,
            backlog_runs: self.0.backlog_runs,
            now,
        }) {
            Advance::Ends => Ok(self.settled(
                JobPhase::Done,
                PriorAttempt::Resolved,
                after(now, timings.retain_settled())?,
            )),
            Advance::Next(next) => Ok(Self::waiting(self.at_occurrence(next, now))),
            Advance::Overflows => self.discard(
                DiscardReason::ScheduleOverflow,
                PriorAttempt::Resolved,
                now,
                timings,
            ),
        }
    }

    /// Every occurrence starts here, so each one has its own attempt budget.
    fn at_occurrence(&self, next: NextOccurrence, now: PersistentTimestamp) -> JobRowFields {
        JobRowFields {
            occurrence: next.occurrence,
            due: next.due,
            // A replayed occurrence is due in the past. Written at its due time it
            // would land below the runner's scan floor and wait for a full rescan.
            attention: next.due.max(now),
            attempt: 0,
            deferrals: 0,
            backlog_runs: next.backlog_runs,
            prior: PriorAttempt::Resolved,
            ..self.0.clone()
        }
    }

    fn defer(
        &self,
        delay: Duration,
        retry_delay: Duration,
        now: PersistentTimestamp,
        timings: &JobTimings,
    ) -> Result<JobStep, JobScheduleError> {
        let given_back = self
            .0
            .deferrals
            .checked_add(1)
            .filter(|deferrals| *deferrals <= timings.max_deferrals().get())
            .zip(self.0.attempt.checked_sub(1));
        // Nothing was attempted, so nothing was learned about an earlier attempt.
        let prior = self.0.prior;
        let Some((deferrals, attempt)) = given_back else {
            return self.retry(prior, retry_delay, now, timings);
        };
        match now.checked_add(delay) {
            Some(attention) => Ok(Self::waiting(JobRowFields {
                attention,
                attempt,
                deferrals,
                ..self.0.clone()
            })),
            None => self.discard(DiscardReason::ScheduleOverflow, prior, now, timings),
        }
    }

    fn retry(
        &self,
        prior: PriorAttempt,
        delay: Duration,
        now: PersistentTimestamp,
        timings: &JobTimings,
    ) -> Result<JobStep, JobScheduleError> {
        if self.0.attempt >= self.0.retry.max_attempts().get() {
            return self.discard(DiscardReason::AttemptsExhausted, prior, now, timings);
        }
        match now.checked_add(delay) {
            Some(attention) => Ok(Self::waiting(JobRowFields {
                attention,
                deferrals: 0,
                prior,
                ..self.0.clone()
            })),
            None => self.discard(DiscardReason::ScheduleOverflow, prior, now, timings),
        }
    }

    fn waiting(fields: JobRowFields) -> JobStep {
        JobStep {
            row: Self(JobRowFields {
                phase: JobPhase::Scheduled,
                ..fields
            }),
            payload: PayloadFate::Keep,
            unique: UniqueFate::Untouched,
        }
    }

    fn discard(
        &self,
        reason: DiscardReason,
        prior: PriorAttempt,
        now: PersistentTimestamp,
        timings: &JobTimings,
    ) -> Result<JobStep, JobScheduleError> {
        Ok(self.settled(
            JobPhase::Discarded(reason),
            prior,
            after(now, timings.retain_settled())?,
        ))
    }

    fn settled(
        &self,
        phase: JobPhase,
        prior: PriorAttempt,
        attention: PersistentTimestamp,
    ) -> JobStep {
        let payload = match phase {
            JobPhase::Done => PayloadFate::Drop,
            _ => PayloadFate::Keep,
        };
        let unique = match self.0.unique {
            UniquePolicy::Independent => UniqueFate::Untouched,
            UniquePolicy::OnePerKey(_) => UniqueFate::Release,
        };
        JobStep {
            row: Self(JobRowFields {
                phase,
                attention,
                deferrals: 0,
                prior,
                ..self.0.clone()
            }),
            payload,
            unique,
        }
    }
}
