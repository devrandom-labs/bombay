//! Job queue contracts: what a queue carries, who runs it and what time it is.

use core::fmt;
use core::future::Future;
use core::num::NonZeroU32;
use core::time::Duration;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

pub use crate::domain::durable::{
    ClaimToken, DiscardReason, EventOrigin, IdempotencyKey, JobId, JobKeyError, JobNameError,
    JobOrigin, JobOutcome, JobPeriod, JobPhase, JobQueueName, JobRow, JobRowFields, JobSchedule,
    JobTiming, JobTimings, JobTimingsError, MissedTicks, Occurrence, PersistentTimestamp,
    PriorAttempt, RetryPolicy, RetryPolicyError, RowOrigin, UniqueKey, UniquePolicy,
};

/// Declares one job queue.
pub trait JobQueueSchema: Send + Sync + 'static {
    /// Stable name of the queue and of its state table. It must parse as a
    /// [`JobQueueName`].
    const NAME: &'static str;
    /// Version written with every payload of this queue.
    const SCHEMA_VERSION: NonZeroU32 = NonZeroU32::MIN;
    /// What a job of this queue carries. The encoding it needs is required where
    /// the queue is registered.
    type Payload: Send + Sync + 'static;
}

/// Whether a recipient can read the table of the queue that issued a delivery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobReach {
    /// Issued by a queue of the recipient's own application and store.
    SameStore,
    /// Received from another application.
    OtherStore,
}

/// What a recipient needs to apply a job at most once.
///
/// It owns everything it names, so a worker can move it into a task or keep it
/// past the attempt. A clone shares the payload bytes.
#[derive(Clone)]
pub struct JobDelivery {
    queue: JobQueueName,
    origin: JobOrigin,
    id: JobId,
    occurrence: Occurrence,
    reach: JobReach,
    payload: Arc<[u8]>,
}

impl JobDelivery {
    /// A delivery received from another application's queue.
    #[must_use]
    pub fn received(
        queue: JobQueueName,
        origin: JobOrigin,
        id: JobId,
        occurrence: Occurrence,
        payload: impl Into<Arc<[u8]>>,
    ) -> Self {
        Self {
            queue,
            origin,
            id,
            occurrence,
            reach: JobReach::OtherStore,
            payload: payload.into(),
        }
    }

    /// A delivery issued by a queue of this application.
    #[cfg_attr(
        not(feature = "durable"),
        allow(dead_code, reason = "only the durable job runner issues deliveries")
    )]
    pub(crate) fn issued(
        queue: JobQueueName,
        origin: JobOrigin,
        id: JobId,
        occurrence: Occurrence,
        payload: impl Into<Arc<[u8]>>,
    ) -> Self {
        Self {
            reach: JobReach::SameStore,
            ..Self::received(queue, origin, id, occurrence, payload)
        }
    }

    #[must_use]
    pub const fn queue(&self) -> &JobQueueName {
        &self.queue
    }

    #[must_use]
    pub const fn origin(&self) -> &JobOrigin {
        &self.origin
    }

    #[must_use]
    pub const fn id(&self) -> &JobId {
        &self.id
    }

    #[must_use]
    pub const fn occurrence(&self) -> Occurrence {
        self.occurrence
    }

    #[must_use]
    pub const fn reach(&self) -> JobReach {
        self.reach
    }

    /// The payload exactly as stored, for transports and fingerprints.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
}

impl fmt::Debug for JobDelivery {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JobDelivery")
            .field("queue", &self.queue)
            .field("id", &self.id)
            .field("occurrence", &self.occurrence)
            .field("reach", &self.reach)
            .field("payload_len", &self.payload.len())
            .finish_non_exhaustive()
    }
}

/// What a transport that carried an attempt could not learn, for its runner.
#[derive(Clone, Debug, Default)]
pub(crate) struct AttemptEvidence(Arc<OnceLock<PriorAttempt>>);

impl AttemptEvidence {
    /// Whether every recipient of the attempt said what it did.
    #[cfg_attr(
        not(feature = "durable"),
        allow(dead_code, reason = "only the durable job runner settles attempts")
    )]
    pub(crate) fn seen(&self) -> PriorAttempt {
        self.0.get().copied().unwrap_or(PriorAttempt::Resolved)
    }
}

/// One claimed execution of one job.
pub struct JobAttempt<Payload> {
    delivery: JobDelivery,
    payload: Payload,
    attempt: NonZeroU32,
    prior: PriorAttempt,
    /// `None` for an attempt no runner settles.
    evidence: Option<AttemptEvidence>,
}

impl<Payload> JobAttempt<Payload> {
    #[must_use]
    pub const fn new(
        delivery: JobDelivery,
        payload: Payload,
        attempt: NonZeroU32,
        prior: PriorAttempt,
    ) -> Self {
        Self {
            delivery,
            payload,
            attempt,
            prior,
            evidence: None,
        }
    }

    /// Let the runner that settles this attempt read what its transport saw.
    #[cfg_attr(
        not(feature = "durable"),
        allow(dead_code, reason = "only the durable job runner settles attempts")
    )]
    pub(crate) fn observed_by(mut self, runner: &AttemptEvidence) -> Self {
        self.evidence = Some(runner.clone());
        self
    }

    /// A recipient took this attempt and may have run it without saying so.
    #[cfg_attr(
        not(feature = "remote"),
        allow(dead_code, reason = "only the mesh transport sends attempts away")
    )]
    pub(crate) fn mark_unresolved(&self) {
        if let Some(AttemptEvidence(seen)) = &self.evidence {
            // A second mark says the same.
            let _already_marked = seen.set(PriorAttempt::Unresolved);
        }
    }

    /// The decoded payload.
    #[must_use]
    pub const fn payload(&self) -> &Payload {
        &self.payload
    }

    /// Take the decoded payload.
    #[must_use]
    pub fn into_payload(self) -> Payload {
        self.payload
    }

    /// Counted from 1 within this occurrence, durable, and never reset by a
    /// change of runner.
    #[must_use]
    pub const fn attempt(&self) -> NonZeroU32 {
        self.attempt
    }

    #[must_use]
    pub const fn prior(&self) -> PriorAttempt {
        self.prior
    }

    /// The identity a recipient entity deduplicates by.
    #[must_use]
    pub const fn delivery(&self) -> &JobDelivery {
        &self.delivery
    }

    /// Take the delivery and the decoded payload.
    #[must_use]
    pub fn into_parts(self) -> (JobDelivery, Payload) {
        (self.delivery, self.payload)
    }
}

impl<Payload> fmt::Debug for JobAttempt<Payload> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JobAttempt")
            .field("delivery", &self.delivery)
            .field("attempt", &self.attempt)
            .field("prior", &self.prior)
            .finish_non_exhaustive()
    }
}

/// Executes the jobs of one queue.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot run the jobs of queue `{Q}`",
    label = "implement `JobWorker<{Q}>` for this type"
)]
pub trait JobWorker<Q: JobQueueSchema>: Send + Sync + 'static {
    type Error: core::error::Error + Send + Sync + 'static;

    /// Run one claimed attempt.
    ///
    /// An `Err` is retried like [`JobOutcome::Retry`], and leaves the attempt
    /// [`PriorAttempt::Unresolved`]: what it did is unknown.
    ///
    /// The future is dropped when the attempt's deadline or its lease ends, so it
    /// stops at its next `.await`. A worker that blocks its thread without
    /// awaiting cannot be stopped.
    fn run(
        &self,
        attempt: JobAttempt<Q::Payload>,
    ) -> impl Future<Output = Result<JobOutcome, Self::Error>> + Send;
}

/// Wall clock for durable instants.
///
/// It reads the operating system's clock unless a [`ManualPersistentClock`] lent
/// it; clones of a lent clock read the one instant their lender moves.
#[derive(Clone, Debug, Default)]
pub struct PersistentClock(Reading);

#[derive(Clone, Debug, Default)]
enum Reading {
    #[default]
    System,
    Manual(Arc<AtomicU64>),
}

impl PersistentClock {
    /// The operating system's wall clock. It reads the Unix epoch when the system
    /// clock is set before it.
    #[must_use]
    pub const fn system() -> Self {
        Self(Reading::System)
    }

    /// The current instant in milliseconds since the Unix epoch.
    #[must_use]
    pub fn now(&self) -> PersistentTimestamp {
        self.passed_everywhere(Duration::ZERO)
    }

    /// The latest instant that has passed at every node, when their clocks differ by at most
    /// `skew`. A lent clock is one instant for all its readers, so it has no skew.
    pub(crate) fn passed_everywhere(&self, skew: Duration) -> PersistentTimestamp {
        PersistentTimestamp::from_unix_millis(match &self.0 {
            Reading::System => SystemTime::now()
                .checked_sub(skew)
                .and_then(|passed| passed.duration_since(UNIX_EPOCH).ok())
                .map_or(0, |passed| {
                    u64::try_from(passed.as_millis()).unwrap_or(u64::MAX)
                }),
            Reading::Manual(millis) => millis.load(Ordering::Acquire),
        })
    }
}

/// A manual clock was asked to move past the last instant it can read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a manual clock at {now:?} cannot advance by {by:?}")]
pub struct ManualClockOverflow {
    /// The instant the clock still reads.
    pub now: PersistentTimestamp,
    /// The step that was refused.
    pub by: Duration,
}

/// An instant that moves only when its owner moves it, for deterministic hosts
/// and tests. Clones share the instant.
#[derive(Clone, Debug)]
pub struct ManualPersistentClock {
    millis: Arc<AtomicU64>,
}

impl ManualPersistentClock {
    /// A clock that reads `start` until it is advanced.
    #[must_use]
    pub fn starting_at(start: PersistentTimestamp) -> Self {
        Self {
            millis: Arc::new(AtomicU64::new(start.unix_millis())),
        }
    }

    /// The clock every durable component reads this instant through.
    #[must_use]
    pub fn clock(&self) -> PersistentClock {
        PersistentClock(Reading::Manual(Arc::clone(&self.millis)))
    }

    /// Move the instant forward by `by` and return the instant now read.
    ///
    /// # Errors
    /// Returns [`ManualClockOverflow`], leaving the instant unchanged, when the
    /// sum is past the last representable millisecond.
    pub fn advance(&self, by: Duration) -> Result<PersistentTimestamp, ManualClockOverflow> {
        let moved = |now: u64| PersistentTimestamp::from_unix_millis(now).checked_add(by);
        let overflow = |now: u64| ManualClockOverflow {
            now: PersistentTimestamp::from_unix_millis(now),
            by,
        };
        let before = self
            .millis
            .try_update(Ordering::AcqRel, Ordering::Acquire, |now| {
                moved(now).map(PersistentTimestamp::unix_millis)
            })
            .map_err(overflow)?;
        moved(before).ok_or_else(|| overflow(before))
    }
}
