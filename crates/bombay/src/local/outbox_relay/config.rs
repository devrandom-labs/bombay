//! Validated outbox relay configuration, retry policy, cycle reports, and lifecycle handle.

use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Notify, watch};
use tokio::task::{JoinError, JoinHandle};

use crate::ports::outbox::{
    HostingEpoch, OutboxCommit, OutboxProgress, OutboxRefusal, OutboxTime, OwnedDeliveryToken,
    OwnedOutboxRoute, PoisonDisposition, PriorPublication, PublicationObservation,
    PublicationOutcome, PublicationRefusal, UncertainPublication,
};

const STANDARD_MAX_ATTEMPTS: NonZeroU32 = NonZeroU32::MIN.saturating_add(4);
const STANDARD_MAX_IN_FLIGHT: NonZeroUsize = NonZeroUsize::MIN.saturating_add(15);
const STANDARD_BATCH_LIMIT: NonZeroUsize = NonZeroUsize::MIN.saturating_add(63);
const STANDARD_INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const STANDARD_MAX_BACKOFF: Duration = Duration::from_secs(30);
const STANDARD_POLL_INTERVAL: Duration = Duration::from_millis(100);
const STANDARD_ACK_TIMEOUT: Duration = Duration::from_secs(5);

/// Terminal disposition applied when retries are exhausted or a recorded rejection arrives.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TerminalPoisonDisposition {
    /// Quarantine the intent for operator inspection and explicit replay.
    Quarantine,
    /// Dead-letter the intent when no prior unresolved publication exists.
    DeadLetter,
}

impl TerminalPoisonDisposition {
    const fn to_poison_disposition(self) -> PoisonDisposition {
        match self {
            Self::Quarantine => PoisonDisposition::Quarantine,
            Self::DeadLetter => PoisonDisposition::DeadLetter,
        }
    }
}

/// Configuration validation failure for [`OutboxRetryPolicy`] and [`OutboxRelayConfig`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum OutboxConfigError {
    /// The initial retry backoff exceeded the maximum retry backoff.
    #[error("initial backoff must not exceed max backoff")]
    BackoffInverted,
    /// The background poll interval was zero.
    #[error("poll interval must be non-zero")]
    ZeroPollInterval,
    /// The asynchronous acknowledgement timeout was zero.
    #[error("acknowledgement timeout must be non-zero")]
    ZeroAckTimeout,
}

/// Validated retry and poison policy for [`super::OutboxRelay`] (`OUT-06`).
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OutboxRetryPolicy {
    max_attempts: NonZeroU32,
    initial_backoff: Duration,
    max_backoff: Duration,
    terminal_refusal: TerminalPoisonDisposition,
}

impl OutboxRetryPolicy {
    /// Standard preset: 5 attempts, 100ms initial backoff capped at 30s, `Quarantine` on exhaustion.
    pub const fn standard() -> Self {
        Self {
            max_attempts: STANDARD_MAX_ATTEMPTS,
            initial_backoff: STANDARD_INITIAL_BACKOFF,
            max_backoff: STANDARD_MAX_BACKOFF,
            terminal_refusal: TerminalPoisonDisposition::Quarantine,
        }
    }

    /// Construct a validated retry policy.
    ///
    /// # Errors
    ///
    /// Returns [`OutboxConfigError::BackoffInverted`] when `initial_backoff > max_backoff`.
    pub fn new(
        max_attempts: NonZeroU32,
        initial_backoff: Duration,
        max_backoff: Duration,
        terminal_refusal: TerminalPoisonDisposition,
    ) -> Result<Self, OutboxConfigError> {
        if initial_backoff > max_backoff {
            return Err(OutboxConfigError::BackoffInverted);
        }
        Ok(Self {
            max_attempts,
            initial_backoff,
            max_backoff,
            terminal_refusal,
        })
    }

    /// Maximum publication attempts before terminal poison handling.
    #[must_use]
    pub const fn max_attempts(&self) -> NonZeroU32 {
        self.max_attempts
    }

    /// Initial retry delay applied after the first failed attempt.
    #[must_use]
    pub const fn initial_backoff(&self) -> Duration {
        self.initial_backoff
    }

    /// Upper bound for exponential retry backoff.
    #[must_use]
    pub const fn max_backoff(&self) -> Duration {
        self.max_backoff
    }

    /// Terminal disposition used when retries are exhausted or a recorded rejection arrives.
    pub const fn terminal_refusal(&self) -> TerminalPoisonDisposition {
        self.terminal_refusal
    }

    /// Saturating exponential backoff:
    /// `initial_backoff.saturating_mul(1u32 << attempts.saturating_sub(1).min(31)).min(max_backoff)`.
    #[must_use]
    pub fn backoff_for_attempt(&self, attempts: u32) -> Duration {
        let shift = attempts.saturating_sub(1).min(31);
        self.initial_backoff
            .saturating_mul(1u32 << shift)
            .min(self.max_backoff)
    }

    /// Saturating retry deadline after `attempts` starting from `now`.
    pub fn deadline_after(&self, now: OutboxTime, attempts: u32) -> OutboxTime {
        deadline_with(now, self.backoff_for_attempt(attempts))
    }
}

impl Default for OutboxRetryPolicy {
    fn default() -> Self {
        Self::standard()
    }
}

/// Validated concurrency and scheduling bounds for [`super::OutboxRelay`] (`OUT-02`).
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OutboxRelayConfig {
    max_in_flight: NonZeroUsize,
    batch_limit: NonZeroUsize,
    poll_interval: Duration,
    ack_timeout: Duration,
    retry: OutboxRetryPolicy,
}

impl OutboxRelayConfig {
    /// Standard preset: `max_in_flight = 16`, `batch_limit = 64`, `poll_interval = 100ms`,
    /// `ack_timeout = 5s`, standard retry policy.
    pub const fn standard() -> Self {
        Self {
            max_in_flight: STANDARD_MAX_IN_FLIGHT,
            batch_limit: STANDARD_BATCH_LIMIT,
            poll_interval: STANDARD_POLL_INTERVAL,
            ack_timeout: STANDARD_ACK_TIMEOUT,
            retry: OutboxRetryPolicy::standard(),
        }
    }

    /// Set the maximum concurrent in-flight publications permitted by the relay semaphore.
    pub const fn with_max_in_flight(mut self, max_in_flight: NonZeroUsize) -> Self {
        self.max_in_flight = max_in_flight;
        self
    }

    /// Set the maximum actionable rows loaded per `drain_origin` page.
    pub const fn with_batch_limit(mut self, batch_limit: NonZeroUsize) -> Self {
        self.batch_limit = batch_limit;
        self
    }

    /// Set the background poll interval.
    ///
    /// # Errors
    ///
    /// Returns [`OutboxConfigError::ZeroPollInterval`] when `poll_interval.is_zero()`.
    pub fn with_poll_interval(
        mut self,
        poll_interval: Duration,
    ) -> Result<Self, OutboxConfigError> {
        if poll_interval.is_zero() {
            return Err(OutboxConfigError::ZeroPollInterval);
        }
        self.poll_interval = poll_interval;
        Ok(self)
    }

    /// Set the timeout before an `AwaitAcknowledgement` attempt is recovered via `OutboxEvent::Recover`.
    ///
    /// # Errors
    ///
    /// Returns [`OutboxConfigError::ZeroAckTimeout`] when `ack_timeout.is_zero()`.
    pub fn with_ack_timeout(mut self, ack_timeout: Duration) -> Result<Self, OutboxConfigError> {
        if ack_timeout.is_zero() {
            return Err(OutboxConfigError::ZeroAckTimeout);
        }
        self.ack_timeout = ack_timeout;
        Ok(self)
    }

    /// Set the retry and poison policy.
    pub const fn with_retry(mut self, retry: OutboxRetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    /// Maximum concurrent in-flight publications.
    #[must_use]
    pub const fn max_in_flight(&self) -> NonZeroUsize {
        self.max_in_flight
    }

    /// Maximum actionable rows requested per `drain_origin` page.
    #[must_use]
    pub const fn batch_limit(&self) -> NonZeroUsize {
        self.batch_limit
    }

    /// Background worker poll interval.
    #[must_use]
    pub const fn poll_interval(&self) -> Duration {
        self.poll_interval
    }

    /// Timeout before recovering an unconfirmed `AwaitAcknowledgement` attempt.
    #[must_use]
    pub const fn ack_timeout(&self) -> Duration {
        self.ack_timeout
    }

    /// Configured retry and poison policy.
    pub const fn retry(&self) -> OutboxRetryPolicy {
        self.retry
    }
}

impl Default for OutboxRelayConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Per-item error conserved in [`OutboxCycleReport::failures`] without aborting sibling items (Law 2).
#[derive(Debug)]
pub enum OutboxItemFailure<StoreError, TransportError> {
    /// Store checkpoint write failed with an uncertain I/O error.
    StoreWrite {
        /// Delivery token whose write failed.
        token: OwnedDeliveryToken,
        /// Underlying store error cause.
        cause: StoreError,
    },
    /// Transport publish or reconcile call returned an error (mapped to uncertain/unknown).
    Transport {
        /// Delivery token whose transport call failed.
        token: OwnedDeliveryToken,
        /// Underlying transport error cause.
        cause: TransportError,
    },
    /// State machine or store refused a transition for a reason other than fencing/supersession.
    Refused {
        /// Delivery token that was refused.
        token: OwnedDeliveryToken,
        /// Exact Layer 2a refusal.
        refusal: OutboxRefusal,
    },
    /// A per-record relay task panicked; sibling items still drained to completion.
    TaskPanicked {
        /// Join error capturing the panic cause.
        cause: JoinError,
    },
}

/// Outcome summary of one `drain_origin` or `confirm_publication` execution.
#[must_use]
#[derive(Debug)]
pub struct OutboxCycleReport<StoreError, TransportError> {
    /// Number of actionable records inspected in this cycle.
    pub inspected: usize,
    /// Number of intents newly committed to `Published`.
    pub published: usize,
    /// Number of intents newly scheduled for `RetryAt`.
    pub retried: usize,
    /// Number of intents newly transitioned into `Reconciling`.
    pub reconciling: usize,
    /// Number of intents newly committed to `Quarantined`.
    pub quarantined: usize,
    /// Number of intents newly committed to `DeadLettered`.
    pub dead_lettered: usize,
    /// Number of epoch-fenced refusals encountered.
    pub fenced: usize,
    /// First authoritative fencing epoch observed during this cycle (from pre-batch authority
    /// check or mid-batch `OutboxRefusal::EpochFenced(mismatch)`), conserving `None` vs `Some(e)`.
    pub fenced_by: Option<Option<HostingEpoch>>,
    /// Number of superseded checkpoint writes or stale confirmation attempts.
    pub superseded: usize,
    /// Number of writes authoritatively refused due to optimistic-concurrency contention.
    pub contended: usize,
    /// Number of uncertain store write failures encountered.
    pub uncertain: usize,
    /// Number of records waiting on retry deadline, async acknowledgement, or reconciliation.
    pub awaiting: usize,
    /// Conserved per-item store, transport, refusal, or task panic causes (Law 2).
    pub failures: Vec<OutboxItemFailure<StoreError, TransportError>>,
}

impl<StoreError, TransportError> Default for OutboxCycleReport<StoreError, TransportError> {
    fn default() -> Self {
        Self {
            inspected: 0,
            published: 0,
            retried: 0,
            reconciling: 0,
            quarantined: 0,
            dead_lettered: 0,
            fenced: 0,
            fenced_by: None,
            superseded: 0,
            contended: 0,
            uncertain: 0,
            awaiting: 0,
            failures: Vec::new(),
        }
    }
}

impl<StoreError, TransportError> OutboxCycleReport<StoreError, TransportError> {
    pub(super) fn merge(&mut self, other: Self) {
        self.inspected = self.inspected.saturating_add(other.inspected);
        self.published = self.published.saturating_add(other.published);
        self.retried = self.retried.saturating_add(other.retried);
        self.reconciling = self.reconciling.saturating_add(other.reconciling);
        self.quarantined = self.quarantined.saturating_add(other.quarantined);
        self.dead_lettered = self.dead_lettered.saturating_add(other.dead_lettered);
        self.fenced = self.fenced.saturating_add(other.fenced);
        if self.fenced_by.is_none() {
            self.fenced_by = other.fenced_by;
        }
        self.superseded = self.superseded.saturating_add(other.superseded);
        self.contended = self.contended.saturating_add(other.contended);
        self.uncertain = self.uncertain.saturating_add(other.uncertain);
        self.awaiting = self.awaiting.saturating_add(other.awaiting);
        self.failures.extend(other.failures);
    }

    pub(super) fn record_refusal(&mut self, token: OwnedDeliveryToken, refusal: OutboxRefusal) {
        match refusal {
            OutboxRefusal::EpochFenced(mismatch) => {
                self.fenced = self.fenced.saturating_add(1);
                if self.fenced_by.is_none() {
                    self.fenced_by = Some(mismatch.current());
                }
            }
            OutboxRefusal::SupersededWrite => {
                self.superseded = self.superseded.saturating_add(1);
            }
            other => {
                self.failures.push(OutboxItemFailure::Refused {
                    token,
                    refusal: other,
                });
            }
        }
    }

    pub(super) fn record_applied_progress(&mut self, progress: OutboxProgress) {
        match progress {
            OutboxProgress::Published(_) => {
                self.published = self.published.saturating_add(1);
            }
            OutboxProgress::RetryAt { .. } => {
                self.retried = self.retried.saturating_add(1);
            }
            OutboxProgress::Reconciling => {
                self.reconciling = self.reconciling.saturating_add(1);
            }
            OutboxProgress::Quarantined(_) => {
                self.quarantined = self.quarantined.saturating_add(1);
            }
            OutboxProgress::DeadLettered => {
                self.dead_lettered = self.dead_lettered.saturating_add(1);
            }
            OutboxProgress::Ready | OutboxProgress::Publishing(_) => {}
        }
    }

    pub(super) fn record_progress_commit(
        &mut self,
        token: OwnedDeliveryToken,
        next_progress: OutboxProgress,
        result: Result<OutboxCommit, StoreError>,
    ) {
        match result {
            Ok(OutboxCommit::Applied) => self.record_applied_progress(next_progress),
            Ok(OutboxCommit::Refused(refusal)) => self.record_refusal(token, refusal),
            Ok(OutboxCommit::Contended) => {
                self.contended = self.contended.saturating_add(1);
            }
            Err(cause) => {
                self.uncertain = self.uncertain.saturating_add(1);
                self.failures
                    .push(OutboxItemFailure::StoreWrite { token, cause });
            }
        }
    }
}

/// Cycle-level failure preventing any batch inspection for the origin.
#[derive(Debug, thiserror::Error)]
pub enum OutboxRelayError<StoreError> {
    /// Reading actionable records or a point snapshot from [`crate::ports::outbox::OutboxPort`] failed.
    #[error("outbox store read failed")]
    StoreRead(#[source] StoreError),
}

/// Why a background [`OutboxRelayHandle`] worker exited.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum OutboxShutdownReason {
    /// Caller requested graceful shutdown via [`OutboxRelayHandle::close`].
    Closed,
    /// Origin stream's hosting authority changed or disappeared; worker stopped automatically.
    EpochFenced {
        /// Authoritative epoch observed when the worker was fenced.
        observed: Option<HostingEpoch>,
    },
}

/// Summary returned by consuming [`OutboxRelayHandle::close`].
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub struct OutboxShutdownReport {
    /// Why the background worker stopped.
    pub reason: OutboxShutdownReason,
    /// Total drain cycles executed.
    pub cycles: u64,
    /// Cumulative intents committed to `Published`.
    pub published: u64,
    /// Cumulative intents committed to `Quarantined`.
    pub quarantined: u64,
    /// Cumulative intents committed to `DeadLettered`.
    pub dead_lettered: u64,
    /// Cumulative `StoreRead` errors observed across cycles.
    pub store_read_errors: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ShutdownSignal {
    Running,
    Stop,
}

/// Handle to a running background outbox worker with wake notification and graceful close.
#[must_use = "call close().await to drain and join the background outbox worker"]
pub struct OutboxRelayHandle {
    wake: Arc<Notify>,
    shutdown: watch::Sender<ShutdownSignal>,
    task: Option<JoinHandle<OutboxShutdownReport>>,
}

impl OutboxRelayHandle {
    pub(super) const fn new(
        wake: Arc<Notify>,
        shutdown: watch::Sender<ShutdownSignal>,
        task: JoinHandle<OutboxShutdownReport>,
    ) -> Self {
        Self {
            wake,
            shutdown,
            task: Some(task),
        }
    }

    /// Wake the background worker immediately (for example, after committing new outbox intents).
    pub fn wake(&self) {
        self.wake.notify_one();
    }

    /// Stop scheduling new cycles, await any active `drain_origin` batch to settle, and join.
    ///
    /// # Errors
    ///
    /// Returns [`JoinError`] if the background worker task panicked or was cancelled.
    pub async fn close(mut self) -> Result<OutboxShutdownReport, JoinError> {
        self.shutdown.send_replace(ShutdownSignal::Stop);
        self.wake.notify_one();
        match self.task.take() {
            Some(task) => task.await,
            None => Ok(OutboxShutdownReport {
                reason: OutboxShutdownReason::Closed,
                cycles: 0,
                published: 0,
                quarantined: 0,
                dead_lettered: 0,
                store_read_errors: 0,
            }),
        }
    }
}

impl Drop for OutboxRelayHandle {
    fn drop(&mut self) {
        self.shutdown.send_replace(ShutdownSignal::Stop);
        self.wake.notify_one();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

pub(super) fn deadline_with(now: OutboxTime, delta: Duration) -> OutboxTime {
    if delta.is_zero() {
        return now;
    }
    let millis = u64::try_from(delta.as_millis()).unwrap_or(u64::MAX).max(1);
    OutboxTime::from_unix_millis(now.unix_millis().saturating_add(millis))
}

pub(super) fn build_publication_observation(
    route: &OwnedOutboxRoute,
    prior: PriorPublication,
    outcome: PublicationOutcome,
    attempts: u32,
    now: OutboxTime,
    retry: OutboxRetryPolicy,
) -> PublicationObservation {
    match outcome {
        PublicationOutcome::Confirmed(confirmation) => {
            PublicationObservation::Confirmed(confirmation)
        }
        PublicationOutcome::Refused(evidence) => {
            let disposition = match evidence {
                PublicationRefusal::RecordedRejection => {
                    retry.terminal_refusal.to_poison_disposition()
                }
                PublicationRefusal::Attempt | PublicationRefusal::Token => {
                    if attempts < retry.max_attempts.get() {
                        PoisonDisposition::RetryAfter(retry.deadline_after(now, attempts))
                    } else if prior == PriorPublication::Unresolved
                        && evidence == PublicationRefusal::Attempt
                    {
                        PoisonDisposition::Quarantine
                    } else {
                        retry.terminal_refusal.to_poison_disposition()
                    }
                }
            };
            PublicationObservation::Refused {
                evidence,
                disposition,
            }
        }
        PublicationOutcome::Uncertain => {
            let recovery = if route.reconciles() {
                UncertainPublication::Reconcile
            } else if attempts < retry.max_attempts.get() {
                UncertainPublication::RetryAt(retry.deadline_after(now, attempts))
            } else {
                UncertainPublication::Quarantine
            };
            PublicationObservation::Unknown(recovery)
        }
    }
}
