//! Validated reminder dispatcher configuration, cycle reports, and lifecycle handle.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Notify, Semaphore, watch};
use tokio::task::{JoinError, JoinHandle};

use crate::ports::reminder::{
    HostingEpoch, OwnedReminderKey, PersistentTimestamp, ReminderRefusal,
};

const STANDARD_MAX_IN_FLIGHT: NonZeroUsize = NonZeroUsize::MIN.saturating_add(15);
const STANDARD_BATCH_LIMIT: NonZeroUsize = NonZeroUsize::MIN.saturating_add(63);
const STANDARD_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Configuration validation failure for [`ReminderDispatcherConfig`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ReminderConfigError {
    /// The background poll interval was zero.
    #[error("reminder poll interval must be non-zero")]
    ZeroPollInterval,
    /// `max_in_flight` exceeded Tokio's [`Semaphore::MAX_PERMITS`] ceiling.
    #[error("reminder max_in_flight ({value}) exceeds Tokio Semaphore::MAX_PERMITS")]
    MaxInFlightAboveLimit {
        /// The rejected concurrency bound.
        value: NonZeroUsize,
    },
}

/// Validated concurrency and scheduling bounds for [`super::ReminderDispatcher`] (`REM-06`).
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReminderDispatcherConfig {
    max_in_flight: NonZeroUsize,
    batch_limit: NonZeroUsize,
    poll_interval: Duration,
}

impl ReminderDispatcherConfig {
    /// Standard preset: `max_in_flight = 16`, `batch_limit = 64`, `poll_interval = 100ms`.
    pub const fn standard() -> Self {
        Self {
            max_in_flight: STANDARD_MAX_IN_FLIGHT,
            batch_limit: STANDARD_BATCH_LIMIT,
            poll_interval: STANDARD_POLL_INTERVAL,
        }
    }

    /// Set the maximum concurrent in-flight reminder tasks permitted by the dispatcher semaphore.
    ///
    /// # Errors
    ///
    /// Returns [`ReminderConfigError::MaxInFlightAboveLimit`] when
    /// `max_in_flight.get() > Semaphore::MAX_PERMITS`.
    pub fn with_max_in_flight(
        mut self,
        max_in_flight: NonZeroUsize,
    ) -> Result<Self, ReminderConfigError> {
        if max_in_flight.get() > Semaphore::MAX_PERMITS {
            return Err(ReminderConfigError::MaxInFlightAboveLimit {
                value: max_in_flight,
            });
        }
        self.max_in_flight = max_in_flight;
        Ok(self)
    }

    /// Set the maximum actionable rows loaded per `drain_scope` page.
    pub const fn with_batch_limit(mut self, batch_limit: NonZeroUsize) -> Self {
        self.batch_limit = batch_limit;
        self
    }

    /// Set the background poll interval.
    ///
    /// # Errors
    ///
    /// Returns [`ReminderConfigError::ZeroPollInterval`] when `poll_interval.is_zero()`.
    pub fn with_poll_interval(
        mut self,
        poll_interval: Duration,
    ) -> Result<Self, ReminderConfigError> {
        if poll_interval.is_zero() {
            return Err(ReminderConfigError::ZeroPollInterval);
        }
        self.poll_interval = poll_interval;
        Ok(self)
    }

    /// Maximum concurrent in-flight reminder claim/deliver/consume tasks.
    #[must_use]
    pub const fn max_in_flight(&self) -> NonZeroUsize {
        self.max_in_flight
    }

    /// Maximum actionable rows requested per `drain_scope` page.
    #[must_use]
    pub const fn batch_limit(&self) -> NonZeroUsize {
        self.batch_limit
    }

    /// Background worker poll interval ceiling.
    #[must_use]
    pub const fn poll_interval(&self) -> Duration {
        self.poll_interval
    }
}

impl Default for ReminderDispatcherConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Whether `drain_scope` exhausted the current actionable scan or left more pages behind a cursor.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PaginationStatus {
    /// No further actionable page remained after this scan.
    Exhausted,
    /// The store returned a continuation cursor indicating more actionable rows remain.
    HasMore,
}

/// Per-item error conserved in [`ReminderCycleReport::failures`] without aborting sibling items (Law 2).
#[derive(Debug)]
pub enum ReminderItemFailure<StoreError, DeliveryError> {
    /// Post-claim fresh snapshot reload failed with an uncertain store read error.
    StoreRead {
        /// Reminder key whose reload failed.
        key: OwnedReminderKey,
        /// Underlying store error cause.
        cause: StoreError,
    },
    /// Claim or consumption write failed with an uncertain store error.
    StoreWrite {
        /// Reminder key whose write failed.
        key: OwnedReminderKey,
        /// Underlying store error cause.
        cause: StoreError,
    },
    /// Target entity delivery returned an error (conserved as `Uncertain`).
    DeliveryFailed {
        /// Reminder key whose delivery failed.
        key: OwnedReminderKey,
        /// Underlying delivery error cause.
        cause: DeliveryError,
    },
    /// Layer 2a state machine or store refused a transition outside fencing/supersession.
    Refused {
        /// Reminder key that was refused.
        key: OwnedReminderKey,
        /// Exact Layer 2a refusal.
        refusal: ReminderRefusal,
    },
    /// Stream command generation issuance reached `u64::MAX` exhaustion.
    IssuanceExhausted {
        /// Reminder key that could not acquire a command generation.
        key: OwnedReminderKey,
    },
    /// A non-pristine stream returned reminder rows without a command retention horizon.
    MissingHorizon {
        /// Reminder key whose stream lacked a horizon.
        key: OwnedReminderKey,
    },
    /// A per-record dispatcher task panicked; sibling items still drained to completion.
    TaskPanicked {
        /// Join error capturing the panic cause.
        cause: JoinError,
    },
}

/// Outcome summary of one [`super::ReminderDispatcher::drain_scope`] cycle.
#[must_use]
#[derive(Debug)]
pub struct ReminderCycleReport<StoreError, DeliveryError> {
    /// Number of actionable records inspected in this cycle.
    pub inspected: usize,
    /// Number of `First` reminder claims newly committed.
    pub claimed: usize,
    /// Number of prior-epoch reminder claims newly adopted (`REM-03`).
    pub adopted: usize,
    /// Number of reminder deliveries committed after `ReminderDeliveryOutcome::Consumed`.
    pub consumed: usize,
    /// Number of reminder deliveries committed after `ReminderDeliveryOutcome::Rejected`.
    pub rejected: usize,
    /// Number of reminder deliveries reconciled after `ReminderDeliveryOutcome::AlreadyConsumed`.
    pub deduplicated: usize,
    /// Number of deliveries deferred by the target entity (claim left intact).
    pub deferred: usize,
    /// Number of inspected rows still waiting on a future deadline.
    pub waiting: usize,
    /// Number of inspected rows waiting on command generation issuance above expiration.
    pub awaiting_issuance: usize,
    /// Number of consumed ticks whose successor cursor is `ReminderCursor::Replay { .. }`.
    pub replay_pending: usize,
    /// Number of epoch-fenced refusals encountered.
    pub fenced: usize,
    /// First authoritative fencing epoch observed during this cycle (conserving `None` vs `Some(e)`).
    pub fenced_by: Option<Option<HostingEpoch>>,
    /// Number of superseded, cancelled, or stale reminder transitions encountered.
    pub superseded: usize,
    /// Number of writes authoritatively refused due to optimistic-concurrency contention.
    pub contended: usize,
    /// Number of uncertain store or delivery outcomes encountered (Law 2).
    pub uncertain: usize,
    /// Earliest future deadline observed across the scope or inspected `WaitUntil` rows.
    pub next_due: Option<PersistentTimestamp>,
    /// Whether additional actionable pages remain behind the rotated scope cursor.
    pub pagination: PaginationStatus,
    /// Conserved per-item store, delivery, refusal, horizon, or task panic causes (Law 2).
    pub failures: Vec<ReminderItemFailure<StoreError, DeliveryError>>,
}

impl<StoreError, DeliveryError> Default for ReminderCycleReport<StoreError, DeliveryError> {
    fn default() -> Self {
        Self {
            inspected: 0,
            claimed: 0,
            adopted: 0,
            consumed: 0,
            rejected: 0,
            deduplicated: 0,
            deferred: 0,
            waiting: 0,
            awaiting_issuance: 0,
            replay_pending: 0,
            fenced: 0,
            fenced_by: None,
            superseded: 0,
            contended: 0,
            uncertain: 0,
            next_due: None,
            pagination: PaginationStatus::Exhausted,
            failures: Vec::new(),
        }
    }
}

impl<StoreError, DeliveryError> ReminderCycleReport<StoreError, DeliveryError> {
    pub(super) fn fold_next_due(&mut self, due: PersistentTimestamp) {
        self.next_due = Some(match self.next_due {
            Some(existing) => existing.min(due),
            None => due,
        });
    }

    pub(super) const fn made_progress(&self) -> bool {
        self.claimed > 0
            || self.adopted > 0
            || self.consumed > 0
            || self.rejected > 0
            || self.deduplicated > 0
    }

    pub(super) fn merge(&mut self, other: Self) {
        self.inspected = self.inspected.saturating_add(other.inspected);
        self.claimed = self.claimed.saturating_add(other.claimed);
        self.adopted = self.adopted.saturating_add(other.adopted);
        self.consumed = self.consumed.saturating_add(other.consumed);
        self.rejected = self.rejected.saturating_add(other.rejected);
        self.deduplicated = self.deduplicated.saturating_add(other.deduplicated);
        self.deferred = self.deferred.saturating_add(other.deferred);
        self.waiting = self.waiting.saturating_add(other.waiting);
        self.awaiting_issuance = self
            .awaiting_issuance
            .saturating_add(other.awaiting_issuance);
        self.replay_pending = self.replay_pending.saturating_add(other.replay_pending);
        self.fenced = self.fenced.saturating_add(other.fenced);
        if self.fenced_by.is_none() {
            self.fenced_by = other.fenced_by;
        }
        self.superseded = self.superseded.saturating_add(other.superseded);
        self.contended = self.contended.saturating_add(other.contended);
        self.uncertain = self.uncertain.saturating_add(other.uncertain);
        if let Some(due) = other.next_due {
            self.fold_next_due(due);
        }
        self.failures.extend(other.failures);
    }

    pub(super) fn record_refusal(&mut self, key: OwnedReminderKey, refusal: ReminderRefusal) {
        match refusal {
            ReminderRefusal::EpochFenced(mismatch) => {
                self.fenced = self.fenced.saturating_add(1);
                if self.fenced_by.is_none() {
                    self.fenced_by = Some(mismatch.current());
                }
            }
            ReminderRefusal::SupersededWrite | ReminderRefusal::Absent => {
                self.superseded = self.superseded.saturating_add(1);
            }
            other => {
                self.failures.push(ReminderItemFailure::Refused {
                    key,
                    refusal: other,
                });
            }
        }
    }
}

/// Cycle-level failure preventing any batch inspection for the scope.
#[derive(Debug, thiserror::Error)]
pub enum ReminderDispatcherError<StoreError> {
    /// Reading actionable reminders from [`crate::ports::reminder::ReminderPort`] failed.
    #[error("reminder store read failed")]
    StoreRead(#[source] StoreError),
}

/// Why a background [`ReminderDispatcherHandle`] worker exited.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum ReminderShutdownReason {
    /// Caller requested graceful shutdown via [`ReminderDispatcherHandle::close`].
    Closed,
    /// Scope's hosting authority changed or disappeared; worker stopped automatically.
    EpochFenced {
        /// Authoritative epoch observed when the worker was fenced.
        observed: Option<HostingEpoch>,
    },
}

/// Summary returned by consuming [`ReminderDispatcherHandle::close`].
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub struct ReminderShutdownReport {
    /// Why the background worker stopped.
    pub reason: ReminderShutdownReason,
    /// Total drain cycles executed.
    pub cycles: u64,
    /// Cumulative occurrences committed via `Consumed`.
    pub consumed: u64,
    /// Cumulative occurrences settled via `Rejected`.
    pub rejected: u64,
    /// Cumulative occurrences reconciled via `AlreadyConsumed`.
    pub deduplicated: u64,
    /// Cumulative `StoreRead` errors observed across cycles.
    pub store_read_errors: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ShutdownSignal {
    Running,
    Stop,
}

/// Handle to a running background reminder worker with wake notification and graceful close.
#[must_use = "call close().await to drain and join the background reminder worker"]
pub struct ReminderDispatcherHandle {
    wake: Arc<Notify>,
    shutdown: watch::Sender<ShutdownSignal>,
    task: Option<JoinHandle<ReminderShutdownReport>>,
}

impl ReminderDispatcherHandle {
    pub(super) const fn new(
        wake: Arc<Notify>,
        shutdown: watch::Sender<ShutdownSignal>,
        task: JoinHandle<ReminderShutdownReport>,
    ) -> Self {
        Self {
            wake,
            shutdown,
            task: Some(task),
        }
    }

    /// Wake the background worker immediately (for example, after scheduling a new reminder).
    pub fn wake(&self) {
        self.wake.notify_one();
    }

    /// Stop scheduling new cycles, await any active `drain_scope` batch to settle, and join.
    ///
    /// # Errors
    ///
    /// Returns [`JoinError`] if the background worker task panicked or was cancelled.
    pub async fn close(mut self) -> Result<ReminderShutdownReport, JoinError> {
        self.shutdown.send_replace(ShutdownSignal::Stop);
        self.wake.notify_one();
        match self.task.take() {
            Some(task) => task.await,
            None => Ok(ReminderShutdownReport {
                reason: ReminderShutdownReason::Closed,
                cycles: 0,
                consumed: 0,
                rejected: 0,
                deduplicated: 0,
                store_read_errors: 0,
            }),
        }
    }
}

impl Drop for ReminderDispatcherHandle {
    fn drop(&mut self) {
        self.shutdown.send_replace(ShutdownSignal::Stop);
        self.wake.notify_one();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}
