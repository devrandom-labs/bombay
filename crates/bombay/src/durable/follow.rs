//! What interrupts a log follower, and how it waits for a store that applied nothing.

use core::future::Future;
use core::pin::Pin;
use core::time::Duration;

use mnesis_store::StoreError;
use mnesis_store::checkpoint::{CheckpointError, CheckpointRejection};
use tokio::sync::watch;
use tokio::time::{Instant, timeout_at};

use super::fault_escalation::{StoreAnswer, classify};
use super::projection::worker::ProjectionFailure;
use super::retry::Backoff;
use crate::domain::durable::RetryPolicy;

/// Why a follower must leave its place in the log.
#[derive(Debug)]
pub(crate) enum Setback {
    /// Another writer replaced the checkpoint. Reload it and follow from there.
    Conflict,
    /// The store proves it applied nothing. Pause, reload and repeat.
    Refused,
    /// The follower cannot continue.
    Failed(ProjectionFailure),
}

impl From<ProjectionFailure> for Setback {
    fn from(failure: ProjectionFailure) -> Self {
        Self::Failed(failure)
    }
}

impl Setback {
    /// Judge a bare store error by its provenance.
    pub(crate) fn of_store(cause: impl StoreError) -> Self {
        match classify(&cause) {
            StoreAnswer::Repeat => Self::Refused,
            StoreAnswer::Fault => Self::Failed(ProjectionFailure::store(cause)),
        }
    }

    pub(crate) fn of_checkpoint<E: StoreError>(error: CheckpointError<E>) -> Self {
        match error {
            CheckpointError::NotApplied(_) => Self::Refused,
            CheckpointError::Store(cause) => Self::of_store(cause),
            CheckpointError::Rejected(rejection) => Self::of_rejection(rejection),
            unknown => Self::Failed(ProjectionFailure::store(unknown)),
        }
    }

    pub(crate) fn of_rejection(rejection: CheckpointRejection) -> Self {
        match rejection {
            CheckpointRejection::Conflict { .. } => Self::Conflict,
            broken @ (CheckpointRejection::NonIncreasingPosition
            | CheckpointRejection::RevisionOverflow) => {
                Self::Failed(ProjectionFailure::store(broken))
            }
            refused => Self::Failed(ProjectionFailure::read_side(refused)),
        }
    }
}

/// How long a stopped follower waits when no retirement names an instant: the application
/// is still starting, or was dropped without shutdown.
const UNSCHEDULED_DRAIN: Duration = Duration::from_secs(1);

/// How long a follower may finish what it started once it was asked to stop.
#[derive(Clone, Debug)]
pub(crate) struct DrainWindow(watch::Receiver<Option<Instant>>);

impl DrainWindow {
    /// The window that closes at the instant `retirement` publishes before it stops
    /// a follower.
    pub(crate) const fn new(retirement: watch::Receiver<Option<Instant>>) -> Self {
        Self(retirement)
    }

    /// Run `work` until the window closes, which drops it and is `None`.
    pub(crate) async fn finish<Work: Future>(&self, work: Work) -> Option<Work::Output> {
        let published = *self.0.borrow();
        let closes = published.unwrap_or_else(|| Instant::now() + UNSCHEDULED_DRAIN);
        timeout_at(closes, work).await.ok()
    }
}

/// Whether a pause ran its length.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Paused {
    Elapsed,
    StopRequested,
}

/// A pause sequence for repeating store calls, seeded for this process.
pub(crate) fn store_backoff() -> Backoff {
    Backoff::new(RetryPolicy::store_pause(), process_seed())
}

/// Processes that lost the same store should not all return to it at once. A
/// seed that could not be drawn only costs that spread.
pub(crate) fn process_seed() -> u64 {
    getrandom::u64().unwrap_or_default()
}

/// Wait out `backoff`'s next pause unless `stop` resolves first.
pub(crate) async fn pause<Stop: Future<Output = ()> + Send>(
    backoff: &mut Backoff,
    stop: Pin<&mut Stop>,
) -> Paused {
    tokio::select! {
        biased;
        () = stop => Paused::StopRequested,
        () = tokio::time::sleep(backoff.failed()) => Paused::Elapsed,
    }
}

/// Run `load` until the store answers it, or until `stop` resolves, which is `None`.
pub(crate) async fn load_until_answered<Loaded, Load, Stop>(
    load: impl Fn() -> Load + Send + Sync,
    backoff: &mut Backoff,
    mut stop: Pin<&mut Stop>,
) -> Result<Option<Loaded>, ProjectionFailure>
where
    Loaded: Send,
    Load: Future<Output = Result<Loaded, Setback>> + Send,
    Stop: Future<Output = ()> + Send,
{
    loop {
        let loaded = tokio::select! {
            biased;
            () = stop.as_mut() => return Ok(None),
            loaded = load() => loaded,
        };
        match loaded {
            Ok(loaded) => return Ok(Some(loaded)),
            Err(Setback::Failed(failure)) => return Err(failure),
            Err(Setback::Conflict | Setback::Refused) => {}
        }
        if pause(backoff, stop.as_mut()).await == Paused::StopRequested {
            return Ok(None);
        }
    }
}
