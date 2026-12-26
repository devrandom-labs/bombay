//! Synchronous I/O and long computations, off the threads that poll actors.
//!
//! [`run`] moves one closure to the runtime's blocking threads;
//! [`BlockingLimiter`] also bounds how many run at once. Started work cannot
//! be interrupted: dropping the returned future abandons the output, never the
//! work.
//!
//! Call these from external adapters and services, never inside a pure
//! `Behavior` transition.

use core::fmt;
use core::future::Future;
use core::num::NonZeroUsize;
use std::sync::Arc;
use std::thread;

use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tokio::task::{JoinError, JoinHandle};

pub use super::runtime::RuntimeUnavailable;
use super::runtime::current_runtime;

/// Run `work` on a blocking thread and wait for its output.
///
/// ```
/// # bombay::run_test(async {
/// let sum = bombay::blocking::run(|| (1..=4).sum::<u32>()).await?;
/// assert_eq!(sum, 10);
/// # Ok::<(), bombay::blocking::BlockingError>(())
/// # }).unwrap();
/// ```
///
/// # Errors
/// Returns [`BlockingError::NoRuntime`] outside a runtime,
/// [`BlockingError::Panicked`] when `work` panicked, or
/// [`BlockingError::Cancelled`] when the runtime shut down before `work` ran.
///
/// # Panics
/// Panics when the operating system refuses the thread that `work` needs and
/// Tokio cannot leave `work` to a thread it already has. `work` then stays
/// queued, and still runs if a later call starts a thread.
pub async fn run<Work, Output>(work: Work) -> Result<Output, BlockingError>
where
    Work: FnOnce() -> Output + Send + 'static,
    Output: Send + 'static,
{
    let started = current_runtime()?.spawn_blocking(work);
    finished(started).await
}

async fn finished<Output>(started: JoinHandle<Output>) -> Result<Output, BlockingError> {
    started.await.map_err(|error| {
        if error.is_panic() {
            BlockingError::Panicked(BlockingJoinFailure(error))
        } else {
            BlockingError::Cancelled(BlockingJoinFailure(error))
        }
    })
}

/// Why blocking work returned no output.
#[derive(Debug, thiserror::Error)]
pub enum BlockingError {
    /// The call was made outside a runtime; the work never ran.
    #[error("blocking work needs a running async runtime")]
    NoRuntime(#[from] RuntimeUnavailable),
    /// The [`BlockingLimiter`] was closed; the work never ran.
    #[error("the blocking limiter is closed")]
    Closed,
    /// The runtime shut down before a thread started the work; it never ran.
    #[error("the runtime shut down before the blocking work started")]
    Cancelled(#[source] BlockingJoinFailure),
    /// The work started and panicked.
    #[error("the blocking work panicked")]
    Panicked(#[source] BlockingJoinFailure),
}

/// The runtime's own account of work that returned no output.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct BlockingJoinFailure(JoinError);

/// Bounds how many closures occupy blocking threads at once.
///
/// Clones share one limit. A slot belongs to the running closure, not to its
/// caller: a caller that times out or is dropped leaves the slot taken until
/// the closure returns.
#[derive(Clone, Debug)]
pub struct BlockingLimiter {
    slots: Arc<Semaphore>,
}

impl BlockingLimiter {
    /// Admit at most `limit` closures at once.
    ///
    /// # Panics
    /// Panics when `limit` exceeds the largest supported limit,
    /// `usize::MAX >> 3`. [`Self::try_new`] returns that refusal instead.
    #[must_use]
    pub fn new(limit: NonZeroUsize) -> Self {
        match Self::try_new(limit.get()) {
            Ok(limiter) => limiter,
            Err(refusal) => panic!("{refusal}"),
        }
    }

    /// Admit at most `limit` closures at once.
    ///
    /// # Errors
    /// Returns the original limit if it is zero or exceeds the largest
    /// supported limit.
    pub fn try_new(limit: usize) -> Result<Self, BlockingLimitError> {
        if limit == 0 || limit > Semaphore::MAX_PERMITS {
            return Err(BlockingLimitError { limit });
        }
        Ok(Self {
            slots: Arc::new(Semaphore::new(limit)),
        })
    }

    /// Admit one closure per available core, or one when the operating system
    /// does not report its cores.
    #[must_use]
    pub fn available_parallelism() -> Self {
        Self::new(thread::available_parallelism().unwrap_or(NonZeroUsize::MIN))
    }

    /// Wait for a free slot, then run `work` like [`run`].
    ///
    /// Dropping the returned future before a slot is free withdraws `work`.
    ///
    /// # Errors
    /// Returns [`BlockingError::Closed`] once [`Self::close`] was called, or
    /// any refusal of [`run`].
    ///
    /// # Panics
    /// Panics as [`run`] does; the queued `work` then keeps its slot.
    pub async fn run<Work, Output>(&self, work: Work) -> Result<Output, BlockingError>
    where
        Work: FnOnce() -> Output + Send + 'static,
        Output: Send + 'static,
    {
        let runtime = current_runtime()?;
        let Ok(slot) = Arc::clone(&self.slots).acquire_owned().await else {
            return Err(BlockingError::Closed);
        };
        finished(runtime.spawn_blocking(occupying(slot, work))).await
    }

    /// Start `work` now if a slot is free, and return the future of its output.
    ///
    /// # Errors
    /// Returns the uninvoked `work` when every slot is taken, the limiter is
    /// closed, or no runtime is running.
    ///
    /// # Panics
    /// Panics in this call, not in the returned future, as [`run`] does; the
    /// queued `work` then keeps its slot.
    pub fn try_run<Work, Output>(
        &self,
        work: Work,
    ) -> Result<
        impl Future<Output = Result<Output, BlockingError>> + Send + use<Work, Output>,
        TryBlockingError<Work>,
    >
    where
        Work: FnOnce() -> Output + Send + 'static,
        Output: Send + 'static,
    {
        let runtime = match current_runtime() {
            Ok(runtime) => runtime,
            Err(error) => return Err(TryBlockingError::NoRuntime { work, error }),
        };
        match Arc::clone(&self.slots).try_acquire_owned() {
            Ok(slot) => Ok(finished(runtime.spawn_blocking(occupying(slot, work)))),
            Err(TryAcquireError::NoPermits) => Err(TryBlockingError::Full(work)),
            Err(TryAcquireError::Closed) => Err(TryBlockingError::Closed(work)),
        }
    }

    /// Refuse all further work, including callers still waiting for a slot.
    ///
    /// Work that already started runs to its end.
    pub fn close(&self) {
        self.slots.close();
    }

    /// Whether [`Self::close`] was called on this limiter or a clone.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.slots.is_closed()
    }
}

impl Default for BlockingLimiter {
    fn default() -> Self {
        Self::available_parallelism()
    }
}

/// `work` that frees its slot only when it returns or unwinds on its thread.
fn occupying<Output>(
    slot: OwnedSemaphorePermit,
    work: impl FnOnce() -> Output,
) -> impl FnOnce() -> Output {
    move || {
        let _occupied = slot;
        work()
    }
}

/// A rejected limit with the original request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "a blocking limit of {limit} must be between 1 and {}",
    Semaphore::MAX_PERMITS
)]
pub struct BlockingLimitError {
    /// The original requested limit.
    pub limit: usize,
}

/// Why [`BlockingLimiter::try_run`] did not start the work.
///
/// Every variant returns the closure, which never ran. `Debug` omits it.
#[derive(thiserror::Error)]
pub enum TryBlockingError<Work> {
    /// Every slot is taken now; a later attempt can succeed.
    #[error("every blocking slot is taken")]
    Full(Work),
    /// The limiter was closed.
    #[error("the blocking limiter is closed")]
    Closed(Work),
    /// The call was made outside a runtime.
    #[error("blocking work needs a running async runtime")]
    NoRuntime {
        /// The closure that never ran.
        work: Work,
        /// Why no runtime was found.
        #[source]
        error: RuntimeUnavailable,
    },
}

impl<Work> TryBlockingError<Work> {
    /// Recover the closure that never ran.
    #[must_use]
    pub fn into_work(self) -> Work {
        match self {
            Self::Full(work) | Self::Closed(work) | Self::NoRuntime { work, .. } => work,
        }
    }
}

impl<Work> fmt::Debug for TryBlockingError<Work> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => formatter.debug_struct("Full").finish_non_exhaustive(),
            Self::Closed(_) => formatter.debug_struct("Closed").finish_non_exhaustive(),
            Self::NoRuntime { error, .. } => formatter
                .debug_struct("NoRuntime")
                .field("error", error)
                .finish_non_exhaustive(),
        }
    }
}
