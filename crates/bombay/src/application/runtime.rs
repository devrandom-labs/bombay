//! The host runtime an application's process or test runs on.
//!
//! [`#[bombay::main]`](macro@crate::main) and [`#[bombay::test]`](macro@crate::test)
//! expand to these functions, so an application needs no direct async-runtime
//! dependency.

use core::future::Future;
use core::num::NonZeroUsize;
use std::io;

use tokio::runtime::{Builder, Handle, TryCurrentError};

use super::rollback::PendingRollbacks;

/// Which threads poll the application's actors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeMode {
    /// A pool of worker threads polls every actor.
    MultiThread {
        /// The number of worker threads; `None` uses one per available core.
        worker_threads: Option<NonZeroUsize>,
    },
    /// The calling thread alone polls every actor.
    CurrentThread,
}

/// How to build the host runtime.
///
/// ```
/// use core::num::NonZeroUsize;
///
/// let config = bombay::RuntimeConfig::current_thread()
///     .with_max_blocking_threads(NonZeroUsize::MIN)
///     .with_thread_name("ledger");
/// assert_eq!(bombay::run_with(config, async { 7 }), 7);
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
#[must_use = "a runtime configuration does nothing until a runtime is built from it"]
pub struct RuntimeConfig {
    mode: RuntimeMode,
    max_blocking_threads: Option<NonZeroUsize>,
    thread_stack_size: Option<NonZeroUsize>,
    thread_name: Option<String>,
}

impl RuntimeConfig {
    /// Default stack size (`4 MiB`) for threads spawned by a multi-thread
    /// runtime (both worker threads and [`blocking`](crate::blocking) pool
    /// threads), giving supervised actor and mTLS topic graphs headroom in
    /// unoptimized and coverage-instrumented builds.
    pub const DEFAULT_WORKER_STACK_BYTES: NonZeroUsize =
        const { NonZeroUsize::new(4 * 1024 * 1024).expect("4 MiB is non-zero") };

    /// The production preset: one worker thread per available core.
    pub const fn standard() -> Self {
        Self::multi_thread()
    }

    /// Worker threads, one per available core.
    pub const fn multi_thread() -> Self {
        Self::from_mode(RuntimeMode::MultiThread {
            worker_threads: None,
        })
    }

    /// Exactly `count` worker threads.
    pub const fn worker_threads(count: NonZeroUsize) -> Self {
        Self::from_mode(RuntimeMode::MultiThread {
            worker_threads: Some(count),
        })
    }

    /// The calling thread alone, the preset for tests.
    pub const fn current_thread() -> Self {
        Self::from_mode(RuntimeMode::CurrentThread)
    }

    /// The given mode with Bombay's default thread limits (including
    /// [`Self::DEFAULT_WORKER_STACK_BYTES`] on multi-thread runtimes) and
    /// default thread names.
    pub const fn from_mode(mode: RuntimeMode) -> Self {
        Self {
            mode,
            max_blocking_threads: None,
            thread_stack_size: None,
            thread_name: None,
        }
    }

    /// Bound the threads that run [`blocking`](crate::blocking) work.
    pub const fn with_max_blocking_threads(mut self, limit: NonZeroUsize) -> Self {
        self.max_blocking_threads = Some(limit);
        self
    }

    /// Set the stack size in bytes of each thread the runtime spawns (worker
    /// threads and [`blocking`](crate::blocking) pool threads). The calling
    /// thread that enters [`run_with`] is unaffected.
    pub const fn with_thread_stack_size(mut self, bytes: NonZeroUsize) -> Self {
        self.thread_stack_size = Some(bytes);
        self
    }

    /// Name the runtime's threads.
    pub fn with_thread_name(mut self, name: impl Into<String>) -> Self {
        self.thread_name = Some(name.into());
        self
    }

    fn builder(self) -> Result<Builder, RuntimeBuildError> {
        let mut builder = match self.mode {
            RuntimeMode::MultiThread { worker_threads } => {
                let mut builder = Builder::new_multi_thread();
                if let Some(count) = worker_threads {
                    builder.worker_threads(count.get());
                }
                let stack_bytes = self
                    .thread_stack_size
                    .unwrap_or(Self::DEFAULT_WORKER_STACK_BYTES);
                builder.thread_stack_size(stack_bytes.get());
                builder
            }
            RuntimeMode::CurrentThread => {
                let mut builder = Builder::new_current_thread();
                if let Some(stack_bytes) = self.thread_stack_size {
                    builder.thread_stack_size(stack_bytes.get());
                }
                builder
            }
        };
        builder.enable_all();
        if let Some(limit) = self.max_blocking_threads {
            builder.max_blocking_threads(limit.get());
        }
        if let Some(name) = self.thread_name {
            // The operating system takes a C string; the thread would panic later.
            if name.contains('\0') {
                return Err(RuntimeBuildError::ThreadName { name });
            }
            builder.thread_name(name);
        }
        Ok(builder)
    }
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Why the host runtime was not built; the future was never polled.
#[derive(Debug, thiserror::Error)]
pub enum RuntimeBuildError {
    /// The configured thread name holds a NUL byte, which no thread can carry.
    #[error("the thread name {name:?} contains a NUL byte")]
    ThreadName {
        /// The refused name.
        name: String,
    },
    /// The operating system refused the runtime's I/O driver, for example at the
    /// process's file-descriptor limit. A refused thread panics instead; see
    /// [`try_run_with`].
    #[error("the operating system refused the runtime's I/O driver")]
    Resources(#[source] io::Error),
}

/// No Bombay or Tokio runtime is current on the calling thread.
#[derive(Debug, thiserror::Error)]
#[error("no async runtime is running on this thread")]
pub struct RuntimeUnavailable(#[source] TryCurrentError);

/// The runtime this thread runs in.
pub(super) fn current_runtime() -> Result<Handle, RuntimeUnavailable> {
    Handle::try_current().map_err(RuntimeUnavailable)
}

/// Run `future` to completion on [`RuntimeConfig::standard`].
///
/// # Panics
/// Panics when the runtime cannot be built (see [`try_run`]), when called from
/// asynchronous code, or when `future` panics.
pub fn run<Main: Future>(future: Main) -> Main::Output {
    run_with(RuntimeConfig::standard(), future)
}

/// Run `future` to completion on a runtime built from `config`.
///
/// Returning waits for running [`blocking`](crate::blocking) work, which
/// cannot be interrupted, and for the retirement of every application `future`
/// dropped before it was ready, within that application's
/// [`ShutdownBudget`](crate::ShutdownBudget). It cancels every other task.
///
/// # Panics
/// Panics when the runtime cannot be built (see [`try_run_with`]), when called
/// from asynchronous code, or when `future` panics.
pub fn run_with<Main: Future>(config: RuntimeConfig, future: Main) -> Main::Output {
    match try_run_with(config, future) {
        Ok(output) => output,
        Err(error) => panic!("the application's runtime was not built: {error:?}"),
    }
}

/// Run `future` like [`run`], returning a failure to build the runtime.
///
/// # Errors
/// Returns [`RuntimeBuildError`]; `future` was then never polled.
///
/// # Panics
/// Panics when called from asynchronous code, when `future` panics, or when the
/// operating system refuses a worker thread, which Tokio does not return as an
/// error.
pub fn try_run<Main: Future>(future: Main) -> Result<Main::Output, RuntimeBuildError> {
    try_run_with(RuntimeConfig::standard(), future)
}

/// Run `future` like [`run_with`], returning a failure to build the runtime.
///
/// # Errors
/// Returns [`RuntimeBuildError`]; `future` was then never polled.
///
/// # Panics
/// Panics when called from asynchronous code, when `future` panics, or when the
/// operating system refuses a worker thread, which Tokio does not return as an
/// error.
pub fn try_run_with<Main: Future>(
    config: RuntimeConfig,
    future: Main,
) -> Result<Main::Output, RuntimeBuildError> {
    let (rollbacks, pending) = PendingRollbacks::new();
    let on_workers = rollbacks.clone();
    let runtime = config
        .builder()?
        .on_thread_start(move || on_workers.enter_thread())
        .build()
        .map_err(RuntimeBuildError::Resources)?;
    let entered = rollbacks.enter();
    let output = runtime.block_on(future);
    runtime.block_on(pending.join());
    drop(entered);
    Ok(output)
}

/// Run one test's `future` on [`RuntimeConfig::current_thread`].
///
/// # Panics
/// Panics as [`run_with`] does.
pub fn run_test<Test: Future>(future: Test) -> Test::Output {
    run_with(RuntimeConfig::current_thread(), future)
}

/// Run one test's `future` on a runtime built from `config`.
///
/// # Panics
/// Panics as [`run_with`] does.
pub fn run_test_with<Test: Future>(config: RuntimeConfig, future: Test) -> Test::Output {
    run_with(config, future)
}

/// Let the runtime's other ready tasks run before this one continues.
pub async fn yield_now() {
    tokio::task::yield_now().await;
}
