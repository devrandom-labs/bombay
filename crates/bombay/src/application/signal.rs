//! Shut an application down when the operating system asks its process to stop.

use core::future::{Future, pending};
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};

use tokio::select;
#[cfg(unix)]
use tokio::signal::unix::{Signal, SignalKind, signal};
#[cfg(windows)]
use tokio::signal::windows::{CtrlC, CtrlShutdown, ctrl_c, ctrl_shutdown};

use super::identity::AppIdentity;
use super::registration::StartRegistrations;
use super::runtime::{RuntimeUnavailable, current_runtime};
use super::{AppLifecycle, RunningApp, ShutdownError};
use crate::terminal::ShutdownReport;

/// A request by the operating system or a user to stop this process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OsSignal {
    /// `SIGINT` or Ctrl-C.
    Interrupt,
    /// `SIGTERM`, or a system shutdown on Windows.
    Terminate,
}

/// What ended an application's wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShutdownTrigger {
    /// The operating system signalled the process.
    Signal(OsSignal),
    /// A [`StopHandle`](super::StopHandle) requested the stop or a registered
    /// actor terminated.
    ApplicationStopped,
}

/// Why the process cannot listen for operating-system signals.
#[derive(Debug, thiserror::Error)]
pub enum OsSignalError {
    /// The listener was bound outside a runtime.
    #[error("listening for operating-system signals needs a running async runtime")]
    NoRuntime(#[from] RuntimeUnavailable),
    /// The runtime was built without its I/O driver, which delivers signals.
    /// Every [`RuntimeConfig`](crate::RuntimeConfig) enables it.
    #[error("listening for operating-system signals needs a runtime with its I/O driver")]
    NoIoDriver,
    /// The operating system refused the listener for one signal.
    #[error("the operating system refused a listener for {signal:?}")]
    Refused {
        /// The signal that cannot be observed.
        signal: OsSignal,
        /// The operating system's refusal.
        #[source]
        error: io::Error,
    },
}

/// Observes [`OsSignal`]s sent to this process from [`bind`](Self::bind) on.
///
/// The first bind replaces the signals' default action, which ends the
/// process, for the rest of the process's life. Dropping the listener does not
/// restore it, so a later signal is ignored unless something listens.
#[derive(Debug)]
pub struct OsSignalListener {
    #[cfg(unix)]
    interrupt: Signal,
    #[cfg(unix)]
    terminate: Signal,
    #[cfg(windows)]
    interrupt: CtrlC,
    #[cfg(windows)]
    terminate: CtrlShutdown,
}

impl OsSignalListener {
    /// Start observing signals now.
    ///
    /// # Errors
    /// Returns [`OsSignalError::NoRuntime`] outside a runtime,
    /// [`OsSignalError::NoIoDriver`] on a Tokio runtime built without its I/O
    /// driver, or [`OsSignalError::Refused`] when the operating system refuses.
    pub fn bind() -> Result<Self, OsSignalError> {
        let _runtime = current_runtime()?;
        let refused = |signal| move |error| OsSignalError::Refused { signal, error };
        // Tokio reports a missing I/O driver only by panicking. An unwind here
        // would skip the shutdown of the application that waits for a signal.
        #[cfg(unix)]
        let bound = catch_unwind(AssertUnwindSafe(|| {
            (
                signal(SignalKind::interrupt()),
                signal(SignalKind::terminate()),
            )
        }));
        #[cfg(windows)]
        let bound = catch_unwind(AssertUnwindSafe(|| (ctrl_c(), ctrl_shutdown())));
        let Ok((interrupt, terminate)) = bound else {
            return Err(OsSignalError::NoIoDriver);
        };
        Ok(Self {
            interrupt: interrupt.map_err(refused(OsSignal::Interrupt))?,
            terminate: terminate.map_err(refused(OsSignal::Terminate))?,
        })
    }

    /// Wait for the next signal. Cancelling the wait loses no signal.
    pub async fn recv(&mut self) -> OsSignal {
        select! {
            Some(()) = self.interrupt.recv() => OsSignal::Interrupt,
            Some(()) = self.terminate.recv() => OsSignal::Terminate,
            // Neither source can deliver again, so no signal ever arrives.
            else => pending().await,
        }
    }

    /// Wait for the first of `stopped` and a signal, preferring `stopped`.
    pub async fn trigger(&mut self, stopped: impl Future<Output = ()>) -> ShutdownTrigger {
        select! {
            biased;
            () = stopped => ShutdownTrigger::ApplicationStopped,
            signal = self.recv() => ShutdownTrigger::Signal(signal),
        }
    }

    /// Run `future` until it resolves or an [`OsSignal`] arrives first.
    ///
    /// Bind the listener before opening storage or starting the application so
    /// signals arriving during startup cancel `future` cleanly instead of
    /// terminating the process abruptly.
    ///
    /// # Errors
    /// Returns the [`OsSignal`] that arrived before `future` completed.
    pub async fn run_until_signal<F: Future>(&mut self, future: F) -> Result<F::Output, OsSignal> {
        select! {
            biased;
            signal = self.recv() => Err(signal),
            output = future => Ok(output),
        }
    }
}

/// Wait until the operating system asks this process to stop.
///
/// # Errors
/// Returns [`OsSignalError`] when the process cannot listen for signals.
pub async fn wait_for_shutdown_signal() -> Result<OsSignal, OsSignalError> {
    Ok(OsSignalListener::bind()?.recv().await)
}

/// A shutdown that ran to its end, with what caused it.
#[derive(Debug)]
pub struct SignalShutdown<Report> {
    /// What ended the application's wait.
    pub trigger: ShutdownTrigger,
    /// The shutdown's own outcome.
    pub report: Report,
}

/// Why running until a shutdown signal did not end cleanly.
///
/// The application was shut down in every case. `Report` is what that shutdown
/// returns when it succeeds.
#[derive(Debug, thiserror::Error)]
pub enum SignalShutdownError<Report = ()> {
    /// The process could not listen for signals, so the application was shut
    /// down at once.
    #[error("the application could not listen for shutdown signals and was shut down")]
    Signal {
        /// Why no signal could be observed.
        #[source]
        error: OsSignalError,
        /// The exact outcome of the shutdown that followed.
        shutdown: Result<Report, ShutdownError>,
    },
    /// The application did not retire cleanly after `trigger`.
    #[error("the application did not shut down cleanly after {trigger:?}")]
    Shutdown {
        /// What ended the application's wait.
        trigger: ShutdownTrigger,
        /// The shutdown failure.
        #[source]
        error: ShutdownError,
    },
}

impl<Report> SignalShutdown<Report> {
    /// Join the wait's outcome with the outcome of the shutdown that followed
    /// it, losing neither.
    fn settle(
        waited: Result<ShutdownTrigger, OsSignalError>,
        shutdown: Result<Report, ShutdownError>,
    ) -> Result<Self, SignalShutdownError<Report>> {
        match (waited, shutdown) {
            (Ok(trigger), Ok(report)) => Ok(Self { trigger, report }),
            (Ok(trigger), Err(error)) => Err(SignalShutdownError::Shutdown { trigger, error }),
            (Err(error), shutdown) => Err(SignalShutdownError::Signal { error, shutdown }),
        }
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors: StartRegistrations, Store, Identity: AppIdentity> RunningApp<Actors, Store, Identity> {
    /// Wait for an operating-system signal or for [`stopped`](Self::stopped).
    ///
    /// # Errors
    /// Returns [`OsSignalError`] when the process cannot listen for signals.
    /// The application keeps running.
    pub async fn wait_for_shutdown_signal(&self) -> Result<ShutdownTrigger, OsSignalError> {
        Ok(OsSignalListener::bind()?.trigger(self.stopped()).await)
    }

    /// Run until [`wait_for_shutdown_signal`](Self::wait_for_shutdown_signal)
    /// resolves, latch [`StopHandle::stop`](super::StopHandle::stop) for every
    /// other waiter, and shut down like [`shutdown`](Self::shutdown).
    ///
    /// ```no_run
    /// use bombay::prelude::*;
    ///
    /// #[bombay::main]
    /// async fn main() -> Result<(), Box<dyn std::error::Error>> {
    ///     let app = App::new().start().await?;
    ///     let trigger = app.run_until_shutdown_signal().await?;
    ///     println!("stopped by {trigger:?}");
    ///     Ok(())
    /// }
    /// ```
    ///
    /// # Errors
    /// Returns [`SignalShutdownError`]. The application was shut down even
    /// when the process could not listen for signals.
    pub async fn run_until_shutdown_signal(self) -> Result<ShutdownTrigger, SignalShutdownError> {
        let waited = self.wait_for_shutdown_signal().await;
        self.stop_handle().stop();
        SignalShutdown::settle(waited, self.shutdown().await).map(|settled| settled.trigger)
    }

    /// Run like [`run_until_shutdown_signal`](Self::run_until_shutdown_signal)
    /// and shut down like [`shutdown_with_report`](Self::shutdown_with_report).
    ///
    /// # Errors
    /// Returns [`SignalShutdownError`], which carries the report when only the
    /// signal listener failed.
    pub async fn run_until_shutdown_signal_with_report(
        self,
    ) -> Result<SignalShutdown<ShutdownReport>, SignalShutdownError<ShutdownReport>> {
        let waited = self.wait_for_shutdown_signal().await;
        self.stop_handle().stop();
        SignalShutdown::settle(waited, self.shutdown_with_report().await)
    }

    /// Run using an already-bound [`OsSignalListener`] until a signal arrives
    /// or [`stopped`](Self::stopped) resolves, latch
    /// [`StopHandle::stop`](super::StopHandle::stop), and shut down like
    /// [`shutdown`](Self::shutdown).
    ///
    /// # Errors
    /// Returns [`ShutdownError`] when the application does not retire cleanly.
    pub async fn run_until_signal(
        self,
        signals: &mut OsSignalListener,
    ) -> Result<ShutdownTrigger, ShutdownError> {
        let trigger = signals.trigger(self.stopped()).await;
        self.stop_handle().stop();
        self.shutdown().await?;
        Ok(trigger)
    }

    /// Run like [`run_until_signal`](Self::run_until_signal) and shut down like
    /// [`shutdown_with_report`](Self::shutdown_with_report).
    ///
    /// # Errors
    /// Returns [`ShutdownError`] when the application does not retire cleanly.
    pub async fn run_until_signal_with_report(
        self,
        signals: &mut OsSignalListener,
    ) -> Result<SignalShutdown<ShutdownReport>, ShutdownError> {
        let trigger = signals.trigger(self.stopped()).await;
        self.stop_handle().stop();
        let report = self.shutdown_with_report().await?;
        Ok(SignalShutdown { trigger, report })
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Identity: AppIdentity> AppLifecycle<Identity> {
    /// Wait for an operating-system signal or for [`stopped`](Self::stopped).
    ///
    /// # Errors
    /// Returns [`OsSignalError`] when the process cannot listen for signals.
    /// The application keeps running.
    pub async fn wait_for_shutdown_signal(&self) -> Result<ShutdownTrigger, OsSignalError> {
        Ok(OsSignalListener::bind()?.trigger(self.stopped()).await)
    }

    /// Run like [`RunningApp::run_until_shutdown_signal`].
    ///
    /// # Errors
    /// Returns [`SignalShutdownError`]. The application was shut down even
    /// when the process could not listen for signals.
    pub async fn run_until_shutdown_signal(self) -> Result<ShutdownTrigger, SignalShutdownError> {
        let waited = self.wait_for_shutdown_signal().await;
        self.stop_handle().stop();
        SignalShutdown::settle(waited, self.shutdown().await).map(|settled| settled.trigger)
    }

    /// Run like [`RunningApp::run_until_shutdown_signal_with_report`].
    ///
    /// # Errors
    /// Returns [`SignalShutdownError`], which carries the report when only the
    /// signal listener failed.
    pub async fn run_until_shutdown_signal_with_report(
        self,
    ) -> Result<SignalShutdown<ShutdownReport>, SignalShutdownError<ShutdownReport>> {
        let waited = self.wait_for_shutdown_signal().await;
        self.stop_handle().stop();
        SignalShutdown::settle(waited, self.shutdown_with_report().await)
    }

    /// Run like [`RunningApp::run_until_signal`].
    ///
    /// # Errors
    /// Returns [`ShutdownError`] when the application does not retire cleanly.
    pub async fn run_until_signal(
        self,
        signals: &mut OsSignalListener,
    ) -> Result<ShutdownTrigger, ShutdownError> {
        let trigger = signals.trigger(self.stopped()).await;
        self.stop_handle().stop();
        self.shutdown().await?;
        Ok(trigger)
    }

    /// Run like [`RunningApp::run_until_signal_with_report`].
    ///
    /// # Errors
    /// Returns [`ShutdownError`] when the application does not retire cleanly.
    pub async fn run_until_signal_with_report(
        self,
        signals: &mut OsSignalListener,
    ) -> Result<SignalShutdown<ShutdownReport>, ShutdownError> {
        let trigger = signals.trigger(self.stopped()).await;
        self.stop_handle().stop();
        let report = self.shutdown_with_report().await?;
        Ok(SignalShutdown { trigger, report })
    }
}

#[cfg(test)]
mod tests {
    use crate::prelude::*;

    struct Faulting;

    #[bombay::actor]
    impl Faulting {
        fn fault(&self) -> u8 {
            panic!("the actor fails on purpose")
        }
    }

    #[bombay::test]
    async fn an_actor_fault_latches_the_stop_for_every_other_waiter() {
        let app = App::new().actor(Faulting).start().await.expect("start");
        let requested = app.custody.stop.subscribe();
        let actor: ActorRef<Faulting> = app.actor();
        let faulted = actor.fault().await;
        assert!(faulted.is_err());
        assert!(!*requested.borrow(), "a fault alone requests no stop");
        let ended = app.run_until_shutdown_signal().await;
        assert!(ended.is_err());
        assert!(*requested.borrow());
    }
}
