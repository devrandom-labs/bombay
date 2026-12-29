//! How an application is asked to stop, and how everything it started retires.

use core::fmt;
use core::future::{Future, IntoFuture, poll_fn};
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use core::task::Poll;
use core::time::Duration;
use std::sync::Arc;

use tokio::sync::watch;
use tokio::task::JoinError;
use tokio::time::{Instant, timeout_at};

use super::custody::on_runtime;
use super::identity::{CloseFailure, MESH_LABEL, MeshClosure, MeshLease};
use super::{Custody, Retired, Unjoined};
use crate::address::MailAddr;
use crate::observe::Observation;
use crate::terminal::{AbandonedEntry, RetirementPhase, ShutdownReport};
use crate::termination::{ActorFailureAssessment, RetirementAssessment, Termination};

/// A cloneable request to stop a running application's serving loop.
///
/// Requesting a stop resolves [`RunningApp::stopped`](super::RunningApp::stopped); it does
/// not itself shut any actor down.
#[derive(Clone, Debug)]
pub struct StopHandle {
    flag: Arc<AtomicBool>,
    requested: watch::Sender<bool>,
}

impl StopHandle {
    pub(crate) const fn latching(flag: Arc<AtomicBool>, requested: watch::Sender<bool>) -> Self {
        Self { flag, requested }
    }

    /// Request the stop. The request is latched: every waiter, earlier or
    /// later, observes it.
    pub fn stop(&self) {
        self.flag.store(true, AtomicOrdering::Release);
        self.requested.send_replace(true);
    }
}

/// A cloneable observer of the moment an application should shut down.
///
/// Resolves once a [`StopHandle`] requests a stop, any registered actor terminates, or
/// the application itself is gone. It keeps no actor alive and stops none; the owner of
/// the application still calls [`RunningApp::shutdown`](super::RunningApp::shutdown). A
/// signal taken from an [`OpenApp`](super::OpenApp) also observes the actors that start
/// later.
#[derive(Clone)]
pub struct ShutdownSignal {
    requested: watch::Receiver<bool>,
    /// Every started actor so far. Closed when the application is gone.
    terminations: watch::Receiver<Vec<Observation<Termination<MailAddr>>>>,
}

impl ShutdownSignal {
    pub(crate) fn observing(
        requested: &watch::Sender<bool>,
        terminations: &watch::Sender<Vec<Observation<Termination<MailAddr>>>>,
    ) -> Self {
        Self {
            requested: requested.subscribe(),
            terminations: terminations.subscribe(),
        }
    }

    /// Whether [`Self::wait`] would resolve at once. Never reverts to `false`.
    #[must_use]
    pub fn is_triggered(&self) -> bool {
        *self.requested.borrow()
            || self.terminations.has_changed().is_err()
            || self
                .terminations
                .borrow()
                .iter()
                .any(|termination| termination.try_get().is_some())
    }

    /// Wait for the signal. Any number of waiters, early or late, all resolve.
    pub async fn wait(&self) {
        self.clone().resolved().await;
    }

    pub(crate) async fn resolved(mut self) {
        tokio::select! {
            _requested = self.requested.wait_for(|stopped| *stopped) => {}
            () = any_terminated(self.terminations) => {}
        }
    }
}

impl fmt::Debug for ShutdownSignal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ShutdownSignal")
            .field("triggered", &self.is_triggered())
            .finish()
    }
}

/// Resolves when any published actor terminates or the application is gone.
async fn any_terminated(mut published: watch::Receiver<Vec<Observation<Termination<MailAddr>>>>) {
    loop {
        let mut terminations: Vec<_> = published
            .borrow_and_update()
            .iter()
            .map(|termination| termination.clone().into_future())
            .collect();
        let terminated = poll_fn(|context| {
            if terminations
                .iter_mut()
                .any(|termination| Pin::new(termination).poll(context).is_ready())
            {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        });
        tokio::select! {
            () = terminated => return,
            started = published.changed() => if started.is_err() {
                return;
            }
        }
    }
}

/// Everything one application has started, retired as one.
pub(crate) struct StartedApp {
    pub(crate) custody: Custody,
    pub(crate) mesh: Option<MeshLease>,
}

/// What a retired application left: its actors' evidence, and whether its mesh
/// closed.
pub(crate) struct RetiredApplication {
    pub(crate) retired: Retired,
    closed: Result<(), CloseFailure>,
    /// A hosted store had failed closed before the retirement began.
    store: StoreStanding,
}

/// Whether a hosted store failed closed while the application ran.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StoreStanding {
    Sound,
    #[cfg(feature = "durable")]
    Faulted,
}

impl StoreStanding {
    fn of(
        #[cfg_attr(
            not(feature = "durable"),
            expect(unused_variables, reason = "only a hosted store can fault")
        )]
        custody: &Custody,
    ) -> Self {
        #[cfg(feature = "durable")]
        if custody.store_faulted.load(AtomicOrdering::Acquire) {
            return Self::Faulted;
        }
        Self::Sound
    }
}

/// The least time a mesh has to close its session. Everything the session served has retired
/// by then, so this may exceed the budget, which an earlier phase can have used up.
const MESH_CLOSE_GRACE: Duration = Duration::from_secs(1);

impl StartedApp {
    /// Withdraw every route, retire everything that was started, then close the
    /// mesh: a follower still publishes, and an attempt still calls its peer, until
    /// it has retired.
    ///
    /// A mesh still answering a call when its share of the budget ends is cut instead.
    pub(crate) async fn retire(self) -> RetiredApplication {
        let Self { custody, mesh } = self;
        let store = StoreStanding::of(&custody);
        let runtime = custody.runtime();
        let deadlines = custody.deadlines();
        let withdrawn = match &mesh {
            None => Ok(()),
            Some(mesh) => {
                on_runtime(runtime.clone(), async {
                    timeout_at(deadlines.withdrawal, mesh.withdraw()).await
                })
                .await
            }
        };
        let mut retired = custody.retire_by(deadlines).await;
        let Some(mesh) = mesh else {
            return RetiredApplication {
                retired,
                closed: Ok(()),
                store,
            };
        };
        let closure = on_runtime(runtime, async {
            let latest = deadlines.total.max(Instant::now() + MESH_CLOSE_GRACE);
            if withdrawn.is_ok() {
                timeout_at(latest, mesh.close()).await
            } else {
                timeout_at(latest, mesh.cut()).await
            }
        })
        .await;
        if withdrawn.is_err() || closure.is_err() {
            retired
                .report
                .abandon(AbandonedEntry::new(MESH_LABEL, RetirementPhase::Mesh, 0));
        }
        let closed = match closure {
            Ok(MeshClosure { closed, custodian }) => {
                retired.internal_failures = retired.internal_failures.combine(custodian);
                closed
            }
            // The report names the mesh, and dropping its lease cut the session.
            Err(_elapsed) => Ok(()),
        };
        RetiredApplication {
            retired,
            closed,
            store,
        }
    }

    /// When a retirement that begins now ends at the latest.
    pub(crate) fn retires_by(&self) -> Instant {
        let total = self.custody.deadlines().total;
        total.checked_add(MESH_CLOSE_GRACE).unwrap_or(total)
    }

    /// Retire everything, and report anything that did not retire cleanly.
    pub(crate) async fn shutdown(self) -> Result<(), ShutdownError> {
        self.retire().await.into_outcome()
    }

    /// Retire everything, and leave the judgement of the evidence to the caller.
    pub(crate) async fn shutdown_with_report(self) -> Result<ShutdownReport, ShutdownError> {
        self.retire().await.into_report()
    }
}

impl RetiredApplication {
    /// Report anything that did not retire cleanly.
    pub(crate) fn into_outcome(self) -> Result<(), ShutdownError> {
        let internal_failures = self.retired.internal_failures;
        let store = self.store;
        let report = self.into_report()?;
        let assessment = report.assessment();
        if store == StoreStanding::Sound
            && report.abandoned().is_empty()
            && internal_failures == ActorFailureAssessment::NoFailuresFound
            && assessment.retirement() == RetirementAssessment::Established
            && assessment.failures() == ActorFailureAssessment::NoFailuresFound
        {
            Ok(())
        } else {
            Err(ShutdownError::Unclean { report })
        }
    }

    /// Leave the judgement of the evidence to the caller.
    pub(crate) fn into_report(self) -> Result<ShutdownReport, ShutdownError> {
        let Self {
            retired:
                Retired {
                    report,
                    unjoined,
                    internal_failures: _,
                },
            closed,
            store: _,
        } = self;
        match (unjoined, closed) {
            (Some(Unjoined { actor, error, .. }), _) => Err(ShutdownError::Unjoined {
                actor,
                error,
                report,
            }),
            (None, Err(error)) => Err(ShutdownError::mesh(error, report)),
            (None, Ok(())) => Ok(report),
        }
    }
}

/// Why a running application did not shut down cleanly.
#[derive(Debug, thiserror::Error)]
pub enum ShutdownError {
    /// The runtime lost an actor's join before any retirement evidence existed.
    #[error("actor `{actor}` could not be joined and left no retirement evidence")]
    Unjoined {
        /// The registered actor's type name.
        actor: &'static str,
        /// The runtime's original join failure.
        #[source]
        error: JoinError,
        /// Every actor's evidence, including the unjoined actor's incomplete row.
        report: ShutdownReport,
    },
    /// An actor retired with failures or without established retirement.
    #[error("the application retired with failures or without established retirement")]
    Unclean {
        /// Every actor's joined evidence.
        report: ShutdownReport,
    },
    /// The mesh did not withdraw an exposed route or close its session; every
    /// actor still retired.
    #[cfg(feature = "remote")]
    #[error("the mesh did not withdraw or close cleanly")]
    Mesh {
        /// The first withdrawal or close failure.
        #[source]
        error: crate::remote_adapter::MeshCloseError,
        /// Every actor's joined evidence.
        report: ShutdownReport,
    },
}

impl ShutdownError {
    #[cfg_attr(
        not(feature = "remote"),
        expect(
            clippy::needless_pass_by_value,
            reason = "without `remote` no mesh can fail to close"
        )
    )]
    fn mesh(
        error: CloseFailure,
        #[cfg_attr(
            not(feature = "remote"),
            expect(
                unused_variables,
                reason = "without `remote` no mesh can fail to close"
            )
        )]
        report: ShutdownReport,
    ) -> Self {
        #[cfg(feature = "remote")]
        return Self::Mesh { error, report };
        #[cfg(not(feature = "remote"))]
        match error {}
    }
}
