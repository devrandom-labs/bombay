//! Assertions every suite running on `bombay::App` shares.

#![allow(
    dead_code,
    reason = "integration tests compile their shared support independently"
)]

use bombay::{
    ActorFailureAssessment, Registrations, RetirementAssessment, RunningApp, ShutdownError,
    ShutdownReport,
};
use core::future::Future;
use core::time::Duration;

/// How long one awaited step may take before the test fails instead of hanging.
pub(crate) const STEP_LIMIT: Duration = Duration::from_secs(5);

/// Await `step`, failing the test when it does not finish within [`STEP_LIMIT`].
pub(crate) async fn within<Step: Future>(step: Step) -> Step::Output {
    tokio::time::timeout(STEP_LIMIT, step)
        .await
        .expect("the awaited step finishes within its limit")
}

/// Shut the application down and return every actor's joined evidence.
pub(crate) async fn retired<Actors: Registrations, Store>(
    app: RunningApp<Actors, Store>,
) -> ShutdownReport {
    match within(app.shutdown_with_report()).await {
        Ok(report) => report,
        Err(ShutdownError::Unjoined { actor, .. }) => {
            panic!("the runtime lost the join of {actor}")
        }
        Err(ShutdownError::Unclean { .. }) => {
            panic!("a report request never judges cleanliness")
        }
        #[cfg(feature = "remote")]
        Err(ShutdownError::Mesh { .. }) => {
            panic!("an application without an identity has no mesh to close")
        }
    }
}

/// Shut the application down and require every actor to retire with
/// established retirement and no failures.
pub(crate) async fn retired_clean<Actors: Registrations, Store>(
    app: RunningApp<Actors, Store>,
) -> ShutdownReport {
    let report = retired(app).await;
    for actor in report.actors() {
        let retirement = actor.retirement();
        assert_eq!(
            retirement.retirement(),
            RetirementAssessment::Established,
            "{} must establish its retirement",
            actor.actor()
        );
        assert_eq!(
            retirement.failures(),
            ActorFailureAssessment::NoFailuresFound,
            "{} must retire without failures",
            actor.actor()
        );
    }
    report
}
