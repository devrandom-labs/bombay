//! Assertions every suite running on `bombay::App` shares.

#![allow(
    dead_code,
    reason = "integration tests compile their shared support independently"
)]

use bombay::{
    ActorFailureAssessment, LocalCallError, Registrations, RetirementAssessment, RunningApp,
    ShutdownError, ShutdownReport,
};
use core::future::{Future, poll_fn};
use core::pin::Pin;
use core::task::Poll;
use core::time::Duration;

/// How long one awaited step may take before the test fails instead of hanging.
pub(crate) const STEP_LIMIT: Duration = Duration::from_secs(5);

/// Await `step`, failing the test when it does not finish within [`STEP_LIMIT`].
pub(crate) fn within<Step: Future>(step: Step) -> impl Future<Output = Step::Output> {
    // Boxed so that a long scenario does not enlarge the future that awaits it.
    let step = Box::pin(step);
    async move {
        tokio::time::timeout(STEP_LIMIT, step)
            .await
            .expect("the awaited step finishes within its limit")
    }
}

/// Poll `future` once and return what it reported.
pub(crate) async fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    poll_fn(|context| Poll::Ready(Pin::new(&mut *future).poll(context))).await
}

/// How long one call to a restarting actor may take before it is retried.
///
/// A call its stable proxy forwards while the failed worker is closing is
/// neither answered nor refused before shutdown, so a retry never waits on
/// one attempt.
pub(crate) const ATTEMPT: Duration = Duration::from_millis(250);

/// Retry `call` until a restarted actor answers, failing after the step limit.
pub(crate) async fn answered<T, F, Call>(mut call: Call) -> T
where
    F: Future<Output = Result<T, LocalCallError>>,
    Call: FnMut() -> F,
{
    within(async {
        loop {
            if let Ok(Ok(value)) = tokio::time::timeout(ATTEMPT, call()).await {
                break value;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
}

/// Retire an application whose supervision recovered a failure: every actor
/// retires established, and the recovered failure stays reported.
pub(crate) async fn retired_after_recovery<Actors: Registrations, Store>(
    app: RunningApp<Actors, Store>,
) {
    let report = retired(app).await;
    let assessment = report.assessment();
    assert_eq!(assessment.retirement(), RetirementAssessment::Established);
    assert_eq!(assessment.failures(), ActorFailureAssessment::FailuresFound);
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
