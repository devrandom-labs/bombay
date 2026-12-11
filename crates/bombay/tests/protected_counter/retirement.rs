use super::{Counter, CounterMessage, CounterProcessed, CounterValue, HostedRoot};
use bombay::actors::ActorExt as _;
use bombay::behavior::Never;
use bombay::composition::replies::ExactReplies;
use bombay::diagnostic::DiagnosticDisposition;
use bombay::lifecycle::ActorDrainPolicy;
use bombay::prelude::*;
use bombay::supervisor::roster::{self, FailureReaction, FixedSupervisor, Recovery};
use bombay::worker::{OrderedRoles, StartupLimit, StartupPlan, WorkerSubmission};
use bombay::{ActorFailureAssessment, RetirementAssessment};
use futures_util::FutureExt;
use std::convert::Infallible;
use std::pin::pin;
use std::sync::Arc;
use tokio::{
    runtime::Builder,
    sync::{OwnedSemaphorePermit, Semaphore, oneshot},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CounterRole {
    Current,
}
struct HeldCounterActivation {
    reached: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
    preparation_resource: OwnedSemaphorePermit,
}
impl StartupPlan for HeldCounterActivation {
    type Ready = ();
    type Rejection = oneshot::error::RecvError;
    async fn start(self) -> Result<Self::Ready, Self::Rejection> {
        self.reached
            .send(())
            .expect("the controller owns the reached receiver");
        let released = self.release.await;
        drop(self.preparation_resource);
        released
    }
}
type CounterSupervisor = FixedSupervisor<
    CounterRole,
    Counter,
    HeldCounterActivation,
    Never,
    Infallible,
    Infallible,
    ExactReplies,
    ExactReplies,
>;

fn held_counter_supervisor(activation: HeldCounterActivation) -> CounterSupervisor {
    let mut activation = Some(activation);
    roster::new(
        move |_: &CounterRole| {
            Ok::<_, Infallible>(WorkerSubmission::with_startup(
                Counter::new(),
                activation
                    .take()
                    .expect("one declared role owns one activation plan"),
            ))
        },
        OrderedRoles::new(CounterRole::Current, []).expect("the declared role is unique"),
        roster::Config {
            startup: StartupLimit::new(1).expect("explicit fixture activation capacity"),
            recovery: Recovery::temporary(),
            failure: FailureReaction::StopSupervisor,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("the actual Counter is prepared"))
}
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "One causal trace preserves held activation, lawful release and every native and notification outcome before its observations."
)]
fn supervisor_retirement_keeps_held_counter_activation_and_independent_progress() {
    let host = Builder::new_current_thread().enable_all().build().unwrap();
    let resource = Arc::new(Semaphore::new(1));
    let preparation_resource = resource.clone().try_acquire_owned().unwrap();
    let (reached, reached_receiver) = oneshot::channel();
    let (release, release_receiver) = oneshot::channel();
    let supervisor = held_counter_supervisor(HeldCounterActivation {
        reached,
        release: release_receiver,
        preparation_resource,
    });
    let (observations, progress) = host.block_on(async {
        let mut running = App::new()
            .start()
            .await
            .unwrap_or_else(|_| panic!("the target enters the actual caller-owned host"));
        let root = running
            .launch(supervisor.stop_on_shutdown())
            .await
            .unwrap_or_else(|_| panic!("the application launches the held supervisor"));
        let target = HostedRoot::around(running, root);
        let reached_result = reached_receiver.await;
        target.request_stop();
        // The first poll of the joined report begins the application's shutdown.
        let report_before = target.retirement().now_or_never();
        let termination_before = target.root().termination().now_or_never();
        let retirement = target.retirement();
        let permits_before = resource.available_permits();
        let sibling = HostedRoot::counter().await;
        let progress = {
            let mut retirement = pin!(retirement);
            let borrowed_before = retirement.as_mut().now_or_never();
            let captured = sibling.root().established_recipient();
            let sibling_address = sibling.root().address();
            let mut processed = sibling.external::<CounterProcessed>().unwrap();
            let mut values = sibling.external::<CounterValue>().unwrap();
            let increment = processed
                .send(
                    &captured,
                    CounterMessage::IncrementAndReply {
                        request_sequence: 0,
                        reply_to: processed.recipient(),
                    },
                )
                .await;
            let processing = processed.receive().await;
            let read = values
                .send(&captured, CounterMessage::Read(values.recipient()))
                .await;
            let value = values.receive().await;
            let termination_after_progress = target.root().termination().now_or_never();
            let report_after_progress = target.retirement().now_or_never();
            let permits_after_progress = resource.available_permits();
            let release_result = release.send(());
            let target_report = match borrowed_before {
                Some(report) => report,
                None => retirement.await,
            };
            let target_termination = target.root().termination().await;
            let replayed_report = target.retirement().await;
            let permits_settled = resource.available_permits();
            sibling.request_stop();
            let sibling_report = sibling.retirement().await;
            let sibling_termination = sibling.root().termination().await;
            (
                sibling_address,
                borrowed_before,
                increment,
                processing,
                read,
                value,
                termination_after_progress,
                report_after_progress,
                permits_after_progress,
                release_result,
                target_report,
                target_termination,
                replayed_report,
                permits_settled,
                sibling_termination,
                sibling_report,
            )
        };
        // Each application's own joined row; the supervisor's proxy and
        // worker retired beneath its row.
        target.completed().await;
        sibling.completed().await;
        (
            (
                reached_result,
                termination_before,
                report_before,
                permits_before,
            ),
            progress,
        )
    });
    drop(host);
    let (reached_result, termination_before, report_before, permits_before) = observations;
    let (
        sibling_address,
        borrowed_before,
        increment,
        processing,
        read,
        value,
        termination_after_progress,
        report_after_progress,
        permits_after_progress,
        release_result,
        target_report,
        target_termination,
        replayed_report,
        permits_settled,
        sibling_termination,
        sibling_report,
    ) = progress;
    assert!(reached_result.is_ok());
    assert!(increment.is_ok());
    let processing = processing.expect("the actual sibling processing reply is retained");
    assert_eq!(processing.from, sibling_address);
    assert_eq!(processing.message.request_sequence, 0);
    assert!(read.is_ok());
    let value = value.expect("the actual sibling Read reply is retained");
    assert_eq!(value.from, sibling_address);
    assert_eq!(value.message, 1);
    assert!(release_result.is_ok());
    assert_eq!(target_termination, Ok(Exit::Normal));
    assert_eq!(sibling_termination, Ok(Exit::Normal));
    assert_eq!(
        target_report.retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        target_report.failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    assert_eq!(replayed_report, target_report);
    assert_eq!(
        sibling_report.retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        sibling_report.failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    assert_eq!(permits_settled, 1);
    assert_eq!(
        permits_before, 0,
        "the reached Counter activation owns its real resource"
    );
    assert_eq!(
        permits_after_progress, 0,
        "independent progress cannot retire the held resource"
    );
    assert!(
        termination_before.is_none(),
        "accepted Stop is not settled descendant termination"
    );
    assert!(
        termination_after_progress.is_none(),
        "parent termination waits for the held child join"
    );
    assert!(
        report_before.is_none(),
        "accepted Stop is not joined subtree retirement"
    );
    assert!(
        borrowed_before.is_none(),
        "cancelling a borrowed wait keeps the report owner pending"
    );
    assert!(
        report_after_progress.is_none(),
        "joined retirement cannot precede the held child"
    );
}
