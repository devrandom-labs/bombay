//! The joined evidence an application reports for a raw behavior that fails
//! on a command and for one that an actual shutdown request stops.

mod application_support;
use application_support::{retired, within};
use bombay::actors::ActorExt as _;
use bombay::behavior::{Actions, BehaviorActed, MessageProtocol, Never};
use bombay::prelude::{Crash, Exit, MailAddr};
use bombay::{
    ActorFailureAssessment, ActorNotificationReceipts, App, RetirementAssessment, ShutdownReport,
};

struct Counter {
    value: u64,
}

enum CounterCommand {
    Increment,
}

struct Overflow;

#[bombay::actor(error = Overflow)]
impl Counter {
    fn receive(&mut self, command: CounterCommand) -> BehaviorActed<Self> {
        let CounterCommand::Increment = command;
        self.value = self.value.checked_add(1).ok_or(Overflow)?;
        Ok(Actions::cont())
    }
}

/// The application launched only the counter: its row is the whole report,
/// and both notification stages published.
fn counter_retirement(
    report: &ShutdownReport,
    counter: MailAddr,
) -> (RetirementAssessment, ActorFailureAssessment) {
    let [retired] = report.actors() else {
        panic!("the application launched exactly the counter");
    };
    assert_eq!(retired.address(), counter);
    assert!(matches!(
        retired.notifications(),
        ActorNotificationReceipts {
            termination: Ok(()),
            retirement: Ok(()),
        }
    ));
    let retirement = retired.retirement();
    assert_eq!(report.assessment(), retirement);
    (retirement.retirement(), retirement.failures())
}

#[tokio::test]
async fn overflow_fails_the_counter_and_its_joined_report_keeps_the_failure() {
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let root = app
        .launch(Counter { value: u64::MAX }.stop_on_shutdown())
        .await
        .expect("the counter launches");
    let sender = app
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("the counter sender is established");
    sender
        .send(&root.established_recipient(), CounterCommand::Increment)
        .await
        .unwrap_or_else(|_| panic!("the original increment is admitted"));
    assert_eq!(within(root.termination()).await, Err(Crash::Failed));

    let report = retired(app).await;
    assert_eq!(
        counter_retirement(&report, root.address()),
        (
            RetirementAssessment::Established,
            ActorFailureAssessment::FailuresFound
        )
    );
}

#[tokio::test]
async fn actual_shutdown_stops_the_wrapped_counter_without_failures() {
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let root = app
        .launch(Counter { value: 37 }.stop_on_shutdown())
        .await
        .expect("the counter launches");

    let report = retired(app).await;
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    assert_eq!(
        counter_retirement(&report, root.address()),
        (
            RetirementAssessment::Established,
            ActorFailureAssessment::NoFailuresFound
        )
    );
}
