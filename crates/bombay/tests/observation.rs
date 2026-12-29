mod application_support;

use application_support::{retired, retired_clean, within};
use behavior_actors::{EstablishedObservation, ObservationId, ObserveEstablished};
use bombay::behavior::{BehaviorBase, MessageProtocol};
use bombay::prelude::*;
use bombay::{ActorFailureAssessment, RetirementAssessment};

type Peer = MessageProtocol<MailAddr, String>;
type Notice = MessageProtocol<MailAddr, EstablishedObservation<Peer>>;

struct Watcher {
    recipient: EstablishedRecipient<Notice>,
}

#[bombay::actor(sends = pub(crate) {
    reports: Vec<EstablishedDelivery<Notice>>
})]
impl Watcher {
    #[allow(
        clippy::unused_self,
        reason = "the observation-only actor has no inhabited user-message lane"
    )]
    fn receive(&mut self, message: Never) -> BehaviorActed<Self> {
        match message {}
    }
}

async fn started() -> RunningApp {
    let app = App::begin()
        .open()
        .await
        .expect("an application without registrations starts");
    app.ready()
        .await
        .expect("an application without registrations starts")
}

/// Require the one delivered report to be the watched endpoint's normal stop
/// under `relationship`, sent by the watcher at `watcher`.
async fn assert_stopped_report(
    observer: &mut ExternalActor<Notice>,
    watcher: MailAddr,
    relationship: ObservationId,
) {
    let report = within(observer.receive())
        .await
        .expect("the real terminal report was delivered");
    observer.close_admission();
    let remaining = observer.receive().await;
    assert!(remaining.is_none());
    assert_eq!(report.from, watcher);
    let EstablishedObservation::Stopped {
        relationship: reported,
        outcome,
        at,
    } = report.message
    else {
        panic!("only the original matching terminal report reaches the reaction");
    };
    assert_eq!(reported.id(), relationship);
    assert_eq!(outcome, Ok(Exit::Normal));
    drop((reported, at));
}

#[tokio::test(flavor = "current_thread")]
async fn exact_observation_survives_outer_shutdown_and_transfers_the_original_terminal_report() {
    let mut app = started().await;
    let target = app
        .external::<Peer>()
        .expect("the actual watched endpoint exists");
    let mut observer = app
        .external::<Notice>()
        .expect("the actual report recipient exists");
    let request = ObserveEstablished::new(ObservationId(4), target.recipient());
    let watcher = Watcher {
        recipient: observer.recipient(),
    }
    .observe_termination(request, |watcher, report| {
        Actions::stop().with_send(EstablishedDelivery::new(watcher.recipient.clone(), report))
    })
    .stop_on_shutdown();
    let root = app
        .launch(watcher)
        .await
        .expect("the watcher starts on the running application");
    drop(target);
    assert_stopped_report(&mut observer, root.address(), ObservationId(4)).await;
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn exact_observation_survives_inner_shutdown_and_transfers_the_original_terminal_report() {
    let mut app = started().await;
    let target = app
        .external::<Peer>()
        .expect("the actual watched endpoint exists");
    let mut observer = app
        .external::<Notice>()
        .expect("the actual report recipient exists");
    let request = ObserveEstablished::new(ObservationId(5), target.recipient());
    let watcher = Watcher {
        recipient: observer.recipient(),
    }
    .stop_on_shutdown()
    .observe_termination(request, |watcher, report| {
        Actions::stop().with_send(EstablishedDelivery::new(
            watcher.base().recipient.clone(),
            report,
        ))
    });
    let root = app
        .launch(watcher)
        .await
        .expect("the watcher starts on the running application");
    drop(target);
    assert_stopped_report(&mut observer, root.address(), ObservationId(5)).await;
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_while_observing_preserves_the_live_target_and_complete_retirement() {
    let mut app = started().await;
    let mut target = app
        .external::<Peer>()
        .expect("the watched endpoint remains independently owned");
    let mut observer = app
        .external::<Notice>()
        .expect("the actual report consumer is established");
    let request = ObserveEstablished::new(ObservationId(6), target.recipient());
    let watcher = Watcher {
        recipient: observer.recipient(),
    }
    .observe_termination(request, |_, _| {
        panic!("shutdown must not fabricate a peer's terminal report")
    })
    .stop_on_shutdown();
    let root = app
        .launch(watcher)
        .await
        .expect("the watcher starts on the running application");
    let sender = app
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("the actual peer capability accepts an independent sender");
    let peer = target.recipient();
    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 1);
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    observer.close_admission();
    let fabricated = observer.receive().await;
    assert!(fabricated.is_none());
    let sent = sender.send(&peer, String::from("still accepting")).await;
    assert!(sent.is_ok());
    let admitted = within(target.receive())
        .await
        .expect("observer retirement did not close the watched endpoint");
    assert_eq!(admitted.from, sender.address());
    assert_eq!(admitted.message, "still accepting");
    target.close_admission();
    let command = String::from("rejected after closure");
    let address = command.as_ptr();
    let rejection = sender
        .send(&peer, command)
        .await
        .expect_err("closed admission returns the original command");
    let command = rejection.into_message();
    assert_eq!(command.as_ptr(), address);
    assert_eq!(command, "rejected after closure");
    let remaining = target.receive().await;
    assert!(remaining.is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn rejected_report_delivery_keeps_the_normal_actor_stop_and_reports_the_failure() {
    let mut app = started().await;
    let target = app
        .external::<Peer>()
        .expect("the genuine observed endpoint exists");
    let mut observer = app
        .external::<Notice>()
        .expect("the genuine closed report recipient exists");
    observer.close_admission();
    let request = ObserveEstablished::new(ObservationId(7), target.recipient());
    let watcher = Watcher {
        recipient: observer.recipient(),
    }
    .observe_termination(request, |watcher, report| {
        Actions::stop().with_send(EstablishedDelivery::new(watcher.recipient.clone(), report))
    })
    .stop_on_shutdown();
    let root = app
        .launch(watcher)
        .await
        .expect("the watcher starts on the running application");
    drop(target);
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    let report = retired(app).await;
    let [watcher] = report.actors() else {
        panic!("the launched watcher is the application's only actor");
    };
    assert_eq!(watcher.address(), root.address());
    assert_eq!(
        watcher.retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        watcher.retirement().failures(),
        ActorFailureAssessment::FailuresFound
    );
    let fabricated = observer.receive().await;
    assert!(fabricated.is_none());
}
