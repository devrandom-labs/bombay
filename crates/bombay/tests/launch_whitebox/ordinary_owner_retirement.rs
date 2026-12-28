use super::ObserveInertActions;
use crate::MailAddr;
use crate::local::endpoint::ActorSpace;
use crate::local::environment::{LocalEnvironment, LocalResidual, RetirementResources};
use crate::local::execution::{LocalRetirementRequest, OwnerCancellation};
use crate::local::ingress::StandardIngress;
use crate::observe;
use crate::terminal::{ActorFailureAssessment, ActorRetirementReport, RetirementAssessment};
use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, EventLayer, Here, InjectEvent, MessageProtocol,
    Never, NoBirths, NoSends, User,
};
use behavior_actors::ShutdownRequested;
use bombay_engine::{ActionsOf, Completion, Driver};
use communication::Config;
use std::sync::Arc;
use tokio::sync::oneshot;

struct WaitingActor {
    final_payload: Arc<Vec<u8>>,
}
impl Behavior for WaitingActor {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = EventLayer<ShutdownRequested, User<MailAddr, Never>>;
    type Sends = NoSends;
    type Ph = Never;
    type Birth = NoBirths;
    type Error = Never;
    fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the matched live-source and owner-retirement traces preserve every distinct native outcome and residual"
)]
async fn ordinary_owner_retirement_is_distinct_from_live_source_exhaustion() {
    let final_payload = Arc::new(vec![8, 13, 21]);
    let allocation = final_payload.as_ptr();
    let retained_payload = Arc::downgrade(&final_payload);
    let (publisher, observation) = observe::pair();
    let (request, cancellation) = oneshot::channel();
    let environment = LocalEnvironment::<WaitingActor, _, StandardIngress>::prepare(
        MailAddr(94),
        ActorSpace::new(),
        Config::new(2),
        observation,
        cancellation,
        |_, _, _| ObserveInertActions(|_: &ActionsOf<WaitingActor>| {}),
    );
    let control = environment.control();
    let shutdown = <EventLayer<ShutdownRequested, User<MailAddr, Never>> as InjectEvent<
        ShutdownRequested,
        Here,
    >>::inject_at(ShutdownRequested);
    let admission = control.send(shutdown);
    assert!(
        admission.is_ok(),
        "a live exact control input precedes owner retirement"
    );
    let sent = request.send(OwnerCancellation);
    assert!(sent.is_ok());
    let retirement = Driver::new(WaitingActor { final_payload }, environment)
        .run()
        .await
        .unwrap_or_else(|driver| {
            drop(driver);
            panic!("ordinary owner retirement must return its complete actual Driver result");
        });
    assert!(retirement.additional_failures.is_empty());
    assert!(retirement.retirement_panics.is_empty());
    let LocalResidual::Retired {
        interpretation,
        source,
        received_interpretation,
        received_source,
        source_index,
        acquired_ingress,
        settlements,
        resources:
            RetirementResources {
                operation_failures,
                descendant_report,
                terminal_report,
                retirement_failures,

                capability_failures,
                unread_owner_cancellation,
                ingress,
                activation_tasks,
                descendants,
            },
    } = retirement.residual
    else {
        panic!("the actual local owner request remains an exact typed fact");
    };
    assert_eq!(operation_failures, ActorFailureAssessment::Incomplete);
    assert_eq!(
        descendant_report,
        ActorRetirementReport::new(
            RetirementAssessment::NotEstablished,
            ActorFailureAssessment::Incomplete
        )
    );
    assert!(interpretation.is_none());
    assert!(source.is_none());
    assert!(received_interpretation.is_none());
    assert!(received_source.is_none());
    assert!(source_index.is_none());
    assert!(acquired_ingress.is_none());
    assert!(terminal_report.is_none());
    assert!(retirement_failures.is_empty());
    assert!(capability_failures.is_empty());
    assert!(unread_owner_cancellation.is_none());
    assert_eq!(settlements.len(), 0);
    assert_eq!(
        ingress.control.len(),
        1,
        "a live admitted control input proves retirement is not source exhaustion"
    );
    assert_eq!(ingress.high.len(), 0);
    assert_eq!(ingress.normal.len(), 0);
    assert!(activation_tasks.is_empty());
    assert_eq!(descendants, ());
    assert_eq!(retirement.behavior.final_payload.as_slice(), [8, 13, 21]);
    assert_eq!(retirement.behavior.final_payload.as_ptr(), allocation);
    assert_eq!(retained_payload.strong_count(), 1);
    let completion = retirement
        .disposition
        .expect("actual cancellation crosses the complete retirement barrier");
    let Completion::RetirementRequested(LocalRetirementRequest::OwnerCancellation(
        OwnerCancellation,
    )) = completion
    else {
        panic!(
            "the authoritative owner request cannot claim permanent live-event-source exhaustion"
        );
    };
    eprintln!(
        "ordinary owner request retains exact pendingcontrol/state and affine request in RetirementRequested"
    );
    drop((
        retirement.behavior,
        ingress,
        activation_tasks,
        settlements,
        control,
        publisher,
    ));
    assert_eq!(retained_payload.strong_count(), 0);
}
