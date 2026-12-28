use crate::MailboxCapacity;
use std::sync::Arc;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, Here, InjectEvent, MessageProtocol, Never,
    NoBirths, NoSends, User, UserEvent,
};
use behavior_actors::{
    EstablishedObservation, InterpretEstablishedObservation, ObservationId, ObserveEstablished,
};
use bombay_engine::{Completion, Driver};
use communication::Config;
use tokio::sync::oneshot;

use crate::address::{ApplicationAddresses, MailAddr};
use crate::capabilities::ActionInterpreter;
use crate::capabilities::children::NoChildBindings;
use crate::capabilities::observation::EstablishedObservationInterpreter;
use crate::capabilities::{ApplicationCapabilities, ApplicationCapabilityInputs};
use crate::interface::ActorInterface;
use crate::local::endpoint::ActorSpace;
use crate::local::endpoint::ExtractLocalEndpoint;
use crate::local::environment::{LocalEnvironment, LocalResidual, RetirementResources};
use crate::local::execution::LocalRetirementRequest;
use crate::local::ingress::StandardIngress;
use crate::local::reports::LocalTerminalReports;
use crate::observe;

type ObservedProtocol = MessageProtocol<MailAddr, Never>;

enum CapabilityEvent {
    Observation(EstablishedObservation<ObservedProtocol>),
}

impl UserEvent for CapabilityEvent {
    type Addr = MailAddr;
    type Message = Never;

    fn user(_: MailAddr, message: Never) -> Self {
        match message {}
    }

    fn into_user(self) -> Result<User<MailAddr, Never>, Self> {
        Err(self)
    }
}

impl InjectEvent<EstablishedObservation<ObservedProtocol>, Here> for CapabilityEvent {
    fn inject_at(observation: EstablishedObservation<ObservedProtocol>) -> Self {
        match observation {
            EstablishedObservation::Stopped { .. } => panic!("observation conversion failed"),
            observation => Self::Observation(observation),
        }
    }
}

struct ObservingActor {
    values: Vec<u64>,
    observations: Vec<ObservationId>,
}

impl Behavior for ObservingActor {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = CapabilityEvent;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let CapabilityEvent::Observation(observation) = event;
        match observation {
            EstablishedObservation::Started { authority } => {
                self.observations.push(authority.relationship().id());
            }
            _ => panic!("only the successful start can reach this actor"),
        }
        Ok(Actions::cont())
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "keep the complete outside-fold controller, joined disposal and whole typed original-value oracles together; shortening it would split the single custody law or weaken observations"
)]
async fn acquired_capability_failure_preserves_available_actor_values() {
    let values = vec![77, 177];
    let allocation = values.as_ptr() as usize;
    let interface = ActorInterface::new(
        (),
        ApplicationAddresses::new(),
        crate::MailboxCapacity::default(),
    );
    let target = interface
        .external::<ObservedProtocol>()
        .expect("established target");
    let recipient = target.recipient();
    let endpoint = recipient.clone().interpret(&mut ExtractLocalEndpoint);
    let (publisher, observation) = observe::pair();
    let (request, cancellation) = oneshot::channel();
    let (reports, report_received) = oneshot::channel();
    let environment = LocalEnvironment::<ObservingActor, _, StandardIngress>::prepare(
        MailAddr(81),
        ActorSpace::new(),
        Config::new(2),
        observation,
        cancellation,
        move |control, timers, observations| {
            let mut capabilities = ApplicationCapabilities::<ObservingActor, ()>::new_with_bindings(
                ApplicationCapabilityInputs {
                    address: MailAddr(81),
                    actor_spaces: Arc::new(()),
                    allocations: ApplicationAddresses::new(),
                    mailbox_capacity: MailboxCapacity::default(),
                    control,
                    timers,
                    observations,
                    terminal_reports: LocalTerminalReports::new(reports),
                },
                NoChildBindings,
            );
            EstablishedObservationInterpreter::<_, Here>::new(&mut capabilities).observe(
                ObserveEstablished::new(ObservationId(1), recipient),
                endpoint,
            );
            ActionInterpreter::new(capabilities)
        },
    );
    let joined = tokio::spawn(
        Driver::new(
            ObservingActor {
                values,
                observations: Vec::new(),
            },
            environment,
        )
        .run(),
    );
    drop(target);
    let retirement = joined.await.expect(
        "acquired capability failure must retire with available actor state instead of unwinding",
    );
    let retirement = match retirement {
        Ok(retirement) => retirement,
        Err(driver) => {
            drop(driver);
            panic!("original actor must complete its Driver retirement");
        }
    };
    assert_eq!(retirement.behavior.values, [77, 177]);
    assert_eq!(retirement.behavior.values.as_ptr() as usize, allocation);
    assert_eq!(retirement.behavior.observations, [ObservationId(1)]);
    let Ok(Completion::RetirementRequested(LocalRetirementRequest::CapabilityFailed(failure))) =
        retirement.disposition
    else {
        panic!("live acquisition owns the original capability task failure");
    };
    let acquired_task_id = failure.id();
    let residual = retirement.residual.settle_activation_tasks().await;
    let LocalResidual::Retired {
        interpretation: retirement_interpretation,
        source: retirement_source,
        received_interpretation: retirement_received_interpretation,
        received_source: retirement_received_source,
        source_index: retirement_source_index,
        acquired_ingress: retirement_acquired_ingress,
        settlements,
        resources:
            RetirementResources {
                terminal_report: retirement_terminal_report,
                retirement_failures: retirement_native_failures,
                ingress,
                activation_tasks,
                descendants: (),
                capability_failures,
                unread_owner_cancellation,
                ..
            },
        ..
    } = residual
    else {
        panic!("the failed live actor retains its actual retired environment");
    };
    assert!(retirement_interpretation.is_none());
    assert!(retirement_source.is_none());
    assert!(retirement_received_interpretation.is_none());
    assert!(retirement_received_source.is_none());
    assert!(retirement_source_index.is_none());
    assert!(retirement_acquired_ingress.is_none());
    assert!(retirement_terminal_report.is_none());
    assert!(retirement_native_failures.is_empty());

    assert_eq!(settlements.len(), 0);
    assert!(ingress.control.is_empty());
    assert_eq!(ingress.high.len(), 0);
    assert_eq!(ingress.normal.len(), 0);
    assert!(activation_tasks.is_empty());
    assert!(capability_failures.is_empty());
    assert!(unread_owner_cancellation.is_none());
    assert!(failure.is_panic());
    assert_eq!(failure.id(), acquired_task_id);
    drop((
        retirement.behavior,
        failure,
        request,
        publisher,
        report_received,
    ));
}
