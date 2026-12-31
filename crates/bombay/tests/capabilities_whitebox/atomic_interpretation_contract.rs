use crate::MailboxCapacity;

use core::convert::Infallible;
use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use behavior::{
    ActionSettlement, Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, ComposedEvent,
    Creations, Delivery, EstablishedDelivery, EstablishedRecipient, EventIngress, EventLayer, Here,
    InitializationTurn, InjectEvent, Inside, InterpretItem, Interpretation, InterpretationProgress,
    ItemSettlement, LogicalDeliveryReason, MessageProtocol, Never, NoBirths, NoSends, Recipient,
    SendLayer, SettledItem, SourceAdmission, Step, User, UserEvent,
};
use behavior_actors::diagnostic::DiagnosticAction;
use behavior_actors::pool::{AssignWorker, Assignment, CustomerDelivery};
use behavior_actors::proxy::{ProxyOperation, StableProxy};
use behavior_actors::worker::{ImmediateStartup, InitializeWorker, StartWorker};
use behavior_actors::{
    CancelObservation, EstablishedObservation, EstablishedTerminationMonitor,
    InterpretEstablishedObservation, ObservationId, ObservationRejection, ObserveEstablished,
    ScheduleAt, ShutdownRequested, StopOnShutdown, TerminationMonitorError, TimerElapsed,
    TimerGeneration, TimerId,
};
use bombay_engine::{Completion, Driver};
use communication::{Config, Drained, Mailbox, Received, mailbox_channel};
use tokio::sync::oneshot;

use crate::actor;
use crate::address::{ApplicationAddresses, MailAddr};
use crate::capabilities::children::ChildBinding;
use crate::capabilities::children::NoChildBindings;
use crate::capabilities::observation::EstablishedObservationInterpreter;
use crate::capabilities::{ActionInterpreter, RetireCapabilities};
use crate::capabilities::{ApplicationCapabilities, ApplicationCapabilityInputs};
use crate::interface::ActorInterface;
use crate::local::endpoint::ActorRef;
use crate::local::endpoint::ExtractLocalEndpoint;
use crate::local::environment::{LocalEnvironment, LocalResidual, RetirementResources};
use crate::local::execution::ActivationTasks;
use crate::local::ingress::{Admission, AdmissionClosure, StandardIngress};
use crate::local::observation::TerminationObservations;
use crate::local::reports::LocalTerminalReports;
use crate::local::settlement::CommitActions;
use crate::local::timers::LocalTimers;
use crate::observe::{self, pair};
use crate::terminal::LocalOutcome;
use crate::topology::Hosts;
use crate::{ActorExecutionOutcome, ActorSpace};
use crate::{ActorFailureAssessment, RetirementAssessment};

struct Worker;

#[actor(message = Never)]
impl Worker {}

type Proxy = StableProxy<Worker, ImmediateStartup>;

struct ProxyParent;

#[actor(
    message = Never,
    births = { service: Proxy },
    creation_settlements = retain_for_retirement,
)]
impl ProxyParent {}

type LedgerProtocol = MessageProtocol<MailAddr, Vec<u64>>;

struct RetirementDeliverySource;

impl Behavior for RetirementDeliverySource {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = User<MailAddr, Never>;
    type Sends = Vec<Delivery<LedgerProtocol>>;
    type Birth = NoBirths;
    type Ph = Never;
    type Error = Never;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {}
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "keep the three commits and the assessment that must survive them together"
)]
async fn retirement_keeps_refusal_assessment_after_exact_settlement_is_discharged() {
    let Mailbox {
        control,
        owner,
        actor_ref: mailbox,
        consumer: receiver,
    } = mailbox_channel::<User<MailAddr, Never>, User<MailAddr, Never>>(Config::new(1));
    let (terminal_sender, terminal_receiver) = oneshot::channel();
    let capabilities = ApplicationCapabilities::<RetirementDeliverySource, _>::new_with_bindings(
        ApplicationCapabilityInputs {
            address: MailAddr(139),
            actor_spaces: Arc::new(ActorSpace::<LedgerProtocol>::new()),
            allocations: ApplicationAddresses::new(),
            mailbox_capacity: MailboxCapacity::default(),
            control,
            timers: LocalTimers::new(),
            observations: TerminationObservations::new(),
            terminal_reports: LocalTerminalReports::new(terminal_sender),
        },
        NoChildBindings,
    );
    let mut interpreter = ActionInterpreter::new(capabilities);
    let mut empty = Some(InterpretationProgress::Original(Actions::cont()));
    CommitActions::<RetirementDeliverySource>::commit(&mut interpreter, &mut empty).await;
    assert_eq!(
        interpreter.capabilities_mut().operation_failures,
        ActorFailureAssessment::NoFailuresFound
    );
    let Some(InterpretationProgress::Completed(Interpretation::Complete(ActionSettlement {
        creations,
        sends,
        become_,
    }))) = empty.take()
    else {
        panic!("the complete empty operation was acquired")
    };
    assert!(creations.is_empty());
    assert!(sends.is_empty());
    assert!(matches!(become_, Step::Continue));

    let values = vec![149, 151];
    let allocation = values.as_ptr();
    let mut delivery = Some(InterpretationProgress::Original(Actions::send(vec![
        Delivery::new(Recipient::global(MailAddr(157)), values),
    ])));
    CommitActions::<RetirementDeliverySource>::commit(&mut interpreter, &mut delivery).await;
    let Some(InterpretationProgress::Completed(Interpretation::Complete(ActionSettlement {
        creations,
        mut sends,
        become_,
    }))) = delivery.take()
    else {
        panic!("the complete refused operation was acquired")
    };
    assert!(creations.is_empty());
    assert!(matches!(become_, Step::Continue));
    assert_eq!(sends.len(), 1);
    let SettledItem::Attempted(ItemSettlement::Rejected { item, reason }) = sends.remove(0) else {
        panic!("the missing recipient refuses its original delivery")
    };
    assert_eq!(reason, LogicalDeliveryReason::UnknownAddress);
    assert_eq!(item.to.address(), MailAddr(157));
    assert_eq!(item.message, [149, 151]);
    assert_eq!(item.message.as_ptr(), allocation);
    drop(item);

    let mut later = Some(InterpretationProgress::Original(Actions::cont()));
    CommitActions::<RetirementDeliverySource>::commit(&mut interpreter, &mut later).await;
    let Some(InterpretationProgress::Completed(Interpretation::Complete(ActionSettlement {
        creations,
        sends,
        become_,
    }))) = later.take()
    else {
        panic!("the later complete empty operation was acquired")
    };
    assert!(creations.is_empty());
    assert!(sends.is_empty());
    assert!(matches!(become_, Step::Continue));
    let mut interpreter = Some(interpreter);
    let mut retirement = None;
    <_ as CommitActions<RetirementDeliverySource>>::receive_retirement(
        &mut interpreter,
        &mut retirement,
    )
    .await;
    assert!(interpreter.is_none());
    let retirement = retirement.expect("the full original capability owner retired");
    assert_eq!(
        retirement.operation_failures,
        ActorFailureAssessment::FailuresFound
    );
    assert_eq!(
        retirement.descendant_report.retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        retirement.descendant_report.failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    assert!(retirement.activation_tasks.is_empty());
    assert!(retirement.terminal_report.is_none());
    assert!(retirement.retirement_failures.is_empty());
    drop((owner, mailbox, receiver, terminal_receiver));
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete two-generation delivery and retirement trace together."
)]
async fn application_delivery_and_direct_hosts_preserve_exact_claim_generations() {
    let address = MailAddr(701);
    let origin = MailAddr(709);
    let hosts = ActorSpace::<LedgerProtocol>::new();
    let application_hosts = Arc::new(hosts.clone());
    let Mailbox {
        control,
        owner: source_owner,
        actor_ref: source_mailbox,
        consumer: source_receiver,
    } = mailbox_channel::<SourceControlEvent, User<MailAddr, Never>>(Config::new(1));
    let (terminal_sender, terminal_receiver) = oneshot::channel();
    let mut capabilities = ApplicationCapabilities::<SourceActor, _>::new_with_bindings(
        ApplicationCapabilityInputs {
            address: origin,
            actor_spaces: Arc::clone(&application_hosts),
            allocations: ApplicationAddresses::new(),
            mailbox_capacity: MailboxCapacity::default(),
            control,
            timers: LocalTimers::new(),
            observations: TerminationObservations::new(),
            terminal_reports: LocalTerminalReports::new(terminal_sender),
        },
        NoChildBindings,
    );
    let absent = vec![11, 13];
    let absent_allocation = absent.as_ptr();
    let mut delivery = Some(Delivery::new(Recipient::global(address), absent));
    let mut rejected = None;
    <_ as InterpretItem<Delivery<LedgerProtocol>, SourceControlEvent, Here>>::interpret_item(
        &mut capabilities,
        &mut delivery,
        &mut rejected,
    )
    .await;
    let rejected = rejected.expect("original logical delivery receiving result");
    let ItemSettlement::Rejected { item, reason } = rejected else {
        panic!("an unclaimed logical address must return its whole delivery")
    };
    assert_eq!(reason, LogicalDeliveryReason::UnknownAddress);
    assert_eq!(item.to.address(), address);
    assert_eq!(item.message, [11, 13]);
    assert_eq!(item.message.as_ptr(), absent_allocation);
    let direct_absent = hosts.space().resolve(&address);
    assert!(direct_absent.is_none());

    let Mailbox {
        control: old_control,
        owner: old_owner,
        actor_ref: old_mailbox,
        consumer: mut old_receiver,
    } = mailbox_channel::<Never, User<MailAddr, Vec<u64>>>(Config::new(1));
    let old_admission = Arc::new(Admission::new(old_owner));
    let (old_publisher, old_observation) = pair();
    let old_actor = ActorRef::<LedgerProtocol>::external(
        address,
        old_mailbox,
        Arc::downgrade(&old_admission),
        old_observation,
    );
    let old_claim = hosts.try_claim(address, old_actor).expect("old claim");
    let old_generation = old_claim.registration_id();
    let captured_application = application_hosts
        .space()
        .resolve(&address)
        .map(|actor| actor.as_ref().clone())
        .expect("application old endpoint");
    let captured_direct = hosts
        .space()
        .resolve(&address)
        .expect("direct old endpoint")
        .as_ref()
        .clone();
    let filled = captured_direct.send_from(origin, vec![17]).await;
    assert!(filled.is_ok());
    let second_fill = captured_direct.send_from(origin, vec![18]).await;
    assert!(second_fill.is_ok());
    let pending_values = vec![19, 23];
    let pending_allocation = pending_values.as_ptr();
    let Mailbox {
        control: new_control,
        owner: new_owner,
        actor_ref: new_mailbox,
        consumer: mut new_receiver,
    } = mailbox_channel::<Never, User<MailAddr, Vec<u64>>>(Config::new(1));
    let new_admission = Arc::new(Admission::new(new_owner));
    let (new_publisher, new_observation) = pair();
    let new_actor = ActorRef::<LedgerProtocol>::external(
        address,
        new_mailbox,
        Arc::downgrade(&new_admission),
        new_observation,
    );
    let new_claim;
    {
        let mut delivery = Some(Delivery::new(Recipient::global(address), pending_values));
        let mut received_delivery = None;
        {
            let mut pending_delivery = pin!(<_ as InterpretItem<
                Delivery<LedgerProtocol>,
                SourceControlEvent,
                Here,
            >>::interpret_item(
                &mut capabilities,
                &mut delivery,
                &mut received_delivery
            ));
            let mut context = Context::from_waker(Waker::noop());
            let pending = pending_delivery.as_mut().poll(&mut context);
            assert!(matches!(pending, Poll::Pending));
            old_claim.release();
            let closed = old_admission.close();
            assert!(matches!(closed, AdmissionClosure::Closed));
            new_claim = hosts
                .try_claim(address, new_actor)
                .expect("fresh same-address claim");
            assert_ne!(old_generation, new_claim.registration_id());
            let first = old_receiver.recv().await;
            let Some(Received::User { item: first, .. }) = first else {
                panic!("old first delivery")
            };
            assert_eq!(first, User::new(origin, vec![17]));
            let second = old_receiver.recv().await;
            let Some(Received::User { item: second, .. }) = second else {
                panic!("old second delivery")
            };
            assert_eq!(second, User::new(origin, vec![18]));
            pending_delivery.await;
        }
        let settled = received_delivery.expect("the original admitted delivery receipt");
        assert!(matches!(settled, ItemSettlement::Accepted(())));
        let admitted = old_receiver.recv().await;
        let Some(Received::User { item: admitted, .. }) = admitted else {
            panic!("preclose admitted delivery")
        };
        assert_eq!(admitted.from, origin);
        assert_eq!(admitted.message, [19, 23]);
        assert_eq!(admitted.message.as_ptr(), pending_allocation);
    }
    for captured in [captured_application, captured_direct] {
        let values = vec![29, 31];
        let allocation = values.as_ptr();
        let failed = captured.send_from(origin, values).await;
        let returned = failed
            .expect_err("captured old endpoint stays closed")
            .into_message();
        assert_eq!(returned, [29, 31]);
        assert_eq!(returned.as_ptr(), allocation);
    }
    let fresh_direct = hosts
        .space()
        .resolve(&address)
        .expect("fresh endpoint")
        .as_ref()
        .clone();
    let values = vec![37, 41];
    let allocation = values.as_ptr();
    let delivered = fresh_direct.send_from(origin, values).await;
    assert!(delivered.is_ok());
    let fresh = new_receiver.recv().await;
    let Some(Received::User { item: fresh, .. }) = fresh else {
        panic!("fresh direct delivery")
    };
    assert_eq!(fresh.from, origin);
    assert_eq!(fresh.message, [37, 41]);
    assert_eq!(fresh.message.as_ptr(), allocation);
    let new_closed = new_admission.close();
    assert!(matches!(new_closed, AdmissionClosure::Closed));
    let values = vec![43, 47];
    let allocation = values.as_ptr();
    let mut delivery = Some(Delivery::new(Recipient::global(address), values));
    let mut rejected = None;
    <_ as InterpretItem<Delivery<LedgerProtocol>, SourceControlEvent, Here>>::interpret_item(
        &mut capabilities,
        &mut delivery,
        &mut rejected,
    )
    .await;
    let rejected = rejected.expect("original closed delivery receiving result");
    let ItemSettlement::Rejected { item, reason } = rejected else {
        panic!("a claimed closed endpoint must return its whole delivery")
    };
    assert_eq!(reason, LogicalDeliveryReason::ClosedRecipient);
    assert_eq!(item.to.address(), address);
    assert_eq!(item.message, [43, 47]);
    assert_eq!(item.message.as_ptr(), allocation);
    let new_terminal = new_receiver.recv().await;
    assert!(matches!(new_terminal, Some(Received::UserLaneClosed)));
    drop(new_control);
    let new_exhausted = new_receiver.recv().await;
    assert!(new_exhausted.is_none());
    let terminal = old_receiver.recv().await;
    assert!(matches!(terminal, Some(Received::UserLaneClosed)));
    drop(old_control);
    let exhausted = old_receiver.recv().await;
    assert!(exhausted.is_none());
    new_claim.release();
    drop((
        old_publisher,
        new_publisher,
        new_admission,
        source_owner,
        source_mailbox,
        source_receiver,
        terminal_receiver,
    ));
}

struct SourceActor;

struct SourceOwner;

type ObservationProtocol = MessageProtocol<MailAddr, Never>;
type MessageObservationProtocol = MessageProtocol<MailAddr, u64>;

enum SourceControlEvent {
    SourceInput(u64),
    Observation(EstablishedObservation<ObservationProtocol>),
    MessageObservation(EstablishedObservation<MessageObservationProtocol>),
    Timer(TimerElapsed),
}

impl UserEvent for SourceControlEvent {
    type Addr = MailAddr;
    type Message = Never;

    fn user(_: Self::Addr, message: Self::Message) -> Self {
        match message {}
    }

    fn into_user(self) -> Result<User<Self::Addr, Self::Message>, Self> {
        Err(self)
    }
}

impl EventIngress<SourceOwner, u64> for SourceControlEvent {
    fn ingress(input: u64) -> Self {
        Self::SourceInput(input)
    }
}

// This resource belongs to application conversion, outside every fold.
// Only the dedicated conversion-cut controller installs it.
static COMPLETION_CONVERSION: Mutex<Option<(oneshot::Sender<Instant>, mpsc::Receiver<()>)>> =
    Mutex::new(None);

// Runtime test synchronization only, outside every Behavior fold.
// The event of each held actor calls this from its own conversion.
fn hold_stopped(report: &EstablishedObservation<ObservationProtocol>) {
    let EstablishedObservation::Stopped {
        relationship, at, ..
    } = report
    else {
        return;
    };
    if relationship.id() != ObservationId(71) {
        return;
    }
    let permission = COMPLETION_CONVERSION.lock().unwrap().take();
    if let Some((entered, continue_conversion)) = permission {
        match entered.send(*at) {
            Ok(()) | Err(_) => {}
        }
        match continue_conversion.recv() {
            Ok(()) | Err(_) => {}
        }
    }
}

impl InjectEvent<EstablishedObservation<ObservationProtocol>, Here> for SourceControlEvent {
    fn inject_at(report: EstablishedObservation<ObservationProtocol>) -> Self {
        hold_stopped(&report);
        Self::Observation(report)
    }
}

type SourceMonitor = EstablishedTerminationMonitor<SourceActor, ObservationProtocol>;

/// The monitor's own event, converted where the test can hold it.
struct HeldMonitorEvent(<SourceMonitor as Behavior>::Event);

impl UserEvent for HeldMonitorEvent {
    type Addr = MailAddr;
    type Message = Never;

    fn user(_: MailAddr, message: Never) -> Self {
        match message {}
    }

    fn into_user(self) -> Result<User<MailAddr, Never>, Self> {
        Err(self)
    }
}

impl ComposedEvent for HeldMonitorEvent {
    type Inner = SourceControlEvent;

    fn from_inner(event: SourceControlEvent) -> Self {
        Self(ComposedEvent::from_inner(event))
    }
}

impl InjectEvent<EstablishedObservation<ObservationProtocol>, Here> for HeldMonitorEvent {
    fn inject_at(report: EstablishedObservation<ObservationProtocol>) -> Self {
        hold_stopped(&report);
        Self(InjectEvent::<_, Here>::inject_at(report))
    }
}

/// Runs the monitor unchanged behind [`HeldMonitorEvent`].
struct HeldMonitor(SourceMonitor);

impl Behavior for HeldMonitor {
    type Protocol = <SourceMonitor as Behavior>::Protocol;
    type Event = HeldMonitorEvent;
    type Sends = <SourceMonitor as Behavior>::Sends;
    type Ph = <SourceMonitor as Behavior>::Ph;
    type Error = <SourceMonitor as Behavior>::Error;
    type Birth = <SourceMonitor as Behavior>::Birth;

    fn init(&mut self, turn: InitializationTurn) -> BehaviorActed<Self> {
        self.0.init(turn)
    }

    fn transition(&mut self, turn: ActiveTurn, event: HeldMonitorEvent) -> BehaviorActed<Self> {
        self.0.transition(turn, event.0)
    }
}

impl InjectEvent<EstablishedObservation<MessageObservationProtocol>, Inside<Here>>
    for SourceControlEvent
{
    fn inject_at(report: EstablishedObservation<MessageObservationProtocol>) -> Self {
        Self::MessageObservation(report)
    }
}

impl InjectEvent<TimerElapsed, Here> for SourceControlEvent {
    fn inject_at(elapsed: TimerElapsed) -> Self {
        Self::Timer(elapsed)
    }
}

impl Behavior for SourceActor {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = SourceControlEvent;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            SourceControlEvent::SourceInput(_)
            | SourceControlEvent::Observation(_)
            | SourceControlEvent::MessageObservation(_)
            | SourceControlEvent::Timer(_) => Ok(Actions::cont()),
        }
    }
}

#[tokio::test]
async fn source_admission_places_the_exact_input_on_the_actor_control_lane() {
    let Mailbox {
        control,
        owner: mailbox_owner,
        actor_ref: mailbox_ref,
        consumer: mut receiver,
    } = mailbox_channel::<SourceControlEvent, User<MailAddr, Never>>(Config::new(1));
    let (terminal_sender, terminal_receiver) = oneshot::channel();
    let inputs = ApplicationCapabilityInputs::<SourceActor, ()> {
        address: MailAddr::APPLICATION_ROOT,
        actor_spaces: Arc::new(()),
        allocations: ApplicationAddresses::new(),
        mailbox_capacity: MailboxCapacity::default(),
        control,
        timers: LocalTimers::new(),
        observations: TerminationObservations::new(),
        terminal_reports: LocalTerminalReports::new(terminal_sender),
    };
    let mut capabilities =
        ApplicationCapabilities::<SourceActor, ()>::new_with_bindings(inputs, NoChildBindings);
    let mut source_input = Some(47);
    let mut admitted = None;
    SourceAdmission::<SourceControlEvent, SourceOwner, u64>::admit_source(
        &mut capabilities,
        &mut source_input,
        &mut admitted,
    )
    .await;
    assert_eq!(source_input, None);
    assert_eq!(admitted, Some(Ok(())));

    let mut next_event = pin!(receiver.recv());
    let mut context = Context::from_waker(Waker::noop());
    let admitted_control = next_event.as_mut().poll(&mut context);
    assert!(matches!(
        admitted_control,
        Poll::Ready(Some(Received::Control(SourceControlEvent::SourceInput(47))))
    ));
    drop(mailbox_owner);
    drop(mailbox_ref);
    drop(terminal_receiver);
}

#[tokio::test]
async fn exact_observation_start_and_cancel_publish_distinct_control_events() {
    let Mailbox {
        control,
        owner: mailbox_owner,
        actor_ref: mailbox_ref,
        consumer: mut receiver,
    } = mailbox_channel::<SourceControlEvent, User<MailAddr, Never>>(Config::new(2));
    let (terminal_sender, terminal_receiver) = oneshot::channel();
    let inputs = ApplicationCapabilityInputs::<SourceActor, ()> {
        address: MailAddr::APPLICATION_ROOT,
        actor_spaces: Arc::new(()),
        allocations: ApplicationAddresses::new(),
        mailbox_capacity: MailboxCapacity::default(),
        control,
        timers: LocalTimers::new(),
        observations: TerminationObservations::new(),
        terminal_reports: LocalTerminalReports::new(terminal_sender),
    };
    let mut capabilities =
        ApplicationCapabilities::<SourceActor, ()>::new_with_bindings(inputs, NoChildBindings);
    let interface = ActorInterface::new(
        (),
        ApplicationAddresses::new(),
        crate::MailboxCapacity::default(),
    );
    let external = interface
        .external::<ObservationProtocol>()
        .expect("the observed external actor is established");
    let endpoint = external.recipient().interpret(&mut ExtractLocalEndpoint);
    let observation = ObservationId(41);
    let request = ObserveEstablished::new(observation, external.recipient());

    EstablishedObservationInterpreter::<_, Here>::new(&mut capabilities).observe(request, endpoint);
    let authority = {
        let mut started_event = pin!(receiver.recv());
        let mut context = Context::from_waker(Waker::noop());
        let started = started_event.as_mut().poll(&mut context);
        assert!(matches!(
            &started,
            Poll::Ready(Some(Received::Control(SourceControlEvent::Observation(
                EstablishedObservation::Started { authority }
            )))) if authority.relationship().id() == observation
        ));
        let Poll::Ready(Some(Received::Control(SourceControlEvent::Observation(
            EstablishedObservation::Started { authority },
        )))) = started
        else {
            panic!("the started control event transfers its registered observation authority");
        };
        authority
    };
    let original_relationship = authority.relationship().clone();
    let registered = {
        let observations = capabilities.exact_observations.lock().unwrap();
        observations
            .as_ref()
            .expect("live observation registrations remain installed")
            .get(&observation)
            .expect("the started control event follows exact registration")
            .identity
            .clone()
    };

    EstablishedObservationInterpreter::<_, Here>::new(&mut capabilities)
        .cancel(CancelObservation::new(authority));
    {
        let mut cancelled_event = pin!(receiver.recv());
        let mut context = Context::from_waker(Waker::noop());
        let cancelled = cancelled_event.as_mut().poll(&mut context);
        assert!(matches!(
            cancelled,
            Poll::Ready(Some(Received::Control(SourceControlEvent::Observation(
                EstablishedObservation::Cancelled { relationship }
            )))) if relationship.id() == observation && relationship == original_relationship
        ));
    }
    let retirement = RetireCapabilities::retire(capabilities).await;
    let (returned, failures) = retirement.activation_tasks.settle().await;
    assert!(Arc::ptr_eq(&registered, original_relationship.identity()));
    assert!(returned.is_empty());
    assert!(failures.is_empty());
    assert!(retirement.terminal_report.is_none());
    assert!(retirement.retirement_failures.is_empty());
    drop(external);
    drop(mailbox_owner);
    drop(mailbox_ref);
    drop(terminal_receiver);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete deterministic controller, joined cleanup, and whole typed custody oracles together."
)]
async fn exact_observation_cancel_wins_before_completion_and_rejects_stale_reused_id() {
    let Mailbox {
        control,
        owner: mailbox_owner,
        actor_ref: mailbox_ref,
        consumer: mut receiver,
    } = mailbox_channel::<SourceControlEvent, User<MailAddr, Never>>(Config::new(2));
    let (terminal_sender, terminal_receiver) = oneshot::channel();
    let inputs = ApplicationCapabilityInputs::<SourceActor, ()> {
        address: MailAddr::APPLICATION_ROOT,
        actor_spaces: Arc::new(()),
        allocations: ApplicationAddresses::new(),
        mailbox_capacity: MailboxCapacity::default(),
        control,
        timers: LocalTimers::new(),
        observations: TerminationObservations::new(),
        terminal_reports: LocalTerminalReports::new(terminal_sender),
    };
    let mut capabilities =
        ApplicationCapabilities::<SourceActor, ()>::new_with_bindings(inputs, NoChildBindings);
    let interface = ActorInterface::new(
        (),
        ApplicationAddresses::new(),
        crate::MailboxCapacity::default(),
    );
    let old = interface
        .external::<ObservationProtocol>()
        .expect("original target");
    let endpoint = old.recipient().interpret(&mut ExtractLocalEndpoint);
    let id = ObservationId(41);
    let original = ObserveEstablished::new(id, old.recipient());
    EstablishedObservationInterpreter::<_, Here>::new(&mut capabilities)
        .observe(original, endpoint);
    let Some(Received::Control(SourceControlEvent::Observation(EstablishedObservation::Started {
        authority,
    }))) = receiver.recv().await
    else {
        panic!("Started transfers the original committed grant first");
    };
    let original_relationship = authority.relationship().clone();
    let registered = {
        let current = capabilities.exact_observations.lock().unwrap();
        current
            .as_ref()
            .expect("live owner")
            .get(&id)
            .expect("committed before Started")
            .identity
            .clone()
    };
    // Completion wins this first relationship while its affine grant stays
    // outside the runtime. This makes a genuinely stale in-flight cancel.
    drop(old);
    let original_stopped = receiver.recv().await;
    let replacement = interface
        .external::<ObservationProtocol>()
        .expect("replacement target");
    let replacement_endpoint = replacement.recipient().interpret(&mut ExtractLocalEndpoint);
    let new_request = ObserveEstablished::new(id, replacement.recipient());
    EstablishedObservationInterpreter::<_, Here>::new(&mut capabilities)
        .observe(new_request, replacement_endpoint);
    let Some(Received::Control(SourceControlEvent::Observation(EstablishedObservation::Started {
        authority: replacement_authority,
    }))) = receiver.recv().await
    else {
        panic!("numeric reuse has a fresh accepted identity");
    };
    let replacement_relationship = replacement_authority.relationship().clone();
    EstablishedObservationInterpreter::<_, Here>::new(&mut capabilities)
        .cancel(CancelObservation::new(authority));
    // Collect the complete reply even when the exact-member omission
    // mutant accepts this stale grant. No custody oracle runs yet.
    let stale_response = receiver.recv().await;
    let replacement_after_stale = {
        let current = capabilities.exact_observations.lock().unwrap();
        current.as_ref().and_then(|observations| {
            observations
                .get(&id)
                .map(|registration| Arc::clone(&registration.identity))
        })
    };
    // Both real cancellation interpretations synchronously return one
    // reply, including NotObserved in the stale-accepted counterfactual.
    EstablishedObservationInterpreter::<_, Here>::new(&mut capabilities)
        .cancel(CancelObservation::new(replacement_authority));
    let replacement_response = receiver.recv().await;
    drop(replacement);
    let retirement = RetireCapabilities::retire(capabilities).await;
    let (returned, failures) = retirement.activation_tasks.settle().await;
    let replay = {
        let mut next = pin!(receiver.recv());
        let mut context = Context::from_waker(Waker::noop());
        next.as_mut().poll(&mut context)
    };
    // The target is released and every observation task has joined before
    // the exact-member omission can fail any authoritative oracle.
    assert_eq!(returned.len(), 0);
    assert_eq!(failures.len(), 0);
    assert!(retirement.terminal_report.is_none());
    assert!(retirement.retirement_failures.is_empty());
    assert!(Arc::ptr_eq(&registered, original_relationship.identity()));
    let Some(Received::Control(SourceControlEvent::Observation(EstablishedObservation::Stopped {
        relationship,
        outcome,
        at,
    }))) = original_stopped
    else {
        panic!("actual captured future preserves original termination");
    };
    assert_eq!(relationship, original_relationship);
    assert_eq!(outcome, Ok(behavior_actors::Exit::Normal));
    assert_ne!(replacement_relationship, original_relationship);
    let Some(Received::Control(SourceControlEvent::Observation(
        EstablishedObservation::CancelRejected { request, reason },
    ))) = stale_response
    else {
        panic!("stale exact grant returns whole rejected request");
    };
    assert_eq!(reason, ObservationRejection::NotObserved);
    assert_eq!(request.relationship(), &original_relationship);
    let Some(replacement_after_stale) = replacement_after_stale else {
        panic!("stale request cannot remove replacement membership");
    };
    assert!(Arc::ptr_eq(
        &replacement_after_stale,
        replacement_relationship.identity()
    ));
    let Some(Received::Control(SourceControlEvent::Observation(
        EstablishedObservation::Cancelled {
            relationship: cancelled,
        },
    ))) = replacement_response
    else {
        panic!("only the fresh grant cancels the replacement");
    };
    assert_eq!(cancelled, replacement_relationship);
    assert!(replay.is_pending());
    drop((
        request,
        original_relationship,
        relationship,
        at,
        mailbox_owner,
        mailbox_ref,
        terminal_receiver,
    ));
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete deterministic controller, joined cleanup, and whole typed custody oracles together."
)]
async fn exact_observation_duplicate_rejects_whole_original_and_consumers_remain_independent() {
    let Mailbox {
        control,
        owner: mailbox_owner,
        actor_ref: mailbox_ref,
        consumer: mut receiver,
    } = mailbox_channel::<SourceControlEvent, User<MailAddr, Never>>(Config::new(2));
    let (terminal_sender, terminal_receiver) = oneshot::channel();
    let inputs = ApplicationCapabilityInputs::<SourceActor, ()> {
        address: MailAddr::APPLICATION_ROOT,
        actor_spaces: Arc::new(()),
        allocations: ApplicationAddresses::new(),
        mailbox_capacity: MailboxCapacity::default(),
        control,
        timers: LocalTimers::new(),
        observations: TerminationObservations::new(),
        terminal_reports: LocalTerminalReports::new(terminal_sender),
    };
    let mut capabilities =
        ApplicationCapabilities::<SourceActor, ()>::new_with_bindings(inputs, NoChildBindings);
    let interface = ActorInterface::new(
        (),
        ApplicationAddresses::new(),
        crate::MailboxCapacity::default(),
    );
    let target = interface
        .external::<ObservationProtocol>()
        .expect("actual target");
    let endpoint = target.recipient().interpret(&mut ExtractLocalEndpoint);
    for id in [ObservationId(51), ObservationId(52)] {
        let request = ObserveEstablished::new(id, target.recipient());
        EstablishedObservationInterpreter::<_, Here>::new(&mut capabilities)
            .observe(request, endpoint.clone());
    }
    let Some(Received::Control(SourceControlEvent::Observation(EstablishedObservation::Started {
        authority: first,
    }))) = receiver.recv().await
    else {
        panic!("first accepted grant");
    };
    let Some(Received::Control(SourceControlEvent::Observation(EstablishedObservation::Started {
        authority: second,
    }))) = receiver.recv().await
    else {
        panic!("independent accepted grant");
    };
    let first_relationship = first.relationship().clone();
    let second_relationship = second.relationship().clone();
    let duplicate = ObserveEstablished::new(ObservationId(51), target.recipient());
    EstablishedObservationInterpreter::<_, Here>::new(&mut capabilities)
        .observe(duplicate, endpoint.clone());
    // A duplicate-guard omission returns a whole additional Started.
    // Retain it until all affected members/tasks have completed.
    let duplicate_response = receiver.recv().await;
    let original_terminal = endpoint.termination();
    EstablishedObservationInterpreter::<_, Here>::new(&mut capabilities)
        .cancel(CancelObservation::new(first));
    let cancellation_response = receiver.recv().await;
    drop(target);
    let actual = original_terminal.await;
    // Do not await one predicted report count: a guard omission admits an
    // additional member while replacing the old revocation. Join the
    // actual task owner first; every admitted completion is now available.
    let tasks = capabilities
        .activation_tasks
        .replace(ActivationTasks::new())
        .expect("original activation tasks remain installed");
    let (returned, failures) = tasks.settle().await;
    let retirement = RetireCapabilities::retire(capabilities).await;
    let (late, late_failures) = retirement.activation_tasks.settle().await;
    let mut completed_reports = Vec::new();
    let mut context = Context::from_waker(Waker::noop());
    let replay = loop {
        let acquired = {
            let mut next = pin!(receiver.recv());
            next.as_mut().poll(&mut context)
        };
        match acquired {
            Poll::Ready(Some(report)) => completed_reports.push(report),
            remaining => break remaining,
        }
    };
    // Every wait is joined and the exact target is released before the
    // duplicate-omission or cancellation/reaction oracle can fail.
    assert_eq!(returned.len(), 0);
    assert_eq!(failures.len(), 0);
    assert_eq!(late.len(), 0);
    assert_eq!(late_failures.len(), 0);
    assert!(retirement.terminal_report.is_none());
    assert!(retirement.retirement_failures.is_empty());
    assert_eq!(first_relationship.id(), ObservationId(51));
    assert_eq!(second_relationship.id(), ObservationId(52));
    let Some(Received::Control(SourceControlEvent::Observation(
        EstablishedObservation::ObserveRejected { request, reason },
    ))) = duplicate_response
    else {
        panic!("duplicate preserves the whole original rejected request");
    };
    assert_eq!(reason, ObservationRejection::IdAlreadyBound);
    let (id, recipient) = request.into_inputs();
    let returned_endpoint = recipient.interpret(&mut ExtractLocalEndpoint);
    let recovered = returned_endpoint.termination().await;
    assert_eq!(id, ObservationId(51));
    assert_eq!(returned_endpoint.address(), endpoint.address());
    assert_eq!(actual, recovered);
    let Some(Received::Control(SourceControlEvent::Observation(
        EstablishedObservation::Cancelled {
            relationship: cancelled,
        },
    ))) = cancellation_response
    else {
        panic!("only first original consumer cancelled");
    };
    assert_eq!(cancelled, first_relationship);
    assert_eq!(completed_reports.len(), 1);
    let mut completed = completed_reports.into_iter();
    let Received::Control(SourceControlEvent::Observation(EstablishedObservation::Stopped {
        relationship,
        outcome,
        at,
    })) = completed
        .next()
        .expect("whole independent consumer completion")
    else {
        panic!("independent terminal report");
    };
    let extra = completed.next();
    assert!(extra.is_none());
    assert_eq!(relationship, second_relationship);
    assert_eq!(outcome, actual);
    assert!(replay.is_pending());
    drop((
        second,
        relationship,
        at,
        mailbox_owner,
        mailbox_ref,
        terminal_receiver,
    ));
}

#[tokio::test]
async fn two_protocols_share_one_membership_owner_and_keep_distinct_static_acknowledgements() {
    let Mailbox {
        control,
        owner: mailbox_owner,
        actor_ref: mailbox_ref,
        consumer: mut receiver,
    } = mailbox_channel::<SourceControlEvent, User<MailAddr, Never>>(Config::new(2));
    let (terminal_sender, terminal_receiver) = oneshot::channel();
    let inputs = ApplicationCapabilityInputs::<SourceActor, ()> {
        address: MailAddr::APPLICATION_ROOT,
        actor_spaces: Arc::new(()),
        allocations: ApplicationAddresses::new(),
        mailbox_capacity: MailboxCapacity::default(),
        control,
        timers: LocalTimers::new(),
        observations: TerminationObservations::new(),
        terminal_reports: LocalTerminalReports::new(terminal_sender),
    };
    let mut capabilities =
        ApplicationCapabilities::<SourceActor, ()>::new_with_bindings(inputs, NoChildBindings);
    let interface = ActorInterface::new(
        (),
        ApplicationAddresses::new(),
        crate::MailboxCapacity::default(),
    );
    let first = interface
        .external::<ObservationProtocol>()
        .expect("first concrete protocol");
    let second = interface
        .external::<MessageObservationProtocol>()
        .expect("second concrete protocol");
    let first_endpoint = first.recipient().interpret(&mut ExtractLocalEndpoint);
    let second_endpoint = second.recipient().interpret(&mut ExtractLocalEndpoint);
    let first_request = ObserveEstablished::new(ObservationId(81), first.recipient());
    let second_request = ObserveEstablished::new(ObservationId(82), second.recipient());
    EstablishedObservationInterpreter::<_, Here>::new(&mut capabilities)
        .observe(first_request, first_endpoint);
    EstablishedObservationInterpreter::<_, Inside<Here>>::new(&mut capabilities)
        .observe(second_request, second_endpoint);
    let Some(Received::Control(SourceControlEvent::Observation(EstablishedObservation::Started {
        authority: first_authority,
    }))) = receiver.recv().await
    else {
        panic!("first static acknowledgement");
    };
    let Some(Received::Control(SourceControlEvent::MessageObservation(
        EstablishedObservation::Started {
            authority: second_authority,
        },
    ))) = receiver.recv().await
    else {
        panic!("second static acknowledgement");
    };
    let first_relationship = first_authority.relationship().clone();
    let second_relationship = second_authority.relationship().clone();
    EstablishedObservationInterpreter::<_, Inside<Here>>::new(&mut capabilities)
        .cancel(CancelObservation::new(second_authority));
    let Some(Received::Control(SourceControlEvent::MessageObservation(
        EstablishedObservation::Cancelled {
            relationship: cancelled,
        },
    ))) = receiver.recv().await
    else {
        panic!("cancellation returns only through second acknowledgement lane");
    };
    drop((first, second));
    let Some(Received::Control(SourceControlEvent::Observation(EstablishedObservation::Stopped {
        relationship: stopped,
        outcome,
        at,
    }))) = receiver.recv().await
    else {
        panic!("first protocol remains independently observed");
    };
    let retirement = RetireCapabilities::retire(capabilities).await;
    let (returned, failures) = retirement.activation_tasks.settle().await;
    let replay = {
        let mut next = pin!(receiver.recv());
        let mut context = Context::from_waker(Waker::noop());
        next.as_mut().poll(&mut context)
    };
    assert_eq!(cancelled, second_relationship);
    assert_eq!(stopped, first_relationship);
    assert_eq!(outcome, Ok(behavior_actors::Exit::Normal));
    assert_eq!(returned.len(), 0);
    assert_eq!(failures.len(), 0);
    assert!(retirement.terminal_report.is_none());
    assert!(retirement.retirement_failures.is_empty());
    assert!(replay.is_pending());
    drop((
        first_authority,
        at,
        mailbox_owner,
        mailbox_ref,
        terminal_receiver,
    ));
}

fn stop_source_after_terminal(
    _: &mut SourceActor,
    report: EstablishedObservation<ObservationProtocol>,
) -> Actions<MailAddr, Never, Vec<Never>, NoBirths> {
    // Explicit test policy: an actually delivered terminal stops the actor.
    drop(report);
    Actions::stop()
}

enum CompletionAdmission {
    BeforeCancellation,
    AfterCancellation,
    AfterRetirement,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete deterministic controller, joined cleanup, and whole typed custody oracles together."
)]
async fn exact_completion_decision_preserves_both_control_orders_and_retired_admission() {
    type Root = StopOnShutdown<HeldMonitor>;
    for admission in [
        CompletionAdmission::BeforeCancellation,
        CompletionAdmission::AfterCancellation,
        CompletionAdmission::AfterRetirement,
    ] {
        let Mailbox {
            control,
            owner: mailbox_owner,
            actor_ref: mailbox_ref,
            consumer: mut receiver,
        } = mailbox_channel::<SourceControlEvent, User<MailAddr, Never>>(Config::new(2));
        let (terminal_sender, terminal_receiver) = oneshot::channel();
        let inputs = ApplicationCapabilityInputs::<SourceActor, ()> {
            address: MailAddr::APPLICATION_ROOT,
            actor_spaces: Arc::new(()),
            allocations: ApplicationAddresses::new(),
            mailbox_capacity: MailboxCapacity::default(),
            control,
            timers: LocalTimers::new(),
            observations: TerminationObservations::new(),
            terminal_reports: LocalTerminalReports::new(terminal_sender),
        };
        let mut capabilities =
            ApplicationCapabilities::<SourceActor, ()>::new_with_bindings(inputs, NoChildBindings);
        let interface = ActorInterface::new(
            (),
            ApplicationAddresses::new(),
            crate::MailboxCapacity::default(),
        );
        let target = interface
            .external::<ObservationProtocol>()
            .expect("actual target");
        let endpoint = target.recipient().interpret(&mut ExtractLocalEndpoint);
        let request = ObserveEstablished::new(ObservationId(71), target.recipient());
        EstablishedObservationInterpreter::<_, Here>::new(&mut capabilities)
            .observe(request, endpoint);
        let Some(Received::Control(SourceControlEvent::Observation(
            EstablishedObservation::Started { authority },
        ))) = receiver.recv().await
        else {
            panic!("committed original grant");
        };
        let relationship = authority.relationship().clone();
        let (entered, decision) = oneshot::channel();
        let (continue_conversion, permission) = mpsc::sync_channel(1);
        *COMPLETION_CONVERSION.lock().unwrap() = Some((entered, permission));
        drop(target);
        // Ready has already removed the exact member, but conversion has
        // not returned E and no control admission has yet been attempted.
        let conversion_entered = decision.await;
        let mut reports = Vec::new();
        let retirement = match admission {
            CompletionAdmission::BeforeCancellation => {
                let released = continue_conversion.send(());
                let stopped = receiver.recv().await;
                reports.push(stopped);
                EstablishedObservationInterpreter::<_, Here>::new(&mut capabilities)
                    .cancel(CancelObservation::new(authority));
                reports.push(receiver.recv().await);
                let retirement = RetireCapabilities::retire(capabilities).await;
                match released {
                    Ok(()) | Err(_) => {}
                }
                retirement
            }
            CompletionAdmission::AfterCancellation => {
                EstablishedObservationInterpreter::<_, Here>::new(&mut capabilities)
                    .cancel(CancelObservation::new(authority));
                reports.push(receiver.recv().await);
                let released = continue_conversion.send(());
                reports.push(receiver.recv().await);
                let retirement = RetireCapabilities::retire(capabilities).await;
                match released {
                    Ok(()) | Err(_) => {}
                }
                retirement
            }
            CompletionAdmission::AfterRetirement => {
                let retirement = RetireCapabilities::retire(capabilities).await;
                let released = continue_conversion.send(());
                match released {
                    Ok(()) | Err(_) => {}
                }
                drop(authority);
                retirement
            }
        };
        let (returned, failures) = retirement.activation_tasks.settle().await;
        let replay = {
            let mut remaining = pin!(receiver.recv());
            let mut context = Context::from_waker(Waker::noop());
            remaining.as_mut().poll(&mut context)
        };
        // Both gates and every owned task are settled before any oracle.
        let original_at =
            conversion_entered.expect("actual completion timestamp acquired outside conversion");
        assert_eq!(failures.len(), 0);
        assert!(retirement.terminal_report.is_none());
        assert!(retirement.retirement_failures.is_empty());
        assert!(replay.is_pending());
        match admission {
            CompletionAdmission::BeforeCancellation | CompletionAdmission::AfterCancellation => {
                assert_eq!(returned.len(), 0);
                assert_eq!(reports.len(), 2);
                let mut stopped_count = 0;
                let mut rejected_count = 0;
                for (position, report) in reports.into_iter().enumerate() {
                    match report {
                        Some(Received::Control(SourceControlEvent::Observation(
                            EstablishedObservation::Stopped {
                                relationship: original,
                                outcome,
                                at,
                            },
                        ))) => {
                            let expected_position = match admission {
                                CompletionAdmission::BeforeCancellation => 0,
                                CompletionAdmission::AfterCancellation => 1,
                                CompletionAdmission::AfterRetirement => {
                                    panic!("post-retirement completion must not be admitted")
                                }
                            };
                            assert_eq!(position, expected_position);
                            assert_eq!(original, relationship);
                            assert_eq!(outcome, Ok(behavior_actors::Exit::Normal));
                            stopped_count += 1;
                            assert_eq!(at, original_at);
                        }
                        Some(Received::Control(SourceControlEvent::Observation(
                            EstablishedObservation::CancelRejected { request, reason },
                        ))) => {
                            assert_eq!(request.relationship(), &relationship);
                            assert_eq!(reason, ObservationRejection::NotObserved);
                            rejected_count += 1;
                            drop(request);
                        }
                        _ => panic!(
                            "completion-winning has only complete Stopped and whole rejected cancellation"
                        ),
                    }
                }
                assert_eq!((stopped_count, rejected_count), (1, 1));
            }
            CompletionAdmission::AfterRetirement => {
                assert_eq!(reports.len(), 0);
                assert_eq!(returned.len(), 1);
                let mut originals = returned.into_iter();
                let SourceControlEvent::Observation(EstablishedObservation::Stopped {
                    relationship: original,
                    outcome,
                    at,
                }) = originals.next().expect("original converted event")
                else {
                    panic!("retired admission retains whole original E");
                };
                let extra = originals.next();
                assert!(extra.is_none());
                assert_eq!(original, relationship);
                assert_eq!(outcome, Ok(behavior_actors::Exit::Normal));
                assert_eq!(at, original_at);
            }
        }
        drop((mailbox_owner, mailbox_ref, terminal_receiver));
    }

    // Advanced host only: this Consumer is deliberately independent of
    // LocalEnvironment's same-actor lifetime. Preserve genuine acquired E.
    let Mailbox {
        control,
        owner: mailbox_owner,
        actor_ref: mailbox_ref,
        consumer: mut receiver,
    } = mailbox_channel::<SourceControlEvent, User<MailAddr, Never>>(Config::new(2));
    let (terminal_sender, terminal_receiver) = oneshot::channel();
    let inputs = ApplicationCapabilityInputs::<SourceActor, ()> {
        address: MailAddr::APPLICATION_ROOT,
        actor_spaces: Arc::new(()),
        allocations: ApplicationAddresses::new(),
        mailbox_capacity: MailboxCapacity::default(),
        control,
        timers: LocalTimers::new(),
        observations: TerminationObservations::new(),
        terminal_reports: LocalTerminalReports::new(terminal_sender),
    };
    let mut capabilities =
        ApplicationCapabilities::<SourceActor, ()>::new_with_bindings(inputs, NoChildBindings);
    let interface = ActorInterface::new(
        (),
        ApplicationAddresses::new(),
        crate::MailboxCapacity::default(),
    );
    let target = interface
        .external::<ObservationProtocol>()
        .expect("actual advanced target");
    let endpoint = target.recipient().interpret(&mut ExtractLocalEndpoint);
    let request = ObserveEstablished::new(ObservationId(71), target.recipient());
    EstablishedObservationInterpreter::<_, Here>::new(&mut capabilities).observe(request, endpoint);
    let started = receiver.recv().await;
    let Some(Received::Control(SourceControlEvent::Observation(EstablishedObservation::Started {
        authority,
    }))) = started
    else {
        panic!("actual committed advanced registration");
    };
    let relationship = authority.relationship().clone();
    let (entered, decision) = oneshot::channel();
    let (continue_conversion, permission) = mpsc::sync_channel(1);
    *COMPLETION_CONVERSION.lock().unwrap() = Some((entered, permission));
    drop(target);
    let conversion_entered = decision.await;
    drop(receiver);
    let released = continue_conversion.send(());
    // Join before retiring the membership owner. Its value remains Some,
    // so the task reaches actual ControlClosed, rather than the None cut.
    let acquired_tasks = capabilities
        .activation_tasks
        .replace(ActivationTasks::new())
        .expect("original activation tasks remain installed");
    let (returned, failures) = acquired_tasks.settle().await;
    let retirement = RetireCapabilities::retire(capabilities).await;
    let (remaining, retirement_failures) = retirement.activation_tasks.settle().await;
    // All resources and the blocked conversion are settled before oracles.
    assert!(released.is_ok());
    assert_eq!(failures.len(), 0);
    assert_eq!(remaining.len(), 0);
    assert_eq!(retirement_failures.len(), 0);
    assert!(retirement.terminal_report.is_none());
    assert!(retirement.retirement_failures.is_empty());
    assert_eq!(returned.len(), 1);
    let mut returned = returned.into_iter();
    let original = returned.next();
    let extra = returned.next();
    let Some(SourceControlEvent::Observation(EstablishedObservation::Stopped {
        relationship: retained,
        outcome,
        at,
    })) = original
    else {
        panic!("closed advanced control returns the whole original notification");
    };
    let original_at = conversion_entered.expect("actual completion decision timestamp");
    assert!(extra.is_none());
    assert_eq!(retained, relationship);
    assert_eq!(outcome, Ok(behavior_actors::Exit::Normal));
    assert_eq!(at, original_at);
    drop((
        authority,
        retained,
        at,
        mailbox_owner,
        mailbox_ref,
        terminal_receiver,
    ));

    // Standard lifetime: real typed Shutdown retires the actor after its
    // target completion decision, before its notification can be admitted.
    let interface = ActorInterface::new(
        (),
        ApplicationAddresses::new(),
        crate::MailboxCapacity::default(),
    );
    let target = interface
        .external::<ObservationProtocol>()
        .expect("actual standard target");
    let request = ObserveEstablished::new(ObservationId(71), target.recipient());
    let root = StopOnShutdown::new(HeldMonitor(EstablishedTerminationMonitor::established(
        SourceActor,
        request,
        stop_source_after_terminal,
    )));
    let (_publisher, termination) = observe::pair();
    let (_cancel, cancellation) = oneshot::channel();
    let (reports, report_received) = oneshot::channel();
    let (published, publication) = oneshot::channel();
    let environment = LocalEnvironment::<Root, _, StandardIngress>::prepare(
        MailAddr(173),
        ActorSpace::new(),
        Config::new(2),
        termination,
        cancellation,
        move |control, timers, observations| {
            ActionInterpreter::new(ApplicationCapabilities::<Root, ()>::new_with_bindings(
                ApplicationCapabilityInputs {
                    address: MailAddr(173),
                    actor_spaces: Arc::new(()),
                    allocations: ApplicationAddresses::new(),
                    mailbox_capacity: MailboxCapacity::default(),
                    control,
                    timers,
                    observations,
                    terminal_reports: LocalTerminalReports::new(reports),
                },
                NoChildBindings,
            ))
        },
    );
    let shutdown = environment.control();
    let environment = environment.publish_with(move |actor| match published.send(actor) {
        Ok(()) | Err(_) => {}
    });
    let joined = tokio::spawn(Driver::new(root, environment).run());
    let actor = publication.await.expect("actual standard root publication");
    // Started was synchronously queued by the initialization request before
    // publication. Same control FIFO puts that genuine grant before Shutdown.
    let (entered, decision) = oneshot::channel();
    let (continue_conversion, permission) = mpsc::sync_channel(1);
    *COMPLETION_CONVERSION.lock().unwrap() = Some((entered, permission));
    drop(target);
    let conversion_entered = decision.await;
    let admitted = shutdown.send(EventLayer::Owned(ShutdownRequested));
    let driver_retirement = joined.await;
    // Local retirement transferred task ownership without joining this gate.
    let released = continue_conversion.send(());
    let driver_retirement = driver_retirement.expect("real standard Driver joined");
    let driver_retirement = match driver_retirement {
        Ok(retirement) => retirement,
        Err(driver) => {
            drop(driver);
            panic!("original actor must complete its Driver retirement");
        }
    };
    let outcome: LocalOutcome<Root, ()> = driver_retirement.into();
    let ActorExecutionOutcome::Completed {
        behavior,
        residual,
        additional_failures: retirement_additional_failures,
        retirement_panics,
        completion,
    } = outcome
    else {
        panic!("real standard shutdown returns its completed outcome");
    };
    let residual = residual.settle_activation_tasks().await;
    // Every gate, task and source owner settled before custody assertions.
    assert!(admitted.is_ok());
    assert!(released.is_ok());
    let LocalResidual::Retired {
        interpretation: retirement_interpretation,
        source: retirement_source,
        settlements,
        received_interpretation: retirement_received_interpretation,
        received_source: retirement_received_source,
        source_index: retirement_source_index,
        acquired_ingress: retirement_acquired_ingress,
        resources:
            RetirementResources {
                ingress:
                    Drained {
                        control,
                        high,
                        normal,
                    },
                terminal_report: retirement_terminal_report,
                retirement_failures: retirement_native_failures,
                capability_failures,
                unread_owner_cancellation,
                ..
            },
    } = residual
    else {
        panic!("real completed actor retirement owns returned notification");
    };
    assert!(retirement_interpretation.is_none());
    assert!(retirement_source.is_none());
    assert!(retirement_received_interpretation.is_none());
    assert!(retirement_received_source.is_none());
    assert!(retirement_source_index.is_none());
    assert!(retirement_acquired_ingress.is_none());
    assert!(retirement_terminal_report.is_none());
    assert!(retirement_native_failures.is_empty());
    assert!(retirement_additional_failures.is_empty());
    assert!(retirement_panics.is_empty());

    assert!(matches!(completion, Completion::Stopped));
    assert_eq!(settlements.len(), 1);
    for settlement in settlements {
        assert_eq!(settlement.sends.owned, NoSends);
        assert_eq!(settlement.sends.inner.owned.len(), 0);
        assert_eq!(settlement.sends.inner.inner.len(), 0);
        assert_eq!(settlement.creations.len(), 0);
        assert!(matches!(settlement.become_, Step::Stop(_)));
    }
    assert_eq!(high.len(), 0);
    assert_eq!(normal.len(), 0);
    assert_eq!(capability_failures.len(), 0);
    assert!(unread_owner_cancellation.is_none());
    assert_eq!(control.len(), 1);
    let mut control = control.into_iter();
    let retained = control.next();
    let extra = control.next();
    let Some(EventLayer::Inner(HeldMonitorEvent(EventLayer::Owned(
        EstablishedObservation::Stopped {
            relationship,
            outcome,
            at,
        },
    )))) = retained
    else {
        panic!("the completed product preserves whole original Stopped");
    };
    let HeldMonitor(mut monitor) = behavior.into_inner();
    let cancellation = monitor
        .take_cancellation()
        .expect("genuine Started grant reached the actor before shutdown");
    let original_at = conversion_entered.expect("actual original acquired timestamp");
    assert!(extra.is_none());
    assert_eq!(cancellation.relationship(), &relationship);
    assert_eq!(outcome, Ok(behavior_actors::Exit::Normal));
    assert_eq!(at, original_at);
    let (source, observation) = monitor.into_parts();
    drop((
        source,
        observation,
        cancellation,
        relationship,
        actor,
        shutdown,
        report_received,
    ));
}

#[test]
fn application_timer_deadlines_and_elapsed_events_cross_both_ports() {
    let Mailbox {
        control,
        owner: mailbox_owner,
        actor_ref: mailbox_ref,
        consumer: receiver,
    } = mailbox_channel::<SourceControlEvent, User<MailAddr, Never>>(Config::new(1));
    let (terminal_sender, terminal_receiver) = oneshot::channel();
    let inputs = ApplicationCapabilityInputs::<SourceActor, ()> {
        address: MailAddr::APPLICATION_ROOT,
        actor_spaces: Arc::new(()),
        allocations: ApplicationAddresses::new(),
        mailbox_capacity: MailboxCapacity::default(),
        control,
        timers: LocalTimers::new(),
        observations: TerminationObservations::new(),
        terminal_reports: LocalTerminalReports::new(terminal_sender),
    };
    let mut capabilities =
        ApplicationCapabilities::<SourceActor, ()>::new_with_bindings(inputs, NoChildBindings);
    let first_deadline = Instant::now() + Duration::from_secs(1);
    let first_id = TimerId(7);
    let first_generation = TimerGeneration(2);
    capabilities
        .timers
        .schedule_at::<Here>(ScheduleAt::new(first_id, first_generation, first_deadline))
        .expect("the first timer is scheduled");
    assert_eq!(
        RetireCapabilities::next_deadline(&mut capabilities),
        Some(first_deadline)
    );
    let first_elapsed = RetireCapabilities::pop_due(&mut capabilities, first_deadline);
    assert!(matches!(
        first_elapsed,
        Some(SourceControlEvent::Timer(TimerElapsed { id, generation }))
            if id == first_id && generation == first_generation
    ));

    let second_deadline = first_deadline + Duration::from_secs(1);
    let second_id = TimerId(8);
    let second_generation = TimerGeneration(3);
    capabilities
        .timers
        .schedule_at::<Here>(ScheduleAt::new(
            second_id,
            second_generation,
            second_deadline,
        ))
        .expect("the second timer is scheduled");
    let mut interpreter = ActionInterpreter::new(capabilities);
    assert_eq!(
        <ActionInterpreter<_> as CommitActions<SourceActor>>::next_deadline(&mut interpreter),
        Some(second_deadline)
    );
    let second_elapsed = <ActionInterpreter<_> as CommitActions<SourceActor>>::pop_due(
        &mut interpreter,
        second_deadline,
    );
    assert!(matches!(
        second_elapsed,
        Some(SourceControlEvent::Timer(TimerElapsed { id, generation }))
            if id == second_id && generation == second_generation
    ));
    drop(mailbox_owner);
    drop(mailbox_ref);
    drop(receiver);
    drop(terminal_receiver);
}

#[test]
fn local_application_interprets_exact_worker_assignment() {
    type WorkerProtocol = MessageProtocol<crate::MailAddr, Assignment<u64>>;

    fn require<Capabilities>()
    where
        Capabilities:
            InterpretItem<AssignWorker<WorkerProtocol, u64>, <Worker as Behavior>::Event, Here>,
    {
    }

    require::<ApplicationCapabilities<Worker, (), super::NoParent, NoChildBindings>>();
}

#[test]
fn local_application_interprets_complete_customer_delivery() {
    type CustomerProtocol = MessageProtocol<crate::MailAddr, u64>;
    type Spaces = ActorSpace<CustomerProtocol>;

    fn require<Capabilities>()
    where
        Capabilities:
            InterpretItem<CustomerDelivery<CustomerProtocol>, <Worker as Behavior>::Event, Here>,
    {
    }

    require::<ApplicationCapabilities<Worker, Spaces, super::NoParent, NoChildBindings>>();
}

#[test]
fn local_application_interprets_routed_and_terminal_diagnostics() {
    type DiagnosticProtocol = MessageProtocol<crate::MailAddr, u64>;
    type Spaces = ActorSpace<DiagnosticProtocol>;

    fn require<Capabilities>()
    where
        Capabilities: InterpretItem<
                DiagnosticAction<Recipient<DiagnosticProtocol>, u64>,
                <Worker as Behavior>::Event,
                Here,
            > + InterpretItem<
                DiagnosticAction<EstablishedRecipient<DiagnosticProtocol>, u64>,
                <Worker as Behavior>::Event,
                Here,
            > + InterpretItem<DiagnosticAction<Infallible, u64>, <Worker as Behavior>::Event, Here>,
    {
    }

    require::<ApplicationCapabilities<Worker, Spaces, super::NoParent, NoChildBindings>>();
}

#[test]
fn local_application_interprets_exact_worker_initialization() {
    type Proxy = StableProxy<Worker, ImmediateStartup>;

    fn require<Capabilities>()
    where
        Capabilities: InterpretItem<
                InitializeWorker<Worker, ImmediateStartup>,
                <Proxy as Behavior>::Event,
                Here,
            >,
    {
    }

    require::<ApplicationCapabilities<Proxy, (), super::NoParent, NoChildBindings>>();
}

#[test]
fn local_application_interprets_exact_worker_activation() {
    fn require<Capabilities>()
    where
        Capabilities:
            InterpretItem<StartWorker<Worker, ImmediateStartup>, <Proxy as Behavior>::Event, Here>,
    {
    }

    require::<ApplicationCapabilities<Proxy, (), super::NoParent, NoChildBindings>>();
}

#[test]
fn local_application_interprets_exact_proxy_operation() {
    fn require<Capabilities>()
    where
        Capabilities: InterpretItem<
                ProxyOperation<Here, Worker, ImmediateStartup>,
                <ProxyParent as Behavior>::Event,
                Here,
            >,
    {
    }

    require::<
        ApplicationCapabilities<
            ProxyParent,
            (),
            super::NoParent,
            ChildBinding<behavior::ChildHead, Proxy, NoChildBindings>,
        >,
    >();
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete deterministic controller, joined cleanup, and whole typed custody oracles together."
)]
async fn foreign_observer_grant_cannot_cancel_same_id_and_shared_target_consumers_remain_independent()
 {
    let interface = ActorInterface::new(
        (),
        ApplicationAddresses::new(),
        crate::MailboxCapacity::default(),
    );
    let target = interface
        .external::<ObservationProtocol>()
        .expect("one exact shared target");
    let mut observers = Vec::new();
    for address in [MailAddr(171), MailAddr(173)] {
        let Mailbox {
            control,
            owner,
            actor_ref: mailbox,
            consumer: receiver,
        } = mailbox_channel::<SourceControlEvent, User<MailAddr, Never>>(Config::new(2));
        let (reports, report_received) = oneshot::channel();
        let mut capabilities = ApplicationCapabilities::<SourceActor, ()>::new_with_bindings(
            ApplicationCapabilityInputs {
                address,
                actor_spaces: Arc::new(()),
                allocations: ApplicationAddresses::new(),
                mailbox_capacity: MailboxCapacity::default(),
                control,
                timers: LocalTimers::new(),
                observations: TerminationObservations::new(),
                terminal_reports: LocalTerminalReports::new(reports),
            },
            NoChildBindings,
        );
        let endpoint = target.recipient().interpret(&mut ExtractLocalEndpoint);
        let request = ObserveEstablished::new(ObservationId(171), target.recipient());
        EstablishedObservationInterpreter::<_, Here>::new(&mut capabilities)
            .observe(request, endpoint);
        observers.push((capabilities, owner, mailbox, receiver, report_received));
    }
    let mut observers = observers.into_iter();
    let (mut first, first_owner, first_mailbox, mut first_receiver, first_reports) =
        observers.next().expect("first real owning interpreter");
    let (mut second, second_owner, second_mailbox, mut second_receiver, second_reports) =
        observers.next().expect("second real owning interpreter");
    let extra = observers.next();
    assert!(extra.is_none());
    let Some(Received::Control(SourceControlEvent::Observation(EstablishedObservation::Started {
        authority: first_authority,
    }))) = first_receiver.recv().await
    else {
        panic!("first committed grant");
    };
    let Some(Received::Control(SourceControlEvent::Observation(EstablishedObservation::Started {
        authority: second_authority,
    }))) = second_receiver.recv().await
    else {
        panic!("second committed grant");
    };
    let first_relationship = first_authority.relationship().clone();
    let second_relationship = second_authority.relationship().clone();
    EstablishedObservationInterpreter::<_, Here>::new(&mut second)
        .cancel(CancelObservation::new(first_authority));
    let foreign_response = second_receiver.recv().await;
    let (returned_rejection, unexpected_foreign) = match foreign_response {
        Some(Received::Control(SourceControlEvent::Observation(
            EstablishedObservation::CancelRejected {
                request: returned,
                reason,
            },
        ))) => {
            let returned_relationship = returned.relationship().clone();
            EstablishedObservationInterpreter::<_, Here>::new(&mut first).cancel(returned);
            (Some((returned_relationship, reason)), None)
        }
        report => (None, report),
    };
    drop(target);
    // Await the existing task owners while the live membership owner can
    // complete. In a numeric-only mutant either task may already have
    // been cancelled; both sets still settle without waiting for a report
    // that the mutant suppresses. No new observation task is introduced.
    let first_tasks = first
        .activation_tasks
        .replace(ActivationTasks::new())
        .expect("original activation tasks remain installed");
    let second_tasks = second
        .activation_tasks
        .replace(ActivationTasks::new())
        .expect("original activation tasks remain installed");
    let (first_returned, first_failures) = first_tasks.settle().await;
    let (second_returned, second_failures) = second_tasks.settle().await;
    let mut context = Context::from_waker(Waker::noop());
    let first_cancelled = {
        let mut first_event = pin!(first_receiver.recv());
        first_event.as_mut().poll(&mut context)
    };
    let second_stopped = {
        let mut second_event = pin!(second_receiver.recv());
        second_event.as_mut().poll(&mut context)
    };
    let first_retirement = RetireCapabilities::retire(first).await;
    let second_retirement = RetireCapabilities::retire(second).await;
    let (late_first, late_first_failures) = first_retirement.activation_tasks.settle().await;
    let (late_second, late_second_failures) = second_retirement.activation_tasks.settle().await;
    let mut context = Context::from_waker(Waker::noop());
    let first_replay = {
        let mut first_next = pin!(first_receiver.recv());
        first_next.as_mut().poll(&mut context)
    };
    let second_replay = {
        let mut second_next = pin!(second_receiver.recv());
        second_next.as_mut().poll(&mut context)
    };
    // Every source wait is joined before identity, rejection and replay oracles.
    assert_ne!(first_relationship, second_relationship);
    assert!(unexpected_foreign.is_none());
    let Some((returned_relationship, reason)) = returned_rejection else {
        panic!("foreign grant is returned whole");
    };
    assert_eq!(returned_relationship, first_relationship);
    assert_eq!(reason, ObservationRejection::NotObserved);
    let Poll::Ready(Some(Received::Control(SourceControlEvent::Observation(
        EstablishedObservation::Cancelled { relationship },
    )))) = first_cancelled
    else {
        panic!("returned original grant still cancels only its own member");
    };
    assert_eq!(relationship, first_relationship);
    let Poll::Ready(Some(Received::Control(SourceControlEvent::Observation(
        EstablishedObservation::Stopped {
            relationship,
            outcome,
            at,
        },
    )))) = second_stopped
    else {
        panic!("independent observer retains original shared-target completion");
    };
    assert_eq!(relationship, second_relationship);
    assert_eq!(outcome, Ok(behavior_actors::Exit::Normal));
    assert_eq!(first_returned.len(), 0);
    assert_eq!(second_returned.len(), 0);
    assert_eq!(first_failures.len(), 0);
    assert_eq!(second_failures.len(), 0);
    assert_eq!(late_first.len(), 0);
    assert_eq!(late_second.len(), 0);
    assert_eq!(late_first_failures.len(), 0);
    assert_eq!(late_second_failures.len(), 0);
    assert!(first_retirement.terminal_report.is_none());
    assert!(first_retirement.retirement_failures.is_empty());
    assert!(second_retirement.terminal_report.is_none());
    assert!(second_retirement.retirement_failures.is_empty());
    assert!(first_replay.is_pending());
    assert!(second_replay.is_pending());
    drop((
        second_authority,
        at,
        first_owner,
        first_mailbox,
        first_receiver,
        first_reports,
        second_owner,
        second_mailbox,
        second_receiver,
        second_reports,
    ));
}

type TerminalReply = MessageProtocol<MailAddr, EstablishedObservation<ObservationProtocol>>;

struct TerminalPublisher {
    values: Vec<u64>,
    reply_to: EstablishedRecipient<TerminalReply>,
}

impl BehaviorBase for TerminalPublisher {
    type Base = Self;
    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for TerminalPublisher {
    type Protocol = MessageProtocol<MailAddr, ()>;
    type Event = User<MailAddr, ()>;
    type Sends = Vec<EstablishedDelivery<TerminalReply>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

fn publish_terminal(
    actor: &mut TerminalPublisher,
    report: EstablishedObservation<ObservationProtocol>,
) -> Actions<MailAddr, Never, Vec<EstablishedDelivery<TerminalReply>>, NoBirths> {
    Actions::new(
        vec![EstablishedDelivery::new(actor.reply_to.clone(), report)],
        Creations::empty(),
        Step::Continue,
    )
}

fn publish_terminal_inside_shutdown(
    actor: &mut StopOnShutdown<TerminalPublisher>,
    report: EstablishedObservation<ObservationProtocol>,
) -> Actions<MailAddr, Never, SendLayer<NoSends, Vec<EstablishedDelivery<TerminalReply>>>, NoBirths>
{
    Actions::new(
        SendLayer::new(
            NoSends,
            vec![EstablishedDelivery::new(
                actor.base().reply_to.clone(),
                report,
            )],
        ),
        Creations::empty(),
        Step::Continue,
    )
}

enum CompletionReportArrival {
    TerminalFirst,
    RejectionFirst,
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete deterministic controller, joined cleanup, and whole typed custody oracles together."
)]
async fn outer_shutdown_driver_retirement_returns_whole_rejected_cancel_in_both_report_orders() {
    type Root =
        StopOnShutdown<EstablishedTerminationMonitor<TerminalPublisher, ObservationProtocol>>;
    for arrival in [
        CompletionReportArrival::TerminalFirst,
        CompletionReportArrival::RejectionFirst,
    ] {
        let interface = ActorInterface::new(
            (),
            ApplicationAddresses::new(),
            crate::MailboxCapacity::default(),
        );
        let target = interface
            .external::<ObservationProtocol>()
            .expect("actual observed target");
        let mut reply = interface
            .external::<TerminalReply>()
            .expect("actual terminal reply endpoint");
        let original_reply = reply.recipient();
        let original_reply_address = original_reply
            .clone()
            .interpret(&mut ExtractLocalEndpoint)
            .address();
        let values = vec![151, 157];
        let allocation = values.as_ptr() as usize;
        let publisher = TerminalPublisher {
            values,
            reply_to: original_reply.clone(),
        };
        let request = ObserveEstablished::new(ObservationId(151), target.recipient());
        let mut monitor =
            EstablishedTerminationMonitor::established(publisher, request, publish_terminal);
        let initial = behavior::initialize(&mut monitor).expect("pure complete initial actions");
        assert_eq!(initial.sends.owned.len(), 1);
        assert_eq!(initial.sends.inner.len(), 0);
        assert_eq!(initial.creates.len(), 0);
        assert_eq!(initial.become_, Step::Continue);
        let mut requests = initial.sends.owned.into_iter();
        let original = requests.next().expect("whole original request");
        let extra = requests.next();
        assert!(extra.is_none());
        let endpoint = target.recipient().interpret(&mut ExtractLocalEndpoint);
        let Mailbox {
            control,
            owner,
            actor_ref: mailbox,
            consumer: mut receiver,
        } = mailbox_channel::<SourceControlEvent, User<MailAddr, Never>>(Config::new(2));
        let (reports, report_received) = oneshot::channel();
        let mut source = ApplicationCapabilities::<SourceActor, ()>::new_with_bindings(
            ApplicationCapabilityInputs {
                address: MailAddr(151),
                actor_spaces: Arc::new(()),
                allocations: ApplicationAddresses::new(),
                mailbox_capacity: MailboxCapacity::default(),
                control,
                timers: LocalTimers::new(),
                observations: TerminationObservations::new(),
                terminal_reports: LocalTerminalReports::new(reports),
            },
            NoChildBindings,
        );
        EstablishedObservationInterpreter::<_, Here>::new(&mut source).observe(original, endpoint);
        let Some(Received::Control(SourceControlEvent::Observation(started))) =
            receiver.recv().await
        else {
            panic!("actual committed Started");
        };
        let actions =
            behavior::delegate_transition(&mut monitor, EventLayer::Owned(started)).unwrap();
        assert_eq!(actions.sends.owned.len(), 0);

        assert_eq!(actions.sends.inner.len(), 0);
        assert_eq!(actions.creates.len(), 0);
        assert_eq!(actions.become_, Step::Continue);
        let cancellation = monitor
            .take_cancellation()
            .expect("one affine original grant");
        let relationship = cancellation.relationship().clone();
        drop(target);
        let Some(Received::Control(SourceControlEvent::Observation(stopped))) =
            receiver.recv().await
        else {
            panic!("actual completion wins");
        };
        let EstablishedObservation::Stopped { at, .. } = &stopped else {
            panic!("complete original terminal report");
        };
        let original_at = *at;
        EstablishedObservationInterpreter::<_, Here>::new(&mut source).cancel(cancellation);
        let Some(Received::Control(SourceControlEvent::Observation(rejected))) =
            receiver.recv().await
        else {
            panic!("whole actual rejected cancellation");
        };
        let ordered = match arrival {
            CompletionReportArrival::TerminalFirst => [stopped, rejected],
            CompletionReportArrival::RejectionFirst => [rejected, stopped],
        };
        let mut rejected_reports = Vec::new();
        for report in ordered {
            let actions =
                match behavior::delegate_transition(&mut monitor, EventLayer::Owned(report)) {
                    Ok(actions) => actions,
                    Err(error) => {
                        rejected_reports.push(error);
                        continue;
                    }
                };
            assert_eq!(actions.sends.owned.len(), 0);

            assert_eq!(actions.creates.len(), 0);
            assert_eq!(actions.become_, Step::Continue);
            for delivery in actions.sends.inner {
                let mut delivery = Some(delivery);
                let mut settlement = None;
                <ApplicationCapabilities<SourceActor, ()> as InterpretItem<
                    EstablishedDelivery<TerminalReply>,
                    SourceControlEvent,
                    Here,
                >>::interpret_item(&mut source, &mut delivery, &mut settlement)
                .await;
                assert!(delivery.is_none());
                assert!(matches!(
                    settlement,
                    Some(behavior::ItemSettlement::Accepted(()))
                ));
            }
        }
        let source_retirement = RetireCapabilities::retire(source).await;
        let (returned_source, source_failures) = source_retirement.activation_tasks.settle().await;
        assert_eq!(returned_source.len(), 0);
        assert_eq!(source_failures.len(), 0);
        assert!(source_retirement.terminal_report.is_none());
        assert!(source_retirement.retirement_failures.is_empty());
        drop((owner, mailbox, receiver, report_received));
        let (root_publication, termination) = observe::pair();
        let (_cancel, cancellation) = oneshot::channel();
        let (reports, report_received) = oneshot::channel();
        let (actor_notice, publication) = oneshot::channel();
        let environment = LocalEnvironment::<Root, _, StandardIngress>::prepare(
            MailAddr(161),
            ActorSpace::new(),
            Config::new(2),
            termination,
            cancellation,
            move |control, timers, observations| {
                ActionInterpreter::new(ApplicationCapabilities::<Root, ()>::new_with_bindings(
                    ApplicationCapabilityInputs {
                        address: MailAddr(161),
                        actor_spaces: Arc::new(()),
                        allocations: ApplicationAddresses::new(),
                        mailbox_capacity: MailboxCapacity::default(),
                        control,
                        timers,
                        observations,
                        terminal_reports: LocalTerminalReports::new(reports),
                    },
                    NoChildBindings,
                ))
            },
        );
        let shutdown = environment.control();
        let environment = environment.publish_with(move |actor| match actor_notice.send(actor) {
            Ok(()) | Err(_) => {}
        });
        let joined = tokio::spawn(Driver::new(StopOnShutdown::new(monitor), environment).run());
        let actor = publication.await.expect("actual root actor_notice");
        let admitted = shutdown.send(EventLayer::Owned(ShutdownRequested));
        let retirement = joined
            .await
            .expect("original wrapped behavior and environment join");
        let retirement = match retirement {
            Ok(retirement) => retirement,
            Err(driver) => {
                drop(driver);
                panic!("original actor must complete its Driver retirement");
            }
        };
        let residual = retirement.residual.settle_activation_tasks().await;
        // This direct Driver has no launch termination-publishing step.
        // Release the original unused publication owner only after joins.
        drop(root_publication);
        let (publisher, target) = retirement.behavior.into_inner().into_parts();
        let delivered = {
            let mut callback_delivery = pin!(reply.receive());
            let mut context = Context::from_waker(Waker::noop());
            callback_delivery.as_mut().poll(&mut context)
        };
        let Poll::Ready(Some(delivered)) = delivered else {
            panic!("original callback delivery is available after every root/source join");
        };
        // Transfer the same whole typed payload through the recipient held
        // by the actual retired Behavior, outside every Behavior fold.
        let original_from = delivered.from;
        let retained_endpoint = publisher
            .reply_to
            .clone()
            .interpret(&mut ExtractLocalEndpoint);
        let retained_reply_address = retained_endpoint.address();
        let retained_delivery = retained_endpoint
            .send_from(original_from, delivered.message)
            .await;
        let delivered = {
            let mut callback_delivery = pin!(reply.receive());
            let mut context = Context::from_waker(Waker::noop());
            callback_delivery.as_mut().poll(&mut context)
        };
        drop(reply);
        // Source tasks and the root have already joined. A missing reply
        // is a finite Pending observation, never a hanging receive.
        // All operation/task/root cleanup precedes every final custody oracle.
        assert!(admitted.is_ok());
        for error in &rejected_reports {
            let TerminationMonitorError::UnexpectedReport { report, .. } = error else {
                panic!(
                    "the original rejection suppresses the terminal callback, not an inner fold"
                );
            };
            let EstablishedObservation::Stopped {
                relationship: original,
                outcome,
                at,
            } = report
            else {
                panic!(
                    "the original source Stopped remains whole even when its reaction is suppressed"
                );
            };
            assert_eq!(original, &relationship);
            assert_eq!(*outcome, Ok(behavior_actors::Exit::Normal));
            assert_eq!(*at, original_at);
        }
        assert_eq!(rejected_reports.len(), 0);
        assert!(matches!(retirement.disposition, Ok(Completion::Stopped)));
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
            panic!("whole local retirement");
        };
        assert!(retirement_interpretation.is_none());
        assert!(retirement_source.is_none());
        assert!(retirement_received_interpretation.is_none());
        assert!(retirement_received_source.is_none());
        assert!(retirement_source_index.is_none());
        assert!(retirement_acquired_ingress.is_none());
        assert!(retirement_terminal_report.is_none());
        assert!(retirement_native_failures.is_empty());

        let (remaining_controls, remaining_failures) = activation_tasks.settle().await;
        assert_eq!(settlements.len(), 1);
        for settlement in settlements {
            assert_eq!(settlement.sends.owned, NoSends);
            assert_eq!(settlement.sends.inner.owned.len(), 0);
            assert_eq!(settlement.sends.inner.inner.len(), 0);
            assert_eq!(settlement.creations.len(), 0);
            assert!(matches!(settlement.become_, Step::Stop(_)));
        }
        assert_eq!(ingress.control.len(), 0);
        assert_eq!(ingress.high.len(), 0);
        assert_eq!(ingress.normal.len(), 0);
        assert_eq!(remaining_controls.len(), 0);
        assert_eq!(remaining_failures.len(), 0);
        assert_eq!(capability_failures.len(), 0);
        assert!(unread_owner_cancellation.is_none());

        assert_eq!(publisher.values.as_ptr() as usize, allocation);
        assert_eq!(publisher.values, [151, 157]);
        assert_eq!(retained_reply_address, original_reply_address);
        assert!(retained_delivery.is_ok());
        let Ok((original, reason)) = target.into_rejected_cancel() else {
            panic!("actual retired target returns the original affine grant");
        };
        assert_eq!(original.relationship(), &relationship);
        assert_eq!(original.id(), ObservationId(151));
        assert_eq!(reason, ObservationRejection::NotObserved);
        let Poll::Ready(Some(delivered)) = delivered else {
            panic!("one complete actual terminal reply remains available after joins");
        };
        assert_eq!(delivered.from, MailAddr(151));
        assert_eq!(delivered.from, original_from);
        let EstablishedObservation::Stopped {
            relationship: delivered_relationship,
            outcome,
            at,
        } = delivered.message
        else {
            panic!("whole original terminal payload");
        };
        assert_eq!(delivered_relationship, relationship);
        assert_eq!(outcome, Ok(behavior_actors::Exit::Normal));
        assert_eq!(at, original_at);
        drop((original, actor, shutdown, publisher, report_received));
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete deterministic controller, joined cleanup, and whole typed custody oracles together."
)]
async fn inner_shutdown_driver_retirement_returns_whole_rejected_cancel_in_both_report_orders() {
    type Root =
        EstablishedTerminationMonitor<StopOnShutdown<TerminalPublisher>, ObservationProtocol>;
    for arrival in [
        CompletionReportArrival::TerminalFirst,
        CompletionReportArrival::RejectionFirst,
    ] {
        let interface = ActorInterface::new(
            (),
            ApplicationAddresses::new(),
            crate::MailboxCapacity::default(),
        );
        let target = interface
            .external::<ObservationProtocol>()
            .expect("actual observed target");
        let mut reply = interface
            .external::<TerminalReply>()
            .expect("actual terminal reply endpoint");
        let original_reply = reply.recipient();
        let original_reply_address = original_reply
            .clone()
            .interpret(&mut ExtractLocalEndpoint)
            .address();
        let values = vec![151, 157];
        let allocation = values.as_ptr() as usize;
        let publisher = TerminalPublisher {
            values,
            reply_to: original_reply.clone(),
        };
        let request = ObserveEstablished::new(ObservationId(151), target.recipient());
        let mut monitor = EstablishedTerminationMonitor::established(
            StopOnShutdown::new(publisher),
            request,
            publish_terminal_inside_shutdown,
        );
        let initial = behavior::initialize(&mut monitor).expect("pure complete initial actions");
        assert_eq!(initial.sends.owned.len(), 1);
        assert_eq!(initial.sends.inner.owned, NoSends);
        assert_eq!(initial.sends.inner.inner.len(), 0);
        assert_eq!(initial.creates.len(), 0);
        assert_eq!(initial.become_, Step::Continue);
        let mut requests = initial.sends.owned.into_iter();
        let original = requests.next().expect("whole original request");
        let extra = requests.next();
        assert!(extra.is_none());
        let endpoint = target.recipient().interpret(&mut ExtractLocalEndpoint);
        let Mailbox {
            control,
            owner,
            actor_ref: mailbox,
            consumer: mut receiver,
        } = mailbox_channel::<SourceControlEvent, User<MailAddr, Never>>(Config::new(2));
        let (reports, report_received) = oneshot::channel();
        let mut source = ApplicationCapabilities::<SourceActor, ()>::new_with_bindings(
            ApplicationCapabilityInputs {
                address: MailAddr(151),
                actor_spaces: Arc::new(()),
                allocations: ApplicationAddresses::new(),
                mailbox_capacity: MailboxCapacity::default(),
                control,
                timers: LocalTimers::new(),
                observations: TerminationObservations::new(),
                terminal_reports: LocalTerminalReports::new(reports),
            },
            NoChildBindings,
        );
        EstablishedObservationInterpreter::<_, Here>::new(&mut source).observe(original, endpoint);
        let Some(Received::Control(SourceControlEvent::Observation(started))) =
            receiver.recv().await
        else {
            panic!("actual committed Started");
        };
        let actions =
            behavior::delegate_transition(&mut monitor, EventLayer::Owned(started)).unwrap();
        assert_eq!(actions.sends.owned.len(), 0);
        assert_eq!(actions.sends.inner.owned, NoSends);
        assert_eq!(actions.sends.inner.inner.len(), 0);
        assert_eq!(actions.creates.len(), 0);
        assert_eq!(actions.become_, Step::Continue);
        let cancellation = monitor
            .take_cancellation()
            .expect("one affine original grant");
        let relationship = cancellation.relationship().clone();
        drop(target);
        let Some(Received::Control(SourceControlEvent::Observation(stopped))) =
            receiver.recv().await
        else {
            panic!("actual completion wins");
        };
        let EstablishedObservation::Stopped { at, .. } = &stopped else {
            panic!("complete original terminal report");
        };
        let original_at = *at;
        EstablishedObservationInterpreter::<_, Here>::new(&mut source).cancel(cancellation);
        let Some(Received::Control(SourceControlEvent::Observation(rejected))) =
            receiver.recv().await
        else {
            panic!("whole actual rejected cancellation");
        };
        let ordered = match arrival {
            CompletionReportArrival::TerminalFirst => [stopped, rejected],
            CompletionReportArrival::RejectionFirst => [rejected, stopped],
        };
        let mut rejected_reports = Vec::new();
        for report in ordered {
            let actions =
                match behavior::delegate_transition(&mut monitor, EventLayer::Owned(report)) {
                    Ok(actions) => actions,
                    Err(error) => {
                        rejected_reports.push(error);
                        continue;
                    }
                };
            assert_eq!(actions.sends.owned.len(), 0);
            assert_eq!(actions.sends.inner.owned, NoSends);
            assert_eq!(actions.creates.len(), 0);
            assert_eq!(actions.become_, Step::Continue);
            for delivery in actions.sends.inner.inner {
                let mut delivery = Some(delivery);
                let mut settlement = None;
                <ApplicationCapabilities<SourceActor, ()> as InterpretItem<
                    EstablishedDelivery<TerminalReply>,
                    SourceControlEvent,
                    Here,
                >>::interpret_item(&mut source, &mut delivery, &mut settlement)
                .await;
                assert!(delivery.is_none());
                assert!(matches!(
                    settlement,
                    Some(behavior::ItemSettlement::Accepted(()))
                ));
            }
        }
        let source_retirement = RetireCapabilities::retire(source).await;
        let (returned_source, source_failures) = source_retirement.activation_tasks.settle().await;
        assert_eq!(returned_source.len(), 0);
        assert_eq!(source_failures.len(), 0);
        assert!(source_retirement.terminal_report.is_none());
        assert!(source_retirement.retirement_failures.is_empty());
        drop((owner, mailbox, receiver, report_received));
        let (root_publication, termination) = observe::pair();
        let (_cancel, cancellation) = oneshot::channel();
        let (reports, report_received) = oneshot::channel();
        let (actor_notice, publication) = oneshot::channel();
        let environment = LocalEnvironment::<Root, _, StandardIngress>::prepare(
            MailAddr(161),
            ActorSpace::new(),
            Config::new(2),
            termination,
            cancellation,
            move |control, timers, observations| {
                ActionInterpreter::new(ApplicationCapabilities::<Root, ()>::new_with_bindings(
                    ApplicationCapabilityInputs {
                        address: MailAddr(161),
                        actor_spaces: Arc::new(()),
                        allocations: ApplicationAddresses::new(),
                        mailbox_capacity: MailboxCapacity::default(),
                        control,
                        timers,
                        observations,
                        terminal_reports: LocalTerminalReports::new(reports),
                    },
                    NoChildBindings,
                ))
            },
        );
        let shutdown = environment.control();
        let environment = environment.publish_with(move |actor| match actor_notice.send(actor) {
            Ok(()) | Err(_) => {}
        });
        let joined = tokio::spawn(Driver::new(monitor, environment).run());
        let actor = publication.await.expect("actual root actor_notice");
        let admitted = shutdown.send(EventLayer::Inner(EventLayer::Owned(ShutdownRequested)));
        let retirement = joined
            .await
            .expect("original wrapped behavior and environment join");
        let retirement = match retirement {
            Ok(retirement) => retirement,
            Err(driver) => {
                drop(driver);
                panic!("original actor must complete its Driver retirement");
            }
        };
        let residual = retirement.residual.settle_activation_tasks().await;
        // This direct Driver has no launch termination-publishing step.
        // Release the original unused publication owner only after joins.
        drop(root_publication);
        let (shutdown_behavior, target) = retirement.behavior.into_parts();
        let publisher = shutdown_behavior.into_inner();
        let delivered = {
            let mut callback_delivery = pin!(reply.receive());
            let mut context = Context::from_waker(Waker::noop());
            callback_delivery.as_mut().poll(&mut context)
        };
        let Poll::Ready(Some(delivered)) = delivered else {
            panic!("original callback delivery is available after every root/source join");
        };
        // Transfer the same whole typed payload through the recipient held
        // by the actual retired Behavior, outside every Behavior fold.
        let original_from = delivered.from;
        let retained_endpoint = publisher
            .reply_to
            .clone()
            .interpret(&mut ExtractLocalEndpoint);
        let retained_reply_address = retained_endpoint.address();
        let retained_delivery = retained_endpoint
            .send_from(original_from, delivered.message)
            .await;
        let delivered = {
            let mut callback_delivery = pin!(reply.receive());
            let mut context = Context::from_waker(Waker::noop());
            callback_delivery.as_mut().poll(&mut context)
        };
        drop(reply);
        // Source tasks and the root have already joined. A missing reply
        // is a finite Pending observation, never a hanging receive.
        // All operation/task/root cleanup precedes every final custody oracle.
        assert!(admitted.is_ok());
        for error in &rejected_reports {
            let TerminationMonitorError::UnexpectedReport { report, .. } = error else {
                panic!(
                    "the original rejection suppresses the terminal callback, not an inner fold"
                );
            };
            let EstablishedObservation::Stopped {
                relationship: original,
                outcome,
                at,
            } = report
            else {
                panic!(
                    "the original source Stopped remains whole even when its reaction is suppressed"
                );
            };
            assert_eq!(original, &relationship);
            assert_eq!(*outcome, Ok(behavior_actors::Exit::Normal));
            assert_eq!(*at, original_at);
        }
        assert_eq!(rejected_reports.len(), 0);
        assert!(matches!(retirement.disposition, Ok(Completion::Stopped)));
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
            panic!("whole local retirement");
        };
        assert!(retirement_interpretation.is_none());
        assert!(retirement_source.is_none());
        assert!(retirement_received_interpretation.is_none());
        assert!(retirement_received_source.is_none());
        assert!(retirement_source_index.is_none());
        assert!(retirement_acquired_ingress.is_none());
        assert!(retirement_terminal_report.is_none());
        assert!(retirement_native_failures.is_empty());

        let (remaining_controls, remaining_failures) = activation_tasks.settle().await;
        assert_eq!(settlements.len(), 1);
        for settlement in settlements {
            assert_eq!(settlement.sends.owned.len(), 0);
            assert_eq!(settlement.sends.inner.owned, NoSends);
            assert_eq!(settlement.sends.inner.inner.len(), 0);
            assert_eq!(settlement.creations.len(), 0);
            assert!(matches!(settlement.become_, Step::Stop(_)));
        }
        assert_eq!(ingress.control.len(), 0);
        assert_eq!(ingress.high.len(), 0);
        assert_eq!(ingress.normal.len(), 0);
        assert_eq!(remaining_controls.len(), 0);
        assert_eq!(remaining_failures.len(), 0);
        assert_eq!(capability_failures.len(), 0);
        assert!(unread_owner_cancellation.is_none());

        assert_eq!(publisher.values.as_ptr() as usize, allocation);
        assert_eq!(publisher.values, [151, 157]);
        assert_eq!(retained_reply_address, original_reply_address);
        assert!(retained_delivery.is_ok());
        let Ok((original, reason)) = target.into_rejected_cancel() else {
            panic!("actual retired target returns the original affine grant");
        };
        assert_eq!(original.relationship(), &relationship);
        assert_eq!(original.id(), ObservationId(151));
        assert_eq!(reason, ObservationRejection::NotObserved);
        let Poll::Ready(Some(delivered)) = delivered else {
            panic!("one complete actual terminal reply remains available after joins");
        };
        assert_eq!(delivered.from, MailAddr(151));
        assert_eq!(delivered.from, original_from);
        let EstablishedObservation::Stopped {
            relationship: delivered_relationship,
            outcome,
            at,
        } = delivered.message
        else {
            panic!("whole original terminal payload");
        };
        assert_eq!(delivered_relationship, relationship);
        assert_eq!(outcome, Ok(behavior_actors::Exit::Normal));
        assert_eq!(at, original_at);
        drop((original, actor, shutdown, publisher, report_received));
    }
}
