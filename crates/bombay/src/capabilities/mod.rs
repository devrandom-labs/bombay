pub use creation::{EstablishNativeChild, NativeChild, PendingChild};
pub(crate) mod children;
mod creation;
mod delivery;
mod ended_children;
pub(crate) mod interpreters;
pub(crate) mod observation;
mod reports;
pub(crate) mod timers;

use crate::address::{ApplicationAddresses, MailAddr};
use crate::capabilities::children::{EndedCustody, NoChildBindings, RetireChildTasks};
use crate::local::execution::{ActivationTasks, PipeRefusal};
use crate::local::ingress::ResidentActivity;
use crate::local::mailbox::MailboxCapacity;
use crate::local::observation::TerminationObservations;
use crate::local::reports::LocalTerminalReports;
use crate::local::settlement::{
    ActionSettlementOf, CapabilityRetirement, CommitActions, InterpretedActionSettlement,
    admit_continuation, release_refused_sends,
};
use crate::local::timers::LocalTimers;
use crate::termination::{
    ActorFailureAssessment, ActorRetirementReport, RetirementAssessment, TerminalReportDisposition,
};
use behavior::{
    ActionSettlements, Behavior, BehaviorAddr, BehaviorMessage, BehaviorSettlements,
    ClassifySettlement, CreationSettlements, InjectEvent, InterpretCreations, InterpretSends,
    InterpretationProgress, Never, Protocol, SendSettlements, SettlementStatus, SourceProgress,
    SourceSettlementCustody, Step,
};
use behavior_actors::ObservationId;
use bombay_engine::ActionsOf;
use communication::{ControlClosed, ControlSender};

use crate::observe::Observation;
use core::future::Future;
use core::mem;
use core::num::NonZeroUsize;
use interpreters::InterpreterStartup;
use observation::ObservationRegistration;
use reports::TerminalReportTransaction;
use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;
use tokio::task::{JoinError, coop};

#[cfg(test)]
impl<C, N, Bindings> ApplicationCapabilities<C, N, NoParent, Bindings>
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
{
    pub(crate) fn new_with_bindings(
        inputs: ApplicationCapabilityInputs<C, N>,
        child_bindings: Bindings,
    ) -> Self {
        Self::new_with_services(inputs, child_bindings, ())
    }
}

impl<C, N, Bindings, Services> ApplicationCapabilities<C, N, NoParent, Bindings, Services>
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
{
    fn new_with_services(
        inputs: ApplicationCapabilityInputs<C, N>,
        child_bindings: Bindings,
        services: Services,
    ) -> Self {
        Self {
            services,
            #[cfg(feature = "durable")]
            entity_work: None,
            actor_spaces: inputs.actor_spaces,
            allocations: inputs.allocations,
            mailbox_capacity: inputs.mailbox_capacity,
            address: inputs.address,
            control: inputs.control,
            timers: inputs.timers,
            observations: inputs.observations,
            continuations: VecDeque::new(),
            next_local_source: LocalSource::Observation,
            next_child_route: 0,
            operation_failures: ActorFailureAssessment::NoFailuresFound,
            refusals: TurnRefusals::None,
            child_bindings: Some(child_bindings),
            activation_tasks: Some(ActivationTasks::new()),
            exact_observations: Arc::new(Mutex::new(Some(HashMap::new()))),
            terminal_reports: inputs.terminal_reports,
            parent_reports: NoParent,
        }
    }
}

impl<C, N, P, Bindings, Services> ApplicationCapabilities<C, N, P, Bindings, Services>
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
{
    /// Record that a target refused a delivery nobody asked the settlement of.
    pub(crate) fn note_refused_delivery(&mut self) {
        if self.refusals == TurnRefusals::None {
            self.refusals = TurnRefusals::Deliveries;
        }
    }

    /// Pin the turn's settlement when `settlement` returns its item: retirement owns it.
    pub(crate) fn keep_refused<Settlement: ClassifySettlement>(
        &mut self,
        settlement: Settlement,
    ) -> Settlement {
        if settlement.settlement_status() != SettlementStatus::Accepted {
            self.refusals = TurnRefusals::Kept;
        }
        settlement
    }

    #[cfg(feature = "durable")]
    pub(crate) fn with_entity_work(mut self, work: Option<crate::entity::EntityWork>) -> Self {
        self.entity_work = work;
        self
    }

    /// Count each piped step of this entity as work of its resident.
    pub(crate) fn with_resident(mut self, activity: Arc<ResidentActivity>) -> Self {
        self.activation_tasks = self
            .activation_tasks
            .map(|tasks| tasks.with_resident(activity));
        self
    }

    pub(crate) fn mark_turn_epilogue(&self) {
        if let Some(tasks) = &self.activation_tasks {
            tasks.mark_turn_epilogue();
        }
    }

    fn with_parent<Parent>(
        self,
        parent_reports: Parent,
    ) -> ApplicationCapabilities<C, N, Parent, Bindings, Services> {
        ApplicationCapabilities {
            services: self.services,
            #[cfg(feature = "durable")]
            entity_work: self.entity_work,
            actor_spaces: self.actor_spaces,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
            address: self.address,
            control: self.control,
            timers: self.timers,
            observations: self.observations,
            continuations: self.continuations,
            next_local_source: self.next_local_source,
            next_child_route: self.next_child_route,
            operation_failures: self.operation_failures,
            refusals: self.refusals,
            child_bindings: self.child_bindings,
            activation_tasks: self.activation_tasks,
            exact_observations: self.exact_observations,
            terminal_reports: self.terminal_reports,
            parent_reports,
        }
    }

    /// Dispose separately owned services before their native construction owner.
    fn dispose(self, failures: &mut Vec<Box<dyn Any + Send>>) {
        let ApplicationCapabilities {
            services,
            #[cfg(feature = "durable")]
            entity_work,
            actor_spaces,
            allocations,
            mailbox_capacity,
            address,
            control,
            timers,
            observations,
            continuations,
            next_local_source,
            next_child_route,
            operation_failures,
            refusals,
            child_bindings,
            activation_tasks,
            exact_observations,
            terminal_reports,
            parent_reports,
        } = self;
        // Dispose actor-local services while their construction owner is still
        // retained. Independent user destructors must never unwind together.
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(services))) {
            failures.push(payload);
        }
        // An unapplied continuation drops its later steps unrun; each declines
        // the call it would have answered.
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(continuations))) {
            failures.push(payload);
        }
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
            drop((
                actor_spaces,
                #[cfg(feature = "durable")]
                entity_work,
                allocations,
                mailbox_capacity,
                address,
                control,
                timers,
                observations,
                next_local_source,
                next_child_route,
                operation_failures,
                refusals,
                child_bindings,
                activation_tasks,
                exact_observations,
                terminal_reports,
                parent_reports,
            ));
        })) {
            failures.push(payload);
        }
    }

    fn inject_control_event<Control, Path>(&self, control: Control)
    where
        C::Event: InjectEvent<Control, Path>,
    {
        self.send_to_self(C::Event::inject_at(control));
    }

    /// Put `event` into the actor's own control lane, which its receiver keeps open until its
    /// effects are committed.
    fn send_to_self(&self, event: C::Event) {
        if let Err(ControlClosed(_undelivered)) = self.control.send(event) {
            panic!("the actor control lane remains live while its effects commit");
        }
    }

    /// Hold one continuation for the emitting actor's next turn, ahead of its
    /// mailbox.
    pub(crate) fn stage_continuation(&mut self, continuation: C::Event) {
        self.continuations.push_back(continuation);
    }

    pub(crate) fn check_pipe_capacity(
        &mut self,
        limit: NonZeroUsize,
    ) -> Result<Observation<()>, PipeRefusal> {
        self.activation_tasks
            .as_mut()
            .expect("live activation tasks remain installed")
            .check_pipe_capacity(limit, self.mailbox_capacity)
    }

    #[cfg(feature = "remote")]
    pub(crate) fn check_task_capacity(&self) -> Result<(), PipeRefusal> {
        self.activation_tasks
            .as_ref()
            .expect("live activation tasks remain installed")
            .check_task_capacity(self.mailbox_capacity)
    }

    /// Run one step of the runtime's own beside the actor's turns. Retirement
    /// waits for it.
    #[cfg(feature = "remote")]
    pub(crate) fn record_spawned_step(
        &mut self,
        step: impl Future<Output = C::Event> + Send + 'static,
    ) where
        C::Event: Send + 'static,
    {
        self.activation_tasks
            .as_mut()
            .expect("live activation tasks remain installed")
            .spawn_event(step);
    }

    pub(crate) fn record_spawned_pipe(
        &mut self,
        task: impl Future<Output = Result<(), C::Event>> + Send + 'static,
    ) where
        C::Event: Send + 'static,
    {
        self.activation_tasks
            .as_mut()
            .expect("live activation tasks remain installed")
            .spawn_piped(task);
    }
}

impl<C, N, P, Bindings, Services> RetireCapabilities
    for ApplicationCapabilities<C, N, P, Bindings, Services>
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    C::Event: Send + 'static,
    BehaviorMessage<C>: Send,
    Bindings: RetireChildTasks + Send,
    Self: Send,
{
    type Event = C::Event;
    type Descendants = ();

    async fn next_local_event(&mut self) -> Result<Self::Event, JoinError> {
        loop {
            let observation = coop::cooperative(self.observations.next());
            let startup = self
                .activation_tasks
                .as_mut()
                .expect("live activation tasks remain installed")
                .next_event();
            let (next, event) = match self.next_local_source {
                LocalSource::Observation => tokio::select! {
                    biased;
                    event = observation => (LocalSource::Startup, Ok(event.into_local(&self.control))),
                    event = startup => (LocalSource::Observation, event.map(Some)),
                },
                LocalSource::Startup => tokio::select! {
                    biased;
                    event = startup => (LocalSource::Observation, event.map(Some)),
                    event = observation => (LocalSource::Startup, Ok(event.into_local(&self.control))),
                },
            };
            self.next_local_source = next;
            if let Some(bindings) = &mut self.child_bindings {
                self.observations
                    .stopped_children
                    .retain(|id| bindings.record_ended(*id) == EndedCustody::Unjoined);
            }
            if let Some(event) = event? {
                return Ok(event);
            }
        }
    }

    fn next_deadline(&mut self) -> Option<Instant> {
        self.timers.next_deadline()
    }

    fn pop_due(&mut self, now: Instant) -> Option<Self::Event> {
        self.timers.pop_due(now)
    }

    fn has_continuation(&self) -> bool {
        !self.continuations.is_empty()
    }

    fn pop_continuation(&mut self) -> Option<Self::Event> {
        self.continuations.pop_front()
    }

    async fn receive_retirement(
        capabilities: &mut Option<Self>,
        received: &mut Option<CapabilityRetirement<Self::Event, Self::Descendants>>,
    ) {
        let Some(owner) = capabilities.as_mut() else {
            return;
        };
        match (&owner.activation_tasks, received.as_ref()) {
            (Some(_), Some(_)) | (None, None) => return,
            (None, Some(_)) => {}
            (Some(_), None) => {
                let mut activation_tasks = owner
                    .activation_tasks
                    .take()
                    .expect("the original activation task owner was just observed");
                activation_tasks.signal_retirement();
                *received = Some(CapabilityRetirement {
                    activation_tasks,
                    descendants: (),
                    operation_failures: owner.operation_failures,
                    descendant_report: ActorRetirementReport::new(
                        RetirementAssessment::Established,
                        ActorFailureAssessment::NoFailuresFound,
                    ),
                    terminal_report: None,
                    retirement_failures: Vec::new(),
                });
            }
        }
        let cancellations = {
            let mut observations = owner
                .exact_observations
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            observations
                .take()
                .into_iter()
                .flat_map(HashMap::into_values)
                .map(|registration| registration.revocation)
                .collect::<Vec<_>>()
        };
        for cancellation in cancellations {
            match cancellation.send(()) {
                Ok(()) | Err(()) => {}
            }
        }
        let retirement = received
            .as_mut()
            .expect("acquired capability lanes remain outside retirement");
        Bindings::receive_retirement(
            &mut owner.child_bindings,
            &mut retirement.descendant_report,
            &mut retirement.retirement_failures,
        )
        .await;
        if owner.child_bindings.is_some() {
            return;
        }
        // The report transaction has already installed its original send result
        // before its existing invariant panic. Capture that native fact once;
        // retirement_complete below never resends or reconstructs the sender.
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
            owner
                .terminal_reports
                .receive_retirement(&mut retirement.terminal_report);
        })) {
            retirement.retirement_failures.push(payload);
        }
        if !owner.terminal_reports.retirement_complete() {
            return;
        }
        // All original output lanes are acquired before this explicit disposal.
        // A user destructor may destroy its own consumed values; retain the
        // original native cause alongside the actual completed cleanup outputs.
        if let Some(capabilities) = capabilities.take() {
            capabilities.dispose(&mut retirement.retirement_failures);
        }
    }

    #[cfg(test)]
    async fn retire(self) -> CapabilityRetirement<Self::Event, Self::Descendants> {
        let mut capabilities = Some(self);
        let mut received = None;
        Self::receive_retirement(&mut capabilities, &mut received).await;
        assert!(
            capabilities.is_none(),
            "capability retirement retains incomplete original owners"
        );
        received.expect("completed retirement acquires the exact original capability lanes")
    }
}

/// Affine retirement of actor-local runtime capability tasks.
pub(crate) trait RetireCapabilities {
    type Event;
    type Descendants;

    fn next_local_event(
        &mut self,
    ) -> impl core::future::Future<Output = Result<Self::Event, JoinError>> + Send;

    fn next_deadline(&mut self) -> Option<Instant>;

    fn pop_due(&mut self, now: Instant) -> Option<Self::Event>;

    /// Whether a continuation staged by this actor's own answer awaits its turn.
    fn has_continuation(&self) -> bool {
        false
    }

    /// Take the oldest staged continuation.
    fn pop_continuation(&mut self) -> Option<Self::Event> {
        None
    }

    /// Original capabilities and every acquired retirement lane outlive this attempt.
    fn receive_retirement(
        capabilities: &mut Option<Self>,
        received: &mut Option<CapabilityRetirement<Self::Event, Self::Descendants>>,
    ) -> impl core::future::Future<Output = ()> + Send
    where
        Self: Sized + Send,
        Self::Event: Send,
        Self::Descendants: Send;

    #[cfg(test)]
    fn retire(
        self,
    ) -> impl core::future::Future<Output = CapabilityRetirement<Self::Event, Self::Descendants>> + Send;
}

impl<Capabilities> ActionInterpreter<Capabilities> {
    pub(crate) const fn new(capabilities: Capabilities) -> Self {
        Self {
            capabilities: Some(capabilities),
        }
    }
}

impl<B, Actor, Spaces, Parent, Bindings, Services> CommitActions<B>
    for ActionInterpreter<ApplicationCapabilities<Actor, Spaces, Parent, Bindings, Services>>
where
    Services: InterpreterStartup<Spaces>,
    Actor: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    B: BehaviorSettlements<
            Ph = Never,
            Settlements = InterpretedActionSettlement<B>,
            InterpretationCustody = <ActionsOf<B> as ActionSettlements>::InterpretationCustody,
            SourceCustody = <ActionsOf<B> as ActionSettlements>::SourceCustody,
        >,
    B::InterpretationCustody: Send,
    <B::Birth as CreationSettlements<BehaviorAddr<B>>>::SourceCustody: Send,
    <B::Birth as CreationSettlements<BehaviorAddr<B>>>::InterpretationCustody: Send,
    <B::Sends as SendSettlements>::InterpretationCustody: Send,
    BehaviorAddr<B>: Send,
    B::Birth: InterpretCreations<
            BehaviorAddr<B>,
            ApplicationCapabilities<Actor, Spaces, Parent, Bindings, Services>,
            B::Event,
            behavior::Here,
        >,
    <B::Birth as behavior::BirthMode>::Child: Send,
    <B::Birth as CreationSettlements<BehaviorAddr<B>>>::Settlements: SourceSettlementCustody<
            ApplicationCapabilities<Actor, Spaces, Parent, Bindings, Services>,
            B::Event,
            Custody = <B::Birth as CreationSettlements<BehaviorAddr<B>>>::SourceCustody,
        > + Send,
    <B::Sends as SendSettlements>::Settlements: SourceSettlementCustody<
            ApplicationCapabilities<Actor, Spaces, Parent, Bindings, Services>,
            B::Event,
            Custody = <B::Sends as SendSettlements>::SourceCustody,
        > + Send,
    B::Sends: InterpretSends<
            ApplicationCapabilities<Actor, Spaces, Parent, Bindings, Services>,
            B::Event,
            behavior::Here,
        > + Send,
    ActionSettlementOf<B>: SourceSettlementCustody<
            ApplicationCapabilities<Actor, Spaces, Parent, Bindings, Services>,
            B::Event,
            Custody = B::SourceCustody,
        > + ClassifySettlement
        + Send,
    ApplicationCapabilities<Actor, Spaces, Parent, Bindings, Services>:
        RetireCapabilities<Event = B::Event> + TerminalReportTransaction + Send,
{
    type Retired = <ApplicationCapabilities<Actor, Spaces, Parent, Bindings, Services> as RetireCapabilities>::Descendants;

    fn initialize(&mut self) {
        let capabilities = self.capabilities_mut();
        capabilities
            .services
            .initialize(capabilities.actor_spaces.as_ref());
    }

    async fn commit(
        &mut self,
        progress: &mut Option<
            InterpretationProgress<ActionsOf<B>, B::InterpretationCustody, ActionSettlementOf<B>>,
        >,
    ) {
        let become_ = match progress.as_ref() {
            Some(InterpretationProgress::Original(actions)) => &actions.become_,
            Some(InterpretationProgress::Interpreting((_, become_))) => become_,
            Some(InterpretationProgress::Completed(_)) | None => return,
        };
        let terminal_disposition = match become_ {
            Step::Continue => TerminalReportDisposition::Discard,
            Step::Goto(never) => match *never {},
            Step::Stop(_) => TerminalReportDisposition::Retain,
        };
        self.capabilities_mut().refusals = TurnRefusals::None;
        ActionsOf::<B>::interpret::<_, B::Event, behavior::Here>(progress, self.capabilities_mut())
            .await;
        if let Some(InterpretationProgress::Completed(settlement)) = progress {
            let failures = match settlement.settlement_status() {
                SettlementStatus::Accepted => ActorFailureAssessment::NoFailuresFound,
                SettlementStatus::Rejected | SettlementStatus::Corrupt => {
                    ActorFailureAssessment::FailuresFound
                }
            };
            let capabilities = self.capabilities_mut();
            capabilities.operation_failures = capabilities.operation_failures.combine(failures);
        }
        self.capabilities_mut()
            .finish_terminal_reports(terminal_disposition);
    }

    #[cfg(feature = "durable")]
    fn commit_retirement(&self) -> Option<()> {
        self.capabilities
            .as_ref()?
            .entity_work
            .as_ref()?
            .retirement
            .try_get()
    }

    async fn offer_next(
        &mut self,
        progress: &mut Option<SourceProgress<ActionSettlementOf<B>, B::SourceCustody>>,
    ) {
        <ActionSettlementOf<B> as SourceSettlementCustody<
            ApplicationCapabilities<Actor, Spaces, Parent, Bindings, Services>,
            B::Event,
        >>::prepare_source(progress);
        if let Some(SourceProgress::Offering(custody)) = progress {
            <ActionSettlementOf<B> as SourceSettlementCustody<
                ApplicationCapabilities<Actor, Spaces, Parent, Bindings, Services>,
                B::Event,
            >>::offer_next_to_source(custody, self.capabilities_mut())
            .await;
            // The Driver offers the newest settlement first, so the turn's record is
            // about this one. An earlier settlement offered again finds none.
            if mem::take(&mut self.capabilities_mut().refusals) == TurnRefusals::Deliveries {
                let ((creations, sends), _) = custody;
                release_refused_sends(creations.as_ref(), sends);
            }
        }
        <ActionSettlementOf<B> as SourceSettlementCustody<
            ApplicationCapabilities<Actor, Spaces, Parent, Bindings, Services>,
            B::Event,
        >>::finish_source(progress);
        if RetireCapabilities::has_continuation(self.capabilities_mut()) {
            admit_continuation(progress);
        }
    }

    fn release_settled(&mut self) {
        if let Some(tasks) = self
            .capabilities
            .as_mut()
            .and_then(|capabilities| capabilities.activation_tasks.as_mut())
        {
            tasks.release_settled();
        }
    }

    fn has_continuation(&self) -> bool {
        self.capabilities
            .as_ref()
            .is_some_and(RetireCapabilities::has_continuation)
    }

    fn pop_continuation(&mut self) -> Option<B::Event> {
        self.capabilities_mut().pop_continuation()
    }

    async fn next_local_event(&mut self) -> Result<B::Event, JoinError> {
        self.capabilities_mut().next_local_event().await
    }

    fn next_deadline(&mut self) -> Option<Instant> {
        self.capabilities_mut().next_deadline()
    }

    fn pop_due(&mut self, now: Instant) -> Option<B::Event> {
        self.capabilities_mut().pop_due(now)
    }

    async fn receive_retirement(
        interpreter: &mut Option<Self>,
        received: &mut Option<CapabilityRetirement<B::Event, <ApplicationCapabilities<Actor, Spaces, Parent, Bindings, Services> as RetireCapabilities>::Descendants>>,
    ) where
        B::Event: Send,
        <ApplicationCapabilities<Actor, Spaces, Parent, Bindings, Services> as RetireCapabilities>::Descendants: Send,
{
        let Some(owner) = interpreter.as_mut() else {
            return;
        };
        RetireCapabilities::receive_retirement(&mut owner.capabilities, received).await;
        if owner.capabilities.is_none() && received.is_some() {
            drop(interpreter.take());
        }
    }
}

impl<Capabilities> ActionInterpreter<Capabilities> {
    /// Loan the exact existing interpreter capabilities to owning-crate law probes.
    pub(crate) fn capabilities_mut(&mut self) -> &mut Capabilities {
        self.capabilities
            .as_mut()
            .expect("live original capabilities remain installed")
    }
}

pub(crate) struct ApplicationCapabilityInputs<C, N>
where
    C: Behavior,
{
    pub(crate) address: MailAddr,
    pub(crate) actor_spaces: Arc<N>,
    pub(crate) allocations: ApplicationAddresses,
    pub(crate) mailbox_capacity: MailboxCapacity,
    pub(crate) control: ControlSender<C::Event>,
    pub(crate) timers: LocalTimers<C::Event>,
    pub(crate) observations: TerminationObservations<MailAddr, C::Event>,
    pub(crate) terminal_reports: LocalTerminalReports,
}

enum LocalSource {
    Observation,
    Startup,
}

/// Which sends of the last committed turn a target refused.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum TurnRefusals {
    #[default]
    None,
    /// Only deliveries, whose sender asked for no settlement.
    Deliveries,
    /// At least one item its actor's retirement returns.
    Kept,
}

pub(crate) struct ApplicationCapabilities<
    Actor,
    Spaces,
    Parent = NoParent,
    Bindings = NoChildBindings,
    Services = (),
> where
    Actor: Behavior<Protocol: Protocol<Addr = MailAddr>>,
{
    actor_spaces: Arc<Spaces>,
    services: Services,
    #[cfg(feature = "durable")]
    pub(crate) entity_work: Option<crate::entity::EntityWork>,
    allocations: ApplicationAddresses,
    mailbox_capacity: MailboxCapacity,
    address: MailAddr,
    control: ControlSender<Actor::Event>,
    timers: LocalTimers<Actor::Event>,
    observations: TerminationObservations<MailAddr, Actor::Event>,
    /// Continuations staged for this actor, oldest first.
    continuations: VecDeque<Actor::Event>,
    next_local_source: LocalSource,
    next_child_route: u64,
    operation_failures: ActorFailureAssessment,
    refusals: TurnRefusals,
    child_bindings: Option<Bindings>,
    activation_tasks: Option<ActivationTasks<Actor::Event>>,
    exact_observations: Arc<Mutex<Option<HashMap<ObservationId, ObservationRegistration>>>>,
    terminal_reports: LocalTerminalReports,
    parent_reports: Parent,
}

pub(crate) struct NoParent;

/// Actor-local capability product paired with the emitting actor's address.
pub(crate) struct ActionInterpreter<Capabilities> {
    capabilities: Option<Capabilities>,
}

#[cfg(test)]
#[path = "../../tests/capabilities_whitebox/atomic_interpretation_contract.rs"]
mod atomic_interpretation_contract;
#[cfg(test)]
#[path = "../../tests/capabilities_whitebox/capability_task_retirement/mod.rs"]
mod capability_task_retirement;
#[cfg(test)]
#[path = "../../tests/capabilities_whitebox/fairness.rs"]
mod fairness;
#[cfg(test)]
#[path = "../../tests/capabilities_whitebox/live_capability_retirement.rs"]
mod live_capability_retirement;
#[cfg(test)]
#[path = "../../tests/capabilities_whitebox/support.rs"]
mod whitebox_support;
