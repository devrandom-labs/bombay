use crate::address::MailAddr;
use crate::capabilities::NativeChild;
use crate::launch::{OwnedTask, ReportedTask};
use crate::local::endpoint::ActorRef;
use crate::local::endpoint::ActorSpace;
use crate::local::environment::{LocalActivationRejection, PrivateCommitment};
use crate::observe::Observation;
use crate::terminal::{LocalOutcome, RetirementNotificationError};
use crate::termination::Termination;
use crate::topology::{FindSpace, ResolveSpaces, TargetProtocols};
use crate::{
    ActorFailureAssessment, ActorNotificationReceipts, ActorRetirementReport, RetirementAssessment,
};
use behavior::{
    Behavior, BehaviorSettlements, BirthMode, BirthProtocol, ChildHead, ChildOccurrenceMember,
    ChildOccurrenceProduct, ChildOccurrenceShape, ChildOccurrences, ChildTail, CreationId,
    CreationKind, LogicalDeliveryProtocols, Never, Protocol,
};
use bombay_engine::DriverError;
use communication::ControlSender;
use core::marker::PhantomData;
use std::any::Any;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::panic::{AssertUnwindSafe, catch_unwind};
use tokio::sync::oneshot;
use tokio::sync::oneshot::error::RecvError;
use tokio::task::JoinError;

impl<Targets: TargetProtocols> ChildOccurrenceShape for RuntimeChildBindings<Targets> {
    type Empty = LogicalTargets<Targets>;
}
impl<Position, Child, Tail, Targets> ChildOccurrenceMember<Position, Child, Tail>
    for RuntimeChildBindings<Targets>
where
    Targets: TargetProtocols,
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    type Member = ChildBinding<Position, Child, Tail>;
}

pub(crate) trait ChildBindingsIn<Creator, Scope> {
    fn new_in(spaces: &Scope) -> Self;
}

impl<Creator, Scope> ChildBindingsIn<Creator, Scope> for NoChildBindings {
    fn new_in(_: &Scope) -> Self {
        Self
    }
}

impl<Creator, Scope, Targets> ChildBindingsIn<Creator, Scope> for LogicalTargets<Targets>
where
    Targets: ResolveSpaces<Scope>,
{
    fn new_in(spaces: &Scope) -> Self {
        Self {
            spaces: Targets::resolve(spaces),
        }
    }
}

impl FindSpace for NoChildBindings {
    fn find<P>(&self) -> Option<&ActorSpace<P>>
    where
        P: Protocol + 'static,
    {
        None
    }
}

impl<Targets: TargetProtocols> FindSpace for LogicalTargets<Targets> {
    fn find<P>(&self) -> Option<&ActorSpace<P>>
    where
        P: Protocol + 'static,
    {
        self.spaces.find()
    }
}

impl<Position, Child, Tail> FindSpace for ChildBinding<Position, Child, Tail>
where
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
    Tail: FindSpace,
{
    fn find<P>(&self) -> Option<&ActorSpace<P>>
    where
        P: Protocol + 'static,
    {
        self.tail.as_ref()?.find()
    }
}

impl<Creator, Scope, Position, Child, Tail> ChildBindingsIn<Creator, Scope>
    for ChildBinding<Position, Child, Tail>
where
    Creator: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
    Scope: NativeChild<Creator, Position, Child>,
    Tail: ChildBindingsIn<Creator, Scope>,
{
    fn new_in(spaces: &Scope) -> Self {
        Self {
            creations: HashMap::new(),
            creation_order: Vec::new(),
            actors: Scope::registration(spaces),
            tail: Some(Tail::new_in(spaces)),
            position: PhantomData,
        }
    }
}

pub(crate) enum ChildAuthority<'a, Child>
where
    Child: Behavior<Protocol: Protocol<Addr = MailAddr>>,
{
    Established {
        endpoint: &'a ActorRef<Child::Protocol>,
        control: &'a ControlSender<Child::Event>,
        retirement: &'a Observation<ActorRetirementReport>,
        kind: CreationKind,
    },
    Unavailable(CreationId),
}

/// Borrowed authority of one structural child occurrence.
pub(crate) trait ChildBindingAt<Position> {
    type Child: Behavior<Protocol: Protocol<Addr = MailAddr>>;
    fn creation(&self, id: CreationId) -> Option<ChildAuthority<'_, Self::Child>>;
}

impl<Bindings, Position> ChildBindingAt<Position> for Bindings
where
    Bindings: ChildBindingAtCursor<Position, Position>,
{
    type Child = Bindings::Child;
    fn creation(&self, id: CreationId) -> Option<ChildAuthority<'_, Self::Child>> {
        self.creation_at(id)
    }
}

pub(crate) trait ChildBindingAtCursor<Target, Cursor> {
    type Child: Behavior<Protocol: Protocol<Addr = MailAddr>>;
    fn creation_at(&self, id: CreationId) -> Option<ChildAuthority<'_, Self::Child>>;
}

impl<Target, Child, Tail> ChildBindingAtCursor<Target, ChildHead>
    for ChildBinding<Target, Child, Tail>
where
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    type Child = Child;
    fn creation_at(&self, id: CreationId) -> Option<ChildAuthority<'_, Child>> {
        self.creations.get(&id).map(|binding| match binding {
            CreationBinding::Established {
                kind,
                endpoint,
                control,
                retirement,
                ..
            } => ChildAuthority::Established {
                endpoint,
                control,
                retirement,
                kind: *kind,
            },
            CreationBinding::Starting { .. }
            | CreationBinding::RetiringStartup { .. }
            | CreationBinding::Rejected
            | CreationBinding::StartupRejected { .. } => ChildAuthority::Unavailable(id),
        })
    }
}

impl<Target, Cursor, Position, Head, Tail> ChildBindingAtCursor<Target, ChildTail<Cursor>>
    for ChildBinding<Position, Head, Tail>
where
    Head: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
    Tail: ChildBindingAtCursor<Target, Cursor>,
{
    type Child = Tail::Child;
    fn creation_at(&self, id: CreationId) -> Option<ChildAuthority<'_, Self::Child>> {
        self.tail
            .as_ref()
            .expect("live child occurrence retains its tail")
            .creation_at(id)
    }
}

pub(crate) fn record_child_creation<Child>(
    creations: &mut HashMap<CreationId, CreationBinding<Child>>,
    creation_order: &mut Vec<CreationId>,
    id: CreationId,
    binding: CreationBinding<Child>,
) where
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    match creations.entry(id) {
        Entry::Occupied(_) => {
            panic!("one child creation identity settles once per occurrence")
        }
        Entry::Vacant(entry) => {
            if match &binding {
                CreationBinding::Starting { .. }
                | CreationBinding::RetiringStartup { .. }
                | CreationBinding::Established { .. } => true,
                CreationBinding::StartupRejected {
                    primary_failure,
                    additional_failures,
                    terminal_report,
                    retirement_failures,
                    termination_notification,
                    ..
                } => {
                    primary_failure.is_some()
                        || !additional_failures.is_empty()
                        || terminal_report.is_some()
                        || !retirement_failures.is_empty()
                        || termination_notification.is_err()
                }
                CreationBinding::Rejected => false,
            } {
                if !creation_order.contains(&id) {
                    creation_order.push(id);
                }
            } else {
                creation_order.retain(|owned| *owned != id);
            }
            entry.insert(binding);
        }
    }
}

/// Affine loan of one occurrence's creation rows, retirement order and space.
pub(crate) struct CreationNamespace<'a, Child>
where
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    pub(crate) creations: &'a mut HashMap<CreationId, CreationBinding<Child>>,
    pub(crate) creation_order: &'a mut Vec<CreationId>,
    pub(crate) actors: ActorSpace<Child::Protocol>,
}

/// Exclusive startup custody of one structural child occurrence.
pub(crate) trait ChildCreationAt<Position> {
    type Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>;

    fn creation_namespace(&mut self) -> CreationNamespace<'_, Self::Child>;
}

impl<Bindings, Position> ChildCreationAt<Position> for Bindings
where
    Bindings: ChildCreationAtCursor<Position, Position>,
{
    type Child = Bindings::Child;

    fn creation_namespace(&mut self) -> CreationNamespace<'_, Self::Child> {
        self.creation_namespace_at()
    }
}

pub(crate) trait ChildCreationAtCursor<Target, Cursor> {
    type Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>;

    fn creation_namespace_at(&mut self) -> CreationNamespace<'_, Self::Child>;
}

impl<Target, Child, Tail> ChildCreationAtCursor<Target, ChildHead>
    for ChildBinding<Target, Child, Tail>
where
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    type Child = Child;

    fn creation_namespace_at(&mut self) -> CreationNamespace<'_, Self::Child> {
        CreationNamespace {
            creations: &mut self.creations,
            creation_order: &mut self.creation_order,
            actors: self.actors.clone(),
        }
    }
}

impl<Target, Cursor, Position, Head, Tail> ChildCreationAtCursor<Target, ChildTail<Cursor>>
    for ChildBinding<Position, Head, Tail>
where
    Head: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
    Tail: ChildCreationAtCursor<Target, Cursor>,
{
    type Child = Tail::Child;

    fn creation_namespace_at(&mut self) -> CreationNamespace<'_, Self::Child> {
        self.tail
            .as_mut()
            .expect("live occurrence retains its tail")
            .creation_namespace_at()
    }
}

pub(crate) trait RetireChildTasks {
    fn request_retirement(&mut self);

    /// Loan all original task/creation custody while each joined child folds
    /// into the caller's descendant report. Keep remaining input and record
    /// any disposal panic alongside the evidence already acquired.
    fn receive_retirement(
        bindings: &mut Option<Self>,
        descendant_report: &mut ActorRetirementReport,
        retirement_failures: &mut Vec<Box<dyn Any + Send>>,
    ) -> impl core::future::Future<Output = ()> + Send
    where
        Self: Sized;

    #[cfg(test)]
    fn retire_child_tasks(self)
    -> impl core::future::Future<Output = ActorRetirementReport> + Send;
}

impl RetireChildTasks for NoChildBindings {
    fn request_retirement(&mut self) {}

    async fn receive_retirement(
        bindings: &mut Option<Self>,
        _descendant_report: &mut ActorRetirementReport,
        _retirement_failures: &mut Vec<Box<dyn Any + Send>>,
    ) {
        *bindings = None;
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Defer trait-port work and owned inputs until the future is polled."
    )]
    #[cfg(test)]
    async fn retire_child_tasks(self) -> ActorRetirementReport {
        ActorRetirementReport::new(
            RetirementAssessment::Established,
            ActorFailureAssessment::NoFailuresFound,
        )
    }
}

impl<Targets> RetireChildTasks for LogicalTargets<Targets>
where
    Targets: TargetProtocols<Spaces: Send>,
{
    fn request_retirement(&mut self) {}

    async fn receive_retirement(
        bindings: &mut Option<Self>,
        _descendant_report: &mut ActorRetirementReport,
        _retirement_failures: &mut Vec<Box<dyn Any + Send>>,
    ) {
        *bindings = None;
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Defer trait-port work and owned inputs until the future is polled."
    )]
    #[cfg(test)]
    async fn retire_child_tasks(self) -> ActorRetirementReport {
        ActorRetirementReport::new(
            RetirementAssessment::Established,
            ActorFailureAssessment::NoFailuresFound,
        )
    }
}

impl<Position, Child, Tail> RetireChildTasks for ChildBinding<Position, Child, Tail>
where
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
    Child::InterpretationCustody: Send + 'static,
    Child::SourceCustody: Send + 'static,
    Child::Sends: Send + 'static,
    Child::Settlements: Send + 'static,
    <Child::Birth as BirthMode>::Child: Send + 'static,
    Child: Send + 'static,
    Child::Protocol: Send + Sync,
    <Child::Protocol as behavior::Protocol>::Msg: Send,
    Child::Event: Send + 'static,
    Child::Error: Send + 'static,
    Position: Send,
    Tail: RetireChildTasks + Send,
{
    fn request_retirement(&mut self) {
        for id in &self.creation_order {
            let binding = self
                .creations
                .get_mut(id)
                .expect("ordered child creation retains its owned binding");
            match binding {
                CreationBinding::Starting { task, .. } => {
                    if let Some(task) = task {
                        task.request_retirement();
                    }
                }
                CreationBinding::RetiringStartup { custody } => {
                    if let Some(task) = &mut custody.task {
                        task.request_retirement();
                    }
                }
                CreationBinding::Rejected | CreationBinding::StartupRejected { .. } => {}
                CreationBinding::Established { task, .. } => {
                    if let Some(task) = task {
                        task.request_retirement();
                    }
                }
            }
        }
        if let Some(tail) = &mut self.tail {
            tail.request_retirement();
        }
    }

    async fn receive_retirement(
        bindings: &mut Option<Self>,
        descendant_report: &mut ActorRetirementReport,
        retirement_failures: &mut Vec<Box<dyn Any + Send>>,
    ) {
        let Some(owner) = bindings.as_mut() else {
            return;
        };
        for binding in owner.creations.values() {
            if let CreationBinding::StartupRejected {
                retirement_report, ..
            } = binding
            {
                *descendant_report = descendant_report.combine(*retirement_report);
            }
        }
        for id in &owner.creation_order {
            if let Some(
                CreationBinding::Established {
                    task: Some(_),
                    joined: Some(_),
                    ..
                }
                | CreationBinding::Established {
                    task: None,
                    joined: None,
                    ..
                },
            ) = owner.creations.get(id)
            {
                return;
            }
        }
        owner.request_retirement();
        while let Some(id) = owner.creation_order.first().copied() {
            owner.begin_startup_retirement(id);
            if owner
                .receive_child_retirement(id, descendant_report)
                .await
                .is_none()
            {
                return;
            }
            // Transfer the row before disposing its native custody can unwind.
            let binding = owner.take_next_retirement();
            if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(binding))) {
                retirement_failures.push(payload);
                *descendant_report =
                    descendant_report.with_failures(ActorFailureAssessment::FailuresFound);
            }
        }
        Tail::receive_retirement(&mut owner.tail, descendant_report, retirement_failures).await;
        if owner.tail.is_none() {
            drop(bindings.take());
        }
    }

    #[cfg(test)]
    async fn retire_child_tasks(self) -> ActorRetirementReport {
        // Historical consuming adapter only. New affine callers keep these
        // original inputs and destinations outside their operation future.
        let mut bindings = Some(self);
        let mut retirement_failures = Vec::new();
        let mut descendant_report = ActorRetirementReport::new(
            RetirementAssessment::Established,
            ActorFailureAssessment::NoFailuresFound,
        );
        Self::receive_retirement(
            &mut bindings,
            &mut descendant_report,
            &mut retirement_failures,
        )
        .await;
        let first_panic = retirement_failures.into_iter().next();
        if let Some(payload) = first_panic {
            std::panic::resume_unwind(payload);
        }
        assert!(
            bindings.is_none(),
            "the concrete child product completes retirement"
        );
        descendant_report
    }
}

impl<Position, Child, Tail> ChildBinding<Position, Child, Tail>
where
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
    Child::InterpretationCustody: Send + 'static,
    Child::SourceCustody: Send + 'static,
    Child::Sends: Send + 'static,
    Child::Settlements: Send + 'static,
    <Child::Birth as BirthMode>::Child: Send + 'static,
    Child: Send + 'static,
    Child::Protocol: Send + Sync,
    <Child::Protocol as behavior::Protocol>::Msg: Send,
    Child::Event: Send + 'static,
    Child::Error: Send + 'static,
{
    fn take_next_retirement(&mut self) -> CreationBinding<Child> {
        let id = self.creation_order[0];
        let binding = self
            .creations
            .remove(&id)
            .expect("the borrowed creation row remains installed");
        self.creation_order.remove(0);
        binding
    }

    fn begin_startup_retirement(&mut self, id: CreationId) {
        if matches!(
            self.creations.get(&id),
            Some(CreationBinding::Starting { .. })
        ) {
            let starting = self
                .creations
                .remove(&id)
                .expect("the original startup row remains owned");
            let CreationBinding::Starting { task, .. } = starting else {
                unreachable!("the selected current value is startup custody");
            };
            self.creations.insert(
                id,
                CreationBinding::RetiringStartup {
                    custody: Box::new(StartupRetirement {
                        task,
                        received: None,
                        termination_notification: None,
                    }),
                },
            );
        }
    }

    /// Join one ordered child and fold its evidence into the descendant
    /// report. `None` keeps the still-pending row installed for the next poll.
    async fn receive_child_retirement(
        &mut self,
        id: CreationId,
        descendant_report: &mut ActorRetirementReport,
    ) -> Option<()> {
        let binding = self
            .creations
            .get_mut(&id)
            .expect("ordered child creation retains its owned binding");
        match binding {
            CreationBinding::Established {
                task,
                joined,
                notifications,
                retirement,
                ..
            } => {
                ReportedTask::receive_retirement(task, joined, notifications).await;
                if task.is_some() || joined.is_none() || notifications.is_none() {
                    return None;
                }
                let report = retirement.try_get().unwrap_or_else(|| {
                    ActorRetirementReport::new(
                        RetirementAssessment::NotEstablished,
                        ActorFailureAssessment::Incomplete,
                    )
                });
                *descendant_report = descendant_report.combine(report);
                if matches!(joined, Some(Err(_) | Ok(Err(_))))
                    || matches!(notifications, Some(Err(_)))
                    || matches!(notifications, Some(Ok(receipts)) if receipts.has_failures())
                {
                    *descendant_report =
                        descendant_report.with_failures(ActorFailureAssessment::FailuresFound);
                }
            }
            CreationBinding::RetiringStartup { custody } => {
                let StartupRetirement {
                    task,
                    received,
                    termination_notification,
                } = &mut **custody;
                OwnedTask::receive_retirement(task, received, termination_notification).await;
                if task.is_some() || received.is_none() || termination_notification.is_none() {
                    return None;
                }
                let report = ActorRetirementReport::from_joined(
                    received
                        .as_ref()
                        .expect("the original raw actor result was acquired"),
                    termination_notification
                        .as_ref()
                        .expect("the original raw termination notification was acquired"),
                );
                *descendant_report = descendant_report.combine(report);
            }
            CreationBinding::Starting { .. } => {
                unreachable!("the creator transferred startup to raw retirement before borrowing")
            }
            // Its retained report already entered the descendant report.
            CreationBinding::StartupRejected { .. } => {}
            CreationBinding::Rejected => {
                panic!(
                    "only established tasks and owned startup retirement facts enter creation order"
                );
            }
        }
        Some(())
    }
}

type ChildNode<Owner> = <<Owner as Behavior>::Birth as BirthMode>::Child;

/// The owner's own protocol, in which it observes peers, then the protocols
/// its sends name logically.
type TargetsOf<Owner> = BirthProtocol<
    <Owner as Behavior>::Protocol,
    <<Owner as Behavior>::Sends as LogicalDeliveryProtocols>::Protocols,
>;

/// Bombay's runtime binding representation for one direct-child birth node,
/// ending in the owner's logical `Targets`.
pub(crate) struct RuntimeChildBindings<Targets> {
    targets: PhantomData<fn() -> Targets>,
}

/// A behavior whose direct children and logical targets the runtime can bind.
pub(crate) trait BindActor: Behavior {
    /// One binding per direct child, then the resolved logical targets.
    type Bindings;
}

impl<Owner> BindActor for Owner
where
    Owner: Behavior<Sends: LogicalDeliveryProtocols>,
    TargetsOf<Owner>: TargetProtocols,
    ChildNode<Owner>: ChildOccurrenceProduct<RuntimeChildBindings<TargetsOf<Owner>>>,
{
    type Bindings = ChildOccurrences<ChildNode<Owner>, RuntimeChildBindings<TargetsOf<Owner>>>;
}

/// Exact binding product of `Owner`: its direct children, then the namespaces
/// its logical sends resolve in.
pub(crate) type ChildBindings<Owner> = <Owner as BindActor>::Bindings;

/// The namespaces one actor's logical sends resolve in, found once when the
/// actor is constructed. It ends the actor's direct-child binding product.
pub(crate) struct LogicalTargets<Targets: TargetProtocols> {
    spaces: Targets::Spaces,
}

/// End of one creator's direct-child binding product.
#[derive(Default)]
pub(crate) struct NoChildBindings;

/// Creation outcomes, hosting, and ordered task custody for one occurrence.
pub(crate) struct ChildBinding<Position, Child, Tail>
where
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    creations: HashMap<CreationId, CreationBinding<Child>>,
    creation_order: Vec<CreationId>,
    actors: ActorSpace<Child::Protocol>,
    tail: Option<Tail>,
    position: PhantomData<fn() -> Position>,
}

/// Raw task custody of one child whose startup did not reach its binding.
pub(crate) struct StartupRetirement<Child>
where
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    pub(crate) task: Option<OwnedTask<Child, ()>>,
    pub(crate) received: Option<Result<LocalOutcome<Child, ()>, JoinError>>,
    pub(crate) termination_notification: Option<Result<(), RetirementNotificationError>>,
}

pub(crate) enum CreationBinding<Child>
where
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    Starting {
        startup: oneshot::Receiver<PrivateCommitment<Child::Protocol>>,
        control: ControlSender<Child::Event>,
        task: Option<OwnedTask<Child, ()>>,
    },
    RetiringStartup {
        custody: Box<StartupRetirement<Child>>,
    },
    Established {
        kind: CreationKind,
        endpoint: ActorRef<Child::Protocol>,
        control: ControlSender<Child::Event>,
        task: Option<ReportedTask<Child>>,
        joined: Option<Result<Result<(), JoinError>, JoinError>>,
        notifications: Option<Result<ActorNotificationReceipts, RecvError>>,
        retirement: Observation<ActorRetirementReport>,
    },
    Rejected,
    StartupRejected {
        primary_failure: Option<DriverError<Child::Error, LocalActivationRejection<MailAddr>>>,
        additional_failures: Vec<DriverError<Child::Error, LocalActivationRejection<MailAddr>>>,
        terminal_report: Option<Result<(), Termination<MailAddr>>>,
        retirement_failures: Vec<Box<dyn Any + Send>>,
        termination_notification: Result<(), RetirementNotificationError>,
        retirement_report: ActorRetirementReport,
    },
}

impl<Child> CreationBinding<Child>
where
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    /// The raw startup retirement this binding holds, if it holds one.
    pub(crate) fn into_startup_retirement(self) -> Option<StartupRetirement<Child>> {
        match self {
            Self::RetiringStartup { custody } => Some(*custody),
            Self::Starting { .. }
            | Self::Established { .. }
            | Self::Rejected
            | Self::StartupRejected { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use core::marker::PhantomData;
    use std::any::Any;
    use std::collections::HashMap;
    use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
    use std::ptr;

    use behavior::{Behavior, ChildHead, ChildTail, CreationId, CreationSequence, Never, Protocol};
    use behavior_actors::{Crash, StopOnShutdown};
    use communication::Config;

    use crate::actor;
    use crate::address::MailAddr;
    use crate::capabilities::children::{
        ChildAuthority, ChildBinding, ChildBindingAt, ChildCreationAt, CreationBinding,
        CreationNamespace, NoChildBindings, RetireChildTasks, StartupRetirement,
        record_child_creation,
    };
    use crate::launch::launch_inert;
    use crate::{ActorFailureAssessment, ActorRetirementReport, ActorSpace, RetirementAssessment};

    struct Worker;

    #[actor(message = Never)]
    impl Worker {}

    type LaterOccurrence = ChildBinding<ChildTail<ChildHead>, Worker, NoChildBindings>;
    type FirstOccurrence = ChildBinding<ChildHead, Worker, LaterOccurrence>;

    struct DisposalPanic(Option<Box<dyn Any + Send>>);

    impl Drop for DisposalPanic {
        fn drop(&mut self) {
            if let Some(original) = self.0.take() {
                resume_unwind(original);
            }
        }
    }

    #[tokio::test]
    async fn child_retirement_records_a_disposal_panic_and_joins_the_next_child() {
        let original: Box<dyn Any + Send> = Box::new(String::from("disposal panic"));
        let original_payload = ptr::from_ref(original.as_ref());
        let later = launch_inert(
            ActorSpace::new(),
            Config::new(1),
            MailAddr::APPLICATION_ROOT,
            StopOnShutdown::new(Worker),
            |_| {},
        )
        .await
        .expect("the later child starts");
        let mut bindings = ChildBinding::<ChildHead, StopOnShutdown<Worker>, NoChildBindings> {
            creations: HashMap::new(),
            creation_order: Vec::new(),
            actors: ActorSpace::new(),
            tail: Some(NoChildBindings),
            position: PhantomData,
        };
        let mut sequence = CreationSequence::new();
        let first = sequence.issue().expect("first child creation");
        let second = sequence.issue().expect("later child creation");
        record_child_creation(
            &mut bindings.creations,
            &mut bindings.creation_order,
            first,
            CreationBinding::StartupRejected {
                primary_failure: None,
                additional_failures: Vec::new(),
                terminal_report: None,
                retirement_failures: vec![Box::new(DisposalPanic(Some(original)))],
                termination_notification: Ok(()),
                retirement_report: ActorRetirementReport::new(
                    RetirementAssessment::Established,
                    ActorFailureAssessment::NoFailuresFound,
                ),
            },
        );
        record_child_creation(
            &mut bindings.creations,
            &mut bindings.creation_order,
            second,
            CreationBinding::RetiringStartup {
                custody: Box::new(StartupRetirement {
                    task: Some(later.task),
                    received: None,
                    termination_notification: None,
                }),
            },
        );
        assert_eq!(bindings.creation_order, [first, second]);
        let mut bindings = Some(bindings);
        let mut descendant_report = ActorRetirementReport::new(
            RetirementAssessment::Established,
            ActorFailureAssessment::NoFailuresFound,
        );
        let mut retirement_failures = Vec::new();

        RetireChildTasks::receive_retirement(
            &mut bindings,
            &mut descendant_report,
            &mut retirement_failures,
        )
        .await;

        assert!(
            bindings.is_none(),
            "the disposal panic of the first row cannot keep the later child unjoined"
        );
        let [panic] = retirement_failures.as_slice() else {
            panic!("exactly one disposal panic must be recorded");
        };
        assert!(ptr::eq(ptr::from_ref(panic.as_ref()), original_payload));
        assert_eq!(
            descendant_report,
            ActorRetirementReport::new(
                RetirementAssessment::NotEstablished,
                ActorFailureAssessment::FailuresFound
            ),
            "the inert later child is incomplete; only the disposal panic supplies a found failure"
        );
        assert_eq!(later.actor.termination().await, Err(Crash::Cancelled));
    }

    fn creation_authority<Child, Bindings>(
        bindings: &Bindings,
        id: CreationId,
    ) -> Option<ChildAuthority<'_, Child>>
    where
        Child: Behavior<Protocol: Protocol<Addr = MailAddr>>,
        Bindings: ChildBindingAt<ChildHead, Child = Child>,
    {
        bindings.creation(id)
    }

    fn occurrences() -> FirstOccurrence {
        FirstOccurrence {
            creations: HashMap::new(),
            creation_order: Vec::new(),
            actors: ActorSpace::new(),
            tail: Some(LaterOccurrence {
                creations: HashMap::new(),
                creation_order: Vec::new(),
                actors: ActorSpace::new(),
                tail: Some(NoChildBindings),
                position: PhantomData,
            }),
            position: PhantomData,
        }
    }

    #[test]
    fn creation_identity_is_local_to_its_child_occurrence() {
        let mut bindings = occurrences();
        let mut sequence = CreationSequence::new();
        let creation = sequence.issue().expect("creation identity available");
        {
            let CreationNamespace {
                creations,
                creation_order,
                ..
            } = <FirstOccurrence as ChildCreationAt<ChildHead>>::creation_namespace(&mut bindings);
            record_child_creation(
                creations,
                creation_order,
                creation,
                CreationBinding::Rejected,
            );
        }

        assert!(matches!(
            creation_authority(&bindings, creation),
            Some(ChildAuthority::Unavailable(id)) if id == creation
        ));
        assert!(
            <FirstOccurrence as ChildBindingAt<ChildTail<ChildHead>>>::creation(
                &bindings, creation
            )
            .is_none()
        );
    }

    #[test]
    fn child_actor_space_retains_one_scope_per_occurrence() {
        let mut bindings = occurrences();
        let first =
            <FirstOccurrence as ChildCreationAt<ChildHead>>::creation_namespace(&mut bindings)
                .actors;
        let first_again =
            <FirstOccurrence as ChildCreationAt<ChildHead>>::creation_namespace(&mut bindings)
                .actors;
        let later = <FirstOccurrence as ChildCreationAt<ChildTail<ChildHead>>>::creation_namespace(
            &mut bindings,
        )
        .actors;
        let later_again =
            <FirstOccurrence as ChildCreationAt<ChildTail<ChildHead>>>::creation_namespace(
                &mut bindings,
            )
            .actors;

        assert_eq!(
            first.registration_scope_id(),
            first_again.registration_scope_id()
        );
        assert_ne!(first.registration_scope_id(), later.registration_scope_id());
        assert_eq!(
            later.registration_scope_id(),
            later_again.registration_scope_id()
        );
    }

    #[test]
    fn later_child_occurrence_resolves_its_exact_creation() {
        let mut bindings = occurrences();
        let mut sequence = CreationSequence::new();
        let creation = sequence.issue().expect("creation identity available");
        {
            let CreationNamespace {
                creations,
                creation_order,
                ..
            } = <FirstOccurrence as ChildCreationAt<ChildTail<ChildHead>>>::creation_namespace(
                &mut bindings,
            );
            record_child_creation(
                creations,
                creation_order,
                creation,
                CreationBinding::Rejected,
            );
        }

        assert!(matches!(
            <FirstOccurrence as ChildBindingAt<ChildTail<ChildHead>>>::creation(
                &bindings, creation
            ),
            Some(ChildAuthority::Unavailable(id)) if id == creation
        ));
        assert!(
            <FirstOccurrence as ChildBindingAt<ChildHead>>::creation(&bindings, creation).is_none()
        );
    }

    #[test]
    fn duplicate_creation_keeps_the_first_exact_settlement() {
        let mut bindings = occurrences();
        let mut sequence = CreationSequence::new();
        let creation = sequence.issue().expect("creation identity available");
        {
            let CreationNamespace {
                creations,
                creation_order,
                ..
            } = <FirstOccurrence as ChildCreationAt<ChildHead>>::creation_namespace(&mut bindings);
            record_child_creation(
                creations,
                creation_order,
                creation,
                CreationBinding::Rejected,
            );
        }

        let duplicate = catch_unwind(AssertUnwindSafe(|| {
            let CreationNamespace {
                creations,
                creation_order,
                ..
            } = <FirstOccurrence as ChildCreationAt<ChildHead>>::creation_namespace(&mut bindings);
            record_child_creation(
                creations,
                creation_order,
                creation,
                CreationBinding::Rejected,
            );
        }));
        assert!(duplicate.is_err());
        assert!(matches!(
            <FirstOccurrence as ChildBindingAt<ChildHead>>::creation(&bindings, creation),
            Some(ChildAuthority::Unavailable(id)) if id == creation
        ));
    }
}
