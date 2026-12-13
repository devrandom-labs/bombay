use super::interpreters::{NativeCapabilities, NativeConstruction};
use crate::ActorExecutionOutcome;
use crate::NativeHost;
use crate::address::{ApplicationAddresses, MailAddr};
use crate::capabilities::children::{
    ChildBindings, ChildBindingsIn, ChildCreationAt, CreationBinding, CreationNamespace,
    RetireChildTasks, RuntimeChildBindings, StartupRetirement, record_child_creation,
};
use crate::capabilities::reports::LocalParentReports;
use crate::capabilities::{
    ActionInterpreter, ApplicationCapabilities, ApplicationCapabilityInputs,
};
use crate::launch::{
    ActorSpace, OwnedActor, OwnedTask, ReportedTask, SpawnError, StartingActor, dispose_unread,
    spawn_owned_execution,
};
use crate::local::endpoint::InstalledActor;
use crate::local::environment::{
    LocalActivationRejection, LocalResidual, PrivateCommitment, RetirementResources,
};
use crate::local::mailbox::MailboxCapacity;
use crate::local::settlement::CommitActions;
use crate::observe;
use crate::terminal::ActorRetirementReport;
use crate::worker_preparation::{WorkerPreparationSource, settle_worker_preparation};
use behavior::{
    ActionItem, Behavior, BehaviorBase, BehaviorMessage, BehaviorSettlements, BirthMode,
    ChildCreationOutcome, ChildNamespaceExhausted, ChildOccurrenceProduct, ClassifySettlement,
    CommittedChild, CreateChild, CreationId, CreationKind, CreationRejection, Creations,
    EstablishChild, EstablishedActor, EventIngress, InjectEvent, InterpretItem,
    InterpretationProgress, ItemSettlement, Never, Protocol, RoutedCreation, SourceAdmission,
};
use behavior_actors::worker::{
    PrepareWorkers, StartWorker, StartupPlan, WorkerPreparation, WorkerSource, WorkerStartup,
};
use bombay_address::ClaimError;
use bombay_engine::DriverError;
use communication::{ControlClosed, ControlSender};
use core::future::Future;
use core::marker::PhantomData;
use std::collections::HashMap;
use std::sync::Arc;

impl<C, N, P, Bindings, New, RootEvent, Path, Services>
    InterpretItem<Creations<CreateChild<MailAddr, New>>, RootEvent, Path>
    for ApplicationCapabilities<C, N, P, Bindings, Services>
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    New: Send,
    Bindings: Send,
    Self: Send,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "retain the original receiving-loan opaque future; an async function captures unused route tags and would require new lifetime bounds"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <Creations<CreateChild<MailAddr, New>> as ActionItem>::Input<'a>,
        received: &'a mut Option<<Creations<CreateChild<MailAddr, New>> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        Creations<CreateChild<MailAddr, New>>: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(creations) = input.take() else {
                return;
            };
            let settlement = 'settlement: {
                let Ok(count) = u64::try_from(creations.len()) else {
                    break 'settlement ItemSettlement::Rejected {
                        item: creations,
                        reason: ChildNamespaceExhausted,
                    };
                };
                let Some(next) = self.next_child_route.checked_add(count) else {
                    break 'settlement ItemSettlement::Rejected {
                        item: creations,
                        reason: ChildNamespaceExhausted,
                    };
                };
                let mut route = self.next_child_route;
                self.next_child_route = next;
                ItemSettlement::Accepted(creations.map(|creation| {
                    let routed = RoutedCreation::new(creation, route);
                    route += 1;
                    routed
                }))
            };
            *received = Some(settlement);
        }
    }
}

impl<C, N, P, Bindings, Source, Input, Services> SourceAdmission<C::Event, Source, Input>
    for ApplicationCapabilities<C, N, P, Bindings, Services>
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    C::Event: EventIngress<Source, Input>,
    Input: Send,
    Self: Send,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "retain the original receiving-loan opaque future; an async function captures unused route tags and would require new lifetime bounds"
    )]
    fn admit_source(
        &mut self,
        input: &mut Option<Input>,
        received: &mut Option<Result<(), Input>>,
    ) -> impl Future<Output = ()> + Send {
        async move {
            if received.is_some() {
                return;
            }
            let Some(input) = input.take() else {
                return;
            };
            let event = C::Event::ingress(input);
            match self.control.send(event) {
                Ok(()) => *received = Some(Ok(())),
                Err(ControlClosed(_)) => {
                    unreachable!("the actor control lane remains live while its effects commit")
                }
            }
        }
    }
}

/// Scope-owned native realization of one declared child occurrence.
#[allow(private_bounds)]
pub trait NativeChild<C, Position, Child>: Sized + Send + Sync + 'static
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    /// Select the physical registration family for this declared child class.
    fn registration(&self) -> ActorSpace<Child::Protocol>;

    fn establish(
        pending: PendingChild<'_, C, Self, Position, Child>,
    ) -> impl Future<
        Output = ItemSettlement<
            RoutedCreation<MailAddr, Child>,
            ChildCreationOutcome<Child, Position>,
            CreationRejection,
            Never,
        >,
    > + Send;
}

impl<C, N, Position, Child> NativeChild<C, Position, Child> for Arc<N>
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
    N: NativeChild<C, Position, Child>,
{
    fn registration(&self) -> ActorSpace<Child::Protocol> {
        <N as NativeChild<C, Position, Child>>::registration(self.as_ref())
    }

    fn establish(
        pending: PendingChild<'_, C, Self, Position, Child>,
    ) -> impl Future<
        Output = ItemSettlement<
            RoutedCreation<MailAddr, Child>,
            ChildCreationOutcome<Child, Position>,
            CreationRejection,
            Never,
        >,
    > + Send {
        let PendingChild {
            creations,
            creation_order,
            mailbox_capacity,
            actors,
            actor_spaces,
            allocations,
            control,
            creation,
            position,
        } = pending;
        N::establish(PendingChild {
            creations,
            creation_order,
            mailbox_capacity,
            actors,
            actor_spaces: Arc::clone(actor_spaces.as_ref()),
            allocations,
            control,
            creation,
            position,
        })
    }
}

/// Affine loan of the selected creator-local namespace and original request.
#[allow(private_bounds)]
pub struct PendingChild<'a, C, N, Position, Child>
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    creations: &'a mut HashMap<CreationId, CreationBinding<Child>>,
    creation_order: &'a mut Vec<CreationId>,
    actors: ActorSpace<Child::Protocol>,
    actor_spaces: Arc<N>,
    allocations: ApplicationAddresses,
    mailbox_capacity: MailboxCapacity,
    control: ControlSender<C::Event>,
    creation: RoutedCreation<MailAddr, Child>,
    position: PhantomData<fn() -> Position>,
}

trait NativeChildStartup<C, Child>: Sized + Send + Sync + 'static
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    fn establish_native_child<Position>(
        pending: PendingChild<'_, C, Self, Position, Child>,
    ) -> impl Future<
        Output = ItemSettlement<
            RoutedCreation<MailAddr, Child>,
            ChildCreationOutcome<Child, Position>,
            CreationRejection,
            Never,
        >,
    > + Send
    where
        Position: 'static;
}

/// Consuming native realization of a selected pending child request.
///
/// This interpreter port preserves the complete request on rejection and the
/// exact child execution/source custody on acceptance. This port is sealed;
/// only the runtime supplies standard-kernel execution authority.
///
/// A recorded creator-local correlation ID is rejected before allocation with
/// [`CreationRejection::CorrelationAlreadyRecorded`], returning the original
/// request without changing the existing child binding.
///
/// # Panics
/// Panics if internal startup-row custody is inconsistent.
#[allow(private_bounds)]
pub trait EstablishNativeChild<C, Child>: NativeChildStartup<C, Child>
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    fn establish_native_child<Position>(
        pending: PendingChild<'_, C, Self, Position, Child>,
    ) -> impl Future<
        Output = ItemSettlement<
            RoutedCreation<MailAddr, Child>,
            ChildCreationOutcome<Child, Position>,
            CreationRejection,
            Never,
        >,
    > + Send
    where
        Position: 'static,
    {
        <Self as NativeChildStartup<C, Child>>::establish_native_child::<Position>(pending)
    }
}

#[allow(private_bounds)]
impl<C, N, Child> EstablishNativeChild<C, Child> for N
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
    N: NativeChildStartup<C, Child>,
{
}

#[allow(private_bounds)]
impl<C, N, Child> NativeChildStartup<C, Child> for N
where
    C: BehaviorBase + Behavior<Protocol: Protocol<Addr = MailAddr>>,
    C::Event: Send + 'static,
    BehaviorMessage<C>: Send,
    N: NativeHost + Send + Sync + 'static,
    N::Runtime: NativeConstruction,
    <Child::Birth as BirthMode>::Child: ChildOccurrenceProduct<RuntimeChildBindings>,
    Child: BehaviorBase
        + BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>
        + Send
        + 'static,
    Child::Settlements: ClassifySettlement + Send + 'static,
    Child::Event: Send + 'static,
    BehaviorMessage<Child>: Send + 'static,
    Child::Sends: Send + 'static,
    Child::Error: Send + 'static,
    Child::InterpretationCustody: Send + 'static,
    Child::SourceCustody: Send + 'static,
    <Child::Birth as BirthMode>::Child: Send + 'static,
    ChildBindings<Child>: ChildBindingsIn<Child, N> + RetireChildTasks + Send + 'static,
    ActionInterpreter<
        NativeCapabilities<
            Child,
            N,
            LocalParentReports<C::Event, Child, C::Birth>,
            ChildBindings<Child>,
        >,
    >: CommitActions<Child, Retired = ()> + Send + 'static,
{
    #[allow(clippy::too_many_lines)]
    async fn establish_native_child<Position>(
        pending: PendingChild<'_, C, Self, Position, Child>,
    ) -> ItemSettlement<
        RoutedCreation<MailAddr, Child>,
        ChildCreationOutcome<Child, Position>,
        CreationRejection,
        Never,
    >
    where
        Position: 'static,
    {
        let creation = pending.creation;
        let id = creation.id();
        if pending.creations.contains_key(&id) {
            return ItemSettlement::Rejected {
                item: creation,
                reason: CreationRejection::CorrelationAlreadyRecorded,
            };
        }
        let kind = creation.kind();
        let route = creation.route();
        let (request, _) = creation.into_parts();
        let (_, child, _) = request.into_parts();
        let address = match pending.allocations.allocate() {
            Ok(address) => address,
            Err(reason) => {
                record_child_creation(
                    pending.creations,
                    pending.creation_order,
                    id,
                    CreationBinding::Rejected,
                );
                return ItemSettlement::Rejected {
                    item: routed_creation(id, kind, route, child),
                    reason: CreationRejection::Allocation(reason),
                };
            }
        };
        let mailbox_capacity = pending.mailbox_capacity;
        let actors = pending.actors;
        let actor_spaces = pending.actor_spaces.clone();
        let allocations = pending.allocations.clone();
        let parent = pending.control.clone();
        let StartingActor {
            startup,
            control,
            task,
        } = spawn_owned_execution(
            actors,
            communication::Config::new(mailbox_capacity.get()),
            address,
            child,
            move |control, terminal_reports, timers, observations| {
                let bindings = ChildBindings::<Child>::new_in(actor_spaces.as_ref());
                ActionInterpreter::new(
                    <N::Runtime as NativeConstruction>::capabilities::<
                        Child,
                        N,
                        ChildBindings<Child>,
                    >(
                        ApplicationCapabilityInputs {
                            address,
                            actor_spaces,
                            allocations,
                            mailbox_capacity,
                            control,
                            timers,
                            observations,
                            terminal_reports,
                        },
                        bindings,
                    )
                    .with_parent(
                        LocalParentReports::<C::Event, Child, C::Birth>::new(id, parent),
                    ),
                )
            },
        );
        record_child_creation(
            pending.creations,
            pending.creation_order,
            id,
            CreationBinding::Starting {
                startup,
                control,
                task: Some(task),
            },
        );
        let started = {
            let binding = pending
                .creations
                .get_mut(&id)
                .expect("the creator owns the exact startup row");
            let CreationBinding::Starting { startup, .. } = binding else {
                unreachable!("the original owned kernel selects its startup row once");
            };
            startup.await
        };
        let installed = if let Ok(PrivateCommitment { actor, acknowledge }) = started {
            let row = pending
                .creations
                .remove(&id)
                .expect("the creator owns this exact startup row");
            let CreationBinding::Starting {
                control,
                task: Some(task),
                ..
            } = row
            else {
                unreachable!("successful startup retains original raw task custody");
            };
            Ok(OwnedActor {
                actor,
                control,
                task,
                binding: Some(acknowledge),
            })
        } else {
            let row = pending
                .creations
                .remove(&id)
                .expect("the creator owns this exact startup row");
            let CreationBinding::Starting { task, .. } = row else {
                unreachable!("failed startup retains original raw task custody");
            };
            record_child_creation(
                pending.creations,
                pending.creation_order,
                id,
                CreationBinding::RetiringStartup {
                    custody: StartupRetirement {
                        task,
                        received: None,
                        termination_notification: None,
                    },
                },
            );
            let row = pending
                .creations
                .get_mut(&id)
                .expect("raw startup retirement remains outside its waiter");
            let CreationBinding::RetiringStartup {
                custody:
                    StartupRetirement {
                        task,
                        received,
                        termination_notification,
                    },
            } = row
            else {
                unreachable!("the creator receives original raw startup retirement");
            };
            OwnedTask::receive_finish(task, received, termination_notification).await;
            if matches!(received, Some(Err(_))) {
                return ItemSettlement::Accepted(ChildCreationOutcome::Unavailable { id, kind });
            }
            let retirement_report = ActorRetirementReport::from_joined(
                received
                    .as_ref()
                    .expect("raw startup retained its original joined result"),
                termination_notification
                    .as_ref()
                    .expect("raw startup retained its original notification result"),
            );
            let row = pending
                .creations
                .remove(&id)
                .expect("the creator owns this exact startup row");
            let CreationBinding::RetiringStartup {
                custody:
                    StartupRetirement {
                        received: Some(Ok(outcome)),
                        termination_notification: Some(termination_notification),
                        ..
                    },
            } = row
            else {
                unreachable!("complete raw startup rejection is outside its producer");
            };
            Err(SpawnError::from_local(
                outcome,
                termination_notification,
                retirement_report,
            ))
        };
        match installed {
            Ok(mut installed) => {
                let endpoint = installed.actor.clone();
                let control = installed.control.clone();
                let binding = installed
                    .binding
                    .take()
                    .expect("fresh child installation awaits one binding acknowledgement");
                let (retirement_publisher, retirement) = observe::pair();
                let task = ReportedTask::report(
                    installed.task,
                    retirement_publisher,
                    Box::new(dispose_unread),
                );
                record_child_creation(
                    pending.creations,
                    pending.creation_order,
                    id,
                    CreationBinding::Established {
                        kind,
                        endpoint: endpoint.clone(),
                        control: installed.control,
                        task: Some(task),
                        joined: None,
                        notifications: None,
                        retirement: retirement.clone(),
                    },
                );
                let acknowledgement = binding.send(());
                assert!(
                    acknowledgement.is_ok(),
                    "the privately committed child awaits its recorded binding"
                );
                let actor = EstablishedActor::<Child>::issued(InstalledActor::new(
                    endpoint, control, retirement,
                ));
                ItemSettlement::Accepted(ChildCreationOutcome::Established(CommittedChild::new(
                    id, kind, actor,
                )))
            }
            Err(SpawnError::AllocationRejected { behavior, reason }) => {
                record_child_creation(
                    pending.creations,
                    pending.creation_order,
                    id,
                    CreationBinding::Rejected,
                );
                ItemSettlement::Rejected {
                    item: routed_creation(id, kind, route, behavior),
                    reason: CreationRejection::Allocation(reason),
                }
            }
            Err(SpawnError::InitializationRejected {
                behavior,
                error,
                control,
                user,
                descendants: (),
                capability_failures,
                additional_failures,
                terminal_report,
                retirement_failures,
                termination_notification,
                retirement_report,
                received_interpretation: None,
                received_source: None,
                source_index: None,
                acquired_ingress: None,
                unread_owner_cancellation,
            }) => {
                require_unbound_child(
                    &capability_failures,
                    unread_owner_cancellation,
                    &control,
                    &user,
                );
                record_child_creation(
                    pending.creations,
                    pending.creation_order,
                    id,
                    CreationBinding::StartupRejected {
                        primary_failure: None,
                        additional_failures,
                        terminal_report,
                        retirement_failures,
                        termination_notification,
                        retirement_report,
                    },
                );
                ItemSettlement::Accepted(ChildCreationOutcome::InitializationRejected {
                    creation: routed_creation(id, kind, route, behavior),
                    error,
                })
            }
            Err(SpawnError::InitializationPanicked {
                behavior,
                payload,
                control,
                user,
                descendants: (),
                capability_failures,
                additional_failures,
                terminal_report,
                retirement_failures,
                termination_notification,
                retirement_report,
                received_interpretation: None,
                received_source: None,
                source_index: None,
                acquired_ingress: None,
                unread_owner_cancellation,
            }) => {
                require_unbound_child(
                    &capability_failures,
                    unread_owner_cancellation,
                    &control,
                    &user,
                );
                record_child_creation(
                    pending.creations,
                    pending.creation_order,
                    id,
                    CreationBinding::StartupRejected {
                        primary_failure: Some(DriverError::InitializationPanicked(payload)),
                        additional_failures,
                        terminal_report,
                        retirement_failures,
                        termination_notification,
                        retirement_report,
                    },
                );
                ItemSettlement::Accepted(ChildCreationOutcome::InitializationPanicked {
                    creation: routed_creation(id, kind, route, behavior),
                })
            }
            Err(SpawnError::HostRejected {
                behavior,
                initialization: InterpretationProgress::Original(initialization),
                error,
                control,
                user,
                descendants: (),
                capability_failures,
                additional_failures,
                terminal_report,
                retirement_failures,
                termination_notification,
                retirement_report,
                received_interpretation: None,
                received_source: None,
                source_index: None,
                acquired_ingress: None,
                unread_owner_cancellation,
            }) => {
                require_unbound_child(
                    &capability_failures,
                    unread_owner_cancellation,
                    &control,
                    &user,
                );
                let reason = match &error {
                    ClaimError::AddressInUse(_) => CreationRejection::Allocation(
                        behavior::AllocationRejection::AddressAlreadyClaimed,
                    ),
                    ClaimError::RegistrationIdsExhausted(_) => CreationRejection::EnvironmentFailed,
                };
                record_child_creation(
                    pending.creations,
                    pending.creation_order,
                    id,
                    CreationBinding::StartupRejected {
                        primary_failure: Some(DriverError::Activation(
                            LocalActivationRejection::Address(error),
                        )),
                        additional_failures,
                        terminal_report,
                        retirement_failures,
                        termination_notification,
                        retirement_report,
                    },
                );
                ItemSettlement::Accepted(ChildCreationOutcome::HostRejected {
                    creation: routed_creation(id, kind, route, behavior),
                    initialization,
                    reason,
                })
            }
            Err(SpawnError::BindingAbandoned {
                behavior,
                initialization: InterpretationProgress::Original(initialization),
                control,
                user,
                descendants: (),
                capability_failures,
                additional_failures,
                terminal_report,
                retirement_failures,
                termination_notification,
                retirement_report,
                received_interpretation: None,
                received_source: None,
                source_index: None,
                acquired_ingress: None,
                unread_owner_cancellation,
            }) => {
                require_unbound_child(
                    &capability_failures,
                    unread_owner_cancellation,
                    &control,
                    &user,
                );
                record_child_creation(
                    pending.creations,
                    pending.creation_order,
                    id,
                    CreationBinding::StartupRejected {
                        primary_failure: Some(DriverError::Activation(
                            LocalActivationRejection::BindingAbandoned,
                        )),
                        additional_failures,
                        terminal_report,
                        retirement_failures,
                        termination_notification,
                        retirement_report,
                    },
                );
                ItemSettlement::Accepted(ChildCreationOutcome::HostRejected {
                    creation: routed_creation(id, kind, route, behavior),
                    initialization,
                    reason: CreationRejection::EnvironmentFailed,
                })
            }
            Err(SpawnError::Unpublished {
                termination_notification,
                retirement_report,
                outcome:
                    ActorExecutionOutcome::ActivationPanicked {
                        behavior,
                        residual:
                            LocalResidual::Uncommitted {
                                initialization: InterpretationProgress::Original(initialization),
                                resources:
                                    RetirementResources {
                                        ingress,
                                        activation_tasks,
                                        descendants: (),
                                        capability_failures,
                                        terminal_report,
                                        retirement_failures,
                                        unread_owner_cancellation,
                                        ..
                                    },
                                ..
                            },
                        additional_failures,
                        payload,
                    },
            }) => {
                // This branch is reached only after the real private committed
                // receiver closed. No ACK or initialization interpreter ran.
                assert!(activation_tasks.is_empty());
                require_unbound_child(
                    &capability_failures,
                    unread_owner_cancellation,
                    &ingress.control,
                    &ingress.user,
                );
                drop(activation_tasks);
                record_child_creation(
                    pending.creations,
                    pending.creation_order,
                    id,
                    CreationBinding::StartupRejected {
                        primary_failure: Some(DriverError::ActivationPanicked(payload)),
                        additional_failures,
                        terminal_report,
                        retirement_failures,
                        termination_notification,
                        retirement_report,
                    },
                );
                ItemSettlement::Accepted(ChildCreationOutcome::HostRejected {
                    creation: routed_creation(id, kind, route, behavior),
                    initialization,
                    reason: CreationRejection::EnvironmentFailed,
                })
            }
            Err(unexpected_startup) => {
                // The concrete private commitment producer cannot reach an
                // active phase without returning its endpoint and ACK sender.
                // Only the enumerated Prepared/Original startup phases above
                // can be returned before that successful transfer. Changing
                // this standard producer requires revisiting this invariant.
                panic!(
                    "the standard private child returned an invalid startup phase: {unexpected_startup:?}"
                );
            }
        }
    }
}

// Before the binding acknowledgement, no initialization effect or command
// could have reached the child's freshly installed runtime.
fn require_unbound_child<Control, Message>(
    capability_failures: &[tokio::task::JoinError],
    unread_owner_cancellation: Option<()>,
    control: &[Control],
    user: &[Message],
) {
    assert!(capability_failures.is_empty());
    assert!(unread_owner_cancellation.is_none());
    assert!(control.is_empty());
    assert!(user.is_empty());
}

impl<C, N, P, Bindings, Position, Child, Services> EstablishChild<Position, Child>
    for ApplicationCapabilities<C, N, P, Bindings, Services>
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>> + BehaviorBase,
    Child:
        BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never> + BehaviorBase + Send,
    Bindings: ChildCreationAt<Position, Child = Child> + RetireChildTasks + Send,
    N: NativeChild<C, Position, Child>,
    Self: Send,
{
    async fn establish_child(
        &mut self,
        creation: RoutedCreation<MailAddr, Child>,
    ) -> ItemSettlement<
        RoutedCreation<MailAddr, Child>,
        ChildCreationOutcome<Child, Position>,
        CreationRejection,
        Never,
    > {
        let CreationNamespace {
            creations,
            creation_order,
            actors,
        } = self
            .child_bindings
            .as_mut()
            .expect("live child bindings remain installed")
            .creation_namespace();
        N::establish(PendingChild {
            creations,
            creation_order,
            actors,
            actor_spaces: self.actor_spaces.clone(),
            mailbox_capacity: self.mailbox_capacity,
            allocations: self.allocations.clone(),
            control: self.control.clone(),
            creation,
            position: PhantomData,
        })
        .await
    }
}

impl<C, N, Parent, Bindings, Worker, Plan, Path, Services>
    InterpretItem<StartWorker<Worker, Plan>, C::Event, Path>
    for ApplicationCapabilities<C, N, Parent, Bindings, Services>
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    C::Event: InjectEvent<WorkerStartup<Worker, Plan>, Path> + Send + 'static,
    Worker: Behavior<Protocol: Protocol<Addr = MailAddr>> + 'static,
    BehaviorMessage<Worker>: Send,
    Plan: StartupPlan + 'static,
    Self: Send,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "retain the original receiving-loan opaque future; an async function captures unused route tags and would require new lifetime bounds"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <StartWorker<Worker, Plan> as ActionItem>::Input<'a>,
        received: &'a mut Option<<StartWorker<Worker, Plan> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        StartWorker<Worker, Plan>: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(request) = input.as_ref() else {
                return;
            };
            self.inject_control_event::<_, Path>(request.started());
            let Some(request) = input.take() else {
                return;
            };
            let settlement = {
                let control = self.control.clone();
                self.activation_tasks
                    .as_mut()
                    .expect("live activation tasks remain installed")
                    .spawn(async move {
                        let event = C::Event::inject_at(request.start().await);
                        control.send(event).map_err(|ControlClosed(event)| event)
                    });
                ItemSettlement::Accepted(())
            };
            *received = Some(settlement);
        }
    }
}

impl<C, N, P, Bindings, Source, Role, Worker, Plan, RootEvent, Path, Services>
    InterpretItem<PrepareWorkers<Source, Role, Worker, Plan>, RootEvent, Path>
    for ApplicationCapabilities<C, N, P, Bindings, Services>
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    C::Event: InjectEvent<WorkerPreparation<Source, Role, Worker, Plan>, Path> + Send + 'static,
    Source:
        WorkerSource<Role, Worker, Plan> + WorkerPreparationSource<Role, Worker, Plan> + 'static,
    Role: Send + Sync + 'static,
    Worker: Behavior + Send + 'static,
    Plan: StartupPlan + 'static,
    Self: Send,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "retain the original receiving-loan opaque future; an async function captures unused route tags and would require new lifetime bounds"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <PrepareWorkers<Source, Role, Worker, Plan> as ActionItem>::Input<'a>,
        received: &'a mut Option<<PrepareWorkers<Source, Role, Worker, Plan> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        PrepareWorkers<Source, Role, Worker, Plan>: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(request) = input.take() else {
                return;
            };
            let settlement = {
                let (receipt, starting) = request.start();
                let control = self.control.clone();
                self.activation_tasks
                    .as_mut()
                    .expect("live activation tasks remain installed")
                    .spawn(async move {
                        let event = C::Event::inject_at(settle_worker_preparation(starting).await);
                        control.send(event).map_err(|ControlClosed(event)| event)
                    });
                ItemSettlement::Accepted(receipt)
            };
            *received = Some(settlement);
        }
    }
}

fn routed_creation<Child>(
    id: CreationId,
    kind: CreationKind,
    route: u64,
    child: Child,
) -> RoutedCreation<MailAddr, Child> {
    let creation = match kind {
        CreationKind::Birth => CreateChild::birth(id, child),
        CreationKind::Replacement { previous } => CreateChild::replacement(id, previous, child),
    };
    RoutedCreation::new(creation, route)
}

#[cfg(test)]
mod child_startup_custody {
    use std::any::Any;
    use std::future::Future;
    use std::panic::resume_unwind;
    use std::pin::pin;
    use std::sync::{Arc, Mutex, PoisonError};
    use std::task::{Context, Poll, Wake, Waker};

    use behavior::{
        Actions, BehaviorActed, BehaviorBase, Births, ChildCreationOutcome, ChildDelivery,
        ChildDeliveryReason, ChildHead, CreateChild, CreationId, CreationInterpretationCustody,
        CreationKind, CreationSequence, CreationSettlement, Creations, EventLayer, Here,
        InterpretCreations, InterpretItem, InterpretationProgress, ItemSettlement, Never, NoSends,
        RoutedCreation, SendLayer, SettledItem, Step, Stopped, User,
    };
    use behavior_actors::{ShutdownRequested, StopOnShutdown};
    use bombay_engine::Completion;
    use communication::{Config, mailbox_channel};
    use tokio::runtime::Builder;
    use tokio::sync::oneshot;

    use crate::actor;
    use crate::actors::ActorExt;
    use crate::address::{ApplicationAddresses, MailAddr};
    use crate::capabilities::ActionInterpreter;
    use crate::capabilities::children::{
        ChildAuthority, ChildBindingAt, ChildBindings, ChildBindingsIn, ChildCreationAt,
        CreationBinding, CreationNamespace, StartupRetirement,
    };
    use crate::capabilities::{
        ApplicationCapabilities, ApplicationCapabilityInputs, NoParent, RetireCapabilities,
    };
    use crate::launch::spawn_root_with;
    use crate::local::endpoint::ExtractLocalEndpoint;
    use crate::local::environment::{LocalResidual, PrivateCommitment, RetirementResources};
    use crate::local::observation::TerminationObservations;
    use crate::local::reports::LocalTerminalReports;
    use crate::local::timers::LocalTimers;
    use crate::terminal::RetirementNotificationError;
    use crate::topology::AppSpaces;
    use crate::{
        ActorExecutionOutcome, ActorFailureAssessment, ActorRetirementReport, ActorSpace,
        LedgerProtocol, MailboxCapacity, RetirementAssessment, ShutdownLedger,
    };

    struct StartupTerminationWake {
        panic: Mutex<Option<Box<dyn Any + Send>>>,
    }

    impl Wake for StartupTerminationWake {
        fn wake(self: Arc<Self>) {
            let payload = self
                .panic
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .expect("the actual termination publication owns one original cause");
            resume_unwind(payload);
        }
    }

    enum ChildDisposition {
        Continue,
        RejectInitialization(Option<Vec<u64>>),
    }

    struct ProjectionChild {
        disposition: ChildDisposition,
        entries: Arc<Vec<u64>>,
    }

    #[actor(message = Never, error = Vec<u64>)]
    impl ProjectionChild {
        #[allow(
            clippy::unnecessary_wraps,
            reason = "the generated fold retains its exact controlled-error boundary"
        )]
        fn init(&mut self) -> BehaviorActed<Self> {
            match &mut self.disposition {
                ChildDisposition::RejectInitialization(error) => {
                    Err(error.take().expect("one original initialization rejection"))
                }
                ChildDisposition::Continue => Ok(Actions::cont()),
            }
        }
    }

    struct ProjectionParent {
        first: CreationId,
        first_disposition: Option<ChildDisposition>,
        later: CreationId,
        first_entries: Option<Arc<Vec<u64>>>,
        later_entries: Option<Arc<Vec<u64>>>,
    }

    #[actor(
        message = Never,
        births = { child: StopOnShutdown<ProjectionChild> },
        creation_settlements = retain_for_retirement,
    )]
    impl ProjectionParent {
        #[allow(
            clippy::unnecessary_wraps,
            reason = "the generated fold retains its exact controlled-error boundary"
        )]
        fn init(&mut self) -> BehaviorActed<Self> {
            let first = ProjectionChild {
                disposition: self
                    .first_disposition
                    .take()
                    .expect("one original first child disposition"),
                entries: self
                    .first_entries
                    .take()
                    .expect("one original first child input"),
            };
            let later = ProjectionChild {
                disposition: ChildDisposition::Continue,
                entries: self
                    .later_entries
                    .take()
                    .expect("one original later child input"),
            };
            Ok(Actions::new(
                NoSends,
                Creations::one(CreateChild::birth(self.first, first.stop_on_shutdown()))
                    .and(CreateChild::birth(self.later, later.stop_on_shutdown())),
                Step::Continue,
            ))
        }
    }

    struct LedgerCreator {
        pending: CreationId,
        committed: CreationId,
        ledgers: Vec<StopOnShutdown<ShutdownLedger>>,
    }

    #[actor(message = Never, births = { ledger: StopOnShutdown<ShutdownLedger> }, creation_settlements = retain_for_retirement)]
    impl LedgerCreator {
        #[expect(
            clippy::unnecessary_wraps,
            reason = "the owning actor initialization contract returns BehaviorActed even when this creator's error is uninhabited"
        )]
        fn init(&mut self) -> BehaviorActed<Self> {
            let mut ledgers = self.ledgers.drain(..);
            Ok(Actions::new(
                NoSends,
                Creations::one(CreateChild::birth(
                    self.pending,
                    ledgers.next().expect("pending ledger definition"),
                ))
                .and(CreateChild::birth(
                    self.committed,
                    ledgers.next().expect("committed ledger definition"),
                )),
                Step::Continue,
            ))
        }
    }

    #[test]
    fn dependent_ledger_delivery_preserves_original_messages_across_creation_authority() {
        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("actual local ledger executor");
        runtime.block_on(async {
            let mut sequence = CreationSequence::new();
            let pending = sequence.issue().expect("pending ledger ID");
            let committed = sequence.issue().expect("committed ledger ID");
            let missing = sequence.issue().expect("known but unbound ledger ID");
            let mut creator = LedgerCreator {
                pending, committed,
                ledgers: vec![ShutdownLedger { entries: vec![2, 3], received: Vec::new() }.stop_on_shutdown(), ShutdownLedger { entries: vec![5, 7], received: Vec::new() }.stop_on_shutdown()],
            };
            let actions = behavior::initialize(&mut creator).unwrap_or_else(|_| panic!("pure creator emits original ledger definitions"));
            assert!(creator.ledgers.is_empty());
            let mut batch = Some(actions.creates);
            let (control, source_owner, source_mailbox, source_receiver) = mailbox_channel::<<LedgerCreator as behavior::Behavior>::Event, User<MailAddr, Never>>(Config::new(1));
            let (terminal_sender, terminal_receiver) = oneshot::channel();
            let spaces = Arc::new(AppSpaces::default());
            let mut capabilities = ApplicationCapabilities::<LedgerCreator, AppSpaces, NoParent, ChildBindings<LedgerCreator>>::new_with_bindings(ApplicationCapabilityInputs {
                address: MailAddr::APPLICATION_ROOT,
                actor_spaces: spaces.clone(),
                allocations: ApplicationAddresses::new(), control,
mailbox_capacity: MailboxCapacity::default(),
                timers: LocalTimers::new(), observations: TerminationObservations::new(), terminal_reports: LocalTerminalReports::new(terminal_sender),
            }, ChildBindingsIn::<LedgerCreator, AppSpaces>::new_in(spaces.as_ref()));
            let mut routed = None;
            <_ as InterpretItem<Creations<CreateChild<MailAddr, StopOnShutdown<ShutdownLedger>>>, (), Here>>::interpret_item(&mut capabilities, &mut batch, &mut routed).await;
            let Some(ItemSettlement::Accepted(routed)) = routed else { panic!("exact ledger requests were routed"); };
            let mut requests = routed.into_iter();
            let pending_request = requests.next().expect("pending request");
            let committed_request = requests.next().expect("committed request");
            assert!(requests.next().is_none());
            let startup_poll = {
                let mut establishing = pin!(<_ as behavior::EstablishChild<ChildHead, StopOnShutdown<ShutdownLedger>>>::establish_child(&mut capabilities, pending_request));
                establishing.as_mut().poll(&mut Context::from_waker(Waker::noop()))
            };
            assert!(matches!(startup_poll, Poll::Pending));
            let blocked_message = vec![11, 13, 17];
            let blocked_allocation = blocked_message.as_ptr();
            let mut blocked = Some(ChildDelivery::<LedgerProtocol, ChildHead>::after(pending, blocked_message));
            let mut blocked_reply = None;
            <_ as InterpretItem<ChildDelivery<LedgerProtocol, ChildHead>, (), Here>>::interpret_item(&mut capabilities, &mut blocked, &mut blocked_reply).await;
            let Some(ItemSettlement::Blocked { item, prerequisite }) = blocked_reply else { panic!("uncommitted ledger grants no delivery authority"); };
            assert_eq!(prerequisite.id(), pending);
            assert_eq!(item.creation, pending);
            assert_eq!(item.message.as_ptr(), blocked_allocation);
            assert_eq!(item.message, [11, 13, 17]);
            assert!(blocked.is_none());
            let missing_message = vec![19, 23, 29];
            let missing_allocation = missing_message.as_ptr();
            let mut absent = Some(ChildDelivery::<LedgerProtocol, ChildHead>::after(missing, missing_message));
            let mut absent_reply = None;
            <_ as InterpretItem<ChildDelivery<LedgerProtocol, ChildHead>, (), Here>>::interpret_item(&mut capabilities, &mut absent, &mut absent_reply).await;
            let Some(ItemSettlement::Rejected { item, reason: ChildDeliveryReason::MissingBinding }) = absent_reply else { panic!("unbound ID returns original request"); };
            assert_eq!(item.creation, missing);
            assert_eq!(item.message.as_ptr(), missing_allocation);
            assert_eq!(item.message, [19, 23, 29]);
            let reply = <_ as behavior::EstablishChild<ChildHead, StopOnShutdown<ShutdownLedger>>>::establish_child(&mut capabilities, committed_request).await;
            let ItemSettlement::Accepted(ChildCreationOutcome::Established(receipt)) = reply else { panic!("actual fresh ledger commits"); };
            assert_eq!(receipt.id(), committed);
            let endpoint = receipt.actor().recipient().interpret(&mut ExtractLocalEndpoint);
            let delivered_message = vec![31, 37, 41];
            let mut delivery = Some(ChildDelivery::<LedgerProtocol, ChildHead>::after(committed, delivered_message));
            let mut delivery_reply = None;
            <_ as InterpretItem<ChildDelivery<LedgerProtocol, ChildHead>, (), Here>>::interpret_item(&mut capabilities, &mut delivery, &mut delivery_reply).await;
            assert!(matches!(delivery_reply, Some(ItemSettlement::Accepted(()))));
            for _ in 0..8 { tokio::task::yield_now().await; }
            let authority = <_ as ChildBindingAt<ChildHead>>::creation(capabilities.child_bindings.as_ref().expect("same creator row"), committed);
            let Some(ChildAuthority::Established { control, .. }) = authority else { panic!("only genuine commit grants shutdown capability"); };
            control.send(EventLayer::Owned(ShutdownRequested)).unwrap_or_else(|_| panic!("live ledger admits its explicit shutdown"));
            let termination = endpoint.termination().await;
            assert!(termination.is_ok());
            let closed_message = vec![43, 47, 53];
            let closed_allocation = closed_message.as_ptr();
            let mut closed = Some(ChildDelivery::<LedgerProtocol, ChildHead>::after(committed, closed_message));
            let mut closed_reply = None;
            <_ as InterpretItem<ChildDelivery<LedgerProtocol, ChildHead>, (), Here>>::interpret_item(&mut capabilities, &mut closed, &mut closed_reply).await;
            let Some(ItemSettlement::Rejected { item, reason: ChildDeliveryReason::ClosedRecipient }) = closed_reply else { panic!("stopped ledger returns original payload"); };
            assert_eq!(item.creation, committed);
            assert_eq!(item.message.as_ptr(), closed_allocation);
            assert_eq!(item.message, [43, 47, 53]);
            let retirement = capabilities.retire().await;
            assert_eq!(
                retirement.descendant_report,
                ActorRetirementReport::new(
                    RetirementAssessment::Established,
                    ActorFailureAssessment::FailuresFound
                ),
                "the committed ledger joins cleanly; the never-acknowledged pending startup joins as an abandoned binding"
            );
            assert!(retirement.retirement_failures.is_empty());
            drop((source_owner, source_mailbox, source_receiver, terminal_receiver));
        });
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "keep the actual pending startup, parent retirement and complete original custody oracle together"
    )]
    #[allow(
        clippy::cognitive_complexity,
        reason = "keep the complete test scenario and its assertions together"
    )]
    fn pending_creation_cancellation_joins_the_raw_startup_into_the_descendant_report() {
        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("one actual local actor executor");
        let entries = Arc::new(vec![71, 73, 79]);
        let original_owner = Arc::downgrade(&entries);
        let notification_cause = Arc::new(vec![109_u64, 113]);
        let notification_owner = Arc::downgrade(&notification_cause);
        let notification_payload: Box<dyn Any + Send> = Box::new(notification_cause);
        let notification_waker = Waker::from(Arc::new(StartupTerminationWake {
            panic: Mutex::new(Some(notification_payload)),
        }));
        let mut creations = CreationSequence::new();
        let previous = creations
            .issue()
            .expect("one explicit previous incarnation identity");
        let creation_id = creations
            .issue()
            .expect("one later actual creation identity");
        let mut batch = Some(Creations::one(CreateChild::replacement(
            creation_id,
            previous,
            ProjectionChild {
                disposition: ChildDisposition::Continue,
                entries,
            }
            .stop_on_shutdown(),
        )));
        let (pending, retirement, progress, registered, terminated) = runtime.block_on(async {
            let spaces = Arc::new(AppSpaces::default());
            let (control, source_owner, source_mailbox, source_receiver) =
                mailbox_channel::<
                    <StopOnShutdown<ProjectionParent> as behavior::Behavior>::Event,
                    User<MailAddr, Never>,
                >(Config::new(1));
            let (terminal_sender, terminal_receiver) = oneshot::channel();
            let mut capabilities = ApplicationCapabilities::<
                StopOnShutdown<ProjectionParent>,
                AppSpaces,
                NoParent,
                ChildBindings<StopOnShutdown<ProjectionParent>>,
            >::new_with_bindings(
                ApplicationCapabilityInputs {
                    address: MailAddr::APPLICATION_ROOT,
                    actor_spaces: spaces.clone(),
                    allocations: ApplicationAddresses::new(),
                    mailbox_capacity: MailboxCapacity::default(),
                    control,
                    timers: LocalTimers::new(),
                    observations: TerminationObservations::new(),
                    terminal_reports: LocalTerminalReports::new(terminal_sender),
                },
                ChildBindingsIn::<StopOnShutdown<ProjectionParent>, AppSpaces>::new_in(
                    spaces.as_ref(),
                ),
            );
            let mut routed = None;
            <_ as InterpretItem<
                Creations<CreateChild<MailAddr, StopOnShutdown<ProjectionChild>>>,
                (),
                Here,
            >>::interpret_item(&mut capabilities, &mut batch, &mut routed)
            .await;
            let Some(ItemSettlement::Accepted(routed)) = routed else {
                panic!("the real batch reservation returns its original routed child");
            };
            let request = routed
                .into_one()
                .unwrap_or_else(|_| panic!("one original child keeps exactly one routed request"));
            let route = request.route();
            let mut progress = Some(InterpretationProgress::Interpreting(
                CreationInterpretationCustody::Children(vec![(Some(request), None)]),
            ));
            let pending = {
                let mut attempt = pin!(
                    <Births<StopOnShutdown<ProjectionChild>> as InterpretCreations<
                        MailAddr,
                        _,
                        (),
                        Here,
                    >>::interpret_creations(&mut progress, &mut capabilities)
                );
                attempt
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
            };
            let authority = <_ as ChildBindingAt<ChildHead>>::creation(
                capabilities
                    .child_bindings
                    .as_ref()
                    .expect("original binding owner remains installed"),
                creation_id,
            );
            assert!(
                matches!(authority, Some(ChildAuthority::Unavailable(id)) if id == creation_id)
            );
            let CreationNamespace { creations, .. } =
                <_ as ChildCreationAt<ChildHead>>::creation_namespace(
                    capabilities
                        .child_bindings
                        .as_mut()
                        .expect("actual pending binding owner remains"),
                );
            let binding = creations
                .get_mut(&creation_id)
                .expect("the actual pending child has its reserved row");
            let CreationBinding::Starting { startup, .. } = binding else {
                panic!("the pending child retains its actual raw startup allocation");
            };
            let PrivateCommitment {
                actor: endpoint,
                acknowledge,
            } = startup.await.expect("actual private startup receipt");
            let mut termination = pin!(endpoint.termination());
            let registered = termination
                .as_mut()
                .poll(&mut Context::from_waker(&notification_waker));
            // Refuse this original private ACK after registering the observer;
            // the endpoint remains unavailable as an established child.
            drop(acknowledge);
            assert_ne!(
                creation_id.get(),
                route,
                "creator identity and actual reserved route are distinct facts"
            );
            let retirement = capabilities.retire().await;
            let terminated = termination.await;
            drop(endpoint);
            drop((
                source_owner,
                source_mailbox,
                source_receiver,
                terminal_receiver,
            ));
            (pending, retirement, progress, registered, terminated)
        });
        drop(runtime);
        assert!(matches!(registered, Poll::Pending));
        assert!(terminated.is_err());
        assert_eq!(
            retirement.descendant_report,
            ActorRetirementReport::new(
                RetirementAssessment::Established,
                ActorFailureAssessment::FailuresFound
            ),
            "raw startup report lost its known joined failure assessment"
        );
        assert!(retirement.retirement_failures.is_empty());
        assert!(matches!(pending, Poll::Pending));
        let Some(InterpretationProgress::Interpreting(CreationInterpretationCustody::Children(
            mut rows,
        ))) = progress
        else {
            panic!("one pending original creation retains its routed custody row");
        };
        assert_eq!(rows.len(), 1);
        let (request, received) = rows.pop().expect("one original routed row");
        assert!(
            request.is_none() && received.is_none(),
            "parent-owned pending startup completes into the joined raw child retirement"
        );
        drop(retirement);
        assert_eq!(original_owner.strong_count(), 0);
        assert_eq!(notification_owner.strong_count(), 0);
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "one actual quiet startup preserves complete settlement lanes and joined sibling custody"
    )]
    #[allow(
        clippy::cognitive_complexity,
        reason = "keep the complete test scenario and its assertions together"
    )]
    fn quiet_startup_keeps_failure_assessment_without_a_native_failure_row() {
        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("local executor");
        let first_entries = Arc::new(vec![71, 73]);
        let later_entries = Arc::new(vec![79, 83]);
        let first_allocation = first_entries.as_ptr();
        let first_owner = Arc::downgrade(&first_entries);
        let later_owner = Arc::downgrade(&later_entries);
        let original_error = vec![89, 97];
        let error_allocation = original_error.as_ptr();
        let mut creations = CreationSequence::new();
        let first = creations.issue().expect("first issued creation");
        let later = creations.issue().expect("later issued creation");
        let parent = ProjectionParent {
            first,
            first_disposition: Some(ChildDisposition::RejectInitialization(Some(original_error))),
            later,
            first_entries: Some(first_entries),
            later_entries: Some(later_entries),
        }
        .stop_on_shutdown();
        let (joined, notification) = runtime.block_on(async move {
            let actor_spaces = Arc::new(AppSpaces::default());
            let root = spawn_root_with(
                ActorSpace::new(),
                Config::new(2),
                MailAddr::APPLICATION_ROOT,
                parent,
                move |control, terminal_reports, timers, observations| {
                    let bindings: ChildBindings<StopOnShutdown<ProjectionParent>> =
                        ChildBindingsIn::<StopOnShutdown<ProjectionParent>, AppSpaces>::new_in(
                            actor_spaces.as_ref(),
                        );
                    ActionInterpreter::new(ApplicationCapabilities::<
                        StopOnShutdown<ProjectionParent>,
                        AppSpaces,
                        NoParent,
                        ChildBindings<StopOnShutdown<ProjectionParent>>,
                    >::new_with_bindings(
                        ApplicationCapabilityInputs {
                            address: MailAddr::APPLICATION_ROOT,
                            actor_spaces,
                            allocations: ApplicationAddresses::new(),
                            mailbox_capacity: MailboxCapacity::default(),
                            control,
                            timers,
                            observations,
                            terminal_reports,
                        },
                        bindings,
                    ))
                },
            )
            .await
            .unwrap_or_else(|_| panic!("actual parent admission"));
            let shutdown = root
                .shutdown_control
                .upgrade()
                .expect("live parent control")
                .send(EventLayer::Owned(ShutdownRequested));
            let retirement = root.task.finish().await;
            assert!(shutdown.is_ok());
            drop(root.actor);
            retirement
        });
        drop(runtime);
        let report = ActorRetirementReport::from_joined(&joined, &notification);
        assert_eq!(report.retirement(), RetirementAssessment::Established);
        assert_eq!(report.failures(), ActorFailureAssessment::FailuresFound);
        assert!(notification.is_ok());
        let ActorExecutionOutcome::Completed {
            behavior,
            residual:
                LocalResidual::Retired {
                    settlements,
                    resources:
                        RetirementResources {
                            capability_failures,
                            retirement_failures,
                            descendant_report,
                            ..
                        },
                    ..
                },
            additional_failures,
            completion,
        } = joined.expect("actual original actor join")
        else {
            panic!("the original parent completes its explicit stop");
        };
        assert!(matches!(completion, Completion::Stopped));
        assert_eq!(
            descendant_report,
            ActorRetirementReport::new(
                RetirementAssessment::Established,
                ActorFailureAssessment::FailuresFound
            ),
            "the quiet rejected startup keeps its failure assessment beside the joined sibling"
        );
        assert!(capability_failures.is_empty());
        assert!(additional_failures.is_empty());
        assert!(retirement_failures.is_empty());
        let parent = behavior.into_inner();
        assert_eq!((parent.first, parent.later), (first, later));
        assert!(parent.first_disposition.is_none());
        assert!(parent.first_entries.is_none());
        assert!(parent.later_entries.is_none());
        let [stopped, initialized] = settlements
            .try_into()
            .unwrap_or_else(|_| panic!("ordered stop and initialization settlements"));
        assert_eq!(stopped.sends, SendLayer::new(NoSends, NoSends));
        assert_eq!(stopped.become_, Step::Stop(Stopped));
        let CreationSettlement::Settled(stopped_creations) = stopped.creations.into_settlement()
        else {
            panic!("complete stop creation lane");
        };
        assert!(stopped_creations.is_empty());
        assert_eq!(initialized.sends, SendLayer::new(NoSends, NoSends));
        assert_eq!(initialized.become_, Step::Continue);
        let CreationSettlement::Settled(reports) = initialized.creations.into_settlement() else {
            panic!("complete initialization creation lane");
        };
        let reports: Vec<_> = reports.into_iter().collect();
        let [rejected, established] = reports
            .try_into()
            .unwrap_or_else(|_| panic!("both original creation settlements"));
        let SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::InitializationRejected { creation, error },
        )) = rejected
        else {
            panic!("Core retains the original quiet initialization rejection");
        };
        assert_eq!(creation.id(), first);
        assert_eq!(creation.kind(), CreationKind::Birth);
        let (creation, _) = creation.into_parts();
        let (_, rejected_child, _) = creation.into_parts();
        assert_eq!(rejected_child.base().entries.as_ptr(), first_allocation);
        assert_eq!(rejected_child.base().entries.as_slice(), &[71, 73]);
        assert!(matches!(
            rejected_child.base().disposition,
            ChildDisposition::RejectInitialization(None)
        ));
        assert_eq!(error.as_ptr(), error_allocation);
        assert_eq!(error, vec![89, 97]);
        let SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Established(
            established,
        ))) = established
        else {
            panic!("the independent later sibling commits");
        };
        assert_eq!(established.id(), later);
        assert_eq!(established.kind(), CreationKind::Birth);
        assert_eq!(first_owner.strong_count(), 1);
        assert_eq!(
            later_owner.strong_count(),
            0,
            "parent retirement joins and disposes the independent sibling"
        );
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "one executor-shutdown trace retains the surviving creator future and exact native failure through receipt and retirement"
    )]
    #[allow(
        clippy::cognitive_complexity,
        reason = "keep the complete test scenario and its assertions together"
    )]
    fn normal_native_startup_failure_retains_original_join_error_without_a_definition() {
        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("one actual child host");
        let entries = Arc::new(vec![103, 107]);
        let original_owner = Arc::downgrade(&entries);
        let mut sequence = CreationSequence::new();
        let id = sequence.issue().expect("one actual child");
        let spaces = Arc::new(AppSpaces::default());
        let (control, source_owner, source_mailbox, source_receiver) = mailbox_channel::<
            <StopOnShutdown<ProjectionParent> as behavior::Behavior>::Event,
            User<MailAddr, Never>,
        >(Config::new(1));
        let (terminal_sender, terminal_receiver) = oneshot::channel();
        let mut capabilities = ApplicationCapabilities::<
            StopOnShutdown<ProjectionParent>,
            AppSpaces,
            NoParent,
            ChildBindings<StopOnShutdown<ProjectionParent>>,
        >::new_with_bindings(
            ApplicationCapabilityInputs {
                address: MailAddr::APPLICATION_ROOT,
                actor_spaces: spaces.clone(),
                allocations: ApplicationAddresses::new(),
                mailbox_capacity: MailboxCapacity::default(),
                control,
                timers: LocalTimers::new(),
                observations: TerminationObservations::new(),
                terminal_reports: LocalTerminalReports::new(terminal_sender),
            },
            ChildBindingsIn::<StopOnShutdown<ProjectionParent>, AppSpaces>::new_in(spaces.as_ref()),
        );
        let request = RoutedCreation::new(
            CreateChild::birth(
                id,
                ProjectionChild {
                    disposition: ChildDisposition::Continue,
                    entries,
                }
                .stop_on_shutdown(),
            ),
            113,
        );
        let after = {
            let mut establishing = pin!(<_ as behavior::EstablishChild<
                ChildHead,
                StopOnShutdown<ProjectionChild>,
            >>::establish_child(&mut capabilities, request));
            let first_poll = {
                let entered = runtime.enter();
                let first_poll = establishing
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()));
                drop(entered);
                first_poll
            };
            assert!(matches!(first_poll, Poll::Pending));
            // The ordinary creator future and its original parent loan survive
            // actual child-host shutdown; only that host's native actor task dies.
            drop(runtime);
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                establishing
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
            }))
        };
        assert_eq!(original_owner.strong_count(), 0);
        let CreationNamespace { creations, .. } =
            <_ as ChildCreationAt<ChildHead>>::creation_namespace(
                capabilities
                    .child_bindings
                    .as_mut()
                    .expect("original parent binding scope remains owned"),
            );
        let Some(CreationBinding::RetiringStartup {
            custody:
                StartupRetirement {
                    task: None,
                    received: Some(Err(error)),
                    termination_notification:
                        Some(Err(RetirementNotificationError::ReceiptClosed { .. })),
                },
        }) = creations.get_mut(&id)
        else {
            panic!(
                "native startup failure must preserve its original acquired JoinError and closed termination receipt in the outside-owned raw row"
            );
        };
        assert!(error.is_cancelled());
        let Ok(Poll::Ready(ItemSettlement::Accepted(outcome))) = after else {
            panic!("native startup failure settles through its exact unavailable receipt");
        };
        let Err(ChildCreationOutcome::Unavailable {
            id: received_id,
            kind,
        }) = outcome.into_committed()
        else {
            panic!("unavailable receipt grants no committed child");
        };
        assert_eq!(received_id, id);
        assert_eq!(kind, CreationKind::Birth);
        let mut capabilities = Some(capabilities);
        let mut retirement = None;
        let retired = {
            let mut receiving = pin!(<_ as RetireCapabilities>::receive_retirement(
                &mut capabilities,
                &mut retirement
            ));
            receiving
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
        };
        assert!(matches!(retired, Poll::Ready(())));
        assert!(capabilities.is_none());
        let retirement = retirement.expect("parent acquires complete native startup failure");
        assert_eq!(
            retirement.descendant_report,
            ActorRetirementReport::new(
                RetirementAssessment::NotEstablished,
                ActorFailureAssessment::FailuresFound
            ),
            "the native startup task failure enters the creator's joined report"
        );
        assert!(retirement.retirement_failures.is_empty());
        drop((
            source_owner,
            source_mailbox,
            source_receiver,
            terminal_receiver,
        ));
    }
}
