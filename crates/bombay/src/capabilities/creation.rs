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
                let tasks = self
                    .activation_tasks
                    .as_mut()
                    .expect("live activation tasks remain installed");
                let receipt_offered = tasks.settlement_offered();
                tasks.spawn(async move {
                    let prepared = settle_worker_preparation(starting).await;
                    // The requester reads its receipt before this outcome: a
                    // preparation that ends at once would otherwise race it
                    // into the control lane.
                    receipt_offered.await;
                    let event = C::Event::inject_at(prepared);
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
#[path = "../../tests/capabilities_whitebox/child_startup_custody.rs"]
mod child_startup_custody;
