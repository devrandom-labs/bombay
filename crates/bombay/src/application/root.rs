//! Launch of one application-registered actor on the shared local runtime.

use core::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Weak};

use behavior::{
    AllocationRejection, BehaviorMessage, BehaviorSettlements, BirthMode, ClassifySettlement, Here,
    Ingress, InjectEvent, Never, Protocol,
};
use behavior_actors::{ShutdownRejection, ShutdownRequested};
use communication::ControlSender;

use super::actor::CallLanes;
use super::custody::{NodeVitalSigns, mailbox_probe};
use super::inspect::ActorNodeKind;
use super::registration::StartupRefusal;
use super::{Custody, JoinAfter, RunningActor};
use crate::address::{ApplicationAddresses, MailAddr};
use crate::capabilities::children::{BindActor, ChildBindings, ChildBindingsIn, RetireChildTasks};
use crate::capabilities::interpreters::{
    NativeCapabilities, NativeConstruction, NativeHost, Runtime,
};
use crate::capabilities::{ActionInterpreter, ApplicationCapabilityInputs, NoParent};
use crate::launch::{
    LaunchPhase, LaunchRefusal, ReportedTask, RootActor, SettleUnread, SpawnError,
    spawn_registered_with,
};
use crate::local::endpoint::{ActorRef as Endpoint, request_actor_shutdown};
use crate::local::mailbox::MailboxCapacity;
use crate::local::settlement::{ActionSettlementOf, CommitActions};
use crate::observe;
use crate::termination::{ActorFailureAssessment, ActorRetirementReport};
use crate::topology::{AppSpaces, Hosts};

/// The shared runtime resources every registered actor launches on.
#[derive(Clone)]
pub(crate) struct RootHost {
    pub(crate) spaces: Arc<AppSpaces>,
    pub(crate) allocations: ApplicationAddresses,
    pub(crate) mailbox_capacity: MailboxCapacity,
}

impl RootHost {
    /// The same host, whose mailboxes have the lanes `lanes` names. Actors
    /// created beneath one launched here inherit them.
    pub(crate) fn with_lanes(&self, lanes: CallLanes) -> Self {
        Self {
            mailbox_capacity: lanes.mailbox(self.mailbox_capacity),
            ..self.clone()
        }
    }
}

/// A behavior stack the application runtime can own: it uses `MailAddr`, has
/// no phases, and owns only `Send + 'static` state.
pub(crate) trait RootBehavior:
    BehaviorSettlements<
        Protocol: Protocol<Addr = MailAddr, Msg: Send + 'static>,
        Event: Send + 'static,
        Sends: Send + 'static,
        Error: Send + 'static,
        Birth: BirthMode<Child: Send + 'static>,
        Settlements: ClassifySettlement + Send + 'static,
        InterpretationCustody: Send + 'static,
        SourceCustody: Send + 'static,
        Ph = Never,
    > + Sized
    + Send
    + 'static
{
}

impl<B> RootBehavior for B
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr, Msg: Send + 'static>, Ph = Never>
        + Send
        + 'static,
    B::Event: Send + 'static,
    BehaviorMessage<B>: Send + 'static,
    B::Sends: Send + 'static,
    B::Error: Send + 'static,
    B::InterpretationCustody: Send + 'static,
    B::SourceCustody: Send + 'static,
    <B::Birth as BirthMode>::Child: Send + 'static,
    ActionSettlementOf<B>: ClassifySettlement + Send + 'static,
{
}

/// The position in a registered actor's event stack that accepts shutdown:
/// its outermost wrapper.
pub(crate) type Outermost = Here;

/// A root behavior whose event stack accepts the shutdown request at `Path`.
pub(crate) trait ShutdownLane<Path>: RootBehavior {
    fn request_shutdown(
        root: &Endpoint<Self::Protocol>,
        control: &Weak<ControlSender<Self::Event>>,
    ) -> Result<(), ShutdownRejection>;
}

impl<B, Path> ShutdownLane<Path> for B
where
    B: RootBehavior,
    B::Event: InjectEvent<ShutdownRequested, Path>,
{
    fn request_shutdown(
        root: &Endpoint<Self::Protocol>,
        control: &Weak<ControlSender<Self::Event>>,
    ) -> Result<(), ShutdownRejection> {
        if root.termination_observation().try_get().is_some() {
            return Err(ShutdownRejection::AlreadyStopped);
        }
        let Some(control) = control.upgrade() else {
            return Err(root.shutdown_rejection());
        };
        request_actor_shutdown(root, &control, Ingress::<ShutdownRequested, Path>::new())
    }
}

/// The host an actor with supplied interpreters launches on: the
/// application's namespaces beside the runtime that builds its interpreters.
pub(crate) type InterpretedHost<Interpreter> = (Arc<AppSpaces>, Runtime<Interpreter>);

/// A root behavior whose every action `Host` can interpret. External
/// requests need a host built by `.with_interpreter(..)`, and each created
/// child must itself be a `Send + 'static` behavior without phases.
pub(crate) trait LaunchOn<Host>: RootBehavior {
    fn launch(
        self,
        address: MailAddr,
        root: &RootHost,
        host: Arc<Host>,
    ) -> impl Future<Output = Result<RootActor<Self, ()>, SpawnError<Self, ()>>> + Send;
}

impl<B, Host> LaunchOn<Host> for B
where
    B: RootBehavior + BindActor,
    ChildBindings<B>: ChildBindingsIn<B, Host> + RetireChildTasks + Send + 'static,
    ActionInterpreter<NativeCapabilities<B, Host, NoParent, ChildBindings<B>>>:
        CommitActions<B, Retired = ()> + Send + 'static,
    Host: Hosts<B::Protocol> + NativeHost<Runtime: NativeConstruction> + Send + Sync + 'static,
{
    fn launch(
        self,
        address: MailAddr,
        root: &RootHost,
        host: Arc<Host>,
    ) -> impl Future<Output = Result<RootActor<Self, ()>, SpawnError<Self, ()>>> + Send {
        let allocations = root.allocations.clone();
        let mailbox_capacity = root.mailbox_capacity;
        spawn_registered_with(
            Hosts::<B::Protocol>::space(host.as_ref()),
            mailbox_capacity.config(),
            address,
            self,
            move |control, terminal_reports, timers, observations| {
                let bindings = ChildBindings::<B>::new_in(host.as_ref());
                ActionInterpreter::new(
                    <<Host as NativeHost>::Runtime as NativeConstruction>::capabilities::<
                        B,
                        Host,
                        ChildBindings<B>,
                    >(
                        ApplicationCapabilityInputs {
                            address,
                            actor_spaces: host,
                            allocations,
                            mailbox_capacity,
                            control,
                            timers,
                            observations,
                            terminal_reports,
                        },
                        bindings,
                    ),
                )
            },
        )
    }
}

/// One started root: its low-level endpoint and its lifecycle custody.
pub(crate) struct StartedRoot<B: RootBehavior> {
    pub(crate) endpoint: Endpoint<B::Protocol>,
    pub(crate) running: RunningActor,
}

/// Start one root behavior, whose outermost wrapper accepts shutdown, on the
/// application's own namespaces; `settle` settles its unread mailbox.
pub(crate) fn start_root<B>(
    actor: &'static str,
    behavior: B,
    settle: impl SettleUnread<B>,
    custody: &Custody,
) -> impl Future<Output = Result<StartedRoot<B>, LaunchError>> + Send
where
    B: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
{
    let host = Arc::clone(&custody.host().spaces);
    start_root_on::<_, _, Outermost>(actor, behavior, host, settle, custody)
}

/// Allocate, launch and publish one root behavior on `host`.
///
/// It returns the launch future itself: one more `async fn` around it would
/// hold `behavior` once more in every start future.
pub(crate) fn start_root_on<B, Host, Path>(
    actor: &'static str,
    behavior: B,
    host: Arc<Host>,
    settle: impl SettleUnread<B>,
    custody: &Custody,
) -> impl Future<Output = Result<StartedRoot<B>, LaunchError>> + Send
where
    B: LaunchOn<Host> + ShutdownLane<Path>,
    Host: Send + Sync + 'static,
{
    start_root_with_host::<B, Host, Path>(actor, behavior, host, settle, custody.host())
}

/// Allocate, launch and publish one root behavior on `host` using a cloned `RootHost`.
pub(crate) async fn start_root_with_host<B, Host, Path>(
    actor: &'static str,
    behavior: B,
    host: Arc<Host>,
    settle: impl SettleUnread<B>,
    root_host: &RootHost,
) -> Result<StartedRoot<B>, LaunchError>
where
    B: LaunchOn<Host> + ShutdownLane<Path>,
    Host: Send + Sync + 'static,
{
    let address = root_host
        .allocations
        .allocate()
        .map_err(LaunchError::Allocation)?;
    let RootActor {
        actor: endpoint,
        shutdown_control,
        task,
    } = behavior
        .launch(address, root_host, host)
        .await
        .map_err(launch_error)?;
    let (publication, retirement) = observe::pair();
    let reported = ReportedTask::report(task, publication, settle);
    let root = endpoint.clone();
    let running = RunningActor {
        actor,
        address,
        termination: endpoint.termination_observation(),
        mailbox: mailbox_probe(endpoint.clone()),
        node: NodeVitalSigns::Plain(ActorNodeKind::Singleton),
        request_shutdown: Arc::new(move || {
            <B as ShutdownLane<Path>>::request_shutdown(&root, &shutdown_control)
        }),
        retirement,
        join: Box::new(move |after| {
            let mut reported = reported;
            if let JoinAfter::Unwound = after {
                reported.request_retirement();
            }
            Box::pin(reported.join())
        }),
    };
    Ok(StartedRoot { endpoint, running })
}

fn launch_error<B: RootBehavior>(failure: SpawnError<B, ()>) -> LaunchError {
    match failure.into_refusal() {
        LaunchRefusal::Unallocated { behavior, reason } => {
            // A user destructor must not unwind application startup.
            let disposal = catch_unwind(AssertUnwindSafe(|| drop(behavior)));
            drop(disposal);
            LaunchError::Allocation(reason)
        }
        LaunchRefusal::Retired {
            phase,
            retirement_report,
            termination_notification,
        } => LaunchError::Actor {
            phase,
            retirement: retirement_report.with_failures(match termination_notification {
                Ok(()) => ActorFailureAssessment::NoFailuresFound,
                Err(_notification) => ActorFailureAssessment::FailuresFound,
            }),
        },
    }
}

/// Why one behavior did not start on the application runtime.
#[derive(Debug, thiserror::Error)]
pub enum LaunchError {
    /// The application's local address space is exhausted; nothing started.
    #[error("no local address could be allocated for the actor")]
    Allocation(#[source] AllocationRejection),
    /// The actor did not reach its running state.
    #[error("the actor failed to start: {phase:?}")]
    Actor {
        /// The startup phase that failed.
        phase: LaunchPhase,
        /// The runtime's joined assessment of the failed actor.
        retirement: ActorRetirementReport,
    },
}

impl LaunchError {
    pub(crate) fn of(self, actor: &'static str) -> StartupRefusal {
        match self {
            Self::Allocation(rejection) => StartupRefusal::Allocation { actor, rejection },
            Self::Actor { phase, retirement } => StartupRefusal::Actor {
                actor,
                phase,
                retirement,
            },
        }
    }
}
