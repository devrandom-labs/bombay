//! Launch of one application-registered actor on the shared local runtime.

use core::future::Future;
use std::sync::{Arc, Weak};

use behavior::{
    BehaviorBase, BehaviorMessage, BehaviorSettlements, BirthMode, ChildOccurrenceProduct,
    ClassifySettlement, Here, Ingress, InjectEvent, Never, Protocol,
};
use behavior_actors::{ShutdownRejection, ShutdownRequested};
use communication::{Config, ControlSender};

use crate::address::{ApplicationAddresses, MailAddr};
use crate::capabilities::children::{
    ChildBindings, ChildBindingsIn, RetireChildTasks, RuntimeChildBindings,
};
use crate::capabilities::interpreters::{
    NativeCapabilities, NativeConstruction, NativeHost, Runtime,
};
use crate::capabilities::{ActionInterpreter, ApplicationCapabilityInputs, NoParent};
use crate::launch::{RootActor, SpawnError, spawn_registered_with};
use crate::local::endpoint::{ActorRef as Endpoint, request_actor_shutdown};
use crate::local::mailbox::MailboxCapacity;
use crate::local::settlement::{ActionSettlementOf, CommitActions};
use crate::topology::{AppSpaces, Hosts};

/// The shared runtime resources every registered actor launches on.
pub(crate) struct RootHost {
    pub(crate) spaces: Arc<AppSpaces>,
    pub(crate) allocations: ApplicationAddresses,
    pub(crate) mailbox_capacity: MailboxCapacity,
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
        + BehaviorBase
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
    B: RootBehavior,
    <B::Birth as BirthMode>::Child: ChildOccurrenceProduct<RuntimeChildBindings>,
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
            Config::new(mailbox_capacity.get()),
            address,
            self,
            #[cfg(feature = "remote")]
            root.allocations.downgrade(),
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
