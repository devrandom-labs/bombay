//! One application: registered actors on a shared local runtime.

mod actor;
#[cfg(feature = "durable")]
mod aggregate;
mod answer;
mod batch_pool;
pub mod blocking;
mod call_error;
pub mod calls;
mod circuit_breaker;
mod custody;
#[cfg(feature = "durable")]
pub(crate) mod durable_state;
mod dynamic_supervisor;
mod endpoint;
#[cfg(feature = "durable")]
pub(crate) mod follower;
#[cfg(feature = "axum")]
mod http;
mod identity;
mod inspect;
#[cfg(feature = "durable")]
pub(crate) mod job_queue;
mod keyed_pool;
mod lifecycle;
#[cfg(feature = "remote")]
mod mesh_identity;
#[cfg(feature = "remote")]
mod mesh_pool;
mod open_app;
mod periodic;
mod pool;
mod pool_job;
mod pool_lifecycle;
#[cfg(feature = "durable")]
pub(crate) mod projection;
#[cfg(feature = "durable")]
pub(crate) mod projection_sink;
mod pubsub;
mod rate_limited;
mod registration;
#[cfg(feature = "remote")]
mod remote;
#[cfg(feature = "remote")]
mod remote_refs;
#[cfg(feature = "remote")]
mod remote_topic;
#[cfg(feature = "remote")]
mod remote_topic_actor;
mod rollback;
mod root;
mod routed;
mod running_app;
pub(crate) mod runtime;
#[cfg(feature = "durable")]
pub(crate) mod saga;
#[cfg(all(feature = "remote", feature = "durable"))]
mod shard_transport;
mod shutdown_budget;
#[cfg(not(any(target_os = "ios", target_os = "android")))]
pub(crate) mod signal;
pub(crate) mod snapshot;
mod stash;
#[cfg(feature = "durable")]
pub(crate) mod state_table;
#[cfg(feature = "durable")]
mod store_claim;
mod store_state;
mod supervision;
mod supervisor_group;
#[cfg(feature = "durable")]
pub(crate) mod table_projection;
#[cfg(any(feature = "durable", feature = "remote"))]
mod task_stop;
pub mod time;
#[cfg(all(feature = "remote", feature = "durable"))]
mod topic_producer;
#[cfg(feature = "durable")]
mod transaction;
mod virtual_actors;
mod vital_signs;

pub use crate::interface::{
    ActorInterface, ApplicationClient, ApplicationSender, ClientTargetError, ExternalActor,
    ExternalActorError, ExternalTarget,
};
pub use crate::local::mailbox::{MailboxCapacity, MailboxCapacityError};
pub use actor::{
    ActorRef, BehaviorOf, CallDispatch, CallLanes, CastCalls, FlowCalls, ForwardCalls,
    LocalCallError, LocalClient, LocalTrySendError, MessageOf, MethodActor, MethodCalls,
    MethodEvent, ProtocolOf, RegisteredActor, TryTellCalls,
};
#[cfg(feature = "durable")]
pub use aggregate::{AggregateHosting, IntoAggregateHosting};
pub use answer::{
    ActorAnswer, ActorContinuation, Answer, CallReply, IntoMethodAnswer, PipeRefusal, ReplyHandle,
};
pub use batch_pool::{BatchCalls, BatchPooled, BatchedCall};
pub use circuit_breaker::{
    BreakerAdmitError, BreakerCompletion, BreakerHosting, BreakerHostingError, BreakerPermit,
    BreakerRef, BreakerReportError, BreakerSendError, BreakerTrySendError, MAX_BREAKER_DURATION,
};
pub use dynamic_supervisor::{
    ChildNotReady, DynamicStopError, DynamicSupervisorError, DynamicSupervisorPolicy,
    DynamicSupervisorRef, StartedChild,
};
pub use endpoint::EndpointRef;
#[cfg(feature = "axum")]
pub use http::ServeError;
#[cfg(all(feature = "axum", not(any(target_os = "ios", target_os = "android"))))]
pub use http::SignalServeError;
pub use identity::{ApplicationIdentity, NoIdentity};
#[cfg(feature = "durable")]
pub use inspect::FollowerSnapshot;
pub use inspect::{
    ActorNodeKind, ActorNodeSnapshot, ActorNodeStatus, ApplicationStopState, EntityFamilyKind,
    EntityFamilySnapshot, GroupMemberSnapshot, MailboxSnapshot, SupervisionTreeReader,
    SupervisionTreeSnapshot,
};
pub use keyed_pool::{KeyRetentionPolicy, KeyedPoolRef, KeyedPooled};
pub use lifecycle::{ShutdownError, ShutdownSignal, StopHandle};
#[cfg(feature = "remote")]
pub use mesh_identity::{HasIdentity, MeshDialer};
pub use open_app::{CyclicActors, OpenApp};
pub use periodic::{InitialTick, PeriodicActor, TickAction};
pub use pool::{FairPooled, OverloadPolicy, Pooled};
pub use pubsub::{PubSubError, PubSubHosting, PubSubRef, PubSubSubscription, Published};
pub use rate_limited::{FlowOf, RateLimited};
pub use registration::{Registration, StartupError};
#[cfg(feature = "remote")]
pub use remote::{
    DispatchError, Exposed, ExposedKeyed, KeyedActorTarget, KeyedRemoteActor, RemoteActor,
    RemoteFanOutActor,
};
#[cfg(feature = "remote")]
pub use remote_refs::{
    FanOutCallOptions, RemoteCallOptions, RemoteFanOutProtocol, RemoteFanOutRef, RemoteProtocol,
    RemoteRef,
};
#[cfg(feature = "remote")]
pub use remote_topic::{MeshTopics, TopicServiceError};
#[cfg(feature = "remote")]
pub use remote_topic_actor::{IgnoredNotices, TopicAction, TopicActor, TopicNotice};
pub use root::LaunchError;
pub use running_app::RunningApp;
#[cfg(feature = "durable")]
pub use saga::{QueuedSagaHosting, SagaWithQueue};
pub use shutdown_budget::{ShutdownBudget, ShutdownBudgetError};
pub use stash::{StashingActor, UnstashedCalls};
#[cfg(feature = "durable")]
pub use store_state::HasStore;
pub use store_state::{ApplicationStore, NoStore};
pub use supervision::Supervised;
pub use supervisor_group::{
    Declared, EmptySupervisorGroup, FirstMember, FromFactory, FromGroup, GroupContext, GroupMember,
    GroupRoster, HasPeer, MorePeers, NextMember, NoMembers, OnePeer, SupervisionStrategy,
    SupervisorGroup, SupervisorGroupRef,
};
#[cfg(all(feature = "remote", feature = "durable"))]
pub use topic_producer::{TopicEvent, TopicProducer, TopicProducerHosting};
#[cfg(feature = "remote")]
pub use virtual_actors::ExposedVirtualActors;
pub use virtual_actors::{
    DefaultVirtualFactory, LedgerOverflow, VirtualActorFactory, VirtualActorPolicy,
    VirtualActorRecovery, VirtualActors, VirtualActorsSpec,
};

use core::any::type_name;
use core::fmt;

use behavior::Protocol;

use crate::address::{ApplicationAddresses, MailAddr};
use custody::Unjoined;
pub(crate) use custody::{Custody, JoinAfter, Retired, RunningActor};

/// An application under construction: its runtime limits, the store its durable families
/// live in, and the identity it joins its mesh with.
///
/// [`begin`](Self::begin) starts it, [`open`](Self::open) opens the store and the mesh
/// session and gives an [`OpenApp`]. Each registration on that returns the handle of what
/// it started, and [`OpenApp::ready`] lets peers in and gives the [`RunningApp`].
///
/// ```
/// use bombay::prelude::*;
///
/// #[derive(Default)]
/// struct Counter {
///     value: u64,
/// }
///
/// #[bombay::actor]
/// impl Counter {
///     const fn increment(&mut self) -> u64 {
///         self.value += 1;
///         self.value
///     }
/// }
///
/// #[bombay::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     let mut app = App::begin().open().await?;
///     let counter = app.actor(Counter::default()).await?;
///     let running = app.ready().await?;
///     assert_eq!(counter.increment().await?, 1);
///     running.shutdown().await?;
///     Ok(())
/// }
/// ```
#[must_use = "an application runs nothing until it is opened"]
pub struct App<StoreState = NoStore, IdentityState = NoIdentity> {
    store: StoreState,
    identity: IdentityState,
    allocations: ApplicationAddresses,
    mailbox_capacity: MailboxCapacity,
    shutdown_budget: ShutdownBudget,
}

impl App {
    /// Begin an application with no store, no identity and the default limits.
    pub fn begin() -> Self {
        Self {
            store: NoStore,
            identity: NoIdentity,
            allocations: ApplicationAddresses::new(),
            mailbox_capacity: MailboxCapacity::default(),
            shutdown_budget: ShutdownBudget::default(),
        }
    }
}

impl<StoreState, IdentityState> App<StoreState, IdentityState> {
    /// Bound every actor mailbox this application creates.
    pub const fn mailbox_capacity(mut self, capacity: MailboxCapacity) -> Self {
        self.mailbox_capacity = capacity;
        self
    }

    /// Bound how long retirement may take, instead of
    /// [`ShutdownBudget::standard`].
    ///
    /// What has not retired by then is abandoned and named by
    /// [`ShutdownReport::abandoned`](crate::ShutdownReport::abandoned), which makes the
    /// shutdown unclean.
    pub const fn shutdown_budget(mut self, budget: ShutdownBudget) -> Self {
        self.shutdown_budget = budget;
        self
    }

    /// Establish one external mailbox that receives protocol `P`, before the
    /// application opens.
    ///
    /// It has the mailbox capacity selected so far and belongs to the application this
    /// value opens.
    ///
    /// # Errors
    /// Returns the application's address-allocation rejection.
    pub fn external<P>(&self) -> Result<ExternalActor<P>, ExternalActorError>
    where
        P: Protocol<Addr = MailAddr>,
        P::Msg: Send,
    {
        ExternalActor::establish(&self.allocations, self.mailbox_capacity)
    }

    #[cfg(feature = "durable")]
    fn with_store<Next>(self, store: Next) -> App<Next, IdentityState> {
        App {
            store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
            shutdown_budget: self.shutdown_budget,
        }
    }

    #[cfg(feature = "remote")]
    fn with_identity<Next>(self, identity: Next) -> App<StoreState, Next> {
        App {
            store: self.store,
            identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
            shutdown_budget: self.shutdown_budget,
        }
    }
}

impl<StoreState, IdentityState> fmt::Debug for App<StoreState, IdentityState> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("App")
            .field("store", &type_name::<StoreState>())
            .field("identity", &type_name::<IdentityState>())
            .field("mailbox_capacity", &self.mailbox_capacity)
            .field("shutdown_budget", &self.shutdown_budget)
            .finish_non_exhaustive()
    }
}

pub(crate) fn actor_name<A>() -> &'static str {
    type_name::<A>()
}
