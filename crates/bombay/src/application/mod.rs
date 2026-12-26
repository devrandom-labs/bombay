//! One application: registered actors on a shared local runtime.

mod actor;
#[cfg(feature = "durable")]
mod aggregate;
mod answer;
pub mod blocking;
#[cfg(feature = "durable")]
mod durable_drivers;
mod dynamic_supervisor;
mod endpoint;
#[cfg(feature = "axum")]
mod http;
mod identity;
mod keyed_pool;
mod lifecycle;
mod periodic;
mod pool;
mod registration;
#[cfg(feature = "remote")]
mod remote;
#[cfg(all(feature = "remote", feature = "durable"))]
mod remote_fault;
#[cfg(feature = "remote")]
mod remote_refs;
#[cfg(feature = "remote")]
mod remote_topic;
#[cfg(feature = "remote")]
mod remote_topic_actor;
mod root;
pub(crate) mod runtime;
#[cfg(not(any(target_os = "ios", target_os = "android")))]
pub(crate) mod signal;
pub(crate) mod snapshot;
mod startup_context;
mod subsystem;
mod supervision;
pub mod time;
mod virtual_actors;

pub use crate::interface::{
    ActorInterface, ApplicationClient, ApplicationSender, ClientTargetError, ExternalActor,
    ExternalActorError, ExternalTarget,
};
pub use crate::local::mailbox::{MailboxCapacity, MailboxCapacityError};
pub use actor::{
    ActorRef, BehaviorOf, CastCalls, ForwardCalls, LocalCallError, LocalClient, LocalTrySendError,
    MessageOf, MethodActor, MethodCalls, MethodEvent, ProtocolOf, RegisteredActor, TryTellCalls,
};
#[cfg(feature = "durable")]
pub use aggregate::{AggregateHosting, AggregateRegistration, HasAggregate, HostedAggregate};
pub use answer::{
    ActorAnswer, ActorContinuation, Answer, CallReply, IntoMethodAnswer, ReplyHandle,
};
#[cfg(feature = "durable")]
pub use durable_drivers::{
    ConfiguredOutboxDriver, ConfiguredReminderDriver, NoOutboxDriver, NoReminderDriver,
};
pub use dynamic_supervisor::{
    DynamicStopError, DynamicSupervisorEntry, DynamicSupervisorError, DynamicSupervisorKey,
    DynamicSupervisorPolicy, DynamicSupervisorRef, HasDynamicSupervisor, StartedChild,
};
pub use endpoint::EndpointRef;
#[cfg(all(feature = "axum", not(any(target_os = "ios", target_os = "android"))))]
pub use http::SignalServeError;
#[cfg(feature = "axum")]
pub use http::{LocalHttp, NoExposedActors, ServeError};
pub use identity::ApplicationIdentity;
pub use keyed_pool::{
    HasKeyedPool, KeyRetentionPolicy, KeyedPoolRef, KeyedPoolRegistration, KeyedPooled,
};
pub use lifecycle::{AppLifecycle, PreparedApp, ShutdownSignal};
pub use periodic::{InitialTick, PeriodicActor, TickAction};
pub use pool::{OverloadPolicy, Pooled};
pub use registration::{ActorRegistration, HasActor, Registration, Registrations, StartupError};
#[cfg(feature = "remote")]
pub use remote::{
    ConfiguredIdentity, DispatchError, Exposed, ExposedKeyed, ExposedRegistration,
    KeyedActorTarget, KeyedRemoteActor, Meshed, RemoteActor, RemoteFanOutActor,
};
#[cfg(feature = "remote")]
pub use remote_refs::{RemoteFanOutProtocol, RemoteFanOutRef, RemoteProtocol, RemoteRef};
#[cfg(feature = "remote")]
pub use remote_topic::{
    HasTopicPublisher, TopicPublisherApp, TopicPublisherKey, TopicPublisherRegistration,
};
#[cfg(feature = "remote")]
pub use remote_topic_actor::{
    IgnoredNotices, TopicAction, TopicActor, TopicActorRegistration, TopicNotice,
};
pub use root::LaunchError;
pub use startup_context::{DeferredApp, DeferredRegistration, StartupContext};
pub use subsystem::{AppSubsystem, Built, BuiltApp, StartupBuilder};
pub use supervision::Supervised;
#[cfg(feature = "remote")]
pub use virtual_actors::ExposedVirtualActors;
pub use virtual_actors::{
    DefaultVirtualFactory, HasVirtualActors, VirtualActorFactory, VirtualActorPolicy,
    VirtualActorRecovery, VirtualActors, VirtualActorsKey, VirtualActorsRegistration,
    VirtualActorsSpec,
};

use core::any::type_name;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::Pin;
#[cfg(feature = "durable")]
use core::sync::atomic::AtomicBool;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use behavior::Protocol;
use behavior_actors::ShutdownRejection;
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::task::JoinError;

use crate::address::{ApplicationAddresses, MailAddr};
#[cfg(feature = "durable")]
use crate::durable::{IntoEventStore, StoreOf};
use crate::entity::EntityHost;
use crate::interface::call_target;
use crate::launch::ReportedJoin;
use crate::local::endpoint::ActorRef as Endpoint;
use crate::local::reply::{ApplicationCallResult, Reply};
use crate::observe::Observation;
use crate::terminal::RetiredFamily;
use crate::terminal::{
    ActorNotificationReceipts, RetiredActor, RetirementNotificationError, ShutdownReport,
    UnreadMail,
};
use crate::termination::{
    ActorFailureAssessment, ActorRetirementReport, RetirementAssessment, Termination,
};
use crate::topology::AppSpaces;
use identity::{AppIdentity, CloseFailure, exposure_refused};
#[cfg(feature = "durable")]
use registration::RegisteredStreamScope;
use registration::{Launch, SelectActor, StartRegistrations};
use root::{RootBehavior, RootHost};

/// An application under construction: the actors and aggregates it will run
/// and, with the `durable` feature, the store its aggregates live in.
///
/// Each [`actor`](Self::actor) call extends the type, so the started
/// [`RunningApp`] looks every registration up at compile time. With the
/// `remote` feature, `App::identity` joins the application to
/// its deployment's mTLS mesh.
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let app = bombay::App::new().start().await?;
/// app.shutdown().await?;
/// # Ok(())
/// # }
/// ```
#[must_use = "an application runs nothing until it is started"]
pub struct App<Actors = (), Store = (), Identity = ()> {
    actors: Actors,
    store: Store,
    identity: Identity,
    allocations: ApplicationAddresses,
    mailbox_capacity: MailboxCapacity,
}

impl App {
    /// Begin an application with no actors and the default mailbox capacity.
    pub fn new() -> Self {
        Self {
            actors: (),
            store: (),
            identity: (),
            allocations: ApplicationAddresses::new(),
            mailbox_capacity: MailboxCapacity::default(),
        }
    }
}

#[cfg(feature = "durable")]
impl<Actors, Identity> App<Actors, (), Identity> {
    /// Host this application's aggregates on one Mnesis event store.
    ///
    /// Accepts a raw backend such as `InMemoryStore`, a `mnesis_store::Store`,
    /// or a [`StoreConfig`](crate::durable::StoreConfig) for a custom codec,
    /// capacity or shared [`Namespace`](crate::durable::Namespace). When more
    /// than one aggregate is registered on the same store, give each its own
    /// family name with [`Hosted::family`](crate::durable::Hosted::family) (or
    /// its own [`Hosted::namespace`](crate::durable::Hosted::namespace)).
    /// `Kind` is always inferred.
    pub fn store<S, Kind>(self, store: S) -> App<Actors, StoreOf<S, Kind>, Identity>
    where
        S: IntoEventStore<Kind>,
    {
        App {
            actors: self.actors,
            store: store.into_config().configure(),
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
        }
    }
}

impl<Actors, Store, Identity> App<Actors, Store, Identity> {
    /// Bound every actor mailbox this application creates.
    pub const fn mailbox_capacity(mut self, capacity: MailboxCapacity) -> Self {
        self.mailbox_capacity = capacity;
        self
    }

    /// Establish one external mailbox that receives protocol `P`, before the
    /// application starts.
    ///
    /// Use it when a registered actor or an outgoing client needs the
    /// mailbox's recipient at construction. It has the mailbox capacity
    /// selected so far and belongs to the application this value starts.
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

    /// Register one actor, pool, supervised actor or, after `App::store`,
    /// one `#[mnesis::aggregate]`.
    ///
    /// Registrations start in call order and retire in reverse order. An
    /// aggregate is hosted as one serialized actor per ID, activated on its
    /// first call. `Kind` is always inferred.
    pub fn actor<R, Kind>(self, registration: R) -> App<(R::Entry, Actors), Store, Identity>
    where
        R: Registration<Store, Identity, Kind>,
        Identity: ApplicationIdentity,
    {
        App {
            actors: (registration.entry(&self.store), self.actors),
            store: self.store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
        }
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors, Store, Identity> App<Actors, Store, Identity>
where
    Actors: Registrations<Identity>,
    Identity: AppIdentity,
{
    async fn start_with_exposure(
        actors: Actors,
        identity: Identity,
        allocations: ApplicationAddresses,
        mailbox_capacity: MailboxCapacity,
        exposure: StartupExposure,
    ) -> Result<RunningApp<Actors, Store, Identity>, StartupError> {
        let executor = Handle::try_current().map_err(StartupError::NoRuntime)?;
        if let Err(refusal) = actors.check_entries() {
            return Err(refusal.after_retiring(Retired::empty()));
        }
        let mut mesh = identity.open().await?;
        if matches!(exposure, StartupExposure::Defer) {
            Identity::set_exposure_deferred(&mesh, true);
        }
        let (stop, _unobserved) = watch::channel(false);
        let (terminations, _unobserved) = watch::channel(Vec::new());
        let mut custody = Custody {
            entities: EntityHost {
                allocations: allocations.clone(),
                executor,
                mailbox_capacity,
                #[cfg(feature = "durable")]
                identity: Identity::host_identity(&mesh),
            },
            host: RootHost {
                spaces: Arc::new(AppSpaces::default()),
                allocations,
                mailbox_capacity,
            },
            actors: Vec::new(),
            internal_pre_family: Vec::new(),
            internal_post_family: Vec::new(),
            families: Vec::new(),
            #[cfg(feature = "durable")]
            claimed_stream_scopes: Vec::new(),
            #[cfg(feature = "durable")]
            store_faulted: Arc::new(AtomicBool::new(false)),
            #[cfg(feature = "durable")]
            mesh_withdraw_tx: None,
            stop,
            terminations,
        };
        #[cfg(feature = "durable")]
        if actors.needs_fault_withdrawal() {
            match Identity::fault_withdraw_hook(&mesh, &mut custody).await {
                Ok(tx) => custody.mesh_withdraw_tx = tx,
                Err(refusal) => {
                    let _closed = Identity::close(mesh).await;
                    return Err(refusal.after_retiring(custody.retire().await));
                }
            }
        }
        let actors = match actors.start_with_identity(&mut custody, &mesh).await {
            Ok(actors) => actors,
            Err(refusal) => {
                // Close the opened mesh before any started actor retires. The
                // startup error reports the actor refusal; a close failure
                // after it changes nothing the caller can act on.
                let _closed = Identity::close(mesh).await;
                return Err(refusal.after_retiring(custody.retire().await));
            }
        };
        if matches!(exposure, StartupExposure::Immediate)
            && let Err(refusal) = Identity::expose::<Actors>(&mut mesh, &actors).await
        {
            // Every route declared so far is withdrawn and its accepted calls
            // answered before any actor retires. The startup error reports
            // the refusal; a close failure after it changes nothing the
            // caller can act on.
            let _closed = Identity::close(mesh).await;
            return Err(exposure_refused(refusal, custody.retire().await));
        }
        Ok(RunningApp {
            custody,
            actors,
            mesh,
            store: PhantomData,
        })
    }

    /// Start every registration in order on the current Tokio runtime without
    /// declaring or advertising `.expose()` / `.expose_keyed()` remote mesh
    /// routes yet.
    ///
    /// Call [`PreparedApp::expose_mesh`] once local startup work (such as
    /// durable reconciliation or cache warming) succeeds, or
    /// [`PreparedApp::shutdown`] to retire cleanly without ever accepting
    /// inbound mesh RPCs.
    ///
    /// # Errors
    /// Returns [`StartupError::NoRuntime`] outside a Tokio runtime, or the
    /// first registration that did not start. Otherwise everything that had
    /// already started is shut down and joined before this returns.
    pub fn start_unexposed(
        self,
    ) -> impl Future<Output = Result<PreparedApp<Actors, Store, Identity>, StartupError>> + Send
    {
        let Self {
            actors,
            store: _,
            identity,
            allocations,
            mailbox_capacity,
        } = self;
        async move {
            let inner = Self::start_with_exposure(
                actors,
                identity,
                allocations,
                mailbox_capacity,
                StartupExposure::Defer,
            )
            .await?;
            Ok(PreparedApp { inner })
        }
    }

    /// Start every registration in order on the current Tokio runtime.
    ///
    /// With an `App::identity`, the mesh session opens first and
    /// every exposed actor's route is declared once all actors started.
    ///
    /// # Errors
    /// Returns [`StartupError::NoRuntime`] outside a Tokio runtime, or the
    /// first registration that did not start. A repeated actor or aggregate
    /// type, or a pool of zero workers, is refused before anything starts.
    /// Otherwise everything that had already started is shut down and joined
    /// before this returns; its evidence travels in the error.
    pub fn start(
        self,
    ) -> impl Future<Output = Result<RunningApp<Actors, Store, Identity>, StartupError>> + Send
    {
        let Self {
            actors,
            store: _,
            identity,
            allocations,
            mailbox_capacity,
        } = self;
        Self::start_with_exposure(
            actors,
            identity,
            allocations,
            mailbox_capacity,
            StartupExposure::Immediate,
        )
    }
}

/// Whether [`App::start_with_exposure`] declares remote mesh routes immediately.
enum StartupExposure {
    Defer,
    Immediate,
}

impl Default for App {
    fn default() -> Self {
        Self::new()
    }
}

impl<Actors, Store, Identity> fmt::Debug for App<Actors, Store, Identity> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("App")
            .field("actors", &type_name::<Actors>())
            .field("store", &type_name::<Store>())
            .field("identity", &type_name::<Identity>())
            .field("mailbox_capacity", &self.mailbox_capacity)
            .finish_non_exhaustive()
    }
}

pub(crate) type ShutdownRequest = Arc<dyn Fn() -> Result<(), ShutdownRejection> + Send + Sync>;
pub(crate) type FamilyRetiring =
    Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = RetiredFamily> + Send>> + Send + Sync>;
type ActorJoin =
    Box<dyn FnOnce(JoinAfter) -> Pin<Box<dyn Future<Output = ReportedJoin> + Send>> + Send + Sync>;

/// How the actor being joined was asked to stop.
pub(crate) enum JoinAfter {
    /// Its shutdown request was submitted or found it already stopping.
    ShutdownRequest,
    /// Its shutdown request unwound, which proves no submission; the join
    /// requests owner cancellation so it cannot wait forever.
    Unwound,
}

/// One started registration's lifecycle custody.
pub(crate) struct RunningActor {
    pub(crate) actor: &'static str,
    pub(crate) address: MailAddr,
    pub(crate) request_shutdown: ShutdownRequest,
    pub(crate) termination: Observation<Termination<MailAddr>>,
    pub(crate) retirement: Observation<ActorRetirementReport>,
    pub(crate) join: ActorJoin,
}

/// The runtime resources and lifecycle custody of one application, whatever
/// it registered.
pub(crate) struct Custody {
    host: RootHost,
    /// What every hosted entity or aggregate family runs on.
    entities: EntityHost,
    /// Every started root in start order; retirement walks it backwards.
    actors: Vec<RunningActor>,
    /// Supervised runtime custodians that retire after user actors and before aggregate families.
    internal_pre_family: Vec<RunningActor>,
    /// Supervised runtime custodians that retire after aggregate families.
    internal_post_family: Vec<RunningActor>,
    /// Every hosted entity or aggregate family in start order; retires after every actor.
    families: Vec<FamilyRetiring>,
    /// Claimed aggregate stream scopes across eager and `actor_with` registrations.
    #[cfg(feature = "durable")]
    claimed_stream_scopes: Vec<RegisteredStreamScope>,
    /// Latched when a hosted store escalates under `StoreFaultEscalation::FailClosedShutdown` (`B5`).
    #[cfg(feature = "durable")]
    store_faulted: Arc<AtomicBool>,
    /// Optional mesh discovery withdrawal trigger for `FailClosedShutdown` (`B5`).
    #[cfg(feature = "durable")]
    mesh_withdraw_tx: Option<tokio::sync::mpsc::Sender<()>>,
    /// Latched once any `StopHandle` requests the stop.
    pub(crate) stop: watch::Sender<bool>,
    /// The termination of every tracked actor, for signals taken before it started.
    terminations: watch::Sender<Vec<Observation<Termination<MailAddr>>>>,
}

impl Custody {
    pub(crate) fn shutdown_signal(&self) -> ShutdownSignal {
        ShutdownSignal::observing(&self.stop, &self.terminations)
    }

    pub(crate) const fn host(&self) -> &RootHost {
        &self.host
    }

    pub(crate) const fn entities(&self) -> &EntityHost {
        &self.entities
    }

    /// Own one started root's lifecycle.
    pub(crate) fn track(&mut self, actor: RunningActor) {
        self.terminations
            .send_modify(|terminations| terminations.push(actor.termination.clone()));
        self.actors.push(actor);
    }

    /// Own one internal runtime custodian retiring before aggregate families.
    #[cfg(feature = "durable")]
    pub(crate) fn track_internal_pre_family(&mut self, actor: RunningActor) {
        self.internal_pre_family.push(actor);
    }

    /// Own one internal runtime custodian retiring after aggregate families.
    #[cfg(all(feature = "durable", feature = "remote"))]
    pub(crate) fn track_internal_post_family(&mut self, actor: RunningActor) {
        self.internal_post_family.push(actor);
    }

    #[cfg(feature = "durable")]
    pub(crate) fn attach_store_fault_monitor(
        &self,
        monitor: &crate::durable::fault_escalation::StoreFaultMonitor,
    ) {
        monitor.attach_app_custody(
            &self.stop,
            &self.store_faulted,
            self.mesh_withdraw_tx.as_ref(),
        );
    }

    /// Own one hosted entity or aggregate family's retirement.
    pub(crate) fn retire_family(&mut self, retire: FamilyRetiring) {
        self.families.push(retire);
    }

    #[cfg(feature = "durable")]
    pub(crate) fn claim_stream_scope(
        &mut self,
        claimed: RegisteredStreamScope,
    ) -> Result<(), registration::StartupRefusal> {
        if let Some(existing) = self
            .claimed_stream_scopes
            .iter()
            .find(|prior| prior.scope == claimed.scope)
        {
            return Err(registration::StartupRefusal::SharedStreamSpace {
                first: existing.aggregate,
                second: claimed.aggregate,
            });
        }
        self.claimed_stream_scopes.push(claimed);
        Ok(())
    }

    async fn retire(self) -> Retired {
        let mut rows = Vec::with_capacity(self.actors.len());
        let mut unjoined = None;
        let mut internal_failures = ActorFailureAssessment::NoFailuresFound;
        for running in self.actors.into_iter().rev() {
            let retired_row = Self::retire_one_actor(running, &mut unjoined).await;
            rows.push(retired_row);
        }
        rows.reverse();
        for running in self.internal_pre_family.into_iter().rev() {
            let retired_row = Self::retire_one_actor(running, &mut unjoined).await;
            internal_failures = internal_failures.combine(retired_row.retirement().failures());
        }
        let report = ShutdownReport::new(rows);
        // Families retire after every actor that could still address them.
        let report = {
            let mut families = Vec::with_capacity(self.families.len());
            for retire in self.families.into_iter().rev() {
                families.push(retire().await);
            }
            families.reverse();
            report.with_families(families)
        };
        for running in self.internal_post_family.into_iter().rev() {
            let retired_row = Self::retire_one_actor(running, &mut unjoined).await;
            internal_failures = internal_failures.combine(retired_row.retirement().failures());
        }
        Retired {
            report,
            unjoined,
            internal_failures,
        }
    }

    async fn retire_one_actor(
        running: RunningActor,
        unjoined: &mut Option<Unjoined>,
    ) -> RetiredActor {
        // A registered mailbox waker can unwind the request; the actor is
        // still joined and every earlier actor still retires.
        let (request, after) = match catch_unwind(AssertUnwindSafe(|| (running.request_shutdown)()))
        {
            // Already stopping or stopped is the state this request asks for.
            Ok(
                Ok(())
                | Err(ShutdownRejection::AlreadyStopping | ShutdownRejection::AlreadyStopped),
            ) => (
                ActorFailureAssessment::NoFailuresFound,
                JoinAfter::ShutdownRequest,
            ),
            Err(_waker_panic) => (ActorFailureAssessment::FailuresFound, JoinAfter::Unwound),
        };
        let ReportedJoin {
            joined,
            notifications,
            unread,
        } = (running.join)(after).await;
        let published = running.retirement.try_get();
        let (disposal, join_error) = match joined {
            Ok(Ok(())) => (ActorFailureAssessment::NoFailuresFound, None),
            Ok(Err(actor_task)) => (ActorFailureAssessment::FailuresFound, Some(actor_task)),
            Err(error) if published.is_none() && unjoined.is_none() => {
                *unjoined = Some(Unjoined {
                    actor: running.actor,
                    address: running.address,
                    error,
                });
                (ActorFailureAssessment::FailuresFound, None)
            }
            Err(error) => (ActorFailureAssessment::FailuresFound, Some(error)),
        };
        let retirement = published
            .unwrap_or_else(|| {
                ActorRetirementReport::new(
                    RetirementAssessment::NotEstablished,
                    ActorFailureAssessment::Incomplete,
                )
            })
            .with_failures(disposal.combine(request));
        let notifications = notifications.unwrap_or_else(|error| ActorNotificationReceipts {
            termination: Err(RetirementNotificationError::ReceiptClosed {
                error: error.clone(),
            }),
            retirement: Err(RetirementNotificationError::ReceiptClosed { error }),
        });
        RetiredActor::new(
            running.actor,
            running.address,
            retirement,
            notifications,
            unread.unwrap_or_else(|_lost| UnreadMail::lost()),
            join_error,
        )
    }
}

/// A started application: typed access to its actors and its shutdown.
///
/// Dropping this value without [`shutdown`](Self::shutdown) cancels every
/// actor without waiting for retirement.
#[must_use = "a running application retires its actors only through shutdown"]
#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
pub struct RunningApp<Actors: StartRegistrations = (), Store = (), Identity: AppIdentity = ()> {
    custody: Custody,
    actors: <Actors as StartRegistrations>::Running,
    /// [`shutdown`](RunningApp::shutdown) withdraws every route, answering
    /// accepted calls, and closes the mesh session before any actor retires.
    mesh: Identity::Running,
    store: PhantomData<fn() -> Store>,
}

/// A cloneable request to stop a running application's serving loop.
///
/// Requesting a stop resolves [`RunningApp::stopped`]; it does not itself
/// shut any actor down.
#[derive(Clone, Debug)]
pub struct StopHandle {
    pub(crate) requested: watch::Sender<bool>,
}

impl StopHandle {
    /// Request the stop. The request is latched: every waiter, earlier or
    /// later, observes it.
    pub fn stop(&self) {
        self.requested.send_replace(true);
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors: StartRegistrations, Store, Identity: AppIdentity> RunningApp<Actors, Store, Identity> {
    /// The typed reference of registered actor `A`.
    ///
    /// Name the actor in the binding and the compiler infers the rest:
    ///
    /// ```
    /// # use bombay::prelude::*;
    /// # #[derive(Default)]
    /// # struct Counter {
    /// #     value: u64,
    /// # }
    /// # #[bombay::actor]
    /// # impl Counter {
    /// #     const fn value(&self) -> u64 {
    /// #         self.value
    /// #     }
    /// # }
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let app = App::new().actor(Counter::default()).start().await?;
    /// let counter: ActorRef<Counter> = app.actor();
    /// assert_eq!(counter.value().await?, 0);
    /// # app.shutdown().await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// `Index`, the position of `A` among the registrations, is always
    /// inferred, so the turbofish form is `app.actor::<Counter, _>()`.
    /// Looking up an actor the application did not register does not compile.
    #[must_use]
    pub fn actor<A, Index>(&self) -> ActorRef<A>
    where
        A: RegisteredActor,
        Actors: HasActor<A, Index>,
    {
        ActorRef::new(
            <Actors as SelectActor<A, Index>>::started(&self.actors)
                .client
                .clone(),
        )
    }

    /// Call one actor recipient and wait for its
    /// correlated answer.
    ///
    /// Polling allocates one fresh caller identity before `build` receives the
    /// attempt's [`Reply`]. The call stays pending while the responder retains
    /// the token; select a deadline with `bombay::time::timeout`, whose expiry
    /// proves nothing about execution.
    ///
    /// # Errors
    /// Returns the uninvoked builder on allocation exhaustion, the target's
    /// own admission refusal with the complete original command, or
    /// [`crate::CallError::Declined`].
    pub fn call_to<'call, Target, Value, Build>(
        &'call self,
        target: &'call Target,
        build: Build,
    ) -> impl Future<Output = ApplicationCallResult<Value, Build, Target::Error>>
    + Send
    + use<'call, Actors, Store, Identity, Target, Value, Build>
    where
        Target: ExternalTarget + Sync,
        Value: Send,
        Build: FnOnce(Reply<Value>) -> Target::Message + Send,
    {
        call_target(&self.custody.host.allocations, target, build)
    }

    /// A cloneable handle that requests this application's stop.
    #[must_use]
    pub fn stop_handle(&self) -> StopHandle {
        StopHandle {
            requested: self.custody.stop.clone(),
        }
    }

    /// Erase the registration list type and return a nameable [`AppLifecycle`]
    /// handle owning this application's shutdown custody and mesh session.
    ///
    /// Extract any needed actor, entity, or declarative topic publisher handles
    /// before calling this method; any declarative `remote::TopicPublisher`
    /// stays active while at least one `Arc` clone is retained (for example by a
    /// running actor or caller) and retires cleanly on [`AppLifecycle::shutdown`].
    /// Zero dynamic dispatch or allocation is introduced.
    pub fn into_lifecycle(self) -> AppLifecycle<Identity> {
        AppLifecycle {
            custody: self.custody,
            mesh: self.mesh,
        }
    }

    /// Wait until a [`StopHandle`] requests a stop or any registered actor
    /// terminates.
    ///
    /// The owner of this application then calls [`shutdown`](Self::shutdown).
    /// Any number of waiters, before or after the stop request, all resolve.
    pub fn stopped(&self) -> impl Future<Output = ()> + Send + use<Actors, Store, Identity> {
        self.custody.shutdown_signal().resolved()
    }

    /// A cloneable [`ShutdownSignal`] that resolves like [`Self::stopped`].
    #[must_use]
    pub fn shutdown_signal(&self) -> ShutdownSignal {
        self.custody.shutdown_signal()
    }

    /// Establish one external mailbox that receives protocol `P`.
    ///
    /// Use it as the reply or customer address of a raw message protocol.
    ///
    /// # Errors
    /// Returns the application's address-allocation rejection.
    pub fn external<P>(&self) -> Result<ExternalActor<P>, ExternalActorError>
    where
        P: Protocol<Addr = MailAddr>,
        P::Msg: Send,
    {
        ExternalActor::establish(
            &self.custody.host.allocations,
            self.custody.host.mailbox_capacity,
        )
    }

    /// Request shutdown of every actor in reverse registration order and
    /// join each before requesting the next.
    ///
    /// With an identity, every exposed route is withdrawn and its accepted
    /// calls answered, and the mesh session closed, before any actor retires.
    ///
    /// # Errors
    /// Returns [`ShutdownError::Unjoined`] when the runtime lost an actor's
    /// join before any retirement evidence existed, or
    /// [`ShutdownError::Unclean`] when any actor retired with failures or
    /// without established retirement. Both carry the complete report.
    pub async fn shutdown(self) -> Result<(), ShutdownError> {
        lifecycle::shutdown_parts::<Identity>(self.custody, self.mesh).await
    }

    /// Shut down like [`shutdown`](Self::shutdown) and return every actor's
    /// joined evidence, including failures, for the caller to judge.
    ///
    /// # Errors
    /// Returns [`ShutdownError::Unjoined`] when the runtime lost an actor's
    /// join before any retirement evidence existed.
    pub async fn shutdown_with_report(self) -> Result<ShutdownReport, ShutdownError> {
        lifecycle::shutdown_parts_with_report::<Identity>(self.custody, self.mesh).await
    }

    #[cfg(all(test, feature = "durable"))]
    pub(crate) const fn host(&self) -> &RootHost {
        &self.custody.host
    }

    /// Start one more behavior on the running application.
    ///
    /// For a behavior whose type is impractical to name for [`Self::actor`],
    /// such as a pool or supervisor template built from closures. A behavior
    /// that sends external requests launches as
    /// `behavior.with_interpreter(factory)`. The returned endpoint is its
    /// only handle. The actor retires with the application, before every
    /// actor started earlier.
    ///
    /// # Errors
    /// Returns [`LaunchError`] when the actor did not start. The application
    /// keeps running.
    #[allow(
        private_bounds,
        reason = "the runtime alone decides which behaviors it can launch"
    )]
    pub async fn launch<Launched, B, Path>(
        &mut self,
        behavior: Launched,
    ) -> Result<Endpoint<B::Protocol>, LaunchError>
    where
        Launched: Launch<B, Path>,
        B: RootBehavior,
    {
        let root = behavior.start(&self.custody).await?;
        self.custody.track(root.running);
        Ok(root.endpoint)
    }
}

impl<Actors: Registrations, Store, Identity: AppIdentity> fmt::Debug
    for RunningApp<Actors, Store, Identity>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_list()
            .entries(self.custody.actors.iter().map(|running| running.actor))
            .finish()
    }
}

struct Unjoined {
    actor: &'static str,
    address: MailAddr,
    error: JoinError,
}

/// Every started actor's joined evidence after one retirement pass.
pub(crate) struct Retired {
    report: ShutdownReport,
    unjoined: Option<Unjoined>,
    internal_failures: ActorFailureAssessment,
}

impl Retired {
    /// Nothing started, so nothing retired.
    pub(crate) fn empty() -> Self {
        Self {
            report: ShutdownReport::new(Vec::new()),
            unjoined: None,
            internal_failures: ActorFailureAssessment::NoFailuresFound,
        }
    }

    /// The report with every join failure on its actor's row.
    pub(crate) fn into_report(self) -> ShutdownReport {
        let Self {
            mut report,
            unjoined,
            internal_failures: _,
        } = self;
        if let Some(Unjoined { address, error, .. }) = unjoined {
            report.restore_join_error(address, error);
        }
        report
    }
}

/// Why a running application did not shut down cleanly.
#[derive(Debug, thiserror::Error)]
pub enum ShutdownError {
    /// The runtime lost an actor's join before any retirement evidence existed.
    #[error("actor `{actor}` could not be joined and left no retirement evidence")]
    Unjoined {
        /// The registered actor's type name.
        actor: &'static str,
        /// The runtime's original join failure.
        #[source]
        error: JoinError,
        /// Every actor's evidence, including the unjoined actor's incomplete row.
        report: ShutdownReport,
    },
    /// An actor retired with failures or without established retirement.
    #[error("the application retired with failures or without established retirement")]
    Unclean {
        /// Every actor's joined evidence.
        report: ShutdownReport,
    },
    /// The mesh did not withdraw an exposed route or close its session; every
    /// actor still retired.
    #[cfg(feature = "remote")]
    #[error("the mesh did not withdraw or close cleanly")]
    Mesh {
        /// The first withdrawal or close failure.
        #[source]
        error: crate::remote_adapter::MeshCloseError,
        /// Every actor's joined evidence.
        report: ShutdownReport,
    },
}

impl ShutdownError {
    #[cfg_attr(
        not(feature = "remote"),
        expect(
            clippy::needless_pass_by_value,
            reason = "without `remote` no mesh can fail to close"
        )
    )]
    fn mesh(
        error: CloseFailure,
        #[cfg_attr(
            not(feature = "remote"),
            expect(
                unused_variables,
                reason = "without `remote` no mesh can fail to close"
            )
        )]
        report: ShutdownReport,
    ) -> Self {
        #[cfg(feature = "remote")]
        return Self::Mesh { error, report };
        #[cfg(not(feature = "remote"))]
        match error {}
    }
}

pub(crate) fn actor_name<A>() -> &'static str {
    type_name::<A>()
}

#[cfg(test)]
mod tests {
    use core::future::{Future, ready};
    use std::sync::{Arc, Mutex};

    use behavior::{AllocationRejection, Never};
    use behavior_actors::lifecycle::StopOnShutdown;
    use tokio::task::yield_now;

    #[cfg(feature = "durable")]
    use crate::entity::HostIdentity;
    use crate::launch::LaunchPhase;
    use crate::prelude::*;
    use crate::termination::{ActorFailureAssessment, RetirementAssessment};

    use super::identity::{AppIdentity, CloseFailure, ExposeFailure};
    use super::registration::StartRegistrations;
    use super::{App, ApplicationAddresses, MailboxCapacity, StartupError};

    type EventLog = Arc<Mutex<Vec<&'static str>>>;

    struct RecordingIdentity {
        events: EventLog,
    }

    struct RecordingMesh {
        events: EventLog,
    }

    impl AppIdentity for RecordingIdentity {
        type Running = RecordingMesh;

        fn open(self) -> impl Future<Output = Result<RecordingMesh, StartupError>> + Send {
            self.events
                .lock()
                .expect("no event writer panicked")
                .push("mesh-open");
            ready(Ok(RecordingMesh {
                events: self.events,
            }))
        }

        #[cfg(feature = "durable")]
        fn host_identity(_running: &RecordingMesh) -> Option<Arc<HostIdentity>> {
            None
        }

        fn expose<'a, Actors: StartRegistrations>(
            running: &'a mut RecordingMesh,
            _actors: &'a Actors::Running,
        ) -> impl Future<Output = Result<(), ExposeFailure>> + Send + 'a {
            running
                .events
                .lock()
                .expect("no event writer panicked")
                .push("mesh-expose");
            ready(Ok(()))
        }

        async fn close(running: RecordingMesh) -> Result<(), CloseFailure> {
            // Yield so the recording proves the close future was actually
            // awaited to completion before actor retirement began.
            yield_now().await;
            running
                .events
                .lock()
                .expect("no event writer panicked")
                .push("mesh-close");
            Ok(())
        }
    }

    struct StartedActor {
        events: EventLog,
    }

    #[bombay::actor]
    impl StartedActor {
        fn recorded(&self) -> usize {
            self.events.lock().expect("no event writer panicked").len()
        }
    }

    impl Drop for StartedActor {
        fn drop(&mut self) {
            self.events
                .lock()
                .expect("no event writer panicked")
                .push("actor-retire");
        }
    }

    #[derive(Debug, thiserror::Error)]
    #[error("refused to initialize")]
    struct InitRefusal;

    struct RefusingActor;

    #[bombay::actor(message = Never, error = InitRefusal)]
    impl RefusingActor {
        fn init(&mut self) -> BehaviorActed<Self> {
            Err(InitRefusal)
        }
    }

    #[tokio::test]
    async fn actor_startup_refusal_closes_opened_identity_before_retiring_actors() {
        let events = EventLog::default();
        let app = App {
            actors: (),
            store: (),
            identity: RecordingIdentity {
                events: Arc::clone(&events),
            },
            allocations: ApplicationAddresses::new(),
            mailbox_capacity: MailboxCapacity::default(),
        };
        let refused = app
            .actor(StartedActor {
                events: Arc::clone(&events),
            })
            .actor(RefusingActor.stop_on_shutdown())
            .start()
            .await
            .expect_err("the second actor refuses to initialize");
        let StartupError::Actor {
            actor,
            phase,
            started,
            ..
        } = refused
        else {
            panic!("expected an actor startup refusal, got {refused:?}");
        };
        assert_eq!(
            actor,
            core::any::type_name::<StopOnShutdown<RefusingActor>>()
        );
        assert_eq!(phase, LaunchPhase::InitializationRejected);
        assert_eq!(started.actors().len(), 1);
        assert_eq!(
            started.assessment().retirement(),
            RetirementAssessment::Established
        );
        assert_eq!(
            *events.lock().expect("no event writer panicked"),
            ["mesh-open", "mesh-close", "actor-retire"]
        );
    }

    struct AllocationPoolMember {
        events: EventLog,
        live_worker: bool,
        liveness: Arc<()>,
    }

    impl AllocationPoolMember {
        fn template(events: EventLog, liveness: Arc<()>) -> Self {
            Self {
                events,
                live_worker: false,
                liveness,
            }
        }
    }

    impl Clone for AllocationPoolMember {
        fn clone(&self) -> Self {
            Self {
                events: Arc::clone(&self.events),
                live_worker: true,
                liveness: Arc::clone(&self.liveness),
            }
        }
    }

    #[crate::actor]
    impl AllocationPoolMember {
        fn recorded(&self) -> usize {
            self.events.lock().expect("no event writer panicked").len()
        }
    }

    impl Drop for AllocationPoolMember {
        fn drop(&mut self) {
            if self.live_worker {
                self.events
                    .lock()
                    .expect("no event writer panicked")
                    .push("pool-retire");
            }
        }
    }

    #[derive(Clone)]
    struct AllocationSupervisedMember {
        events: EventLog,
        _liveness: Arc<()>,
    }

    #[crate::actor]
    impl AllocationSupervisedMember {
        fn recorded(&self) -> usize {
            self.events.lock().expect("no event writer panicked").len()
        }
    }

    impl Drop for AllocationSupervisedMember {
        fn drop(&mut self) {
            self.events
                .lock()
                .expect("no event writer panicked")
                .push("supervised-retire");
        }
    }

    struct FourthActor {
        value: u8,
    }

    #[crate::actor]
    impl FourthActor {
        const fn ping(&self) -> u8 {
            self.value
        }
    }

    #[tokio::test]
    async fn allocation_exhaustion_at_fourth_registration_retires_started_registrations_in_reverse_order()
     {
        // First measure the exact number of local addresses consumed by registrations #1..#3.
        let baseline = App::new();
        let probe_addresses = baseline.allocations.clone();
        let baseline_app = baseline
            .actor(StartedActor {
                events: EventLog::default(),
            })
            .actor(AllocationPoolMember::template(EventLog::default(), Arc::new(())).workers(2))
            .actor(
                AllocationSupervisedMember {
                    events: EventLog::default(),
                    _liveness: Arc::new(()),
                }
                .supervise(),
            )
            .start()
            .await
            .expect("baseline #1..#3 start");
        let consumed = probe_addresses
            .allocate()
            .expect("baseline allocator not exhausted")
            .0
            - 1;
        baseline_app
            .shutdown()
            .await
            .expect("baseline app retires cleanly");

        // Now cap allocations to exactly `consumed` so registration #4 hits AllocationRejection::Exhausted.
        let events = EventLog::default();
        let pool_live = Arc::new(());
        let supervised_live = Arc::new(());
        let app = App {
            actors: (),
            store: (),
            identity: (),
            allocations: ApplicationAddresses::from_next(u64::MAX - consumed),
            mailbox_capacity: MailboxCapacity::default(),
        };
        let refused = app
            .actor(StartedActor {
                events: Arc::clone(&events),
            })
            .actor(
                AllocationPoolMember::template(Arc::clone(&events), Arc::clone(&pool_live))
                    .workers(2),
            )
            .actor(
                AllocationSupervisedMember {
                    events: Arc::clone(&events),
                    _liveness: Arc::clone(&supervised_live),
                }
                .supervise(),
            )
            .actor(FourthActor { value: 1 })
            .start()
            .await
            .expect_err("4th registration must hit address allocation ceiling");
        let StartupError::Allocation {
            actor,
            rejection,
            started,
        } = refused
        else {
            panic!("expected StartupError::Allocation, got {refused:?}");
        };
        assert_eq!(actor, core::any::type_name::<FourthActor>());
        assert_eq!(rejection, AllocationRejection::Exhausted);
        // Singleton (1) + Pool (2) + Supervised (1) = 4 started actors.
        assert_eq!(started.actors().len(), 4);
        assert_eq!(
            started.assessment().retirement(),
            RetirementAssessment::Established
        );
        assert_eq!(
            started.assessment().failures(),
            ActorFailureAssessment::NoFailuresFound
        );
        assert_eq!(Arc::strong_count(&pool_live), 1);
        assert_eq!(Arc::strong_count(&supervised_live), 1);

        let recorded = events.lock().expect("no event writer panicked").clone();
        let last_supervised = recorded
            .iter()
            .rposition(|entry| *entry == "supervised-retire")
            .expect("supervised retired");
        let first_pool = recorded
            .iter()
            .position(|entry| *entry == "pool-retire")
            .expect("pool retired");
        let last_pool = recorded
            .iter()
            .rposition(|entry| *entry == "pool-retire")
            .expect("pool retired");
        let singleton = recorded
            .iter()
            .position(|entry| *entry == "actor-retire")
            .expect("singleton retired");
        assert!(
            last_supervised < first_pool && last_pool < singleton,
            "allocation rollback must retire in reverse order, got {recorded:?}"
        );
    }
}
