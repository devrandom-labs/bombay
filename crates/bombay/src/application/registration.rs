//! What an application can register and how each registration starts.

use core::any::TypeId;
use core::future::{Future, ready};
#[cfg(feature = "remote")]
use core::num::NonZeroU64;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use behavior::{AllocationRejection, Here, Inside};
use tokio::runtime::TryCurrentError;

use super::actor::{LocalClient, RegisteredActor};
use super::identity::AppIdentity;
use super::root::{InterpretedHost, LaunchOn, Outermost, RootBehavior, ShutdownLane};
use super::{Custody, JoinAfter, Retired, RunningActor, actor_name};
use crate::address::MailAddr;
use crate::capabilities::interpreters::{Interpreted, InterpreterFactory, Runtime};
#[cfg(feature = "durable")]
use crate::durable::mnesis_port::StreamScope;
use crate::launch::{
    LaunchPhase, LaunchRefusal, ReportedTask, RootActor, SettleUnread, SpawnError, keep_unread,
};
use crate::observe::{self, Observation};
#[cfg(feature = "remote")]
use crate::ports::identity::{AdvertisedProtocol, ProtocolName};
#[cfg(feature = "remote")]
use crate::ports::topic::TopicName;
#[cfg(feature = "remote")]
use crate::remote_adapter::{Exposure, Mesh, MeshIdentity, MeshStartupError};
use crate::terminal::ShutdownReport;
use crate::termination::{ActorFailureAssessment, ActorRetirementReport, Termination};
use crate::topology::AppSpaces;

/// A value [`App::actor`](crate::App::actor) registers on an application
/// whose store is `Store` and whose identity is `Identity`.
///
/// Implemented for every [`RegisteredActor`], which runs as a single actor,
/// for the [`Pooled`](crate::Pooled), [`KeyedPooled`](crate::KeyedPooled) and
/// [`Supervised`](crate::Supervised) forms of a method actor, with the
/// `durable` feature for every `#[mnesis::aggregate]` once the application has
/// a store, and with the `remote` feature for an exposed actor once the
/// application has an identity. `Kind` is always inferred.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be registered on this `App`",
    label = "not an actor registration, an aggregate on an `App` without a store, or an exposed actor on an `App` without an identity",
    note = "an `#[mnesis::aggregate]` needs a store first: `App::new().store(store).actor(Aggregate)`",
    note = "an exposed remote actor requires `.identity(...)` on `App` before `.actor(actor.expose())`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime starts registrations; applications choose among the provided registration kinds"
)]
pub trait Registration<Store, Identity, Kind> {
    /// What the application keeps until it starts.
    type Entry: StartEntry;

    /// Bind this registration to the application's store.
    fn entry(self, store: &Store) -> Self::Entry;
}

/// [`Registration`] kind of an actor, pool or supervised actor.
pub enum ActorRegistration {}

impl<R: StartRegistration, Store, Identity> Registration<Store, Identity, ActorRegistration> for R {
    type Entry = Self;

    fn entry(self, _store: &Store) -> Self {
        self
    }
}

/// Every registration of one [`App`](crate::App), newest first: `()` when
/// empty, `(Registration, Registrations)` after each
/// [`App::actor`](crate::App::actor).
#[allow(
    private_bounds,
    reason = "only the runtime starts registrations; applications build the list through `App::actor`"
)]
pub trait Registrations<Identity: AppIdentity = ()>: StartFor<Identity> {}

impl<Identity: AppIdentity, R: StartFor<Identity>> Registrations<Identity> for R {}

/// One registered actor's started client and termination observation.
pub(crate) struct Started<A: RegisteredActor> {
    pub(crate) client: A::Client,
    #[cfg_attr(
        not(feature = "remote"),
        expect(
            dead_code,
            reason = "topic handles observe registered actor termination under the remote feature"
        )
    )]
    pub(crate) termination: Observation<Termination<MailAddr>>,
}

pub(crate) trait StartRegistration: Send + 'static {
    /// The actor type this registration is looked up by.
    type Actor: RegisteredActor;

    /// Refuse a registration that cannot start, before anything starts.
    fn check(&self) -> Result<(), StartupRefusal> {
        Ok(())
    }

    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Started<Self::Actor>, StartupRefusal>> + Send + '_;
}

/// The stream scope claimed by one hosted aggregate registration.
#[cfg(feature = "durable")]
pub(crate) struct RegisteredStreamScope {
    pub(crate) aggregate: &'static str,
    pub(crate) scope: StreamScope,
}

/// One element of the registration list: an actor registration or a hosted
/// aggregate.
pub(crate) trait StartEntry: Send + 'static {
    /// The type this entry is looked up and deduplicated by.
    type Key: 'static;
    /// What the started entry keeps for lookups.
    type Started: Send + Sync + 'static;

    /// Refuse an entry that cannot start, before anything starts.
    fn check(&self) -> Result<(), StartupRefusal>;

    #[cfg(feature = "durable")]
    fn stream_scope(&self) -> Option<RegisteredStreamScope> {
        None
    }

    #[cfg(feature = "durable")]
    fn needs_fault_withdrawal(&self) -> bool {
        false
    }

    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Self::Started, StartupRefusal>> + Send + '_;

    /// The protocol this entry's actor is exposed under on the mesh, if any.
    #[cfg(feature = "remote")]
    fn exposed_protocol() -> Option<&'static str> {
        None
    }

    /// The wire schema version advertised for this exposed protocol.
    #[cfg(feature = "remote")]
    fn exposed_schema_version() -> NonZeroU64 {
        NonZeroU64::MIN
    }

    /// Declare this entry's mesh route, when it is exposed.
    #[cfg(feature = "remote")]
    fn expose<Id: MeshIdentity>(
        _started: &Self::Started,
        _mesh: &Arc<Mesh<Id>>,
    ) -> impl Future<Output = Result<Option<Exposure>, MeshStartupError>> + Send {
        ready(Ok(None))
    }
}

impl<R: StartRegistration> StartEntry for R {
    type Key = R::Actor;
    type Started = Started<R::Actor>;

    fn check(&self) -> Result<(), StartupRefusal> {
        StartRegistration::check(self)
    }

    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Self::Started, StartupRefusal>> + Send + '_ {
        StartRegistration::start(self, custody)
    }
}

/// Static metadata and started output of one registration slot (direct or `actor_with`).
pub(crate) trait RegistrationSlot: Send + 'static {
    /// The type this entry is looked up and deduplicated by.
    type Key: 'static;
    /// What the started entry keeps for lookups.
    type Started: Send + Sync + 'static;

    /// The protocol this entry's actor is exposed under on the mesh, if any.
    #[cfg(feature = "remote")]
    fn exposed_protocol() -> Option<&'static str> {
        None
    }

    /// The wire schema version advertised for this exposed protocol.
    #[cfg(feature = "remote")]
    fn exposed_schema_version() -> NonZeroU64 {
        NonZeroU64::MIN
    }

    /// Whether this started registration holds a deferred verified topic admission
    /// gate to activate during [`PreparedApp::expose_mesh`](super::PreparedApp::expose_mesh).
    #[cfg(feature = "remote")]
    fn has_deferred_topic_gate(_started: &Self::Started) -> bool {
        false
    }

    /// Declare this entry's mesh route, when it is exposed.
    #[cfg(feature = "remote")]
    fn expose<Id: MeshIdentity>(
        _started: &Self::Started,
        _mesh: &Arc<Mesh<Id>>,
    ) -> impl Future<Output = Result<Option<Exposure>, MeshStartupError>> + Send {
        ready(Ok(None))
    }
}

impl<R: StartEntry> RegistrationSlot for R {
    type Key = R::Key;
    type Started = R::Started;

    #[cfg(feature = "remote")]
    fn exposed_protocol() -> Option<&'static str> {
        R::exposed_protocol()
    }

    #[cfg(feature = "remote")]
    fn exposed_schema_version() -> NonZeroU64 {
        R::exposed_schema_version()
    }

    #[cfg(feature = "remote")]
    fn expose<Id: MeshIdentity>(
        started: &Self::Started,
        mesh: &Arc<Mesh<Id>>,
    ) -> impl Future<Output = Result<Option<Exposure>, MeshStartupError>> + Send {
        R::expose(started, mesh)
    }
}

pub(crate) trait StartRegistrations: Send + 'static {
    /// The started clients, in the same newest-first order.
    type Running: Send + Sync + 'static;

    /// Whether any of these registrations is looked up by `actor`.
    fn contains(actor: TypeId) -> bool;

    /// The first actor among these registrations already exposed as `protocol`.
    #[cfg(feature = "remote")]
    fn exposing(protocol: &str) -> Option<&'static str>;

    /// Static duplicate-actor and duplicate-protocol check for the newest slot.
    fn check_slot_static() -> Result<(), StartupRefusal> {
        Ok(())
    }

    /// Collect every exposed registration's protocol and schema version, oldest first.
    #[cfg(feature = "remote")]
    fn advertised_protocols(out: &mut Vec<AdvertisedProtocol>) -> Result<(), MeshStartupError>;

    /// Whether any started registration holds a deferred verified topic admission
    /// gate to activate during exposure.
    #[cfg(feature = "remote")]
    fn has_deferred_topic_gate(running: &Self::Running) -> bool;

    /// Declare every exposed registration's mesh route, oldest first.
    #[cfg(feature = "remote")]
    fn expose<'a, Id: MeshIdentity>(
        running: &'a Self::Running,
        mesh: &'a Arc<Mesh<Id>>,
        exposures: &'a mut Vec<Exposure>,
    ) -> impl Future<Output = Result<(), MeshStartupError>> + Send + 'a;
}

pub(crate) trait StartFor<Identity: AppIdentity>: StartRegistrations {
    /// Refuse the first eager registration, oldest first, that repeats an actor
    /// type, shares an eager stream scope, or cannot start, before anything starts.
    fn check_entries(&self) -> Result<(), StartupRefusal>;

    #[cfg(feature = "durable")]
    fn conflicting_eager_stream_scope(&self, scope: &StreamScope) -> Option<&'static str>;

    #[cfg(feature = "durable")]
    fn needs_fault_withdrawal(&self) -> bool;

    /// Start every registration oldest first with access to the opened identity.
    fn start_with_identity<'a>(
        self,
        custody: &'a mut Custody,
        mesh: &'a Identity::Running,
    ) -> impl Future<Output = Result<Self::Running, StartupRefusal>> + Send + 'a;
}

impl StartRegistrations for () {
    type Running = ();

    fn contains(_actor: TypeId) -> bool {
        false
    }

    #[cfg(feature = "remote")]
    fn exposing(_protocol: &str) -> Option<&'static str> {
        None
    }

    #[cfg(feature = "remote")]
    fn advertised_protocols(_out: &mut Vec<AdvertisedProtocol>) -> Result<(), MeshStartupError> {
        Ok(())
    }

    #[cfg(feature = "remote")]
    fn has_deferred_topic_gate(_running: &()) -> bool {
        false
    }

    #[cfg(feature = "remote")]
    fn expose<'a, Id: MeshIdentity>(
        _running: &'a (),
        _mesh: &'a Arc<Mesh<Id>>,
        _exposures: &'a mut Vec<Exposure>,
    ) -> impl Future<Output = Result<(), MeshStartupError>> + Send + 'a {
        ready(Ok(()))
    }
}

impl<Identity: AppIdentity> StartFor<Identity> for () {
    fn check_entries(&self) -> Result<(), StartupRefusal> {
        Ok(())
    }

    #[cfg(feature = "durable")]
    fn conflicting_eager_stream_scope(&self, _scope: &StreamScope) -> Option<&'static str> {
        None
    }

    #[cfg(feature = "durable")]
    fn needs_fault_withdrawal(&self) -> bool {
        false
    }

    fn start_with_identity<'a>(
        self,
        _custody: &'a mut Custody,
        _mesh: &'a Identity::Running,
    ) -> impl Future<Output = Result<(), StartupRefusal>> + Send + 'a {
        ready(Ok(()))
    }
}

impl<Slot, Older> StartRegistrations for (Slot, Older)
where
    Slot: RegistrationSlot,
    Older: StartRegistrations,
{
    type Running = (Slot::Started, Older::Running);

    fn contains(actor: TypeId) -> bool {
        actor == TypeId::of::<Slot::Key>() || Older::contains(actor)
    }

    #[cfg(feature = "remote")]
    fn exposing(protocol: &str) -> Option<&'static str> {
        Older::exposing(protocol).or_else(|| {
            Slot::exposed_protocol()
                .filter(|exposed| *exposed == protocol)
                .map(|_exposed| actor_name::<Slot::Key>())
        })
    }

    fn check_slot_static() -> Result<(), StartupRefusal> {
        if Older::contains(TypeId::of::<Slot::Key>()) {
            return Err(StartupRefusal::Duplicate {
                actor: actor_name::<Slot::Key>(),
            });
        }
        #[cfg(feature = "remote")]
        if let Some(protocol) = Slot::exposed_protocol()
            && let Some(first) = Older::exposing(protocol)
        {
            return Err(StartupRefusal::DuplicateProtocol {
                protocol,
                first,
                second: actor_name::<Slot::Key>(),
            });
        }
        Ok(())
    }

    #[cfg(feature = "remote")]
    fn advertised_protocols(out: &mut Vec<AdvertisedProtocol>) -> Result<(), MeshStartupError> {
        Older::advertised_protocols(out)?;
        if let Some(protocol) = Slot::exposed_protocol() {
            let name = ProtocolName::try_from(Box::from(protocol)).map_err(|cause| {
                MeshStartupError::Name {
                    field: "protocol",
                    cause,
                }
            })?;
            out.push(AdvertisedProtocol {
                protocol: name,
                schema_version: Slot::exposed_schema_version(),
            });
        }
        Ok(())
    }

    #[cfg(feature = "remote")]
    fn has_deferred_topic_gate(running: &Self::Running) -> bool {
        let (newest, older) = running;
        Slot::has_deferred_topic_gate(newest) || Older::has_deferred_topic_gate(older)
    }

    #[cfg(feature = "remote")]
    async fn expose<'a, Id: MeshIdentity>(
        running: &'a Self::Running,
        mesh: &'a Arc<Mesh<Id>>,
        exposures: &'a mut Vec<Exposure>,
    ) -> Result<(), MeshStartupError> {
        let (newest, older) = running;
        Box::pin(Older::expose(older, mesh, exposures)).await?;
        exposures.extend(Slot::expose(newest, mesh).await?);
        Ok(())
    }
}

impl<R, Older, Identity> StartFor<Identity> for (R, Older)
where
    R: StartEntry,
    Older: StartFor<Identity>,
    Identity: AppIdentity,
{
    #[cfg(feature = "durable")]
    fn conflicting_eager_stream_scope(&self, scope: &StreamScope) -> Option<&'static str> {
        let (newest, older) = self;
        older.conflicting_eager_stream_scope(scope).or_else(|| {
            newest
                .stream_scope()
                .filter(|claimed| &claimed.scope == scope)
                .map(|claimed| claimed.aggregate)
        })
    }

    #[cfg(feature = "durable")]
    fn needs_fault_withdrawal(&self) -> bool {
        let (newest, older) = self;
        newest.needs_fault_withdrawal() || older.needs_fault_withdrawal()
    }

    fn check_entries(&self) -> Result<(), StartupRefusal> {
        let (newest, older) = self;
        older.check_entries()?;
        Self::check_slot_static()?;
        #[cfg(feature = "durable")]
        if let Some(claimed) = newest.stream_scope()
            && let Some(first) = older.conflicting_eager_stream_scope(&claimed.scope)
        {
            return Err(StartupRefusal::SharedStreamSpace {
                first,
                second: claimed.aggregate,
            });
        }
        newest.check()
    }

    async fn start_with_identity(
        self,
        custody: &mut Custody,
        mesh: &Identity::Running,
    ) -> Result<Self::Running, StartupRefusal> {
        let (newest, older) = self;
        let older = Box::pin(older.start_with_identity(custody, mesh)).await?;
        #[cfg(feature = "durable")]
        if let Some(claimed) = newest.stream_scope() {
            custody.claim_stream_scope(claimed)?;
        }
        let newest = newest.start(custody).await?;
        Ok((newest, older))
    }
}

/// Registrations that include actor `A` at position `Index`: [`Here`](behavior::Here)
/// for the newest registration, [`Inside`](behavior::Inside) for an older one.
///
/// The compiler infers `Index`; write `app.actor::<A, _>()`.
#[diagnostic::on_unimplemented(
    message = "actor `{A}` was not registered on this `App`",
    label = "`{A}` is not among these registrations",
    note = "register it with `App::new().actor(...)` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads a started client out of the registration list"
)]
pub trait HasActor<A: RegisteredActor, Index>: SelectActor<A, Index> {}

impl<A, Index, Actors> HasActor<A, Index> for Actors
where
    A: RegisteredActor,
    Actors: SelectActor<A, Index>,
{
}

#[diagnostic::on_unimplemented(
    message = "actor `{A}` was not registered on this `App`",
    label = "`{A}` is not among these registrations",
    note = "register it with `App::new().actor(...)` before `start`"
)]
pub(crate) trait SelectActor<A: RegisteredActor, Index>: StartRegistrations {
    fn started(running: &Self::Running) -> &Started<A>;
}

impl<Slot, Older> SelectActor<Slot::Key, Here> for (Slot, Older)
where
    Slot: RegistrationSlot<Started = Started<<Slot as RegistrationSlot>::Key>>,
    Slot::Key: RegisteredActor,
    Older: StartRegistrations,
{
    fn started(running: &Self::Running) -> &Started<Slot::Key> {
        &running.0
    }
}

impl<A, Index, Slot, Older> SelectActor<A, Inside<Index>> for (Slot, Older)
where
    A: RegisteredActor,
    Slot: RegistrationSlot,
    Older: SelectActor<A, Index>,
{
    fn started(running: &Self::Running) -> &Started<A> {
        Older::started(&running.1)
    }
}

impl<A> StartRegistration for A
where
    A: RegisteredActor,
    A::Behavior: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
{
    type Actor = Self;

    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Started<Self>, StartupRefusal>> + Send + '_ {
        let host = Arc::clone(&custody.host().spaces);
        register(self, host, custody)
    }
}

/// Pair an interpreted behavior with the application's namespaces and its
/// own interpreter runtime.
fn hosted<Actor, Interpreter>(
    interpreted: Interpreted<Actor, Interpreter>,
    custody: &Custody,
) -> (Actor, Arc<InterpretedHost<Interpreter>>)
where
    Interpreter: InterpreterFactory,
{
    let host = (
        Arc::clone(&custody.host().spaces),
        Runtime::with_interpreter(interpreted.interpreter),
    );
    (interpreted.actor, Arc::new(host))
}

impl<A, Interpreter> StartRegistration for Interpreted<A, Interpreter>
where
    A: RegisteredActor,
    Interpreter: InterpreterFactory + 'static,
    A::Behavior: LaunchOn<InterpretedHost<Interpreter>> + ShutdownLane<Outermost>,
{
    type Actor = A;

    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Started<A>, StartupRefusal>> + Send + '_ {
        let (actor, host) = hosted(self, custody);
        register(actor, host, custody)
    }
}

/// Start `registered` on `host` and keep its client and export root.
async fn register<A, Host>(
    registered: A,
    host: Arc<Host>,
    custody: &mut Custody,
) -> Result<Started<A>, StartupRefusal>
where
    A: RegisteredActor,
    A::Behavior: LaunchOn<Host> + ShutdownLane<Outermost>,
    Host: Send + Sync + 'static,
{
    let actor = actor_name::<A>();
    let root = start_root_on::<_, _, Outermost>(
        actor,
        registered.into_behavior(),
        host,
        Box::new(A::settle_unread),
        custody,
    )
    .await
    .map_err(|refusal| refusal.of(actor))?;
    let client = LocalClient::<A>::new(
        root.endpoint.established_recipient(),
        custody.host().allocations.clone(),
    );
    let termination = root.endpoint.termination_observation();
    custody.track(root.running);
    Ok(Started {
        client: client.into(),
        termination,
    })
}

/// A behavior [`RunningApp::launch`](crate::RunningApp::launch) can start: a plain root behavior, or
/// one paired with its interpreter factory. `Path` is where its event stack
/// accepts shutdown.
pub(crate) trait Launch<B: RootBehavior, Path>: Send + 'static {
    fn start(
        self,
        custody: &Custody,
    ) -> impl Future<Output = Result<StartedRoot<B>, LaunchError>> + Send;
}

impl<B, Path> Launch<B, Path> for B
where
    B: LaunchOn<AppSpaces> + ShutdownLane<Path>,
{
    fn start(
        self,
        custody: &Custody,
    ) -> impl Future<Output = Result<StartedRoot<Self>, LaunchError>> + Send {
        let host = Arc::clone(&custody.host().spaces);
        start_root_on::<_, _, Path>(
            actor_name::<Self>(),
            self,
            host,
            Box::new(keep_unread),
            custody,
        )
    }
}

impl<B, Interpreter, Path> Launch<B, Path> for Interpreted<B, Interpreter>
where
    B: LaunchOn<InterpretedHost<Interpreter>> + ShutdownLane<Path>,
    Interpreter: InterpreterFactory + 'static,
{
    fn start(
        self,
        custody: &Custody,
    ) -> impl Future<Output = Result<StartedRoot<B>, LaunchError>> + Send {
        let (behavior, host) = hosted(self, custody);
        start_root_on::<_, _, Path>(
            actor_name::<B>(),
            behavior,
            host,
            Box::new(keep_unread),
            custody,
        )
    }
}

/// One started root: its low-level endpoint and its lifecycle custody.
pub(crate) struct StartedRoot<B: RootBehavior> {
    pub(crate) endpoint: crate::local::endpoint::ActorRef<B::Protocol>,
    pub(crate) running: RunningActor,
}

/// Start one root behavior, whose outermost wrapper accepts shutdown, on the
/// application's own namespaces; `settle` settles its unread mailbox.
pub(crate) fn start_root<B>(
    actor: &'static str,
    behavior: B,
    settle: SettleUnread<B>,
    custody: &Custody,
) -> impl Future<Output = Result<StartedRoot<B>, LaunchError>> + Send
where
    B: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
{
    let host = Arc::clone(&custody.host().spaces);
    start_root_on::<_, _, Outermost>(actor, behavior, host, settle, custody)
}

/// Allocate, launch and publish one root behavior on `host`.
pub(crate) async fn start_root_on<B, Host, Path>(
    actor: &'static str,
    behavior: B,
    host: Arc<Host>,
    settle: SettleUnread<B>,
    custody: &Custody,
) -> Result<StartedRoot<B>, LaunchError>
where
    B: LaunchOn<Host> + ShutdownLane<Path>,
    Host: Send + Sync + 'static,
{
    start_root_with_host::<B, Host, Path>(actor, behavior, host, settle, custody.host()).await
}

/// Allocate, launch and publish one root behavior on `host` using a cloned `RootHost`.
pub(crate) async fn start_root_with_host<B, Host, Path>(
    actor: &'static str,
    behavior: B,
    host: Arc<Host>,
    settle: SettleUnread<B>,
    root_host: &super::root::RootHost,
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

/// One registration's refusal before earlier registrations are retired.
pub(crate) enum StartupRefusal {
    Duplicate {
        actor: &'static str,
    },
    #[cfg(feature = "durable")]
    SharedStreamSpace {
        first: &'static str,
        second: &'static str,
    },
    #[cfg(feature = "remote")]
    DuplicateProtocol {
        protocol: &'static str,
        first: &'static str,
        second: &'static str,
    },
    Allocation {
        actor: &'static str,
        rejection: AllocationRejection,
    },
    Actor {
        actor: &'static str,
        phase: LaunchPhase,
        retirement: ActorRetirementReport,
    },
    NoWorkers {
        actor: &'static str,
    },
    Stopped {
        actor: &'static str,
    },
    #[cfg(feature = "remote")]
    TopicPublisher {
        topic: TopicName,
        error: Box<dyn core::error::Error + Send + Sync>,
    },
}

impl StartupRefusal {
    pub(crate) fn after_retiring(self, retired: Retired) -> StartupError {
        let started = retired.into_report();
        match self {
            Self::Duplicate { actor } => StartupError::DuplicateActor { actor, started },
            #[cfg(feature = "durable")]
            Self::SharedStreamSpace { first, second } => StartupError::SharedStreamSpace {
                first,
                second,
                started,
            },
            #[cfg(feature = "remote")]
            Self::DuplicateProtocol {
                protocol,
                first,
                second,
            } => StartupError::DuplicateProtocol {
                protocol,
                first,
                second,
                started,
            },
            Self::Allocation { actor, rejection } => StartupError::Allocation {
                actor,
                rejection,
                started,
            },
            Self::Actor {
                actor,
                phase,
                retirement,
            } => StartupError::Actor {
                actor,
                phase,
                retirement,
                started,
            },
            Self::NoWorkers { actor } => StartupError::NoWorkers { actor, started },
            Self::Stopped { actor } => StartupError::Stopped { actor, started },
            #[cfg(feature = "remote")]
            Self::TopicPublisher { topic, error } => StartupError::TopicPublisher {
                topic,
                error,
                started,
            },
        }
    }
}

/// Why an application did not start.
///
/// Every variant names the registration that failed and carries the joined
/// evidence of the registrations that had started before it. A join failure
/// found while retiring them stays on its actor's
/// [`RetiredActor::join_error`](crate::RetiredActor::join_error).
#[derive(Debug, thiserror::Error)]
pub enum StartupError {
    /// `App::start` was awaited outside a Tokio runtime; nothing was started.
    #[error("the application was started outside a Tokio runtime")]
    NoRuntime(#[source] TryCurrentError),
    /// The same actor or aggregate type was registered twice; nothing was
    /// started.
    #[error("actor `{actor}` is registered more than once")]
    DuplicateActor {
        /// The registered actor's type name.
        actor: &'static str,
        /// Empty: the registrations are checked before anything starts.
        started: ShutdownReport,
    },
    /// Two aggregates registered on the same store share one stream key space;
    /// nothing was started.
    #[cfg(feature = "durable")]
    #[error(
        "aggregates `{first}` and `{second}` share one stream key space; isolate each with `.family(..)` or `.namespace(..)`"
    )]
    SharedStreamSpace {
        /// The earlier aggregate's type name.
        first: &'static str,
        /// The conflicting aggregate's type name.
        second: &'static str,
        /// Empty: the registrations are checked before anything starts.
        started: ShutdownReport,
    },
    /// Two exposed actors share one mesh protocol name; nothing was started.
    #[cfg(feature = "remote")]
    #[error(
        "actors `{first}` and `{second}` are both exposed as protocol `{protocol}`; give one its own `remote = \"name\"`"
    )]
    DuplicateProtocol {
        /// The shared protocol name.
        protocol: &'static str,
        /// The earlier exposed actor's type name.
        first: &'static str,
        /// The conflicting exposed actor's type name.
        second: &'static str,
        /// Empty: the registrations are checked before anything starts.
        started: ShutdownReport,
    },
    /// The application's local address space is exhausted.
    #[error("no local address could be allocated for actor `{actor}`")]
    Allocation {
        /// The registered actor's type name.
        actor: &'static str,
        /// The exact allocation rejection.
        #[source]
        rejection: AllocationRejection,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// One actor did not reach its running state.
    #[error("actor `{actor}` failed to start: {phase:?}")]
    Actor {
        /// The registered actor's type name.
        actor: &'static str,
        /// The startup phase that failed.
        phase: LaunchPhase,
        /// The runtime's joined assessment of the failed actor.
        retirement: ActorRetirementReport,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// A pool was registered with zero workers; nothing was started.
    #[error("actor `{actor}` was registered as a pool of zero workers")]
    NoWorkers {
        /// The registered actor's type name.
        actor: &'static str,
        /// Empty: the registrations are checked before anything starts.
        started: ShutdownReport,
    },
    /// A supervisor stopped before its actor became ready.
    #[error("the supervisor of actor `{actor}` stopped before the actor was ready")]
    Stopped {
        /// The registered actor's type name.
        actor: &'static str,
        /// Joined evidence of every started registration, this supervisor
        /// included.
        started: ShutdownReport,
    },
    /// The mesh did not open, or an exposed actor's route was not declared.
    #[cfg(feature = "remote")]
    #[error("the mesh did not start")]
    Mesh {
        /// The mesh's refusal.
        #[source]
        error: MeshStartupError,
        /// Joined evidence of every started registration; empty when the
        /// session did not open.
        started: ShutdownReport,
    },
    /// A declaratively registered [`TopicPublisher`](crate::remote::TopicPublisher)
    /// could not be opened during startup.
    #[cfg(feature = "remote")]
    #[error("topic publisher `{topic}` did not start")]
    TopicPublisher {
        /// The topic name that failed to open.
        topic: TopicName,
        /// The underlying topic publication refusal.
        #[source]
        error: Box<dyn core::error::Error + Send + Sync>,
        /// Joined evidence of every started registration before this failure.
        started: ShutdownReport,
    },
}
