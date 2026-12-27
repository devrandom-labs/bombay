//! What an application can register and how each registration starts.

use core::any::TypeId;
use core::future::{Future, ready};
#[cfg(feature = "remote")]
use core::num::NonZeroU64;
use std::sync::Arc;

use behavior::{Behavior, Here, Inside};

use super::actor::{LocalClient, ProtocolOf, RegisteredActor};
#[cfg(feature = "durable")]
use super::custody::StoreClaim;
use super::identity::{AppIdentity, ApplicationIdentity};
use super::root::{
    InterpretedHost, LaunchError, LaunchOn, Outermost, RootBehavior, ShutdownLane, StartedRoot,
    start_root_on,
};
use super::{Custody, actor_name};
use crate::address::MailAddr;
use crate::capabilities::interpreters::{Interpreted, InterpreterFactory, Runtime};
use crate::launch::{SettleUnread, keep_unread};
use crate::observe::Observation;
#[cfg(feature = "remote")]
use crate::ports::identity::AdvertisedProtocol;
#[cfg(feature = "remote")]
use crate::ports::identity::ProtocolName;
#[cfg(feature = "remote")]
use crate::remote_adapter::{Exposure, Mesh, MeshIdentity, MeshStartupError};
use crate::termination::Termination;
use crate::topology::AppSpaces;

pub use error::StartupError;
pub(crate) use error::StartupRefusal;

mod error;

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
pub trait Registration<Store, Identity: ApplicationIdentity, Kind> {
    /// What the application keeps until it starts.
    type Entry: StartEntry<Identity> + RegistrationSlot<Start = Standalone>;

    /// Bind this registration to the application's store.
    fn entry(self, store: &Store) -> Self::Entry;
}

/// [`Registration`] kind of an actor, pool or supervised actor.
pub enum ActorRegistration {}

impl<R, Store, Identity> Registration<Store, Identity, ActorRegistration> for R
where
    R: StartRegistration,
    Identity: ApplicationIdentity,
{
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
pub trait Registrations<Identity: ApplicationIdentity = ()>: StartFor<Identity> {
    /// Closure-free list of public registration entries for [`StartupContext`](crate::StartupContext).
    #[allow(
        private_bounds,
        reason = "the runtime enforces identical started storage via `StartRegistrations::Running`"
    )]
    type Entries: Registrations<Identity, Running = Self::Running>;
}

impl<Identity: ApplicationIdentity> Registrations<Identity> for () {
    type Entries = ();
}

impl<R, Older, Identity> Registrations<Identity> for (R, Older)
where
    R: StartEntry<Identity> + RegistrationSlot<Start = Standalone>,
    Older: Registrations<Identity>,
    Identity: ApplicationIdentity,
{
    type Entries = (R, Older::Entries);
}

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

/// One element of the registration list an application whose identity is
/// `Identity` starts: an actor registration, a hosted aggregate, or an entry
/// that needs the opened identity.
pub(crate) trait StartEntry<Identity: AppIdentity = ()>: RegistrationSlot {
    /// Refuse an entry that cannot start, before anything starts.
    fn check(&self) -> Result<(), StartupRefusal>;

    /// What this entry holds exclusively in the application's store.
    #[cfg(feature = "durable")]
    fn store_claim(&self) -> Option<StoreClaim> {
        None
    }

    #[cfg(feature = "durable")]
    fn needs_fault_withdrawal(&self) -> bool {
        false
    }

    /// Start this entry; `identity` is the application's opened identity.
    fn start<'a>(
        self,
        custody: &'a mut Custody,
        identity: &'a Identity::Running,
    ) -> impl Future<Output = Result<Self::Started, StartupRefusal>> + Send + 'a;
}

impl<R: StartRegistration> RegistrationSlot for R {
    type Key = R::Actor;
    type Started = Started<R::Actor>;
    type Start = Standalone;
}

impl<R: StartRegistration, Identity: AppIdentity> StartEntry<Identity> for R {
    fn check(&self) -> Result<(), StartupRefusal> {
        StartRegistration::check(self)
    }

    fn start<'a>(
        self,
        custody: &'a mut Custody,
        _identity: &'a Identity::Running,
    ) -> impl Future<Output = Result<Self::Started, StartupRefusal>> + Send + 'a {
        StartRegistration::start(self, custody)
    }
}

/// A slot that starts by itself: every [`StartEntry`].
pub(crate) enum Standalone {}

/// A slot built from the registrations before it: an `actor_with` or
/// `actor_built` registration.
pub(crate) enum AfterEarlier {}

/// Static metadata and started output of one registration slot (direct or `actor_with`).
pub(crate) trait RegistrationSlot: Send + 'static {
    /// The type this entry is looked up and deduplicated by.
    type Key: 'static;
    /// What the started entry keeps for lookups.
    type Started: Send + Sync + 'static;
    /// [`Standalone`] or [`AfterEarlier`]: which [`StartFor`] starts this
    /// slot. `StartEntry` is generic, so the two cannot be told apart by it.
    type Start;

    /// Whether this slot is looked up by `actor`. A supervisor group is
    /// looked up by each of its members.
    fn holds(actor: TypeId) -> bool {
        actor == TypeId::of::<Self::Key>()
    }

    /// The first type this slot is looked up by that `earlier` slots already
    /// hold, or that this slot itself holds twice.
    fn repeated(earlier: fn(TypeId) -> bool) -> Option<&'static str> {
        earlier(TypeId::of::<Self::Key>()).then(actor_name::<Self::Key>)
    }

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
    /// type, repeats an eager store claim, or cannot start, before anything starts.
    fn check_entries(&self) -> Result<(), StartupRefusal>;

    #[cfg(feature = "durable")]
    fn admit_store_claim(&self, claim: &StoreClaim) -> Result<(), StartupRefusal>;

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
    fn admit_store_claim(&self, _claim: &StoreClaim) -> Result<(), StartupRefusal> {
        Ok(())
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
        Slot::holds(actor) || Older::contains(actor)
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
        if let Some(actor) = Slot::repeated(Older::contains) {
            return Err(StartupRefusal::Duplicate { actor });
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
    R: StartEntry<Identity> + RegistrationSlot<Start = Standalone>,
    Older: StartFor<Identity>,
    Identity: AppIdentity,
{
    #[cfg(feature = "durable")]
    fn admit_store_claim(&self, claim: &StoreClaim) -> Result<(), StartupRefusal> {
        let (newest, older) = self;
        older.admit_store_claim(claim)?;
        newest
            .store_claim()
            .map_or(Ok(()), |held| held.admit(claim))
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
        if let Some(claim) = newest.store_claim() {
            older.admit_store_claim(&claim)?;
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
        if let Some(claim) = newest.store_claim() {
            custody.claim_store(claim)?;
        }
        let newest = newest.start(custody, mesh).await?;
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
    register_behavior::<A, _, _>(
        registered.into_behavior(),
        Box::new(A::settle_unread),
        host,
        custody,
    )
    .await
}

/// Start `behavior` as the one root of actor `A` on `host`, settling its unread
/// mailbox with `settle`, and keep its client and export root.
pub(crate) async fn register_behavior<A, B, Host>(
    behavior: B,
    settle: SettleUnread<B>,
    host: Arc<Host>,
    custody: &mut Custody,
) -> Result<Started<A>, StartupRefusal>
where
    A: RegisteredActor,
    B: LaunchOn<Host> + ShutdownLane<Outermost> + Behavior<Protocol = ProtocolOf<A>>,
    Host: Send + Sync + 'static,
{
    let actor = actor_name::<A>();
    let root = start_root_on::<_, _, Outermost>(actor, behavior, host, settle, custody)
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
