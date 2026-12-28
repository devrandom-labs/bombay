//! Startup wiring context (`App::actor_with` & `StartupContext`, Gap B1).

use core::any::TypeId;
use core::fmt;
#[cfg(feature = "remote")]
use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;
#[cfg(feature = "remote")]
use core::num::NonZeroU64;
#[cfg(feature = "remote")]
use std::sync::Arc;

use behavior::Protocol;

use super::actor::{ActorRef, BehaviorOf, MethodCalls, ProtocolOf, RegisteredActor};
#[cfg(feature = "durable")]
use super::aggregate::HasAggregate;
#[cfg(feature = "durable")]
use super::custody::StoreClaim;
use super::dynamic_supervisor::{
    DynamicSupervisorRef, HasDynamicSupervisor, SelectDynamicSupervisor,
};
use super::endpoint::EndpointRef;
use super::identity::{AppIdentity, ApplicationIdentity};
use super::keyed_pool::{HasKeyedPool, KeyedPoolRef, SelectKeyedPool};
use super::registration::{
    AfterEarlier, HasActor, Registration, RegistrationSlot, SelectActor, Standalone, StartEntry,
    StartFor, StartRegistrations, StartupRefusal,
};
#[cfg(feature = "remote")]
use super::remote::Meshed;
#[cfg(feature = "remote")]
use super::remote_refs::{
    RemoteFanOutProtocol, RemoteFanOutRef, RemoteProtocol, RemoteRef, actor_operation_policy,
};
use super::virtual_actors::{
    HasVirtualActors, SelectVirtualActors, VirtualActors, VirtualEntityBehavior,
};
use super::{App, Custody, Registrations, ShutdownSignal, StopHandle, calls};
use crate::address::MailAddr;
#[cfg(feature = "durable")]
use crate::durable::{Entities, EntityRef, Hosted, ReadOnlyEntities, ReadOnlyEntityRef};
#[cfg(feature = "remote")]
use crate::ports::identity::NodeAid;
#[cfg(feature = "remote")]
use crate::remote_adapter::{
    Exposure, FanOutCaller, Mesh, MeshControl, MeshIdentity, MeshStartupError, RemoteCaller,
    RemoteRefusal,
};

/// Compile-time verified startup wiring view passed to [`App::actor_with`] (`B1`).
///
/// Exposes typed handles to every earlier registration on [`App`], the
/// application's [`StopHandle`], and (when `.identity(...)` is configured)
/// typed `RemoteRef` / `RemoteFanOutRef` handles to peer actors before the
/// constructed actor runs its `D-INIT-1` initialization fold.
///
/// Looking up an unregistered actor or aggregate fails to compile:
///
/// ```compile_fail,E0277
/// use bombay::prelude::*;
///
/// #[derive(Default)]
/// struct Missing;
/// #[bombay::actor]
/// impl Missing {
///     fn ping(&self) -> u64 { 1 }
/// }
///
/// struct Consumer {
///     missing: ActorRef<Missing>,
/// }
/// #[bombay::actor]
/// impl Consumer {
///     fn ping(&self) -> u64 { 0 }
/// }
///
/// let _app = App::new().actor_with(|ctx| Consumer {
///     missing: ctx.actor::<Missing, _>(),
/// });
/// ```
///
/// ```compile_fail,E0277
/// use bombay::prelude::*;
///
/// #[derive(Default)]
/// struct Child;
/// #[bombay::actor]
/// impl Child {
///     fn run(&self) -> u64 { 1 }
/// }
///
/// struct Coordinator {
///     sup: DynamicSupervisorRef<Child, String>,
/// }
/// #[bombay::actor]
/// impl Coordinator {
///     fn ping(&self) -> u64 { 0 }
/// }
///
/// let _app = App::new().actor_with(|ctx| Coordinator {
///     sup: ctx.dynamic_supervisor::<Child, String, _>(),
/// });
/// ```
///
/// Generic code names the context with the public bounds alone:
/// `Actors: Registrations<Identity>` and `Identity: ApplicationIdentity`.
pub struct StartupContext<'a, Actors, Store, Identity>
where
    Actors: Registrations<Identity>,
    Identity: ApplicationIdentity,
{
    pub(crate) actors: &'a <Actors as StartRegistrations>::Running,
    pub(crate) custody: &'a Custody,
    #[cfg_attr(
        not(feature = "remote"),
        allow(
            dead_code,
            reason = "mesh references are read by remote StartupContext getters"
        )
    )]
    pub(crate) mesh: &'a Identity::Running,
    /// The context names the store it was built on, so generic code can ask for
    /// one; no getter reads the store itself.
    _store: PhantomData<fn() -> Store>,
}

impl<Actors: Registrations<Identity>, Store, Identity: ApplicationIdentity> fmt::Debug
    for StartupContext<'_, Actors, Store, Identity>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StartupContext")
            .field("actors", &core::any::type_name::<Actors>())
            .finish_non_exhaustive()
    }
}

impl<'a, Actors: Registrations<Identity>, Store, Identity: ApplicationIdentity>
    StartupContext<'a, Actors, Store, Identity>
{
    /// The context of one deferred registration over `actors`, which started
    /// before it.
    pub(crate) const fn new(
        actors: &'a <Actors as StartRegistrations>::Running,
        custody: &'a Custody,
        mesh: &'a Identity::Running,
    ) -> Self {
        Self {
            actors,
            custody,
            mesh,
            _store: PhantomData,
        }
    }

    /// Obtain the typed [`ActorRef`] of an earlier registered actor `Actor`.
    #[must_use]
    pub fn actor<Actor, Index>(&self) -> ActorRef<Actor>
    where
        Actor: RegisteredActor,
        Actors: HasActor<Actor, Index>,
    {
        <Actors as SelectActor<Actor, Index>>::started(self.actors)
            .client
            .clone()
    }

    /// Obtain a flat [`EndpointRef`] for an earlier registered actor `Actor`,
    /// erasing internal behavior wrappers (`None` for pools).
    #[must_use]
    pub fn endpoint<Actor, Index>(&self) -> Option<EndpointRef<ProtocolOf<Actor>>>
    where
        Actor: RegisteredActor,
        Actors: HasActor<Actor, Index>,
    {
        let actor = self.actor::<Actor, Index>();
        calls::endpoint::<Actor>(&actor)
    }

    /// Obtain the typed [`KeyedPoolRef`] of an earlier registered keyed pool.
    #[must_use]
    pub fn keyed_pool<Actor, Key, Index>(&self) -> KeyedPoolRef<Actor, Key>
    where
        Actor: MethodCalls + RegisteredActor,
        Key: Ord + Hash + Clone + Send + Sync + 'static,
        Actors: HasKeyedPool<Actor, Key, Index>,
    {
        let started = <Actors as SelectKeyedPool<Actor, Key, Index>>::started(self.actors);
        KeyedPoolRef::from_started(started, self.custody.host().allocations.clone())
    }

    /// Obtain the typed [`DynamicSupervisorRef`] of an earlier registered
    /// dynamic supervisor for `(Child, Key)`.
    #[must_use]
    pub fn dynamic_supervisor<Child, Key, Index>(&self) -> DynamicSupervisorRef<Child, Key>
    where
        Child: RegisteredActor,
        ProtocolOf<Child>: Protocol<Addr = MailAddr>,
        Key: Clone + Ord + fmt::Debug + Send + Sync + 'static,
        Actors: HasDynamicSupervisor<Child, Key, Index>,
    {
        let started = <Actors as SelectDynamicSupervisor<Child, Key, Index>>::started(self.actors);
        DynamicSupervisorRef::from_started(started)
    }

    /// Obtain the cloneable [`VirtualActors<Actor, Key>`] handle of an earlier
    /// registered virtual keyed actor family (`B15`).
    #[allow(
        private_bounds,
        reason = "virtual actor behaviors must be launchable on the application runtime"
    )]
    #[must_use]
    pub fn virtual_actors<Actor, Key, Index>(
        &self,
    ) -> VirtualActors<Actor, Key, <Actors as HasVirtualActors<Actor, Key, Index>>::Factory>
    where
        Actor: RegisteredActor,
        ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
        Key: Clone + Eq + Hash + Send + Sync + 'static,
        BehaviorOf<Actor>: VirtualEntityBehavior,
        Actors: HasVirtualActors<Actor, Key, Index>,
    {
        let started = <Actors as SelectVirtualActors<Actor, Key, Index>>::started(self.actors);
        VirtualActors::from_started(started)
    }

    /// Obtain a cloneable [`StopHandle`] that requests orderly application stop.
    #[must_use]
    pub fn stop_handle(&self) -> StopHandle {
        StopHandle {
            requested: self.custody.stop.clone(),
        }
    }

    /// Obtain a cloneable [`ShutdownSignal`]. It also observes the actors that start
    /// after the one being constructed.
    #[must_use]
    pub fn shutdown_signal(&self) -> ShutdownSignal {
        self.custody.shutdown_signal()
    }

    /// Obtain a cloneable runtime [`MeshControl`] handle before actors finish
    /// startup activation (`B11`).
    #[cfg(feature = "remote")]
    #[must_use]
    pub fn mesh_control(&self) -> MeshControl<<Identity as Meshed>::Id>
    where
        Identity: Meshed,
    {
        MeshControl::new(Arc::clone(Identity::mesh(self.mesh)))
    }

    /// Obtain a typed [`RemoteRef`] to `Remote` on `peer`.
    #[cfg(feature = "remote")]
    #[must_use]
    pub fn remote<Remote: RemoteProtocol>(
        &self,
        peer: NodeAid,
    ) -> RemoteRef<Remote, <Identity as Meshed>::Id>
    where
        Identity: Meshed,
    {
        RemoteCaller::new(
            Arc::clone(Identity::mesh(self.mesh)),
            peer,
            Remote::PROTOCOL,
        )
        .with_schema_version(Remote::SCHEMA_VERSION)
        .into()
    }

    /// Build a bounded read-only [`RemoteFanOutRef`] across `peers`.
    ///
    /// # Errors
    /// Returns [`RemoteRefusal::Query`] if `peers` is empty, contains duplicates,
    /// or exceeds `max_fan_out_responders`.
    #[cfg(feature = "remote")]
    pub fn remote_fan_out<Remote: RemoteFanOutProtocol>(
        &self,
        peers: Vec<NodeAid>,
    ) -> Result<RemoteFanOutRef<Remote, <Identity as Meshed>::Id>, RemoteRefusal>
    where
        Identity: Meshed,
    {
        let caller = FanOutCaller::new(
            Arc::clone(Identity::mesh(self.mesh)),
            peers,
            Remote::PROTOCOL,
            Remote::SCHEMA_VERSION,
            actor_operation_policy::<Remote>,
        )?;
        Ok(caller.into())
    }
}

#[cfg(feature = "durable")]
impl<Actors: Registrations<Identity>, Store, Identity: ApplicationIdentity>
    StartupContext<'_, Actors, Store, Identity>
{
    /// Obtain the cloneable [`Entities`] family handle for an earlier
    /// registered aggregate `A`.
    #[must_use]
    pub fn entities<A, Index>(&self) -> Entities<A>
    where
        A: Hosted,
        Actors: HasAggregate<A, Index>,
    {
        Entities::new(Actors::family(self.actors).clone())
    }

    /// Shorthand for `self.entities::<A, _>().get(id)`.
    #[must_use]
    pub fn entity<A, Index>(&self, id: impl Into<A::Id>) -> EntityRef<A>
    where
        A: Hosted,
        Actors: HasAggregate<A, Index>,
    {
        self.entities::<A, Index>().get(id)
    }

    /// Obtain the [`ReadOnlyEntities`] family handle for an earlier registered
    /// aggregate `A`: it reads state and versions, and cannot run commands.
    #[must_use]
    pub fn entities_read_only<A, Index>(&self) -> ReadOnlyEntities<A>
    where
        A: Hosted,
        Actors: HasAggregate<A, Index>,
    {
        self.entities::<A, Index>().read_only()
    }

    /// Shorthand for `self.entities_read_only::<A, _>().get(id)`.
    #[must_use]
    pub fn entity_read_only<A, Index>(&self, id: impl Into<A::Id>) -> ReadOnlyEntityRef<A>
    where
        A: Hosted,
        Actors: HasAggregate<A, Index>,
    {
        self.entity::<A, Index>(id).read_only()
    }
}

/// Builds what one deferred registration registers, once `Older` is running.
///
/// The application keeps the build itself, never a closure around it: such a
/// closure would name every earlier registration once more, and the type of `App`
/// would double with each deferred registration.
pub(crate) trait BuildFrom<Older, Store, Identity>: Send + 'static
where
    Older: Registrations<Identity>,
    Identity: ApplicationIdentity,
{
    /// The registration or hosting this builds.
    type Product;

    fn build_from(
        self,
        older: &<Older as StartRegistrations>::Running,
        custody: &Custody,
        mesh: &<Identity as AppIdentity>::Running,
    ) -> Self::Product;
}

impl<Build, Product, Older, Store, Identity> BuildFrom<Older, Store, Identity> for Build
where
    Build: FnOnce(
            &StartupContext<'_, <Older as Registrations<Identity>>::Entries, Store, Identity>,
        ) -> Product
        + Send
        + 'static,
    Older: Registrations<Identity>,
    Identity: ApplicationIdentity,
{
    type Product = Product;

    fn build_from(
        self,
        older: &<Older as StartRegistrations>::Running,
        custody: &Custody,
        mesh: &<Identity as AppIdentity>::Running,
    ) -> Product {
        self(&StartupContext::new(older, custody, mesh))
    }
}

/// Turns the product of a deferred build into the entry the application starts.
/// `Binding` is [`Registered`] or [`StoreHosting`].
pub(crate) trait BindEntry<Binding, Store, Identity, Entry> {
    fn bind(self, store: &Store) -> Entry;
}

/// Binds a product through its [`Registration`] of kind `Kind`.
pub struct Registered<Kind> {
    kind: PhantomData<fn() -> Kind>,
}

impl<Product, Kind, Store, Identity, Entry> BindEntry<Registered<Kind>, Store, Identity, Entry>
    for Product
where
    Product: Registration<Store, Identity, Kind, Entry = Entry>,
    Identity: ApplicationIdentity,
{
    fn bind(self, store: &Store) -> Entry {
        self.entry(store)
    }
}

/// Binds a product that hosts something on the application's configured store.
pub enum StoreHosting {}

/// An entry that hosts `Hosting` on the application's store.
pub(crate) trait HostedOn<Store, Hosting> {
    fn hosted(store: &Store, hosting: Hosting) -> Self;
}

impl<Hosting, Store, Identity, Entry> BindEntry<StoreHosting, Store, Identity, Entry> for Hosting
where
    Entry: HostedOn<Store, Hosting>,
{
    fn bind(self, store: &Store) -> Entry {
        Entry::hosted(store, self)
    }
}

/// Deferred registration entry built via [`App::actor_with`] or
/// [`App::actor_built`].
///
/// `Build` is the closure or [`BuiltBy`](super::BuiltBy) that builds it from the
/// earlier registrations, and `Entry` is what then starts.
pub struct DeferredRegistration<Build, Binding, Entry, Store> {
    build: Build,
    store: Store,
    entry: PhantomData<fn() -> (Binding, Entry)>,
}

impl<Build, Binding, Entry, Store> fmt::Debug
    for DeferredRegistration<Build, Binding, Entry, Store>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DeferredRegistration")
            .field("entry", &core::any::type_name::<Entry>())
            .finish_non_exhaustive()
    }
}

impl<Build, Binding, Entry, Store> RegistrationSlot
    for DeferredRegistration<Build, Binding, Entry, Store>
where
    Build: Send + 'static,
    Binding: 'static,
    Entry: RegistrationSlot,
    Store: Send + 'static,
{
    type Key = Entry::Key;
    type Started = Entry::Started;
    type Start = AfterEarlier;

    fn holds(actor: TypeId) -> bool {
        Entry::holds(actor)
    }

    fn repeated(earlier: fn(TypeId) -> bool) -> Option<&'static str> {
        Entry::repeated(earlier)
    }

    #[cfg(feature = "remote")]
    fn exposed_protocol() -> Option<&'static str> {
        Entry::exposed_protocol()
    }

    #[cfg(feature = "remote")]
    fn exposed_schema_version() -> NonZeroU64 {
        Entry::exposed_schema_version()
    }

    #[cfg(feature = "remote")]
    fn has_deferred_topic_gate(started: &Self::Started) -> bool {
        Entry::has_deferred_topic_gate(started)
    }

    #[cfg(feature = "remote")]
    fn expose<Id: MeshIdentity>(
        started: &Self::Started,
        mesh: &Arc<Mesh<Id>>,
    ) -> impl Future<Output = Result<Option<Exposure>, MeshStartupError>> + Send {
        Entry::expose(started, mesh)
    }
}

#[allow(
    private_bounds,
    reason = "only the runtime starts registrations; applications build the list through `App::actor_with`"
)]
impl<Build, Binding, Entry, Store, Older, Identity> Registrations<Identity>
    for (DeferredRegistration<Build, Binding, Entry, Store>, Older)
where
    Build: BuildFrom<Older, Store, Identity>,
    Build::Product: BindEntry<Binding, Store, Identity, Entry>,
    Binding: 'static,
    Entry: StartEntry<Identity> + RegistrationSlot<Start = Standalone>,
    Store: Send + 'static,
    Older: Registrations<Identity>,
    Identity: ApplicationIdentity,
{
    type Entries = (Entry, <Older as Registrations<Identity>>::Entries);
}

impl<Build, Binding, Entry, Store, Older, Identity> StartFor<Identity>
    for (DeferredRegistration<Build, Binding, Entry, Store>, Older)
where
    Build: BuildFrom<Older, Store, Identity>,
    Build::Product: BindEntry<Binding, Store, Identity, Entry>,
    Binding: 'static,
    Entry: StartEntry<Identity> + RegistrationSlot<Start = Standalone>,
    Store: Send + 'static,
    Older: Registrations<Identity>,
    Identity: ApplicationIdentity,
{
    fn check_entries(&self) -> Result<(), StartupRefusal> {
        let (_newest, older) = self;
        older.check_entries()?;
        Self::check_slot_static()
    }

    #[cfg(feature = "durable")]
    fn admit_store_claim(&self, claim: &StoreClaim) -> Result<(), StartupRefusal> {
        let (_newest, older) = self;
        older.admit_store_claim(claim)
    }

    #[cfg(feature = "durable")]
    fn needs_fault_withdrawal(&self) -> bool {
        let (_newest, older) = self;
        older.needs_fault_withdrawal()
    }

    async fn start_with_identity(
        self,
        custody: &mut Custody,
        mesh: &Identity::Running,
    ) -> Result<Self::Running, StartupRefusal> {
        let (newest, older) = self;
        let older_running = Box::pin(older.start_with_identity(custody, mesh)).await?;
        let DeferredRegistration { build, store, .. } = newest;
        let entry = build
            .build_from(&older_running, &*custody, mesh)
            .bind(&store);
        entry.check()?;
        #[cfg(feature = "durable")]
        if entry.needs_fault_withdrawal() && custody.mesh_withdraw_tx.is_none() {
            custody.mesh_withdraw_tx = Identity::fault_withdraw_hook(mesh, custody).await?;
        }
        #[cfg(feature = "durable")]
        entry
            .store_claims()
            .into_iter()
            .try_for_each(|claim| custody.claim_store(claim))?;
        let started = entry.start(custody, mesh).await?;
        Ok((started, older_running))
    }
}

pub(crate) type DeferredEntryApp<Build, Binding, Entry, Actors, Store, Identity> =
    App<(DeferredRegistration<Build, Binding, Entry, Store>, Actors), Store, Identity>;

/// Application builder extended with one deferred [`App::actor_with`] or
/// [`App::actor_built`] registration.
///
/// `Build` is the closure `actor_with` took. Name the type through a
/// [`StartupBuilder`](super::StartupBuilder) and [`BuiltApp`](super::BuiltApp) instead
/// where a signature has to spell it.
pub type DeferredApp<Build, Reg, Kind, Actors, Store, Identity> = DeferredEntryApp<
    Build,
    Registered<Kind>,
    <Reg as Registration<Store, Identity, Kind>>::Entry,
    Actors,
    Store,
    Identity,
>;

impl<Actors, Store, Identity> App<Actors, Store, Identity>
where
    Actors: Registrations<Identity>,
    Store: Clone + Send + 'static,
    Identity: ApplicationIdentity,
{
    /// Register an actor, pool, supervised actor, exposed actor, or aggregate
    /// constructed from a [`StartupContext`] over all earlier registrations (`B1`).
    ///
    /// Every referenced handle (`ctx.entities::<A, _>()`, `ctx.actor::<B, _>()`,
    /// `ctx.keyed_pool::<B, K, _>()`, `ctx.dynamic_supervisor::<C, K, _>()`,
    /// `ctx.remote::<R>(peer)`, `ctx.stop_handle()`) is verified at compile time.
    /// If activation fails, earlier started registrations drain and retire in
    /// reverse declaration order before [`App::start`] returns [`StartupError`](crate::StartupError).
    pub fn actor_with<Build, Reg, Kind>(
        self,
        build: Build,
    ) -> DeferredApp<Build, Reg, Kind, Actors, Store, Identity>
    where
        Build: FnOnce(
                &StartupContext<'_, <Actors as Registrations<Identity>>::Entries, Store, Identity>,
            ) -> Reg
            + Send
            + 'static,
        Reg: Registration<Store, Identity, Kind> + 'static,
        Kind: 'static,
    {
        self.deferred_entry(build)
    }

    pub(crate) fn deferred_entry<Build, Binding, Entry>(
        self,
        build: Build,
    ) -> DeferredEntryApp<Build, Binding, Entry, Actors, Store, Identity> {
        let registration = DeferredRegistration {
            build,
            store: self.store.clone(),
            entry: PhantomData,
        };
        App {
            actors: (registration, self.actors),
            store: self.store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
            shutdown_budget: self.shutdown_budget,
        }
    }
}
