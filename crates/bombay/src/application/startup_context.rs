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
#[cfg(feature = "durable")]
use mnesis_store::inbox::PolicyInbox;

use super::actor::{ActorRef, MethodCalls, ProtocolOf, RegisteredActor};
#[cfg(feature = "durable")]
use super::aggregate::{
    HasAggregate, RegisteredEntities, RegisteredEntityRef, RegisteredReadOnlyEntities,
    RegisteredReadOnlyEntityRef, SelectAggregate,
};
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
use super::{App, Custody, Registrations, ShutdownSignal, StopHandle};
use crate::address::MailAddr;
#[cfg(feature = "durable")]
use crate::durable::mnesis_port::{IdOf, StreamScope};
#[cfg(feature = "durable")]
use crate::durable::placement::Assignments;
#[cfg(feature = "durable")]
use crate::durable::{
    ConfiguredStore, Entities, EventCodec, Hosted, MnesisOutbox, MnesisReminders,
};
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
    pub(crate) store: PhantomData<fn() -> &'a Store>,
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

impl<Actors: Registrations<Identity>, Store, Identity: ApplicationIdentity>
    StartupContext<'_, Actors, Store, Identity>
{
    /// Obtain the typed [`ActorRef`] of an earlier registered actor `Actor`.
    #[must_use]
    pub fn actor<Actor, Index>(&self) -> ActorRef<Actor>
    where
        Actor: RegisteredActor,
        Actors: HasActor<Actor, Index>,
    {
        ActorRef::new(
            <Actors as SelectActor<Actor, Index>>::started(self.actors)
                .client
                .clone(),
        )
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
        ActorRef::endpoint(&actor)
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
    pub fn virtual_actors<Actor, Key, Index>(&self) -> VirtualActors<Actor, Key>
    where
        Actor: RegisteredActor,
        ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
        Key: Clone + Eq + Hash + Send + Sync + 'static,
        behavior_actors::StopOnShutdown<super::actor::BehaviorOf<Actor>>:
            VirtualEntityBehavior<ProtocolOf<Actor>>,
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
        RemoteRef::from_caller(
            RemoteCaller::new(
                Arc::clone(Identity::mesh(self.mesh)),
                peer,
                Remote::PROTOCOL,
            )
            .with_schema_version(Remote::SCHEMA_VERSION),
        )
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
        Ok(RemoteFanOutRef::from_caller(caller))
    }
}

#[cfg(feature = "durable")]
impl<Actors, Backend, Codec, Authority, Identity>
    StartupContext<'_, Actors, ConfiguredStore<Backend, Codec, Authority>, Identity>
where
    Actors: Registrations<Identity>,
    Identity: ApplicationIdentity,
{
    /// Obtain the cloneable [`Entities`] family handle for an earlier
    /// registered aggregate `Aggregate`.
    #[must_use]
    pub fn entities<Aggregate, Index>(
        &self,
    ) -> RegisteredEntities<Actors, Aggregate, Backend, Codec, Authority, Index>
    where
        Aggregate: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<Aggregate>,
        Authority: Assignments<IdOf<Aggregate>>,
        Actors: HasAggregate<Aggregate, Backend, Codec, Authority, Index>,
    {
        let family =
            <Actors as SelectAggregate<Aggregate, Backend, Codec, Authority, Index>>::family(
                self.actors,
            );
        Entities::new(
            family.entities.clone(),
            family.port.clone(),
            self.custody.host().allocations.clone(),
        )
    }

    /// Shorthand for `self.entities::<Aggregate, _>().get(id)`.
    #[must_use]
    pub fn entity<Aggregate, Index>(
        &self,
        id: impl Into<Aggregate::Id>,
    ) -> RegisteredEntityRef<Actors, Aggregate, Backend, Codec, Authority, Index>
    where
        Aggregate: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<Aggregate>,
        Authority: Assignments<IdOf<Aggregate>>,
        Actors: HasAggregate<Aggregate, Backend, Codec, Authority, Index>,
    {
        self.entities::<Aggregate, Index>().get(id)
    }

    /// Obtain the [`ReadOnlyEntities`](crate::durable::ReadOnlyEntities) family handle for an earlier registered aggregate
    /// `Aggregate`: it reads state and versions, and cannot run commands.
    #[must_use]
    pub fn entities_read_only<Aggregate, Index>(
        &self,
    ) -> RegisteredReadOnlyEntities<Actors, Aggregate, Backend, Codec, Authority, Index>
    where
        Aggregate: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<Aggregate>,
        Authority: Assignments<IdOf<Aggregate>>,
        Actors: HasAggregate<Aggregate, Backend, Codec, Authority, Index>,
    {
        self.entities::<Aggregate, Index>().read_only()
    }

    /// Shorthand for `self.entities_read_only::<Aggregate, _>().get(id)`.
    #[must_use]
    pub fn entity_read_only<Aggregate, Index>(
        &self,
        id: impl Into<Aggregate::Id>,
    ) -> RegisteredReadOnlyEntityRef<Actors, Aggregate, Backend, Codec, Authority, Index>
    where
        Aggregate: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<Aggregate>,
        Authority: Assignments<IdOf<Aggregate>>,
        Actors: HasAggregate<Aggregate, Backend, Codec, Authority, Index>,
    {
        self.entity::<Aggregate, Index>(id).read_only()
    }

    /// Obtain a [`MnesisOutbox`] bound to aggregate `Aggregate`'s store and
    /// stream addressing.
    #[must_use]
    pub fn outbox_for<Aggregate, Index>(&self) -> MnesisOutbox<Backend>
    where
        Aggregate: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<Aggregate>,
        Authority: Assignments<IdOf<Aggregate>>,
        Actors: HasAggregate<Aggregate, Backend, Codec, Authority, Index>,
    {
        let family =
            <Actors as SelectAggregate<Aggregate, Backend, Codec, Authority, Index>>::family(
                self.actors,
            );
        family.port.outbox()
    }

    /// Obtain a [`MnesisReminders`] bound to aggregate `Aggregate`'s store,
    /// stream addressing, and shared scope cache.
    #[must_use]
    pub fn reminders_for<Aggregate, Index>(&self) -> MnesisReminders<Backend>
    where
        Aggregate: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<Aggregate>,
        Authority: Assignments<IdOf<Aggregate>>,
        Actors: HasAggregate<Aggregate, Backend, Codec, Authority, Index>,
    {
        let family =
            <Actors as SelectAggregate<Aggregate, Backend, Codec, Authority, Index>>::family(
                self.actors,
            );
        family.port.reminders()
    }
}

type DeferredBuild<Entry, Actors, Mesh> = Box<dyn FnOnce(&Actors, &Custody, &Mesh) -> Entry + Send>;

/// Deferred registration entry built via [`App::actor_with`] or
/// [`App::actor_built`].
///
/// Erasing the one-shot startup build closure keeps `App<Actors, ..>` free of
/// nested closure types so chaining arbitrary numbers of `.actor_with` stages
/// compiles cleanly instead of growing exponentially (`O(2^N)`).
pub struct DeferredRegistration<Entry, EarlierEntries, Identity>
where
    EarlierEntries: Registrations<Identity>,
    Identity: ApplicationIdentity,
{
    build: DeferredBuild<
        Entry,
        <EarlierEntries as StartRegistrations>::Running,
        <Identity as AppIdentity>::Running,
    >,
}

impl<Entry, EarlierEntries, Identity> fmt::Debug
    for DeferredRegistration<Entry, EarlierEntries, Identity>
where
    EarlierEntries: Registrations<Identity>,
    Identity: ApplicationIdentity,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DeferredRegistration")
            .field("entry", &core::any::type_name::<Entry>())
            .finish_non_exhaustive()
    }
}

impl<Entry, EarlierEntries, Identity> RegistrationSlot
    for DeferredRegistration<Entry, EarlierEntries, Identity>
where
    Entry: RegistrationSlot,
    EarlierEntries: Registrations<Identity>,
    Identity: ApplicationIdentity,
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
impl<Entry, Older, Identity> Registrations<Identity>
    for (
        DeferredRegistration<Entry, <Older as Registrations<Identity>>::Entries, Identity>,
        Older,
    )
where
    Entry: StartEntry<Identity> + RegistrationSlot<Start = Standalone>,
    Older: Registrations<Identity>,
    Identity: ApplicationIdentity,
{
    type Entries = (Entry, <Older as Registrations<Identity>>::Entries);
}

impl<Entry, Older, Identity> StartFor<Identity>
    for (
        DeferredRegistration<Entry, <Older as Registrations<Identity>>::Entries, Identity>,
        Older,
    )
where
    Entry: StartEntry<Identity> + RegistrationSlot<Start = Standalone>,
    Older: Registrations<Identity>,
    Identity: AppIdentity,
{
    fn check_entries(&self) -> Result<(), StartupRefusal> {
        let (_newest, older) = self;
        older.check_entries()?;
        Self::check_slot_static()
    }

    #[cfg(feature = "durable")]
    fn conflicting_eager_stream_scope(&self, scope: &StreamScope) -> Option<&'static str> {
        let (_newest, older) = self;
        older.conflicting_eager_stream_scope(scope)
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
        let entry = (newest.build)(&older_running, &*custody, mesh);
        entry.check()?;
        #[cfg(feature = "durable")]
        if entry.needs_fault_withdrawal() && custody.mesh_withdraw_tx.is_none() {
            custody.mesh_withdraw_tx = Identity::fault_withdraw_hook(mesh, custody).await?;
        }
        #[cfg(feature = "durable")]
        if let Some(claimed) = entry.stream_scope() {
            custody.claim_stream_scope(claimed)?;
        }
        let started = entry.start(custody, mesh).await?;
        Ok((started, older_running))
    }
}

pub(crate) type DeferredEntryApp<Entry, Actors, Store, Identity> = App<
    (
        DeferredRegistration<Entry, <Actors as Registrations<Identity>>::Entries, Identity>,
        Actors,
    ),
    Store,
    Identity,
>;

/// Application builder extended with one deferred [`App::actor_with`] or
/// [`App::actor_built`] registration.
pub type DeferredApp<Reg, Kind, Actors, Store, Identity> =
    DeferredEntryApp<<Reg as Registration<Store, Identity, Kind>>::Entry, Actors, Store, Identity>;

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
    ) -> DeferredApp<Reg, Kind, Actors, Store, Identity>
    where
        Build: FnOnce(
                &StartupContext<'_, <Actors as Registrations<Identity>>::Entries, Store, Identity>,
            ) -> Reg
            + Send
            + 'static,
        Reg: Registration<Store, Identity, Kind> + 'static,
        Kind: 'static,
    {
        let store_copy = self.store.clone();
        self.deferred_entry(Box::new(move |older_running, custody, mesh| {
            let context: StartupContext<
                '_,
                <Actors as Registrations<Identity>>::Entries,
                Store,
                Identity,
            > = StartupContext {
                actors: older_running,
                custody,
                mesh,
                store: PhantomData,
            };
            build(&context).entry(&store_copy)
        }))
    }

    pub(crate) fn deferred_entry<Entry>(
        self,
        build: DeferredBuild<
            Entry,
            <<Actors as Registrations<Identity>>::Entries as StartRegistrations>::Running,
            <Identity as AppIdentity>::Running,
        >,
    ) -> DeferredEntryApp<Entry, Actors, Store, Identity>
    where
        Entry: StartEntry<Identity> + RegistrationSlot<Start = Standalone>,
    {
        App {
            actors: (DeferredRegistration { build }, self.actors),
            store: self.store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
        }
    }
}
