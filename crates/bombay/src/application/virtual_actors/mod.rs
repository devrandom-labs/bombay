//! Orleans/OTP Virtual Keyed Actors (`VirtualActors<Actor, Key>`, Gap B15).
//!
//! Each active `Key` spawns on demand as its own isolated Bombay actor
//! activation with an independent mailbox, `OneForOne` fault containment,
//! native `with_stash()` / `with_deadline()` compatibility, optional
//! `timers::TimerQueue` idle passivation, and `.expose_keyed()` remote routing.

mod coordinator;

use core::any::type_name;
use core::borrow::Borrow;
use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::time::Duration;
use std::sync::Arc;

use behavior::{EstablishedRecipient, Here, Inside, MessageProtocol, Never, Protocol};

use coordinator::{CoordinatorCommand, VirtualActorCoordinator};

use super::actor::{
    ActorRef, BehaviorOf, LocalCallError, LocalClient, MessageOf, ProtocolOf, RegisteredActor,
    closed,
};
use super::keyed_admission::KeyReplySlot;
use super::keyed_pool::KeyedSubmit;
use super::registration::{
    Registration, RegistrationSlot, StartEntry, StartRegistrations, StartupRefusal, start_root,
};
#[cfg(feature = "remote")]
use super::remote::{
    ExposedRegistration, KeyedActorTarget, KeyedDispatcher, KeyedRemoteActor, Meshed, RemoteActor,
};
use super::root::{LaunchOn, Outermost, ShutdownLane};
use super::{App, AppIdentity, Custody, RunningApp, actor_name};
use crate::address::{ApplicationAddresses, MailAddr};
use crate::interface::ExternalTarget;
use crate::launch::keep_unread;
use crate::local::reply::{Reply, correlate};
use crate::topology::AppSpaces;

/// Per-key fault-recovery policy for [`VirtualActors`] (`B15`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VirtualActorRecovery {
    /// Do not reactivate a key after its activation crashes.
    NoRestart,
    /// Isolate panics strictly to the failing key and allow up to `max_restarts`
    /// automatic reactivations within `window` (Erlang/OTP `OneForOne`).
    OneForOne {
        /// Maximum automatic restarts allowed per key inside `window`.
        max_restarts: u32,
        /// Rolling window over which per-key crash restarts are counted.
        window: Duration,
    },
}

impl VirtualActorRecovery {
    /// Standard `OneForOne` recovery: up to 3 restarts per key within 5 seconds.
    #[must_use]
    pub const fn standard() -> Self {
        Self::OneForOne {
            max_restarts: 3,
            window: Duration::from_secs(5),
        }
    }
}

impl Default for VirtualActorRecovery {
    fn default() -> Self {
        Self::standard()
    }
}

/// Capacity, passivation, and `OneForOne` recovery policy for [`App::virtual_actors`] (`B15`).
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VirtualActorPolicy {
    capacity: NonZeroUsize,
    idle_passivate_after: Option<Duration>,
    recovery: VirtualActorRecovery,
}

impl VirtualActorPolicy {
    /// Default maximum simultaneously active virtual actor keys (1,024).
    pub const DEFAULT_CAPACITY: NonZeroUsize = NonZeroUsize::MIN.saturating_add(1_023);

    /// Standard virtual actor policy: 1,024 max active keys, `OneForOne` restart
    /// recovery (`3` restarts / `5s`), and manual passivation until configured.
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            capacity: Self::DEFAULT_CAPACITY,
            idle_passivate_after: None,
            recovery: VirtualActorRecovery::standard(),
        }
    }

    /// Cap the maximum number of simultaneously active keyed actors.
    #[must_use]
    pub const fn capacity(mut self, capacity: NonZeroUsize) -> Self {
        self.capacity = capacity;
        self
    }

    /// Automatically retire dormant keyed actors once they have had zero
    /// in-flight calls/deferred replies for at least `idle_after`.
    #[must_use]
    pub const fn idle_passivate_after(mut self, idle_after: Duration) -> Self {
        self.idle_passivate_after = Some(idle_after);
        self
    }

    /// Select the per-key fault recovery policy (`NoRestart` or `OneForOne`).
    #[must_use]
    pub const fn recovery(mut self, recovery: VirtualActorRecovery) -> Self {
        self.recovery = recovery;
        self
    }

    /// Configured maximum active key capacity.
    #[must_use]
    pub const fn entry_capacity(&self) -> NonZeroUsize {
        self.capacity
    }

    /// Configured idle passivation timeout, if enabled.
    #[must_use]
    pub const fn idle_timeout(&self) -> Option<Duration> {
        self.idle_passivate_after
    }

    /// Configured recovery policy.
    #[must_use]
    pub const fn recovery_policy(&self) -> VirtualActorRecovery {
        self.recovery
    }
}

impl Default for VirtualActorPolicy {
    fn default() -> Self {
        Self::standard()
    }
}

/// Factory creating fresh isolated actor instances per activated `Key`.
pub trait VirtualActorFactory<Actor, Key>: Send + Sync + 'static {
    /// Construct a fresh actor instance for `key`.
    fn create(&self, key: &Key) -> Actor;
}

impl<Actor, Key, F> VirtualActorFactory<Actor, Key> for F
where
    F: Fn(&Key) -> Actor + Send + Sync + 'static,
{
    fn create(&self, key: &Key) -> Actor {
        self(key)
    }
}

/// Default factory constructing `Actor::default()` for each activated `Key`.
pub struct DefaultVirtualFactory<Actor>(PhantomData<fn() -> Actor>);

impl<Actor> Default for DefaultVirtualFactory<Actor> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<Actor: Default + 'static, Key> VirtualActorFactory<Actor, Key>
    for DefaultVirtualFactory<Actor>
{
    fn create(&self, _key: &Key) -> Actor {
        Actor::default()
    }
}

/// Unique deduplication key for one registered `(Actor, Key)` virtual actor family.
pub struct VirtualActorsKey<Actor, Key>(PhantomData<fn(Key) -> Actor>);

/// [`Registration`] kind for [`VirtualActorsSpec`].
pub enum VirtualActorsRegistration {}

/// Registration specification for a virtual keyed actor family (`B15`).
pub struct VirtualActorsSpec<Actor, Key, Factory = DefaultVirtualFactory<Actor>> {
    policy: VirtualActorPolicy,
    factory: Factory,
    marker: PhantomData<fn(Key) -> Actor>,
}

impl<Actor: Default, Key> VirtualActorsSpec<Actor, Key, DefaultVirtualFactory<Actor>> {
    /// Build a virtual actor registration using `Actor::default()` per key.
    #[must_use]
    pub fn new(policy: VirtualActorPolicy) -> Self {
        Self {
            policy,
            factory: DefaultVirtualFactory::default(),
            marker: PhantomData,
        }
    }
}

impl<Actor, Key, Factory> VirtualActorsSpec<Actor, Key, Factory> {
    /// Build a virtual actor registration with an explicit per-key `factory`.
    #[must_use]
    pub fn with_factory(policy: VirtualActorPolicy, factory: Factory) -> Self {
        Self {
            policy,
            factory,
            marker: PhantomData,
        }
    }
}

impl<Actor, Key, Factory> fmt::Debug for VirtualActorsSpec<Actor, Key, Factory> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VirtualActorsSpec")
            .field("actor", &type_name::<Actor>())
            .field("key", &type_name::<Key>())
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

impl<Actor, Key, Factory, Store, Identity> Registration<Store, Identity, VirtualActorsRegistration>
    for VirtualActorsSpec<Actor, Key, Factory>
where
    Self: StartEntry,
{
    type Entry = Self;

    fn entry(self, _store: &Store) -> Self {
        self
    }
}

pub(crate) struct StartedVirtualActors<Actor: RegisteredActor, Key> {
    coordinator:
        EstablishedRecipient<MessageProtocol<MailAddr, CoordinatorCommand<Key, ProtocolOf<Actor>>>>,
    allocations: ApplicationAddresses,
}

impl<Actor, Key, Factory> StartEntry for VirtualActorsSpec<Actor, Key, Factory>
where
    Actor: RegisteredActor,
    BehaviorOf<Actor>: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    Factory: VirtualActorFactory<Actor, Key>,
{
    type Key = VirtualActorsKey<Actor, Key>;
    type Started = StartedVirtualActors<Actor, Key>;

    fn check(&self) -> Result<(), StartupRefusal> {
        Ok(())
    }

    async fn start(self, custody: &mut Custody) -> Result<Self::Started, StartupRefusal> {
        let name = actor_name::<Self::Key>();
        let coordinator = VirtualActorCoordinator::<Actor, Key, Factory>::new(
            self.policy,
            self.factory,
            custody.host().clone(),
        );
        let root = start_root(name, coordinator, Box::new(keep_unread), custody)
            .await
            .map_err(|err| err.of(name))?;
        let recipient = root.endpoint.established_recipient();
        let allocations = custody.host().allocations.clone();
        custody.track(root.running);
        Ok(StartedVirtualActors {
            coordinator: recipient,
            allocations,
        })
    }
}

/// Cloneable typed handle to a registered Orleans/OTP virtual keyed actor family (`B15`).
pub struct VirtualActors<Actor: RegisteredActor, Key> {
    coordinator:
        EstablishedRecipient<MessageProtocol<MailAddr, CoordinatorCommand<Key, ProtocolOf<Actor>>>>,
    allocations: ApplicationAddresses,
}

impl<Actor: RegisteredActor, Key> Clone for VirtualActors<Actor, Key> {
    fn clone(&self) -> Self {
        Self {
            coordinator: self.coordinator.clone(),
            allocations: self.allocations.clone(),
        }
    }
}

impl<Actor: RegisteredActor, Key> fmt::Debug for VirtualActors<Actor, Key> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VirtualActors")
            .field("actor", &type_name::<Actor>())
            .field("key", &type_name::<Key>())
            .finish_non_exhaustive()
    }
}

struct VirtualKeyBinding<Actor: RegisteredActor, Key> {
    coordinator:
        EstablishedRecipient<MessageProtocol<MailAddr, CoordinatorCommand<Key, ProtocolOf<Actor>>>>,
    allocations: ApplicationAddresses,
    key: Key,
}

impl<Actor, Key> KeyedSubmit<MessageOf<Actor>> for VirtualKeyBinding<Actor, Key>
where
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
{
    fn submit(
        &self,
        origin: MailAddr,
        mut call: MessageOf<Actor>,
        refusal: Reply<LocalCallError>,
        reply_slot: Option<Arc<KeyReplySlot>>,
    ) -> Pin<Box<dyn Future<Output = Result<(), LocalCallError>> + Send + '_>> {
        Box::pin(async move {
            let mut failed_activation = None;
            for _attempt in 0..4 {
                let coord_origin = self.allocations.allocate().map_err(|err| {
                    LocalCallError::Allocation(crate::ExternalActorError::Allocation(err))
                })?;
                let (reply, awaited) = correlate();
                self.coordinator
                    .send_from(
                        coord_origin,
                        CoordinatorCommand::Acquire {
                            key: self.key.clone(),
                            failed_activation,
                            reply,
                        },
                    )
                    .await
                    .map_err(closed)?;
                let target = match awaited.answer::<Never>().await {
                    Ok(Ok(target)) => target,
                    Ok(Err(err)) => {
                        refusal.respond(LocalCallError::Closed).publish();
                        return Err(err);
                    }
                    Err(_) => {
                        refusal.respond(LocalCallError::Closed).publish();
                        return Err(LocalCallError::Closed);
                    }
                };
                if let Some(slot) = &reply_slot {
                    slot.bind(&target.tracker);
                }
                match target.recipient.send_from(origin, call).await {
                    Ok(()) => return Ok(()),
                    Err(err) => {
                        call = err.into_message();
                        failed_activation = Some(target.activation_id);
                    }
                }
            }
            refusal.respond(LocalCallError::Closed).publish();
            Err(LocalCallError::Closed)
        })
    }
}

impl<Actor, Key> VirtualActors<Actor, Key>
where
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
{
    pub(crate) fn from_started(started: &StartedVirtualActors<Actor, Key>) -> Self {
        Self {
            coordinator: started.coordinator.clone(),
            allocations: started.allocations.clone(),
        }
    }

    /// Project a typed [`ActorRef<Actor>`] targeting `key`, activating an isolated
    /// actor instance on demand when `key` is dormant (`B15`).
    #[must_use]
    pub fn for_key<Q>(&self, key: &Q) -> ActorRef<Actor>
    where
        Key: Borrow<Q>,
        Q: ToOwned<Owned = Key> + ?Sized,
    {
        let binding = VirtualKeyBinding::<Actor, Key> {
            coordinator: self.coordinator.clone(),
            allocations: self.allocations.clone(),
            key: key.to_owned(),
        };
        let client = LocalClient::<Actor>::keyed(binding, self.allocations.clone());
        ActorRef::new(client.into())
    }

    /// Request graceful idle passivation of the currently active actor for `key`.
    /// Returns `Ok(true)` if an active instance was signalled to retire, or `Ok(false)` if dormant.
    pub async fn passivate<Q>(&self, key: &Q) -> Result<bool, LocalCallError>
    where
        Key: Borrow<Q>,
        Q: ToOwned<Owned = Key> + ?Sized,
    {
        let origin = self.allocations.allocate().map_err(|err| {
            LocalCallError::Allocation(crate::ExternalActorError::Allocation(err))
        })?;
        let (reply, awaited) = correlate();
        self.coordinator
            .send_from(
                origin,
                CoordinatorCommand::Passivate {
                    key: key.to_owned(),
                    reply,
                },
            )
            .await
            .map_err(closed)?;
        awaited
            .answer::<Never>()
            .await
            .map_err(|_| LocalCallError::Closed)
    }

    /// Query the number of currently active virtual actor activations in this family.
    pub async fn active_count(&self) -> Result<usize, LocalCallError> {
        let origin = self.allocations.allocate().map_err(|err| {
            LocalCallError::Allocation(crate::ExternalActorError::Allocation(err))
        })?;
        let (reply, awaited) = correlate();
        self.coordinator
            .send_from(origin, CoordinatorCommand::ActiveCount { reply })
            .await
            .map_err(closed)?;
        awaited
            .answer::<Never>()
            .await
            .map_err(|_| LocalCallError::Closed)
    }
}

impl<Actors, Store, Identity> App<Actors, Store, Identity> {
    /// Register an Orleans/OTP virtual keyed actor family using `Actor::default()`
    /// for each activated key (`B15`).
    #[allow(
        private_bounds,
        reason = "only the runtime starts registered virtual actor families"
    )]
    pub fn virtual_actors<Actor, Key>(
        self,
        policy: VirtualActorPolicy,
    ) -> App<
        (
            VirtualActorsSpec<Actor, Key, DefaultVirtualFactory<Actor>>,
            Actors,
        ),
        Store,
        Identity,
    >
    where
        Actor: Default + RegisteredActor,
        VirtualActorsSpec<Actor, Key, DefaultVirtualFactory<Actor>>: StartEntry,
    {
        App {
            actors: (VirtualActorsSpec::new(policy), self.actors),
            store: self.store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
        }
    }

    /// Register an Orleans/OTP virtual keyed actor family with an explicit per-key
    /// `factory` closure (supporting both `#[bombay::actor]` and raw `Behavior`
    /// stacks such as `.with_stash().stop_on_shutdown()`, `B15`).
    #[allow(
        private_bounds,
        reason = "only the runtime starts registered virtual actor families"
    )]
    pub fn virtual_actors_with<Actor, Key, Factory>(
        self,
        policy: VirtualActorPolicy,
        factory: Factory,
    ) -> App<(VirtualActorsSpec<Actor, Key, Factory>, Actors), Store, Identity>
    where
        Actor: RegisteredActor,
        Key: Clone + Eq + Hash + Send + Sync + 'static,
        Factory: Fn(&Key) -> Actor + Send + Sync + 'static,
        VirtualActorsSpec<Actor, Key, Factory>: StartEntry,
    {
        App {
            actors: (
                VirtualActorsSpec::with_factory(policy, factory),
                self.actors,
            ),
            store: self.store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
        }
    }
}

/// Compile-time lookup witness for a registered [`VirtualActors`] family (`B15`).
#[diagnostic::on_unimplemented(
    message = "virtual actor family for `{Actor}` with key `{Key}` was not registered on this `App`",
    label = "no virtual actor family for `{Actor}` with key `{Key}` is among these registrations",
    note = "register it with `App::new().virtual_actors::<Actor, Key>(policy)` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads a started virtual actor family out of the registration list"
)]
pub trait HasVirtualActors<Actor, Key, Index>: SelectVirtualActors<Actor, Key, Index>
where
    Actor: RegisteredActor,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
{
}

impl<Actor, Key, Index, Actors> HasVirtualActors<Actor, Key, Index> for Actors
where
    Actor: RegisteredActor,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    Actors: SelectVirtualActors<Actor, Key, Index>,
{
}

#[diagnostic::on_unimplemented(
    message = "virtual actor family for `{Actor}` with key `{Key}` was not registered on this `App`",
    label = "no virtual actor family for `{Actor}` with key `{Key}` is among these registrations",
    note = "register it with `App::new().virtual_actors::<Actor, Key>(policy)` before `start`"
)]
pub(crate) trait SelectVirtualActors<Actor, Key, Index>: StartRegistrations
where
    Actor: RegisteredActor,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
{
    fn started(running: &Self::Running) -> &StartedVirtualActors<Actor, Key>;
}

impl<Actor, Key, Slot, Older> SelectVirtualActors<Actor, Key, Here> for (Slot, Older)
where
    Actor: RegisteredActor,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    Slot: RegistrationSlot<
            Key = VirtualActorsKey<Actor, Key>,
            Started = StartedVirtualActors<Actor, Key>,
        >,
    Older: StartRegistrations,
{
    fn started(running: &Self::Running) -> &StartedVirtualActors<Actor, Key> {
        &running.0
    }
}

impl<Actor, Key, Index, Slot, Older> SelectVirtualActors<Actor, Key, Inside<Index>>
    for (Slot, Older)
where
    Actor: RegisteredActor,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    Slot: RegistrationSlot,
    Older: SelectVirtualActors<Actor, Key, Index>,
{
    fn started(running: &Self::Running) -> &StartedVirtualActors<Actor, Key> {
        Older::started(&running.1)
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors: StartRegistrations, Store, Identity: AppIdentity> RunningApp<Actors, Store, Identity> {
    /// Obtain the cloneable [`VirtualActors<Actor, Key>`] handle for a registered
    /// virtual keyed actor family (`B15`).
    #[must_use]
    pub fn virtual_actors<Actor, Key, Index>(&self) -> VirtualActors<Actor, Key>
    where
        Actor: RegisteredActor,
        ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
        Key: Clone + Eq + Hash + Send + Sync + 'static,
        Actors: HasVirtualActors<Actor, Key, Index>,
    {
        let started = <Actors as SelectVirtualActors<Actor, Key, Index>>::started(&self.actors);
        VirtualActors::from_started(started)
    }
}

#[cfg(feature = "remote")]
impl<Actor, Key> KeyedActorTarget<Actor, Key> for VirtualActors<Actor, Key>
where
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
{
    fn for_key(&self, key: Key) -> ActorRef<Actor> {
        Self::for_key(self, &key)
    }
}

/// Key-routed remote exposure for a [`VirtualActorsSpec`] virtual actor family (`B4`, `B15`).
#[cfg(feature = "remote")]
#[derive(Debug)]
pub struct ExposedVirtualActors<Actor, Key, Factory = DefaultVirtualFactory<Actor>> {
    registration: VirtualActorsSpec<Actor, Key, Factory>,
}

#[cfg(feature = "remote")]
impl<Actor, Key, Factory> VirtualActorsSpec<Actor, Key, Factory> {
    /// Expose this virtual keyed actor family on the mesh, routing each verified
    /// remote call by its `#[bombay(route_key)]` parameter to an isolated per-key
    /// actor activation (`B4`, `B15`).
    pub fn expose_keyed(self) -> ExposedVirtualActors<Actor, Key, Factory>
    where
        Actor: KeyedRemoteActor<RouteKey = Key>,
        Key: Ord + Hash + Clone + Send + Sync + 'static,
    {
        ExposedVirtualActors { registration: self }
    }
}

#[cfg(feature = "remote")]
impl<Actor, Key, Factory, Store, Identity> Registration<Store, Identity, ExposedRegistration>
    for ExposedVirtualActors<Actor, Key, Factory>
where
    Actor: KeyedRemoteActor<RouteKey = Key>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    VirtualActorsSpec<Actor, Key, Factory>:
        StartEntry<Key = VirtualActorsKey<Actor, Key>, Started = StartedVirtualActors<Actor, Key>>,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg = Actor::Call>,
    Identity: Meshed,
{
    type Entry = Self;

    fn entry(self, _store: &Store) -> Self {
        self
    }
}

#[cfg(feature = "remote")]
impl<Actor, Key, Factory> StartEntry for ExposedVirtualActors<Actor, Key, Factory>
where
    Actor: KeyedRemoteActor<RouteKey = Key>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    VirtualActorsSpec<Actor, Key, Factory>:
        StartEntry<Key = VirtualActorsKey<Actor, Key>, Started = StartedVirtualActors<Actor, Key>>,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg = Actor::Call>,
{
    type Key = VirtualActorsKey<Actor, Key>;
    type Started = StartedVirtualActors<Actor, Key>;

    fn check(&self) -> Result<(), StartupRefusal> {
        StartEntry::check(&self.registration)
    }

    fn exposed_protocol() -> Option<&'static str> {
        Some(<Actor as RemoteActor>::PROTOCOL)
    }

    fn exposed_schema_version() -> core::num::NonZeroU64 {
        <Actor as RemoteActor>::SCHEMA_VERSION
    }

    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<StartedVirtualActors<Actor, Key>, StartupRefusal>> + Send + '_
    {
        StartEntry::start(self.registration, custody)
    }

    async fn expose<Id: crate::remote_adapter::MeshIdentity>(
        started: &StartedVirtualActors<Actor, Key>,
        mesh: &Arc<crate::remote_adapter::Mesh<Id>>,
    ) -> Result<Option<crate::remote_adapter::Exposure>, crate::remote_adapter::MeshStartupError>
    {
        let responder = KeyedDispatcher::<Actor, _> {
            target: VirtualActors::from_started(started),
            actor: PhantomData,
        };
        mesh.expose(<Actor as RemoteActor>::PROTOCOL, responder)
            .await
            .map(Some)
    }
}
