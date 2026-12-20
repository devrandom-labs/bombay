//! Orleans/OTP Virtual Keyed Actors (`VirtualActors<Actor, Key>`, Gap B15).
//!
//! Runs directly on Bombay's canonical [`InstalledEntityFamily`] +
//! [`behavior_actors::ReceiveTimeout`] (zero coordinator actor, zero polling
//! loop, zero duplicate activation/retirement machinery). Each active `Key`
//! activates on demand as an isolated Bombay entity actor with its own mailbox,
//! `OneForOne` crash-budget isolation, native `with_stash()` / `with_deadline()`
//! compatibility, optional idle passivation via `ReceiveTimeout`, and
//! `.expose_keyed()` remote routing.

use core::any::type_name;
use core::borrow::Borrow;
use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::time::Duration;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Instant;

use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, BehaviorSettlements,
    BirthMode, ClassifySettlement, EventLayer, Here, InitializationTurn, InjectEvent, Inside,
    InterpreterRequests, Never, Protocol, SendEffects, SendLayer, SendsFor,
};
use behavior_actors::{
    OwnedScheduleAfter, OwnedTimerElapsed, ReceiveTimeout, ShutdownRequested, StopOnShutdown,
};
use parking_lot::Mutex;
use tokio::task::JoinError;

use super::actor::{
    ActorRef, BehaviorOf, LocalCallError, LocalClient, MessageOf, ProtocolOf, RegisteredActor,
};
use super::keyed_admission::KeyReplySlot;
use super::keyed_pool::KeyedSubmit;
use super::registration::{
    Registration, RegistrationSlot, StartEntry, StartRegistrations, StartupRefusal,
};
#[cfg(feature = "remote")]
use super::remote::{
    ExposedRegistration, KeyedActorTarget, KeyedDispatcher, KeyedRemoteActor, Meshed, RemoteActor,
};
use super::{App, AppIdentity, Custody, RunningApp};
use crate::address::{ApplicationAddresses, MailAddr};
use crate::entity::{
    ActivationId, DirectoryConfig, Entities, EntityCapacity, EntityDefinition, EntityId,
    InstalledEntityFamily, NativeEntity, Passivation,
};
use crate::local::reply::Reply;
use crate::terminal::{ActorFailureAssessment, ActorRetirementReport, RetiredFamily};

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
    /// user messages for at least `idle_after` using native `ReceiveTimeout`.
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

/// Zero-overhead static wrapper adding optional native [`ReceiveTimeout`] idle
/// passivation around any actor behavior without scheduling timers when disabled.
pub(crate) enum OptionalReceiveTimeout<B: Behavior> {
    Direct(B),
    Timed(ReceiveTimeout<B>),
}

fn stop_on_idle<B: Behavior>(
    _behavior: &mut B,
) -> Actions<behavior::BehaviorAddr<B>, B::Ph, B::Sends, B::Birth> {
    Actions::stop()
}

impl<B: Behavior> OptionalReceiveTimeout<B> {
    fn new(inner: B, idle_after: Option<Duration>) -> Self {
        match idle_after {
            None => Self::Direct(inner),
            Some(after) => Self::Timed(ReceiveTimeout::new(inner, after, stop_on_idle)),
        }
    }
}

impl<B: Behavior + BehaviorBase> BehaviorBase for OptionalReceiveTimeout<B> {
    type Base = B::Base;

    fn base(&self) -> &Self::Base {
        match self {
            Self::Direct(inner) => inner.base(),
            Self::Timed(timed) => timed.base(),
        }
    }
}

impl<B, A, Ph, Sends, Br> Behavior for OptionalReceiveTimeout<B>
where
    A: Address,
    Sends: SendEffects + SendsFor<B::Event>,
    Br: BirthMode,
    B: Behavior<Ph = Ph, Sends = Sends, Birth = Br>,
    B::Protocol: Protocol<Addr = A>,
{
    type Protocol = B::Protocol;
    type Event = EventLayer<OwnedTimerElapsed, B::Event>;
    type Sends = SendLayer<InterpreterRequests<OwnedScheduleAfter>, Sends>;
    type Ph = Ph;
    type Error = B::Error;
    type Birth = Br;

    fn init(&mut self, turn: InitializationTurn) -> BehaviorActed<Self> {
        match self {
            Self::Direct(inner) => inner.init(turn).map(|actions| {
                actions.map_sends(|sends| SendLayer::new(InterpreterRequests::empty(), sends))
            }),
            Self::Timed(timed) => timed.init(turn),
        }
    }

    fn transition(&mut self, turn: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match self {
            Self::Direct(inner) => match event {
                EventLayer::Owned(_timer) => Ok(Actions::cont()),
                EventLayer::Inner(inner_event) => {
                    inner.transition(turn, inner_event).map(|actions| {
                        actions
                            .map_sends(|sends| SendLayer::new(InterpreterRequests::empty(), sends))
                    })
                }
            },
            Self::Timed(timed) => timed.transition(turn, event),
        }
    }
}

/// Per-key `OneForOne` crash-window restart budget.
struct VirtualRestartLedger<Key> {
    crashes: Mutex<HashMap<Key, VecDeque<Instant>>>,
}

impl<Key: Clone + Eq + Hash> VirtualRestartLedger<Key> {
    fn new() -> Self {
        Self {
            crashes: Mutex::new(HashMap::new()),
        }
    }

    fn allow_activation(&self, key: &Key, recovery: VirtualActorRecovery) -> bool {
        let mut map = self.crashes.lock();
        let Some(history) = map.get_mut(key) else {
            return true;
        };
        match recovery {
            VirtualActorRecovery::NoRestart => history.is_empty(),
            VirtualActorRecovery::OneForOne {
                max_restarts,
                window,
            } => {
                let now = Instant::now();
                while let Some(&oldest) = history.front() {
                    if now.saturating_duration_since(oldest) >= window {
                        history.pop_front();
                    } else {
                        break;
                    }
                }
                let allowed = history.len() <= usize::try_from(max_restarts).unwrap_or(usize::MAX);
                if history.is_empty() {
                    map.remove(key);
                }
                allowed
            }
        }
    }

    fn record_crash(&self, key: &Key, recovery: VirtualActorRecovery) {
        let now = Instant::now();
        let mut map = self.crashes.lock();
        let history = map.entry(key.clone()).or_default();
        if let VirtualActorRecovery::OneForOne { window, .. } = recovery {
            while let Some(&oldest) = history.front() {
                if now.saturating_duration_since(oldest) >= window {
                    history.pop_front();
                } else {
                    break;
                }
            }
        }
        history.push_back(now);
    }
}

/// Blanket witness that a wrapped virtual actor stack satisfies every native
/// [`EntityDefinition::Behavior`] contract with the actor's exact protocol.
pub(crate) trait VirtualEntityBehavior<P: Protocol<Addr = MailAddr, Msg: Send + 'static>>:
    BehaviorSettlements<
        Protocol = P,
        Event: InjectEvent<ShutdownRequested, Here> + Send + 'static,
        Sends: Send + 'static,
        Error: Send + 'static,
        Birth: BirthMode<Child: Send + 'static>,
        Settlements: ClassifySettlement + Send + 'static,
        InterpretationCustody: Send + 'static,
        SourceCustody: Send + 'static,
        Ph = Never,
    > + BehaviorBase
    + NativeEntity
    + Send
    + 'static
{
}

impl<B, P> VirtualEntityBehavior<P> for B
where
    P: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    B: BehaviorSettlements<
            Protocol = P,
            Event: InjectEvent<ShutdownRequested, Here> + Send + 'static,
            Sends: Send + 'static,
            Error: Send + 'static,
            Birth: BirthMode<Child: Send + 'static>,
            Settlements: ClassifySettlement + Send + 'static,
            InterpretationCustody: Send + 'static,
            SourceCustody: Send + 'static,
            Ph = Never,
        > + BehaviorBase
        + NativeEntity
        + Send
        + 'static,
{
}

/// Hydration refusal when a key has exhausted its `OneForOne` / `NoRestart` budget.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum VirtualHydrationError {
    RestartBudgetExhausted,
}

/// Entity family definition driving [`VirtualActors`] directly on [`InstalledEntityFamily`].
pub(crate) struct VirtualEntityDefinition<Actor: RegisteredActor, Key> {
    policy: VirtualActorPolicy,
    factory: Box<dyn VirtualActorFactory<Actor, Key>>,
    ledger: VirtualRestartLedger<Key>,
}

impl<Actor, Key> EntityDefinition for VirtualEntityDefinition<Actor, Key>
where
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
        VirtualEntityBehavior<ProtocolOf<Actor>>,
{
    type Id = Key;
    type Behavior = StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>;
    type HydrationError = VirtualHydrationError;

    async fn hydrate(
        &self,
        id: EntityId<Self::Id>,
    ) -> Result<Self::Behavior, Self::HydrationError> {
        if !self
            .ledger
            .allow_activation(id.get(), self.policy.recovery_policy())
        {
            return Err(VirtualHydrationError::RestartBudgetExhausted);
        }
        let inner = self.factory.create(id.get()).into_behavior();
        Ok(StopOnShutdown::new(OptionalReceiveTimeout::new(
            inner,
            self.policy.idle_timeout(),
        )))
    }

    fn retired(
        &self,
        id: &EntityId<Self::Id>,
        _activation: ActivationId,
        joined: Result<(), JoinError>,
        report: ActorRetirementReport,
    ) {
        if joined.is_err() || report.failures() == ActorFailureAssessment::FailuresFound {
            self.ledger
                .record_crash(id.get(), self.policy.recovery_policy());
        }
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

pub(crate) struct StartedVirtualActors<Actor, Key>
where
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
        VirtualEntityBehavior<ProtocolOf<Actor>>,
{
    entities: Entities<VirtualEntityDefinition<Actor, Key>>,
    allocations: ApplicationAddresses,
}

impl<Actor, Key, Factory> StartEntry for VirtualActorsSpec<Actor, Key, Factory>
where
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    Factory: VirtualActorFactory<Actor, Key>,
    StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
        VirtualEntityBehavior<ProtocolOf<Actor>>,
{
    type Key = VirtualActorsKey<Actor, Key>;
    type Started = StartedVirtualActors<Actor, Key>;

    fn check(&self) -> Result<(), StartupRefusal> {
        Ok(())
    }

    async fn start(self, custody: &mut Custody) -> Result<Self::Started, StartupRefusal> {
        let residents = self.policy.entry_capacity();
        let max_hydrations = NonZeroUsize::new(64).expect("64 is non-zero");
        let capacity = EntityCapacity::new(residents.min(max_hydrations), residents)
            .unwrap_or_else(|_| EntityCapacity::standard());
        let definition = VirtualEntityDefinition::<Actor, Key> {
            policy: self.policy,
            factory: Box::new(self.factory),
            ledger: VirtualRestartLedger::new(),
        };
        let installed = InstalledEntityFamily::install(
            definition,
            DirectoryConfig::default(),
            capacity,
            Arc::clone(&custody.host().spaces),
            custody.entities(),
        );
        let entities = installed.entities();
        let allocations = custody.host().allocations.clone();
        let family_name = type_name::<Self::Key>();
        custody.retire_family(Box::new(move || {
            Box::pin(async move {
                RetiredFamily::new::<VirtualActorsKey<Actor, Key>, Key>(
                    family_name,
                    installed.retire().await,
                )
            })
        }));
        Ok(StartedVirtualActors {
            entities,
            allocations,
        })
    }
}

/// Cloneable typed handle to a registered Orleans/OTP virtual keyed actor family (`B15`).
#[allow(
    private_bounds,
    reason = "virtual actor behaviors must be launchable on the application runtime"
)]
pub struct VirtualActors<Actor, Key>
where
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
        VirtualEntityBehavior<ProtocolOf<Actor>>,
{
    entities: Entities<VirtualEntityDefinition<Actor, Key>>,
    allocations: ApplicationAddresses,
}

#[allow(
    private_bounds,
    reason = "virtual actor behaviors must be launchable on the application runtime"
)]
impl<Actor, Key> Clone for VirtualActors<Actor, Key>
where
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
        VirtualEntityBehavior<ProtocolOf<Actor>>,
{
    fn clone(&self) -> Self {
        Self {
            entities: self.entities.clone(),
            allocations: self.allocations.clone(),
        }
    }
}

#[allow(
    private_bounds,
    reason = "virtual actor behaviors must be launchable on the application runtime"
)]
impl<Actor, Key> fmt::Debug for VirtualActors<Actor, Key>
where
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
        VirtualEntityBehavior<ProtocolOf<Actor>>,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VirtualActors")
            .field("actor", &type_name::<Actor>())
            .field("key", &type_name::<Key>())
            .finish_non_exhaustive()
    }
}

struct VirtualKeyBinding<Actor, Key>
where
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
        VirtualEntityBehavior<ProtocolOf<Actor>>,
{
    entities: Entities<VirtualEntityDefinition<Actor, Key>>,
    key: Key,
}

impl<Actor, Key> KeyedSubmit<MessageOf<Actor>> for VirtualKeyBinding<Actor, Key>
where
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
        VirtualEntityBehavior<ProtocolOf<Actor>>,
{
    fn submit(
        &self,
        origin: MailAddr,
        call: MessageOf<Actor>,
        refusal: Reply<LocalCallError>,
        _reply_slot: Option<Arc<KeyReplySlot>>,
    ) -> Pin<Box<dyn Future<Output = Result<(), LocalCallError>> + Send + '_>> {
        Box::pin(async move {
            let entity = self.entities.entity(self.key.clone());
            match entity.admit_from(origin, call).await {
                Ok(()) => Ok(()),
                Err(_) => {
                    refusal.respond(LocalCallError::Closed).publish();
                    Err(LocalCallError::Closed)
                }
            }
        })
    }
}

#[allow(
    private_bounds,
    reason = "virtual actor behaviors must be launchable on the application runtime"
)]
impl<Actor, Key> VirtualActors<Actor, Key>
where
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
        VirtualEntityBehavior<ProtocolOf<Actor>>,
{
    pub(crate) fn from_started(started: &StartedVirtualActors<Actor, Key>) -> Self {
        Self {
            entities: started.entities.clone(),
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
            entities: self.entities.clone(),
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
        match self.entities.passivate(&key.to_owned()) {
            Passivation::Begun => Ok(true),
            Passivation::NotActive | Passivation::AlreadyPassivating | Passivation::Superseded => {
                Ok(false)
            }
            Passivation::ShuttingDown => Err(LocalCallError::Closed),
        }
    }

    /// Query the number of currently active virtual actor activations in this family.
    pub async fn active_count(&self) -> Result<usize, LocalCallError> {
        Ok(self.entities.active_residents())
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
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
        VirtualEntityBehavior<ProtocolOf<Actor>>,
{
}

#[allow(
    private_bounds,
    reason = "only the runtime reads a started virtual actor family out of the registration list"
)]
impl<Actor, Key, Index, Actors> HasVirtualActors<Actor, Key, Index> for Actors
where
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
        VirtualEntityBehavior<ProtocolOf<Actor>>,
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
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
        VirtualEntityBehavior<ProtocolOf<Actor>>,
{
    fn started(running: &Self::Running) -> &StartedVirtualActors<Actor, Key>;
}

impl<Actor, Key, Slot, Older> SelectVirtualActors<Actor, Key, Here> for (Slot, Older)
where
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
        VirtualEntityBehavior<ProtocolOf<Actor>>,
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
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
        VirtualEntityBehavior<ProtocolOf<Actor>>,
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
        StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
            VirtualEntityBehavior<ProtocolOf<Actor>>,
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
    StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
        VirtualEntityBehavior<ProtocolOf<Actor>>,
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
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg = Actor::Call>,
    StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
        VirtualEntityBehavior<ProtocolOf<Actor>>,
    VirtualActorsSpec<Actor, Key, Factory>:
        StartEntry<Key = VirtualActorsKey<Actor, Key>, Started = StartedVirtualActors<Actor, Key>>,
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
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg = Actor::Call>,
    StopOnShutdown<OptionalReceiveTimeout<BehaviorOf<Actor>>>:
        VirtualEntityBehavior<ProtocolOf<Actor>>,
    VirtualActorsSpec<Actor, Key, Factory>:
        StartEntry<Key = VirtualActorsKey<Actor, Key>, Started = StartedVirtualActors<Actor, Key>>,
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
