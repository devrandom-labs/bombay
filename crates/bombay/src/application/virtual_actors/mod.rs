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
use core::time::Duration;
use std::sync::Arc;

use behavior::{
    BehaviorBase, BehaviorSettlements, BirthMode, ClassifySettlement, Here, InjectEvent, Never,
    Protocol,
};
use behavior_actors::ShutdownRequested;
use communication::UserPriority;
use tokio::task::JoinError;
use tokio::time::Instant as TokioInstant;

use super::Custody;
use super::actor::{
    ActorRef, BehaviorOf, LocalCallError, LocalClient, LocalTrySendError, MessageOf, ProtocolOf,
    RegisteredActor, takes_single_calls,
};
use super::custody::FamilyNode;
use super::identity::AppIdentity;
use super::inspect::EntityFamilyKind;
use super::registration::{EntryKey, Registration, StartEntry, StartupRefusal};
use super::routed::{AttemptTarget, CallSubmission, RoutedSubmission, RoutedTarget};
use crate::address::{ApplicationAddresses, MailAddr};
use crate::entity::{
    ActivationId, AdmissionFailure, DirectoryConfig, Entities, EntityCapacity, EntityDefinition,
    EntityId, EntityStanding, InstalledEntityFamily, NativeEntity, Passivation, Refusal,
};
use crate::local::mailbox::MailboxCapacity;
use crate::local::reply::Reply;
use crate::terminal::{ActorFailureAssessment, ActorRetirementReport, RetiredFamily};

#[cfg(feature = "remote")]
mod exposure;
mod ledger;
#[cfg(feature = "remote")]
pub use exposure::ExposedVirtualActors;
pub use ledger::LedgerOverflow;
use ledger::{RestartLedger, VirtualHydrationError};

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
    crash_ledger: Option<NonZeroUsize>,
    ledger_overflow: LedgerOverflow,
}

impl VirtualActorPolicy {
    /// Default maximum simultaneously active virtual actor keys (1,024).
    pub const DEFAULT_CAPACITY: NonZeroUsize = NonZeroUsize::MIN.saturating_add(1_023);

    const RECORDED_PER_ACTIVE: NonZeroUsize = NonZeroUsize::MIN.saturating_add(3);

    /// Standard virtual actor policy: 1,024 max active keys, `OneForOne` restart
    /// recovery (`3` restarts / `5s`), and manual passivation until configured.
    pub const fn standard() -> Self {
        Self {
            capacity: Self::DEFAULT_CAPACITY,
            idle_passivate_after: None,
            recovery: VirtualActorRecovery::standard(),
            crash_ledger: None,
            ledger_overflow: LedgerOverflow::RefuseUntracked,
        }
    }

    /// Cap the maximum number of simultaneously active keyed actors.
    pub const fn capacity(mut self, capacity: NonZeroUsize) -> Self {
        self.capacity = capacity;
        self
    }

    /// Automatically retire dormant keyed actors once they have had zero
    /// user messages for at least `idle_after` using native `ReceiveTimeout`.
    pub const fn idle_passivate_after(mut self, idle_after: Duration) -> Self {
        self.idle_passivate_after = Some(idle_after);
        self
    }

    /// Select the per-key fault recovery policy (`NoRestart` or `OneForOne`).
    pub const fn recovery(mut self, recovery: VirtualActorRecovery) -> Self {
        self.recovery = recovery;
        self
    }

    /// Record the crashes of at most `keys` keys, instead of four for each
    /// active key [`capacity`](Self::capacity) allows.
    pub const fn crash_ledger(mut self, keys: NonZeroUsize) -> Self {
        self.crash_ledger = Some(keys);
        self
    }

    /// Select what happens once the crash ledger is full.
    pub const fn ledger_overflow(mut self, overflow: LedgerOverflow) -> Self {
        self.ledger_overflow = overflow;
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

    /// The most crashed keys the family records.
    #[must_use]
    pub const fn crash_ledger_capacity(&self) -> NonZeroUsize {
        match self.crash_ledger {
            Some(keys) => keys,
            None => match self.capacity.checked_mul(Self::RECORDED_PER_ACTIVE) {
                Some(keys) => keys,
                None => self.capacity,
            },
        }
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

/// Blanket witness that a wrapped virtual actor stack satisfies every native
/// [`EntityDefinition::Behavior`] contract with the actor's exact protocol.
pub(crate) trait VirtualEntityBehavior:
    BehaviorSettlements<
        Protocol: Protocol<Addr = MailAddr, Msg: Send + 'static>,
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

impl<B> VirtualEntityBehavior for B where
    B: BehaviorSettlements<
            Protocol: Protocol<Addr = MailAddr, Msg: Send + 'static>,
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

/// Entity family definition driving [`VirtualActors`] directly on [`InstalledEntityFamily`].
pub(crate) struct VirtualEntityDefinition<Actor: RegisteredActor, Key, Factory> {
    policy: VirtualActorPolicy,
    factory: Factory,
    ledger: RestartLedger<Key>,
    actor: PhantomData<fn() -> Actor>,
}

impl<Actor, Key, Factory> EntityDefinition for VirtualEntityDefinition<Actor, Key, Factory>
where
    Factory: VirtualActorFactory<Actor, Key>,
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    BehaviorOf<Actor>: VirtualEntityBehavior,
{
    type Id = Key;
    type Behavior = BehaviorOf<Actor>;
    type HydrationError = VirtualHydrationError;

    fn hydrate(
        &self,
        id: EntityId<Self::Id>,
    ) -> impl Future<Output = Result<Self::Behavior, Self::HydrationError>> + Send {
        core::future::ready(
            self.ledger
                .allow_activation(
                    id.get(),
                    self.policy.recovery_policy(),
                    TokioInstant::now().into_std(),
                )
                .map(|()| self.factory.create(id.get()).into_behavior()),
        )
    }

    fn idle_timeout(&self) -> Option<Duration> {
        self.policy.idle_timeout()
    }

    fn mailbox(&self, configured: MailboxCapacity) -> MailboxCapacity {
        Actor::MAILBOX_LANES.mailbox(configured)
    }

    fn retired(
        &self,
        id: &EntityId<Self::Id>,
        _activation: ActivationId,
        joined: Result<(), JoinError>,
        report: ActorRetirementReport,
    ) {
        if joined.is_err() || report.failures() == ActorFailureAssessment::FailuresFound {
            self.ledger.record_crash(
                id.get(),
                self.policy.recovery_policy(),
                TokioInstant::now().into_std(),
            );
        }
    }

    fn moves_unread(&self, call: &MessageOf<Actor>) -> Option<UserPriority> {
        Some(Actor::message_priority(call))
    }
}

/// Unique deduplication key for one registered `(Actor, Key)` virtual actor family.
pub(crate) struct VirtualActorsKey<Actor, Key>(PhantomData<fn(Key) -> Actor>);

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
    const MAX_CONCURRENT_HYDRATIONS: NonZeroUsize = NonZeroUsize::MIN.saturating_add(63);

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

impl<Actor, Key, Factory, Identity> Registration<Identity>
    for VirtualActorsSpec<Actor, Key, Factory>
where
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    Factory: VirtualActorFactory<Actor, Key>,
    BehaviorOf<Actor>: VirtualEntityBehavior,
    Identity: AppIdentity,
{
    type Started = VirtualActors<Actor, Key, Factory>;
}

impl<Actor, Key, Factory, Identity> StartEntry<Identity> for VirtualActorsSpec<Actor, Key, Factory>
where
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    Factory: VirtualActorFactory<Actor, Key>,
    BehaviorOf<Actor>: VirtualEntityBehavior,
    Identity: AppIdentity,
{
    fn keys() -> Vec<EntryKey> {
        vec![EntryKey::of::<VirtualActorsKey<Actor, Key>>()]
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "a family starts its actors on their first call"
    )]
    async fn start(
        self,
        custody: &mut Custody,
        _identity: &mut Identity::Opened,
    ) -> Result<Self::Started, StartupRefusal> {
        const { takes_single_calls::<Actor>() };
        let residents = self.policy.entry_capacity();
        let hydrations = residents.min(Self::MAX_CONCURRENT_HYDRATIONS);
        let definition = VirtualEntityDefinition {
            policy: self.policy,
            factory: self.factory,
            ledger: RestartLedger::new(
                self.policy.crash_ledger_capacity(),
                self.policy.ledger_overflow,
            ),
            actor: PhantomData,
        };
        let capacity = EntityCapacity::new(hydrations, residents).map_err(|error| {
            StartupRefusal::EntityCapacity {
                entity: type_name::<Actor>(),
                error,
            }
        })?;
        let installed = InstalledEntityFamily::install(
            definition,
            DirectoryConfig::default(),
            capacity,
            Arc::clone(&custody.host().spaces),
            custody.entities(),
        );
        let entities = installed.entities();
        let allocations = custody.host().allocations.clone();
        let family_name = type_name::<VirtualActorsKey<Actor, Key>>();
        let family = FamilyNode {
            name: type_name::<Actor>(),
            kind: EntityFamilyKind::VirtualActors,
            metrics: entities.metric_state(),
        };
        custody.retire_family(
            family,
            Box::new(move |deadline| {
                Box::pin(async move {
                    RetiredFamily::new::<VirtualActorsKey<Actor, Key>, Key>(
                        family_name,
                        installed.retire(deadline).await,
                    )
                })
            }),
        );
        Ok(VirtualActors {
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
pub struct VirtualActors<Actor, Key, Factory = DefaultVirtualFactory<Actor>>
where
    Factory: VirtualActorFactory<Actor, Key>,
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    BehaviorOf<Actor>: VirtualEntityBehavior,
{
    entities: Entities<VirtualEntityDefinition<Actor, Key, Factory>>,
    allocations: ApplicationAddresses,
}

#[allow(
    private_bounds,
    reason = "virtual actor behaviors must be launchable on the application runtime"
)]
impl<Actor, Key, Factory> Clone for VirtualActors<Actor, Key, Factory>
where
    Factory: VirtualActorFactory<Actor, Key>,
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    BehaviorOf<Actor>: VirtualEntityBehavior,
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
impl<Actor, Key, Factory> fmt::Debug for VirtualActors<Actor, Key, Factory>
where
    Factory: VirtualActorFactory<Actor, Key>,
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    BehaviorOf<Actor>: VirtualEntityBehavior,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VirtualActors")
            .field("actor", &type_name::<Actor>())
            .field("key", &type_name::<Key>())
            .finish_non_exhaustive()
    }
}

struct VirtualKeyBinding<Actor, Key, Factory>
where
    Factory: VirtualActorFactory<Actor, Key>,
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    BehaviorOf<Actor>: VirtualEntityBehavior,
{
    entities: Entities<VirtualEntityDefinition<Actor, Key, Factory>>,
    key: Key,
}

impl<Actor, Key, Factory> RoutedTarget<MessageOf<Actor>> for VirtualKeyBinding<Actor, Key, Factory>
where
    Factory: VirtualActorFactory<Actor, Key>,
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    BehaviorOf<Actor>: VirtualEntityBehavior,
{
    fn submit(&self, submission: CallSubmission<MessageOf<Actor>>) -> RoutedSubmission<'_> {
        Box::pin(async move {
            let CallSubmission {
                origin,
                priority,
                call,
                refusal,
            } = submission;
            self.entities
                .entity(self.key.clone())
                .admit_live(priority, origin, call)
                .await
                .map_err(|refused| unadmitted(&refused, refusal))
        })
    }
}

impl<Actor, Key, Factory> AttemptTarget<MessageOf<Actor>> for VirtualKeyBinding<Actor, Key, Factory>
where
    Factory: VirtualActorFactory<Actor, Key>,
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    BehaviorOf<Actor>: VirtualEntityBehavior,
{
    fn try_submit(
        &self,
        submission: CallSubmission<MessageOf<Actor>>,
    ) -> Result<(), LocalTrySendError<MessageOf<Actor>>> {
        let CallSubmission {
            origin,
            priority,
            call,
            refusal: _,
        } = submission;
        let entity = self.entities.entity(self.key.clone());
        let found = entity.standing();
        match entity.try_admit_at(priority, origin, call) {
            // An abandoned command left the caller's hands: like any later
            // activation failure, its loss is not reported here.
            Ok(()) | Err(AdmissionFailure::Abandoned) => Ok(()),
            Err(
                AdmissionFailure::Refused {
                    command,
                    reason: Refusal::Shutdown,
                }
                | AdmissionFailure::ActivationIdsExhausted(command)
                | AdmissionFailure::DispatchIdsExhausted(command),
            ) => Err(LocalTrySendError::Closed(command)),
            // The key itself stays open: its next activation admits again.
            Err(AdmissionFailure::Refused { command, reason }) => {
                if let (Refusal::Unavailable, EntityStanding::Active(ended)) = (reason, found) {
                    let _passivation = entity.passivate_activation(ended);
                }
                Err(LocalTrySendError::Full(command))
            }
        }
    }
}

/// Report a command its virtual actor did not admit.
///
/// Every refusal proves that no actor received it. An abandoned command
/// proves nothing, so its caller hears that the call ended unanswered.
fn unadmitted<Command>(
    refused: &AdmissionFailure<Command>,
    refusal: Reply<LocalCallError>,
) -> LocalCallError {
    match refused {
        AdmissionFailure::Refused {
            reason: Refusal::Busy,
            ..
        } => {
            refusal.respond(LocalCallError::Full).publish();
            LocalCallError::Full
        }
        AdmissionFailure::Refused { .. }
        | AdmissionFailure::ActivationIdsExhausted(_)
        | AdmissionFailure::DispatchIdsExhausted(_) => {
            // Published before the command drops and declines its own reply.
            refusal.respond(LocalCallError::Closed).publish();
            LocalCallError::Closed
        }
        AdmissionFailure::Abandoned => LocalCallError::Unanswered,
    }
}

#[allow(
    private_bounds,
    reason = "virtual actor behaviors must be launchable on the application runtime"
)]
impl<Actor, Key, Factory> VirtualActors<Actor, Key, Factory>
where
    Factory: VirtualActorFactory<Actor, Key>,
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    BehaviorOf<Actor>: VirtualEntityBehavior,
{
    /// Project a typed [`ActorRef<Actor>`] targeting `key`, activating an isolated
    /// actor instance on demand when `key` is dormant (`B15`).
    #[must_use]
    pub fn for_key<Q>(&self, key: &Q) -> ActorRef<Actor>
    where
        Key: Borrow<Q>,
        Q: ToOwned<Owned = Key> + ?Sized,
    {
        let binding = VirtualKeyBinding::<Actor, Key, Factory> {
            entities: self.entities.clone(),
            key: key.to_owned(),
        };
        let client = LocalClient::<Actor>::routed(binding, self.allocations.clone());
        client.into()
    }

    /// Request graceful idle passivation of the currently active actor for `key`.
    /// Returns `Ok(true)` if an active instance was signalled to retire, or `Ok(false)` if
    /// nothing changed: `key` is dormant or already passivating.
    ///
    /// # Errors
    ///
    /// Returns [`LocalCallError::Closed`] when the virtual actor family is already shutting down.
    pub fn passivate<Q>(&self, key: &Q) -> Result<bool, LocalCallError>
    where
        Key: Borrow<Q>,
        Q: ToOwned<Owned = Key> + ?Sized,
    {
        match self.entities.passivate(&key.to_owned()) {
            Passivation::Begun => Ok(true),
            Passivation::NotActive
            | Passivation::AlreadyPassivating
            | Passivation::Superseded
            | Passivation::Busy => Ok(false),
            Passivation::ShuttingDown => Err(LocalCallError::Closed),
        }
    }

    /// Query the number of currently active virtual actor activations in this family.
    #[must_use]
    pub fn active_count(&self) -> usize {
        self.entities.active_residents()
    }
}
