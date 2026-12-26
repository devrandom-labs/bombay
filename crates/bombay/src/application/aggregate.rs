//! `#[mnesis::aggregate]` types hosted on an application's store.

use core::any::type_name;
use core::convert::Infallible;
use core::fmt;
use core::marker::PhantomData;
use core::num::NonZeroU64;
use core::time::Duration;
use std::sync::Arc;

use behavior::{Here, Inside};
use mnesis_store::JsonCodec;
use mnesis_store::inbox::PolicyInbox;

#[cfg(feature = "durable")]
use super::custody::FamilyNode;
use super::durable_drivers::{
    ConfiguredOutboxDriver, ConfiguredReminderDriver, NoOutboxDriver, NoReminderDriver,
    StartOutboxDriver, StartReminderDriver,
};
use super::identity::ApplicationIdentity;
use super::inspect::EntityFamilyKind;
use super::registration::RegisteredStreamScope;
use super::registration::{
    Registration, RegistrationSlot, Standalone, StartEntry, StartRegistrations, StartupRefusal,
};
use super::{AppIdentity, Custody, RunningApp};
use crate::domain::auth::ProtocolName;
use crate::durable::mnesis_port::{
    FamilyPort, IdOf, Mnesis, compute_stream_scope, resolve_aggregate_partition,
};
use crate::durable::placement::Assignments;
use crate::durable::replay::SnapshotPolicy;
pub use crate::durable::replay::{BackendSnapshots, CustomSnapshots, NoSnapshots};
use crate::durable::{
    ConfiguredStore, Entities as HostedEntities, EntityRef, EventCodec, Hosted, MnesisOutbox,
    MnesisReminders, Namespace, ReadOnlyEntities, ReadOnlyEntityRef, StoreFaultEscalation,
};
use crate::entity::durable::DurableEntity;
use crate::entity::{DirectoryConfig, Entities, EntityCapacity, InstalledEntityFamily};
use crate::local::outbox_relay::OutboxRelayConfig;
use crate::local::reminder_dispatcher::ReminderDispatcherConfig;
use crate::ports::outbox::SystemOutboxClock;
use crate::ports::reminder::SystemPersistentClock;
use crate::terminal::RetiredFamily;

/// [`Registration`] kind of an `#[mnesis::aggregate]` on an application
/// with a store.
pub enum AggregateRegistration {}

type Family<Backend, A, Codec, Authority, Snap> =
    DurableEntity<Mnesis<Backend, A, Codec, Authority, Snap>>;

/// Per-aggregate hosting overrides for [`App::actor`](crate::App::actor):
/// family isolation, namespace, resident capacity, directory shards, snapshot
/// cadence, idle passivation, and event-driven outbox/reminder drivers.
pub struct AggregateHosting<
    A,
    Snap = NoSnapshots,
    OutboxDrv = NoOutboxDriver,
    ReminderDrv = NoReminderDriver,
> {
    family: Option<ProtocolName>,
    namespace: Option<Namespace>,
    directory: Option<DirectoryConfig>,
    capacity: Option<EntityCapacity>,
    idle_passivate_after: Option<Duration>,
    snapshots: Snap,
    outbox_driver: OutboxDrv,
    reminder_driver: ReminderDrv,
    aggregate: PhantomData<fn() -> A>,
}

impl<A> AggregateHosting<A> {
    /// Begin customizing aggregate `A` before passing it to [`App::actor`](crate::App::actor).
    #[must_use]
    pub fn new(_aggregate: A) -> Self {
        Self {
            family: None,
            namespace: None,
            directory: None,
            capacity: None,
            idle_passivate_after: None,
            snapshots: NoSnapshots,
            outbox_driver: NoOutboxDriver,
            reminder_driver: NoReminderDriver,
            aggregate: PhantomData,
        }
    }
}

impl<A, Snap, OutboxDrv, ReminderDrv> AggregateHosting<A, Snap, OutboxDrv, ReminderDrv> {
    /// Isolate this aggregate's stream keys and placement scope under `family`.
    #[must_use]
    pub fn family(mut self, family: ProtocolName) -> Self {
        self.family = Some(family);
        self
    }

    /// Override the full [`Namespace`] this aggregate uses on the store.
    #[must_use]
    pub fn namespace(mut self, namespace: Namespace) -> Self {
        self.namespace = Some(namespace);
        self
    }

    /// Override this aggregate's resident and concurrent-hydration capacity.
    #[must_use]
    pub const fn capacity(mut self, capacity: EntityCapacity) -> Self {
        self.capacity = Some(capacity);
        self
    }

    /// Override this aggregate's sharded directory configuration.
    #[must_use]
    pub const fn directory(mut self, directory: DirectoryConfig) -> Self {
        self.directory = Some(directory);
        self
    }

    /// Automatically passivate quiescent aggregate entities after `idle_after`
    /// when their mailbox and pending commits are completely empty (`B14`).
    #[must_use]
    pub const fn idle_passivate_after(mut self, idle_after: Duration) -> Self {
        self.idle_passivate_after = Some(idle_after);
        self
    }

    /// Persist aggregate state snapshots every `cadence` events using the store
    /// backend's native [`SnapshotStore`](mnesis_store::SnapshotStore) (`B14`).
    #[must_use]
    pub fn snapshot_every(
        self,
        cadence: NonZeroU64,
    ) -> AggregateHosting<A, BackendSnapshots, OutboxDrv, ReminderDrv> {
        AggregateHosting {
            family: self.family,
            namespace: self.namespace,
            directory: self.directory,
            capacity: self.capacity,
            idle_passivate_after: self.idle_passivate_after,
            snapshots: BackendSnapshots { cadence },
            outbox_driver: self.outbox_driver,
            reminder_driver: self.reminder_driver,
            aggregate: PhantomData,
        }
    }

    /// Persist aggregate state snapshots every `cadence` events into an explicit
    /// [`SnapshotStore`](mnesis_store::SnapshotStore) such as `InMemorySnapshotStore` (`B14`).
    #[must_use]
    pub fn snapshot_every_with<SS>(
        self,
        cadence: NonZeroU64,
        snapshot_store: SS,
    ) -> AggregateHosting<A, CustomSnapshots<SS>, OutboxDrv, ReminderDrv> {
        AggregateHosting {
            family: self.family,
            namespace: self.namespace,
            directory: self.directory,
            capacity: self.capacity,
            idle_passivate_after: self.idle_passivate_after,
            snapshots: CustomSnapshots {
                cadence,
                store: Arc::new(snapshot_store),
            },
            outbox_driver: self.outbox_driver,
            reminder_driver: self.reminder_driver,
            aggregate: PhantomData,
        }
    }

    /// Start a supervised event-driven outbox dispatcher (`WakeSource` + `TimerQueue`)
    /// delivering committed outbox intents to `transport` (`B8`).
    #[must_use]
    pub fn with_outbox_target<Transport>(
        self,
        transport: Transport,
    ) -> AggregateHosting<A, Snap, ConfiguredOutboxDriver<Transport, SystemOutboxClock>, ReminderDrv>
    {
        AggregateHosting {
            family: self.family,
            namespace: self.namespace,
            directory: self.directory,
            capacity: self.capacity,
            idle_passivate_after: self.idle_passivate_after,
            snapshots: self.snapshots,
            outbox_driver: ConfiguredOutboxDriver::standard(transport),
            reminder_driver: self.reminder_driver,
            aggregate: PhantomData,
        }
    }

    /// Start a supervised event-driven outbox dispatcher with an explicit clock and
    /// [`OutboxRelayConfig`] (`B8`).
    #[must_use]
    pub fn with_outbox_driver<Transport, Clock>(
        self,
        transport: Transport,
        clock: Clock,
        config: OutboxRelayConfig,
    ) -> AggregateHosting<A, Snap, ConfiguredOutboxDriver<Transport, Clock>, ReminderDrv> {
        AggregateHosting {
            family: self.family,
            namespace: self.namespace,
            directory: self.directory,
            capacity: self.capacity,
            idle_passivate_after: self.idle_passivate_after,
            snapshots: self.snapshots,
            outbox_driver: ConfiguredOutboxDriver::with_config(transport, clock, config),
            reminder_driver: self.reminder_driver,
            aggregate: PhantomData,
        }
    }

    /// Start a supervised event-driven reminder scheduler (`WakeSource` + `TimerQueue`)
    /// delivering due reminders to `delivery` (`B8`).
    #[must_use]
    pub fn with_reminder_target<Delivery>(
        self,
        delivery: Delivery,
    ) -> AggregateHosting<
        A,
        Snap,
        OutboxDrv,
        ConfiguredReminderDriver<Delivery, SystemPersistentClock>,
    > {
        AggregateHosting {
            family: self.family,
            namespace: self.namespace,
            directory: self.directory,
            capacity: self.capacity,
            idle_passivate_after: self.idle_passivate_after,
            snapshots: self.snapshots,
            outbox_driver: self.outbox_driver,
            reminder_driver: ConfiguredReminderDriver::standard(delivery),
            aggregate: PhantomData,
        }
    }

    /// Start a supervised event-driven reminder scheduler with an explicit clock and
    /// [`ReminderDispatcherConfig`] (`B8`).
    #[must_use]
    pub fn with_reminder_driver<Delivery, Clock>(
        self,
        delivery: Delivery,
        clock: Clock,
        config: ReminderDispatcherConfig,
    ) -> AggregateHosting<A, Snap, OutboxDrv, ConfiguredReminderDriver<Delivery, Clock>> {
        AggregateHosting {
            family: self.family,
            namespace: self.namespace,
            directory: self.directory,
            capacity: self.capacity,
            idle_passivate_after: self.idle_passivate_after,
            snapshots: self.snapshots,
            outbox_driver: self.outbox_driver,
            reminder_driver: ConfiguredReminderDriver::with_config(delivery, clock, config),
            aggregate: PhantomData,
        }
    }
}

impl<A, Snap, OutboxDrv, ReminderDrv> fmt::Debug
    for AggregateHosting<A, Snap, OutboxDrv, ReminderDrv>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AggregateHosting")
            .field("aggregate", &type_name::<A>())
            .field("family", &self.family)
            .finish_non_exhaustive()
    }
}

/// One aggregate registered on an application, hosted as one actor per ID.
pub struct HostedAggregate<
    A,
    Backend,
    Codec = JsonCodec,
    Authority = Infallible,
    Snap = NoSnapshots,
    OutboxDrv = NoOutboxDriver,
    ReminderDrv = NoReminderDriver,
> {
    store_family: Arc<FamilyPort<Backend, Codec, Authority>>,
    family_override: Option<ProtocolName>,
    namespace_override: Option<Namespace>,
    directory: DirectoryConfig,
    capacity: EntityCapacity,
    idle_passivate_after: Option<Duration>,
    snapshots: Snap,
    outbox_driver: OutboxDrv,
    reminder_driver: ReminderDrv,
    aggregate: PhantomData<fn() -> A>,
}

impl<A, Backend, Codec, Authority, Identity>
    Registration<ConfiguredStore<Backend, Codec, Authority>, Identity, AggregateRegistration> for A
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Identity: ApplicationIdentity,
{
    type Entry = HostedAggregate<A, Backend, Codec, Authority>;

    fn entry(self, store: &ConfiguredStore<Backend, Codec, Authority>) -> Self::Entry {
        HostedAggregate {
            store_family: Arc::clone(&store.family),
            family_override: None,
            namespace_override: None,
            directory: store.directory,
            capacity: store.capacity,
            idle_passivate_after: None,
            snapshots: NoSnapshots,
            outbox_driver: NoOutboxDriver,
            reminder_driver: NoReminderDriver,
            aggregate: PhantomData,
        }
    }
}

impl<A, Backend, Codec, Authority, Identity, Snap, OutboxDrv, ReminderDrv>
    Registration<ConfiguredStore<Backend, Codec, Authority>, Identity, AggregateRegistration>
    for AggregateHosting<A, Snap, OutboxDrv, ReminderDrv>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
    OutboxDrv: StartOutboxDriver<Backend>,
    ReminderDrv: StartReminderDriver<Backend>,
    Identity: ApplicationIdentity,
{
    type Entry = HostedAggregate<A, Backend, Codec, Authority, Snap, OutboxDrv, ReminderDrv>;

    fn entry(self, store: &ConfiguredStore<Backend, Codec, Authority>) -> Self::Entry {
        HostedAggregate {
            store_family: Arc::clone(&store.family),
            family_override: self.family,
            namespace_override: self.namespace,
            directory: self.directory.unwrap_or(store.directory),
            capacity: self.capacity.unwrap_or(store.capacity),
            idle_passivate_after: self.idle_passivate_after,
            snapshots: self.snapshots,
            outbox_driver: self.outbox_driver,
            reminder_driver: self.reminder_driver,
            aggregate: PhantomData,
        }
    }
}

/// The installed family of one hosted aggregate.
pub(crate) struct AggregateFamily<A, Backend, Codec, Authority, Snap = NoSnapshots>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    pub(crate) entities: Entities<Family<Backend, A, Codec, Authority, Snap>>,
    pub(crate) port: Mnesis<Backend, A, Codec, Authority, Snap>,
}

impl<A, Backend, Codec, Authority, Snap, OutboxDrv, ReminderDrv> RegistrationSlot
    for HostedAggregate<A, Backend, Codec, Authority, Snap, OutboxDrv, ReminderDrv>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
    OutboxDrv: StartOutboxDriver<Backend>,
    ReminderDrv: StartReminderDriver<Backend>,
{
    type Key = A;
    type Started = AggregateFamily<A, Backend, Codec, Authority, Snap>;
    type Start = Standalone;
}

impl<A, Backend, Codec, Authority, Snap, OutboxDrv, ReminderDrv, Identity> StartEntry<Identity>
    for HostedAggregate<A, Backend, Codec, Authority, Snap, OutboxDrv, ReminderDrv>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
    OutboxDrv: StartOutboxDriver<Backend>,
    ReminderDrv: StartReminderDriver<Backend>,
    Identity: AppIdentity,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        Ok(())
    }

    fn needs_fault_withdrawal(&self) -> bool {
        self.store_family.fault_monitor.policy() == StoreFaultEscalation::FailClosedShutdown
    }

    fn stream_scope(&self) -> Option<RegisteredStreamScope> {
        let (namespace, dedicated_family) = resolve_aggregate_partition(
            &self.store_family.streams,
            self.family_override.clone(),
            self.namespace_override.clone(),
        );
        compute_stream_scope(
            &self.store_family.streams,
            namespace.as_ref(),
            dedicated_family.as_ref(),
        )
        .map(|scope| RegisteredStreamScope {
            aggregate: type_name::<A>(),
            scope,
        })
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &Identity::Running,
    ) -> Result<Self::Started, StartupRefusal> {
        custody.attach_store_fault_monitor(&self.store_family.fault_monitor);
        let port = Mnesis::hosted_with(
            self.store_family,
            self.family_override,
            self.namespace_override,
        )
        .with_snapshots(self.snapshots);

        let installed = InstalledEntityFamily::install(
            DurableEntity::new(port.clone()).with_idle_passivate_after(self.idle_passivate_after),
            self.directory,
            self.capacity,
            Arc::clone(&custody.host().spaces),
            custody.entities(),
        );
        let entities = installed.entities();
        let family = FamilyNode {
            name: type_name::<A>(),
            kind: EntityFamilyKind::DurableAggregate,
            metrics: entities.metric_state(),
        };
        custody.retire_family(
            family,
            Box::new(move || {
                Box::pin(async move {
                    RetiredFamily::new::<A, IdOf<A>>(type_name::<A>(), installed.retire().await)
                })
            }),
        );

        self.outbox_driver
            .start_outbox_driver(
                port.family.store.clone(),
                port.outbox_addressing(),
                port.outbox(),
                custody,
            )
            .await?;
        self.reminder_driver
            .start_reminder_driver(
                port.family.store.clone(),
                port.outbox_addressing(),
                port.reminders(),
                custody,
            )
            .await?;

        Ok(AggregateFamily { entities, port })
    }
}

/// Registrations that host aggregate `A` on store parts `Backend`, `Codec`
/// and `Authority`, at position `Index`.
///
/// The compiler infers `Index`; write `app.entity::<A, _>(id)`.
#[diagnostic::on_unimplemented(
    message = "aggregate `{A}` was not registered on this `App`",
    label = "`{A}` is not among these registrations",
    note = "register it with `App::new().store(store).actor(...)` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads an installed family out of the registration list"
)]
pub trait HasAggregate<A, Backend, Codec, Authority, Index>:
    SelectAggregate<A, Backend, Codec, Authority, Index, Snap = Self::Snapshot>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    /// Static snapshot persistence strategy configured for this registered aggregate (`B14`).
    type Snapshot: SnapshotPolicy<Backend, A, Codec>;
}

#[allow(
    private_bounds,
    reason = "only the runtime reads an installed family out of the registration list"
)]
impl<A, Backend, Codec, Authority, Index, Snap, Actors>
    HasAggregate<A, Backend, Codec, Authority, Index> for Actors
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
    Actors: SelectAggregate<A, Backend, Codec, Authority, Index, Snap = Snap>,
{
    type Snapshot = Snap;
}

/// Typed [`Entities`](crate::durable::Entities) handle projected for a registered aggregate.
pub type RegisteredEntities<Actors, A, Backend, Codec, Authority, Index> = HostedEntities<
    A,
    Backend,
    Codec,
    Authority,
    <Actors as HasAggregate<A, Backend, Codec, Authority, Index>>::Snapshot,
>;

/// Typed [`EntityRef`] handle projected for one ID of a registered aggregate.
pub type RegisteredEntityRef<Actors, A, Backend, Codec, Authority, Index> = EntityRef<
    A,
    Backend,
    Codec,
    Authority,
    <Actors as HasAggregate<A, Backend, Codec, Authority, Index>>::Snapshot,
>;

/// Typed [`ReadOnlyEntities`] handle projected for a registered aggregate.
pub type RegisteredReadOnlyEntities<Actors, Aggregate, Backend, Codec, Authority, Index> =
    ReadOnlyEntities<
        Aggregate,
        Backend,
        Codec,
        Authority,
        <Actors as HasAggregate<Aggregate, Backend, Codec, Authority, Index>>::Snapshot,
    >;

/// Typed [`ReadOnlyEntityRef`] handle projected for one ID of a registered aggregate.
pub type RegisteredReadOnlyEntityRef<Actors, Aggregate, Backend, Codec, Authority, Index> =
    ReadOnlyEntityRef<
        Aggregate,
        Backend,
        Codec,
        Authority,
        <Actors as HasAggregate<Aggregate, Backend, Codec, Authority, Index>>::Snapshot,
    >;

#[diagnostic::on_unimplemented(
    message = "aggregate `{A}` was not registered on this `App`",
    label = "`{A}` is not among these registrations",
    note = "register it with `App::new().store(store).actor(...)` before `start`"
)]
pub(crate) trait SelectAggregate<A, Backend, Codec, Authority, Index>:
    StartRegistrations
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    type Snap: SnapshotPolicy<Backend, A, Codec>;

    fn family(
        running: &Self::Running,
    ) -> &AggregateFamily<A, Backend, Codec, Authority, Self::Snap>;
}

impl<A, Backend, Codec, Authority, Snap, Slot, Older>
    SelectAggregate<A, Backend, Codec, Authority, Here> for (Slot, Older)
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
    Slot: RegistrationSlot<Key = A, Started = AggregateFamily<A, Backend, Codec, Authority, Snap>>,
    Older: StartRegistrations,
{
    type Snap = Snap;

    fn family(
        running: &Self::Running,
    ) -> &AggregateFamily<A, Backend, Codec, Authority, Self::Snap> {
        &running.0
    }
}

impl<A, Backend, Codec, Authority, Index, Slot, Older>
    SelectAggregate<A, Backend, Codec, Authority, Inside<Index>> for (Slot, Older)
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Slot: RegistrationSlot,
    Older: SelectAggregate<A, Backend, Codec, Authority, Index>,
{
    type Snap = Older::Snap;

    fn family(
        running: &Self::Running,
    ) -> &AggregateFamily<A, Backend, Codec, Authority, Self::Snap> {
        Older::family(&running.1)
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors, Backend, Codec, Authority, Identity>
    RunningApp<Actors, ConfiguredStore<Backend, Codec, Authority>, Identity>
where
    Actors: StartRegistrations,
    Identity: AppIdentity,
{
    /// Obtain the cloneable [`Entities`](crate::durable::Entities) family handle
    /// for registered aggregate `A` (`B1`).
    #[must_use]
    pub fn entities<A, Index>(
        &self,
    ) -> RegisteredEntities<Actors, A, Backend, Codec, Authority, Index>
    where
        A: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<A>,
        Authority: Assignments<IdOf<A>>,
        Actors: HasAggregate<A, Backend, Codec, Authority, Index>,
    {
        let family =
            <Actors as SelectAggregate<A, Backend, Codec, Authority, Index>>::family(&self.actors);
        HostedEntities::new(
            family.entities.clone(),
            family.port.clone(),
            self.custody.host().allocations.clone(),
        )
    }

    /// The Entity of registered aggregate `A` with this ID.
    ///
    /// Name the aggregate and the compiler infers the rest:
    /// `app.entity::<Counter, _>("counter")`. Looking up an aggregate the
    /// application did not register does not compile.
    #[must_use]
    pub fn entity<A, Index>(
        &self,
        id: impl Into<A::Id>,
    ) -> RegisteredEntityRef<Actors, A, Backend, Codec, Authority, Index>
    where
        A: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<A>,
        Authority: Assignments<IdOf<A>>,
        Actors: HasAggregate<A, Backend, Codec, Authority, Index>,
    {
        self.entities::<A, Index>().get(id)
    }

    /// Obtain the [`ReadOnlyEntities`] family handle for registered aggregate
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

    /// Obtain a [`MnesisOutbox`] bound to aggregate `A`'s exact store and stream addressing.
    #[must_use]
    pub fn outbox_for<A, Index>(&self) -> MnesisOutbox<Backend>
    where
        A: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<A>,
        Authority: Assignments<IdOf<A>>,
        Actors: HasAggregate<A, Backend, Codec, Authority, Index>,
    {
        let family =
            <Actors as SelectAggregate<A, Backend, Codec, Authority, Index>>::family(&self.actors);
        family.port.outbox()
    }

    /// Obtain a [`MnesisReminders`] bound to aggregate `A`'s exact store, stream addressing,
    /// and shared bounded scope cache.
    #[must_use]
    pub fn reminders_for<A, Index>(&self) -> MnesisReminders<Backend>
    where
        A: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<A>,
        Authority: Assignments<IdOf<A>>,
        Actors: HasAggregate<A, Backend, Codec, Authority, Index>,
    {
        let family =
            <Actors as SelectAggregate<A, Backend, Codec, Authority, Index>>::family(&self.actors);
        family.port.reminders()
    }
}
