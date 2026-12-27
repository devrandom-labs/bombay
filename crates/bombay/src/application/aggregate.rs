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

use super::custody::{FamilyNode, StoreClaim};
use super::durable_drivers::{
    ConfiguredOutboxDriver, ConfiguredReminderDriver, NoOutboxDriver, NoReminderDriver,
    StartOutboxDriver, StartReminderDriver,
};
use super::identity::ApplicationIdentity;
use super::inspect::EntityFamilyKind;
use super::registration::{
    Registration, RegistrationSlot, Standalone, StartEntry, StartRegistrations, StartupRefusal,
};
use super::{App, AppIdentity, Custody, RunningApp};
use crate::domain::auth::ProtocolName;
use crate::durable::family_port::{FamilyHandle, HostedFamily};
use crate::durable::migration::MigrationSupport;
use crate::durable::mnesis_port::{
    FamilyPort, IdOf, Mnesis, Streams, compute_stream_scope, resolve_aggregate_partition,
};
use crate::durable::placement::Assignments;
use crate::durable::replay::SnapshotPolicy;
pub use crate::durable::replay::{BackendSnapshots, CustomSnapshots, NoSnapshots};
use crate::durable::{
    ConfiguredStore, Entities, EntityRef, EventCodec, Hosted, IntoEventStore, MnesisOutbox,
    MnesisReminders, Namespace, NoMigration, ReadOnlyEntities, ReadOnlyEntityRef,
    StoreFaultEscalation, StoreOf,
};
use crate::entity::durable::DurableEntity;
use crate::entity::{DirectoryConfig, EntityCapacity, InstalledEntityFamily};
use crate::local::outbox_relay::OutboxRelayConfig;
use crate::local::reminder_dispatcher::ReminderDispatcherConfig;
use crate::ports::outbox::SystemOutboxClock;
use crate::ports::reminder::SystemPersistentClock;
use crate::terminal::RetiredFamily;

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

/// [`Registration`] kind of an `#[mnesis::aggregate]` on an application
/// with a store.
pub enum AggregateRegistration {}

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
        self.with_configured_outbox_driver(ConfiguredOutboxDriver::with_config(
            transport, clock, config,
        ))
    }

    /// Start the supervised outbox dispatcher `driver` describes.
    pub(super) fn with_configured_outbox_driver<Transport, Clock>(
        self,
        driver: ConfiguredOutboxDriver<Transport, Clock>,
    ) -> AggregateHosting<A, Snap, ConfiguredOutboxDriver<Transport, Clock>, ReminderDrv> {
        AggregateHosting {
            family: self.family,
            namespace: self.namespace,
            directory: self.directory,
            capacity: self.capacity,
            idle_passivate_after: self.idle_passivate_after,
            snapshots: self.snapshots,
            outbox_driver: driver,
            reminder_driver: self.reminder_driver,
            aggregate: PhantomData,
        }
    }

    /// Replace the snapshot policy with one the caller already built.
    pub(super) fn with_snapshot_policy<NextSnap>(
        self,
        snapshots: NextSnap,
    ) -> AggregateHosting<A, NextSnap, OutboxDrv, ReminderDrv> {
        AggregateHosting {
            family: self.family,
            namespace: self.namespace,
            directory: self.directory,
            capacity: self.capacity,
            idle_passivate_after: self.idle_passivate_after,
            snapshots,
            outbox_driver: self.outbox_driver,
            reminder_driver: self.reminder_driver,
            aggregate: PhantomData,
        }
    }

    /// This configuration resolved against `store`, whose directory and capacity it
    /// inherits where it sets none.
    pub(super) fn hosted_on<Backend, Codec, Authority, Mig>(
        self,
        store: &ConfiguredStore<Backend, Codec, Authority, Mig>,
    ) -> HostedAggregate<A, Backend, Codec, Authority, Snap, OutboxDrv, ReminderDrv, Mig> {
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

/// The stream space the Entity family of `aggregate` claims on a store using `streams`.
pub(super) fn family_claim<Authority>(
    streams: &Streams<Authority>,
    aggregate: &'static str,
    family_override: Option<ProtocolName>,
    namespace_override: Option<Namespace>,
) -> Option<StoreClaim> {
    let (namespace, dedicated_family) =
        resolve_aggregate_partition(streams, family_override, namespace_override);
    compute_stream_scope(streams, namespace.as_ref(), dedicated_family.as_ref())
        .map(|scope| StoreClaim::Streams { aggregate, scope })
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
    Mig = NoMigration,
> {
    store_family: Arc<FamilyPort<Backend, Codec, Authority, Mig>>,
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

impl<A, Backend, Codec, Authority, Mig, Identity>
    Registration<ConfiguredStore<Backend, Codec, Authority, Mig>, Identity, AggregateRegistration>
    for A
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Mig: MigrationSupport<Authority>,
    Identity: ApplicationIdentity,
{
    type Entry = HostedAggregate<
        A,
        Backend,
        Codec,
        Authority,
        NoSnapshots,
        NoOutboxDriver,
        NoReminderDriver,
        Mig,
    >;

    fn entry(self, store: &ConfiguredStore<Backend, Codec, Authority, Mig>) -> Self::Entry {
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

impl<A, Backend, Codec, Authority, Mig, Identity, Snap, OutboxDrv, ReminderDrv>
    Registration<ConfiguredStore<Backend, Codec, Authority, Mig>, Identity, AggregateRegistration>
    for AggregateHosting<A, Snap, OutboxDrv, ReminderDrv>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
    OutboxDrv: StartOutboxDriver<Backend>,
    ReminderDrv: StartReminderDriver<Backend>,
    Mig: MigrationSupport<Authority>,
    Identity: ApplicationIdentity,
{
    type Entry = HostedAggregate<A, Backend, Codec, Authority, Snap, OutboxDrv, ReminderDrv, Mig>;

    fn entry(self, store: &ConfiguredStore<Backend, Codec, Authority, Mig>) -> Self::Entry {
        self.hosted_on(store)
    }
}

impl<A, Backend, Codec, Authority, Snap, OutboxDrv, ReminderDrv, Mig> RegistrationSlot
    for HostedAggregate<A, Backend, Codec, Authority, Snap, OutboxDrv, ReminderDrv, Mig>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
    OutboxDrv: StartOutboxDriver<Backend>,
    ReminderDrv: StartReminderDriver<Backend>,
    Mig: MigrationSupport<Authority>,
{
    type Key = A;
    type Started = FamilyHandle<A>;
    type Start = Standalone;
}

impl<A, Backend, Codec, Authority, Snap, OutboxDrv, ReminderDrv, Mig, Identity> StartEntry<Identity>
    for HostedAggregate<A, Backend, Codec, Authority, Snap, OutboxDrv, ReminderDrv, Mig>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
    OutboxDrv: StartOutboxDriver<Backend>,
    ReminderDrv: StartReminderDriver<Backend>,
    Mig: MigrationSupport<Authority>,
    Identity: AppIdentity,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        Ok(())
    }

    fn needs_fault_withdrawal(&self) -> bool {
        self.store_family.fault_monitor.policy() == StoreFaultEscalation::FailClosedShutdown
    }

    fn store_claim(&self) -> Option<StoreClaim> {
        family_claim(
            &self.store_family.streams,
            type_name::<A>(),
            self.family_override.clone(),
            self.namespace_override.clone(),
        )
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

        Ok(FamilyHandle::new(HostedFamily::new(
            entities,
            port,
            custody.host().allocations.clone(),
        )))
    }
}

/// Registrations that host aggregate `A`, at position `Index`, on any store.
///
/// The compiler infers `Index`; write `app.entity::<A, _>(id)`. A reusable
/// [`AppSubsystem`](crate::AppSubsystem) requires it of the registrations it
/// extends without naming their store, codec, authority or snapshot policy.
#[diagnostic::on_unimplemented(
    message = "aggregate `{A}` was not registered on this `App`",
    label = "`{A}` is not among these registrations",
    note = "register it with `App::new().store(store).actor(...)` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads an installed family out of the registration list"
)]
pub trait HasAggregate<A: Hosted, Index>: SelectAggregate<A, Index> {}

impl<A: Hosted, Index, Actors: SelectAggregate<A, Index>> HasAggregate<A, Index> for Actors {}

#[diagnostic::on_unimplemented(
    message = "aggregate `{A}` was not registered on this `App`",
    label = "`{A}` is not among these registrations",
    note = "register it with `App::new().store(store).actor(...)` before `start`"
)]
pub(crate) trait SelectAggregate<A: Hosted, Index>: StartRegistrations {
    fn family(running: &Self::Running) -> &FamilyHandle<A>;
}

impl<A, Slot, Older> SelectAggregate<A, Here> for (Slot, Older)
where
    A: Hosted,
    Slot: RegistrationSlot<Key = A, Started = FamilyHandle<A>>,
    Older: StartRegistrations,
{
    fn family(running: &Self::Running) -> &FamilyHandle<A> {
        &running.0
    }
}

impl<A, Index, Slot, Older> SelectAggregate<A, Inside<Index>> for (Slot, Older)
where
    A: Hosted,
    Slot: RegistrationSlot,
    Older: SelectAggregate<A, Index>,
{
    fn family(running: &Self::Running) -> &FamilyHandle<A> {
        Older::family(&running.1)
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors, Store, Identity> RunningApp<Actors, Store, Identity>
where
    Actors: StartRegistrations,
    Identity: AppIdentity,
{
    /// Obtain the cloneable [`Entities`] family handle for registered
    /// aggregate `A` (`B1`).
    #[must_use]
    pub fn entities<A, Index>(&self) -> Entities<A>
    where
        A: Hosted,
        Actors: HasAggregate<A, Index>,
    {
        Entities::new(Actors::family(&self.actors).clone())
    }

    /// The Entity of registered aggregate `A` with this ID.
    ///
    /// Name the aggregate and the compiler infers the rest:
    /// `app.entity::<Counter, _>("counter")`. Looking up an aggregate the
    /// application did not register does not compile.
    #[must_use]
    pub fn entity<A, Index>(&self, id: impl Into<A::Id>) -> EntityRef<A>
    where
        A: Hosted,
        Actors: HasAggregate<A, Index>,
    {
        self.entities::<A, Index>().get(id)
    }

    /// Obtain the [`ReadOnlyEntities`] family handle for registered aggregate
    /// `A`: it reads state and versions, and cannot run commands.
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

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors, Backend, Codec, Authority, Mig, Identity>
    RunningApp<Actors, ConfiguredStore<Backend, Codec, Authority, Mig>, Identity>
where
    Actors: StartRegistrations,
    Backend: PolicyInbox + 'static,
    Identity: AppIdentity,
{
    /// Obtain a [`MnesisOutbox`] bound to aggregate `A`'s exact store and stream addressing.
    #[must_use]
    pub fn outbox_for<A, Index>(&self) -> MnesisOutbox<Backend>
    where
        A: Hosted,
        Actors: HasAggregate<A, Index>,
    {
        self.store.outbox_of(Actors::family(&self.actors))
    }

    /// Obtain a [`MnesisReminders`] bound to aggregate `A`'s exact store, stream addressing,
    /// and shared bounded scope cache.
    #[must_use]
    pub fn reminders_for<A, Index>(&self) -> MnesisReminders<Backend>
    where
        A: Hosted,
        Actors: HasAggregate<A, Index>,
    {
        self.store.reminders_of(Actors::family(&self.actors))
    }
}
