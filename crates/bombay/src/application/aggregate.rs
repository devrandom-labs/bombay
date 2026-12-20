//! `#[mnesis::aggregate]` types hosted on an application's store.

use core::any::type_name;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::num::NonZeroU64;
use core::time::Duration;
use std::sync::Arc;

use behavior::{Here, Inside};
use mnesis::Version;
use mnesis_store::inbox::PolicyInbox;
use mnesis_store::state::{CodecSnapshotStore, SnapshotStore};
use mnesis_store::{Decode, Encode, JsonCodec};

use super::durable_drivers::{
    ConfiguredOutboxDriver, ConfiguredReminderDriver, NoOutboxDriver, NoReminderDriver,
    StartOutboxDriver, StartReminderDriver,
};
#[cfg(feature = "durable")]
use super::registration::RegisteredStreamScope;
use super::registration::{
    Registration, RegistrationSlot, StartEntry, StartRegistrations, StartupRefusal, start_root,
};
use super::{AppIdentity, Custody, RunningApp};
use crate::actors::ActorExt;
use crate::domain::auth::ProtocolName;
use crate::durable::mnesis_port::{
    FamilyPort, IdOf, Mnesis, compute_stream_scope, resolve_aggregate_partition,
};
use crate::durable::placement::Assignments;
use crate::durable::snapshots::{
    IdlePassivationClient, IdlePassivationCustodian, SharedFamilyCodec, SharedSnapshotBackend,
    SnapshotClient, SnapshotCustodian,
};
use crate::durable::{
    ConfiguredStore, Entities as HostedEntities, EntityRef, EventCodec, Hosted, MnesisOutbox,
    MnesisReminders, Namespace, StoreFaultEscalation,
};
use crate::entity::durable::DurableEntity;
use crate::entity::{DirectoryConfig, Entities, EntityCapacity, InstalledEntityFamily};
use crate::launch::keep_unread;
use crate::local::outbox_relay::OutboxRelayConfig;
use crate::local::reminder_dispatcher::ReminderDispatcherConfig;
use crate::ports::outbox::SystemOutboxClock;
use crate::ports::reminder::SystemPersistentClock;
use crate::terminal::RetiredFamily;

/// [`Registration`] kind of an `#[mnesis::aggregate]` on an application
/// with a store.
pub enum AggregateRegistration {}

type Family<Backend, A, Codec, Authority> = DurableEntity<Mnesis<Backend, A, Codec, Authority>>;

/// Default marker when an aggregate has no automatic snapshot persistence (`B14`).
#[derive(Clone, Copy, Debug, Default)]
pub struct NoSnapshots;

/// Snapshot persistence using the store backend's native `SnapshotStore<Vec<u8>, Version>` (`B14`).
#[derive(Clone, Copy, Debug)]
pub struct BackendSnapshots {
    cadence: NonZeroU64,
}

/// Snapshot persistence using an explicit `SnapshotStore<A::State, Version>` (`B14`).
pub struct CustomSnapshots<SS> {
    cadence: NonZeroU64,
    store: SS,
}

pub(crate) trait StartSnapshotCustodian<Backend, A: Hosted, Codec>: Send + 'static
where
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
{
    fn start_snapshots<Authority: Send + Sync + 'static>(
        self,
        store_family: &Arc<FamilyPort<Backend, Codec, Authority>>,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Option<SnapshotClient<A>>, StartupRefusal>> + Send;
}

impl<Backend, A: Hosted, Codec> StartSnapshotCustodian<Backend, A, Codec> for NoSnapshots
where
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
{
    fn start_snapshots<Authority: Send + Sync + 'static>(
        self,
        _store_family: &Arc<FamilyPort<Backend, Codec, Authority>>,
        _custody: &mut Custody,
    ) -> impl Future<Output = Result<Option<SnapshotClient<A>>, StartupRefusal>> + Send {
        core::future::ready(Ok(None))
    }
}

impl<Backend, A, Codec> StartSnapshotCustodian<Backend, A, Codec> for BackendSnapshots
where
    Backend: PolicyInbox + SnapshotStore<Vec<u8>, Version> + Send + Sync + 'static,
    A: Hosted,
    Codec: EventCodec<A>
        + Encode<A::State>
        + for<'a> Decode<A::State, Output<'a> = A::State>
        + Send
        + Sync
        + 'static,
{
    async fn start_snapshots<Authority: Send + Sync + 'static>(
        self,
        store_family: &Arc<FamilyPort<Backend, Codec, Authority>>,
        custody: &mut Custody,
    ) -> Result<Option<SnapshotClient<A>>, StartupRefusal> {
        let bridged = CodecSnapshotStore::new(
            SharedSnapshotBackend(store_family.store.clone()),
            SharedFamilyCodec(Arc::clone(store_family)),
        );
        let custodian = SnapshotCustodian::<A, _>::new(bridged).stop_on_shutdown();
        let label = "SnapshotCustodian";
        let root = start_root(label, custodian, Box::new(keep_unread), custody)
            .await
            .map_err(|err| err.of(label))?;
        let recipient = root.endpoint.established_recipient();
        custody.track_internal_post_family(root.running);
        Ok(Some(SnapshotClient::new(
            self.cadence,
            recipient,
            custody.host().allocations.clone(),
        )))
    }
}

impl<Backend, A, Codec, SS> StartSnapshotCustodian<Backend, A, Codec> for CustomSnapshots<SS>
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    SS: SnapshotStore<A::State, Version> + Send + Sync + 'static,
{
    async fn start_snapshots<Authority: Send + Sync + 'static>(
        self,
        _store_family: &Arc<FamilyPort<Backend, Codec, Authority>>,
        custody: &mut Custody,
    ) -> Result<Option<SnapshotClient<A>>, StartupRefusal> {
        let custodian = SnapshotCustodian::<A, SS>::new(self.store).stop_on_shutdown();
        let label = "SnapshotCustodian";
        let root = start_root(label, custodian, Box::new(keep_unread), custody)
            .await
            .map_err(|err| err.of(label))?;
        let recipient = root.endpoint.established_recipient();
        custody.track_internal_post_family(root.running);
        Ok(Some(SnapshotClient::new(
            self.cadence,
            recipient,
            custody.host().allocations.clone(),
        )))
    }
}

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
    /// backend's native [`SnapshotStore`] (`B14`).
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
    /// [`SnapshotStore<A::State, Version>`] such as `InMemorySnapshotStore` (`B14`).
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
                store: snapshot_store,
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
    Snap: StartSnapshotCustodian<Backend, A, Codec>,
    OutboxDrv: StartOutboxDriver<Backend, A, Codec, Authority>,
    ReminderDrv: StartReminderDriver<Backend, A, Codec, Authority>,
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
pub(crate) struct AggregateFamily<A, Backend, Codec, Authority>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    pub(crate) entities: Entities<Family<Backend, A, Codec, Authority>>,
    pub(crate) port: Mnesis<Backend, A, Codec, Authority>,
}

impl<A, Backend, Codec, Authority, Snap, OutboxDrv, ReminderDrv> StartEntry
    for HostedAggregate<A, Backend, Codec, Authority, Snap, OutboxDrv, ReminderDrv>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: StartSnapshotCustodian<Backend, A, Codec>,
    OutboxDrv: StartOutboxDriver<Backend, A, Codec, Authority>,
    ReminderDrv: StartReminderDriver<Backend, A, Codec, Authority>,
{
    type Key = A;
    type Started = AggregateFamily<A, Backend, Codec, Authority>;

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

    async fn start(self, custody: &mut Custody) -> Result<Self::Started, StartupRefusal> {
        custody.attach_store_fault_monitor(&self.store_family.fault_monitor);
        let snapshot_client = self
            .snapshots
            .start_snapshots(&self.store_family, custody)
            .await?;
        let port = Mnesis::hosted_with(
            self.store_family,
            self.family_override,
            self.namespace_override,
        )
        .with_snapshots(snapshot_client);

        let installed = InstalledEntityFamily::install(
            DurableEntity::new(port.clone()),
            self.directory,
            self.capacity,
            Arc::clone(&custody.host().spaces),
            custody.entities(),
        );
        let entities = installed.entities();
        custody.retire_family(Box::new(move || {
            Box::pin(async move {
                RetiredFamily::new::<A, IdOf<A>>(type_name::<A>(), installed.retire().await)
            })
        }));

        if let Some(idle_after) = self.idle_passivate_after {
            let custodian =
                IdlePassivationCustodian::new(entities.clone(), idle_after).stop_on_shutdown();
            let label = "IdlePassivationCustodian";
            let root = start_root(label, custodian, Box::new(keep_unread), custody)
                .await
                .map_err(|err| err.of(label))?;
            let endpoint = root.endpoint;
            custody.track_internal_pre_family(root.running);
            port.set_idle_passivation(IdlePassivationClient::new(
                endpoint,
                custody.host().allocations.clone(),
            ));
        }

        self.outbox_driver
            .start_outbox_driver(&port, custody)
            .await?;
        self.reminder_driver
            .start_reminder_driver(&port, custody)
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
    SelectAggregate<A, Backend, Codec, Authority, Index>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
}

impl<A, Backend, Codec, Authority, Index, Actors> HasAggregate<A, Backend, Codec, Authority, Index>
    for Actors
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Actors: SelectAggregate<A, Backend, Codec, Authority, Index>,
{
}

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
    fn family(running: &Self::Running) -> &AggregateFamily<A, Backend, Codec, Authority>;
}

impl<A, Backend, Codec, Authority, Slot, Older> SelectAggregate<A, Backend, Codec, Authority, Here>
    for (Slot, Older)
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Slot: RegistrationSlot<Key = A, Started = AggregateFamily<A, Backend, Codec, Authority>>,
    Older: StartRegistrations,
{
    fn family(running: &Self::Running) -> &AggregateFamily<A, Backend, Codec, Authority> {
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
    fn family(running: &Self::Running) -> &AggregateFamily<A, Backend, Codec, Authority> {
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
    pub fn entities<A, Index>(&self) -> HostedEntities<A, Backend, Codec, Authority>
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
    pub fn entity<A, Index>(&self, id: impl Into<A::Id>) -> EntityRef<A, Backend, Codec, Authority>
    where
        A: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<A>,
        Authority: Assignments<IdOf<A>>,
        Actors: HasAggregate<A, Backend, Codec, Authority, Index>,
    {
        self.entities::<A, Index>().get(id)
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
