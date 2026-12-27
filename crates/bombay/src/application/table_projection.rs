//! Disk-backed table projections hosted on an application's store ([`App::table_projection`]).

use core::any::{TypeId, type_name};
use core::convert::Infallible;
use core::fmt;
use core::marker::PhantomData;
use core::pin::pin;
use std::sync::Arc;

use behavior::{EventLayer, Here, Inside};
use communication::ControlSender;
use mnesis_store::JsonCodec;
use tokio::sync::watch;

use super::custody::{ClaimedTable, StoreClaim};
use super::durable_drivers::wait_stopped;
use super::identity::{AppIdentity, ApplicationIdentity};
use super::projection::ProjectionRefusal;
use super::projection_sink::{FollowerCustodian, FollowerCustodianEvent, FollowerEnded};
use super::registration::{
    RegistrationSlot, Registrations, Standalone, StartEntry, StartRegistrations, StartupRefusal,
};
use super::root::start_root;
use super::startup_context::{DeferredEntryApp, StartupContext};
use super::state_table::{StateTableRefusal, spawn_state_table_custodian};
use super::subsystem::StartupBuilder;
use super::{App, Custody, PreparedApp, RunningApp};
use crate::capabilities::interpreters::CustodyRunnable;
use crate::durable::ReadOnly;
use crate::durable::fault_escalation::StoreFaultMonitor;
use crate::durable::mnesis_port::FamilyPort;
use crate::durable::projection::worker::{FailureOrigin, FollowEnd, FollowGoal, ProjectionFailure};
use crate::durable::projection::{CheckpointId, StreamSelection};
use crate::durable::projection_sink::SinkRef;
use crate::durable::state_table::{ReadOnlyStateTable, StateTable, StateTableSchema};
use crate::durable::table_projection::worker::TableProjectionWorker;
use crate::durable::table_projection::{
    DeclaredTableChannel, DeclaredTableSpec, HasDeclaredTable, InvalidDeclaredTables,
    TableProjectionBackend, TableProjectionCodec, TableProjectionHosting, TableProjector,
    resolve_declared_tables,
};
use crate::durable::{ConfiguredStore, NoMigration, SharedError, StoreFaultEscalation};
use crate::launch::keep_unread;

/// Compile-time lookup key for a hosted [`TableProjector`] `P`.
pub struct TableProjectionSlotKey<P>(PhantomData<fn() -> P>);

/// Running handle bundle stored in the registration list for a started [`TableProjector`].
pub struct StartedTableProjection<P> {
    sink_ref: SinkRef<P>,
    channels: Vec<DeclaredTableChannel>,
}

impl<P> StartedTableProjection<P> {
    fn projected_table<T: StateTableSchema>(&self) -> ReadOnlyStateTable<T> {
        let wanted = TypeId::of::<T>();
        let channel = self
            .channels
            .iter()
            .find(|entry| entry.type_id == wanted)
            .expect("compile-time HasDeclaredTable witness guarantees declared table channel");
        StateTable::<T, ReadOnly>::new(channel.requests.clone(), channel.key.clone())
    }
}

/// One disk-backed table projection registered by [`App::table_projection`].
pub struct HostedTableProjection<
    P: TableProjector,
    Backend,
    Codec = JsonCodec,
    Authority = Infallible,
    Mig = NoMigration,
> {
    store_family: Arc<FamilyPort<Backend, Codec, Authority, Mig>>,
    hosting: TableProjectionHosting<P>,
    checkpoint: CheckpointId,
    declared_tables: Result<Vec<DeclaredTableSpec>, InvalidDeclaredTables>,
}

impl<P, Backend, Codec, Authority, Mig> HostedTableProjection<P, Backend, Codec, Authority, Mig>
where
    P: TableProjector,
{
    fn new(
        store: &ConfiguredStore<Backend, Codec, Authority, Mig>,
        hosting: TableProjectionHosting<P>,
    ) -> Self {
        let checkpoint = hosting.checkpoint_id(&store.family.streams);
        let declared_tables =
            resolve_declared_tables::<P::Tables, _>(&store.family.streams, hosting.owner());
        Self {
            store_family: Arc::clone(&store.family),
            hosting,
            checkpoint,
            declared_tables,
        }
    }

    fn selection(&self) -> Result<StreamSelection, StartupRefusal> {
        self.hosting
            .selection(&self.store_family.streams)
            .map_err(|unsupported| {
                StartupRefusal::Projection(ProjectionRefusal::FilterUnsupported {
                    projection: type_name::<P>(),
                    name: self.hosting.name().clone(),
                    reason: unsupported.reason(),
                })
            })
    }

    fn valid_tables(&self) -> Result<&[DeclaredTableSpec], StartupRefusal> {
        self.declared_tables
            .as_deref()
            .map_err(|invalid| match *invalid {
                InvalidDeclaredTables::DuplicateTable { first, second } => {
                    StartupRefusal::StateTable(StateTableRefusal::DuplicateTable { first, second })
                }
                InvalidDeclaredTables::DuplicateSchema { schema }
                | InvalidDeclaredTables::InvalidKey { schema, .. } => {
                    StartupRefusal::StateTable(StateTableRefusal::InvalidKey {
                        schema,
                        error: SharedError::new(invalid.clone()),
                    })
                }
            })
    }
}

impl<P, Backend, Codec, Authority, Mig> fmt::Debug
    for HostedTableProjection<P, Backend, Codec, Authority, Mig>
where
    P: TableProjector,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HostedTableProjection")
            .field("hosting", &self.hosting)
            .finish_non_exhaustive()
    }
}

impl<P, Backend, Codec, Authority, Mig> RegistrationSlot
    for HostedTableProjection<P, Backend, Codec, Authority, Mig>
where
    P: TableProjector,
    Backend: TableProjectionBackend,
    Codec: TableProjectionCodec<P>,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    type Key = TableProjectionSlotKey<P>;
    type Started = StartedTableProjection<P>;
    type Start = Standalone;
}

impl<P, Backend, Codec, Authority, Mig, Identity> StartEntry<Identity>
    for HostedTableProjection<P, Backend, Codec, Authority, Mig>
where
    P: TableProjector,
    Backend: TableProjectionBackend,
    Codec: TableProjectionCodec<P>,
    Authority: Send + Sync + 'static,
    Mig: 'static,
    Identity: AppIdentity,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        self.selection().map(drop)?;
        self.valid_tables().map(drop)
    }

    fn needs_fault_withdrawal(&self) -> bool {
        self.store_family.fault_monitor.policy() == StoreFaultEscalation::FailClosedShutdown
    }

    fn store_claim(&self) -> Option<StoreClaim> {
        let specs = self.declared_tables.as_ref().ok()?;
        let tables = specs
            .iter()
            .map(|spec| ClaimedTable {
                owner: spec.schema_name,
                key: spec.key.clone(),
            })
            .collect();
        Some(StoreClaim::TableProjection {
            projection: type_name::<P>(),
            name: self.hosting.name().clone(),
            checkpoint: self.checkpoint.clone(),
            tables,
        })
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &Identity::Running,
    ) -> Result<Self::Started, StartupRefusal> {
        let streams = self.selection()?;
        let specs = self.valid_tables()?.to_vec();
        let fault_monitor = Arc::clone(&self.store_family.fault_monitor);
        custody.attach_store_fault_monitor(&fault_monitor);
        let in_flight = custody.host().mailbox_capacity;
        let mut channels = Vec::with_capacity(specs.len());
        for spec in specs {
            let requests = spawn_state_table_custodian(
                spec.schema_name,
                self.store_family.store.clone(),
                spec.key.clone(),
                Arc::clone(&fault_monitor),
                in_flight,
                custody,
            )
            .await?;
            channels.push(DeclaredTableChannel {
                type_id: spec.type_id,
                schema_name: spec.schema_name,
                key: spec.key,
                requests,
            });
        }
        let label = type_name::<P>();
        let name = self.hosting.name().clone();
        let stop = pin!(custody.shutdown_signal().resolved());
        let mut stop = stop;
        let Some(mut worker) = TableProjectionWorker::open(
            self.store_family.store.clone(),
            Arc::clone(&self.store_family.codec),
            self.hosting,
            self.checkpoint,
            streams,
            channels.clone(),
            stop.as_mut(),
        )
        .await
        .map_err(|failure| {
            StartupRefusal::Projection(ProjectionRefusal::CatchUp {
                projection: label,
                name: name.clone(),
                error: failure.cause,
            })
        })?
        else {
            return Err(StartupRefusal::Stopped { actor: label });
        };
        match worker.follow(FollowGoal::LiveTail, stop.as_mut()).await {
            Ok(FollowEnd::ReachedLiveTail) => {}
            Ok(FollowEnd::StopRequested) => {
                return Err(StartupRefusal::Stopped { actor: label });
            }
            Err(failure) => {
                return Err(StartupRefusal::Projection(ProjectionRefusal::CatchUp {
                    projection: label,
                    name,
                    error: failure.cause,
                }));
            }
        }
        let sink_ref = worker.reader();
        let custodian = FollowerCustodian::build(|stop_rx| TableProjectionJob {
            worker,
            fault_monitor,
            stop_rx,
        });
        let root = start_root(label, custodian, Box::new(keep_unread), custody)
            .await
            .map_err(|refusal| refusal.of(label))?;
        // Tracked after its `StateTableCustodian`s so `internal_pre_family`
        // retires this worker first while its read custodians are still live.
        custody.track_internal_pre_family(root.running);
        Ok(StartedTableProjection { sink_ref, channels })
    }
}

struct TableProjectionJob<P, Backend, Codec>
where
    P: TableProjector,
    Backend: TableProjectionBackend,
    Codec: TableProjectionCodec<P>,
{
    worker: TableProjectionWorker<P, Backend, Codec>,
    fault_monitor: Arc<StoreFaultMonitor>,
    stop_rx: watch::Receiver<bool>,
}

impl<P, Backend, Codec> CustodyRunnable<FollowerCustodianEvent>
    for TableProjectionJob<P, Backend, Codec>
where
    P: TableProjector,
    Backend: TableProjectionBackend,
    Codec: TableProjectionCodec<P>,
{
    async fn run(self, control: ControlSender<FollowerCustodianEvent>) {
        let Self {
            mut worker,
            fault_monitor,
            mut stop_rx,
        } = self;
        let stopped = pin!(wait_stopped(&mut stop_rx));
        let outcome = worker.follow(FollowGoal::StopRequest, stopped).await;
        if let Err(ProjectionFailure {
            origin: FailureOrigin::Store,
            ..
        }) = &outcome
        {
            fault_monitor.escalate_fatal_fault();
        }
        let ended = EventLayer::Owned(FollowerEnded { outcome });
        let _retired = control.send(EventLayer::Inner(ended));
    }
}

/// Registrations that host [`TableProjector`] `P` at position `Index`.
#[diagnostic::on_unimplemented(
    message = "table projection `{P}` was not registered on this `App`",
    label = "`{P}` is not among these registrations",
    note = "register it with `App::new().store(store).table_projection(...)` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads a started table projection out of the registration list"
)]
pub trait HasTableProjection<P: TableProjector, Index>: SelectTableProjection<P, Index> {}

impl<P: TableProjector, Index, Actors: SelectTableProjection<P, Index>> HasTableProjection<P, Index>
    for Actors
{
}

#[diagnostic::on_unimplemented(
    message = "table projection `{P}` was not registered on this `App`",
    label = "`{P}` is not among these registrations",
    note = "register it with `App::new().store(store).table_projection(...)` before `start`"
)]
pub(crate) trait SelectTableProjection<P: TableProjector, Index>:
    StartRegistrations
{
    fn table_projection(running: &Self::Running) -> &SinkRef<P>;
}

impl<P, Slot, Older> SelectTableProjection<P, Here> for (Slot, Older)
where
    P: TableProjector,
    Slot: RegistrationSlot<Key = TableProjectionSlotKey<P>, Started = StartedTableProjection<P>>,
    Older: StartRegistrations,
{
    fn table_projection(running: &Self::Running) -> &SinkRef<P> {
        &running.0.sink_ref
    }
}

impl<P, Index, Slot, Older> SelectTableProjection<P, Inside<Index>> for (Slot, Older)
where
    P: TableProjector,
    Slot: RegistrationSlot,
    Older: SelectTableProjection<P, Index>,
{
    fn table_projection(running: &Self::Running) -> &SinkRef<P> {
        Older::table_projection(&running.1)
    }
}

/// Compile-time lookup path locating projected state table `T` inside
/// [`TableProjector`] `P` at registration position `Pos` and table slot `TableIdx`.
pub struct ProjectedTableAt<Pos, P, TableIdx> {
    _pos: PhantomData<fn() -> Pos>,
    _projector: PhantomData<fn() -> P>,
    _slot: PhantomData<fn() -> TableIdx>,
}

/// Registrations that host a [`TableProjector`] owning state table `T`.
#[diagnostic::on_unimplemented(
    message = "projected state table `{T}` is not declared by any registered `TableProjector` on this `App`",
    label = "`{T}` is not among the projected tables of these registrations",
    note = "declare `{T}` in `TableProjector::Tables` and register the projector with `App::table_projection(...)`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime extracts a read-only projected table handle from the registration list"
)]
pub trait HasProjectedTable<T: StateTableSchema, Index>: SelectProjectedTable<T, Index> {}

impl<T: StateTableSchema, Index, Actors: SelectProjectedTable<T, Index>> HasProjectedTable<T, Index>
    for Actors
{
}

#[diagnostic::on_unimplemented(
    message = "projected state table `{T}` is not declared by any registered `TableProjector` on this `App`",
    label = "`{T}` is not among the projected tables of these registrations",
    note = "declare `{T}` in `TableProjector::Tables` and register the projector with `App::table_projection(...)`"
)]
pub(crate) trait SelectProjectedTable<T: StateTableSchema, Index>:
    StartRegistrations
{
    fn projected_table(running: &Self::Running) -> ReadOnlyStateTable<T>;
}

impl<T, P, TableIdx, Slot, Older> SelectProjectedTable<T, ProjectedTableAt<Here, P, TableIdx>>
    for (Slot, Older)
where
    T: StateTableSchema,
    P: TableProjector,
    P::Tables: HasDeclaredTable<T, TableIdx>,
    Slot: RegistrationSlot<Key = TableProjectionSlotKey<P>, Started = StartedTableProjection<P>>,
    Older: StartRegistrations,
{
    fn projected_table(running: &Self::Running) -> ReadOnlyStateTable<T> {
        running.0.projected_table::<T>()
    }
}

impl<T, Pos, P, TableIdx, Slot, Older>
    SelectProjectedTable<T, ProjectedTableAt<Inside<Pos>, P, TableIdx>> for (Slot, Older)
where
    T: StateTableSchema,
    Slot: RegistrationSlot,
    Older: SelectProjectedTable<T, ProjectedTableAt<Pos, P, TableIdx>>,
{
    fn projected_table(running: &Self::Running) -> ReadOnlyStateTable<T> {
        Older::projected_table(&running.1)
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
    /// Obtain the [`SinkRef<P>`] handle for registered table projector `P`.
    #[must_use]
    pub fn table_projection<P, Index>(&self) -> SinkRef<P>
    where
        P: TableProjector,
        Actors: HasTableProjection<P, Index>,
    {
        Actors::table_projection(&self.actors).clone()
    }

    /// Obtain a [`ReadOnlyStateTable<T>`] handle for projected table `T` owned
    /// by a registered [`TableProjector`].
    #[must_use]
    pub fn projected_table<T, Index>(&self) -> ReadOnlyStateTable<T>
    where
        T: StateTableSchema,
        Actors: HasProjectedTable<T, Index>,
    {
        Actors::projected_table(&self.actors)
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors, Store, Identity> PreparedApp<Actors, Store, Identity>
where
    Actors: StartRegistrations,
    Identity: AppIdentity,
{
    /// Obtain the [`SinkRef<P>`] handle for registered table projector `P`, already caught up.
    #[must_use]
    pub fn table_projection<P, Index>(&self) -> SinkRef<P>
    where
        P: TableProjector,
        Actors: HasTableProjection<P, Index>,
    {
        self.inner.table_projection::<P, Index>()
    }

    /// Obtain a [`ReadOnlyStateTable<T>`] handle for projected table `T`, already caught up.
    #[must_use]
    pub fn projected_table<T, Index>(&self) -> ReadOnlyStateTable<T>
    where
        T: StateTableSchema,
        Actors: HasProjectedTable<T, Index>,
    {
        self.inner.projected_table::<T, Index>()
    }
}

impl<Actors: Registrations<Identity>, Store, Identity: ApplicationIdentity>
    StartupContext<'_, Actors, Store, Identity>
{
    /// Obtain the [`SinkRef<P>`] handle of an earlier registered table projector `P`.
    #[must_use]
    pub fn table_projection<P, Index>(&self) -> SinkRef<P>
    where
        P: TableProjector,
        Actors: HasTableProjection<P, Index>,
    {
        Actors::table_projection(self.actors).clone()
    }

    /// Obtain a [`ReadOnlyStateTable<T>`] handle for projected table `T` owned
    /// by an earlier registered [`TableProjector`].
    #[must_use]
    pub fn projected_table<T, Index>(&self) -> ReadOnlyStateTable<T>
    where
        T: StateTableSchema,
        Actors: HasProjectedTable<T, Index>,
    {
        Actors::projected_table(self.actors)
    }
}

/// Application builder extended with one deferred [`App::table_projection_with`]
/// or [`App::table_projection_built`] registration.
pub type DeferredTableProjectionApp<
    P,
    Backend,
    Codec,
    Actors,
    Store,
    Identity,
    Authority = Infallible,
    Mig = NoMigration,
> = DeferredEntryApp<
    HostedTableProjection<P, Backend, Codec, Authority, Mig>,
    Actors,
    Store,
    Identity,
>;

type HostedTableProjOnStore<P, Backend, Codec, Authority, Mig, Actors, Identity> = App<
    (
        HostedTableProjection<P, Backend, Codec, Authority, Mig>,
        Actors,
    ),
    ConfiguredStore<Backend, Codec, Authority, Mig>,
    Identity,
>;

type DeferredTableProjOnStore<P, Backend, Codec, Authority, Mig, Actors, Identity> =
    DeferredTableProjectionApp<
        P,
        Backend,
        Codec,
        Actors,
        ConfiguredStore<Backend, Codec, Authority, Mig>,
        Identity,
        Authority,
        Mig,
    >;

impl<Actors, Backend, Codec, Authority, Mig, Identity>
    App<Actors, ConfiguredStore<Backend, Codec, Authority, Mig>, Identity>
where
    Backend: TableProjectionBackend,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    /// Host an ACID checkpoint + state-table [`TableProjector`] with `O(1)` RAM
    /// watermark custody and exclusive write ownership of `P::Tables`.
    pub fn table_projection<P>(
        self,
        hosting: TableProjectionHosting<P>,
    ) -> HostedTableProjOnStore<P, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        P: TableProjector,
        Codec: TableProjectionCodec<P>,
    {
        App {
            actors: (
                HostedTableProjection::new(&self.store, hosting),
                self.actors,
            ),
            store: self.store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
        }
    }

    /// [`Self::table_projection`], built from a [`StartupContext`] over earlier registrations.
    pub fn table_projection_with<P, Build>(
        self,
        build: Build,
    ) -> DeferredTableProjOnStore<P, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        P: TableProjector,
        Codec: TableProjectionCodec<P>,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Build: FnOnce(
                &StartupContext<
                    '_,
                    <Actors as Registrations<Identity>>::Entries,
                    ConfiguredStore<Backend, Codec, Authority, Mig>,
                    Identity,
                >,
            ) -> TableProjectionHosting<P>
            + Send
            + 'static,
    {
        let store = self.store.clone();
        self.deferred_entry(Box::new(move |older_running, custody, mesh| {
            let context: StartupContext<
                '_,
                <Actors as Registrations<Identity>>::Entries,
                ConfiguredStore<Backend, Codec, Authority, Mig>,
                Identity,
            > = StartupContext {
                actors: older_running,
                custody,
                mesh,
                store: &store,
            };
            HostedTableProjection::new(&store, build(&context))
        }))
    }

    /// [`Self::table_projection`], built by a named [`StartupBuilder`].
    pub fn table_projection_built<P, Builder, Indices>(
        self,
        builder: Builder,
    ) -> DeferredTableProjOnStore<P, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        P: TableProjector,
        Codec: TableProjectionCodec<P>,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Builder: StartupBuilder<
                Actors,
                ConfiguredStore<Backend, Codec, Authority, Mig>,
                Identity,
                Indices,
                Registration = TableProjectionHosting<P>,
            >,
        Indices: 'static,
    {
        let store = self.store.clone();
        self.deferred_entry(Box::new(move |older_running, custody, mesh| {
            let context: StartupContext<
                '_,
                Actors,
                ConfiguredStore<Backend, Codec, Authority, Mig>,
                Identity,
            > = StartupContext {
                actors: older_running,
                custody,
                mesh,
                store: &store,
            };
            HostedTableProjection::new(&store, builder.build(&context))
        }))
    }
}
