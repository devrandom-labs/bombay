//! Operational state tables hosted on an application's store ([`App::state_table`]).

mod custodian;

use core::any::type_name;
use core::convert::Infallible;
use core::fmt;
use core::marker::PhantomData;
use std::sync::Arc;

use behavior::{Here, Inside};
use mnesis_store::table::{CommittedBatch, ScanLimitError, StateTableStore};
use mnesis_store::{JsonCodec, StreamKey};

use super::custody::StoreClaim;
use super::identity::{AppIdentity, ApplicationIdentity};
use super::registration::{
    RegistrationSlot, Registrations, Standalone, StartEntry, StartRegistrations, StartupRefusal,
};
use super::startup_context::{DeferredEntryApp, HostedOn, StartupContext, StoreHosting};
use super::subsystem::{BuiltBy, StartupBuilder};
use super::{App, Custody, PreparedApp, RunningApp, StartupError};
use crate::durable::fault_escalation::needs_fault_withdrawal;
use crate::durable::mnesis_port::FamilyPort;
use crate::durable::state_table::{
    CommitTablesError, InvalidStateTableKey, ReadOnlyStateTable, StateTable, StateTableHosting,
    StateTableSchema, TableCapacity, TableChanges,
};
use crate::durable::{ConfiguredStore, NoMigration, SharedError, StoreFaultEscalation};
use crate::terminal::ShutdownReport;

pub(super) use custodian::{ServedTable, TableOpening};

/// Compile-time lookup key for a hosted [`StateTable`] of schema `T`.
pub struct StateTableSlotKey<T>(PhantomData<fn() -> T>);

/// One operational state table registered on an application by [`App::state_table`].
pub struct HostedStateTable<
    T: StateTableSchema,
    Backend,
    Codec = JsonCodec,
    Authority = Infallible,
    Mig = NoMigration,
> {
    store_family: Arc<FamilyPort<Backend, Codec, Authority, Mig>>,
    hosting: StateTableHosting<T>,
    resolved_key: Result<StreamKey, InvalidStateTableKey>,
}

impl<T, Backend, Codec, Authority, Mig> HostedStateTable<T, Backend, Codec, Authority, Mig>
where
    T: StateTableSchema,
{
    fn new(
        store: &ConfiguredStore<Backend, Codec, Authority, Mig>,
        hosting: StateTableHosting<T>,
    ) -> Self {
        let resolved_key = hosting.resolve_table_key(&store.family.streams);
        Self {
            store_family: Arc::clone(&store.family),
            hosting,
            resolved_key,
        }
    }

    fn policy(&self) -> StoreFaultEscalation {
        self.hosting
            .configured_fault_escalation()
            .unwrap_or_else(|| self.store_family.fault_monitor.default_policy())
    }

    fn valid_key(&self) -> Result<&StreamKey, StartupRefusal> {
        self.resolved_key.as_ref().map_err(|invalid| {
            StartupRefusal::StateTable(StateTableRefusal::InvalidKey {
                schema: type_name::<T>(),
                error: SharedError::new(invalid.clone()),
            })
        })
    }
}

impl<T, Backend, Codec, Authority, Mig> fmt::Debug
    for HostedStateTable<T, Backend, Codec, Authority, Mig>
where
    T: StateTableSchema,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HostedStateTable")
            .field("hosting", &self.hosting)
            .finish_non_exhaustive()
    }
}

pub(crate) enum StateTableRefusal {
    DuplicateTable {
        first: &'static str,
        second: &'static str,
    },
    InvalidKey {
        schema: &'static str,
        error: SharedError,
    },
    SweepPage {
        state: &'static str,
        error: ScanLimitError,
    },
}

impl StateTableRefusal {
    pub(super) fn after_retiring(self, started: ShutdownReport) -> StartupError {
        match self {
            Self::DuplicateTable { first, second } => StartupError::DuplicateStateTable {
                first,
                second,
                started,
            },
            Self::InvalidKey { schema, error } => StartupError::InvalidStateTable {
                schema,
                error,
                started,
            },
            Self::SweepPage { state, error } => StartupError::DurableStateSweep {
                state,
                error,
                started,
            },
        }
    }
}

impl<T, Backend, Codec, Authority, Mig> RegistrationSlot
    for HostedStateTable<T, Backend, Codec, Authority, Mig>
where
    T: StateTableSchema,
    Backend: StateTableStore + 'static,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    type Key = StateTableSlotKey<T>;
    type Started = StateTable<T>;
    type Start = Standalone;
}

impl<T, Backend, Codec, Authority, Mig, Identity> StartEntry<Identity>
    for HostedStateTable<T, Backend, Codec, Authority, Mig>
where
    T: StateTableSchema,
    Backend: StateTableStore + 'static,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
    Identity: AppIdentity,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        self.valid_key().map(drop)
    }

    fn needs_fault_withdrawal(&self) -> bool {
        needs_fault_withdrawal(self.policy())
    }

    fn store_claims(&self) -> Vec<StoreClaim> {
        self.resolved_key
            .as_ref()
            .map(|key| StoreClaim::StateTable {
                schema: type_name::<T>(),
                key: key.clone(),
            })
            .into_iter()
            .collect()
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &Identity::Running,
    ) -> Result<Self::Started, StartupRefusal> {
        let table = self.valid_key()?.clone();
        let monitor = Arc::clone(&self.store_family.fault_monitor);
        custody.attach_store_fault_monitor(&monitor);
        let in_flight = self
            .hosting
            .configured_in_flight()
            .unwrap_or(custody.host().mailbox_capacity);
        let served = TableOpening {
            label: type_name::<T>(),
            store: self.store_family.store.clone(),
            table,
            policy: self.policy(),
            monitor,
            capacity: TableCapacity::callers_only(in_flight),
        }
        .serve(custody)
        .await?;
        Ok(StateTable::new(served.callers))
    }
}

/// Registrations that host operational state table `T` at position `Index`.
#[diagnostic::on_unimplemented(
    message = "state table `{T}` was not registered on this `App`",
    label = "`{T}` is not among these registrations",
    note = "register it with `App::new().store(store).state_table(StateTableHosting::<T>::new())` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads a started state table out of the registration list"
)]
pub trait HasStateTable<T: StateTableSchema, Index>: SelectStateTable<T, Index> {}

impl<T: StateTableSchema, Index, Actors: SelectStateTable<T, Index>> HasStateTable<T, Index>
    for Actors
{
}

#[diagnostic::on_unimplemented(
    message = "state table `{T}` was not registered on this `App`",
    label = "`{T}` is not among these registrations",
    note = "register it with `App::new().store(store).state_table(StateTableHosting::<T>::new())` before `start`"
)]
pub(crate) trait SelectStateTable<T: StateTableSchema, Index>: StartRegistrations {
    fn state_table(running: &Self::Running) -> &StateTable<T>;
}

impl<T, Slot, Older> SelectStateTable<T, Here> for (Slot, Older)
where
    T: StateTableSchema,
    Slot: RegistrationSlot<Key = StateTableSlotKey<T>, Started = StateTable<T>>,
    Older: StartRegistrations,
{
    fn state_table(running: &Self::Running) -> &StateTable<T> {
        &running.0
    }
}

impl<T, Index, Slot, Older> SelectStateTable<T, Inside<Index>> for (Slot, Older)
where
    T: StateTableSchema,
    Slot: RegistrationSlot,
    Older: SelectStateTable<T, Index>,
{
    fn state_table(running: &Self::Running) -> &StateTable<T> {
        Older::state_table(&running.1)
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
    /// Obtain the [`StateTable<T>`] handle for registered state table `T`.
    #[must_use]
    pub fn state_table<T, Index>(&self) -> StateTable<T>
    where
        T: StateTableSchema,
        Actors: HasStateTable<T, Index>,
    {
        Actors::state_table(&self.actors).clone()
    }

    /// Obtain a [`ReadOnlyStateTable<T>`] handle for registered state table `T`.
    #[must_use]
    pub fn state_table_read_only<T, Index>(&self) -> ReadOnlyStateTable<T>
    where
        T: StateTableSchema,
        Actors: HasStateTable<T, Index>,
    {
        self.state_table::<T, Index>().read_only()
    }

    /// Commit `changes` to several state tables of this application's store in
    /// one atomic write: every batch applies or none does. The answers come in
    /// the order the batches were added.
    ///
    /// The strictest fault policy among the tables governs the commit.
    ///
    /// # Errors
    /// Returns [`CommitTablesError::Uncertain`] when the write may have
    /// happened. Every other error proves that no table changed.
    pub async fn commit_tables(
        &self,
        changes: TableChanges,
    ) -> Result<Vec<CommittedBatch>, CommitTablesError> {
        changes.commit().await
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
    /// Obtain the [`StateTable<T>`] handle for registered state table `T`.
    #[must_use]
    pub fn state_table<T, Index>(&self) -> StateTable<T>
    where
        T: StateTableSchema,
        Actors: HasStateTable<T, Index>,
    {
        self.inner.state_table::<T, Index>()
    }

    /// Obtain a [`ReadOnlyStateTable<T>`] handle for registered state table `T`.
    #[must_use]
    pub fn state_table_read_only<T, Index>(&self) -> ReadOnlyStateTable<T>
    where
        T: StateTableSchema,
        Actors: HasStateTable<T, Index>,
    {
        self.inner.state_table_read_only::<T, Index>()
    }

    /// Commit `changes` to several state tables of this application's store in
    /// one atomic write: every batch applies or none does. The answers come in
    /// the order the batches were added.
    ///
    /// The strictest fault policy among the tables governs the commit.
    ///
    /// # Errors
    /// Returns [`CommitTablesError::Uncertain`] when the write may have
    /// happened. Every other error proves that no table changed.
    pub async fn commit_tables(
        &self,
        changes: TableChanges,
    ) -> Result<Vec<CommittedBatch>, CommitTablesError> {
        changes.commit().await
    }
}

impl<Actors: Registrations<Identity>, Store, Identity: ApplicationIdentity>
    StartupContext<'_, Actors, Store, Identity>
{
    /// Obtain the [`StateTable<T>`] handle of an earlier registered state table `T`.
    #[must_use]
    pub fn state_table<T, Index>(&self) -> StateTable<T>
    where
        T: StateTableSchema,
        Actors: HasStateTable<T, Index>,
    {
        Actors::state_table(self.actors).clone()
    }

    /// Obtain a [`ReadOnlyStateTable<T>`] handle of an earlier registered state table `T`.
    #[must_use]
    pub fn state_table_read_only<T, Index>(&self) -> ReadOnlyStateTable<T>
    where
        T: StateTableSchema,
        Actors: HasStateTable<T, Index>,
    {
        self.state_table::<T, Index>().read_only()
    }

    /// Commit `changes` to several state tables of this application's store in
    /// one atomic write: every batch applies or none does. The answers come in
    /// the order the batches were added.
    ///
    /// The strictest fault policy among the tables governs the commit.
    ///
    /// # Errors
    /// Returns [`CommitTablesError::Uncertain`] when the write may have
    /// happened. Every other error proves that no table changed.
    pub async fn commit_tables(
        &self,
        changes: TableChanges,
    ) -> Result<Vec<CommittedBatch>, CommitTablesError> {
        changes.commit().await
    }
}

impl<T, Backend, Codec, Authority, Mig>
    HostedOn<ConfiguredStore<Backend, Codec, Authority, Mig>, StateTableHosting<T>>
    for HostedStateTable<T, Backend, Codec, Authority, Mig>
where
    T: StateTableSchema,
{
    fn hosted(
        store: &ConfiguredStore<Backend, Codec, Authority, Mig>,
        hosting: StateTableHosting<T>,
    ) -> Self {
        Self::new(store, hosting)
    }
}

/// Application builder extended with one deferred [`App::state_table_with`] or
/// [`App::state_table_built`] registration.
pub type DeferredStateTableApp<
    Build,
    T,
    Backend,
    Codec,
    Actors,
    Store,
    Identity,
    Authority = Infallible,
    Mig = NoMigration,
> = DeferredEntryApp<
    Build,
    StoreHosting,
    HostedStateTable<T, Backend, Codec, Authority, Mig>,
    Actors,
    Store,
    Identity,
>;

type HostedTableOnStore<T, Backend, Codec, Authority, Mig, Actors, Identity> = App<
    (HostedStateTable<T, Backend, Codec, Authority, Mig>, Actors),
    ConfiguredStore<Backend, Codec, Authority, Mig>,
    Identity,
>;

type DeferredTableOnStore<Build, T, Backend, Codec, Authority, Mig, Actors, Identity> =
    DeferredStateTableApp<
        Build,
        T,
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
    Backend: StateTableStore + 'static,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    /// Host operational state table `T` on this application's store.
    pub fn state_table<T>(
        self,
        hosting: StateTableHosting<T>,
    ) -> HostedTableOnStore<T, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        T: StateTableSchema,
    {
        App {
            actors: (HostedStateTable::new(&self.store, hosting), self.actors),
            store: self.store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
            shutdown_budget: self.shutdown_budget,
        }
    }

    /// [`Self::state_table`], built from a [`StartupContext`] over earlier registrations.
    pub fn state_table_with<T, Build>(
        self,
        build: Build,
    ) -> DeferredTableOnStore<Build, T, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        T: StateTableSchema,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Build: FnOnce(
                &StartupContext<
                    '_,
                    <Actors as Registrations<Identity>>::Entries,
                    ConfiguredStore<Backend, Codec, Authority, Mig>,
                    Identity,
                >,
            ) -> StateTableHosting<T>
            + Send
            + 'static,
    {
        self.deferred_entry(build)
    }

    /// [`Self::state_table`], built by a named [`StartupBuilder`].
    pub fn state_table_built<T, Builder, Indices>(
        self,
        builder: Builder,
    ) -> DeferredTableOnStore<
        BuiltBy<Builder, Indices>,
        T,
        Backend,
        Codec,
        Authority,
        Mig,
        Actors,
        Identity,
    >
    where
        T: StateTableSchema,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Builder: StartupBuilder<
                Actors,
                ConfiguredStore<Backend, Codec, Authority, Mig>,
                Identity,
                Indices,
                Registration = StateTableHosting<T>,
            >,
        Indices: 'static,
    {
        self.deferred_entry(BuiltBy::new(builder))
    }
}
