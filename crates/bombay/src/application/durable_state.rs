//! Entities stored whole, hosted on an application's store ([`App::durable_state`]).

use core::any::type_name;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::pin;
use std::sync::Arc;

use behavior::{Here, Inside};
use mnesis_store::{JsonCodec, StateTableStore, StreamKey};

use super::custody::{FamilyNode, StoreClaim};
use super::follower::{FaultReporting, FollowerEnd, LogFollower, start_follower};
use super::identity::{AppIdentity, ApplicationIdentity};
use super::inspect::EntityFamilyKind;
use super::registration::{
    RegistrationSlot, Registrations, Standalone, StartEntry, StartRegistrations, StartupRefusal,
};
use super::startup_context::{DeferredEntryApp, HostedOn, StartupContext, StoreHosting};
use super::state_table::{StateTableRefusal, TableOpening};
use super::subsystem::{BuiltBy, StartupBuilder};
use super::{App, Custody, PreparedApp, RunningApp};
use crate::domain::durable::KeyBudget;
use crate::durable::durable_state::{OpenedDurableState, StateSweeper};
use crate::durable::fault_escalation::needs_fault_withdrawal;
use crate::durable::mnesis_port::FamilyPort;
use crate::durable::state_table::TableCapacity;
use crate::durable::{
    ConfiguredStore, DurableState, DurableStateHosting, DurableStoreBackend, NoMigration,
    SharedError, StateEntities, StoreFaultEscalation,
};
use crate::entity::durable::DurableEntity;
use crate::entity::{DirectoryConfig, EntityCapacity, InstalledEntityFamily};
use crate::terminal::RetiredFamily;

/// Compile-time lookup key for the hosted entities of [`DurableState`] `M`.
pub struct DurableStateSlotKey<M>(PhantomData<fn() -> M>);

/// The entities of one [`DurableState`], registered by [`App::durable_state`].
pub struct HostedDurableState<
    M: DurableState,
    Backend,
    Codec = JsonCodec,
    Authority = Infallible,
    Mig = NoMigration,
> {
    store_family: Arc<FamilyPort<Backend, Codec, Authority, Mig>>,
    hosting: DurableStateHosting<M>,
    directory: DirectoryConfig,
    capacity: EntityCapacity,
}

impl<M, Backend, Codec, Authority, Mig> HostedDurableState<M, Backend, Codec, Authority, Mig>
where
    M: DurableState,
{
    fn new(
        store: &ConfiguredStore<Backend, Codec, Authority, Mig>,
        hosting: DurableStateHosting<M>,
    ) -> Self {
        Self {
            store_family: Arc::clone(&store.family),
            directory: store.directory,
            capacity: hosting.configured_capacity().unwrap_or(store.capacity),
            hosting,
        }
    }

    fn policy(&self) -> StoreFaultEscalation {
        self.hosting
            .configured_fault_escalation()
            .unwrap_or_else(|| self.store_family.fault_monitor.default_policy())
    }

    fn table_key(&self) -> Result<StreamKey, StartupRefusal> {
        self.hosting
            .table_key(&self.store_family.streams)
            .map_err(|invalid| {
                StartupRefusal::StateTable(StateTableRefusal::InvalidKey {
                    schema: type_name::<M>(),
                    error: SharedError::new(invalid),
                })
            })
    }
}

impl<M, Backend, Codec, Authority, Mig> fmt::Debug
    for HostedDurableState<M, Backend, Codec, Authority, Mig>
where
    M: DurableState,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HostedDurableState")
            .field("hosting", &self.hosting)
            .finish_non_exhaustive()
    }
}

impl<M, Backend, Codec, Authority, Mig> RegistrationSlot
    for HostedDurableState<M, Backend, Codec, Authority, Mig>
where
    M: DurableState,
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    type Key = DurableStateSlotKey<M>;
    type Started = StateEntities<M>;
    type Start = Standalone;
}

impl<M, Backend, Codec, Authority, Mig, Identity> StartEntry<Identity>
    for HostedDurableState<M, Backend, Codec, Authority, Mig>
where
    M: DurableState,
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
    Identity: AppIdentity,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        self.table_key().map(drop)
    }

    fn needs_fault_withdrawal(&self) -> bool {
        needs_fault_withdrawal(self.policy())
    }

    fn store_claims(&self) -> Vec<StoreClaim> {
        // `check` refuses an invalid key before anything starts.
        self.table_key()
            .map(|key| StoreClaim::StateTable {
                schema: type_name::<M>(),
                key,
            })
            .into_iter()
            .collect()
    }

    /// Serve the family's table, host its entities over it and sweep its expired rows
    /// under a supervised custodian.
    async fn start(
        self,
        custody: &mut Custody,
        _identity: &Identity::Running,
    ) -> Result<Self::Started, StartupRefusal> {
        let label = type_name::<M>();
        let table = self.table_key()?;
        let policy = self.policy();
        let monitor = Arc::clone(&self.store_family.fault_monitor);
        custody.attach_store_fault_monitor(&monitor);
        let in_flight = self
            .hosting
            .configured_in_flight()
            .unwrap_or(custody.host().mailbox_capacity);
        let served = TableOpening {
            label,
            store: self.store_family.store.clone(),
            table,
            policy,
            monitor: Arc::clone(&monitor),
            capacity: TableCapacity::callers_only(in_flight),
        }
        .serve(custody)
        .await?;
        let idle_after = self.hosting.configured_idle_passivation();
        let budget = KeyBudget::new(self.store_family.store.point_lock_keys());
        let OpenedDurableState { port, sweeper } =
            self.hosting.open(served.callers, budget).map_err(|error| {
                StartupRefusal::StateTable(StateTableRefusal::SweepPage {
                    state: label,
                    error,
                })
            })?;

        let installed = InstalledEntityFamily::install(
            DurableEntity::new(port.clone()).with_idle_passivate_after(idle_after),
            self.directory,
            self.capacity,
            Arc::clone(&custody.host().spaces),
            custody.entities(),
        );
        let entities = installed.entities();
        custody.retire_family(
            FamilyNode {
                name: label,
                kind: EntityFamilyKind::DurableState,
                metrics: entities.metric_state(),
            },
            Box::new(move |deadline| {
                Box::pin(async move {
                    RetiredFamily::new::<M, M::Id>(label, installed.retire(deadline).await)
                })
            }),
        );
        start_follower(label, sweeper, FaultReporting { monitor, policy }, custody).await?;
        Ok(StateEntities::new(
            entities,
            port,
            custody.host().allocations.clone(),
        ))
    }
}

impl LogFollower for StateSweeper {
    async fn follow_until(self, stopped: impl Future<Output = ()> + Send) -> FollowerEnd {
        self.run(pin!(stopped)).await.into()
    }
}

/// Registrations that host the entities of durable state `M` at position `Index`.
#[diagnostic::on_unimplemented(
    message = "durable state `{M}` was not registered on this `App`",
    label = "`{M}` is not among these registrations",
    note = "register it with `App::new().store(store).durable_state(DurableStateHosting::<M>::new())` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads a started durable state out of the registration list"
)]
pub trait HasDurableState<M: DurableState, Index>: SelectDurableState<M, Index> {}

impl<M: DurableState, Index, Actors: SelectDurableState<M, Index>> HasDurableState<M, Index>
    for Actors
{
}

#[diagnostic::on_unimplemented(
    message = "durable state `{M}` was not registered on this `App`",
    label = "`{M}` is not among these registrations",
    note = "register it with `App::new().store(store).durable_state(DurableStateHosting::<M>::new())` before `start`"
)]
pub(crate) trait SelectDurableState<M: DurableState, Index>: StartRegistrations {
    fn durable_states(running: &Self::Running) -> &StateEntities<M>;
}

impl<M, Slot, Older> SelectDurableState<M, Here> for (Slot, Older)
where
    M: DurableState,
    Slot: RegistrationSlot<Key = DurableStateSlotKey<M>, Started = StateEntities<M>>,
    Older: StartRegistrations,
{
    fn durable_states(running: &Self::Running) -> &StateEntities<M> {
        &running.0
    }
}

impl<M, Index, Slot, Older> SelectDurableState<M, Inside<Index>> for (Slot, Older)
where
    M: DurableState,
    Slot: RegistrationSlot,
    Older: SelectDurableState<M, Index>,
{
    fn durable_states(running: &Self::Running) -> &StateEntities<M> {
        Older::durable_states(&running.1)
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
    /// Obtain the [`StateEntities<M>`] handle for registered durable state `M`.
    #[must_use]
    pub fn durable_states<M, Index>(&self) -> StateEntities<M>
    where
        M: DurableState,
        Actors: HasDurableState<M, Index>,
    {
        Actors::durable_states(&self.actors).clone()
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
    /// Obtain the [`StateEntities<M>`] handle for registered durable state `M`.
    #[must_use]
    pub fn durable_states<M, Index>(&self) -> StateEntities<M>
    where
        M: DurableState,
        Actors: HasDurableState<M, Index>,
    {
        self.inner.durable_states::<M, Index>()
    }
}

impl<Actors: Registrations<Identity>, Store, Identity: ApplicationIdentity>
    StartupContext<'_, Actors, Store, Identity>
{
    /// Obtain the [`StateEntities<M>`] handle of an earlier registered durable state `M`.
    #[must_use]
    pub fn durable_states<M, Index>(&self) -> StateEntities<M>
    where
        M: DurableState,
        Actors: HasDurableState<M, Index>,
    {
        Actors::durable_states(self.actors).clone()
    }
}

impl<M, Backend, Codec, Authority, Mig>
    HostedOn<ConfiguredStore<Backend, Codec, Authority, Mig>, DurableStateHosting<M>>
    for HostedDurableState<M, Backend, Codec, Authority, Mig>
where
    M: DurableState,
{
    fn hosted(
        store: &ConfiguredStore<Backend, Codec, Authority, Mig>,
        hosting: DurableStateHosting<M>,
    ) -> Self {
        Self::new(store, hosting)
    }
}

/// Application builder extended with one deferred [`App::durable_state_with`] or
/// [`App::durable_state_built`] registration.
pub type DeferredDurableStateApp<
    Build,
    M,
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
    HostedDurableState<M, Backend, Codec, Authority, Mig>,
    Actors,
    Store,
    Identity,
>;

type HostedStateOnStore<M, Backend, Codec, Authority, Mig, Actors, Identity> = App<
    (
        HostedDurableState<M, Backend, Codec, Authority, Mig>,
        Actors,
    ),
    ConfiguredStore<Backend, Codec, Authority, Mig>,
    Identity,
>;

type DeferredStateOnStore<Build, M, Backend, Codec, Authority, Mig, Actors, Identity> =
    DeferredDurableStateApp<
        Build,
        M,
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
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    /// Host the entities of durable state `M` on this application's store.
    ///
    /// Each entity is one row of the state table named [`DurableState::NAME`], which no
    /// other registration may claim. An entity runs its commands one after another and
    /// replaces its row under the revision it last saw. A command can enqueue jobs in the
    /// same write with [`StateEffect::with_job`](crate::durable::StateEffect::with_job).
    pub fn durable_state<M>(
        self,
        hosting: DurableStateHosting<M>,
    ) -> HostedStateOnStore<M, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        M: DurableState,
    {
        App {
            actors: (HostedDurableState::new(&self.store, hosting), self.actors),
            store: self.store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
            shutdown_budget: self.shutdown_budget,
        }
    }

    /// [`Self::durable_state`], built from a [`StartupContext`] over earlier registrations.
    pub fn durable_state_with<M, Build>(
        self,
        build: Build,
    ) -> DeferredStateOnStore<Build, M, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        M: DurableState,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Build: FnOnce(
                &StartupContext<
                    '_,
                    <Actors as Registrations<Identity>>::Entries,
                    ConfiguredStore<Backend, Codec, Authority, Mig>,
                    Identity,
                >,
            ) -> DurableStateHosting<M>
            + Send
            + 'static,
    {
        self.deferred_entry(build)
    }

    /// [`Self::durable_state`], built by a named [`StartupBuilder`].
    pub fn durable_state_built<M, Builder, Indices>(
        self,
        builder: Builder,
    ) -> DeferredStateOnStore<
        BuiltBy<Builder, Indices>,
        M,
        Backend,
        Codec,
        Authority,
        Mig,
        Actors,
        Identity,
    >
    where
        M: DurableState,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Builder: StartupBuilder<
                Actors,
                ConfiguredStore<Backend, Codec, Authority, Mig>,
                Identity,
                Indices,
                Registration = DurableStateHosting<M>,
            >,
        Indices: 'static,
    {
        self.deferred_entry(BuiltBy::new(builder))
    }
}
