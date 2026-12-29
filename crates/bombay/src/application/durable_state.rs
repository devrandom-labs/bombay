//! Entities stored whole, hosted on an application's store.

use core::any::type_name;
use core::convert::Infallible;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::pin;
use std::sync::Arc;

use mnesis_store::{JsonCodec, StateTableStore, StreamKey};

use super::custody::FamilyNode;
use super::follower::{FaultReporting, FollowerEnd, LogFollower, start_follower};
use super::identity::{AppIdentity, ApplicationIdentity};
use super::inspect::EntityFamilyKind;
use super::registration::{EntryKey, Registration, StartEntry, StartupError, StartupRefusal};
use super::state_table::{StateTableRefusal, TableOpening};
use super::store_claim::StoreClaim;
use super::store_state::HasStore;
use super::{Custody, OpenApp};
use crate::domain::durable::KeyBudget;
use crate::durable::durable_state::{OpenedDurableState, StateParts, StateSweeper};
use crate::durable::mnesis_port::FamilyPort;
use crate::durable::sharding::{
    ForwardServer, GroupStore, JoinedGroup, LayoutRecord, OfferedFamily, ShardLayout,
    ShardPlacement, ShardTables, ShardWorker, SystemTable, verify_shard_meta,
};
use crate::durable::state_table::{TableCapacity, TableRoute};
use crate::durable::{
    ConfiguredStore, DurableState, DurableStateHosting, DurableStoreBackend, NoMigration,
    ShardLeaseConfig, SharedError, StateEntities, StoreFaultEscalation,
};
use crate::entity::durable::DurableEntity;
use crate::entity::{DirectoryConfig, EntityCapacity, InstalledEntityFamily};
use crate::terminal::RetiredFamily;

/// What an application deduplicates by: the hosted entities of [`DurableState`] `M`.
pub(crate) struct DurableStateSlotKey<M>(PhantomData<fn() -> M>);

/// The entities of one [`DurableState`], hosted on one store.
pub(crate) struct HostedDurableState<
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
    layout: ShardLayout,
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
            layout: store.layout,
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

impl<M, Backend, Codec, Authority, Mig, Identity> Registration<Identity>
    for HostedDurableState<M, Backend, Codec, Authority, Mig>
where
    M: DurableState,
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
    Identity: AppIdentity,
{
    type Started = StateEntities<M>;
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
    fn keys() -> Vec<EntryKey> {
        vec![EntryKey::of::<DurableStateSlotKey<M>>()]
    }

    fn check(&self) -> Result<(), StartupRefusal> {
        self.table_key().map(drop)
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
        _identity: &mut Identity::Opened,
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
        let table = served.callers;
        let parts = match self.hosting.configured_cluster() {
            None => {
                let meta = table.to(SystemTable::ShardMeta.key(&self.store_family.streams));
                StateParts {
                    table,
                    budget,
                    placement: ShardPlacement::Local(self.layout),
                    layout: Some(LayoutRecord::new(meta, self.layout)),
                }
            }
            Some(config) => {
                let group = ShardGroupOpening {
                    label,
                    family: &self.store_family,
                    layout: self.layout,
                    config,
                };
                StateParts {
                    table,
                    budget,
                    placement: group.join(custody).await?,
                    layout: None,
                }
            }
        };
        let OpenedDurableState {
            port,
            sweeper,
            routed,
        } = self.hosting.open(parts).map_err(|error| {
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
        let faults = FaultReporting {
            monitor: Arc::clone(&monitor),
            policy,
        };
        start_follower(label, sweeper, faults, custody).await?;
        let states = StateEntities::new(entities, port, custody.host().allocations.clone());
        if let Some(OfferedFamily { server, offer }) = routed.serve(states.clone()) {
            custody.shard_groups.offer(offer);
            start_follower(label, server, FaultReporting { monitor, policy }, custody).await?;
        }
        Ok(states)
    }
}

/// Takes one hosted family into the shard group it names.
pub(super) struct ShardGroupOpening<'store, Backend, Codec, Authority, Mig> {
    pub(super) label: &'static str,
    pub(super) family: &'store FamilyPort<Backend, Codec, Authority, Mig>,
    pub(super) layout: ShardLayout,
    pub(super) config: &'store ShardLeaseConfig,
}

impl<Backend, Codec, Authority, Mig> ShardGroupOpening<'_, Backend, Codec, Authority, Mig>
where
    Backend: StateTableStore + 'static,
{
    /// Join the group, serving the store's shard tables and starting the group's worker for
    /// the first family that needs them.
    ///
    /// A store whose recorded number of shards is not the configured one is refused.
    pub(super) async fn join(
        self,
        custody: &mut Custody,
    ) -> Result<ShardPlacement, StartupRefusal> {
        let tables = if let Some(tables) = custody.shard_tables.clone() {
            tables
        } else {
            let leases = self.serve(SystemTable::ShardLeases, custody).await?;
            let meta = leases.to(SystemTable::ShardMeta.key(&self.family.streams));
            verify_shard_meta(&meta, self.layout)
                .await
                .map_err(|error| {
                    StartupRefusal::StateTable(StateTableRefusal::ShardMeta {
                        state: self.label,
                        error,
                    })
                })?;
            let tables = ShardTables {
                leases,
                members: self.serve(SystemTable::ClusterMembers, custody).await?,
                assigner: self.serve(SystemTable::ShardAssigner, custody).await?,
            };
            custody.shard_tables = Some(tables.clone());
            tables
        };
        let store = GroupStore {
            tables,
            budget: KeyBudget::new(self.family.store.point_lock_keys()),
        };
        let JoinedGroup { clerk, worker } = custody
            .shard_groups
            .join(self.config, self.layout, store)
            .map_err(|error| {
                StartupRefusal::StateTable(StateTableRefusal::ShardGroup {
                    state: self.label,
                    error,
                })
            })?;
        if let Some(worker) = worker {
            let monitor = &self.family.fault_monitor;
            let faults = || FaultReporting {
                monitor: Arc::clone(monitor),
                policy: monitor.default_policy(),
            };
            #[cfg(feature = "remote")]
            if let Some(transport) = custody.shard_transport.take() {
                start_follower("__bombay_shard_transport", transport, faults(), custody).await?;
            }
            start_follower("__bombay_shard_group", worker, faults(), custody).await?;
        }
        Ok(ShardPlacement::Clustered(clerk))
    }

    async fn serve(
        &self,
        table: SystemTable,
        custody: &mut Custody,
    ) -> Result<TableRoute, StartupRefusal> {
        let monitor = Arc::clone(&self.family.fault_monitor);
        let served = TableOpening {
            label: table.name(),
            store: self.family.store.clone(),
            table: table.key(&self.family.streams),
            policy: monitor.default_policy(),
            monitor,
            capacity: TableCapacity::callers_only(custody.host().mailbox_capacity),
        }
        .serve(custody)
        .await?;
        Ok(served.callers)
    }
}

impl LogFollower for ShardWorker {
    async fn follow_until(self, stopped: impl Future<Output = ()> + Send) -> FollowerEnd {
        self.run(pin!(stopped)).await.into()
    }
}

impl<Family: Clone + Send + Sync + 'static> LogFollower for ForwardServer<Family> {
    async fn follow_until(self, stopped: impl Future<Output = ()> + Send) -> FollowerEnd {
        self.run(pin!(stopped)).await.into()
    }
}

impl LogFollower for StateSweeper {
    async fn follow_until(self, stopped: impl Future<Output = ()> + Send) -> FollowerEnd {
        self.run(pin!(stopped)).await.into()
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens an application's identity and starts what is hosted"
)]
impl<Backend, Codec, Authority, Mig, IdentityState>
    OpenApp<HasStore<ConfiguredStore<Backend, Codec, Authority, Mig>>, IdentityState>
where
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
    IdentityState: ApplicationIdentity,
{
    /// Host the entities of durable state `M` on this application's store.
    ///
    /// Each entity is one row of the state table named [`DurableState::NAME`], which no
    /// other registration may claim. An entity runs its commands one after another and
    /// replaces its row under the revision it last saw. A command can enqueue jobs in the
    /// same write with [`StateEffect::with_job`](crate::durable::StateEffect::with_job).
    ///
    /// # Errors
    /// As [`OpenApp::actor`].
    pub async fn durable_state<M: DurableState>(
        &mut self,
        hosting: DurableStateHosting<M>,
    ) -> Result<StateEntities<M>, StartupError> {
        let hosted = HostedDurableState::new(&self.store.configured, hosting);
        self.start(hosted).await
    }
}
