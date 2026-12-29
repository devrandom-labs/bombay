//! Disk-backed table projections hosted on an application's store.

use core::any::type_name;
use core::convert::Infallible;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::pin;
use std::sync::Arc;

use mnesis_store::JsonCodec;

use super::follower::{FaultReporting, FollowerEnd, LogFollower, start_follower};
use super::identity::{AppIdentity, ApplicationIdentity};
use super::projection::ProjectionRefusal;
use super::registration::{EntryKey, Registration, StartEntry, StartupError, StartupRefusal};
use super::state_table::{StateTableRefusal, TableOpening};
use super::store_claim::{ClaimedTable, StoreClaim};
use super::store_state::HasStore;
use super::{Custody, OpenApp};
use crate::durable::mnesis_port::FamilyPort;
use crate::durable::projection::worker::{FollowEnd, FollowGoal};
use crate::durable::projection::{CheckpointId, StreamSelection};
use crate::durable::state_table::TableCapacity;
use crate::durable::table_projection::worker::TableProjectionWorker;
use crate::durable::table_projection::{
    DeclaredTableChannel, DeclaredTableSpec, InvalidDeclaredTables, ProjectionLeaseError,
    TableProjectionBackend, TableProjectionCodec, TableProjectionHosting, TableProjectionRef,
    TableProjector, resolve_declared_tables,
};
use crate::durable::{ConfiguredStore, DurableStoreBackend, NoMigration, SharedError};

/// What an application deduplicates by: the [`TableProjector`] `P`.
pub(crate) struct TableProjectionSlotKey<P>(PhantomData<fn() -> P>);

/// One disk-backed table projection, hosted on one store.
pub(crate) struct HostedTableProjection<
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

impl<P, Backend, Codec, Authority, Mig, Identity> Registration<Identity>
    for HostedTableProjection<P, Backend, Codec, Authority, Mig>
where
    P: TableProjector,
    Backend: TableProjectionBackend,
    Codec: TableProjectionCodec<P>,
    Authority: Send + Sync + 'static,
    Mig: 'static,
    Identity: AppIdentity,
{
    type Started = TableProjectionRef<P::Tables>;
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
    fn keys() -> Vec<EntryKey> {
        vec![EntryKey::of::<TableProjectionSlotKey<P>>()]
    }

    fn check(&self) -> Result<(), StartupRefusal> {
        self.selection().map(drop)?;
        self.valid_tables().map(drop)
    }

    fn store_claims(&self) -> Vec<StoreClaim> {
        let Ok(specs) = self.declared_tables.as_ref() else {
            // `check` refuses an invalid table before anything starts.
            return Vec::new();
        };
        let tables = specs
            .iter()
            .map(|spec| ClaimedTable {
                owner: spec.schema_name,
                key: spec.key.clone(),
            })
            .collect();
        vec![StoreClaim::TableProjection {
            projection: type_name::<P>(),
            name: self.hosting.name().clone(),
            checkpoint: self.checkpoint.clone(),
            tables,
        }]
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &mut Identity::Opened,
    ) -> Result<Self::Started, StartupRefusal> {
        let streams = self.selection()?;
        let specs = self.valid_tables()?.to_vec();
        let fault_monitor = Arc::clone(&self.store_family.fault_monitor);
        custody.attach_store_fault_monitor(&fault_monitor);
        let policy = fault_monitor.default_policy();
        let capacity = TableCapacity::callers_only(custody.host().mailbox_capacity);
        let mut channels = Vec::with_capacity(specs.len());
        for spec in specs {
            let served = TableOpening {
                label: spec.schema_name,
                store: self.store_family.store.clone(),
                table: spec.key,
                policy,
                monitor: Arc::clone(&fault_monitor),
                capacity,
            }
            .serve(custody)
            .await?;
            channels.push(DeclaredTableChannel {
                schema_name: spec.schema_name,
                route: served.callers,
            });
        }
        let label = type_name::<P>();
        let name = self.hosting.name().clone();
        let stop = pin!(custody.shutdown_signal().resolved());
        let mut stop = stop;
        let refused = |cause: ProjectionLeaseError| {
            StartupRefusal::Projection(ProjectionRefusal::CatchUp {
                projection: label,
                name: name.clone(),
                error: SharedError::new(cause),
            })
        };
        let lease = self
            .hosting
            .lease(&self.store_family.streams, &self.checkpoint)
            .map_err(refused)?;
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
        if let Some(lease) = lease {
            worker = worker.elected_by(lease);
        }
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
        let faults = FaultReporting {
            policy: fault_monitor.default_policy(),
            monitor: fault_monitor,
        };
        start_follower(label, worker, faults, custody).await?;
        Ok(TableProjectionRef::new(sink_ref, channels))
    }
}

impl<P, Backend, Codec> LogFollower for TableProjectionWorker<P, Backend, Codec>
where
    P: TableProjector,
    Backend: TableProjectionBackend,
    Codec: TableProjectionCodec<P>,
{
    async fn follow_until(mut self, stopped: impl Future<Output = ()> + Send) -> FollowerEnd {
        self.follow(FollowGoal::StopRequest, pin!(stopped))
            .await
            .into()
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
    /// Host an ACID checkpoint + state-table [`TableProjector`] with `O(1)` RAM
    /// watermark custody and exclusive write ownership of `P::Tables`.
    ///
    /// The returned handle reads the projected tables and follows the projection's
    /// progress. It is caught up already.
    ///
    /// # Errors
    /// As [`OpenApp::actor`].
    pub async fn table_projection<P>(
        &mut self,
        hosting: TableProjectionHosting<P>,
    ) -> Result<TableProjectionRef<P::Tables>, StartupError>
    where
        P: TableProjector,
        Backend: TableProjectionBackend,
        Codec: TableProjectionCodec<P>,
    {
        let hosted = HostedTableProjection::new(&self.store.configured, hosting);
        self.start(hosted).await
    }
}
