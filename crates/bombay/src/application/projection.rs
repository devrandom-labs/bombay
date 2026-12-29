//! Projections hosted on an application's store.

use core::any::type_name;
use core::convert::Infallible;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::pin;
use std::sync::Arc;

use mnesis_store::JsonCodec;
use mnesis_store::projection::Projector;

use super::follower::{FaultReporting, FollowerEnd, LogFollower, start_follower};
use super::identity::{AppIdentity, ApplicationIdentity};
use super::registration::{EntryKey, Registration, StartEntry, StartupError, StartupRefusal};
use super::store_claim::StoreClaim;
use super::store_state::HasStore;
use super::{Custody, OpenApp};
use crate::durable::mnesis_port::FamilyPort;
use crate::durable::projection::worker::{
    FollowEnd, FollowGoal, ProjectionSource, ProjectionWorker,
};
use crate::durable::projection::{CheckpointId, StreamSelection};
use crate::durable::{
    ConfiguredStore, DurableStoreBackend, NoMigration, ProjectionBackend, ProjectionCodec,
    ProjectionHosting, ProjectionRef, SharedError,
};
use crate::ports::identity::ProtocolName;
use crate::terminal::ShutdownReport;

/// The key a projection is deduplicated by: its projector type.
pub(crate) struct ProjectionSlotKey<P>(PhantomData<fn() -> P>);

/// One projection, hosted on one store.
pub(crate) struct HostedProjection<
    P,
    Backend,
    Codec = JsonCodec,
    Authority = Infallible,
    Mig = NoMigration,
> where
    P: Projector<State: Clone>,
{
    store_family: Arc<FamilyPort<Backend, Codec, Authority, Mig>>,
    hosting: ProjectionHosting<P>,
    checkpoint: CheckpointId,
}

impl<P, Backend, Codec, Authority, Mig> HostedProjection<P, Backend, Codec, Authority, Mig>
where
    P: Projector<State: Clone>,
{
    fn new(
        store: &ConfiguredStore<Backend, Codec, Authority, Mig>,
        hosting: ProjectionHosting<P>,
    ) -> Self {
        Self {
            checkpoint: hosting.checkpoint_id(&store.family.streams),
            store_family: Arc::clone(&store.family),
            hosting,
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
}

/// Why a projection did not start, before earlier registrations are retired.
pub(crate) enum ProjectionRefusal {
    DuplicateCheckpoint {
        projection: &'static str,
        name: ProtocolName,
    },
    FilterUnsupported {
        projection: &'static str,
        name: ProtocolName,
        reason: &'static str,
    },
    CatchUp {
        projection: &'static str,
        name: ProtocolName,
        error: SharedError,
    },
}

impl ProjectionRefusal {
    pub(super) fn after_retiring(self, started: ShutdownReport) -> StartupError {
        match self {
            Self::DuplicateCheckpoint { projection, name } => StartupError::DuplicateProjection {
                projection,
                name,
                started,
            },
            Self::FilterUnsupported {
                projection,
                name,
                reason,
            } => StartupError::ProjectionFilterUnsupported {
                projection,
                name,
                reason,
                started,
            },
            Self::CatchUp {
                projection,
                name,
                error,
            } => StartupError::Projection {
                projection,
                name,
                error,
                started,
            },
        }
    }
}

impl<P, Backend, Codec, Authority, Mig, Identity> Registration<Identity>
    for HostedProjection<P, Backend, Codec, Authority, Mig>
where
    P: Projector<State: Clone>,
    Backend: ProjectionBackend,
    Codec: ProjectionCodec<P>,
    Authority: Send + Sync + 'static,
    Mig: 'static,
    Identity: AppIdentity,
{
    type Started = ProjectionRef<P>;
}

impl<P, Backend, Codec, Authority, Mig, Identity> StartEntry<Identity>
    for HostedProjection<P, Backend, Codec, Authority, Mig>
where
    P: Projector<State: Clone>,
    Backend: ProjectionBackend,
    Codec: ProjectionCodec<P>,
    Authority: Send + Sync + 'static,
    Mig: 'static,
    Identity: AppIdentity,
{
    fn keys() -> Vec<EntryKey> {
        vec![EntryKey::of::<ProjectionSlotKey<P>>()]
    }

    fn check(&self) -> Result<(), StartupRefusal> {
        self.selection().map(drop)
    }

    fn store_claims(&self) -> Vec<StoreClaim> {
        vec![StoreClaim::Checkpoint {
            projection: type_name::<P>(),
            name: self.hosting.name().clone(),
            checkpoint: self.checkpoint.clone(),
        }]
    }

    /// Fold the whole backlog before any later registration starts, then hand
    /// the live log to a supervised custodian.
    async fn start(
        self,
        custody: &mut Custody,
        _identity: &mut Identity::Opened,
    ) -> Result<Self::Started, StartupRefusal> {
        let streams = self.selection()?;
        let fault_monitor = Arc::clone(&self.store_family.fault_monitor);
        custody.attach_store_fault_monitor(&fault_monitor);
        let projection = type_name::<P>();
        let name = self.hosting.name().clone();
        let source = ProjectionSource::new(
            self.store_family.store.clone(),
            Arc::clone(&self.store_family.codec),
            self.hosting,
            self.checkpoint,
            streams,
        );
        let stop = pin!(custody.shutdown_signal().resolved());
        let mut stop = stop;
        let Some(mut worker) = ProjectionWorker::open(source, stop.as_mut())
            .await
            .map_err(|failure| {
                StartupRefusal::Projection(ProjectionRefusal::CatchUp {
                    projection,
                    name: name.clone(),
                    error: failure.cause,
                })
            })?
        else {
            return Err(StartupRefusal::Stopped { actor: projection });
        };
        match worker.follow(FollowGoal::LiveTail, stop.as_mut()).await {
            Ok(FollowEnd::ReachedLiveTail) => {}
            Ok(FollowEnd::StopRequested) => {
                return Err(StartupRefusal::Stopped { actor: projection });
            }
            Err(failure) => {
                return Err(StartupRefusal::Projection(ProjectionRefusal::CatchUp {
                    projection,
                    name,
                    error: failure.cause,
                }));
            }
        }
        let reader = worker.reader();
        let faults = FaultReporting {
            policy: fault_monitor.default_policy(),
            monitor: fault_monitor,
        };
        start_follower(projection, worker, faults, custody).await?;
        Ok(reader)
    }
}

impl<P, Backend, Codec> LogFollower for ProjectionWorker<P, Backend, Codec>
where
    P: Projector<State: Clone>,
    Backend: ProjectionBackend,
    Codec: ProjectionCodec<P>,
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
    /// Host a checkpointed read model folded from this application's store.
    ///
    /// It returns once the whole backlog is folded and checkpointed, so whatever starts
    /// later reads a caught-up state. The projection then follows new commits until
    /// shutdown, which joins its final checkpoint.
    ///
    /// A projector or codec error after startup stops only the projection: it
    /// publishes [`ProjectionStatus::Failed`](crate::durable::ProjectionStatus::Failed),
    /// records the cause on [`ProjectionRef::failure`], keeps its last
    /// published state, and leaves application shutdown clean. A projector or
    /// codec panic also leaves writes unaffected and records the panic message
    /// on [`ProjectionRef::failure`], while reporting the crash as an internal
    /// failure at shutdown. A store error follows the store's
    /// [`StoreFaultEscalation`](crate::durable::StoreFaultEscalation) and makes shutdown unclean.
    ///
    /// # Errors
    /// As [`OpenApp::actor`].
    pub async fn projection<P>(
        &mut self,
        hosting: ProjectionHosting<P>,
    ) -> Result<ProjectionRef<P>, StartupError>
    where
        P: Projector<State: Clone>,
        Codec: ProjectionCodec<P>,
    {
        let hosted = HostedProjection::new(&self.store.configured, hosting);
        self.start(hosted).await
    }
}
