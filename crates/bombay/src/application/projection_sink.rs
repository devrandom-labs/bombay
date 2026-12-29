//! External projection sinks hosted on an application's store.

use core::any::type_name;
use core::convert::Infallible;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::pin;
use std::sync::Arc;

use mnesis_store::JsonCodec;
use tokio::sync::{oneshot, watch};

use super::follower::{FaultReporting, FollowerEnd, LogFollower, start_follower};
use super::identity::{AppIdentity, ApplicationIdentity};
use super::projection::ProjectionRefusal;
use super::registration::{EntryKey, Registration, StartEntry, StartupError, StartupRefusal};
use super::store_claim::StoreClaim;
use super::store_state::HasStore;
use super::{Custody, OpenApp};
use crate::durable::mnesis_port::FamilyPort;
use crate::durable::projection::worker::{FollowEnd, FollowGoal};
use crate::durable::projection::{CheckpointId, StreamSelection};
use crate::durable::projection_sink::{
    ProjectionSink, ProjectionSinkBackend, ProjectionSinkCodec, ProjectionSinkHosting,
    ProjectionSinkWorker, SinkCatchUp, SinkRef,
};
use crate::durable::{ConfiguredStore, DurableStoreBackend, NoMigration, SharedError};
use crate::ports::identity::ProtocolName;

/// What an application deduplicates by: the [`ProjectionSink`] `S`.
pub(crate) struct ProjectionSinkSlotKey<S>(PhantomData<fn() -> S>);

/// One external projection sink, hosted on one store.
pub(crate) struct HostedProjectionSink<
    S: ProjectionSink,
    Backend,
    Codec = JsonCodec,
    Authority = Infallible,
    Mig = NoMigration,
> {
    store_family: Arc<FamilyPort<Backend, Codec, Authority, Mig>>,
    hosting: ProjectionSinkHosting<S>,
    checkpoint: CheckpointId,
}

impl<S, Backend, Codec, Authority, Mig> HostedProjectionSink<S, Backend, Codec, Authority, Mig>
where
    S: ProjectionSink,
{
    fn new(
        store: &ConfiguredStore<Backend, Codec, Authority, Mig>,
        hosting: ProjectionSinkHosting<S>,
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
                    projection: type_name::<S>(),
                    name: self.hosting.name().clone(),
                    reason: unsupported.reason(),
                })
            })
    }
}

impl<S, Backend, Codec, Authority, Mig, Identity> Registration<Identity>
    for HostedProjectionSink<S, Backend, Codec, Authority, Mig>
where
    S: ProjectionSink,
    Backend: ProjectionSinkBackend,
    Codec: ProjectionSinkCodec<S>,
    Authority: Send + Sync + 'static,
    Mig: 'static,
    Identity: AppIdentity,
{
    type Started = SinkRef<S>;
}

impl<S, Backend, Codec, Authority, Mig, Identity> StartEntry<Identity>
    for HostedProjectionSink<S, Backend, Codec, Authority, Mig>
where
    S: ProjectionSink,
    Backend: ProjectionSinkBackend,
    Codec: ProjectionSinkCodec<S>,
    Authority: Send + Sync + 'static,
    Mig: 'static,
    Identity: AppIdentity,
{
    fn keys() -> Vec<EntryKey> {
        vec![EntryKey::of::<ProjectionSinkSlotKey<S>>()]
    }

    fn check(&self) -> Result<(), StartupRefusal> {
        self.selection().map(drop)
    }

    fn store_claims(&self) -> Vec<StoreClaim> {
        vec![StoreClaim::Checkpoint {
            projection: type_name::<S>(),
            name: self.hosting.name().clone(),
            checkpoint: self.checkpoint.clone(),
        }]
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &mut Identity::Opened,
    ) -> Result<Self::Started, StartupRefusal> {
        let streams = self.selection()?;
        let fault_monitor = Arc::clone(&self.store_family.fault_monitor);
        custody.attach_store_fault_monitor(&fault_monitor);
        let label = type_name::<S>();
        let name = self.hosting.name().clone();
        let stop = pin!(custody.shutdown_signal().resolved());
        let mut stop = stop;
        let Some(mut worker) = ProjectionSinkWorker::open(
            self.store_family.store.clone(),
            Arc::clone(&self.store_family.codec),
            self.hosting,
            self.checkpoint,
            streams,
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
        if S::CATCH_UP == SinkCatchUp::AfterExposure {
            let reader = worker.reader();
            let faults = FaultReporting {
                policy: fault_monitor.default_policy(),
                monitor: fault_monitor,
            };
            let held = custody.held_sinks().hold(label, name, worker);
            start_follower(label, held, faults, custody).await?;
            return Ok(reader);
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
        let reader = worker.reader();
        let faults = FaultReporting {
            policy: fault_monitor.default_policy(),
            monitor: fault_monitor,
        };
        start_follower(label, worker, faults, custody).await?;
        Ok(reader)
    }
}

impl<S, Backend, Codec> LogFollower for ProjectionSinkWorker<S, Backend, Codec>
where
    S: ProjectionSink,
    Backend: ProjectionSinkBackend,
    Codec: ProjectionSinkCodec<S>,
{
    async fn follow_until(mut self, stopped: impl Future<Output = ()> + Send) -> FollowerEnd {
        self.follow(FollowGoal::StopRequest, pin!(stopped))
            .await
            .into()
    }
}

/// Whether the application declared its mesh routes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Routes {
    Undeclared,
    Declared,
}

/// One sink that [`HeldSinks::release`] waits for.
struct HeldSink {
    projection: &'static str,
    name: ProtocolName,
    caught_up: oneshot::Receiver<Result<(), SharedError>>,
}

/// The started sinks that apply nothing until every mesh route is declared.
pub(super) struct HeldSinks {
    routes: watch::Sender<Routes>,
    waiting: Vec<HeldSink>,
}

impl HeldSinks {
    pub(super) fn new() -> Self {
        Self {
            routes: watch::channel(Routes::Undeclared).0,
            waiting: Vec::new(),
        }
    }

    fn hold<Worker>(
        &mut self,
        projection: &'static str,
        name: ProtocolName,
        worker: Worker,
    ) -> SinkAfterExposure<Worker> {
        let (caught_up, waiting) = oneshot::channel();
        self.waiting.push(HeldSink {
            projection,
            name,
            caught_up: waiting,
        });
        SinkAfterExposure {
            worker,
            routes: self.routes.subscribe(),
            caught_up,
        }
    }

    /// Let every held sink follow the log, and wait until each reached its
    /// live tail.
    pub(super) async fn release(&mut self) -> Result<(), StartupRefusal> {
        self.routes.send_replace(Routes::Declared);
        for HeldSink {
            projection,
            name,
            caught_up,
        } in self.waiting.drain(..)
        {
            match caught_up.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    return Err(StartupRefusal::Projection(ProjectionRefusal::CatchUp {
                        projection,
                        name,
                        error,
                    }));
                }
                Err(_ended_before) => return Err(StartupRefusal::Stopped { actor: projection }),
            }
        }
        Ok(())
    }
}

/// A sink that catches up once the application's mesh routes are declared.
struct SinkAfterExposure<Worker> {
    worker: Worker,
    routes: watch::Receiver<Routes>,
    caught_up: oneshot::Sender<Result<(), SharedError>>,
}

impl<S, Backend, Codec> LogFollower for SinkAfterExposure<ProjectionSinkWorker<S, Backend, Codec>>
where
    S: ProjectionSink,
    Backend: ProjectionSinkBackend,
    Codec: ProjectionSinkCodec<S>,
{
    async fn follow_until(self, stopped: impl Future<Output = ()> + Send) -> FollowerEnd {
        let Self {
            mut worker,
            mut routes,
            caught_up,
        } = self;
        let mut stopped = pin!(stopped);
        let declared = tokio::select! {
            biased;
            () = stopped.as_mut() => return FollowerEnd::StopRequested,
            declared = routes.wait_for(|routes| *routes == Routes::Declared) => declared.is_ok(),
        };
        if !declared {
            // The application is gone before it declared a route.
            return FollowerEnd::StopRequested;
        }
        match worker.follow(FollowGoal::LiveTail, stopped.as_mut()).await {
            Ok(FollowEnd::ReachedLiveTail) => {
                let _startup_gone = caught_up.send(Ok(()));
                worker.follow(FollowGoal::StopRequest, stopped).await.into()
            }
            Ok(FollowEnd::StopRequested) => FollowerEnd::StopRequested,
            Err(failure) => {
                let _startup_gone = caught_up.send(Err(failure.cause.clone()));
                Err(failure).into()
            }
        }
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
    /// Host an external at-least-once [`ProjectionSink`] following `$all` with
    /// `O(1)` RAM watermark custody.
    ///
    /// It returns once the sink caught up, unless the sink catches up
    /// [`SinkCatchUp::AfterExposure`]: then [`OpenApp::ready`] waits for it.
    ///
    /// # Errors
    /// As [`OpenApp::actor`].
    pub async fn projection_sink<S>(
        &mut self,
        hosting: ProjectionSinkHosting<S>,
    ) -> Result<SinkRef<S>, StartupError>
    where
        S: ProjectionSink,
        Codec: ProjectionSinkCodec<S>,
    {
        let hosted = HostedProjectionSink::new(&self.store.configured, hosting);
        self.start(hosted).await
    }
}
