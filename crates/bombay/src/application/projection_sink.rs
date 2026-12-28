//! External projection sinks hosted on an application's store ([`App::projection_sink`]).

use core::any::type_name;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::pin;
use std::sync::Arc;

use behavior::{Here, Inside};
use mnesis_store::JsonCodec;
use tokio::sync::{oneshot, watch};

use super::custody::StoreClaim;
use super::follower::{FaultReporting, FollowerEnd, LogFollower, start_follower};
use super::identity::{AppIdentity, ApplicationIdentity};
use super::projection::ProjectionRefusal;
use super::registration::{
    RegistrationSlot, Registrations, Standalone, StartEntry, StartRegistrations, StartupRefusal,
};
use super::startup_context::{DeferredEntryApp, HostedOn, StartupContext, StoreHosting};
use super::subsystem::{BuiltBy, StartupBuilder};
use super::{App, Custody, PreparedApp, RunningApp};
use crate::durable::fault_escalation::needs_fault_withdrawal;
use crate::durable::mnesis_port::FamilyPort;
use crate::durable::projection::worker::{FollowEnd, FollowGoal};
use crate::durable::projection::{CheckpointId, StreamSelection};
use crate::durable::projection_sink::{
    ProjectionSink, ProjectionSinkBackend, ProjectionSinkCodec, ProjectionSinkHosting,
    ProjectionSinkWorker, SinkCatchUp, SinkRef,
};
use crate::durable::{ConfiguredStore, NoMigration, SharedError};
use crate::ports::identity::ProtocolName;

/// Compile-time lookup key for a hosted [`ProjectionSink`] `S`.
pub struct ProjectionSinkSlotKey<S>(PhantomData<fn() -> S>);

/// One external projection sink registered by [`App::projection_sink`].
pub struct HostedProjectionSink<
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

impl<S, Backend, Codec, Authority, Mig> fmt::Debug
    for HostedProjectionSink<S, Backend, Codec, Authority, Mig>
where
    S: ProjectionSink,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HostedProjectionSink")
            .field("hosting", &self.hosting)
            .finish_non_exhaustive()
    }
}

impl<S, Backend, Codec, Authority, Mig> RegistrationSlot
    for HostedProjectionSink<S, Backend, Codec, Authority, Mig>
where
    S: ProjectionSink,
    Backend: ProjectionSinkBackend,
    Codec: ProjectionSinkCodec<S>,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    type Key = ProjectionSinkSlotKey<S>;
    type Started = SinkRef<S>;
    type Start = Standalone;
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
    fn check(&self) -> Result<(), StartupRefusal> {
        self.selection().map(drop)
    }

    fn needs_fault_withdrawal(&self) -> bool {
        needs_fault_withdrawal(self.store_family.fault_monitor.default_policy())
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
        _identity: &Identity::Running,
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

/// Registrations that host external projection sink `S` at position `Index`.
#[diagnostic::on_unimplemented(
    message = "projection sink `{S}` was not registered on this `App`",
    label = "`{S}` is not among these registrations",
    note = "register it with `App::new().store(store).projection_sink(...)` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads a started projection sink out of the registration list"
)]
pub trait HasProjectionSink<S: ProjectionSink, Index>: SelectProjectionSink<S, Index> {}

impl<S: ProjectionSink, Index, Actors: SelectProjectionSink<S, Index>> HasProjectionSink<S, Index>
    for Actors
{
}

#[diagnostic::on_unimplemented(
    message = "projection sink `{S}` was not registered on this `App`",
    label = "`{S}` is not among these registrations",
    note = "register it with `App::new().store(store).projection_sink(...)` before `start`"
)]
pub(crate) trait SelectProjectionSink<S: ProjectionSink, Index>: StartRegistrations {
    fn projection_sink(running: &Self::Running) -> &SinkRef<S>;
}

impl<S, Slot, Older> SelectProjectionSink<S, Here> for (Slot, Older)
where
    S: ProjectionSink,
    Slot: RegistrationSlot<Key = ProjectionSinkSlotKey<S>, Started = SinkRef<S>>,
    Older: StartRegistrations,
{
    fn projection_sink(running: &Self::Running) -> &SinkRef<S> {
        &running.0
    }
}

impl<S, Index, Slot, Older> SelectProjectionSink<S, Inside<Index>> for (Slot, Older)
where
    S: ProjectionSink,
    Slot: RegistrationSlot,
    Older: SelectProjectionSink<S, Index>,
{
    fn projection_sink(running: &Self::Running) -> &SinkRef<S> {
        Older::projection_sink(&running.1)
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
    /// Obtain the [`SinkRef<S>`] handle for registered projection sink `S`.
    #[must_use]
    pub fn projection_sink<S, Index>(&self) -> SinkRef<S>
    where
        S: ProjectionSink,
        Actors: HasProjectionSink<S, Index>,
    {
        Actors::projection_sink(&self.actors).clone()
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
    /// Obtain the [`SinkRef<S>`] handle for registered projection sink `S`, already caught up
    /// unless it catches up [`SinkCatchUp::AfterExposure`].
    #[must_use]
    pub fn projection_sink<S, Index>(&self) -> SinkRef<S>
    where
        S: ProjectionSink,
        Actors: HasProjectionSink<S, Index>,
    {
        self.inner.projection_sink::<S, Index>()
    }
}

impl<Actors: Registrations<Identity>, Store, Identity: ApplicationIdentity>
    StartupContext<'_, Actors, Store, Identity>
{
    /// Obtain the [`SinkRef<S>`] handle of an earlier registered projection sink `S`.
    #[must_use]
    pub fn projection_sink<S, Index>(&self) -> SinkRef<S>
    where
        S: ProjectionSink,
        Actors: HasProjectionSink<S, Index>,
    {
        Actors::projection_sink(self.actors).clone()
    }
}

impl<S, Backend, Codec, Authority, Mig>
    HostedOn<ConfiguredStore<Backend, Codec, Authority, Mig>, ProjectionSinkHosting<S>>
    for HostedProjectionSink<S, Backend, Codec, Authority, Mig>
where
    S: ProjectionSink,
{
    fn hosted(
        store: &ConfiguredStore<Backend, Codec, Authority, Mig>,
        hosting: ProjectionSinkHosting<S>,
    ) -> Self {
        Self::new(store, hosting)
    }
}

/// Application builder extended with one deferred [`App::projection_sink_with`]
/// or [`App::projection_sink_built`] registration.
pub type DeferredProjectionSinkApp<
    Build,
    S,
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
    HostedProjectionSink<S, Backend, Codec, Authority, Mig>,
    Actors,
    Store,
    Identity,
>;

type HostedSinkOnStore<S, Backend, Codec, Authority, Mig, Actors, Identity> = App<
    (
        HostedProjectionSink<S, Backend, Codec, Authority, Mig>,
        Actors,
    ),
    ConfiguredStore<Backend, Codec, Authority, Mig>,
    Identity,
>;

type DeferredSinkOnStore<Build, S, Backend, Codec, Authority, Mig, Actors, Identity> =
    DeferredProjectionSinkApp<
        Build,
        S,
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
    Backend: ProjectionSinkBackend,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    /// Host an external at-least-once [`ProjectionSink`] following `$all` with
    /// `O(1)` RAM watermark custody.
    pub fn projection_sink<S>(
        self,
        hosting: ProjectionSinkHosting<S>,
    ) -> HostedSinkOnStore<S, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        S: ProjectionSink,
        Codec: ProjectionSinkCodec<S>,
    {
        App {
            actors: (HostedProjectionSink::new(&self.store, hosting), self.actors),
            store: self.store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
            shutdown_budget: self.shutdown_budget,
        }
    }

    /// [`Self::projection_sink`], built from a [`StartupContext`] over earlier registrations.
    pub fn projection_sink_with<S, Build>(
        self,
        build: Build,
    ) -> DeferredSinkOnStore<Build, S, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        S: ProjectionSink,
        Codec: ProjectionSinkCodec<S>,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Build: FnOnce(
                &StartupContext<
                    '_,
                    <Actors as Registrations<Identity>>::Entries,
                    ConfiguredStore<Backend, Codec, Authority, Mig>,
                    Identity,
                >,
            ) -> ProjectionSinkHosting<S>
            + Send
            + 'static,
    {
        self.deferred_entry(build)
    }

    /// [`Self::projection_sink`], built by a named [`StartupBuilder`].
    pub fn projection_sink_built<S, Builder, Indices>(
        self,
        builder: Builder,
    ) -> DeferredSinkOnStore<
        BuiltBy<Builder, Indices>,
        S,
        Backend,
        Codec,
        Authority,
        Mig,
        Actors,
        Identity,
    >
    where
        S: ProjectionSink,
        Codec: ProjectionSinkCodec<S>,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Builder: StartupBuilder<
                Actors,
                ConfiguredStore<Backend, Codec, Authority, Mig>,
                Identity,
                Indices,
                Registration = ProjectionSinkHosting<S>,
            >,
        Indices: 'static,
    {
        self.deferred_entry(BuiltBy::new(builder))
    }
}
