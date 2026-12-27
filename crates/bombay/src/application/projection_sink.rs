//! External projection sinks hosted on an application's store ([`App::projection_sink`]).

use core::any::type_name;
use core::convert::Infallible;
use core::fmt;
use core::marker::PhantomData;
use core::pin::pin;
use std::sync::Arc;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EventLayer, Here,
    InitializationTurn, Inside, InterpreterRequests, MessageProtocol, Never, NoBirths, User,
};
use behavior_actors::ShutdownRequested;
use communication::ControlSender;
use mnesis_store::JsonCodec;
use tokio::sync::watch;

use super::custody::StoreClaim;
use super::durable_drivers::wait_stopped;
use super::identity::{AppIdentity, ApplicationIdentity};
use super::projection::ProjectionRefusal;
use super::registration::{
    RegistrationSlot, Registrations, Standalone, StartEntry, StartRegistrations, StartupRefusal,
};
use super::root::start_root;
use super::startup_context::{DeferredEntryApp, StartupContext};
use super::subsystem::StartupBuilder;
use super::{App, Custody, PreparedApp, RunningApp};
use crate::address::MailAddr;
use crate::capabilities::interpreters::{CustodyRunnable, CustodyTask};
use crate::durable::fault_escalation::StoreFaultMonitor;
use crate::durable::mnesis_port::FamilyPort;
use crate::durable::projection::worker::{FailureOrigin, FollowEnd, FollowGoal, ProjectionFailure};
use crate::durable::projection::{CheckpointId, StreamSelection};
use crate::durable::projection_sink::{
    ProjectionSink, ProjectionSinkBackend, ProjectionSinkCodec, ProjectionSinkHosting,
    ProjectionSinkWorker, SinkRef,
};
use crate::durable::{ConfiguredStore, NoMigration, SharedError, StoreFaultEscalation};
use crate::launch::keep_unread;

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
        self.store_family.fault_monitor.policy() == StoreFaultEscalation::FailClosedShutdown
    }

    fn store_claim(&self) -> Option<StoreClaim> {
        Some(StoreClaim::Checkpoint {
            projection: type_name::<S>(),
            name: self.hosting.name().clone(),
            checkpoint: self.checkpoint.clone(),
        })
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
        let custodian = FollowerCustodian::build(|stop_rx| ProjectionSinkJob {
            worker,
            fault_monitor,
            stop_rx,
        });
        let root = start_root(label, custodian, Box::new(keep_unread), custody)
            .await
            .map_err(|refusal| refusal.of(label))?;
        custody.track_internal_pre_family(root.running);
        Ok(reader)
    }
}

pub(super) struct FollowerEnded {
    pub(super) outcome: Result<FollowEnd, ProjectionFailure>,
}

pub(super) type FollowerCustodianEvent =
    EventLayer<ShutdownRequested, EventLayer<FollowerEnded, User<MailAddr, Never>>>;

struct ProjectionSinkJob<S, Backend, Codec>
where
    S: ProjectionSink,
    Backend: ProjectionSinkBackend,
    Codec: ProjectionSinkCodec<S>,
{
    worker: ProjectionSinkWorker<S, Backend, Codec>,
    fault_monitor: Arc<StoreFaultMonitor>,
    stop_rx: watch::Receiver<bool>,
}

impl<S, Backend, Codec> CustodyRunnable<FollowerCustodianEvent>
    for ProjectionSinkJob<S, Backend, Codec>
where
    S: ProjectionSink,
    Backend: ProjectionSinkBackend,
    Codec: ProjectionSinkCodec<S>,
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

pub(super) struct FollowerCustodian<Job> {
    job: Option<Job>,
    stop_tx: watch::Sender<bool>,
}

impl<Job> FollowerCustodian<Job> {
    pub(super) fn build(make_job: impl FnOnce(watch::Receiver<bool>) -> Job) -> Self {
        let (stop_tx, stop_rx) = watch::channel(false);
        Self {
            job: Some(make_job(stop_rx)),
            stop_tx,
        }
    }
}

impl<Job> Drop for FollowerCustodian<Job> {
    fn drop(&mut self) {
        self.stop_tx.send_replace(true);
    }
}

impl<Job> BehaviorBase for FollowerCustodian<Job> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Job: CustodyRunnable<FollowerCustodianEvent>> Behavior for FollowerCustodian<Job> {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = FollowerCustodianEvent;
    type Sends = InterpreterRequests<CustodyTask<Job>>;
    type Ph = Never;
    type Error = SharedError;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(match self.job.take() {
            Some(job) => Actions::send(InterpreterRequests::one(CustodyTask::new(job))),
            None => Actions::cont(),
        })
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Owned(ShutdownRequested) => {
                self.stop_tx.send_replace(true);
                Ok(Actions::cont())
            }
            EventLayer::Inner(EventLayer::Owned(FollowerEnded { outcome })) => match outcome {
                Err(ProjectionFailure {
                    origin: FailureOrigin::Store | FailureOrigin::ReadSidePanic,
                    cause,
                }) => Err(cause),
                Ok(_)
                | Err(ProjectionFailure {
                    origin: FailureOrigin::ReadSideError,
                    ..
                }) => Ok(Actions::stop()),
            },
            EventLayer::Inner(EventLayer::Inner(user)) => match user.message {},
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
    /// Obtain the [`SinkRef<S>`] handle for registered projection sink `S`, already caught up.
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

/// Application builder extended with one deferred [`App::projection_sink_with`]
/// or [`App::projection_sink_built`] registration.
pub type DeferredProjectionSinkApp<
    S,
    Backend,
    Codec,
    Actors,
    Store,
    Identity,
    Authority = Infallible,
    Mig = NoMigration,
> = DeferredEntryApp<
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

type DeferredSinkOnStore<S, Backend, Codec, Authority, Mig, Actors, Identity> =
    DeferredProjectionSinkApp<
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
        }
    }

    /// [`Self::projection_sink`], built from a [`StartupContext`] over earlier registrations.
    pub fn projection_sink_with<S, Build>(
        self,
        build: Build,
    ) -> DeferredSinkOnStore<S, Backend, Codec, Authority, Mig, Actors, Identity>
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
            HostedProjectionSink::new(&store, build(&context))
        }))
    }

    /// [`Self::projection_sink`], built by a named [`StartupBuilder`].
    pub fn projection_sink_built<S, Builder, Indices>(
        self,
        builder: Builder,
    ) -> DeferredSinkOnStore<S, Backend, Codec, Authority, Mig, Actors, Identity>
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
            HostedProjectionSink::new(&store, builder.build(&context))
        }))
    }
}
