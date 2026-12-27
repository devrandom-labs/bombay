//! Projections hosted on an application's store ([`App::projection`]).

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
use mnesis_store::projection::Projector;
use tokio::sync::watch;

use super::custody::StoreClaim;
use super::durable_drivers::wait_stopped;
use super::identity::{AppIdentity, ApplicationIdentity};
use super::registration::{
    RegistrationSlot, Registrations, Standalone, StartEntry, StartRegistrations, StartupRefusal,
};
use super::root::start_root;
use super::startup_context::{DeferredEntryApp, StartupContext};
use super::subsystem::StartupBuilder;
use super::{App, Custody, PreparedApp, RunningApp, StartupError};
use crate::address::MailAddr;
use crate::capabilities::interpreters::{CustodyRunnable, CustodyTask};
use crate::durable::fault_escalation::StoreFaultMonitor;
use crate::durable::mnesis_port::FamilyPort;
use crate::durable::projection::worker::{
    FailureOrigin, FollowEnd, FollowGoal, ProjectionFailure, ProjectionSource, ProjectionWorker,
};
use crate::durable::projection::{CheckpointId, StreamSelection};
use crate::durable::{
    ConfiguredStore, NoMigration, ProjectionBackend, ProjectionCodec, ProjectionHosting,
    ProjectionRef, SharedError, StoreFaultEscalation,
};
use crate::launch::keep_unread;
use crate::ports::identity::ProtocolName;
use crate::terminal::ShutdownReport;

/// The key a projection is looked up and deduplicated by: its projector type.
pub struct ProjectionSlotKey<P>(PhantomData<fn() -> P>);

/// One projection registered on an application by [`App::projection`].
pub struct HostedProjection<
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

impl<P, Backend, Codec, Authority, Mig> fmt::Debug
    for HostedProjection<P, Backend, Codec, Authority, Mig>
where
    P: Projector<State: Clone>,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HostedProjection")
            .field("hosting", &self.hosting)
            .finish_non_exhaustive()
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

impl<P, Backend, Codec, Authority, Mig> RegistrationSlot
    for HostedProjection<P, Backend, Codec, Authority, Mig>
where
    P: Projector<State: Clone>,
    Backend: ProjectionBackend,
    Codec: ProjectionCodec<P>,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    type Key = ProjectionSlotKey<P>;
    type Started = ProjectionRef<P>;
    type Start = Standalone;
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
    fn check(&self) -> Result<(), StartupRefusal> {
        self.selection().map(drop)
    }

    fn needs_fault_withdrawal(&self) -> bool {
        self.store_family.fault_monitor.policy() == StoreFaultEscalation::FailClosedShutdown
    }

    fn store_claim(&self) -> Option<StoreClaim> {
        Some(StoreClaim::Checkpoint {
            projection: type_name::<P>(),
            name: self.hosting.name().clone(),
            checkpoint: self.checkpoint.clone(),
        })
    }

    /// Fold the whole backlog before any later registration starts, then hand
    /// the live log to a supervised custodian.
    async fn start(
        self,
        custody: &mut Custody,
        _identity: &Identity::Running,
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
        let (stop_tx, stop_rx) = watch::channel(false);
        let custodian = ProjectionCustodian {
            job: Some(ProjectionJob {
                worker,
                fault_monitor,
                stop_rx,
            }),
            stop_tx,
        };
        let root = start_root(projection, custodian, Box::new(keep_unread), custody)
            .await
            .map_err(|refusal| refusal.of(projection))?;
        custody.track_internal_pre_family(root.running);
        Ok(reader)
    }
}

/// Reported by the job when it stopped following the log.
struct ProjectionEnded {
    outcome: Result<FollowEnd, ProjectionFailure>,
}

type ProjectionEvent =
    EventLayer<ShutdownRequested, EventLayer<ProjectionEnded, User<MailAddr, Never>>>;

struct ProjectionJob<P, Backend, Codec>
where
    P: Projector<State: Clone>,
    Backend: ProjectionBackend,
    Codec: ProjectionCodec<P>,
{
    worker: ProjectionWorker<P, Backend, Codec>,
    fault_monitor: Arc<StoreFaultMonitor>,
    stop_rx: watch::Receiver<bool>,
}

impl<P, Backend, Codec> CustodyRunnable<ProjectionEvent> for ProjectionJob<P, Backend, Codec>
where
    P: Projector<State: Clone>,
    Backend: ProjectionBackend,
    Codec: ProjectionCodec<P>,
{
    async fn run(self, control: ControlSender<ProjectionEvent>) {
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
        let ended = EventLayer::Owned(ProjectionEnded { outcome });
        let _custodian_already_retired = control.send(EventLayer::Inner(ended));
    }
}

/// Owns one live projection and joins its final checkpoint before retiring.
struct ProjectionCustodian<P, Backend, Codec>
where
    P: Projector<State: Clone>,
    Backend: ProjectionBackend,
    Codec: ProjectionCodec<P>,
{
    job: Option<ProjectionJob<P, Backend, Codec>>,
    stop_tx: watch::Sender<bool>,
}

impl<P, Backend, Codec> Drop for ProjectionCustodian<P, Backend, Codec>
where
    P: Projector<State: Clone>,
    Backend: ProjectionBackend,
    Codec: ProjectionCodec<P>,
{
    fn drop(&mut self) {
        self.stop_tx.send_replace(true);
    }
}

impl<P, Backend, Codec> BehaviorBase for ProjectionCustodian<P, Backend, Codec>
where
    P: Projector<State: Clone>,
    Backend: ProjectionBackend,
    Codec: ProjectionCodec<P>,
{
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<P, Backend, Codec> Behavior for ProjectionCustodian<P, Backend, Codec>
where
    P: Projector<State: Clone>,
    Backend: ProjectionBackend,
    Codec: ProjectionCodec<P>,
{
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = ProjectionEvent;
    type Sends = InterpreterRequests<CustodyTask<ProjectionJob<P, Backend, Codec>>>;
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
            // Retire only once the job reports its final checkpoint, so a
            // failed one is not lost.
            EventLayer::Owned(ShutdownRequested) => {
                self.stop_tx.send_replace(true);
                Ok(Actions::cont())
            }
            EventLayer::Inner(EventLayer::Owned(ProjectionEnded { outcome })) => match outcome {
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

/// Registrations that host the projection of `P`, at position `Index`, on any
/// store.
///
/// The compiler infers `Index`; write `app.projection::<P, _>()`.
#[diagnostic::on_unimplemented(
    message = "projection `{P}` was not registered on this `App`",
    label = "`{P}` is not among these registrations",
    note = "register it with `App::new().store(store).projection(...)` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads a started projection out of the registration list"
)]
pub trait HasProjection<P: Projector, Index>: SelectProjection<P, Index> {}

impl<P: Projector, Index, Actors: SelectProjection<P, Index>> HasProjection<P, Index> for Actors {}

#[diagnostic::on_unimplemented(
    message = "projection `{P}` was not registered on this `App`",
    label = "`{P}` is not among these registrations",
    note = "register it with `App::new().store(store).projection(...)` before `start`"
)]
pub(crate) trait SelectProjection<P: Projector, Index>: StartRegistrations {
    fn projection(running: &Self::Running) -> &ProjectionRef<P>;
}

impl<P, Slot, Older> SelectProjection<P, Here> for (Slot, Older)
where
    P: Projector,
    Slot: RegistrationSlot<Key = ProjectionSlotKey<P>, Started = ProjectionRef<P>>,
    Older: StartRegistrations,
{
    fn projection(running: &Self::Running) -> &ProjectionRef<P> {
        &running.0
    }
}

impl<P, Index, Slot, Older> SelectProjection<P, Inside<Index>> for (Slot, Older)
where
    P: Projector,
    Slot: RegistrationSlot,
    Older: SelectProjection<P, Index>,
{
    fn projection(running: &Self::Running) -> &ProjectionRef<P> {
        Older::projection(&running.1)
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
    /// The [`ProjectionRef`] of registered projector `P`:
    /// `app.projection::<Balances, _>()`.
    #[must_use]
    pub fn projection<P, Index>(&self) -> ProjectionRef<P>
    where
        P: Projector,
        Actors: HasProjection<P, Index>,
    {
        Actors::projection(&self.actors).clone()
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
    /// The [`ProjectionRef`] of registered projector `P`, already caught up.
    #[must_use]
    pub fn projection<P, Index>(&self) -> ProjectionRef<P>
    where
        P: Projector,
        Actors: HasProjection<P, Index>,
    {
        self.inner.projection::<P, Index>()
    }
}

impl<Actors: Registrations<Identity>, Store, Identity: ApplicationIdentity>
    StartupContext<'_, Actors, Store, Identity>
{
    /// The [`ProjectionRef`] of an earlier registered projector `P`, already
    /// caught up.
    #[must_use]
    pub fn projection<P, Index>(&self) -> ProjectionRef<P>
    where
        P: Projector,
        Actors: HasProjection<P, Index>,
    {
        Actors::projection(self.actors).clone()
    }
}

/// Application builder extended with one deferred [`App::projection_with`] or
/// [`App::projection_built`] registration.
pub type DeferredProjectionApp<
    P,
    Backend,
    Codec,
    Actors,
    Store,
    Identity,
    Authority = Infallible,
    Mig = NoMigration,
> = DeferredEntryApp<HostedProjection<P, Backend, Codec, Authority, Mig>, Actors, Store, Identity>;

/// An application extended with one projection on the store it was configured with.
type HostedOnStore<P, Backend, Codec, Authority, Mig, Actors, Identity> = App<
    (HostedProjection<P, Backend, Codec, Authority, Mig>, Actors),
    ConfiguredStore<Backend, Codec, Authority, Mig>,
    Identity,
>;

/// A deferred projection on the store `App` was configured with.
type DeferredOnStore<P, Backend, Codec, Authority, Mig, Actors, Identity> = DeferredProjectionApp<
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
    Backend: ProjectionBackend,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    /// Host a checkpointed read model folded from this application's store.
    ///
    /// Startup folds the whole backlog and checkpoints it before any later
    /// registration starts, so a later actor reads a caught-up state through
    /// [`StartupContext::projection`]. The projection then follows new commits
    /// until shutdown, which joins its final checkpoint.
    ///
    /// A projector or codec error after startup stops only the projection: it
    /// publishes [`ProjectionStatus::Failed`](crate::durable::ProjectionStatus::Failed),
    /// records the cause on [`ProjectionRef::failure`], keeps its last
    /// published state, and leaves application shutdown clean. A projector or
    /// codec panic also leaves writes unaffected and records the panic message
    /// on [`ProjectionRef::failure`], while reporting the crash as an internal
    /// failure at shutdown. A store error follows the store's
    /// [`StoreFaultEscalation`] and makes shutdown unclean.
    pub fn projection<P>(
        self,
        hosting: ProjectionHosting<P>,
    ) -> HostedOnStore<P, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        P: Projector<State: Clone>,
        Codec: ProjectionCodec<P>,
    {
        App {
            actors: (HostedProjection::new(&self.store, hosting), self.actors),
            store: self.store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
        }
    }

    /// [`Self::projection`], built from a [`StartupContext`] over every earlier
    /// registration.
    pub fn projection_with<P, Build>(
        self,
        build: Build,
    ) -> DeferredOnStore<P, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        P: Projector<State: Clone>,
        Codec: ProjectionCodec<P>,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Build: FnOnce(
                &StartupContext<
                    '_,
                    <Actors as Registrations<Identity>>::Entries,
                    ConfiguredStore<Backend, Codec, Authority, Mig>,
                    Identity,
                >,
            ) -> ProjectionHosting<P>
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
            HostedProjection::new(&store, build(&context))
        }))
    }

    /// [`Self::projection`], built by a named [`StartupBuilder`].
    ///
    /// The named counterpart of [`Self::projection_with`]. `Indices` is always
    /// inferred.
    pub fn projection_built<P, Builder, Indices>(
        self,
        builder: Builder,
    ) -> DeferredOnStore<P, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        P: Projector<State: Clone>,
        Codec: ProjectionCodec<P>,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Builder: StartupBuilder<
                Actors,
                ConfiguredStore<Backend, Codec, Authority, Mig>,
                Identity,
                Indices,
                Registration = ProjectionHosting<P>,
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
            HostedProjection::new(&store, builder.build(&context))
        }))
    }
}
