//! Sagas hosted on an application's store ([`App::saga`]).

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
use mnesis::Saga;
use mnesis_store::JsonCodec;
use tokio::sync::watch;

use super::aggregate::{AggregateHosting, family_claim};
use super::custody::StoreClaim;
use super::durable_drivers::{ConfiguredOutboxDriver, RelayOwnership, wait_stopped};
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
use crate::durable::migration::MigrationSupport;
use crate::durable::mnesis_port::{IdOf, Streams};
use crate::durable::placement::Assignments;
use crate::durable::projection::family_partition;
use crate::durable::replay::SnapshotPolicy;
use crate::durable::saga::cursor::CursorKeys;
use crate::durable::saga::hosting::SagaSettings;
use crate::durable::saga::reaction::{ReactionList, ambiguous_source};
use crate::durable::saga::worker::{
    CursorFailure, CursorFailureOrigin, FollowEnd, FollowGoal, SagaSource, SagaWorker, claim_cursor,
};
use crate::durable::{
    ConfiguredStore, DurabilityMode, DurableStoreBackend, Entities, EventCodec, Hosted,
    NoMigration, SagaHosting, SagaRef, SharedError, StoreFaultEscalation,
};
use crate::launch::keep_unread;
use crate::ports::identity::ProtocolName;
use crate::ports::outbox::{OutboxClock, OutboxTransportPort};
use crate::terminal::ShutdownReport;

/// The key a saga is looked up and deduplicated by: its saga type.
pub struct SagaSlotKey<S>(PhantomData<fn() -> S>);

/// One saga registered on an application by [`App::saga`].
///
/// `Hosting` is the saga's complete [`SagaHosting`].
pub struct HostedSaga<
    Hosting,
    Backend,
    Codec = JsonCodec,
    Authority = Infallible,
    Mig = NoMigration,
> {
    store: ConfiguredStore<Backend, Codec, Authority, Mig>,
    hosting: Hosting,
}

impl<Hosting, Backend, Codec, Authority, Mig> HostedSaga<Hosting, Backend, Codec, Authority, Mig> {
    fn new(store: &ConfiguredStore<Backend, Codec, Authority, Mig>, hosting: Hosting) -> Self {
        Self {
            store: store.clone(),
            hosting,
        }
    }
}

impl<Hosting: fmt::Debug, Backend, Codec, Authority, Mig> fmt::Debug
    for HostedSaga<Hosting, Backend, Codec, Authority, Mig>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HostedSaga")
            .field("hosting", &self.hosting)
            .finish_non_exhaustive()
    }
}

/// Why a saga did not start, before earlier registrations are retired.
pub(crate) enum SagaRefusal {
    WithoutReactions {
        saga: &'static str,
        family: ProtocolName,
    },
    DuplicateReaction {
        saga: &'static str,
        family: ProtocolName,
        source_family: ProtocolName,
    },
    AssignedPlacementUnsupported {
        saga: &'static str,
        family: ProtocolName,
    },
    CatchUp {
        saga: &'static str,
        family: ProtocolName,
        error: SharedError,
    },
}

impl SagaRefusal {
    pub(super) fn after_retiring(self, started: ShutdownReport) -> StartupError {
        match self {
            Self::WithoutReactions { saga, family } => StartupError::SagaWithoutReactions {
                saga,
                family,
                started,
            },
            Self::DuplicateReaction {
                saga,
                family,
                source_family,
            } => StartupError::DuplicateSagaReaction {
                saga,
                family,
                source_family,
                started,
            },
            Self::AssignedPlacementUnsupported { saga, family } => {
                StartupError::SagaAssignedPlacementUnsupported {
                    saga,
                    family,
                    started,
                }
            }
            Self::CatchUp {
                saga,
                family,
                error,
            } => StartupError::Saga {
                saga,
                family,
                error,
                started,
            },
        }
    }
}

/// The Entity-family configuration a saga's instances are hosted with.
fn family_hosting<S>(saga: S, settings: &SagaSettings) -> AggregateHosting<S> {
    let hosting = AggregateHosting::new(saga).family(settings.family.clone());
    let hosting = match settings.capacity {
        Some(capacity) => hosting.capacity(capacity),
        None => hosting,
    };
    let hosting = match settings.directory {
        Some(directory) => hosting.directory(directory),
        None => hosting,
    };
    match settings.idle_passivate_after {
        Some(idle_after) => hosting.idle_passivate_after(idle_after),
        None => hosting,
    }
}

impl<S, Transport, Reactions, Correlator, Router, Snap, Clock, Backend, Codec, Authority, Mig>
    RegistrationSlot
    for HostedSaga<
        SagaHosting<S, Transport, Reactions, Correlator, Router, Snap, Clock>,
        Backend,
        Codec,
        Authority,
        Mig,
    >
where
    S: Saga + Hosted,
    Transport: OutboxTransportPort,
    Reactions: ReactionList<S, Codec, Correlator, Router>,
    Correlator: Send + Sync + 'static,
    Router: Send + Sync + 'static,
    Snap: SnapshotPolicy<Backend, S, Codec>,
    Clock: OutboxClock,
    Backend: DurableStoreBackend,
    Codec: EventCodec<S>,
    Authority: Assignments<IdOf<S>>,
    Mig: MigrationSupport<Authority>,
{
    type Key = SagaSlotKey<S>;
    type Started = SagaRef<S>;
    type Start = Standalone;
}

impl<
    S,
    Transport,
    Reactions,
    Correlator,
    Router,
    Snap,
    Clock,
    Backend,
    Codec,
    Authority,
    Mig,
    Identity,
> StartEntry<Identity>
    for HostedSaga<
        SagaHosting<S, Transport, Reactions, Correlator, Router, Snap, Clock>,
        Backend,
        Codec,
        Authority,
        Mig,
    >
where
    S: Saga + Hosted,
    Transport: OutboxTransportPort,
    Reactions: ReactionList<S, Codec, Correlator, Router>,
    Correlator: Send + Sync + 'static,
    Router: Send + Sync + 'static,
    Snap: SnapshotPolicy<Backend, S, Codec>,
    Clock: OutboxClock,
    Backend: DurableStoreBackend,
    Codec: EventCodec<S>,
    Authority: Assignments<IdOf<S>>,
    Mig: MigrationSupport<Authority>,
    Identity: AppIdentity,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        let saga = type_name::<S>();
        let family = self.hosting.family();
        if matches!(
            self.store.family.streams,
            Streams::Shared {
                mode: DurabilityMode::Assigned(_),
                ..
            }
        ) {
            return Err(StartupRefusal::Saga(
                SagaRefusal::AssignedPlacementUnsupported {
                    saga,
                    family: family.clone(),
                },
            ));
        }
        let mut arms = Vec::new();
        self.hosting.reactions.describe(&mut arms);
        if arms.is_empty() {
            return Err(StartupRefusal::Saga(SagaRefusal::WithoutReactions {
                saga,
                family: family.clone(),
            }));
        }
        match ambiguous_source(&arms) {
            Some(source_family) => Err(StartupRefusal::Saga(SagaRefusal::DuplicateReaction {
                saga,
                family: family.clone(),
                source_family: source_family.clone(),
            })),
            None => Ok(()),
        }
    }

    fn needs_fault_withdrawal(&self) -> bool {
        self.store.family.fault_monitor.policy() == StoreFaultEscalation::FailClosedShutdown
    }

    fn store_claim(&self) -> Option<StoreClaim> {
        family_claim(
            &self.store.family.streams,
            type_name::<S>(),
            Some(self.hosting.family().clone()),
            None,
        )
    }

    /// Claim the cursor, host the saga's Entity family under that claim, react to the whole
    /// backlog before any later registration starts, then hand the live log to a
    /// supervised custodian.
    async fn start(
        self,
        custody: &mut Custody,
        identity: &Identity::Running,
    ) -> Result<Self::Started, StartupRefusal> {
        let saga = type_name::<S>();
        let Self { store, hosting } = self;
        let SagaHosting {
            settings,
            transport,
            clock,
            reactions,
            correlator,
            router,
            snapshots,
            saga: process,
        } = hosting;
        let streams = &store.family.streams;
        let keys = CursorKeys::of(streams, &settings.family);
        let mut arms = Vec::new();
        reactions.describe(&mut arms);
        let partitions = arms
            .iter()
            .map(|arm| family_partition(streams, arm.family))
            .collect();
        let fault_monitor = Arc::clone(&store.family.fault_monitor);
        let refused = |failure: CursorFailure| {
            StartupRefusal::Saga(SagaRefusal::CatchUp {
                saga,
                family: settings.family.clone(),
                error: failure.cause,
            })
        };
        let epoch = {
            let stop = pin!(custody.shutdown_signal().resolved());
            tokio::select! {
                biased;
                () = stop => return Err(StartupRefusal::Stopped { actor: saga }),
                claimed = claim_cursor(&store.family.store, &keys.lock) => {
                    claimed.map_err(refused)?
                }
            }
        };
        // The relay publishes under the cursor's claim: a superseded owner stops relaying.
        let relay = ConfiguredOutboxDriver::with_config(transport, clock, settings.relay).owned_by(
            RelayOwnership {
                lock: keys.lock.clone(),
                epoch,
                fault_monitor: Arc::clone(&fault_monitor),
            },
        );
        let family = family_hosting(process, &settings)
            .with_snapshot_policy(snapshots)
            .with_configured_outbox_driver(relay)
            .hosted_on(&store);
        let entities =
            Entities::new(StartEntry::<Identity>::start(family, custody, identity).await?);
        let source = SagaSource {
            store: store.family.store.clone(),
            codec: Arc::clone(&store.family.codec),
            entities,
            reactions,
            partitions,
            correlator,
            router: Arc::new(router),
            keys,
            checkpoint_every: settings.checkpoint_every,
            residents: settings.capacity.unwrap_or(store.capacity).residents(),
        };
        let stop = pin!(custody.shutdown_signal().resolved());
        let mut stop = stop;
        let Some(mut worker) = SagaWorker::open(source, epoch, stop.as_mut())
            .await
            .map_err(refused)?
        else {
            return Err(StartupRefusal::Stopped { actor: saga });
        };
        match worker.follow(FollowGoal::LiveTail, stop.as_mut()).await {
            Ok(FollowEnd::ReachedLiveTail | FollowEnd::Superseded) => {}
            Ok(FollowEnd::StopRequested) => {
                return Err(StartupRefusal::Stopped { actor: saga });
            }
            Err(failure) => return Err(refused(failure)),
        }
        let reader = worker.reader();
        let (stop_tx, stop_rx) = watch::channel(false);
        let custodian = SagaCustodian {
            job: Some(SagaJob {
                worker,
                fault_monitor,
                stop_rx,
            }),
            stop_tx,
        };
        let root = start_root(saga, custodian, Box::new(keep_unread), custody)
            .await
            .map_err(|refusal| refusal.of(saga))?;
        custody.track_internal_pre_family(root.running);
        Ok(reader)
    }
}

/// Reported by the job when it stopped following the log.
struct SagaEnded {
    outcome: Result<FollowEnd, CursorFailure>,
}

type SagaEvent = EventLayer<ShutdownRequested, EventLayer<SagaEnded, User<MailAddr, Never>>>;

struct SagaJob<S: Saga + Hosted, Backend: DurableStoreBackend, Codec, Reactions, Correlator, Router>
{
    worker: SagaWorker<S, Backend, Codec, Reactions, Correlator, Router>,
    fault_monitor: Arc<StoreFaultMonitor>,
    stop_rx: watch::Receiver<bool>,
}

impl<S, Backend, Codec, Reactions, Correlator, Router> CustodyRunnable<SagaEvent>
    for SagaJob<S, Backend, Codec, Reactions, Correlator, Router>
where
    S: Saga + Hosted,
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
    Reactions: ReactionList<S, Codec, Correlator, Router>,
    Correlator: Send + Sync + 'static,
    Router: Send + Sync + 'static,
{
    async fn run(self, control: ControlSender<SagaEvent>) {
        let Self {
            mut worker,
            fault_monitor,
            mut stop_rx,
        } = self;
        let stopped = pin!(wait_stopped(&mut stop_rx));
        let outcome = worker.follow(FollowGoal::StopRequest, stopped).await;
        if let Err(CursorFailure {
            origin: CursorFailureOrigin::Store,
            ..
        }) = &outcome
        {
            fault_monitor.escalate_fatal_fault();
        }
        let ended = EventLayer::Owned(SagaEnded { outcome });
        let _custodian_already_retired = control.send(EventLayer::Inner(ended));
    }
}

/// Owns one live saga cursor and joins its final checkpoint before retiring.
struct SagaCustodian<Job> {
    job: Option<Job>,
    stop_tx: watch::Sender<bool>,
}

impl<Job> Drop for SagaCustodian<Job> {
    fn drop(&mut self) {
        self.stop_tx.send_replace(true);
    }
}

impl<Job: CustodyRunnable<SagaEvent>> BehaviorBase for SagaCustodian<Job> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Job: CustodyRunnable<SagaEvent>> Behavior for SagaCustodian<Job> {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = SagaEvent;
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
            // Retire only once the job reports its final checkpoint, so a failed one is
            // not lost.
            EventLayer::Owned(ShutdownRequested) => {
                self.stop_tx.send_replace(true);
                Ok(Actions::cont())
            }
            EventLayer::Inner(EventLayer::Owned(SagaEnded { outcome })) => match outcome {
                Err(CursorFailure {
                    origin:
                        CursorFailureOrigin::Store
                        | CursorFailureOrigin::Local
                        | CursorFailureOrigin::Panic,
                    cause,
                }) => Err(cause),
                Ok(_)
                | Err(CursorFailure {
                    origin: CursorFailureOrigin::Codec,
                    ..
                }) => Ok(Actions::stop()),
            },
            EventLayer::Inner(EventLayer::Inner(user)) => match user.message {},
        }
    }
}

/// Registrations that host saga `S`, at position `Index`, on any store.
///
/// The compiler infers `Index`; write `app.saga::<S, _>()`.
#[diagnostic::on_unimplemented(
    message = "saga `{S}` was not registered on this `App`",
    label = "`{S}` is not among these registrations",
    note = "register it with `App::new().store(store).saga(...)` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads a started saga out of the registration list"
)]
pub trait HasSaga<S: Saga + Hosted, Index>: SelectSaga<S, Index> {}

impl<S: Saga + Hosted, Index, Actors: SelectSaga<S, Index>> HasSaga<S, Index> for Actors {}

#[diagnostic::on_unimplemented(
    message = "saga `{S}` was not registered on this `App`",
    label = "`{S}` is not among these registrations",
    note = "register it with `App::new().store(store).saga(...)` before `start`"
)]
pub(crate) trait SelectSaga<S: Saga + Hosted, Index>: StartRegistrations {
    fn saga(running: &Self::Running) -> &SagaRef<S>;
}

impl<S, Slot, Older> SelectSaga<S, Here> for (Slot, Older)
where
    S: Saga + Hosted,
    Slot: RegistrationSlot<Key = SagaSlotKey<S>, Started = SagaRef<S>>,
    Older: StartRegistrations,
{
    fn saga(running: &Self::Running) -> &SagaRef<S> {
        &running.0
    }
}

impl<S, Index, Slot, Older> SelectSaga<S, Inside<Index>> for (Slot, Older)
where
    S: Saga + Hosted,
    Slot: RegistrationSlot,
    Older: SelectSaga<S, Index>,
{
    fn saga(running: &Self::Running) -> &SagaRef<S> {
        Older::saga(&running.1)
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
    /// The [`SagaRef`] of registered saga `S`: `app.saga::<Fulfillment, _>()`.
    #[must_use]
    pub fn saga<S, Index>(&self) -> SagaRef<S>
    where
        S: Saga + Hosted,
        Actors: HasSaga<S, Index>,
    {
        Actors::saga(&self.actors).clone()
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
    /// The [`SagaRef`] of registered saga `S`, already caught up.
    #[must_use]
    pub fn saga<S, Index>(&self) -> SagaRef<S>
    where
        S: Saga + Hosted,
        Actors: HasSaga<S, Index>,
    {
        self.inner.saga::<S, Index>()
    }
}

impl<Actors: Registrations<Identity>, Store, Identity: ApplicationIdentity>
    StartupContext<'_, Actors, Store, Identity>
{
    /// The [`SagaRef`] of an earlier registered saga `S`, already caught up.
    #[must_use]
    pub fn saga<S, Index>(&self) -> SagaRef<S>
    where
        S: Saga + Hosted,
        Actors: HasSaga<S, Index>,
    {
        Actors::saga(self.actors).clone()
    }
}

/// Application builder extended with one deferred [`App::saga_with`] or
/// [`App::saga_built`] registration.
pub type DeferredSagaApp<
    Hosting,
    Backend,
    Codec,
    Actors,
    Store,
    Identity,
    Authority = Infallible,
    Mig = NoMigration,
> = DeferredEntryApp<HostedSaga<Hosting, Backend, Codec, Authority, Mig>, Actors, Store, Identity>;

/// An application extended with one saga on the store it was configured with.
type HostedOnStore<Hosting, Backend, Codec, Authority, Mig, Actors, Identity> = App<
    (HostedSaga<Hosting, Backend, Codec, Authority, Mig>, Actors),
    ConfiguredStore<Backend, Codec, Authority, Mig>,
    Identity,
>;

/// A deferred saga on the store `App` was configured with.
type DeferredOnStore<Hosting, Backend, Codec, Authority, Mig, Actors, Identity> = DeferredSagaApp<
    Hosting,
    Backend,
    Codec,
    Actors,
    ConfiguredStore<Backend, Codec, Authority, Mig>,
    Identity,
    Authority,
    Mig,
>;

#[allow(
    private_bounds,
    reason = "only the runtime starts a registered saga and reads its reaction arms"
)]
impl<Actors, Backend, Codec, Authority, Mig, Identity>
    App<Actors, ConfiguredStore<Backend, Codec, Authority, Mig>, Identity>
{
    /// Host a saga on this application's store.
    ///
    /// Startup hosts the saga's Entity family, claims the family's cursor and reacts to
    /// the whole backlog before any later registration starts, so a later actor reads a
    /// caught-up saga through [`StartupContext::saga`]. The cursor then follows new
    /// commits until shutdown, which joins its final checkpoint. A store that does not
    /// answer the final checkpoint does not hold shutdown up: the next start then resumes
    /// from the last stored one.
    ///
    /// Every reaction commits with a receipt keyed by its upstream event, so an event
    /// is reacted to exactly once even when the process stops between the reaction and
    /// the next checkpoint. A reaction whose commit outcome is unknown is submitted
    /// again and answered from that receipt; it never stops the application.
    ///
    /// A later process that hosts the same family on the same store takes the cursor
    /// over: this one publishes
    /// [`SagaCursorStatus::Superseded`](crate::durable::SagaCursorStatus::Superseded)
    /// and stops cleanly.
    ///
    /// Any error or panic that no retry resolves stops only this cursor. It publishes
    /// [`SagaCursorStatus::Failed`](crate::durable::SagaCursorStatus::Failed) and records
    /// the cause on [`SagaRef::failure`]. An event or intent the codec cannot decode or
    /// encode leaves shutdown clean; every other cause makes it unclean. Only a store
    /// fault follows the store's [`StoreFaultEscalation`].
    pub fn saga<Hosting>(
        self,
        hosting: Hosting,
    ) -> HostedOnStore<Hosting, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        HostedSaga<Hosting, Backend, Codec, Authority, Mig>: RegistrationSlot,
    {
        App {
            actors: (HostedSaga::new(&self.store, hosting), self.actors),
            store: self.store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
        }
    }

    /// [`Self::saga`], built from a [`StartupContext`] over every earlier registration.
    pub fn saga_with<Hosting, Build>(
        self,
        build: Build,
    ) -> DeferredOnStore<Hosting, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        HostedSaga<Hosting, Backend, Codec, Authority, Mig>:
            StartEntry<Identity> + RegistrationSlot<Start = Standalone>,
        Backend: Send + Sync + 'static,
        Codec: Send + Sync + 'static,
        Authority: Send + Sync + 'static,
        Mig: 'static,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Build: FnOnce(
                &StartupContext<
                    '_,
                    <Actors as Registrations<Identity>>::Entries,
                    ConfiguredStore<Backend, Codec, Authority, Mig>,
                    Identity,
                >,
            ) -> Hosting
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
            HostedSaga::new(&store, build(&context))
        }))
    }

    /// [`Self::saga`], built by a named [`StartupBuilder`].
    ///
    /// The named counterpart of [`Self::saga_with`]. `Indices` is always inferred.
    pub fn saga_built<Builder, Indices>(
        self,
        builder: Builder,
    ) -> DeferredOnStore<Builder::Registration, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        HostedSaga<Builder::Registration, Backend, Codec, Authority, Mig>:
            StartEntry<Identity> + RegistrationSlot<Start = Standalone>,
        Backend: Send + Sync + 'static,
        Codec: Send + Sync + 'static,
        Authority: Send + Sync + 'static,
        Mig: 'static,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Builder: StartupBuilder<
                Actors,
                ConfiguredStore<Backend, Codec, Authority, Mig>,
                Identity,
                Indices,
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
            HostedSaga::new(&store, builder.build(&context))
        }))
    }
}
