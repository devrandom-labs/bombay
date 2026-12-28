//! Sagas hosted on an application's store ([`App::saga`]).

use core::any::type_name;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::pin;
use std::sync::Arc;

use behavior::{Here, Inside};
use mnesis::Saga;
use mnesis_store::JsonCodec;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::aggregate::{AggregateHosting, family_claim};
use super::custody::StoreClaim;
use super::follower::{FaultReporting, FollowerEnd, LogFollower, start_follower};
use super::identity::{AppIdentity, ApplicationIdentity};
use super::job_queue::{QueueOpening, ServesQueue, queue_claim, queue_keys, queue_policy};
use super::registration::{
    RegistrationSlot, Registrations, Standalone, StartEntry, StartRegistrations, StartupRefusal,
};
use super::startup_context::{
    DeferredEntryApp, DeferredRegistration, HostedOn, StartupContext, StoreHosting,
};
use super::subsystem::{BuiltBy, StartupBuilder};
use super::{App, Custody, PreparedApp, RunningApp, StartupError};
use crate::durable::fault_escalation::needs_fault_withdrawal;
use crate::durable::job::{JobQueue, JobQueueHosting, JobSources};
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
    NoMigration, SagaHosting, SagaRef, SharedError,
};
use crate::ports::identity::ProtocolName;
use crate::ports::job::{JobQueueSchema, JobWorker};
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

/// What a started saga keeps for lookups: its cursor and the queue of its commands.
pub(crate) struct StartedSaga<S: Saga + Hosted, Q: JobQueueSchema> {
    saga: SagaRef<S>,
    queue: JobQueue<Q>,
}

impl<S, Q, Worker, Sources, Reactions, Correlator, Snap, Backend, Codec, Authority, Mig>
    RegistrationSlot
    for HostedSaga<
        SagaHosting<S, JobQueueHosting<Q, Worker, Sources>, Reactions, Correlator, Snap>,
        Backend,
        Codec,
        Authority,
        Mig,
    >
where
    S: Saga + Hosted,
    Q: JobQueueSchema<Payload: Serialize + DeserializeOwned>,
    Worker: JobWorker<Q>,
    Sources: JobSources<Q, Codec>,
    Reactions: ReactionList<S, Codec, Correlator>,
    Correlator: Send + Sync + 'static,
    Snap: SnapshotPolicy<Backend, S, Codec>,
    Backend: DurableStoreBackend,
    Codec: EventCodec<S>,
    Authority: Assignments<IdOf<S>>,
    Mig: MigrationSupport<Authority>,
{
    type Key = SagaSlotKey<S>;
    type Started = StartedSaga<S, Q>;
    type Start = Standalone;
}

impl<S, Q, Worker, Sources, Reactions, Correlator, Snap, Backend, Codec, Authority, Mig>
    ServesQueue<Q>
    for HostedSaga<
        SagaHosting<S, JobQueueHosting<Q, Worker, Sources>, Reactions, Correlator, Snap>,
        Backend,
        Codec,
        Authority,
        Mig,
    >
where
    S: Saga + Hosted,
    Q: JobQueueSchema<Payload: Serialize + DeserializeOwned>,
    Worker: JobWorker<Q>,
    Sources: JobSources<Q, Codec>,
    Reactions: ReactionList<S, Codec, Correlator>,
    Correlator: Send + Sync + 'static,
    Snap: SnapshotPolicy<Backend, S, Codec>,
    Backend: DurableStoreBackend,
    Codec: EventCodec<S>,
    Authority: Assignments<IdOf<S>>,
    Mig: MigrationSupport<Authority>,
{
    fn queue(started: &Self::Started) -> &JobQueue<Q> {
        &started.queue
    }
}

impl<S, Q, Worker, Sources, Reactions, Correlator, Snap, Backend, Codec, Authority, Mig>
    ServesSaga<S>
    for HostedSaga<
        SagaHosting<S, JobQueueHosting<Q, Worker, Sources>, Reactions, Correlator, Snap>,
        Backend,
        Codec,
        Authority,
        Mig,
    >
where
    S: Saga + Hosted,
    Q: JobQueueSchema<Payload: Serialize + DeserializeOwned>,
    Worker: JobWorker<Q>,
    Sources: JobSources<Q, Codec>,
    Reactions: ReactionList<S, Codec, Correlator>,
    Correlator: Send + Sync + 'static,
    Snap: SnapshotPolicy<Backend, S, Codec>,
    Backend: DurableStoreBackend,
    Codec: EventCodec<S>,
    Authority: Assignments<IdOf<S>>,
    Mig: MigrationSupport<Authority>,
{
    fn saga(started: &Self::Started) -> &SagaRef<S> {
        &started.saga
    }
}

impl<S, Q, Worker, Sources, Reactions, Correlator, Snap, Backend, Codec, Authority, Mig, Identity>
    StartEntry<Identity>
    for HostedSaga<
        SagaHosting<S, JobQueueHosting<Q, Worker, Sources>, Reactions, Correlator, Snap>,
        Backend,
        Codec,
        Authority,
        Mig,
    >
where
    S: Saga + Hosted,
    Q: JobQueueSchema<Payload: Serialize + DeserializeOwned>,
    Worker: JobWorker<Q>,
    Sources: JobSources<Q, Codec>,
    Reactions: ReactionList<S, Codec, Correlator>,
    Correlator: Send + Sync + 'static,
    Snap: SnapshotPolicy<Backend, S, Codec>,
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
        if let Some(source_family) = ambiguous_source(&arms) {
            return Err(StartupRefusal::Saga(SagaRefusal::DuplicateReaction {
                saga,
                family: family.clone(),
                source_family: source_family.clone(),
            }));
        }
        queue_keys::<Q, _, _, _, _>(&self.store.family).map(drop)
    }

    fn needs_fault_withdrawal(&self) -> bool {
        let saga_policy = self.store.family.fault_monitor.default_policy();
        needs_fault_withdrawal(
            saga_policy.strictest(queue_policy(&self.hosting.queue, &self.store.family)),
        )
    }

    fn store_claims(&self) -> Vec<StoreClaim> {
        let family = family_claim(
            &self.store.family.streams,
            type_name::<S>(),
            Some(self.hosting.family().clone()),
            None,
        );
        family
            .into_iter()
            .chain(queue_claim::<Q, _, _, _, _>(&self.store.family))
            .collect()
    }

    /// Host the queue, claim the cursor, host the saga's Entity family under that claim,
    /// react to the whole backlog before any later registration starts, then hand the live
    /// log to a supervised custodian.
    async fn start(
        self,
        custody: &mut Custody,
        identity: &Identity::Running,
    ) -> Result<Self::Started, StartupRefusal> {
        let saga = type_name::<S>();
        let Self { store, hosting } = self;
        let SagaHosting {
            settings,
            queue,
            reactions,
            correlator,
            snapshots,
            saga: process,
        } = hosting;
        // The intake fixes where it starts before the cursor writes its first event. The
        // other way round, an intake that starts at the log's head would skip the commands
        // of the backlog.
        let queue = QueueOpening {
            store_family: &store.family,
            hosting: queue,
        }
        .host(custody)
        .await?;
        let streams = &store.family.streams;
        let keys = CursorKeys::of(streams, &settings.family);
        let mut arms = Vec::new();
        reactions.describe(&mut arms);
        let partitions = arms
            .iter()
            .map(|arm| family_partition(streams, arm.family))
            .collect();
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
        let family = family_hosting(process, &settings)
            .with_snapshot_policy(snapshots)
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
            keys,
            checkpoint_every: settings.checkpoint_every,
            residents: settings.capacity.unwrap_or(store.capacity).residents(),
            drain: custody.drain_window(),
        };
        let mut stop = pin!(custody.shutdown_signal().resolved());
        let Some(mut worker) = SagaWorker::open(source, epoch, stop.as_mut())
            .await
            .map_err(refused)?
        else {
            return Err(StartupRefusal::Stopped { actor: saga });
        };
        match worker.follow(FollowGoal::LiveTail, stop.as_mut()).await {
            // A superseded cursor stopped cleanly: its custodian reports that end.
            Ok(FollowEnd::ReachedLiveTail | FollowEnd::Superseded) => {}
            Ok(FollowEnd::StopRequested) => {
                return Err(StartupRefusal::Stopped { actor: saga });
            }
            Err(failure) => return Err(refused(failure)),
        }
        let reader = worker.reader();
        let monitor = Arc::clone(&store.family.fault_monitor);
        let faults = FaultReporting {
            policy: monitor.default_policy(),
            monitor,
        };
        start_follower(saga, worker, faults, custody).await?;
        Ok(StartedSaga {
            saga: reader,
            queue,
        })
    }
}

impl<S, Backend, Codec, Reactions, Correlator> LogFollower
    for SagaWorker<S, Backend, Codec, Reactions, Correlator>
where
    S: Saga + Hosted,
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
    Reactions: ReactionList<S, Codec, Correlator>,
    Correlator: Send + Sync + 'static,
{
    async fn follow_until(mut self, stopped: impl Future<Output = ()> + Send) -> FollowerEnd {
        self.follow(FollowGoal::StopRequest, pin!(stopped))
            .await
            .into()
    }
}

impl From<Result<FollowEnd, CursorFailure>> for FollowerEnd {
    fn from(outcome: Result<FollowEnd, CursorFailure>) -> Self {
        match outcome {
            // A cursor told to follow until the stop request never ends at the live tail.
            Ok(FollowEnd::StopRequested | FollowEnd::ReachedLiveTail) => Self::StopRequested,
            Ok(FollowEnd::Superseded) => Self::Superseded,
            Err(CursorFailure { origin, cause }) => match origin {
                CursorFailureOrigin::Store => Self::StoreFault(cause),
                CursorFailureOrigin::Codec => Self::ReadSide,
                CursorFailureOrigin::Local => Self::Unusable(cause),
                CursorFailureOrigin::Panic => Self::Panicked(cause),
            },
        }
    }
}

/// A registration that hosts saga `S`.
pub(crate) trait ServesSaga<S: Saga + Hosted>: RegistrationSlot {
    fn saga(started: &Self::Started) -> &SagaRef<S>;
}

impl<S, Build, Binding, Entry, Store> ServesSaga<S>
    for DeferredRegistration<Build, Binding, Entry, Store>
where
    S: Saga + Hosted,
    Entry: ServesSaga<S>,
    Self: RegistrationSlot<Started = Entry::Started>,
{
    fn saga(started: &Self::Started) -> &SagaRef<S> {
        Entry::saga(started)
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
    Slot: ServesSaga<S>,
    Older: StartRegistrations,
{
    fn saga(running: &Self::Running) -> &SagaRef<S> {
        Slot::saga(&running.0)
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

impl<Hosting, Backend, Codec, Authority, Mig>
    HostedOn<ConfiguredStore<Backend, Codec, Authority, Mig>, Hosting>
    for HostedSaga<Hosting, Backend, Codec, Authority, Mig>
{
    fn hosted(store: &ConfiguredStore<Backend, Codec, Authority, Mig>, hosting: Hosting) -> Self {
        Self::new(store, hosting)
    }
}

/// Application builder extended with one deferred [`App::saga_with`] or
/// [`App::saga_built`] registration.
pub type DeferredSagaApp<
    Build,
    Hosting,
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
    HostedSaga<Hosting, Backend, Codec, Authority, Mig>,
    Actors,
    Store,
    Identity,
>;

/// An application extended with one saga on the store it was configured with.
type HostedOnStore<Hosting, Backend, Codec, Authority, Mig, Actors, Identity> = App<
    (HostedSaga<Hosting, Backend, Codec, Authority, Mig>, Actors),
    ConfiguredStore<Backend, Codec, Authority, Mig>,
    Identity,
>;

/// A deferred saga on the store `App` was configured with.
type DeferredOnStore<Build, Hosting, Backend, Codec, Authority, Mig, Actors, Identity> =
    DeferredSagaApp<
        Build,
        Hosting,
        Backend,
        Codec,
        Actors,
        ConfiguredStore<Backend, Codec, Authority, Mig>,
        Identity,
        Authority,
        Mig,
    >;

/// A deferred saga on the store `App` was configured with, built by `Builder`.
type BuiltOnStore<Builder, Indices, Hosting, Backend, Codec, Authority, Mig, Actors, Identity> =
    DeferredOnStore<
        BuiltBy<Builder, Indices>,
        Hosting,
        Backend,
        Codec,
        Authority,
        Mig,
        Actors,
        Identity,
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
    /// The commands of its events run as jobs of the queue the saga was given with
    /// [`SagaHosting::on_queue`]; without one this does not compile. The application hosts
    /// that queue here, so it is not registered again, and `job_queue::<Q, _>()` finds it.
    ///
    /// Startup hosts the queue and the saga's Entity family, claims the family's cursor and
    /// reacts to the whole backlog before any later registration starts, so a later actor
    /// reads a caught-up saga through [`StartupContext::saga`]. The queue takes up the
    /// backlog's commands as it reads those reactions. The cursor then follows new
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
    /// the cause on [`SagaRef::failure`]. An event the codec cannot decode or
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
            shutdown_budget: self.shutdown_budget,
        }
    }

    /// [`Self::saga`], built from a [`StartupContext`] over every earlier registration.
    pub fn saga_with<Hosting, Build>(
        self,
        build: Build,
    ) -> DeferredOnStore<Build, Hosting, Backend, Codec, Authority, Mig, Actors, Identity>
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
        self.deferred_entry(build)
    }

    /// [`Self::saga`], built by a named [`StartupBuilder`].
    ///
    /// The named counterpart of [`Self::saga_with`]. `Indices` is always inferred.
    pub fn saga_built<Builder, Indices>(
        self,
        builder: Builder,
    ) -> BuiltOnStore<
        Builder,
        Indices,
        Builder::Registration,
        Backend,
        Codec,
        Authority,
        Mig,
        Actors,
        Identity,
    >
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
        self.deferred_entry(BuiltBy::new(builder))
    }
}
