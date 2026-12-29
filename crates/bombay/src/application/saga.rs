//! Sagas hosted on an application's store.

use core::any::type_name;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::pin;
use std::sync::Arc;

use mnesis::Saga;
use mnesis_store::JsonCodec;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::aggregate::{AggregateHosting, family_claim};
use super::follower::{FaultReporting, FollowerEnd, LogFollower, start_follower};
use super::identity::{AppIdentity, ApplicationIdentity};
use super::job_queue::{QueueOpening, queue_claim, queue_keys};
use super::registration::{EntryKey, Registration, StartEntry, StartupError, StartupRefusal};
use super::store_claim::StoreClaim;
use super::store_state::HasStore;
use super::{Custody, OpenApp};
use crate::durable::job::{JobQueue, JobQueueHosting, JobSources};
use crate::durable::migration::MigrationSupport;
use crate::durable::mnesis_port::{IdOf, Streams};
use crate::durable::placement::Assignments;
use crate::durable::projection::family_partition;
use crate::durable::replay::SnapshotPolicy;
use crate::durable::saga::cursor::{CursorKeys, claim_cursor, vacate_cursor};
use crate::durable::saga::hosting::SagaSettings;
use crate::durable::saga::reaction::{ReactionList, ambiguous_source};
use crate::durable::saga::worker::{
    CursorFailure, CursorFailureOrigin, FollowEnd, FollowGoal, SagaSource, SagaWorker,
};
use crate::durable::{
    ConfiguredStore, DurabilityMode, DurableStoreBackend, EventCodec, Hosted, NoMigration,
    SagaHosting, SagaRef, SharedError,
};
use crate::ports::identity::ProtocolName;
use crate::ports::job::{JobQueueSchema, JobWorker};
use crate::terminal::ShutdownReport;

/// The key a saga is deduplicated by: its saga type.
pub(crate) struct SagaSlotKey<S>(PhantomData<fn() -> S>);

/// One saga, hosted on one store.
///
/// `Hosting` is the saga's complete [`SagaHosting`].
pub(crate) struct HostedSaga<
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
fn family_hosting<S: Hosted>(saga: S, settings: &SagaSettings) -> AggregateHosting<S> {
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

impl<S, Q, Worker, Sources, Reactions, Correlator, Snap, Backend, Codec, Authority, Mig, Identity>
    Registration<Identity>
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
    type Started = SagaWithQueue<S, Q>;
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
    fn keys() -> Vec<EntryKey> {
        vec![EntryKey::of::<SagaSlotKey<S>>()]
    }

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
        identity: &mut Identity::Opened,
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
        let lock = keys.lock.clone();
        let drain = custody.drain_window();
        let started = async {
            let family = family_hosting(process, &settings)
                .with_snapshot_policy(snapshots)
                .hosted_on(&store);
            let entities = StartEntry::<Identity>::start(family, custody, identity).await?;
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
            Ok(reader)
        }
        .await;
        let reader = match started {
            Ok(reader) => reader,
            Err(refusal) => {
                // The cursor's earlier owner may stand by: let it react on.
                let vacating = vacate_cursor(&store.family.store, &lock, epoch);
                let _recorded = drain.finish(vacating).await;
                return Err(refusal);
            }
        };
        Ok(SagaWithQueue {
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

/// A started saga and the queue that runs its commands.
pub struct SagaWithQueue<S: Saga + Hosted, Q: JobQueueSchema> {
    /// The saga's cursor and instances.
    pub saga: SagaRef<S>,
    /// The queue its commands run on.
    pub queue: JobQueue<Q>,
}

impl<S: Saga + Hosted, Q: JobQueueSchema> fmt::Debug for SagaWithQueue<S, Q> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SagaWithQueue")
            .field("saga", &type_name::<S>())
            .field("queue", &type_name::<Q>())
            .finish_non_exhaustive()
    }
}

/// A complete [`SagaHosting`]: the saga, its queue and its reactions.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a complete `SagaHosting`",
    note = "name the queue that runs the saga's commands with `SagaHosting::on_queue`"
)]
pub trait QueuedSagaHosting {
    /// The saga.
    type Saga: Saga + Hosted;
    /// The schema of the queue its commands run on.
    type Queue: JobQueueSchema;
}

impl<S, Q, Worker, Sources, Reactions, Correlator, Snap> QueuedSagaHosting
    for SagaHosting<S, JobQueueHosting<Q, Worker, Sources>, Reactions, Correlator, Snap>
where
    S: Saga + Hosted,
    Q: JobQueueSchema,
{
    type Saga = S;
    type Queue = Q;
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
    /// Host a saga on this application's store.
    ///
    /// The commands of its events run as jobs of the queue the saga was given with
    /// [`SagaHosting::on_queue`]; without one this does not compile. The application hosts
    /// that queue here, so it is not registered again; [`Self::saga_with_queue`] returns
    /// its handle too.
    ///
    /// It returns once the queue and the saga's Entity family are hosted, the family's
    /// cursor is claimed and the whole backlog is reacted to, so whatever starts later
    /// reads a caught-up saga. The queue takes up the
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
    /// and stands by. It claims the cursor back once that process shuts down or its
    /// startup is refused. A process that crashed keeps the cursor until another start
    /// claims it.
    ///
    /// Any error or panic that no retry resolves stops only this cursor. It publishes
    /// [`SagaCursorStatus::Failed`](crate::durable::SagaCursorStatus::Failed) and records
    /// the cause on [`SagaRef::failure`]. An event the codec cannot decode or
    /// encode leaves shutdown clean; every other cause makes it unclean. Only a store
    /// fault follows the store's
    /// [`StoreFaultEscalation`](crate::durable::StoreFaultEscalation).
    ///
    /// # Errors
    /// As [`OpenApp::actor`].
    pub async fn saga<Hosting>(
        &mut self,
        hosting: Hosting,
    ) -> Result<SagaRef<Hosting::Saga>, StartupError>
    where
        Hosting: QueuedSagaHosting,
        HostedSaga<Hosting, Backend, Codec, Authority, Mig>:
            StartEntry<IdentityState, Started = SagaWithQueue<Hosting::Saga, Hosting::Queue>>,
    {
        self.saga_with_queue(hosting)
            .await
            .map(|started| started.saga)
    }

    /// [`Self::saga`], with the handle of the queue that runs the saga's commands.
    ///
    /// # Errors
    /// As [`OpenApp::actor`].
    pub async fn saga_with_queue<Hosting>(
        &mut self,
        hosting: Hosting,
    ) -> Result<SagaWithQueue<Hosting::Saga, Hosting::Queue>, StartupError>
    where
        Hosting: QueuedSagaHosting,
        HostedSaga<Hosting, Backend, Codec, Authority, Mig>:
            StartEntry<IdentityState, Started = SagaWithQueue<Hosting::Saga, Hosting::Queue>>,
    {
        let hosted = HostedSaga::new(&self.store.configured, hosting);
        self.start(hosted).await
    }
}
