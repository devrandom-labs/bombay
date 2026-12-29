//! Durable job queues hosted on an application's store.

use core::any::type_name;
use core::convert::Infallible;
use core::future::Future;
use core::marker::PhantomData;
use core::num::NonZeroU32;
use core::pin::pin;
use std::sync::Arc;

use mnesis_store::JsonCodec;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::follower::{FaultReporting, FollowerEnd, LogFollower, StopTurn, start_follower};
use super::identity::{AppIdentity, ApplicationIdentity};
use super::registration::{EntryKey, Registration, StartEntry, StartupError, StartupRefusal};
use super::state_table::{ServedTable, TableOpening};
use super::store_claim::StoreClaim;
use super::store_state::HasStore;
use super::{Custody, OpenApp};
use crate::durable::job::{
    InvalidJobQueue, JobIntake, JobIntakeRefusal, JobQueue, JobQueueContext, JobQueueHosting,
    JobQueueKeys, JobRunner, JobSources, OpenedIntake, OpenedJobQueue,
};
use crate::durable::mnesis_port::FamilyPort;
use crate::durable::projection::worker::{FollowEnd, FollowGoal};
use crate::durable::state_table::TableCapacityOverflow;
use crate::durable::{
    ConfiguredStore, DurableStoreBackend, NoMigration, SharedError, StoreFaultEscalation,
};
use crate::ports::job::{JobQueueName, JobQueueSchema, JobWorker};

/// What an application deduplicates by: the [`JobQueue`] of schema `Q`.
pub(crate) struct JobQueueSlotKey<Q>(PhantomData<fn() -> Q>);

/// Why a job queue did not start.
#[derive(Debug, thiserror::Error)]
pub enum JobQueueRefusal {
    /// Its name, sources or limits cannot be used.
    #[error(transparent)]
    Invalid(#[from] InvalidJobQueue),
    /// An earlier registration hosts a queue of the same name.
    #[error("job queue `{}` is hosted already by schema `{first}`", name.as_str())]
    DuplicateQueue {
        /// The name both use.
        name: JobQueueName,
        /// The earlier queue's schema type.
        first: &'static str,
    },
    /// Another registration writes the table that holds the queue's rows.
    #[error("the job queue's table is claimed already by `{owner}`")]
    TableClaimed {
        /// The type that registration was made by.
        owner: &'static str,
    },
    /// The callers' requests and the running jobs need more slots than a table can have.
    #[error("{callers} caller slots and {running} running jobs are too many for one queue")]
    TooManySlots {
        /// The application's mailbox capacity, which bounds the callers' requests.
        callers: usize,
        /// The queue's [`max_running`](JobQueueHosting::max_running).
        running: usize,
    },
    /// The log already holds events, and the hosting does not say what to do about them.
    #[error(
        "the log already holds events and the job queue has no checkpoint; choose `.intake_start(IntakeStart::Beginning)` to run their jobs or `.intake_start(IntakeStart::Head)` to skip them"
    )]
    IntakeStartRequired,
    /// The stored intake checkpoint was written by a version this one cannot continue.
    #[error(
        "the job queue's intake checkpoint has schema {stored}, this version writes {expected}"
    )]
    IntakeSchema {
        /// The schema of the stored checkpoint.
        stored: NonZeroU32,
        /// The schema this version writes.
        expected: NonZeroU32,
    },
    /// The intake did not turn the log's backlog into jobs.
    #[error("the job queue did not catch up with the log")]
    CatchUp(#[source] SharedError),
}

impl From<TableCapacityOverflow> for JobQueueRefusal {
    fn from(overflow: TableCapacityOverflow) -> Self {
        let TableCapacityOverflow { callers, running } = overflow;
        Self::TooManySlots { callers, running }
    }
}

impl From<JobIntakeRefusal> for JobQueueRefusal {
    fn from(refusal: JobIntakeRefusal) -> Self {
        match refusal {
            JobIntakeRefusal::StartRequired => Self::IntakeStartRequired,
            JobIntakeRefusal::Schema { stored, expected } => {
                Self::IntakeSchema { stored, expected }
            }
            JobIntakeRefusal::Failed(failure) => Self::CatchUp(failure.cause),
        }
    }
}

/// One queue about to be hosted on the store of `store_family`.
pub(super) struct QueueOpening<'app, Hosting, Backend, Codec, Authority, Mig> {
    pub(super) store_family: &'app Arc<FamilyPort<Backend, Codec, Authority, Mig>>,
    pub(super) hosting: Hosting,
}

impl<Q, Worker, Sources, Backend, Codec, Authority, Mig>
    QueueOpening<'_, JobQueueHosting<Q, Worker, Sources>, Backend, Codec, Authority, Mig>
where
    Q: JobQueueSchema<Payload: Serialize + DeserializeOwned>,
    Worker: JobWorker<Q>,
    Sources: JobSources<Q, Codec>,
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    /// Turn the log's backlog into jobs, then run jobs and follow the log under
    /// supervised custodians.
    ///
    /// The table's custodian starts first and so retires last: a runner that stops still
    /// settles the jobs it finished.
    pub(super) async fn host(self, custody: &mut Custody) -> Result<JobQueue<Q>, StartupRefusal> {
        let Self {
            store_family,
            hosting,
        } = self;
        let schema = type_name::<Q>();
        let monitor = Arc::clone(&store_family.fault_monitor);
        custody.attach_store_fault_monitor(&monitor);
        let policy = queue_policy(&hosting, store_family);
        let keys = queue_keys::<Q, _, _, _, _>(store_family)?;
        let capacity = hosting
            .table_capacity(custody.host().mailbox_capacity)
            .map_err(refused::<Q, _>)?;
        let ServedTable { callers, runner } = TableOpening {
            label: schema,
            store: store_family.store.clone(),
            table: keys.table.clone(),
            policy,
            monitor: Arc::clone(&monitor),
            capacity,
        }
        .serve(custody)
        .await?;
        let OpenedJobQueue {
            queue,
            intake,
            runner,
        } = hosting
            .open(JobQueueContext {
                store: store_family.store.clone(),
                codec: Arc::clone(&store_family.codec),
                streams: &store_family.streams,
                keys,
                callers,
                runner,
                drain: custody.drain_window(),
            })
            .map_err(refused::<Q, _>)?;

        let mut stop = pin!(custody.shutdown_signal().resolved());
        let opened = intake.open(stop.as_mut()).await.map_err(refused::<Q, _>)?;
        let following = match opened {
            OpenedIntake::NoSources => None,
            OpenedIntake::Stopped => return Err(StartupRefusal::Stopped { actor: schema }),
            OpenedIntake::Following(mut intake) => {
                match intake.follow(FollowGoal::LiveTail, stop.as_mut()).await {
                    Ok(FollowEnd::ReachedLiveTail) => Some(intake),
                    Ok(FollowEnd::StopRequested) => {
                        return Err(StartupRefusal::Stopped { actor: schema });
                    }
                    Err(failure) => {
                        return Err(refused::<Q, _>(JobQueueRefusal::CatchUp(failure.cause)));
                    }
                }
            }
        };
        if let Some(intake) = following {
            let faults = FaultReporting {
                monitor: Arc::clone(&monitor),
                policy,
            };
            start_follower(schema, *intake, faults, custody).await?;
        }
        // The worker's name tells the runner apart from the queue's intake.
        start_follower(
            type_name::<Worker>(),
            runner,
            FaultReporting { monitor, policy },
            custody,
        )
        .await?;
        Ok(queue)
    }
}

fn refused<Q, Refusal: Into<JobQueueRefusal>>(refusal: Refusal) -> StartupRefusal {
    StartupRefusal::JobQueue {
        queue: type_name::<Q>(),
        refusal: refusal.into(),
    }
}

/// The durable names of queue `Q` in this store, or why it cannot be hosted.
pub(super) fn queue_keys<Q, Backend, Codec, Authority, Mig>(
    store_family: &FamilyPort<Backend, Codec, Authority, Mig>,
) -> Result<JobQueueKeys, StartupRefusal>
where
    Q: JobQueueSchema,
{
    JobQueueKeys::of_schema::<Q, _>(&store_family.streams).map_err(refused::<Q, _>)
}

/// What queue `Q` claims in this store. A queue without valid names claims
/// nothing: its check refuses it before anything starts.
pub(super) fn queue_claim<Q, Backend, Codec, Authority, Mig>(
    store_family: &FamilyPort<Backend, Codec, Authority, Mig>,
) -> Option<StoreClaim>
where
    Q: JobQueueSchema,
{
    JobQueueKeys::of_schema::<Q, _>(&store_family.streams)
        .ok()
        .map(|keys| StoreClaim::JobQueue {
            queue: type_name::<Q>(),
            keys,
        })
}

/// The policy that governs the storage faults of `hosting`'s queue.
pub(super) fn queue_policy<Q, Worker, Sources, Backend, Codec, Authority, Mig>(
    hosting: &JobQueueHosting<Q, Worker, Sources>,
    store_family: &FamilyPort<Backend, Codec, Authority, Mig>,
) -> StoreFaultEscalation
where
    Q: JobQueueSchema,
{
    hosting
        .configured_fault_escalation()
        .unwrap_or_else(|| store_family.fault_monitor.default_policy())
}

impl<Q, Sources, Backend, Codec> LogFollower for JobIntake<Q, Sources, Backend, Codec>
where
    Q: JobQueueSchema<Payload: Serialize>,
    Sources: JobSources<Q, Codec>,
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
{
    /// A running job of an Entity's own is applied only once the intake absorbed that
    /// Entity's events.
    const STOP_TURN: StopTurn = StopTurn::AfterLater;

    async fn follow_until(mut self, stopped: impl Future<Output = ()> + Send) -> FollowerEnd {
        self.follow(FollowGoal::StopRequest, pin!(stopped))
            .await
            .into()
    }
}

impl<Q, Worker> LogFollower for JobRunner<Q, Worker>
where
    Q: JobQueueSchema<Payload: DeserializeOwned>,
    Worker: JobWorker<Q>,
{
    async fn follow_until(self, stopped: impl Future<Output = ()> + Send) -> FollowerEnd {
        self.run(pin!(stopped)).await.into()
    }
}

/// One job queue, hosted on one store.
pub(crate) struct HostedJobQueue<
    Q: JobQueueSchema,
    Worker,
    Sources,
    Backend,
    Codec = JsonCodec,
    Authority = Infallible,
    Mig = NoMigration,
> {
    store_family: Arc<FamilyPort<Backend, Codec, Authority, Mig>>,
    hosting: JobQueueHosting<Q, Worker, Sources>,
}

impl<Q, Worker, Sources, Backend, Codec, Authority, Mig>
    HostedJobQueue<Q, Worker, Sources, Backend, Codec, Authority, Mig>
where
    Q: JobQueueSchema,
{
    fn new(
        store: &ConfiguredStore<Backend, Codec, Authority, Mig>,
        hosting: JobQueueHosting<Q, Worker, Sources>,
    ) -> Self {
        Self {
            store_family: Arc::clone(&store.family),
            hosting,
        }
    }
}

impl<Q, Worker, Sources, Backend, Codec, Authority, Mig, Identity> Registration<Identity>
    for HostedJobQueue<Q, Worker, Sources, Backend, Codec, Authority, Mig>
where
    Q: JobQueueSchema<Payload: Serialize + DeserializeOwned>,
    Worker: JobWorker<Q>,
    Sources: JobSources<Q, Codec>,
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
    Identity: AppIdentity,
{
    type Started = JobQueue<Q>;
}

impl<Q, Worker, Sources, Backend, Codec, Authority, Mig, Identity> StartEntry<Identity>
    for HostedJobQueue<Q, Worker, Sources, Backend, Codec, Authority, Mig>
where
    Q: JobQueueSchema<Payload: Serialize + DeserializeOwned>,
    Worker: JobWorker<Q>,
    Sources: JobSources<Q, Codec>,
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
    Identity: AppIdentity,
{
    fn keys() -> Vec<EntryKey> {
        vec![EntryKey::of::<JobQueueSlotKey<Q>>()]
    }

    fn check(&self) -> Result<(), StartupRefusal> {
        queue_keys::<Q, _, _, _, _>(&self.store_family).map(drop)
    }

    fn store_claims(&self) -> Vec<StoreClaim> {
        queue_claim::<Q, _, _, _, _>(&self.store_family)
            .into_iter()
            .collect()
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &mut Identity::Opened,
    ) -> Result<Self::Started, StartupRefusal> {
        QueueOpening {
            store_family: &self.store_family,
            hosting: self.hosting,
        }
        .host(custody)
        .await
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
    /// Host a job queue on this application's store.
    ///
    /// It returns once every event of the queue's sources that is already in the log
    /// became its jobs. The first start on a store that
    /// holds events needs [`JobQueueHosting::intake_start`]. From then on every process
    /// that hosts the queue runs its due jobs, and one of them at a time runs any one job.
    ///
    /// Shutdown stops claiming jobs, lets the running ones finish for a short time and
    /// leaves the rest to their leases, so another process or the next start runs them
    /// again.
    ///
    /// # Errors
    /// As [`OpenApp::actor`].
    pub async fn job_queue<Q, Worker, Sources>(
        &mut self,
        hosting: JobQueueHosting<Q, Worker, Sources>,
    ) -> Result<JobQueue<Q>, StartupError>
    where
        Q: JobQueueSchema<Payload: Serialize + DeserializeOwned>,
        Worker: JobWorker<Q>,
        Sources: JobSources<Q, Codec>,
    {
        let hosted = HostedJobQueue::new(&self.store.configured, hosting);
        self.start(hosted).await
    }
}
