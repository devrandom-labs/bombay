//! Durable job queues hosted on an application's store ([`App::job_queue`]).

use core::any::type_name;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::num::NonZeroU32;
use core::pin::pin;
use std::sync::Arc;

use behavior::{Here, Inside};
use mnesis_store::JsonCodec;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::custody::StoreClaim;
use super::follower::{FaultReporting, FollowerEnd, LogFollower, StopTurn, start_follower};
use super::identity::{AppIdentity, ApplicationIdentity};
use super::registration::{
    RegistrationSlot, Registrations, Standalone, StartEntry, StartRegistrations, StartupRefusal,
};
use super::startup_context::{
    DeferredEntryApp, DeferredRegistration, HostedOn, StartupContext, StoreHosting,
};
use super::state_table::{ServedTable, TableOpening};
use super::subsystem::{BuiltBy, StartupBuilder};
use super::{App, Custody, PreparedApp, RunningApp};
use crate::durable::fault_escalation::needs_fault_withdrawal;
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

/// Compile-time lookup key for a hosted [`JobQueue`] of schema `Q`.
pub struct JobQueueSlotKey<Q>(PhantomData<fn() -> Q>);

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

/// One job queue registered on an application by [`App::job_queue`].
pub struct HostedJobQueue<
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

impl<Q, Worker, Sources, Backend, Codec, Authority, Mig> fmt::Debug
    for HostedJobQueue<Q, Worker, Sources, Backend, Codec, Authority, Mig>
where
    Q: JobQueueSchema,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HostedJobQueue")
            .field("hosting", &self.hosting)
            .finish_non_exhaustive()
    }
}

impl<Q, Worker, Sources, Backend, Codec, Authority, Mig> RegistrationSlot
    for HostedJobQueue<Q, Worker, Sources, Backend, Codec, Authority, Mig>
where
    Q: JobQueueSchema<Payload: Serialize + DeserializeOwned>,
    Worker: JobWorker<Q>,
    Sources: JobSources<Q, Codec>,
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    type Key = JobQueueSlotKey<Q>;
    type Started = JobQueue<Q>;
    type Start = Standalone;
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
    fn check(&self) -> Result<(), StartupRefusal> {
        queue_keys::<Q, _, _, _, _>(&self.store_family).map(drop)
    }

    fn needs_fault_withdrawal(&self) -> bool {
        needs_fault_withdrawal(queue_policy(&self.hosting, &self.store_family))
    }

    fn store_claims(&self) -> Vec<StoreClaim> {
        queue_claim::<Q, _, _, _, _>(&self.store_family)
            .into_iter()
            .collect()
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &Identity::Running,
    ) -> Result<Self::Started, StartupRefusal> {
        QueueOpening {
            store_family: &self.store_family,
            hosting: self.hosting,
        }
        .host(custody)
        .await
    }
}

/// A registration that hosts queue `Q`: the queue's own, or the one of a saga whose
/// commands it runs.
pub(crate) trait ServesQueue<Q: JobQueueSchema>: RegistrationSlot {
    fn queue(started: &Self::Started) -> &JobQueue<Q>;
}

impl<Q, Worker, Sources, Backend, Codec, Authority, Mig> ServesQueue<Q>
    for HostedJobQueue<Q, Worker, Sources, Backend, Codec, Authority, Mig>
where
    Q: JobQueueSchema<Payload: Serialize + DeserializeOwned>,
    Worker: JobWorker<Q>,
    Sources: JobSources<Q, Codec>,
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    fn queue(started: &Self::Started) -> &JobQueue<Q> {
        started
    }
}

impl<Q, Build, Binding, Entry, Store> ServesQueue<Q>
    for DeferredRegistration<Build, Binding, Entry, Store>
where
    Q: JobQueueSchema,
    Entry: ServesQueue<Q>,
    Self: RegistrationSlot<Started = Entry::Started>,
{
    fn queue(started: &Self::Started) -> &JobQueue<Q> {
        Entry::queue(started)
    }
}

/// Registrations that host job queue `Q`, at position `Index`, on any store.
///
/// The compiler infers `Index`; write `app.job_queue::<Q, _>()`. A saga's queue is found
/// the same way.
#[diagnostic::on_unimplemented(
    message = "job queue `{Q}` was not registered on this `App`",
    label = "`{Q}` is not among these registrations",
    note = "register it with `App::new().store(store).job_queue(...)`, or with the saga it serves, before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads a started job queue out of the registration list"
)]
pub trait HasJobQueue<Q: JobQueueSchema, Index>: SelectJobQueue<Q, Index> {}

impl<Q: JobQueueSchema, Index, Actors: SelectJobQueue<Q, Index>> HasJobQueue<Q, Index> for Actors {}

#[diagnostic::on_unimplemented(
    message = "job queue `{Q}` was not registered on this `App`",
    label = "`{Q}` is not among these registrations",
    note = "register it with `App::new().store(store).job_queue(...)`, or with the saga it serves, before `start`"
)]
pub(crate) trait SelectJobQueue<Q: JobQueueSchema, Index>: StartRegistrations {
    fn job_queue(running: &Self::Running) -> &JobQueue<Q>;
}

impl<Q, Slot, Older> SelectJobQueue<Q, Here> for (Slot, Older)
where
    Q: JobQueueSchema,
    Slot: ServesQueue<Q>,
    Older: StartRegistrations,
{
    fn job_queue(running: &Self::Running) -> &JobQueue<Q> {
        Slot::queue(&running.0)
    }
}

impl<Q, Index, Slot, Older> SelectJobQueue<Q, Inside<Index>> for (Slot, Older)
where
    Q: JobQueueSchema,
    Slot: RegistrationSlot,
    Older: SelectJobQueue<Q, Index>,
{
    fn job_queue(running: &Self::Running) -> &JobQueue<Q> {
        Older::job_queue(&running.1)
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
    /// The [`JobQueue`] of schema `Q`: `app.job_queue::<Payments, _>()`.
    #[must_use]
    pub fn job_queue<Q, Index>(&self) -> JobQueue<Q>
    where
        Q: JobQueueSchema,
        Actors: HasJobQueue<Q, Index>,
    {
        Actors::job_queue(&self.actors).clone()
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
    /// The [`JobQueue`] of schema `Q`, already running jobs.
    #[must_use]
    pub fn job_queue<Q, Index>(&self) -> JobQueue<Q>
    where
        Q: JobQueueSchema,
        Actors: HasJobQueue<Q, Index>,
    {
        self.inner.job_queue::<Q, Index>()
    }
}

impl<Actors: Registrations<Identity>, Store, Identity: ApplicationIdentity>
    StartupContext<'_, Actors, Store, Identity>
{
    /// The [`JobQueue`] of an earlier registered schema `Q`.
    #[must_use]
    pub fn job_queue<Q, Index>(&self) -> JobQueue<Q>
    where
        Q: JobQueueSchema,
        Actors: HasJobQueue<Q, Index>,
    {
        Actors::job_queue(self.actors).clone()
    }
}

impl<Q, Worker, Sources, Backend, Codec, Authority, Mig>
    HostedOn<ConfiguredStore<Backend, Codec, Authority, Mig>, JobQueueHosting<Q, Worker, Sources>>
    for HostedJobQueue<Q, Worker, Sources, Backend, Codec, Authority, Mig>
where
    Q: JobQueueSchema,
{
    fn hosted(
        store: &ConfiguredStore<Backend, Codec, Authority, Mig>,
        hosting: JobQueueHosting<Q, Worker, Sources>,
    ) -> Self {
        Self::new(store, hosting)
    }
}

/// Application builder extended with one deferred [`App::job_queue_with`] or
/// [`App::job_queue_built`] registration.
pub type DeferredJobQueueApp<Build, Entry, Actors, Store, Identity> =
    DeferredEntryApp<Build, StoreHosting, Entry, Actors, Store, Identity>;

/// An application extended with one queue on the store it was configured with.
type HostedQueueOnStore<Q, Worker, Sources, Backend, Codec, Authority, Mig, Actors, Identity> = App<
    (
        HostedJobQueue<Q, Worker, Sources, Backend, Codec, Authority, Mig>,
        Actors,
    ),
    ConfiguredStore<Backend, Codec, Authority, Mig>,
    Identity,
>;

/// A deferred queue on the store `App` was configured with.
type DeferredQueueOnStore<
    Build,
    Q,
    Worker,
    Sources,
    Backend,
    Codec,
    Authority,
    Mig,
    Actors,
    Identity,
> = DeferredJobQueueApp<
    Build,
    HostedJobQueue<Q, Worker, Sources, Backend, Codec, Authority, Mig>,
    Actors,
    ConfiguredStore<Backend, Codec, Authority, Mig>,
    Identity,
>;

/// A deferred queue on the store `App` was configured with, built by `Builder`.
type BuiltQueueOnStore<
    Builder,
    Indices,
    Q,
    Worker,
    Sources,
    Backend,
    Codec,
    Authority,
    Mig,
    Actors,
    Identity,
> = DeferredQueueOnStore<
    BuiltBy<Builder, Indices>,
    Q,
    Worker,
    Sources,
    Backend,
    Codec,
    Authority,
    Mig,
    Actors,
    Identity,
>;

impl<Actors, Backend, Codec, Authority, Mig, Identity>
    App<Actors, ConfiguredStore<Backend, Codec, Authority, Mig>, Identity>
where
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    /// Host a job queue on this application's store.
    ///
    /// Startup turns every event of the queue's sources that is already in the log into
    /// its jobs before any later registration starts. The first start on a store that
    /// holds events needs [`JobQueueHosting::intake_start`]. From then on every process
    /// that hosts the queue runs its due jobs, and one of them at a time runs any one job.
    ///
    /// Shutdown stops claiming jobs, lets the running ones finish for a short time and
    /// leaves the rest to their leases, so another process or the next start runs them
    /// again.
    #[allow(
        private_bounds,
        reason = "only a queue's own intake reads its source list"
    )]
    pub fn job_queue<Q, Worker, Sources>(
        self,
        hosting: JobQueueHosting<Q, Worker, Sources>,
    ) -> HostedQueueOnStore<Q, Worker, Sources, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        Q: JobQueueSchema<Payload: Serialize + DeserializeOwned>,
        Worker: JobWorker<Q>,
        Sources: JobSources<Q, Codec>,
    {
        App {
            actors: (HostedJobQueue::new(&self.store, hosting), self.actors),
            store: self.store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
            shutdown_budget: self.shutdown_budget,
        }
    }

    /// [`Self::job_queue`], built from a [`StartupContext`] over every earlier
    /// registration, whose handles its worker can then hold.
    #[allow(
        private_bounds,
        reason = "only a queue's own intake reads its source list"
    )]
    pub fn job_queue_with<Q, Worker, Sources, Build>(
        self,
        build: Build,
    ) -> DeferredQueueOnStore<
        Build,
        Q,
        Worker,
        Sources,
        Backend,
        Codec,
        Authority,
        Mig,
        Actors,
        Identity,
    >
    where
        Q: JobQueueSchema<Payload: Serialize + DeserializeOwned>,
        Worker: JobWorker<Q>,
        Sources: JobSources<Q, Codec>,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Build: FnOnce(
                &StartupContext<
                    '_,
                    <Actors as Registrations<Identity>>::Entries,
                    ConfiguredStore<Backend, Codec, Authority, Mig>,
                    Identity,
                >,
            ) -> JobQueueHosting<Q, Worker, Sources>
            + Send
            + 'static,
    {
        self.deferred_entry(build)
    }

    /// [`Self::job_queue`], built by a named [`StartupBuilder`].
    ///
    /// The named counterpart of [`Self::job_queue_with`]. `Indices` is always inferred.
    #[allow(
        private_bounds,
        reason = "only a queue's own intake reads its source list"
    )]
    pub fn job_queue_built<Q, Worker, Sources, Builder, Indices>(
        self,
        builder: Builder,
    ) -> BuiltQueueOnStore<
        Builder,
        Indices,
        Q,
        Worker,
        Sources,
        Backend,
        Codec,
        Authority,
        Mig,
        Actors,
        Identity,
    >
    where
        Q: JobQueueSchema<Payload: Serialize + DeserializeOwned>,
        Worker: JobWorker<Q>,
        Sources: JobSources<Q, Codec>,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Builder: StartupBuilder<
                Actors,
                ConfiguredStore<Backend, Codec, Authority, Mig>,
                Identity,
                Indices,
                Registration = JobQueueHosting<Q, Worker, Sources>,
            >,
        Indices: 'static,
    {
        self.deferred_entry(BuiltBy::new(builder))
    }
}
