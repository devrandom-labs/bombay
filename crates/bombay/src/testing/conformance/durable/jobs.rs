//! The conformance job queue: its schema, event source, clock and recording
//! worker, and the phase runner that hosts it beside [`LedgerAccount`].

use core::convert::Infallible;
use core::error::Error;
use core::fmt;
use core::future::pending;
use core::num::NonZeroU32;
use core::time::Duration;

use mnesis_store::table::{
    CommittedBatch, ExpectedEntry, ExpiryTick, ScanLimit, StateTableStore, TableBatch, TableEntry,
    TableError, TableKey, TableRange, TableRejection,
};
use mnesis_store::{Store, StreamKey};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, timeout};

use crate::application::{App, RunningApp, ShutdownBudget, StartupError};
use crate::domain::durable::JobPhase;
use crate::durable::mnesis_port::Streams;
use crate::durable::state_table::resolve_projected_table_key;
use crate::durable::{
    DurableStoreBackend, Entities, IntakeStart, JobChange, JobDraft, JobQueue, JobQueueError,
    JobQueueHosting, JobSource, JobStatus, ProjectedEvent, SharedError,
};
use crate::ports::job::{
    JobAttempt, JobDelivery, JobId, JobOrigin, JobOutcome, JobPeriod, JobQueueName, JobQueueSchema,
    JobSchedule, JobTimings, JobWorker, ManualPersistentClock, MissedTicks, Occurrence,
    PersistentTimestamp, PriorAttempt, RetryPolicy, UniqueKey,
};

use super::commit_fault::{CommitFaultController, CommitFaultStore};
use super::model::{LedgerAccount, LedgerEvent, TimerPlan};
use super::{
    DurableConformanceFailure, DurableInstance, DurableLaw, LawResult, finish_phase,
    invariant_violated, setup_failure, unexpected_outcome,
};

/// Longest a law waits for the queue. The runner looks at the clock at least
/// once a second, so a working queue answers well within this.
const QUEUE_PATIENCE: Duration = Duration::from_secs(5);
const POLL_PAUSE: Duration = Duration::from_millis(10);
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a phase may take to stop. One whose worker hangs takes nearly all of what
/// the store reserve leaves.
const PHASE_STOP: Duration = Duration::from_secs(13);
const PHASE_STORE_RESERVE: Duration = Duration::from_secs(10);
const ATTEMPT_LOG_CAPACITY: usize = 64;
const ROW_SCAN_LIMIT: usize = 64;
const JOB_ROW_PREFIX: &[u8] = b"j/";

/// Attempts a conformance job may spend.
pub(super) const MAX_ATTEMPTS: NonZeroU32 = const { NonZeroU32::MIN.saturating_add(2) };

/// The first instant of every conformance clock.
pub(super) const CLOCK_START: u64 = 1_000_000;

// =============================================================================
// Queue Schema and Event Source
// =============================================================================

pub(super) struct LedgerQueue;

impl JobQueueSchema for LedgerQueue {
    const NAME: &'static str = "conformance-ledger";
    type Payload = LedgerTask;
}

/// What one conformance job carries.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct LedgerTask {
    pub(super) amount: u64,
}

pub(super) struct LedgerJobs;

impl TimerPlan {
    const fn schedule(self) -> JobSchedule {
        match self {
            Self::Once { due } => JobSchedule::At(PersistentTimestamp::from_unix_millis(due)),
            Self::SkippingMissed { first, period } => JobSchedule::Every {
                first: PersistentTimestamp::from_unix_millis(first),
                period: JobPeriod::from_millis(period),
                missed: MissedTicks::Skip,
            },
            Self::ReplayingMissed {
                first,
                period,
                limit,
            } => JobSchedule::Every {
                first: PersistentTimestamp::from_unix_millis(first),
                period: JobPeriod::from_millis(period),
                missed: MissedTicks::Replay { limit },
            },
        }
    }
}

impl JobSource<LedgerQueue> for LedgerJobs {
    type Event = LedgerEvent;

    fn accepts(&self, _stream: &StreamKey, event_type: &str) -> bool {
        matches!(event_type, "TransfersOrdered" | "TimerSet" | "TimerCleared")
    }

    fn changes(
        &self,
        event: &ProjectedEvent<LedgerEvent>,
    ) -> impl IntoIterator<Item = JobChange<LedgerQueue>> {
        match event.event {
            LedgerEvent::Credited(_) | LedgerEvent::Debited(_) => Vec::new(),
            LedgerEvent::TransfersOrdered { first, second } => Vec::from(
                [first, second]
                    .map(|amount| JobChange::Enqueue(JobDraft::new(LedgerTask { amount }))),
            ),
            // A stream key too long to be a unique key asks for no timer, and the
            // law that set it then finds no row.
            LedgerEvent::TimerSet { amount, plan } => timer_key(&event.stream)
                .map(|key| {
                    JobChange::Enqueue(
                        JobDraft::new(LedgerTask { amount })
                            .scheduled(plan.schedule())
                            .unique(key),
                    )
                })
                .into_iter()
                .collect(),
            LedgerEvent::TimerCleared => timer_key(&event.stream)
                .map(JobChange::Cancel)
                .into_iter()
                .collect(),
        }
    }
}

fn timer_key(stream: &StreamKey) -> Option<UniqueKey> {
    UniqueKey::new(stream.as_bytes()).ok()
}

// =============================================================================
// Clock and Recording Worker
// =============================================================================

/// A wall clock that moves only when a law moves it. Clones share the instant,
/// so it survives a reopen the way real time does.
pub(super) fn conformance_clock() -> ManualPersistentClock {
    ManualPersistentClock::starting_at(PersistentTimestamp::from_unix_millis(CLOCK_START))
}

pub(super) fn advance_clock<SetupError, StoreError>(
    clock: &ManualPersistentClock,
    millis: u64,
) -> Result<(), DurableConformanceFailure<SetupError, StoreError>> {
    clock
        .advance(Duration::from_millis(millis))
        .map(drop)
        .map_err(|overflow| invariant_violated(overflow.to_string()))
}

/// Move past the instant at which another runner may take a claim over.
pub(super) fn outlast_lease<SetupError, StoreError>(
    clock: &ManualPersistentClock,
) -> Result<(), DurableConformanceFailure<SetupError, StoreError>> {
    let timings = queue_timings()?;
    let held = timings
        .lease()
        .checked_add(timings.max_clock_skew())
        .ok_or_else(|| invariant_violated("conformance lease is not representable"))?;
    clock
        .advance(held)
        .map(drop)
        .map_err(|overflow| invariant_violated(overflow.to_string()))
}

/// What the conformance worker answers after it recorded an attempt.
#[derive(Clone, Debug)]
pub(super) enum WorkerScript {
    Report(JobOutcome),
    /// Never answer, so the claim stays open when the application stops.
    Hang,
}

/// One attempt as the worker saw it.
#[derive(Clone, Debug)]
pub(super) struct SeenAttempt {
    queue: JobQueueName,
    pub(super) origin: JobOrigin,
    pub(super) id: JobId,
    pub(super) occurrence: Occurrence,
    pub(super) payload: Vec<u8>,
    pub(super) task: LedgerTask,
    pub(super) attempt: NonZeroU32,
    pub(super) prior: PriorAttempt,
}

impl SeenAttempt {
    /// This attempt's delivery, issued by a queue of the recipient's own store.
    pub(super) fn delivery(&self, payload: &[u8]) -> JobDelivery {
        JobDelivery::issued(
            self.queue.clone(),
            self.origin.clone(),
            self.id,
            self.occurrence,
            payload,
        )
    }
}

struct RecordingWorker {
    script: WorkerScript,
    seen: mpsc::Sender<SeenAttempt>,
}

impl JobWorker<LedgerQueue> for RecordingWorker {
    type Error = Infallible;

    async fn run(&self, attempt: JobAttempt<LedgerTask>) -> Result<JobOutcome, Infallible> {
        let delivery = attempt.delivery();
        let recorded = self
            .seen
            .send(SeenAttempt {
                queue: delivery.queue().clone(),
                origin: delivery.origin().clone(),
                id: *delivery.id(),
                occurrence: delivery.occurrence(),
                payload: delivery.payload().to_vec(),
                task: *attempt.payload(),
                attempt: attempt.attempt(),
                prior: attempt.prior(),
            })
            .await;
        // The law has stopped listening: it judged this phase already.
        if recorded.is_err() {
            return Ok(JobOutcome::Retry);
        }
        match &self.script {
            WorkerScript::Report(outcome) => Ok(outcome.clone()),
            WorkerScript::Hang => pending().await,
        }
    }
}

/// Every attempt of one phase, in the order the worker started them.
pub(super) struct AttemptLog {
    seen: mpsc::Receiver<SeenAttempt>,
}

impl AttemptLog {
    pub(super) async fn next<SetupError, StoreError>(
        &mut self,
        law: DurableLaw,
    ) -> Result<SeenAttempt, DurableConformanceFailure<SetupError, StoreError>> {
        match timeout(QUEUE_PATIENCE, self.seen.recv()).await {
            Ok(Some(seen)) => Ok(seen),
            Ok(None) => Err(invariant_violated(format!(
                "{law} job worker stopped before running a due job"
            ))),
            Err(_elapsed) => Err(invariant_violated(format!(
                "{law} no attempt of a due job within {QUEUE_PATIENCE:?}"
            ))),
        }
    }

    /// Refuse any attempt recorded so far that the law did not ask for.
    pub(super) fn expect_none<SetupError, StoreError>(
        &mut self,
        law: DurableLaw,
    ) -> Result<(), DurableConformanceFailure<SetupError, StoreError>> {
        match self.seen.try_recv() {
            Ok(extra) => Err(invariant_violated(format!(
                "{law} ran an attempt it must not run: {extra:?}"
            ))),
            Err(_empty) => Ok(()),
        }
    }
}

// =============================================================================
// Phase Runner
// =============================================================================

/// What one phase of a job law hosts.
pub(super) struct QueueSetup {
    pub(super) clock: ManualPersistentClock,
    pub(super) script: WorkerScript,
}

/// What one phase of a job law can reach.
pub(super) struct QueueScene<Backend> {
    pub(super) ledger: Entities<LedgerAccount>,
    pub(super) queue: JobQueue<LedgerQueue>,
    pub(super) attempts: AttemptLog,
    pub(super) store: Store<Backend>,
}

fn queue_timings<SetupError, StoreError>()
-> Result<JobTimings, DurableConformanceFailure<SetupError, StoreError>> {
    JobTimings::standard(ATTEMPT_TIMEOUT)
        .map_err(|err| invariant_violated(format!("conformance job timings refused: {err}")))
}

fn phase_budget<SetupError, StoreError>()
-> Result<ShutdownBudget, DurableConformanceFailure<SetupError, StoreError>> {
    ShutdownBudget::new(PHASE_STOP, PHASE_STORE_RESERVE)
        .map_err(|err| invariant_violated(format!("conformance shutdown budget refused: {err}")))
}

fn queue_retry<SetupError, StoreError>()
-> Result<RetryPolicy, DurableConformanceFailure<SetupError, StoreError>> {
    RetryPolicy::new(
        Duration::from_millis(10),
        Duration::from_millis(100),
        2.0,
        MAX_ATTEMPTS,
    )
    .map_err(|err| invariant_violated(format!("conformance retry policy refused: {err}")))
}

/// Run `work` beside a hosted queue over the instance's store, then stop the
/// application, drop every handle and close the instance on every exit path.
pub(super) async fn with_queue<Instance, Output, Work>(
    instance: &Instance,
    setup: QueueSetup,
    work: Work,
) -> LawResult<Instance, Output>
where
    Instance: DurableInstance,
    Work: AsyncFnOnce(QueueScene<Instance::Backend>) -> LawResult<Instance, Output>,
{
    let store = instance.open().await.map_err(setup_failure)?;
    host_queue(instance, store, setup, work).await
}

/// As [`with_queue`], with a controller that can hold the queue's intake back.
pub(super) async fn with_held_queue<Instance, Output, Work>(
    instance: &Instance,
    setup: QueueSetup,
    work: Work,
) -> LawResult<Instance, Output>
where
    Instance: DurableInstance,
    Work: AsyncFnOnce(
        QueueScene<CommitFaultStore<Instance::Backend>>,
        &CommitFaultController,
    ) -> LawResult<Instance, Output>,
{
    let store = CommitFaultStore::new(instance.open().await.map_err(setup_failure)?);
    let controller = store.controller();
    host_queue(instance, Store::new(store), setup, async |scene| {
        let outcome = work(scene, &controller).await;
        // A held intake would keep the application from stopping.
        controller.release_intake();
        outcome
    })
    .await
}

async fn host_queue<Instance, Backend, Output, Work>(
    instance: &Instance,
    store: Store<Backend>,
    setup: QueueSetup,
    work: Work,
) -> LawResult<Instance, Output>
where
    Instance: DurableInstance,
    Backend: DurableStoreBackend,
    Work: AsyncFnOnce(QueueScene<Backend>) -> LawResult<Instance, Output>,
{
    let (seen, attempts) = mpsc::channel(ATTEMPT_LOG_CAPACITY);
    let worker = RecordingWorker {
        script: setup.script,
        seen,
    };
    let started = QueueApp::start(store.clone(), worker, &setup.clock).await;
    let QueueApp { app, ledger, queue } = match started {
        Ok(started) => started,
        Err(refusal) => {
            drop(store);
            drop(instance.close().await);
            return Err(refusal);
        }
    };
    let outcome = work(QueueScene {
        ledger,
        queue,
        attempts: AttemptLog { seen: attempts },
        store: store.clone(),
    })
    .await;
    finish_phase(instance, app, store, outcome).await
}

/// A live application hosting the ledger and the queue its events feed.
struct QueueApp {
    app: RunningApp,
    ledger: Entities<LedgerAccount>,
    queue: JobQueue<LedgerQueue>,
}

impl QueueApp {
    async fn start<Backend: DurableStoreBackend, SetupError, StoreError>(
        store: Store<Backend>,
        worker: RecordingWorker,
        clock: &ManualPersistentClock,
    ) -> Result<Self, DurableConformanceFailure<SetupError, StoreError>> {
        let hosting = JobQueueHosting::<LedgerQueue, _>::new(worker, queue_timings()?)
            .intake_start(IntakeStart::Beginning)
            .retry(queue_retry()?)
            .clock(clock.clock());
        let budget = phase_budget()?;
        async {
            let mut app = App::begin()
                .shutdown_budget(budget)
                .store(store)
                .open()
                .await?;
            let ledger = app.entity(LedgerAccount).await?;
            let queue = app.job_queue(hosting.fed_by(&ledger, LedgerJobs)).await?;
            let app = app.ready().await?;
            Ok(Self { app, ledger, queue })
        }
        .await
        .map_err(|error: StartupError| DurableConformanceFailure::AppStartup(Box::new(error)))
    }
}

// =============================================================================
// Stored Rows
// =============================================================================

fn table_failure<SetupError, StoreError, TableCause>(
    context: &'static str,
    err: TableError<TableCause>,
) -> DurableConformanceFailure<SetupError, StoreError>
where
    TableCause: Error + Send + Sync + 'static,
{
    match err {
        TableError::NotApplied(cause) | TableError::Store(cause) => {
            DurableConformanceFailure::TableStore(SharedError::new(cause))
        }
        other => invariant_violated(format!("{context}: {other}")),
    }
}

pub(super) fn queue_failure<SetupError, StoreError>(
    context: &'static str,
    err: JobQueueError,
) -> DurableConformanceFailure<SetupError, StoreError> {
    match err {
        JobQueueError::NotApplied(cause) | JobQueueError::Uncertain(cause) => {
            DurableConformanceFailure::TableStore(cause)
        }
        other => invariant_violated(format!("{context}: {other}")),
    }
}

fn unusable<SetupError, StoreError>(
    err: impl fmt::Display,
) -> DurableConformanceFailure<SetupError, StoreError> {
    invariant_violated(format!("conformance job table is not addressable: {err}"))
}

/// The queue's table on a store without a namespace, as `StoreConfig::new` keys it.
fn queue_table<SetupError, StoreError>()
-> Result<StreamKey, DurableConformanceFailure<SetupError, StoreError>> {
    resolve_projected_table_key(LedgerQueue::NAME, &Streams::<Infallible>::Dedicated, None)
        .map_err(unusable)
}

fn job_row_key<SetupError, StoreError>(
    id: &JobId,
) -> Result<TableKey, DurableConformanceFailure<SetupError, StoreError>> {
    TableKey::try_from_slice(&[JOB_ROW_PREFIX, id.as_bytes()].concat()).map_err(unusable)
}

/// Every row of the queue's table, unique-key rows included.
async fn table_rows<Instance: DurableInstance, Backend: DurableStoreBackend>(
    store: &Store<Backend>,
) -> LawResult<Instance, Vec<TableEntry>> {
    let limit = ScanLimit::new(ROW_SCAN_LIMIT).map_err(unusable)?;
    store
        .scan_entries(&queue_table()?, &TableRange::all(), limit)
        .await
        .map(|page| page.entries)
        .map_err(|err| table_failure("job table scan", err))
}

/// How many rows of the queue's table the store's expiry scan finds at `instant`.
pub(super) async fn rows_due_at<Instance: DurableInstance, Backend: DurableStoreBackend>(
    store: &Store<Backend>,
    instant: u64,
) -> LawResult<Instance, usize> {
    let limit = ScanLimit::new(ROW_SCAN_LIMIT).map_err(unusable)?;
    store
        .scan_expired_entries(&queue_table()?, ExpiryTick::from_raw(instant), None, limit)
        .await
        .map(|page| page.entries.len())
        .map_err(|err| table_failure("job expiry scan", err))
}

/// Ids of every stored job, in key order.
pub(super) async fn stored_jobs<Instance: DurableInstance, Backend: DurableStoreBackend>(
    store: &Store<Backend>,
) -> LawResult<Instance, Vec<JobId>> {
    let rows = table_rows::<Instance, Backend>(store).await?;
    rows.iter()
        .filter_map(|row| row.key.as_bytes().strip_prefix(JOB_ROW_PREFIX))
        .map(|digest| {
            <[u8; 32]>::try_from(digest)
                .map(JobId::from_bytes)
                .map_err(|err| invariant_violated(format!("job row key is not a job id: {err}")))
        })
        .collect()
}

/// Wait until the intake has committed exactly `expected` job rows.
pub(super) async fn await_jobs<Instance: DurableInstance, Backend: DurableStoreBackend>(
    store: &Store<Backend>,
    law: DurableLaw,
    expected: usize,
) -> LawResult<Instance, Vec<JobId>> {
    let deadline = queue_deadline::<Instance>()?;
    loop {
        let jobs = stored_jobs::<Instance, Backend>(store).await?;
        if jobs.len() == expected {
            return Ok(jobs);
        }
        if Instant::now() >= deadline {
            return Err(invariant_violated(format!(
                "{law} expected {expected} job rows, observed {}",
                jobs.len()
            )));
        }
        sleep(POLL_PAUSE).await;
    }
}

/// Wait until the queue's table holds no row at all.
pub(super) async fn await_empty_table<Instance: DurableInstance, Backend: DurableStoreBackend>(
    store: &Store<Backend>,
    law: DurableLaw,
) -> LawResult<Instance> {
    let deadline = queue_deadline::<Instance>()?;
    loop {
        let rows = table_rows::<Instance, Backend>(store).await?.len();
        if rows == 0 {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(invariant_violated(format!(
                "{law} expected an empty job table, observed {rows} rows"
            )));
        }
        sleep(POLL_PAUSE).await;
    }
}

fn queue_deadline<Instance: DurableInstance>() -> LawResult<Instance, Instant> {
    Instant::now()
        .checked_add(QUEUE_PATIENCE)
        .ok_or_else(|| invariant_violated("conformance deadline is not representable"))
}

/// The queue's own view of job `id`.
pub(super) async fn job_status<Instance: DurableInstance>(
    queue: &JobQueue<LedgerQueue>,
    law: DurableLaw,
    id: &JobId,
) -> LawResult<Instance, JobStatus> {
    queue
        .status(id)
        .await
        .map_err(|err| queue_failure("job status", err))?
        .ok_or_else(|| invariant_violated(format!("{law} job is not stored")))
}

/// Wait until job `id` is in `phase` at `occurrence`.
pub(super) async fn await_phase<Instance: DurableInstance>(
    queue: &JobQueue<LedgerQueue>,
    law: DurableLaw,
    id: &JobId,
    awaited: &AwaitedPhase,
) -> LawResult<Instance, JobStatus> {
    let deadline = queue_deadline::<Instance>()?;
    loop {
        let status = job_status::<Instance>(queue, law, id).await?;
        let row = status.row().fields();
        if row.phase == awaited.phase && row.occurrence == awaited.occurrence {
            return Ok(status);
        }
        if Instant::now() >= deadline {
            return Err(invariant_violated(format!(
                "{law} job never reached {awaited:?}, observed {row:?}"
            )));
        }
        sleep(POLL_PAUSE).await;
    }
}

/// Where a law expects a job to arrive.
#[derive(Clone, Debug)]
pub(super) struct AwaitedPhase {
    pub(super) phase: JobPhase,
    pub(super) occurrence: Occurrence,
}

/// The stored row of job `id`, as raw table bytes with its revision.
pub(super) async fn stored_row<Instance: DurableInstance, Backend: DurableStoreBackend>(
    store: &Store<Backend>,
    law: DurableLaw,
    id: &JobId,
) -> LawResult<Instance, TableEntry> {
    store
        .get_entry(&queue_table()?, &job_row_key(id)?)
        .await
        .map_err(|err| table_failure("job row read", err))?
        .ok_or_else(|| invariant_violated(format!("{law} job row is missing")))
}

/// Offer `stale` again under the revision it was read at. The row has been
/// written since, so the store must refuse and change nothing.
pub(super) async fn refuse_stale_write<Instance: DurableInstance, Backend: DurableStoreBackend>(
    store: &Store<Backend>,
    stale: &TableEntry,
) -> LawResult<Instance> {
    let mut batch = TableBatch::builder();
    batch
        .expect(stale.key.clone(), ExpectedEntry::Revision(stale.revision))
        .put(stale.key.clone(), stale.value.clone(), stale.expires_at);
    let batch = batch.build().map_err(unusable)?;
    match store.commit_table_batch(&queue_table()?, &batch).await {
        Err(TableError::Rejected(TableRejection::Conflict { .. })) => Ok(()),
        Ok(CommittedBatch { last_revision, .. }) => Err(unexpected_outcome(
            "TableRejection::Conflict for a superseded job row revision",
            format!("Committed at revision {last_revision:?}"),
        )),
        Err(err) => Err(table_failure("stale job row write", err)),
    }
}
