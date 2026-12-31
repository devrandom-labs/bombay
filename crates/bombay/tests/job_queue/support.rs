//! The ledger family, the `transfers` queue it feeds, and the hosts the job
//! laws run them in.

use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use core::time::Duration;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bombay::durable::{
    Decision, DurableStoreBackend, Entities, EntityError, Handled, IntakeStart, JobChange,
    JobDraft, JobQueue, JobQueueHosting, JobSource, JobStatus, ProjectedEvent, Recorded,
    Resolution, ScanLimit, TableEntry, TableRange,
};
use bombay::ports::job::{
    IdempotencyKey, JobAttempt, JobDelivery, JobId, JobOrigin, JobOutcome, JobPeriod, JobPhase,
    JobQueueName, JobQueueSchema, JobReach, JobRowFields, JobSchedule, JobTimings, JobWorker,
    ManualPersistentClock, MissedTicks, Occurrence, PersistentClock, PersistentTimestamp,
    PriorAttempt, RetryPolicy, UniqueKey,
};
use bombay::{
    ActorFailureAssessment, App, FollowerEndKind, ShutdownError, ShutdownReport, StartupError,
};
use bombay_durable_drivers::memory::InMemoryStore;
use mnesis::{AggregateState, DomainEvent, Events, Handle};
use mnesis_store::table::StateTableStore;
use mnesis_store::{Store, StreamKey};
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, mpsc};
use tokio::time::{Instant, sleep, timeout};

use crate::scripted_store::{Defect, ScriptedStore, StoreScript};

/// Longest a law waits for the queue. The runner looks at the clock at least
/// once a second, so a working queue answers well within this.
pub(crate) const PATIENCE: Duration = Duration::from_secs(10);
/// How long a law listens for something that must not happen.
pub(crate) const QUIET: Duration = Duration::from_millis(150);
/// The first instant of every manual clock.
pub(crate) const START: u64 = 1_000_000;
/// Longer than any retry delay of [`quick_retry`].
pub(crate) const PAST_RETRY: Duration = Duration::from_millis(10);

const POLL_PAUSE: Duration = Duration::from_millis(2);
const LOG_CAPACITY: usize = 4_096;

pub(crate) const fn many(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("a count is not zero")
}

pub(crate) const fn count(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).expect("a count is not zero")
}

pub(crate) const fn nth(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).expect("an ordinal is not zero")
}

pub(crate) const fn at(millis: u64) -> PersistentTimestamp {
    PersistentTimestamp::from_unix_millis(millis)
}

// =============================================================================
// Ledger Family
// =============================================================================

/// When an account's timer runs.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(crate) enum TimerPlan {
    Once {
        due: u64,
    },
    Skipping {
        first: u64,
        period: NonZeroU64,
    },
    Replaying {
        first: u64,
        period: NonZeroU64,
        limit: NonZeroU32,
    },
}

impl TimerPlan {
    pub(crate) const fn schedule(self) -> JobSchedule {
        match self {
            Self::Once { due } => JobSchedule::At(at(due)),
            Self::Skipping { first, period } => JobSchedule::Every {
                first: at(first),
                period: JobPeriod::from_millis(period),
                missed: MissedTicks::Skip,
            },
            Self::Replaying {
                first,
                period,
                limit,
            } => JobSchedule::Every {
                first: at(first),
                period: JobPeriod::from_millis(period),
                missed: MissedTicks::Replay { limit },
            },
        }
    }
}

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
pub(crate) enum LedgerEvent {
    Credited(u64),
    /// Asks for two transfers, `first` before `second`.
    TransfersOrdered {
        to: String,
        first: u64,
        second: u64,
    },
    /// Asks for the account's one timer, replacing any earlier one.
    TimerSet {
        to: String,
        amount: u64,
        plan: TimerPlan,
    },
    TimerCleared,
    /// Asks for nothing, and the queue's source refuses it unread.
    Noted,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LedgerState {
    pub(crate) balance: u64,
    pub(crate) applied: u64,
}

impl AggregateState for LedgerState {
    type Event = LedgerEvent;

    fn initial() -> Self {
        Self {
            balance: 0,
            applied: 0,
        }
    }

    fn apply(self, event: &LedgerEvent) -> Self {
        let credited = match event {
            LedgerEvent::Credited(amount) => *amount,
            LedgerEvent::TransfersOrdered { .. }
            | LedgerEvent::TimerSet { .. }
            | LedgerEvent::TimerCleared
            | LedgerEvent::Noted => 0,
        };
        Self {
            balance: self
                .balance
                .checked_add(credited)
                .expect("a law credits little"),
            applied: self.applied.checked_add(1).expect("a law applies little"),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("a transfer order may not be empty")]
pub(crate) struct EmptyOrder;

#[mnesis::aggregate(state = LedgerState, error = EmptyOrder, id = String)]
pub(crate) struct Ledger;

pub(crate) struct Credit(pub(crate) u64);

pub(crate) struct OrderTransfers {
    pub(crate) to: &'static str,
    pub(crate) first: u64,
    pub(crate) second: u64,
}

pub(crate) struct SetTimer {
    pub(crate) to: &'static str,
    pub(crate) amount: u64,
    pub(crate) plan: TimerPlan,
}

pub(crate) struct ClearTimer;

pub(crate) struct Note;

pub(crate) struct ChangeNothing;

type LedgerDecision = Result<Option<Events<LedgerEvent>>, EmptyOrder>;

impl Handle<Credit> for Ledger {
    fn handle(_: &LedgerState, Credit(amount): Credit) -> LedgerDecision {
        Ok(Some(Events::new(LedgerEvent::Credited(amount))))
    }
}

impl Handle<OrderTransfers> for Ledger {
    fn handle(_: &LedgerState, order: OrderTransfers) -> LedgerDecision {
        if order.first == 0 && order.second == 0 {
            return Err(EmptyOrder);
        }
        Ok(Some(Events::new(LedgerEvent::TransfersOrdered {
            to: String::from(order.to),
            first: order.first,
            second: order.second,
        })))
    }
}

impl Handle<SetTimer> for Ledger {
    fn handle(_: &LedgerState, timer: SetTimer) -> LedgerDecision {
        Ok(Some(Events::new(LedgerEvent::TimerSet {
            to: String::from(timer.to),
            amount: timer.amount,
            plan: timer.plan,
        })))
    }
}

impl Handle<ClearTimer> for Ledger {
    fn handle(_: &LedgerState, ClearTimer: ClearTimer) -> LedgerDecision {
        Ok(Some(Events::new(LedgerEvent::TimerCleared)))
    }
}

impl Handle<Note> for Ledger {
    fn handle(_: &LedgerState, Note: Note) -> LedgerDecision {
        Ok(Some(Events::new(LedgerEvent::Noted)))
    }
}

impl Handle<ChangeNothing> for Ledger {
    fn handle(_: &LedgerState, ChangeNothing: ChangeNothing) -> LedgerDecision {
        Ok(None)
    }
}

// =============================================================================
// Transfers Queue
// =============================================================================

pub(crate) struct Transfers;

impl JobQueueSchema for Transfers {
    const NAME: &'static str = "transfers";
    type Payload = Transfer;
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct Transfer {
    pub(crate) to: String,
    pub(crate) amount: u64,
}

impl Transfer {
    pub(crate) fn new(to: &str, amount: u64) -> Self {
        Self {
            to: String::from(to),
            amount,
        }
    }
}

pub(crate) fn transfer(amount: u64) -> JobDraft<Transfers> {
    JobDraft::new(Transfer::new("payee", amount))
}

pub(crate) fn idempotency(key: &str) -> IdempotencyKey {
    IdempotencyKey::new(key.as_bytes()).expect("a law's key is short and not empty")
}

pub(crate) fn unique(key: &str) -> UniqueKey {
    UniqueKey::new(key.as_bytes()).expect("a law's key is short and not empty")
}

pub(crate) struct LedgerTransfers;

impl JobSource<Transfers> for LedgerTransfers {
    type Event = LedgerEvent;

    fn accepts(&self, _stream: &StreamKey, event_type: &str) -> bool {
        matches!(event_type, "TransfersOrdered" | "TimerSet" | "TimerCleared")
    }

    fn changes(
        &self,
        event: &ProjectedEvent<LedgerEvent>,
    ) -> impl IntoIterator<Item = JobChange<Transfers>> {
        match &event.event {
            LedgerEvent::Credited(_) | LedgerEvent::Noted => Vec::new(),
            LedgerEvent::TransfersOrdered { to, first, second } => [*first, *second]
                .map(|amount| JobChange::Enqueue(JobDraft::new(Transfer::new(to, amount))))
                .into(),
            LedgerEvent::TimerSet { to, amount, plan } => vec![JobChange::Enqueue(
                JobDraft::new(Transfer::new(to, *amount))
                    .scheduled(plan.schedule())
                    .unique(timer_key(&event.stream)),
            )],
            LedgerEvent::TimerCleared => vec![JobChange::Cancel(timer_key(&event.stream))],
        }
    }
}

fn timer_key(stream: &StreamKey) -> UniqueKey {
    UniqueKey::new(stream.as_bytes()).expect("a law's stream key is short")
}

// =============================================================================
// Scripted Worker
// =============================================================================

/// One attempt as the worker saw it.
#[derive(Clone, Debug)]
pub(crate) struct SeenAttempt {
    pub(crate) queue: JobQueueName,
    pub(crate) origin: JobOrigin,
    pub(crate) id: JobId,
    pub(crate) occurrence: Occurrence,
    pub(crate) reach: JobReach,
    pub(crate) payload: Vec<u8>,
    pub(crate) transfer: Transfer,
    pub(crate) attempt: u32,
    pub(crate) prior: PriorAttempt,
}

impl SeenAttempt {
    /// This attempt's delivery as another application would receive it.
    pub(crate) fn received(&self, payload: &[u8]) -> JobDelivery {
        JobDelivery::received(
            self.queue.clone(),
            self.origin.clone(),
            self.id,
            self.occurrence,
            payload,
        )
    }

    pub(crate) const fn run(&self) -> (u32, PriorAttempt) {
        (self.attempt, self.prior)
    }
}

/// What the worker does with one attempt after it recorded it.
#[derive(Clone, Debug)]
pub(crate) enum Step {
    Report(JobOutcome),
    Fail,
    Panic,
    /// Never answer.
    Hang,
    /// Answer after this long.
    After(Duration, JobOutcome),
    /// Answer once a permit is free, and keep it.
    Admitted(Arc<Semaphore>, JobOutcome),
    /// Go on with this step once a permit is free, and keep the permit.
    AdmittedThen(Arc<Semaphore>, Box<Self>),
    /// Apply the transfer to its payee and report what that calls for.
    Deliver,
    /// Apply the transfer to its payee, then do this whatever the payee said.
    DeliverThen(Box<Self>),
}

/// The payee's answer to one delivery.
pub(crate) type Applied = Result<Handled<LedgerState, EmptyOrder>, EntityError<Ledger>>;

#[derive(Debug, thiserror::Error)]
#[error("the script failed the attempt")]
pub(crate) struct ScriptedFailure;

struct TransferWorker<Decide> {
    decide: Decide,
    ledger: Entities<Ledger>,
    seen: mpsc::Sender<SeenAttempt>,
    applied: mpsc::Sender<Applied>,
    gauge: Arc<RunningGauge>,
}

/// How many attempts run now, and the most that ever ran at once.
#[derive(Default)]
struct RunningGauge {
    now: AtomicUsize,
    peak: AtomicUsize,
}

struct Counted<'gauge>(&'gauge RunningGauge);

impl<'gauge> Counted<'gauge> {
    fn enter(gauge: &'gauge RunningGauge) -> Self {
        let before = gauge.now.fetch_add(1, Ordering::AcqRel);
        let running = before.checked_add(1).expect("few attempts run at once");
        gauge.peak.fetch_max(running, Ordering::AcqRel);
        Self(gauge)
    }
}

impl Drop for Counted<'_> {
    fn drop(&mut self) {
        self.0.now.fetch_sub(1, Ordering::AcqRel);
    }
}

async fn admitted(permits: &Semaphore) {
    permits
        .acquire()
        .await
        .expect("a law never closes its permits")
        .forget();
}

impl<Decide: Send + Sync> TransferWorker<Decide> {
    async fn take(
        &self,
        step: Step,
        attempt: &JobAttempt<Transfer>,
    ) -> Result<JobOutcome, ScriptedFailure> {
        match step {
            Step::Report(outcome) => Ok(outcome),
            Step::Fail => Err(ScriptedFailure),
            Step::Panic => panic!("the script panicked the attempt"),
            Step::Hang => core::future::pending().await,
            Step::After(wait, outcome) => {
                sleep(wait).await;
                Ok(outcome)
            }
            Step::Admitted(permits, outcome) => {
                admitted(&permits).await;
                Ok(outcome)
            }
            Step::AdmittedThen(permits, next) => {
                admitted(&permits).await;
                Box::pin(self.take(*next, attempt)).await
            }
            Step::Deliver => Ok(self.deliver(attempt).await),
            Step::DeliverThen(next) => {
                let _called_for = self.deliver(attempt).await;
                Box::pin(self.take(*next, attempt)).await
            }
        }
    }

    async fn deliver(&self, attempt: &JobAttempt<Transfer>) -> JobOutcome {
        let transfer = attempt.payload();
        let applied = self
            .ledger
            .get(transfer.to.clone())
            .handle_job(attempt.delivery(), Credit(transfer.amount))
            .await;
        let outcome = match &applied {
            Ok(_) => JobOutcome::Done,
            Err(EntityError::Store(resolution)) => match resolution.as_ref() {
                Resolution::JobRefused(refusal) => refusal.outcome(),
                _ => JobOutcome::Retry,
            },
            Err(_) => JobOutcome::Retry,
        };
        self.applied
            .send(applied)
            .await
            .expect("the law still listens to its payees");
        outcome
    }
}

impl<Decide> JobWorker<Transfers> for TransferWorker<Decide>
where
    Decide: Fn(&SeenAttempt) -> Step + Send + Sync + 'static,
{
    type Error = ScriptedFailure;

    async fn run(&self, attempt: JobAttempt<Transfer>) -> Result<JobOutcome, ScriptedFailure> {
        let _running = Counted::enter(&self.gauge);
        let delivery = attempt.delivery();
        let seen = SeenAttempt {
            queue: delivery.queue().clone(),
            origin: delivery.origin().clone(),
            id: *delivery.id(),
            occurrence: delivery.occurrence(),
            reach: delivery.reach(),
            payload: delivery.payload().to_vec(),
            transfer: attempt.payload().clone(),
            attempt: attempt.attempt().get(),
            prior: attempt.prior(),
        };
        let step = (self.decide)(&seen);
        self.seen
            .send(seen)
            .await
            .expect("the law still listens to its worker");
        self.take(step, &attempt).await
    }
}

/// Report success at once.
pub(crate) const fn succeed(_: &SeenAttempt) -> Step {
    Step::Report(JobOutcome::Done)
}

/// Never answer, so the claim is still open when the application stops.
pub(crate) const fn hang(_: &SeenAttempt) -> Step {
    Step::Hang
}

pub(crate) const fn deliver(_: &SeenAttempt) -> Step {
    Step::Deliver
}

/// Values the worker sent, in order.
pub(crate) struct Log<Entry> {
    entries: mpsc::Receiver<Entry>,
}

impl<Entry> Log<Entry> {
    pub(crate) async fn next(&mut self) -> Entry {
        timeout(PATIENCE, self.entries.recv())
            .await
            .expect("the queue runs a due job in time")
            .expect("the worker outlives the law's work")
    }

    pub(crate) async fn take(&mut self, wanted: usize) -> Vec<Entry> {
        let mut taken = Vec::with_capacity(wanted);
        while taken.len() < wanted {
            taken.push(self.next().await);
        }
        taken
    }

    /// Everything sent within the next [`QUIET`].
    pub(crate) async fn drain(&mut self) -> Vec<Entry> {
        sleep(QUIET).await;
        self.ready()
    }

    /// Everything sent so far.
    pub(crate) fn ready(&mut self) -> Vec<Entry> {
        core::iter::from_fn(|| self.entries.try_recv().ok()).collect()
    }
}

// =============================================================================
// Hosts
// =============================================================================

/// How one host runs the queue.
pub(crate) struct Hosting<Decide> {
    pub(crate) clock: PersistentClock,
    pub(crate) timings: JobTimings,
    pub(crate) retry: RetryPolicy,
    pub(crate) max_running: NonZeroUsize,
    pub(crate) start: Option<IntakeStart>,
    pub(crate) defect: Defect,
    pub(crate) decide: Decide,
}

/// Tries a job at most `max_attempts` times, a few milliseconds apart.
pub(crate) fn quick_retry(max_attempts: u32) -> RetryPolicy {
    RetryPolicy::new(
        Duration::from_millis(1),
        Duration::from_millis(4),
        2.0,
        count(max_attempts),
    )
    .expect("the quick retry policy is valid")
}

pub(crate) fn timings() -> JobTimings {
    JobTimings::standard(Duration::from_secs(30)).expect("the standard timings are valid")
}

pub(crate) fn hosting<Decide>(clock: PersistentClock, decide: Decide) -> Hosting<Decide> {
    Hosting {
        clock,
        timings: timings(),
        retry: quick_retry(3),
        max_running: many(16),
        start: None,
        defect: Defect::None,
        decide,
    }
}

pub(crate) fn manual_clock() -> ManualPersistentClock {
    ManualPersistentClock::starting_at(at(START))
}

pub(crate) fn advance(clock: &ManualPersistentClock, by: Duration) {
    clock
        .advance(by)
        .expect("a law stays in representable time");
}

/// Move past the instant at which another runner may take a claim over.
pub(crate) fn outlast_lease(clock: &ManualPersistentClock) {
    advance(clock, timings().lease());
    advance(clock, timings().max_clock_skew());
}

/// What a law can reach in one host.
pub(crate) struct Scene<Backend> {
    pub(crate) ledger: Entities<Ledger>,
    pub(crate) queue: JobQueue<Transfers>,
    pub(crate) attempts: Log<SeenAttempt>,
    pub(crate) applied: Log<Applied>,
    pub(crate) script: StoreScript,
    store: Store<ScriptedStore<Backend>>,
    gauge: Arc<RunningGauge>,
}

/// The rows of the queue's table.
#[derive(Clone, Debug)]
pub(crate) struct StoredRows {
    pub(crate) jobs: Vec<TableEntry>,
    pub(crate) owners: Vec<TableEntry>,
}

impl StoredRows {
    pub(crate) fn counts(&self) -> (usize, usize) {
        (self.jobs.len(), self.owners.len())
    }

    pub(crate) fn ids(&self) -> Vec<JobId> {
        self.jobs
            .iter()
            .map(|row| {
                let digest = row.key.as_bytes().strip_prefix(b"j/");
                let digest = digest.expect("a job row is filed under `j/`");
                JobId::from_bytes(digest.try_into().expect("a job id has 32 bytes"))
            })
            .collect()
    }
}

impl<Backend: DurableStoreBackend> Scene<Backend> {
    /// The most attempts this host ever ran at once.
    pub(crate) fn peak_running(&self) -> usize {
        self.gauge.peak.load(Ordering::Acquire)
    }

    pub(crate) async fn rows(&self) -> StoredRows {
        let Some(table) = self.script.table(Transfers::NAME) else {
            return StoredRows {
                jobs: Vec::new(),
                owners: Vec::new(),
            };
        };
        let page = self
            .store
            .scan_entries(
                &table,
                &TableRange::all(),
                ScanLimit::new(1_000).expect("the limit is allowed"),
            )
            .await
            .expect("the table can be scanned");
        assert_eq!(page.next_after, None, "a law keeps fewer rows than a page");
        let (jobs, owners) = page
            .entries
            .into_iter()
            .partition(|entry| entry.key.as_bytes().starts_with(b"j/"));
        StoredRows { jobs, owners }
    }

    /// Wait until the table holds this many job rows and unique-key rows.
    pub(crate) async fn until_rows(&self, jobs: usize, owners: usize) -> StoredRows {
        let deadline = patience_ends();
        loop {
            let rows = self.rows().await;
            if rows.counts() == (jobs, owners) {
                return rows;
            }
            assert!(
                Instant::now() < deadline,
                "expected {jobs} jobs and {owners} owners, found {:?}",
                rows.counts()
            );
            sleep(POLL_PAUSE).await;
        }
    }

    pub(crate) async fn status(&self, id: &JobId) -> JobStatus {
        self.queue
            .status(id)
            .await
            .expect("the job row can be read")
            .expect("the job row exists")
    }

    /// Wait until job `id` is in `phase`.
    pub(crate) async fn until_phase(&self, id: &JobId, phase: &JobPhase) -> JobStatus {
        self.until(id, |fields| fields.phase == *phase).await
    }

    /// Wait until the stored fields of job `id` satisfy `reached`.
    pub(crate) async fn until(
        &self,
        id: &JobId,
        reached: impl Fn(&JobRowFields) -> bool,
    ) -> JobStatus {
        let deadline = patience_ends();
        loop {
            let status = self.status(id).await;
            if reached(status.row().fields()) {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "the job never got there: {:?}",
                status.row().fields()
            );
            sleep(POLL_PAUSE).await;
        }
    }

    pub(crate) async fn balance(&self, account: &str) -> LedgerState {
        self.ledger
            .get(account)
            .state()
            .await
            .expect("the account can be read")
    }
}

fn patience_ends() -> Instant {
    Instant::now()
        .checked_add(PATIENCE)
        .expect("a law ends in representable time")
}

/// Run `work` beside a host over `store` and return how the host stopped.
pub(crate) async fn with_host<Backend, Decide, Output>(
    store: &Store<Backend>,
    hosting: Hosting<Decide>,
    work: impl AsyncFnOnce(Scene<Backend>) -> Output,
) -> Result<(Output, Result<ShutdownReport, ShutdownError>), StartupError>
where
    Backend: DurableStoreBackend,
    Decide: Fn(&SeenAttempt) -> Step + Send + Sync + 'static,
{
    let (scripted, script) = ScriptedStore::with_defect(store.clone(), hosting.defect);
    let (seen, attempts) = mpsc::channel(LOG_CAPACITY);
    let (applied, answers) = mpsc::channel(LOG_CAPACITY);
    let gauge = Arc::new(RunningGauge::default());
    let watched = Arc::clone(&gauge);
    let mut app = App::begin().store(scripted.clone()).open().await?;
    let ledgers = app.entity(Ledger).await?;
    let transfers = app
        .job_queue({
            let worker = TransferWorker {
                decide: hosting.decide,
                ledger: ledgers.clone(),
                seen,
                applied,
                gauge: watched,
            };
            let queue = JobQueueHosting::<Transfers, _>::new(worker, hosting.timings)
                .fed_by(&ledgers, LedgerTransfers)
                .retry(hosting.retry)
                .max_running(hosting.max_running)
                .clock(hosting.clock);
            match hosting.start {
                Some(start) => queue.intake_start(start),
                None => queue,
            }
        })
        .await?;
    let app = app.ready().await?;
    let output = work(Scene {
        ledger: ledgers.clone(),
        queue: transfers.clone(),
        attempts: Log { entries: attempts },
        applied: Log { entries: answers },
        script: script.clone(),
        store: scripted,
        gauge,
    })
    .await;
    // A held write would keep the application from stopping.
    script.release_writes();
    script.release_intake();
    script.release_head();
    Ok((output, app.shutdown_with_report().await))
}

/// Run `work` beside a host that must start and stop cleanly.
pub(crate) async fn with_queue<Backend, Decide, Output>(
    store: &Store<Backend>,
    hosting: Hosting<Decide>,
    work: impl AsyncFnOnce(Scene<Backend>) -> Output,
) -> Output
where
    Backend: DurableStoreBackend,
    Decide: Fn(&SeenAttempt) -> Step + Send + Sync + 'static,
{
    let (output, stopped) = with_host(store, hosting, work)
        .await
        .expect("the queue's application starts");
    let report = stopped.expect("the queue's application is joined");
    assert_eq!(report.abandoned(), &[]);
    assert_eq!(
        report.internal_failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    for follower in report.followers() {
        assert_eq!(follower.end(), Some(FollowerEndKind::StopRequested));
    }
    output
}

pub(crate) fn memory() -> Store<InMemoryStore> {
    Store::new(InMemoryStore::new())
}

/// The state an accepted delivery left behind.
pub(crate) fn applied_now(answer: Applied) -> LedgerState {
    match answer {
        Ok(Handled::Decided(Decision::Changed(state))) => state,
        other => panic!("the delivery was not applied now: {other:?}"),
    }
}

/// The record a repeated delivery was answered from.
pub(crate) fn recorded(answer: Applied) -> Recorded {
    match answer {
        Ok(Handled::Recorded(recorded)) => recorded,
        other => panic!("the delivery was not answered from its record: {other:?}"),
    }
}

pub(crate) fn event_position(origin: &JobOrigin) -> (u64, u32) {
    match origin {
        JobOrigin::Event(event) => (event.version().get(), event.index()),
        other => panic!("the job does not come from an event: {other:?}"),
    }
}
