//! One bounded cycle of a production job queue. A cycle hosts the queue on the store of its
//! caller, runs each due job and shuts down, so no job runs between two cycles and a crash can
//! fall between a commit and its relay.

use core::num::NonZeroUsize;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use mnesis::EventOf;
use mnesis_store::table::{ScanLimit, StateTableStore, TableKey, TableRange};
use mnesis_store::{OwningCodec, Store, StreamKey};
use parking_lot::Mutex;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::watch;
use tokio::time::{Instant, sleep};

use crate::application::App;
use crate::durable::job::JobQueueKeys;
use crate::durable::{
    DurableStoreBackend, IntakeStart, JobQueue, JobQueueHosting, JobSource, Namespace, StoreConfig,
};
use crate::ports::job::{
    JobAttempt, JobId, JobOutcome, JobPhase, JobQueueSchema, JobRow, JobTimings, JobWorker,
    ManualPersistentClock, PersistentTimestamp, RetryPolicy,
};
use crate::prelude::Hosted;

/// The pause between two reads of a running cycle.
pub(super) const CYCLE_PAUSE: Duration = Duration::from_millis(1);
/// How long a queue may take to settle its rows once no attempt runs.
const SETTLE_BOUND: Duration = Duration::from_secs(5);
/// Longer than every call timeout of a campaign transport.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(60);
/// Every due job of a campaign runs at once, so a cycle needs no second claim.
const JOB_SLOTS: NonZeroUsize = NonZeroUsize::new(64).expect("positive job slots");
/// The key prefix of the rows that hold a job; the others name the owner of a unique key.
const JOB_ROWS: &[u8] = b"j/";

/// Whether a cycle also runs jobs that wait for their retry delay.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum PendingRetries {
    Wait,
    /// Move the clock of the queue past the delay, so that each cycle tries the job again.
    PassDelay,
}

/// The attempts of one cycle.
pub(super) struct CycleAttempts<Q: JobQueueSchema> {
    /// How many jobs the cycle runs. `None` until its queue has read the log.
    pub(super) due: Option<usize>,
    started: BTreeMap<JobId, Q::Payload>,
    in_flight: usize,
}

impl<Q: JobQueueSchema> Default for CycleAttempts<Q> {
    fn default() -> Self {
        Self {
            due: None,
            started: BTreeMap::new(),
            in_flight: 0,
        }
    }
}

pub(super) type SharedAttempts<Q> = Arc<Mutex<CycleAttempts<Q>>>;

/// Counts one running attempt, also when its future is dropped.
struct RunningAttempt<'cycle, Q: JobQueueSchema> {
    attempts: &'cycle Mutex<CycleAttempts<Q>>,
}

impl<'cycle, Q: JobQueueSchema<Payload: Clone>> RunningAttempt<'cycle, Q> {
    fn begin(attempts: &'cycle Mutex<CycleAttempts<Q>>, attempt: &JobAttempt<Q::Payload>) -> Self {
        let mut started = attempts.lock();
        started
            .started
            .insert(*attempt.delivery().id(), attempt.payload().clone());
        started.in_flight = started
            .in_flight
            .checked_add(1)
            .expect("the attempts of one cycle fit in usize");
        drop(started);
        Self { attempts }
    }
}

impl<Q: JobQueueSchema> Drop for RunningAttempt<'_, Q> {
    fn drop(&mut self) {
        let mut attempts = self.attempts.lock();
        attempts.in_flight = attempts
            .in_flight
            .checked_sub(1)
            .expect("every running attempt was counted");
    }
}

/// The worker of a cycle, which records each attempt that it runs.
struct RecordedWorker<Q: JobQueueSchema, Worker> {
    worker: Worker,
    attempts: SharedAttempts<Q>,
}

impl<Q, Worker> JobWorker<Q> for RecordedWorker<Q, Worker>
where
    Q: JobQueueSchema<Payload: Clone>,
    Worker: JobWorker<Q>,
{
    type Error = Worker::Error;

    async fn run(&self, attempt: JobAttempt<Q::Payload>) -> Result<JobOutcome, Self::Error> {
        let _running = RunningAttempt::begin(&self.attempts, &attempt);
        self.worker.run(attempt).await
    }
}

/// What the queue stored after one cycle.
pub(super) struct CycleEnd<Q: JobQueueSchema> {
    pub(super) rows: BTreeMap<JobId, JobRow>,
    /// The jobs that ran in this cycle.
    pub(super) started: BTreeMap<JobId, Q::Payload>,
}

/// One cycle of queue `Q` at `now`.
pub(super) struct JobCycle<Q: JobQueueSchema, Backend> {
    pub(super) store: Store<Backend>,
    /// The partition of the aggregate that feeds the queue.
    pub(super) namespace: Namespace,
    pub(super) now: PersistentTimestamp,
    pub(super) retry: RetryPolicy,
    pub(super) pending: PendingRetries,
    /// Lends the hosted queue to the worker, once the cycle has started.
    pub(super) queue: watch::Sender<Option<JobQueue<Q>>>,
    pub(super) attempts: SharedAttempts<Q>,
}

impl<Q, Backend> JobCycle<Q, Backend>
where
    Q: JobQueueSchema<Payload: Clone + Serialize + DeserializeOwned>,
    Backend: DurableStoreBackend,
{
    /// Turn every committed event of aggregate `A` into its jobs and run each due one.
    pub(super) async fn run<A, Source, Codec, Worker>(
        self,
        codec: Codec,
        source: Source,
        worker: Worker,
    ) -> CycleEnd<Q>
    where
        A: Hosted,
        Source: JobSource<Q, Event = EventOf<A>>,
        Codec: OwningCodec<EventOf<A>> + Send + Sync + 'static,
        Worker: JobWorker<Q>,
    {
        let Self {
            store,
            namespace,
            now,
            retry,
            pending,
            queue: lent,
            attempts,
        } = self;
        let table = queue_table::<Q, _>(&store, &namespace);
        let clock = ManualPersistentClock::starting_at(now);
        let timings = JobTimings::standard(ATTEMPT_TIMEOUT).expect("a positive attempt timeout");
        let recorded = RecordedWorker {
            worker,
            attempts: Arc::clone(&attempts),
        };
        let hosting = JobQueueHosting::<Q, _>::new(recorded, timings)
            .fed_by_family::<A, _>(namespace.family().clone(), source)
            .intake_start(IntakeStart::Beginning)
            .max_running(JOB_SLOTS)
            .retry(retry)
            .clock(clock.clock());
        let mut app = App::begin()
            .store(
                StoreConfig::new(store.clone())
                    .codec(codec)
                    .namespace(namespace),
            )
            .open()
            .await
            .expect("the cycle hosts its job queue");
        let queue = app
            .job_queue(hosting)
            .await
            .expect("the cycle hosts its job queue");
        let app = app.ready().await.expect("the cycle hosts its job queue");
        let hosted = CycleQueue {
            store,
            table,
            queue,
            clock,
            attempts,
        };
        if pending == PendingRetries::PassDelay {
            hosted.pass_retry_delay().await;
        }
        hosted.count_due().await;
        let _none = lent.send_replace(Some(hosted.queue.clone()));
        let end = hosted.settled().await;
        drop(hosted);
        app.shutdown()
            .await
            .expect("the cycle retires its job queue");
        end
    }
}

/// The table that holds the jobs of queue `Q`.
fn queue_table<Q: JobQueueSchema, Backend>(
    store: &Store<Backend>,
    namespace: &Namespace,
) -> StreamKey {
    let configured = StoreConfig::new(store.clone())
        .namespace(namespace.clone())
        .configure();
    JobQueueKeys::of_schema::<Q, _>(&configured.family.streams)
        .expect("a campaign queue has a valid name")
        .table
}

fn job_id(key: &TableKey) -> Option<JobId> {
    let digest = key.as_bytes().strip_prefix(JOB_ROWS)?;
    <[u8; 32]>::try_from(digest).ok().map(JobId::from_bytes)
}

/// The queue that one cycle hosts.
struct CycleQueue<Q: JobQueueSchema, Backend> {
    store: Store<Backend>,
    table: StreamKey,
    queue: JobQueue<Q>,
    clock: ManualPersistentClock,
    attempts: SharedAttempts<Q>,
}

impl<Q, Backend> CycleQueue<Q, Backend>
where
    Q: JobQueueSchema<Payload: Clone>,
    Backend: DurableStoreBackend,
{
    fn now(&self) -> PersistentTimestamp {
        self.clock.clock().now()
    }

    /// Whether the queue still has to act on `row` in this cycle.
    fn is_open(&self, row: &JobRow) -> bool {
        match row.fields().phase {
            JobPhase::Running { .. } => true,
            JobPhase::Scheduled => row.fields().attention <= self.now(),
            JobPhase::Done | JobPhase::Discarded(_) => false,
        }
    }

    async fn rows(&self) -> BTreeMap<JobId, JobRow> {
        let page = self
            .store
            .scan_entries(&self.table, &TableRange::all(), ScanLimit::MAX)
            .await
            .expect("the store reads the queue's table");
        assert!(
            page.next_after.is_none(),
            "the campaign queue fits one page"
        );
        let ids: Vec<JobId> = page
            .entries
            .iter()
            .filter_map(|entry| job_id(&entry.key))
            .collect();
        let mut rows = BTreeMap::new();
        for id in ids {
            let status = self
                .queue
                .status(&id)
                .await
                .expect("the queue reads its own row");
            if let Some(status) = status {
                rows.insert(id, status.row().clone());
            }
        }
        rows
    }

    /// Move the clock to the first instant at which a job that failed before is tried again.
    async fn pass_retry_delay(&self) {
        let now = self.now();
        let delay = self
            .rows()
            .await
            .values()
            .map(JobRow::fields)
            .filter(|fields| fields.phase == JobPhase::Scheduled && fields.attempt > 0)
            .filter_map(|fields| fields.attention.checked_since(now))
            .min();
        if let Some(delay) = delay {
            self.clock
                .advance(delay)
                .expect("campaign time fits a timestamp");
        }
    }

    /// Record how many jobs the cycle runs. The runner may have started some of them already.
    async fn count_due(&self) {
        let open: BTreeSet<JobId> = self
            .rows()
            .await
            .into_iter()
            .filter(|(_, row)| self.is_open(row))
            .map(|(id, _)| id)
            .collect();
        let mut attempts = self.attempts.lock();
        let due = attempts
            .started
            .keys()
            .filter(|id| !open.contains(*id))
            .count()
            .checked_add(open.len())
            .expect("the jobs of one cycle fit in usize");
        assert!(
            due <= JOB_SLOTS.get(),
            "every due job of the campaign runs at once"
        );
        attempts.due = Some(due);
    }

    /// Wait until no attempt runs and no row is open. A row that stays open after its attempt
    /// ended is reported as it is.
    async fn settled(&self) -> CycleEnd<Q> {
        let mut quiet_since = Instant::now();
        loop {
            let rows = self.rows().await;
            let open = rows.values().any(|row| self.is_open(row));
            let running = self.attempts.lock().in_flight > 0;
            if running {
                quiet_since = Instant::now();
            } else if !open || quiet_since.elapsed() >= SETTLE_BOUND {
                return CycleEnd {
                    rows,
                    started: self.attempts.lock().started.clone(),
                };
            }
            sleep(CYCLE_PAUSE).await;
        }
    }
}
