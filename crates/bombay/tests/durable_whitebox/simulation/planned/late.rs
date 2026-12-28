//! Late handover callbacks and cross-host effects after a planned cutover (`FAIL-08`, `REM-06`,
//! `F-39`, `OUT-05`).
//!
//! HOST holds epoch 1 and REPLACEMENT adopts the scope at epoch 2 through the planned cutover.
//! Both hosts run one job queue over the shared store. HOST's attempt pauses at a gate across the
//! cutover, then resumes with its epoch-1 work: the recipient's epoch and receipts decide what it
//! may still apply, and the claim on the job's row decides what it may still settle.

use core::convert::Infallible;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::sync::Arc;

use bombay_durable_drivers::memory::InMemoryStore;
use mnesis_store::bytes::Bytes;
use mnesis_store::{Decode, Encode, PersistedEnvelope, StreamKey};
use parking_lot::Mutex;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use crate::HostedJobQueue;
use crate::application::{App, RunningApp};
use crate::domain::durable::StreamVersion;
use crate::domain::placement::{MigrationGateRefusal, QuiescenceRefusal};
use crate::durable::placement::{FenceRefusal, InMemoryAssignmentError, PlacementClaim};
use crate::durable::{
    AuthorityError, ConfiguredStore, EntityError, FedBy, Handled, HostingEpoch, IntakeStart,
    JobChange, JobDraft, JobQueue, JobQueueHosting, JobRefusal, JobSource, ProjectedEvent,
    QuiesceError, Resolution, StoreConfig,
};
use crate::ports::job::{
    JobAttempt, JobDelivery, JobId, JobOrigin, JobOutcome, JobPhase, JobQueueSchema, JobRow,
    JobSchedule, JobTimings, JobWorker, ManualPersistentClock, PersistentTimestamp, PriorAttempt,
    UniqueKey,
};
use crate::ports::placement::{
    AbortOutcome, AttemptEnd, GrantRenewal, MigrationAuthorityPort, MigrationPortError,
    MigrationRefusal, PlacementAuthorityPort, PlacementPortError, SourceFreeze,
};

use super::super::super::native::{CHANGE, Command, Observations, Wallet, entity, namespace};
use super::super::super::{Gate, Increment, Malformed};
use super::{
    DEADLINE, Failure, PlannedScenario, SETTLE, TERM, Wallets, attempt, changed, cut_over,
    reserve_refusal,
};

/// When the witnesses' timer falls due, in persistent-clock milliseconds.
const DUE: u64 = 1_000;
/// When a rescheduled timer falls due: after HOST's standard lease and skew have passed.
const RESCHEDULED: u64 = 100_000;
/// Past the longest delay before the second attempt of the standard retry policy.
const RETRY_DELAY: Duration = Duration::from_secs(10);
/// Longer than an idle runner waits between two scans.
const IDLE_SCANS: Duration = Duration::from_millis(1_200);
/// A lease that the paused runner renews, and so loses, while the test waits.
const SHORT_LEASE: Duration = Duration::from_millis(400);
const SHORT_SKEW: Duration = Duration::from_millis(50);

type WalletQueueApp = RunningApp<
    (
        HostedJobQueue<
            WalletJobs,
            WalletWorker,
            (FedBy<Wallet<String>, WalletSource>, ()),
            InMemoryStore,
            OwnedCodec,
        >,
        (),
    ),
    ConfiguredStore<InMemoryStore, OwnedCodec>,
>;

fn hosting(value: u64) -> HostingEpoch {
    HostingEpoch::new(attempt(value))
}

fn at(millis: u64) -> PersistentTimestamp {
    PersistentTimestamp::from_unix_millis(millis)
}

fn elapse(clock: &ManualPersistentClock, by: Duration) {
    let _now = clock.advance(by).expect("a representable instant");
}

fn standard_timings() -> JobTimings {
    JobTimings::standard(Duration::from_secs(60)).expect("whole timings")
}

/// Timings under which a paused runner notices within the test that its lease ended.
fn short_timings() -> JobTimings {
    standard_timings()
        .with_max_clock_skew(SHORT_SKEW)
        .and_then(|timings| timings.with_lease(SHORT_LEASE))
        .expect("the lease outlasts the skew")
}

/// How long another runner waits before it reclaims a job claimed under `timings`.
fn reclaimable_after(timings: &JobTimings) -> Duration {
    timings
        .lease()
        .checked_add(timings.max_clock_skew())
        .expect("a representable wait")
}

/// The wallet's events as owned values, which a queue's intake needs.
struct OwnedCodec;

impl Encode<Increment> for OwnedCodec {
    type Error = Infallible;

    fn encode(&self, _: &Increment) -> Result<Bytes, Self::Error> {
        Ok(Bytes::from_static(b"1"))
    }
}

impl Decode<Increment> for OwnedCodec {
    type Output<'event> = Increment;
    type Error = Malformed;

    fn decode<'event>(
        &'event self,
        event: &'event PersistedEnvelope,
    ) -> Result<Self::Output<'event>, Self::Error> {
        if event.payload() == b"1" {
            Ok(Increment)
        } else {
            Err(Malformed)
        }
    }
}

struct WalletJobs;

impl JobQueueSchema for WalletJobs {
    const NAME: &'static str = "wallet-jobs";
    type Payload = String;
}

/// One change an event of `wallet` asks of the queue.
#[derive(Clone, Copy, Debug)]
enum WalletChange {
    /// The timer `tick`, which replaces any live one.
    Tick {
        due: u64,
    },
    CancelTick,
    Send(&'static str),
}

impl WalletChange {
    fn job(&self) -> JobChange<WalletJobs> {
        let tick = || UniqueKey::new(b"tick".as_slice()).expect("a valid unique key");
        match self {
            Self::Tick { due } => JobChange::Enqueue(
                JobDraft::new("tick".to_owned())
                    .scheduled(JobSchedule::At(at(*due)))
                    .unique(tick()),
            ),
            Self::CancelTick => JobChange::Cancel(tick()),
            Self::Send(payload) => JobChange::Enqueue(JobDraft::new((*payload).to_owned())),
        }
    }
}

/// The jobs that the first and the third event of `wallet` ask for. Both hosts derive the same.
#[derive(Clone, Copy, Debug)]
struct WalletSource {
    first: &'static [WalletChange],
    third: &'static [WalletChange],
}

impl WalletSource {
    const fn first(first: &'static [WalletChange]) -> Self {
        Self { first, third: &[] }
    }
}

/// The wallet sets one timer for itself.
const TIMER: WalletSource = WalletSource::first(&[WalletChange::Tick { due: DUE }]);

impl JobSource<WalletJobs> for WalletSource {
    type Event = Increment;

    fn accepts(&self, stream: &StreamKey, _event_type: &str) -> bool {
        *stream == namespace().stream(&entity("wallet"))
    }

    fn changes(
        &self,
        event: &ProjectedEvent<Increment>,
    ) -> impl IntoIterator<Item = JobChange<WalletJobs>> {
        let asked: &[WalletChange] = match event.version.as_u64() {
            1 => self.first,
            3 => self.third,
            _ => &[],
        };
        asked.iter().map(WalletChange::job)
    }
}

/// What the recipient answered to one delivery.
#[derive(Debug)]
enum DeliveryAnswer {
    Applied,
    Recorded,
    Refused(JobRefusal),
    Failed(Failure),
}

/// One delivery that reached the recipient.
#[derive(Debug)]
struct Delivered {
    id: JobId,
    attempt: u32,
    prior: PriorAttempt,
    /// The version of the wallet event that asked for the job.
    origin: u64,
    answer: DeliveryAnswer,
}

/// Every delivery of one host's worker.
struct DeliveryLog {
    applied: Arc<Observations>,
    delivered: Mutex<Vec<Delivered>>,
    answered: Semaphore,
    /// Attempts whose future was dropped before they delivered.
    abandoned: Semaphore,
}

impl DeliveryLog {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            applied: Arc::default(),
            delivered: Mutex::default(),
            answered: Semaphore::new(0),
            abandoned: Semaphore::new(0),
        })
    }

    fn applied(&self) -> usize {
        self.applied.decisions()
    }

    /// The next delivery of this host, once the recipient answered it.
    async fn next(&self) -> Delivered {
        reached(&self.answered).await;
        self.delivered.lock().remove(0)
    }

    fn unread(&self) -> usize {
        self.delivered.lock().len()
    }
}

async fn reached(arrivals: &Semaphore) {
    timeout(DEADLINE, arrivals.acquire())
        .await
        .expect("the attempt gets there")
        .expect("the semaphore stays open")
        .forget();
}

/// Tells the log when the runner drops an attempt before its delivery.
struct Undelivered<'log>(Option<&'log DeliveryLog>);

impl Undelivered<'_> {
    fn delivering(mut self) {
        self.0 = None;
    }
}

impl Drop for Undelivered<'_> {
    fn drop(&mut self) {
        if let Some(log) = self.0 {
            log.abandoned.add_permits(1);
        }
    }
}

/// Where a worker waits for the test.
enum Pause {
    Never,
    BeforeDelivery(Arc<Gate>),
    /// The recipient answered, and the queue does not know it yet.
    BeforeAcknowledgement(Arc<Gate>),
}

/// Applies each job to one wallet, which deduplicates it.
struct WalletWorker {
    recipient: Arc<Wallets>,
    pause: Pause,
    log: Arc<DeliveryLog>,
}

impl WalletWorker {
    async fn deliver(&self, delivery: &JobDelivery) -> DeliveryAnswer {
        loop {
            let command = Command::of(CHANGE, &self.log.applied);
            let refused = match self
                .recipient
                .handle_job::<Command, 0>(delivery, command)
                .await
            {
                Ok(Handled::Decided(_)) => return DeliveryAnswer::Applied,
                Ok(Handled::Recorded(_)) => return DeliveryAnswer::Recorded,
                Err(EntityError::Store(refused)) => refused,
                Err(failure) => return DeliveryAnswer::Failed(failure),
            };
            match *refused {
                // The manual clock stands still, so a deferred job would never run again.
                Resolution::JobRefused(JobRefusal::IntakeBehind) => sleep(SETTLE).await,
                Resolution::JobRefused(refusal) => return DeliveryAnswer::Refused(refusal),
                other => return DeliveryAnswer::Failed(EntityError::Store(Box::new(other))),
            }
        }
    }
}

impl JobWorker<WalletJobs> for WalletWorker {
    type Error = Infallible;

    async fn run(&self, attempt: JobAttempt<String>) -> Result<JobOutcome, Infallible> {
        let undelivered = Undelivered(Some(&self.log));
        if let Pause::BeforeDelivery(gate) = &self.pause {
            gate.wait().await;
        }
        undelivered.delivering();
        let delivery = attempt.delivery();
        let JobOrigin::Event(origin) = delivery.origin() else {
            panic!("every job comes from a wallet event: {delivery:?}");
        };
        let answer = self.deliver(delivery).await;
        let outcome = match &answer {
            DeliveryAnswer::Applied | DeliveryAnswer::Recorded => JobOutcome::Done,
            DeliveryAnswer::Refused(refusal) => refusal.outcome(),
            DeliveryAnswer::Failed(_) => JobOutcome::Retry,
        };
        self.log.delivered.lock().push(Delivered {
            id: *delivery.id(),
            attempt: attempt.attempt().get(),
            prior: attempt.prior(),
            origin: origin.version().get(),
            answer,
        });
        self.log.answered.add_permits(1);
        if let Pause::BeforeAcknowledgement(gate) = &self.pause {
            gate.wait().await;
        }
        Ok(outcome)
    }
}

/// How one host runs the queue.
struct QueueSetup {
    recipient: Arc<Wallets>,
    source: WalletSource,
    pause: Pause,
    timings: JobTimings,
}

impl QueueSetup {
    fn new(recipient: &Arc<Wallets>, source: WalletSource) -> Self {
        Self {
            recipient: Arc::clone(recipient),
            source,
            pause: Pause::Never,
            timings: standard_timings(),
        }
    }

    fn pausing(mut self, pause: Pause) -> Self {
        self.pause = pause;
        self
    }

    fn timed(mut self, timings: JobTimings) -> Self {
        self.timings = timings;
        self
    }
}

/// One host's runner of the shared queue. It runs one job at a time, so a paused attempt keeps it
/// from claiming anything else.
struct HostQueue {
    app: WalletQueueApp,
    log: Arc<DeliveryLog>,
}

impl HostQueue {
    fn queue(&self) -> JobQueue<WalletJobs> {
        self.app.job_queue::<WalletJobs, _>()
    }

    async fn row(&self, id: &JobId) -> Option<JobRow> {
        self.queue()
            .status(id)
            .await
            .expect("the row reads")
            .map(|status| status.row().clone())
    }

    /// The row of `id` once it is in the phase `expected` accepts.
    async fn row_when(&self, id: &JobId, expected: fn(&JobPhase) -> bool) -> JobRow {
        timeout(DEADLINE, async {
            loop {
                match self.row(id).await {
                    Some(row) if expected(&row.fields().phase) => return row,
                    _ => sleep(SETTLE).await,
                }
            }
        })
        .await
        .expect("the row reaches the phase")
    }

    /// Stop the runner once its running attempt settled.
    async fn stop(self) {
        let stopped = self.app.shutdown().await;
        assert!(matches!(stopped, Ok(())), "{stopped:?}");
    }
}

const fn is_scheduled(phase: &JobPhase) -> bool {
    matches!(phase, JobPhase::Scheduled)
}

const fn is_done(phase: &JobPhase) -> bool {
    matches!(phase, JobPhase::Done)
}

impl PlannedScenario {
    /// Freeze HOST's `wallet`, quiesce it, and let REPLACEMENT adopt it with one command.
    async fn hand_off(&self, host: &Arc<Wallets>, expected: u32) -> SourceFreeze {
        let freeze = self.freeze("wallet", 1).await;
        let _image = host.quiesce(&freeze).await.expect("quiescence records");
        let replacement = self.replacement.wallet("wallet");
        assert_eq!(
            changed(replacement.handle::<Command, 0>(self.change()).await),
            expected
        );
        freeze
    }

    /// Commit the event that asks for the jobs on HOST at epoch 1, then retire the actor when
    /// HOST runs cold.
    async fn schedule(&self, residency: Residency) -> Arc<Wallets> {
        let host = self.host().wallet("wallet");
        assert_eq!(changed(host.handle::<Command, 0>(self.change()).await), 1);
        if matches!(residency, Residency::Cold) {
            let retired = self
                .host()
                .family
                .entities()
                .retire_entity(&"wallet".to_owned())
                .await;
            assert!(retired.is_ok(), "{retired:?}");
        }
        host
    }

    /// Start one host's runner over the store both hosts share.
    async fn run_queue(&self, clock: &ManualPersistentClock, setup: QueueSetup) -> HostQueue {
        let log = DeliveryLog::new();
        let worker = WalletWorker {
            recipient: setup.recipient,
            pause: setup.pause,
            log: Arc::clone(&log),
        };
        let app = App::new()
            .store(
                StoreConfig::new(self.raw.clone())
                    .codec(OwnedCodec)
                    .namespace(namespace()),
            )
            .job_queue(
                JobQueueHosting::new(worker, setup.timings)
                    .fed_by::<Wallet<String>, _>(setup.source)
                    .intake_start(IntakeStart::Beginning)
                    .max_running(NonZeroUsize::MIN)
                    .clock(clock.clock()),
            )
            .start()
            .await
            .expect("the queue starts");
        HostQueue { app, log }
    }

    /// REPLACEMENT applies the timer once at epoch 2 in the attempt and after the history that
    /// `expected` names, and its row is settled.
    async fn replacement_applies_once(
        &self,
        clock: &ManualPersistentClock,
        expected: ReclaimedAs,
    ) -> HostQueue {
        let wallet = self.replacement.wallet("wallet");
        let replacement = self.run_queue(clock, QueueSetup::new(&wallet, TIMER)).await;
        let delivered = replacement.log.next().await;
        assert!(
            matches!(delivered.answer, DeliveryAnswer::Applied),
            "{delivered:?}"
        );
        assert_eq!(
            (delivered.attempt, delivered.prior, delivered.origin),
            (2, expected.prior(), 1),
            "{delivered:?}"
        );
        let settled = replacement.row_when(&delivered.id, is_done).await;
        assert_eq!(settled.fields().attempt, 2, "{settled:?}");
        assert_eq!(
            (replacement.log.applied(), replacement.log.unread()),
            (1, 0),
            "REPLACEMENT applies the timer once"
        );
        replacement
    }
}

/// Why REPLACEMENT's attempt is the timer's second.
#[derive(Clone, Copy, Debug)]
enum ReclaimedAs {
    /// HOST reported that its attempt failed.
    Retried,
    /// HOST's lease ended without a report.
    Lapsed,
}

impl ReclaimedAs {
    const fn prior(self) -> PriorAttempt {
        match self {
            Self::Retried => PriorAttempt::Resolved,
            Self::Lapsed => PriorAttempt::Unresolved,
        }
    }
}

/// Whether HOST keeps the wallet's actor resident across the cutover.
#[derive(Clone, Copy, Debug)]
enum Residency {
    Resident,
    Cold,
}

async fn joined<T>(task: JoinHandle<T>) -> T {
    timeout(DEADLINE, task)
        .await
        .expect("the task finishes")
        .expect("joined")
}

/// HOST's epoch-1 writer is refused stale against REPLACEMENT's epoch 2.
fn assert_stale(failure: &Failure) {
    let EntityError::Store(resolution) = failure else {
        panic!("the writer must refuse a stale epoch: {failure:?}");
    };
    let Resolution::Authority(AuthorityError::Stale { offered, current }) = &**resolution else {
        panic!("the writer must refuse a stale epoch: {failure:?}");
    };
    assert_eq!((*offered, *current), (hosting(1), Some(hosting(2))));
}

/// `FAIL-08`: replayed quiescence records and aborts for a cut-over attempt return the recorded
/// end, even after a later commit clears the handoff.
#[tokio::test]
async fn fail08_replayed_handover_results_after_a_cutover_return_the_recorded_end() {
    let mut scenario = PlannedScenario::boot();
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);
    let freeze = scenario.freeze("wallet", 1).await;
    let image = host.quiesce(&freeze).await.expect("quiescence records");
    let replacement = scenario.replacement.wallet("wallet");
    assert_eq!(
        changed(replacement.handle::<Command, 0>(scenario.change()).await),
        2
    );
    let record = cut_over(&scenario.migration("wallet").await).clone();

    for offered in [1, 2] {
        let replayed = MigrationAuthorityPort::record_quiescence(
            &scenario.authority,
            &freeze,
            StreamVersion::new(offered),
        )
        .await
        .expect("a replayed record answers");
        assert_eq!(replayed, image, "the cutover's recorded image");
    }
    for _ in 0..2 {
        let abort = MigrationAuthorityPort::abort(&scenario.authority, &freeze)
            .await
            .expect("a replayed abort answers");
        assert_eq!(abort, AbortOutcome::CutOver(Box::new(record.clone())));
    }

    let _lapsed = scenario
        .authority
        .advance_clock_by(TERM)
        .expect("advance past REPLACEMENT's lease");
    let refused = host
        .handle::<Command, 0>(scenario.change())
        .await
        .expect_err("the resident writer's epoch is stale");
    assert_stale(&refused);
    assert_eq!(changed(scenario.commit(&host).await), 3);
    let read = scenario.migration("wallet").await;
    assert_eq!(
        read.handoff, None,
        "a commit at a higher epoch clears the handoff"
    );
    assert_eq!(
        cut_over(&read),
        &record,
        "the attempt's end outlives the handoff"
    );
    let abort = MigrationAuthorityPort::abort(&scenario.authority, &freeze)
        .await
        .expect("a replayed abort answers");
    assert_eq!(abort, AbortOutcome::CutOver(Box::new(record.clone())));
    let replayed = MigrationAuthorityPort::record_quiescence(
        &scenario.authority,
        &freeze,
        StreamVersion::new(1),
    )
    .await
    .expect("a replayed record answers");
    assert_eq!(replayed, image, "the cutover's recorded image");

    drop(host);
    scenario.shut_down().await;
}

/// `FAIL-08`: a replayed abort of an aborted attempt answers the recorded end, an abort of an
/// unfrozen attempt is `WrongAttempt`, a late quiescence record never restarts the attempt, and
/// an abort replayed after the source lease lapsed reports the source ended.
#[tokio::test]
async fn fail08_replayed_aborts_answer_the_recorded_end_and_never_reopen_a_lapsed_source() {
    let mut scenario = PlannedScenario::boot();
    let other = scenario.host().wallet("other");
    assert_eq!(changed(scenario.commit(&other).await), 1);
    let aborted = scenario.freeze("other", 1).await;
    for _ in 0..2 {
        let abort = MigrationAuthorityPort::abort(&scenario.authority, &aborted)
            .await
            .expect("abort answers");
        assert_eq!(abort, AbortOutcome::Reopened);
    }
    assert_eq!(
        scenario.migration("other").await.last,
        Some(AttemptEnd::Aborted(aborted.clone()))
    );
    let unfrozen = SourceFreeze::new(
        attempt(2),
        scenario.claim("other").await,
        scenario.replacement.holder.clone(),
    )
    .expect("distinct target");
    let wrong = MigrationAuthorityPort::abort(&scenario.authority, &unfrozen).await;
    assert!(
        matches!(
            wrong,
            Err(MigrationPortError::Refused(
                MigrationRefusal::WrongAttempt { active: None }
            ))
        ),
        "{wrong:?}"
    );
    let late = MigrationAuthorityPort::record_quiescence(
        &scenario.authority,
        &aborted,
        StreamVersion::new(1),
    )
    .await;
    assert!(
        matches!(
            late,
            Err(MigrationPortError::Refused(
                MigrationRefusal::WrongAttempt { active: None }
            ))
        ),
        "{late:?}"
    );
    let read = scenario.migration("other").await;
    assert_eq!(
        read.active, None,
        "a late record never restarts the attempt"
    );
    let _lapsed = scenario
        .authority
        .advance_clock_by(TERM)
        .expect("advance past the source lease");
    let ended = MigrationAuthorityPort::abort(&scenario.authority, &aborted)
        .await
        .expect("a replayed abort answers");
    assert!(
        matches!(
            ended,
            AbortOutcome::SourceEnded(FenceRefusal::Expired { .. })
        ),
        "{ended:?}"
    );
    drop(other);
    scenario.shut_down().await;
}

/// `F-39`: the source's delayed renewal of its epoch-1 lease after the cutover is fenced.
#[tokio::test]
async fn f39_a_delayed_source_renewal_after_the_cutover_is_fenced() {
    let mut scenario = PlannedScenario::boot();
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);
    let freeze = scenario.hand_off(&host, 2).await;

    let renewed = PlacementAuthorityPort::renew(
        &scenario.authority,
        GrantRenewal {
            claim: freeze.source().clone(),
            term: TERM,
        },
    )
    .await;
    let Err(PlacementPortError::Fence(FenceRefusal::Epoch(mismatch))) = renewed else {
        panic!("the epoch-1 renewal is fenced by epoch 2: {renewed:?}");
    };
    assert_eq!(
        (mismatch.offered(), mismatch.current()),
        (hosting(1), Some(hosting(2)))
    );
    let holder: PlacementClaim = scenario.claim("wallet").await;
    assert_eq!(holder.holder, scenario.replacement.holder);
    assert_eq!(holder.epoch.get().get(), 2);
    drop(host);
    scenario.shut_down().await;
}

/// `FAIL-08`: a HOST quiescence held at the barrier while REPLACEMENT confirms is refused by the
/// re-observed gate and does not reopen HOST. A late quiescence then finds no freeze, the resident
/// writer refuses the next command as stale, and the command after that runs cold and is fenced
/// by the handoff.
#[tokio::test]
async fn fail08_a_quiescence_completing_after_the_cutover_does_not_reopen_the_source() {
    let mut scenario = PlannedScenario::boot();
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);
    let in_flight = scenario.spawn(&host);
    let held = scenario.held().await;
    let freeze = scenario.freeze("wallet", 1).await;
    let quiescing = PlannedScenario::spawn_quiesce(&host, &freeze);
    sleep(SETTLE).await;
    assert!(!quiescing.is_finished(), "the barrier waits for the turn");
    let image = MigrationAuthorityPort::record_quiescence(
        &scenario.authority,
        &freeze,
        StreamVersion::new(1),
    )
    .await
    .expect("the recovered image records");
    let replacement = scenario.replacement.wallet("wallet");
    assert_eq!(
        changed(replacement.handle::<Command, 0>(scenario.change()).await),
        2
    );
    assert_eq!(
        cut_over(&scenario.migration("wallet").await).recovery,
        image.recovery
    );

    drop(held);
    let lost = joined(in_flight).await;
    assert!(
        matches!(lost, Err(EntityError::Uncertain { .. })),
        "the held turn's write never lands, so its outcome is uncertain: {lost:?}"
    );
    let refused = joined(quiescing).await;
    assert!(
        matches!(
            refused,
            Err(QuiesceError::Quiescence(QuiescenceRefusal::Gate(
                MigrationGateRefusal::Open
            )))
        ),
        "{refused:?}"
    );
    let late = host.quiesce(&freeze).await;
    assert!(matches!(late, Err(QuiesceError::NotFrozen)), "{late:?}");
    let stale = host
        .handle::<Command, 0>(scenario.change())
        .await
        .expect_err("the resident writer's epoch is stale");
    assert_stale(&stale);
    let late = host.quiesce(&freeze).await;
    assert!(matches!(late, Err(QuiesceError::NotFrozen)), "{late:?}");
    let epoch = host.hosting_epoch().await;
    assert!(
        matches!(epoch, Ok(None)),
        "the cold source stays cold: {epoch:?}"
    );
    let fenced = host
        .handle::<Command, 0>(scenario.change())
        .await
        .expect_err("the cold source is fenced by the handoff");
    assert!(
        matches!(
            reserve_refusal(&fenced),
            InMemoryAssignmentError::HandedOff(id) if *id == freeze.id()
        ),
        "{fenced:?}"
    );
    assert_eq!(scenario.events("wallet").await, 2);
    assert_eq!(
        scenario.claim("wallet").await.holder,
        scenario.replacement.holder
    );
    drop((host, replacement));
    scenario.shut_down().await;
}

/// `REM-06`: HOST's claim paused before its delivery across the cutover lapses with its lease, so
/// HOST never delivers; REPLACEMENT reclaims the job and applies the timer once.
#[tokio::test]
async fn rem06_a_claim_paused_before_its_reload_is_fenced_across_the_cutover() {
    for residency in [Residency::Resident, Residency::Cold] {
        let scenario = PlannedScenario::boot_direct();
        let clock = ManualPersistentClock::starting_at(at(DUE));
        let host = scenario.schedule(residency).await;
        let gate = Gate::closed();
        let host_queue = scenario
            .run_queue(
                &clock,
                QueueSetup::new(&host, TIMER)
                    .pausing(Pause::BeforeDelivery(Arc::clone(&gate)))
                    .timed(short_timings()),
            )
            .await;
        gate.entered(1).await;
        let _freeze = scenario.hand_off(&host, 2).await;

        elapse(&clock, SHORT_LEASE);
        reached(&host_queue.log.abandoned).await;
        gate.release.add_permits(1);
        let host_log = Arc::clone(&host_queue.log);
        host_queue.stop().await;
        assert_eq!(
            (host_log.unread(), host_log.applied()),
            (0, 0),
            "{residency:?}: HOST lost its claim before it delivered"
        );

        elapse(&clock, SHORT_SKEW);
        let replacement = scenario
            .replacement_applies_once(&clock, ReclaimedAs::Lapsed)
            .await;
        assert_eq!(scenario.events("wallet").await, 3, "{residency:?}");
        replacement.stop().await;
        drop(host);
        scenario.shut_down().await;
    }
}

/// `REM-06`: a resident HOST's delivery paused across the cutover is refused as stale at
/// admission; the job is retried and never settled as done, and REPLACEMENT applies the timer
/// once.
#[tokio::test]
async fn rem06_a_resident_delivery_paused_across_the_cutover_is_stale_and_never_consumed() {
    let scenario = PlannedScenario::boot_direct();
    let clock = ManualPersistentClock::starting_at(at(DUE));
    let host = scenario.schedule(Residency::Resident).await;
    let gate = Gate::closed();
    let host_queue = scenario
        .run_queue(
            &clock,
            QueueSetup::new(&host, TIMER).pausing(Pause::BeforeDelivery(Arc::clone(&gate))),
        )
        .await;
    gate.entered(1).await;
    let _freeze = scenario.hand_off(&host, 2).await;

    gate.release.add_permits(1);
    let late = host_queue.log.next().await;
    let DeliveryAnswer::Failed(cause) = &late.answer else {
        panic!("the stale delivery is reported: {late:?}");
    };
    assert_stale(cause);
    assert_eq!(
        (late.attempt, late.prior, late.origin),
        (1, PriorAttempt::Resolved, 1)
    );
    let row = host_queue.row_when(&late.id, is_scheduled).await;
    assert_eq!(
        (row.fields().attempt, row.fields().prior),
        (1, PriorAttempt::Resolved),
        "the failed attempt leaves the job to retry: {row:?}"
    );
    assert_eq!((host_queue.log.applied(), host_queue.log.unread()), (0, 0));
    host_queue.stop().await;

    elapse(&clock, RETRY_DELAY);
    let replacement = scenario
        .replacement_applies_once(&clock, ReclaimedAs::Retried)
        .await;
    assert_eq!(scenario.events("wallet").await, 3);
    replacement.stop().await;
    drop(host);
    scenario.shut_down().await;
}

/// Which host's delivery reaches the store first after the cutover.
#[derive(Clone, Copy, Debug)]
enum Order {
    HostFirst,
    ReplacementFirst,
}

/// `REM-06`: a cold HOST's delivery paused across the cutover classifies before its epoch check.
/// Before REPLACEMENT applies the timer it is fenced by the handoff and leaves the job to retry;
/// after, it is already recorded and its settlement is refused because REPLACEMENT's claim
/// settled the row. Either way REPLACEMENT applies the timer once.
#[tokio::test]
async fn rem06_a_cold_delivery_paused_across_the_cutover_is_fenced_in_either_order() {
    for order in [Order::HostFirst, Order::ReplacementFirst] {
        let scenario = PlannedScenario::boot_direct();
        let clock = ManualPersistentClock::starting_at(at(DUE));
        let host = scenario.schedule(Residency::Cold).await;
        let gate = Gate::closed();
        let host_queue = scenario
            .run_queue(
                &clock,
                QueueSetup::new(&host, TIMER).pausing(Pause::BeforeDelivery(Arc::clone(&gate))),
            )
            .await;
        gate.entered(1).await;
        let freeze = scenario.hand_off(&host, 2).await;

        let host_log = Arc::clone(&host_queue.log);
        let replacement = match order {
            Order::HostFirst => {
                gate.release.add_permits(1);
                let late = host_log.next().await;
                let DeliveryAnswer::Failed(cause) = &late.answer else {
                    panic!("{order:?}: the fenced delivery is reported: {late:?}");
                };
                assert!(
                    matches!(
                        reserve_refusal(cause),
                        InMemoryAssignmentError::HandedOff(id) if *id == freeze.id()
                    ),
                    "{order:?}: {cause:?}"
                );
                let row = host_queue.row_when(&late.id, is_scheduled).await;
                assert_eq!(row.fields().attempt, 1, "{order:?}: {row:?}");
                host_queue.stop().await;
                elapse(&clock, RETRY_DELAY);
                scenario
                    .replacement_applies_once(&clock, ReclaimedAs::Retried)
                    .await
            }
            Order::ReplacementFirst => {
                elapse(&clock, reclaimable_after(&standard_timings()));
                let replacement = scenario
                    .replacement_applies_once(&clock, ReclaimedAs::Lapsed)
                    .await;
                gate.release.add_permits(1);
                let late = host_log.next().await;
                assert!(
                    matches!(late.answer, DeliveryAnswer::Recorded),
                    "{order:?}: {late:?}"
                );
                let settled = replacement.row(&late.id).await;
                host_queue.stop().await;
                assert_eq!(
                    replacement.row(&late.id).await,
                    settled,
                    "{order:?}: HOST's lost claim settles nothing"
                );
                let row = settled.expect("a settled row is kept");
                assert_eq!(
                    (&row.fields().phase, row.fields().attempt),
                    (&JobPhase::Done, 2),
                    "{order:?}"
                );
                replacement
            }
        };
        assert_eq!(
            (host_log.applied(), host_log.unread()),
            (0, 0),
            "{order:?}: HOST delivers once and applies nothing"
        );
        assert_eq!(scenario.events("wallet").await, 3, "{order:?}");
        replacement.stop().await;
        drop(host);
        scenario.shut_down().await;
    }
}

/// How REPLACEMENT changes the timer while both hosts hold an attempt of its first job.
#[derive(Clone, Copy, Debug)]
enum Change {
    Cancel,
    Reschedule,
}

impl Change {
    /// The first event sets the timer; the third, which REPLACEMENT commits, changes it.
    const fn source(self) -> WalletSource {
        WalletSource {
            first: TIMER.first,
            third: match self {
                Self::Cancel => &[WalletChange::CancelTick],
                Self::Reschedule => &[WalletChange::Tick { due: RESCHEDULED }],
            },
        }
    }
}

/// `REM-06`: REPLACEMENT cancels or reschedules the timer at epoch 2 while HOST holds its first
/// attempt and REPLACEMENT's own runner holds the reclaimed one. HOST's late delivery is refused
/// as stale, REPLACEMENT's reports the old job superseded, and only a rescheduled job fires.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "keep the ordered handoff between both hosts in one scenario"
)]
async fn rem06_cancel_and_reschedule_on_the_target_fire_only_the_new_generation() {
    for change in [Change::Cancel, Change::Reschedule] {
        let scenario = PlannedScenario::boot_direct();
        let clock = ManualPersistentClock::starting_at(at(DUE));
        let host = scenario.schedule(Residency::Resident).await;
        let host_gate = Gate::closed();
        let host_queue = scenario
            .run_queue(
                &clock,
                QueueSetup::new(&host, change.source())
                    .pausing(Pause::BeforeDelivery(Arc::clone(&host_gate))),
            )
            .await;
        host_gate.entered(1).await;
        let _freeze = scenario.hand_off(&host, 2).await;

        let lapse = reclaimable_after(&standard_timings());
        elapse(&clock, lapse);
        let wallet = scenario.replacement.wallet("wallet");
        let gate = Gate::closed();
        let replacement = scenario
            .run_queue(
                &clock,
                QueueSetup::new(&wallet, change.source())
                    .pausing(Pause::BeforeDelivery(Arc::clone(&gate))),
            )
            .await;
        gate.entered(1).await;
        assert_eq!(
            changed(wallet.handle::<Command, 0>(scenario.change()).await),
            3
        );

        gate.release.add_permits(1);
        let superseded = replacement.log.next().await;
        assert!(
            matches!(
                superseded.answer,
                DeliveryAnswer::Refused(JobRefusal::Superseded)
            ),
            "{change:?}: {superseded:?}"
        );
        assert_eq!(
            (superseded.attempt, superseded.prior, superseded.origin),
            (2, PriorAttempt::Unresolved, 1),
            "{change:?}"
        );
        host_gate.release.add_permits(1);
        let late = host_queue.log.next().await;
        let DeliveryAnswer::Failed(cause) = &late.answer else {
            panic!("{change:?}: HOST's stale delivery is reported: {late:?}");
        };
        assert_stale(cause);
        assert_eq!(late.id, superseded.id, "{change:?}: both held one job");
        let host_log = Arc::clone(&host_queue.log);
        host_queue.stop().await;
        assert_eq!(
            replacement.row(&superseded.id).await,
            None,
            "{change:?}: the first job is gone"
        );

        gate.release.add_permits(1);
        elapse(
            &clock,
            at(RESCHEDULED)
                .checked_since(at(DUE))
                .and_then(|until_due| until_due.checked_sub(lapse))
                .expect("the lease ends before the rescheduled instant"),
        );
        let fired = match change {
            Change::Cancel => {
                sleep(IDLE_SCANS).await;
                0
            }
            Change::Reschedule => {
                let fresh = replacement.log.next().await;
                assert!(
                    matches!(fresh.answer, DeliveryAnswer::Applied),
                    "{change:?}: {fresh:?}"
                );
                assert_eq!(
                    (fresh.attempt, fresh.prior, fresh.origin),
                    (1, PriorAttempt::Resolved, 3),
                    "{change:?}: only the job of the third event fires"
                );
                let _settled = replacement.row_when(&fresh.id, is_done).await;
                1
            }
        };
        assert_eq!(
            (
                replacement.log.unread(),
                host_log.unread(),
                host_log.applied(),
                replacement.log.applied()
            ),
            (0, 0, 0, fired),
            "{change:?}"
        );
        assert_eq!(scenario.events("wallet").await, 3 + fired, "{change:?}");
        replacement.stop().await;
        drop((host, wallet));
        scenario.shut_down().await;
    }
}

impl PlannedScenario {
    /// An activated REPLACEMENT recipient of the wallet's sends.
    async fn recipient(&self) -> Arc<Wallets> {
        let recipient = self.replacement.wallet("recipient");
        let _activated = recipient.activate().await.expect("the recipient activates");
        recipient
    }
}

/// `OUT-05`: a send HOST was delivering at the transfer and one it committed before the freeze
/// are each applied once at the recipient. HOST's paused delivery is deduplicated, and its lost
/// claim settles nothing.
#[tokio::test]
async fn out05_intents_pending_at_the_cutover_are_applied_once_and_the_old_relay_is_fenced() {
    const SENDS: WalletSource = WalletSource::first(&[
        WalletChange::Send("publishing"),
        WalletChange::Send("ready"),
    ]);
    let scenario = PlannedScenario::boot_direct();
    let clock = ManualPersistentClock::starting_at(at(DUE));
    let recipient = scenario.recipient().await;
    let host = scenario.schedule(Residency::Resident).await;
    let gate = Gate::closed();
    let host_queue = scenario
        .run_queue(
            &clock,
            QueueSetup::new(&recipient, SENDS).pausing(Pause::BeforeDelivery(Arc::clone(&gate))),
        )
        .await;
    gate.entered(1).await;
    let _freeze = scenario.hand_off(&host, 2).await;

    let replacement = scenario
        .run_queue(&clock, QueueSetup::new(&recipient, SENDS))
        .await;
    let ready = replacement.log.next().await;
    assert!(matches!(ready.answer, DeliveryAnswer::Applied), "{ready:?}");
    assert_eq!(
        (ready.attempt, ready.prior, replacement.log.applied()),
        (1, PriorAttempt::Resolved, 1),
        "REPLACEMENT delivers the ready send and leaves HOST's claim alone: {ready:?}"
    );
    let _settled = replacement.row_when(&ready.id, is_done).await;
    elapse(&clock, reclaimable_after(&standard_timings()));
    let reclaimed = replacement.log.next().await;
    assert!(
        matches!(reclaimed.answer, DeliveryAnswer::Applied),
        "{reclaimed:?}"
    );
    assert_eq!(
        (reclaimed.attempt, reclaimed.prior),
        (2, PriorAttempt::Unresolved),
        "REPLACEMENT recovers the send HOST held: {reclaimed:?}"
    );
    assert_ne!(reclaimed.id, ready.id);
    let settled = replacement.row_when(&reclaimed.id, is_done).await;

    gate.release.add_permits(1);
    let late = host_queue.log.next().await;
    assert!(matches!(late.answer, DeliveryAnswer::Recorded), "{late:?}");
    assert_eq!((late.id, late.attempt), (reclaimed.id, 1));
    let host_log = Arc::clone(&host_queue.log);
    host_queue.stop().await;
    assert_eq!(
        replacement.row(&reclaimed.id).await,
        Some(settled),
        "HOST's lost claim settles nothing"
    );
    assert_eq!(
        (replacement.log.applied(), host_log.applied()),
        (2, 0),
        "each send is applied once; HOST's late delivery is deduplicated"
    );
    assert_eq!((replacement.log.unread(), host_log.unread()), (0, 0));
    assert_eq!(scenario.events("recipient").await, 2);
    replacement.stop().await;
    drop((host, recipient));
    scenario.shut_down().await;
}

/// `OUT-05`: the recipient committed HOST's epoch-1 delivery, but its acknowledgement reaches
/// HOST only after the cutover. The late settlement is refused by REPLACEMENT's claim, and
/// REPLACEMENT's recovery delivers the job again into the recipient's deduplication.
#[tokio::test]
async fn out05_a_late_acknowledgement_after_the_cutover_is_fenced() {
    const SEND: WalletSource = WalletSource::first(&[WalletChange::Send("acknowledged")]);
    let scenario = PlannedScenario::boot_direct();
    let clock = ManualPersistentClock::starting_at(at(DUE));
    let recipient = scenario.recipient().await;
    let host = scenario.schedule(Residency::Resident).await;
    let host_gate = Gate::closed();
    let host_queue = scenario
        .run_queue(
            &clock,
            QueueSetup::new(&recipient, SEND)
                .pausing(Pause::BeforeAcknowledgement(Arc::clone(&host_gate))),
        )
        .await;
    host_gate.entered(1).await;
    let accepted = host_queue.log.next().await;
    assert!(
        matches!(accepted.answer, DeliveryAnswer::Applied),
        "{accepted:?}"
    );
    assert_eq!((accepted.attempt, host_queue.log.applied()), (1, 1));
    let _freeze = scenario.hand_off(&host, 2).await;

    elapse(&clock, reclaimable_after(&standard_timings()));
    let gate = Gate::closed();
    let replacement = scenario
        .run_queue(
            &clock,
            QueueSetup::new(&recipient, SEND).pausing(Pause::BeforeDelivery(Arc::clone(&gate))),
        )
        .await;
    gate.entered(1).await;
    let reclaimed = replacement
        .row(&accepted.id)
        .await
        .expect("the reclaimed row");
    assert!(
        matches!(reclaimed.fields().phase, JobPhase::Running { .. }),
        "{reclaimed:?}"
    );
    assert_eq!(
        (reclaimed.fields().attempt, reclaimed.fields().prior),
        (2, PriorAttempt::Unresolved)
    );

    host_gate.release.add_permits(1);
    let host_log = Arc::clone(&host_queue.log);
    host_queue.stop().await;
    assert_eq!(
        replacement.row(&accepted.id).await,
        Some(reclaimed),
        "HOST's late acknowledgement settles nothing"
    );

    gate.release.add_permits(1);
    let recovered = replacement.log.next().await;
    assert!(
        matches!(recovered.answer, DeliveryAnswer::Recorded),
        "{recovered:?}"
    );
    assert_eq!((recovered.id, recovered.attempt), (accepted.id, 2));
    let settled = replacement.row_when(&accepted.id, is_done).await;
    assert_eq!(settled.fields().attempt, 2, "{settled:?}");
    assert_eq!(
        (host_log.applied(), replacement.log.applied()),
        (1, 0),
        "the recipient applies the send once and deduplicates REPLACEMENT's delivery"
    );
    assert_eq!(scenario.events("recipient").await, 1);
    replacement.stop().await;
    drop((host, recipient));
    scenario.shut_down().await;
}
