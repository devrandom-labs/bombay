mod application_support;
use application_support::{retired, retired_clean, within};
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::router::{
    self, BindingCapacity, KeyedAdmissionRejection, KeyedCommand, KeyedDiagnostic, KeyedOutcome,
    KeyedPool,
};
use behavior_actors::pool::{
    Admission, Assignment, BacklogCapacity, Completion, FailOnInterruption, PoolFailureReaction,
    PoolRecovery, SubmissionId, pool_worker,
};
use behavior_actors::worker::{ImmediateStartup, OrderedRoles, StartupLimit, WorkerSubmission};
use behavior_actors::{Exit, ReplyRoute};
use bombay::actors::ActorExt;
use bombay::actors::external::{AsyncRequest, Outcome};
use bombay::behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EstablishedDelivery,
    EstablishedRecipient, EventLayer, InitializationTurn, InterpreterRequests, MessageProtocol,
    Never, NoBirths, OwnedItem, Recipient, ReportToParent, SendLayer, User,
};
use bombay::prelude::MailAddr;
use bombay::testing::{CapabilityHost, PendingCapability, capability_host};
use bombay::{
    ActorFailureAssessment, App, ExternalActor, MailboxCapacity, RetirementAssessment,
    ShutdownReport, TrySendError,
};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{Notify, mpsc};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ShardRole {
    Primary,
    Unknown,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Hash)]
struct ShardKey(&'static str);

fn select_shard(key: &ShardKey) -> ShardRole {
    if key.0.starts_with("unknown-") {
        ShardRole::Unknown
    } else {
        ShardRole::Primary
    }
}

type KeySelector = fn(&ShardKey) -> ShardRole;

struct ImmediateShardWorker;

#[pool_worker(addr = MailAddr, result = usize)]
#[allow(
    clippy::unused_self,
    clippy::unnecessary_wraps,
    reason = "the pool-worker contract is a fallible Behavior fold"
)]
impl ImmediateShardWorker {
    fn transition(&mut self, assignment: Assignment<String>) -> WorkerActed<Self> {
        let len = assignment.payload().len();
        Ok(Actions::cont().with_send(assignment.complete(len)))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct HoldKeyedJob {
    payload: String,
}

impl OwnedItem for HoldKeyedJob {
    type Accepted = usize;
    type Rejection = Never;
    type Prerequisite = Never;
}

type HoldOutcome = Outcome<HoldKeyedJob, Never>;
type HoldTicket = PendingCapability<HoldKeyedJob, Never>;
type HoldWorkerEvent = EventLayer<HoldOutcome, User<MailAddr, Assignment<String>>>;

struct HoldShardWorker {
    active: Option<Assignment<String>>,
}

impl HoldShardWorker {
    const fn new() -> Self {
        Self { active: None }
    }
}

impl BehaviorBase for HoldShardWorker {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for HoldShardWorker {
    type Protocol = MessageProtocol<MailAddr, Assignment<String>>;
    type Event = HoldWorkerEvent;
    type Sends = SendLayer<
        InterpreterRequests<AsyncRequest<HoldKeyedJob, Never>>,
        InterpreterRequests<ReportToParent<Completion<usize>>>,
    >;
    type Ph = Never;
    type Birth = NoBirths;
    type Error = Never;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Inner(User {
                message: assignment,
                ..
            }) => {
                let request = HoldKeyedJob {
                    payload: assignment.payload().clone(),
                };
                self.active = Some(assignment);
                Ok(Actions::cont().with_send(AsyncRequest::new(request)))
            }
            EventLayer::Owned(Outcome::Completed(result)) => {
                let assignment = self
                    .active
                    .take()
                    .expect("a completed hold corresponds to one active assignment");
                Ok(Actions::cont().with_send(assignment.complete(result)))
            }
            EventLayer::Owned(
                Outcome::Rejected { reason, .. } | Outcome::Uncertain { reason, .. },
            ) => match reason {},
        }
    }
}

type ShardOutcome = KeyedOutcome<ShardKey, ShardRole, String, usize>;
type ShardOutcomes = MessageProtocol<MailAddr, ShardOutcome>;
type ShardCommandProtocol =
    MessageProtocol<MailAddr, KeyedCommand<MailAddr, ShardKey, ShardRole, String, usize>>;
type ShardDiagnostic = KeyedDiagnostic<
    ShardRole,
    ImmediateShardWorker,
    ImmediateStartup,
    Never,
    ShardKey,
    String,
    usize,
>;
type ShardDiagnostics = MessageProtocol<MailAddr, ShardDiagnostic>;
type HoldShardDiagnostic =
    KeyedDiagnostic<ShardRole, HoldShardWorker, ImmediateStartup, Never, ShardKey, String, usize>;
type HoldShardDiagnostics = MessageProtocol<MailAddr, HoldShardDiagnostic>;

enum ForwardedOutcome {
    Sentinel,
    Observed {
        customer_tag: &'static str,
        outcome: ShardOutcome,
    },
}

type ForwardedOutcomes = MessageProtocol<MailAddr, ForwardedOutcome>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CustomerRetention {
    StayAlive,
    StopAfterCount(usize),
}

struct LogicalCustomer {
    tag: &'static str,
    sink: EstablishedRecipient<ForwardedOutcomes>,
    retention: CustomerRetention,
    received: usize,
    first_seen: Option<Arc<Notify>>,
}

impl LogicalCustomer {
    fn staying_alive(tag: &'static str, sink: EstablishedRecipient<ForwardedOutcomes>) -> Self {
        Self {
            tag,
            sink,
            retention: CustomerRetention::StayAlive,
            received: 0,
            first_seen: None,
        }
    }

    fn staying_alive_notifying(
        tag: &'static str,
        sink: EstablishedRecipient<ForwardedOutcomes>,
        first_seen: Arc<Notify>,
    ) -> Self {
        Self {
            tag,
            sink,
            retention: CustomerRetention::StayAlive,
            received: 0,
            first_seen: Some(first_seen),
        }
    }

    fn stopping_after(
        tag: &'static str,
        sink: EstablishedRecipient<ForwardedOutcomes>,
        count: usize,
    ) -> Self {
        Self {
            tag,
            sink,
            retention: CustomerRetention::StopAfterCount(count),
            received: 0,
            first_seen: None,
        }
    }
}

impl BehaviorBase for LogicalCustomer {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for LogicalCustomer {
    type Protocol = ShardOutcomes;
    type Event = User<MailAddr, ShardOutcome>;
    type Sends = Vec<EstablishedDelivery<ForwardedOutcomes>>;
    type Ph = Never;
    type Birth = NoBirths;
    type Error = Never;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        self.received += 1;
        if let Some(notify) = self.first_seen.take() {
            notify.notify_one();
        }
        let delivery = EstablishedDelivery::new(
            self.sink.clone(),
            ForwardedOutcome::Observed {
                customer_tag: self.tag,
                outcome: event.message,
            },
        );
        match self.retention {
            CustomerRetention::StopAfterCount(limit) if self.received >= limit => {
                Ok(Actions::stop().with_send(delivery))
            }
            CustomerRetention::StayAlive | CustomerRetention::StopAfterCount(_) => {
                Ok(Actions::cont().with_send(delivery))
            }
        }
    }
}

fn build_immediate_keyed_pool(
    diagnostics: EstablishedRecipient<ShardDiagnostics>,
) -> KeyedPool<
    ShardRole,
    ImmediateShardWorker,
    ImmediateStartup,
    Never,
    KeySelector,
    EstablishedRecipient<ShardDiagnostics>,
    ShardKey,
    String,
    usize,
    FailOnInterruption,
> {
    router::new(
        |_: &ShardRole| WorkerSubmission::immediate(ImmediateShardWorker),
        OrderedRoles::new(ShardRole::Primary, []).expect("single shard role"),
        select_shard as KeySelector,
        router::Config {
            startup: StartupLimit::new(1).expect("one activation"),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(8),
            dwell: None,
            bindings: BindingCapacity::new(16).expect("positive binding capacity"),
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(diagnostics),
        },
    )
    .unwrap_or_else(|_| panic!("immediate keyed pool builds"))
}

fn build_hold_keyed_pool(
    diagnostics: EstablishedRecipient<HoldShardDiagnostics>,
) -> KeyedPool<
    ShardRole,
    HoldShardWorker,
    ImmediateStartup,
    Never,
    KeySelector,
    EstablishedRecipient<HoldShardDiagnostics>,
    ShardKey,
    String,
    usize,
    FailOnInterruption,
> {
    router::new(
        |_: &ShardRole| WorkerSubmission::immediate(HoldShardWorker::new()),
        OrderedRoles::new(ShardRole::Primary, []).expect("single shard role"),
        select_shard as KeySelector,
        router::Config {
            startup: StartupLimit::new(1).expect("one activation"),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(8),
            dwell: None,
            bindings: BindingCapacity::new(16).expect("positive binding capacity"),
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(diagnostics),
        },
    )
    .unwrap_or_else(|_| panic!("hold keyed pool builds"))
}

async fn submit_keyed(
    sender: &ExternalActor<ShardOutcomes>,
    pool: &EstablishedRecipient<ShardCommandProtocol>,
    submission: u64,
    key: &'static str,
    payload: &str,
    route: ReplyRoute<ShardOutcomes>,
) {
    sender
        .send(
            pool,
            KeyedCommand::submit(
                SubmissionId::new(submission),
                ShardKey(key),
                String::from(payload),
                route,
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("submit keyed command");
}

async fn next_exact(customer: &mut ExternalActor<ShardOutcomes>) -> ShardOutcome {
    within(customer.receive())
        .await
        .expect("exact customer receives keyed outcome")
        .message
}

async fn next_forwarded(
    sink: &mut ExternalActor<ForwardedOutcomes>,
) -> (&'static str, ShardOutcome) {
    match within(sink.receive())
        .await
        .expect("sink receives forwarded logical customer outcome")
        .message
    {
        ForwardedOutcome::Observed {
            customer_tag,
            outcome,
        } => (customer_tag, outcome),
        ForwardedOutcome::Sentinel => panic!("unexpected sentinel after draining"),
    }
}

/// Verify the exact number of `KeyedDiagnostic` messages delivered to `diagnostics`.
///
/// In `bombay-behavior-actors 0.34.0`, `CustomerDelivery::ReturnToEmitter = NoReturnToEmitter`
/// (so rejected customer deliveries surface via `ItemSettlement::Rejected` ->
/// `ActorFailureAssessment::FailuresFound`), while `KeyedPool` emits one
/// `KeyedDiagnosticCause::BindingRemoved` diagnostic per retained key binding on shutdown.
async fn assert_diagnostic_count<P>(diagnostics: &mut ExternalActor<P>, expected: usize)
where
    P: bombay::behavior::Protocol<Addr = MailAddr>,
    P::Msg: Send + core::fmt::Debug,
{
    for index in 0..expected {
        let received = within(diagnostics.receive()).await;
        assert!(
            received.is_some(),
            "expected diagnostic {index} of {expected} on shutdown"
        );
    }
    diagnostics.close_admission();
    let unexpected = diagnostics.receive().await;
    assert!(
        unexpected.is_none(),
        "unexpected extra pool diagnostic beyond {expected}: {unexpected:?}"
    );
}

fn assert_row_assessment(
    report: &ShutdownReport,
    address: MailAddr,
    expected_failures: ActorFailureAssessment,
) {
    let row = report
        .actors()
        .iter()
        .find(|actor| actor.address() == address)
        .unwrap_or_else(|| panic!("expected retired actor row for {address:?}"));
    assert_eq!(
        row.retirement().retirement(),
        RetirementAssessment::Established,
        "actor {address:?} must establish retirement"
    );
    assert_eq!(
        row.retirement().failures(),
        expected_failures,
        "actor {address:?} failure assessment mismatch"
    );
}

fn prefill_sentinel_outcome(slot: u64) -> ShardOutcome {
    KeyedOutcome::Rejected {
        submission: SubmissionId::new(slot),
        key: ShardKey("sentinel"),
        payload: String::from("prefill"),
        reason: KeyedAdmissionRejection::UnknownSelectedRole,
    }
}

fn assert_batch_outcomes(
    outcomes: Vec<ShardOutcome>,
    expected_accepted: &[u64],
    expected_rejected: &[u64],
    expected_len: usize,
) {
    let mut accepted_subs = BTreeSet::new();
    let mut accepted_jobs = Vec::new();
    let mut completed_jobs = Vec::new();
    let mut rejected_subs = BTreeSet::new();
    for outcome in outcomes {
        match outcome {
            KeyedOutcome::Accepted {
                submission, job, ..
            } => {
                let inserted = accepted_subs.insert(submission.get());
                assert!(inserted, "duplicate Accepted submission {submission:?}");
                accepted_jobs.push(job);
            }
            KeyedOutcome::Completed {
                job, worker_result, ..
            } => {
                assert_eq!(worker_result, expected_len);
                completed_jobs.push(job);
            }
            KeyedOutcome::Rejected {
                submission, reason, ..
            } => {
                assert_eq!(reason, KeyedAdmissionRejection::UnknownSelectedRole);
                let inserted = rejected_subs.insert(submission.get());
                assert!(inserted, "duplicate Rejected submission {submission:?}");
            }
            KeyedOutcome::ReturnedQueued { .. }
            | KeyedOutcome::ReturnedAssigned { .. }
            | KeyedOutcome::AssignedFailed { .. } => {
                panic!("unexpected returned or failed outcome during slow-customer backpressure")
            }
        }
    }
    let expected_accepted_set: BTreeSet<u64> = expected_accepted.iter().copied().collect();
    let expected_rejected_set: BTreeSet<u64> = expected_rejected.iter().copied().collect();
    assert_eq!(accepted_subs, expected_accepted_set);
    assert_eq!(rejected_subs, expected_rejected_set);
    assert_eq!(completed_jobs.len(), accepted_jobs.len());
    for job in &accepted_jobs {
        assert!(completed_jobs.contains(job));
    }
}

fn spawn_backpressure_batch(
    driver: ExternalActor<ShardOutcomes>,
    pool: EstablishedRecipient<ShardCommandProtocol>,
    route: ReplyRoute<ShardOutcomes>,
    accepted_ids: Vec<u64>,
    rejected_ids: Vec<u64>,
    payload: &'static str,
) -> (
    tokio::task::JoinHandle<ExternalActor<ShardOutcomes>>,
    tokio::sync::oneshot::Receiver<()>,
) {
    let (first_sent_tx, first_sent_rx) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn(async move {
        let mut signal = Some(first_sent_tx);
        for id in accepted_ids {
            driver
                .send(
                    &pool,
                    KeyedCommand::submit(
                        SubmissionId::new(id),
                        ShardKey("acct-slow"),
                        String::from(payload),
                        route.clone(),
                        Admission::at(Instant::now()),
                    ),
                )
                .await
                .expect("submit accepted job");
            if let Some(tx) = signal.take() {
                let _notified = tx.send(());
            }
        }
        for id in rejected_ids {
            driver
                .send(
                    &pool,
                    KeyedCommand::submit(
                        SubmissionId::new(id),
                        ShardKey("unknown-slow"),
                        String::from("reject-me"),
                        route.clone(),
                        Admission::at(Instant::now()),
                    ),
                )
                .await
                .expect("submit rejected job");
        }
        driver
    });
    (handle, first_sent_rx)
}

#[tokio::test]
async fn keyed_pool_backpressures_slow_exact_customer_without_dropping_outcomes() {
    // MailboxCapacity::new(1) rounds up to the runtime minimum of 2 slots.
    let min_capacity = MailboxCapacity::new(1).expect("minimum capacity");
    let slots = min_capacity.get();
    let app = App::begin()
        .mailbox_capacity(min_capacity)
        .open()
        .await
        .expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let mut diagnostics = app
        .external::<ShardDiagnostics>()
        .expect("diagnostics mailbox");
    let mut slow_exact = app
        .external::<ShardOutcomes>()
        .expect("minimum-capacity exact customer");
    let driver = app.external::<ShardOutcomes>().expect("driver mailbox");

    for slot in 0..slots {
        driver
            .send(
                &slow_exact.recipient(),
                prefill_sentinel_outcome(slot as u64),
            )
            .await
            .expect("pre-fill exact customer slot");
    }
    let overflow_probe = driver.try_send(&slow_exact.recipient(), prefill_sentinel_outcome(99));
    assert!(
        matches!(overflow_probe, Err(TrySendError::Full(_))),
        "exact customer mailbox must be saturated before pool delivery begins"
    );

    let pool_root = app
        .launch(build_immediate_keyed_pool(diagnostics.recipient()))
        .await
        .expect("keyed pool launches");
    let pool_recipient = pool_root.established_recipient();

    // 2 accepted (4 Established) + 4 rejected (4 RejectedEstablished) = 8 outcomes > pool capacity (2).
    let (submitter, first_sent_rx) = spawn_backpressure_batch(
        driver,
        pool_recipient.clone(),
        ReplyRoute::Established(slow_exact.recipient()),
        vec![1, 2],
        vec![11, 12, 13, 14],
        "hello",
    );

    within(first_sent_rx)
        .await
        .expect("submitter started feeding the pool");
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(
        !submitter.is_finished(),
        "CustomerDelivery must backpressure KeyedPool while slow_exact remains full"
    );

    for slot in 0..slots {
        let sentinel = next_exact(&mut slow_exact).await;
        assert!(matches!(
            sentinel,
            KeyedOutcome::Rejected { submission, .. } if submission == SubmissionId::new(slot as u64)
        ));
    }
    let mut outcomes = Vec::with_capacity(8);
    for _ in 0..8 {
        outcomes.push(next_exact(&mut slow_exact).await);
    }
    assert_batch_outcomes(outcomes, &[1, 2], &[11, 12, 13, 14], 5);

    let driver = within(submitter).await.expect("submitter task joins");
    driver
        .send(&pool_recipient, KeyedCommand::shutdown())
        .await
        .expect("shutdown pool");
    let exit = within(pool_root.termination()).await;
    assert_eq!(exit, Ok(Exit::Normal));
    assert_diagnostic_count(&mut diagnostics, 1).await;
    let _report = retired_clean(app).await;
}

#[tokio::test]
async fn keyed_pool_backpressures_slow_logical_customer_without_dropping_outcomes() {
    // MailboxCapacity::new(1) rounds up to the runtime minimum of 2 slots.
    let min_capacity = MailboxCapacity::new(1).expect("minimum capacity");
    let slots = min_capacity.get();
    let app = App::begin()
        .mailbox_capacity(min_capacity)
        .open()
        .await
        .expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let mut diagnostics = app
        .external::<ShardDiagnostics>()
        .expect("diagnostics mailbox");
    let mut sink = app
        .external::<ForwardedOutcomes>()
        .expect("minimum-capacity forwarding sink");
    let filler = app.external::<ShardOutcomes>().expect("filler mailbox");

    for _ in 0..slots {
        filler
            .send(&sink.recipient(), ForwardedOutcome::Sentinel)
            .await
            .expect("fill sink slot with sentinel");
    }
    let sink_overflow = filler.try_send(&sink.recipient(), ForwardedOutcome::Sentinel);
    assert!(
        matches!(sink_overflow, Err(TrySendError::Full(_))),
        "sink must be saturated so LogicalCustomer blocks on its first outcome"
    );

    let first_seen = Arc::new(Notify::new());
    let logical_root = app
        .launch(
            LogicalCustomer::staying_alive_notifying(
                "slow-logical",
                sink.recipient(),
                Arc::clone(&first_seen),
            )
            .stop_on_shutdown(),
        )
        .await
        .expect("launch slow logical customer");
    let pool_root = app
        .launch(build_immediate_keyed_pool(diagnostics.recipient()))
        .await
        .expect("keyed pool launches");
    let pool_recipient = pool_root.established_recipient();

    // 3 accepted (6 Logical) + 4 rejected (4 RejectedLogical) = 10 outcomes > 1 in-flight + 2 logical + 2 pool.
    let (submitter, _first_sent_rx) = spawn_backpressure_batch(
        filler,
        pool_recipient.clone(),
        ReplyRoute::Logical(Recipient::global(logical_root.address())),
        vec![10, 11, 12],
        vec![20, 21, 22, 23],
        "abcdef",
    );

    within(first_seen.notified()).await;
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(
        !submitter.is_finished(),
        "CustomerDelivery must backpressure KeyedPool while slow logical customer cannot drain"
    );

    for _ in 0..slots {
        let sentinel = within(sink.receive())
            .await
            .expect("sentinel in sink")
            .message;
        assert!(matches!(sentinel, ForwardedOutcome::Sentinel));
    }
    let mut outcomes = Vec::with_capacity(10);
    for _ in 0..10 {
        let (tag, outcome) = next_forwarded(&mut sink).await;
        assert_eq!(tag, "slow-logical");
        outcomes.push(outcome);
    }
    assert_batch_outcomes(outcomes, &[10, 11, 12], &[20, 21, 22, 23], 6);

    let filler = within(submitter).await.expect("submitter task joins");
    filler
        .send(&pool_recipient, KeyedCommand::shutdown())
        .await
        .expect("shutdown pool");
    let exit = within(pool_root.termination()).await;
    assert_eq!(exit, Ok(Exit::Normal));
    assert_diagnostic_count(&mut diagnostics, 1).await;
    let _report = retired_clean(app).await;
}

async fn complete_held_job(requests: &mut mpsc::Receiver<HoldTicket>, result: usize) {
    let ticket = within(requests.recv())
        .await
        .expect("worker holds keyed job");
    ticket
        .complete(result)
        .unwrap_or_else(|_| panic!("complete held keyed job"));
}

async fn assert_exact_round_trip_held(
    live_exact: &mut ExternalActor<ShardOutcomes>,
    pool_recipient: &EstablishedRecipient<ShardCommandProtocol>,
    requests: &mut mpsc::Receiver<HoldTicket>,
    submission_id: u64,
    payload: &str,
) {
    submit_keyed(
        live_exact,
        pool_recipient,
        submission_id,
        "acct-live-exact",
        payload,
        ReplyRoute::Established(live_exact.recipient()),
    )
    .await;
    let KeyedOutcome::Accepted {
        submission, job, ..
    } = next_exact(live_exact).await
    else {
        panic!("live exact customer must receive Accepted");
    };
    assert_eq!(submission, SubmissionId::new(submission_id));
    complete_held_job(requests, payload.len()).await;
    let KeyedOutcome::Completed {
        job: done_job,
        worker_result,
        ..
    } = next_exact(live_exact).await
    else {
        panic!("live exact customer must receive Completed");
    };
    assert_eq!(done_job, job);
    assert_eq!(worker_result, payload.len());
}

async fn assert_exact_round_trip(
    exact: &mut ExternalActor<ShardOutcomes>,
    expected_submission: u64,
    expected_result: usize,
) {
    let KeyedOutcome::Accepted {
        submission, job, ..
    } = next_exact(exact).await
    else {
        panic!("expected Accepted on exact customer");
    };
    assert_eq!(submission, SubmissionId::new(expected_submission));
    let KeyedOutcome::Completed {
        job: done_job,
        worker_result,
        ..
    } = next_exact(exact).await
    else {
        panic!("expected Completed on exact customer");
    };
    assert_eq!(done_job, job);
    assert_eq!(worker_result, expected_result);
}

async fn assert_forwarded_round_trip(
    sink: &mut ExternalActor<ForwardedOutcomes>,
    expected_tag: &'static str,
    expected_submission: u64,
    expected_result: usize,
) {
    let (tag1, out1) = next_forwarded(sink).await;
    assert_eq!(tag1, expected_tag);
    let KeyedOutcome::Accepted {
        submission, job, ..
    } = out1
    else {
        panic!("expected Accepted forwarded to {expected_tag}");
    };
    assert_eq!(submission, SubmissionId::new(expected_submission));
    let (tag2, out2) = next_forwarded(sink).await;
    assert_eq!(tag2, expected_tag);
    let KeyedOutcome::Completed {
        job: done_job,
        worker_result,
        ..
    } = out2
    else {
        panic!("expected Completed forwarded to {expected_tag}");
    };
    assert_eq!(done_job, job);
    assert_eq!(worker_result, expected_result);
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ClosedVariant {
    Established,
    RejectedEstablished,
    LogicalMidFlight,
    RejectedLogical,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ExactClosedSubmission {
    AcceptedJob,
    RejectedKey,
}

async fn trigger_closed_exact(
    app: &bombay::RunningApp,
    driver: &ExternalActor<ShardOutcomes>,
    pool: &EstablishedRecipient<ShardCommandProtocol>,
    requests: &mut mpsc::Receiver<HoldTicket>,
    mode: ExactClosedSubmission,
) {
    let closed = app.external::<ShardOutcomes>().expect("closed exact");
    let route = ReplyRoute::Established(closed.recipient());
    closed.close_admission();
    drop(closed);
    match mode {
        ExactClosedSubmission::AcceptedJob => {
            submit_keyed(driver, pool, 1, "acct-closed", "job", route).await;
            complete_held_job(requests, 3).await;
        }
        ExactClosedSubmission::RejectedKey => {
            submit_keyed(driver, pool, 2, "unknown-closed", "rejected", route).await;
        }
    }
}

async fn trigger_closed_logical_midflight(
    app: &mut bombay::RunningApp,
    driver: &ExternalActor<ShardOutcomes>,
    sink: &mut ExternalActor<ForwardedOutcomes>,
    pool: &EstablishedRecipient<ShardCommandProtocol>,
    requests: &mut mpsc::Receiver<HoldTicket>,
) {
    let closing_root = app
        .launch(
            LogicalCustomer::stopping_after("closing-logical", sink.recipient(), 1)
                .stop_on_shutdown(),
        )
        .await
        .expect("launch closing logical customer");
    let route = ReplyRoute::Logical(Recipient::global(closing_root.address()));
    submit_keyed(driver, pool, 3, "acct-midflight", "job", route).await;
    let (tag, accepted) = next_forwarded(sink).await;
    assert_eq!(tag, "closing-logical");
    assert!(matches!(
        accepted,
        KeyedOutcome::Accepted { submission, .. } if submission == SubmissionId::new(3)
    ));
    let closing_exit = within(closing_root.termination()).await;
    assert_eq!(closing_exit, Ok(Exit::Normal));
    complete_held_job(requests, 3).await;
}

async fn trigger_closed_logical_rejected(
    app: &mut bombay::RunningApp,
    driver: &ExternalActor<ShardOutcomes>,
    sink: &mut ExternalActor<ForwardedOutcomes>,
    pool: &EstablishedRecipient<ShardCommandProtocol>,
    requests: &mut mpsc::Receiver<HoldTicket>,
) {
    let stopped_root = app
        .launch(
            LogicalCustomer::stopping_after("stopped-logical", sink.recipient(), 2)
                .stop_on_shutdown(),
        )
        .await
        .expect("launch stopped logical customer");
    let route = ReplyRoute::Logical(Recipient::global(stopped_root.address()));
    submit_keyed(driver, pool, 40, "acct-prime", "ok", route.clone()).await;
    complete_held_job(requests, 2).await;
    assert_forwarded_round_trip(sink, "stopped-logical", 40, 2).await;
    let stopped_exit = within(stopped_root.termination()).await;
    assert_eq!(stopped_exit, Ok(Exit::Normal));
    submit_keyed(driver, pool, 4, "unknown-stopped", "rejected", route).await;
}

/// Exercise one isolated `CustomerDelivery` rejection variant on its own `KeyedPool` so the
/// 1-bit `ActorFailureAssessment::FailuresFound` latch proves *that exact variant* rejected
/// (no sibling variant can mask it), while proving the pool stays alive for live customers.
///
/// Note: `CustomerDelivery::ReturnToEmitter = NoReturnToEmitter` in `bombay-behavior-actors 0.34.0`,
/// so rejected customer deliveries surface through `ItemSettlement::Rejected` ->
/// `ActorFailureAssessment::FailuresFound` rather than `KeyedDiagnostic` (verified: only the
/// expected `BindingRemoved` shutdown diagnostics arrive).
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_isolated_closed_variant(variant: ClosedVariant) {
    let CapabilityHost {
        sender,
        mut requests,
    } = capability_host::<HoldKeyedJob, Never>(
        MailboxCapacity::new(8).expect("positive capability host capacity"),
    );
    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let mut diagnostics = app
        .external::<HoldShardDiagnostics>()
        .expect("diagnostics mailbox");
    let mut sink = app
        .external::<ForwardedOutcomes>()
        .expect("forwarding sink");
    let mut live_exact = app
        .external::<ShardOutcomes>()
        .expect("live exact customer");

    let pool_root = app
        .launch(
            build_hold_keyed_pool(diagnostics.recipient()).with_interpreter(move || sender.clone()),
        )
        .await
        .expect("keyed pool launches");
    let pool_recipient = pool_root.established_recipient();

    match variant {
        ClosedVariant::Established => {
            trigger_closed_exact(
                &app,
                &live_exact,
                &pool_recipient,
                &mut requests,
                ExactClosedSubmission::AcceptedJob,
            )
            .await;
        }
        ClosedVariant::RejectedEstablished => {
            trigger_closed_exact(
                &app,
                &live_exact,
                &pool_recipient,
                &mut requests,
                ExactClosedSubmission::RejectedKey,
            )
            .await;
        }
        ClosedVariant::LogicalMidFlight => {
            trigger_closed_logical_midflight(
                &mut app,
                &live_exact,
                &mut sink,
                &pool_recipient,
                &mut requests,
            )
            .await;
        }
        ClosedVariant::RejectedLogical => {
            trigger_closed_logical_rejected(
                &mut app,
                &live_exact,
                &mut sink,
                &pool_recipient,
                &mut requests,
            )
            .await;
        }
    }

    assert_exact_round_trip_held(
        &mut live_exact,
        &pool_recipient,
        &mut requests,
        50,
        "ok-live",
    )
    .await;

    live_exact
        .send(&pool_recipient, KeyedCommand::shutdown())
        .await
        .expect("shutdown pool");
    let expected_bindings = match variant {
        ClosedVariant::Established
        | ClosedVariant::LogicalMidFlight
        | ClosedVariant::RejectedLogical => 2,
        ClosedVariant::RejectedEstablished => 1,
    };
    let pool_exit = within(pool_root.termination()).await;
    assert_eq!(pool_exit, Ok(Exit::Normal));
    assert_diagnostic_count(&mut diagnostics, expected_bindings).await;

    let report = retired(app).await;
    assert_row_assessment(
        &report,
        pool_root.address(),
        ActorFailureAssessment::FailuresFound,
    );
}

#[tokio::test]
async fn keyed_pool_survives_all_four_closed_customer_delivery_variants_independently() {
    for variant in [
        ClosedVariant::Established,
        ClosedVariant::RejectedEstablished,
        ClosedVariant::LogicalMidFlight,
        ClosedVariant::RejectedLogical,
    ] {
        verify_isolated_closed_variant(variant).await;
    }
}

async fn launch_and_retire_original_logical_customer(
    app: &mut bombay::RunningApp,
    driver: &ExternalActor<ShardOutcomes>,
    sink: &mut ExternalActor<ForwardedOutcomes>,
    pool_recipient: &EstablishedRecipient<ShardCommandProtocol>,
) -> MailAddr {
    let original_logical_root = app
        .launch(
            LogicalCustomer::stopping_after("original-logical", sink.recipient(), 2)
                .stop_on_shutdown(),
        )
        .await
        .expect("launch original logical customer");
    let stale_logical_addr = original_logical_root.address();
    let stale_logical_route = ReplyRoute::Logical(Recipient::global(stale_logical_addr));
    submit_keyed(
        driver,
        pool_recipient,
        1,
        "acct-orig",
        "from-orig",
        stale_logical_route,
    )
    .await;
    assert_forwarded_round_trip(sink, "original-logical", 1, 9).await;
    let orig_exit = within(original_logical_root.termination()).await;
    assert_eq!(orig_exit, Ok(Exit::Normal));
    stale_logical_addr
}

#[tokio::test]
async fn keyed_pool_never_misroutes_stopped_logical_customer_to_replacement() {
    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let mut diagnostics = app
        .external::<ShardDiagnostics>()
        .expect("diagnostics mailbox");
    let mut sink = app
        .external::<ForwardedOutcomes>()
        .expect("forwarding sink");
    let driver = app.external::<ShardOutcomes>().expect("driver mailbox");
    let pool_root = app
        .launch(build_immediate_keyed_pool(diagnostics.recipient()))
        .await
        .expect("keyed pool launches");
    let pool_recipient = pool_root.established_recipient();

    let stale_logical_addr =
        launch_and_retire_original_logical_customer(&mut app, &driver, &mut sink, &pool_recipient)
            .await;
    let stale_logical_route = ReplyRoute::Logical(Recipient::global(stale_logical_addr));

    let replacement_logical_root = app
        .launch(
            LogicalCustomer::staying_alive("replacement-logical", sink.recipient())
                .stop_on_shutdown(),
        )
        .await
        .expect("launch replacement logical customer");
    assert_ne!(
        replacement_logical_root.address(),
        stale_logical_addr,
        "ApplicationAddresses must issue a fresh MailAddr for the replacement customer"
    );
    let replacement_logical_route =
        ReplyRoute::Logical(Recipient::global(replacement_logical_root.address()));

    submit_keyed(
        &driver,
        &pool_recipient,
        2,
        "acct-stale-logical",
        "stale-work",
        stale_logical_route.clone(),
    )
    .await;
    submit_keyed(
        &driver,
        &pool_recipient,
        3,
        "unknown-stale-logical",
        "stale-reject",
        stale_logical_route,
    )
    .await;
    submit_keyed(
        &driver,
        &pool_recipient,
        6,
        "acct-live-b",
        "for-b",
        replacement_logical_route,
    )
    .await;
    assert_forwarded_round_trip(&mut sink, "replacement-logical", 6, 5).await;

    driver
        .send(&pool_recipient, KeyedCommand::shutdown())
        .await
        .expect("shutdown pool");
    let pool_exit = within(pool_root.termination()).await;
    assert_eq!(pool_exit, Ok(Exit::Normal));
    assert_diagnostic_count(&mut diagnostics, 3).await;

    let report = retired(app).await;
    assert_row_assessment(
        &report,
        pool_root.address(),
        ActorFailureAssessment::FailuresFound,
    );
    assert_row_assessment(
        &report,
        replacement_logical_root.address(),
        ActorFailureAssessment::NoFailuresFound,
    );

    sink.close_admission();
    let extra_forwarded = sink.receive().await;
    assert!(
        extra_forwarded.is_none(),
        "stale logical outcomes must never reach replacement logical customer"
    );
}

#[tokio::test]
async fn keyed_pool_never_misroutes_closed_exact_customer_to_replacement() {
    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let mut diagnostics = app
        .external::<ShardDiagnostics>()
        .expect("diagnostics mailbox");
    let pool_root = app
        .launch(build_immediate_keyed_pool(diagnostics.recipient()))
        .await
        .expect("keyed pool launches");
    let pool_recipient = pool_root.established_recipient();

    let original_exact = app
        .external::<ShardOutcomes>()
        .expect("original exact customer");
    let stale_exact_route = ReplyRoute::Established(original_exact.recipient());
    original_exact.close_admission();
    drop(original_exact);

    let mut replacement_exact = app
        .external::<ShardOutcomes>()
        .expect("replacement exact customer");

    submit_keyed(
        &replacement_exact,
        &pool_recipient,
        4,
        "acct-stale-exact",
        "stale-work",
        stale_exact_route.clone(),
    )
    .await;
    submit_keyed(
        &replacement_exact,
        &pool_recipient,
        5,
        "unknown-stale-exact",
        "stale-reject",
        stale_exact_route,
    )
    .await;
    submit_keyed(
        &replacement_exact,
        &pool_recipient,
        7,
        "acct-live-y",
        "for-y-exact",
        ReplyRoute::Established(replacement_exact.recipient()),
    )
    .await;
    assert_exact_round_trip(&mut replacement_exact, 7, 11).await;

    replacement_exact
        .send(&pool_recipient, KeyedCommand::shutdown())
        .await
        .expect("shutdown pool");
    let pool_exit = within(pool_root.termination()).await;
    assert_eq!(pool_exit, Ok(Exit::Normal));
    assert_diagnostic_count(&mut diagnostics, 2).await;

    replacement_exact.close_admission();
    let extra_exact = replacement_exact.receive().await;
    assert!(
        extra_exact.is_none(),
        "stale exact outcomes must never reach replacement exact customer"
    );

    let report = retired(app).await;
    assert_row_assessment(
        &report,
        pool_root.address(),
        ActorFailureAssessment::FailuresFound,
    );
}
