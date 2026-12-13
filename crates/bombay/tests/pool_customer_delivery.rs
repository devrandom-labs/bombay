mod application_support;
use application_support::{retired, retired_clean, within};
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::router::{
    self, BindingCapacity, KeyedAdmissionRejection, KeyedCommand, KeyedDiagnostic, KeyedOutcome,
    KeyedPool,
};
use behavior_actors::pool::{
    Assignment, BacklogCapacity, Completion, Interruption, PoolFailureReaction, PoolRecovery,
    SubmissionId, pool_worker,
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
    ShutdownReport,
};
use std::sync::Arc;
use tokio::sync::Notify;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ShardRole {
    Primary,
    Unknown,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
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
> {
    router::new(
        |_: &ShardRole| WorkerSubmission::immediate(ImmediateShardWorker),
        OrderedRoles::new(ShardRole::Primary, []).expect("single shard role"),
        select_shard as KeySelector,
        router::Config {
            startup: StartupLimit::new(1).expect("one activation"),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(8),
            bindings: BindingCapacity::new(16).expect("positive binding capacity"),
            interruption: Interruption::Fail,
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
> {
    router::new(
        |_: &ShardRole| WorkerSubmission::immediate(HoldShardWorker::new()),
        OrderedRoles::new(ShardRole::Primary, []).expect("single shard role"),
        select_shard as KeySelector,
        router::Config {
            startup: StartupLimit::new(1).expect("one activation"),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(8),
            bindings: BindingCapacity::new(16).expect("positive binding capacity"),
            interruption: Interruption::Fail,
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

fn assert_three_outcomes(
    outcomes: [ShardOutcome; 3],
    accepted_sub: u64,
    expected_len: usize,
    rejected_sub: u64,
    rejected_key: &str,
    rejected_payload: &str,
) {
    let mut saw_accepted = false;
    let mut saw_completed = false;
    let mut saw_rejected = false;
    let mut accepted_job = None;
    for outcome in outcomes {
        match outcome {
            KeyedOutcome::Accepted {
                submission, job, ..
            } => {
                assert_eq!(submission, SubmissionId::new(accepted_sub));
                accepted_job = Some(job);
                saw_accepted = true;
            }
            KeyedOutcome::Completed {
                job, worker_result, ..
            } => {
                assert_eq!(Some(job), accepted_job.clone());
                assert_eq!(worker_result, expected_len);
                saw_completed = true;
            }
            KeyedOutcome::Rejected {
                submission,
                key,
                payload,
                reason,
            } => {
                assert_eq!(submission, SubmissionId::new(rejected_sub));
                assert_eq!(key.0, rejected_key);
                assert_eq!(payload, rejected_payload);
                assert_eq!(reason, KeyedAdmissionRejection::UnknownSelectedRole);
                saw_rejected = true;
            }
            KeyedOutcome::ReturnedQueued { .. } | KeyedOutcome::ReturnedAssigned { .. } => {
                panic!("unexpected returned outcome for slow customer")
            }
        }
    }
    assert!(saw_accepted && saw_completed && saw_rejected);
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

#[tokio::test]
async fn keyed_pool_backpressures_slow_exact_customer_without_dropping_outcomes() {
    // Configure capacity 1 before establishing the exact customer so its mailbox holds at most 1 outcome.
    let builder = App::new().mailbox_capacity(MailboxCapacity::new(1).expect("capacity one"));
    let mut slow_exact = builder
        .external::<ShardOutcomes>()
        .expect("capacity-1 exact customer");
    let mut app = builder
        .mailbox_capacity(MailboxCapacity::new(8).expect("pool mailbox capacity"))
        .start()
        .await
        .expect("application starts");
    let diagnostics = app
        .external::<ShardDiagnostics>()
        .expect("diagnostics mailbox");
    let driver = app.external::<ShardOutcomes>().expect("driver mailbox");

    let root = app
        .launch(build_immediate_keyed_pool(diagnostics.recipient()))
        .await
        .expect("keyed pool launches");
    let pool_recipient = root.established_recipient();

    let exact_route = ReplyRoute::Established(slow_exact.recipient());
    submit_keyed(
        &driver,
        &pool_recipient,
        1,
        "acct-slow",
        "hello",
        exact_route.clone(),
    )
    .await;
    submit_keyed(
        &driver,
        &pool_recipient,
        2,
        "unknown-slow",
        "reject-me",
        exact_route,
    )
    .await;

    let outcomes = [
        next_exact(&mut slow_exact).await,
        next_exact(&mut slow_exact).await,
        next_exact(&mut slow_exact).await,
    ];
    assert_three_outcomes(outcomes, 1, 5, 2, "unknown-slow", "reject-me");

    driver
        .send(&pool_recipient, KeyedCommand::shutdown())
        .await
        .expect("shutdown pool");
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    let _report = retired_clean(app).await;
    drop(diagnostics);
}

#[tokio::test]
async fn keyed_pool_backpressures_slow_logical_customer_without_dropping_outcomes() {
    let mut app = App::new()
        .mailbox_capacity(MailboxCapacity::new(1).expect("capacity one"))
        .start()
        .await
        .expect("application starts");
    let diagnostics = app
        .external::<ShardDiagnostics>()
        .expect("diagnostics mailbox");
    let mut sink = app
        .external::<ForwardedOutcomes>()
        .expect("capacity-1 forwarding sink");
    let filler = app.external::<ShardOutcomes>().expect("filler mailbox");

    // Pre-fill sink so LogicalCustomer's first forward asynchronously backpressures its turn.
    filler
        .send(&sink.recipient(), ForwardedOutcome::Sentinel)
        .await
        .expect("fill 1-slot sink with sentinel");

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
    let logical_route = ReplyRoute::Logical(Recipient::global(logical_root.address()));

    let pool_root = app
        .launch(build_immediate_keyed_pool(diagnostics.recipient()))
        .await
        .expect("keyed pool launches");
    let pool_recipient = pool_root.established_recipient();

    let submit_pool = pool_recipient.clone();
    let submit_route = logical_route.clone();
    let submitter = tokio::spawn(async move {
        filler
            .send(
                &submit_pool,
                KeyedCommand::submit(
                    SubmissionId::new(10),
                    ShardKey("acct-logical-slow"),
                    String::from("abcdef"),
                    submit_route.clone(),
                ),
            )
            .await
            .expect("submit accepted job for slow logical customer");
        filler
            .send(
                &submit_pool,
                KeyedCommand::submit(
                    SubmissionId::new(11),
                    ShardKey("unknown-logical-slow"),
                    String::from("rejected-logical"),
                    submit_route,
                ),
            )
            .await
            .expect("submit rejected job for slow logical customer");
        filler
    });

    within(first_seen.notified()).await;
    assert!(matches!(
        within(sink.receive())
            .await
            .expect("sentinel in sink")
            .message,
        ForwardedOutcome::Sentinel
    ));

    let (tag1, out1) = next_forwarded(&mut sink).await;
    let (tag2, out2) = next_forwarded(&mut sink).await;
    let (tag3, out3) = next_forwarded(&mut sink).await;
    assert_eq!([tag1, tag2, tag3], ["slow-logical"; 3]);
    assert_three_outcomes(
        [out1, out2, out3],
        10,
        6,
        11,
        "unknown-logical-slow",
        "rejected-logical",
    );

    let filler = within(submitter).await.expect("submitter task joins");
    filler
        .send(&pool_recipient, KeyedCommand::shutdown())
        .await
        .expect("shutdown pool");
    assert_eq!(within(pool_root.termination()).await, Ok(Exit::Normal));
    let _report = retired_clean(app).await;
    drop(diagnostics);
}

async fn complete_held_job(requests: &mut tokio::sync::mpsc::Receiver<HoldTicket>, result: usize) {
    within(requests.recv())
        .await
        .expect("worker holds keyed job")
        .complete(result)
        .unwrap_or_else(|_| panic!("complete held keyed job"));
}

async fn assert_live_exact_round_trip(
    live_exact: &mut ExternalActor<ShardOutcomes>,
    pool_recipient: &EstablishedRecipient<ShardCommandProtocol>,
    requests: &mut tokio::sync::mpsc::Receiver<HoldTicket>,
) {
    submit_keyed(
        live_exact,
        pool_recipient,
        5,
        "acct-live-exact",
        "ok-exact",
        ReplyRoute::Established(live_exact.recipient()),
    )
    .await;
    let live_exact_job = match next_exact(live_exact).await {
        KeyedOutcome::Accepted {
            submission, job, ..
        } => {
            assert_eq!(submission, SubmissionId::new(5));
            job
        }
        _ => panic!("live exact customer must receive Accepted"),
    };
    complete_held_job(requests, 8).await;
    match next_exact(live_exact).await {
        KeyedOutcome::Completed {
            job, worker_result, ..
        } => {
            assert_eq!(job, live_exact_job);
            assert_eq!(worker_result, 8);
        }
        _ => panic!("live exact customer must receive Completed"),
    }
}

async fn assert_live_logical_round_trip(
    driver: &ExternalActor<ShardOutcomes>,
    sink: &mut ExternalActor<ForwardedOutcomes>,
    pool_recipient: &EstablishedRecipient<ShardCommandProtocol>,
    live_logical_route: ReplyRoute<ShardOutcomes>,
    requests: &mut tokio::sync::mpsc::Receiver<HoldTicket>,
) {
    submit_keyed(
        driver,
        pool_recipient,
        6,
        "acct-live-logical",
        "ok-logical",
        live_logical_route,
    )
    .await;
    let (live_tag, live_accepted) = next_forwarded(sink).await;
    assert_eq!(live_tag, "live-logical");
    let live_logical_job = match live_accepted {
        KeyedOutcome::Accepted {
            submission, job, ..
        } => {
            assert_eq!(submission, SubmissionId::new(6));
            job
        }
        _ => panic!("live logical customer must receive Accepted"),
    };
    complete_held_job(requests, 10).await;
    let (live_tag2, live_completed) = next_forwarded(sink).await;
    assert_eq!(live_tag2, "live-logical");
    match live_completed {
        KeyedOutcome::Completed {
            job, worker_result, ..
        } => {
            assert_eq!(job, live_logical_job);
            assert_eq!(worker_result, 10);
        }
        _ => panic!("live logical customer must receive Completed"),
    }
}

async fn exercise_closed_exact_deliveries(
    app: &bombay::RunningApp,
    driver: &ExternalActor<ShardOutcomes>,
    pool_recipient: &EstablishedRecipient<ShardCommandProtocol>,
    requests: &mut tokio::sync::mpsc::Receiver<HoldTicket>,
) {
    let closed_exact = app
        .external::<ShardOutcomes>()
        .expect("exact customer to close");
    let closed_exact_route = ReplyRoute::Established(closed_exact.recipient());
    closed_exact.close_admission();
    drop(closed_exact);

    submit_keyed(
        driver,
        pool_recipient,
        1,
        "acct-closed-exact",
        "closed-exact-job",
        closed_exact_route.clone(),
    )
    .await;
    complete_held_job(requests, 16).await;
    submit_keyed(
        driver,
        pool_recipient,
        2,
        "unknown-closed-exact",
        "closed-exact-rejected",
        closed_exact_route,
    )
    .await;
}

#[tokio::test]
async fn keyed_pool_survives_closed_logical_and_exact_customers_and_serves_live_customers() {
    let CapabilityHost {
        sender,
        mut requests,
    } = capability_host::<HoldKeyedJob, Never>(
        MailboxCapacity::new(8).expect("positive capability host capacity"),
    );

    let mut app = App::new().start().await.expect("application starts");
    let diagnostics = app
        .external::<HoldShardDiagnostics>()
        .expect("diagnostics mailbox");
    let mut sink = app
        .external::<ForwardedOutcomes>()
        .expect("forwarding sink");

    let pool_root = app
        .launch(
            build_hold_keyed_pool(diagnostics.recipient()).with_interpreter(move || sender.clone()),
        )
        .await
        .expect("keyed pool launches");
    let pool_recipient = pool_root.established_recipient();

    // 1. Closed exact customer: CustomerDelivery::Established and RejectedEstablished.
    let mut live_exact = app
        .external::<ShardOutcomes>()
        .expect("live exact customer");
    exercise_closed_exact_deliveries(&app, &live_exact, &pool_recipient, &mut requests).await;

    // 2. Logical customer closes mid-flight after Accepted: Logical + RejectedLogical.
    let closing_logical_root = app
        .launch(
            LogicalCustomer::stopping_after("closing-logical", sink.recipient(), 1)
                .stop_on_shutdown(),
        )
        .await
        .expect("launch closing logical customer");
    let closing_logical_route =
        ReplyRoute::Logical(Recipient::global(closing_logical_root.address()));
    submit_keyed(
        &live_exact,
        &pool_recipient,
        3,
        "acct-closing-logical",
        "closing-logical-job",
        closing_logical_route.clone(),
    )
    .await;
    let (tag, accepted_outcome) = next_forwarded(&mut sink).await;
    assert_eq!(tag, "closing-logical");
    assert!(matches!(
        accepted_outcome,
        KeyedOutcome::Accepted { submission, .. } if submission == SubmissionId::new(3)
    ));
    assert_eq!(
        within(closing_logical_root.termination()).await,
        Ok(Exit::Normal)
    );
    complete_held_job(&mut requests, 19).await;
    submit_keyed(
        &live_exact,
        &pool_recipient,
        4,
        "unknown-closed-logical",
        "closed-logical-rejected",
        closing_logical_route,
    )
    .await;

    // 3. Pool remains alive and serves live exact and live logical customers.
    let live_logical_root = app
        .launch(LogicalCustomer::staying_alive("live-logical", sink.recipient()).stop_on_shutdown())
        .await
        .expect("launch live logical customer");
    assert_live_exact_round_trip(&mut live_exact, &pool_recipient, &mut requests).await;
    assert_live_logical_round_trip(
        &live_exact,
        &mut sink,
        &pool_recipient,
        ReplyRoute::Logical(Recipient::global(live_logical_root.address())),
        &mut requests,
    )
    .await;

    live_exact
        .send(&pool_recipient, KeyedCommand::shutdown())
        .await
        .expect("shutdown pool");
    assert_eq!(within(pool_root.termination()).await, Ok(Exit::Normal));

    let report = retired(app).await;
    assert_row_assessment(
        &report,
        pool_root.address(),
        ActorFailureAssessment::FailuresFound,
    );
    assert_row_assessment(
        &report,
        live_logical_root.address(),
        ActorFailureAssessment::NoFailuresFound,
    );
    drop(diagnostics);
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

async fn submit_stale_routes(
    driver: &ExternalActor<ShardOutcomes>,
    pool_recipient: &EstablishedRecipient<ShardCommandProtocol>,
    stale_logical_route: ReplyRoute<ShardOutcomes>,
    stale_exact_route: ReplyRoute<ShardOutcomes>,
) {
    submit_keyed(
        driver,
        pool_recipient,
        2,
        "acct-stale-logical",
        "stale-logical-work",
        stale_logical_route.clone(),
    )
    .await;
    submit_keyed(
        driver,
        pool_recipient,
        3,
        "unknown-stale-logical",
        "stale-logical-reject",
        stale_logical_route,
    )
    .await;
    submit_keyed(
        driver,
        pool_recipient,
        4,
        "acct-stale-exact",
        "stale-exact-work",
        stale_exact_route.clone(),
    )
    .await;
    submit_keyed(
        driver,
        pool_recipient,
        5,
        "unknown-stale-exact",
        "stale-exact-reject",
        stale_exact_route,
    )
    .await;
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
    assert_eq!(
        within(original_logical_root.termination()).await,
        Ok(Exit::Normal)
    );
    stale_logical_addr
}

#[tokio::test]
async fn keyed_pool_never_misroutes_stopped_logical_or_exact_customer_to_replacement() {
    let mut app = App::new().start().await.expect("application starts");
    let diagnostics = app
        .external::<ShardDiagnostics>()
        .expect("diagnostics mailbox");
    let mut sink = app
        .external::<ForwardedOutcomes>()
        .expect("forwarding sink");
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

    let stale_logical_addr = launch_and_retire_original_logical_customer(
        &mut app,
        &replacement_exact,
        &mut sink,
        &pool_recipient,
    )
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

    submit_stale_routes(
        &replacement_exact,
        &pool_recipient,
        stale_logical_route,
        stale_exact_route,
    )
    .await;
    submit_keyed(
        &replacement_exact,
        &pool_recipient,
        6,
        "acct-live-b",
        "for-b",
        replacement_logical_route,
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

    assert_forwarded_round_trip(&mut sink, "replacement-logical", 6, 5).await;
    assert_exact_round_trip(&mut replacement_exact, 7, 11).await;

    replacement_exact
        .send(&pool_recipient, KeyedCommand::shutdown())
        .await
        .expect("shutdown pool");
    assert_eq!(within(pool_root.termination()).await, Ok(Exit::Normal));

    replacement_exact.close_admission();
    assert!(
        replacement_exact.receive().await.is_none(),
        "stale exact outcomes must never reach replacement exact customer"
    );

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
    assert!(
        sink.receive().await.is_none(),
        "stale logical outcomes must never reach replacement logical customer"
    );
    drop(diagnostics);
}
