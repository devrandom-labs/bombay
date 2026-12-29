mod application_support;
use application_support::{retired_clean, within};
use behavior_actors::Exit;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue::{
    self, AdmissionRejection, AssignedReturnReason, FifoCancelReply, FifoCommand, FifoDiagnostic,
    FifoOutcome, FifoPool, QueuedReturnReason,
};
use behavior_actors::pool::{
    Admission, Assignment, BacklogCapacity, Completion, FailOnInterruption, JobId,
    PoolFailureReaction, PoolRecovery, RecoveryPolicy, RetryOnInterruption, SubmissionId,
    pool_worker,
};
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, RestartLimit, RestartRelease, StartupLimit, StartupPlan,
    WorkerSource, WorkerSubmission,
};
use bombay::actors::ActorExt;
use bombay::actors::external::{AsyncRequest, Outcome};
use bombay::behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EstablishedRecipient, EventLayer,
    InitializationTurn, InterpreterRequests, MessageProtocol, Never, NoBirths, OwnedItem,
    ReportToParent, SendLayer, User,
};
use bombay::composition::replies::ExactReplies;
use bombay::prelude::MailAddr;
use bombay::testing::{CapabilityHost, PendingCapability, capability_host};
use bombay::{
    ActorNotificationReceipts, App, ExternalActor, MailboxCapacity, ShutdownReport, WorkerFactory,
    WorkerPreparationSource, WorkerPreparationStart,
};
use core::time::Duration;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;
use tokio::sync::{mpsc, oneshot};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PoolRole {
    Primary,
    Secondary,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct TaggedJob {
    label: &'static str,
    value: u16,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HoldRequestKind {
    IdleExit,
    AssignedJob {
        role: PoolRole,
        label: &'static str,
        value: u16,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerVerdict {
    Complete(u16),
    StopWithoutCompleting,
    StopIdle,
}

impl OwnedItem for HoldRequestKind {
    type Accepted = WorkerVerdict;
    type Rejection = Never;
    type Prerequisite = Never;
}

type HoldOutcome = Outcome<HoldRequestKind, Never>;
type HoldTicket = PendingCapability<HoldRequestKind, Never>;
type HoldWorkerEvent = EventLayer<HoldOutcome, User<MailAddr, Assignment<TaggedJob>>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerStartMode {
    ServeAssignments,
    StopWhenIdle,
}

struct HoldWorker {
    role: PoolRole,
    start_mode: WorkerStartMode,
    admitted: Arc<AtomicUsize>,
    active: Option<Assignment<TaggedJob>>,
}

impl HoldWorker {
    fn new(role: PoolRole, admitted: Arc<AtomicUsize>) -> Self {
        Self {
            role,
            start_mode: WorkerStartMode::ServeAssignments,
            admitted,
            active: None,
        }
    }

    fn stopping_while_idle(role: PoolRole, admitted: Arc<AtomicUsize>) -> Self {
        Self {
            role,
            start_mode: WorkerStartMode::StopWhenIdle,
            admitted,
            active: None,
        }
    }
}

impl BehaviorBase for HoldWorker {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for HoldWorker {
    type Protocol = MessageProtocol<MailAddr, Assignment<TaggedJob>>;
    type Event = HoldWorkerEvent;
    type Sends = SendLayer<
        InterpreterRequests<AsyncRequest<HoldRequestKind, Never>>,
        InterpreterRequests<ReportToParent<Completion<u16>>>,
    >;
    type Ph = Never;
    type Birth = NoBirths;
    type Error = Never;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        match self.start_mode {
            WorkerStartMode::StopWhenIdle => {
                Ok(Actions::cont().with_send(AsyncRequest::new(HoldRequestKind::IdleExit)))
            }
            WorkerStartMode::ServeAssignments => Ok(Actions::cont()),
        }
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Inner(User {
                message: assignment,
                ..
            }) => {
                self.admitted.fetch_add(1, Ordering::Relaxed);
                let request = HoldRequestKind::AssignedJob {
                    role: self.role,
                    label: assignment.payload().label,
                    value: assignment.payload().value,
                };
                self.active = Some(assignment);
                Ok(Actions::cont().with_send(AsyncRequest::new(request)))
            }
            EventLayer::Owned(Outcome::Completed(WorkerVerdict::Complete(result))) => {
                let assignment = self
                    .active
                    .take()
                    .expect("a completed hold corresponds to one active assignment");
                Ok(Actions::cont().with_send(assignment.complete(result)))
            }
            EventLayer::Owned(Outcome::Completed(WorkerVerdict::StopWithoutCompleting)) => {
                let _uncompleted = self.active.take();
                Ok(Actions::stop())
            }
            EventLayer::Owned(Outcome::Completed(WorkerVerdict::StopIdle)) => Ok(Actions::stop()),
            EventLayer::Owned(
                Outcome::Rejected { reason, .. } | Outcome::Uncertain { reason, .. },
            ) => match reason {},
        }
    }
}

struct HeldPreparationSource {
    admitted: Arc<AtomicUsize>,
    prepared: Option<oneshot::Sender<()>>,
    release: Option<oneshot::Receiver<()>>,
}

impl WorkerSource<PoolRole, HoldWorker, ImmediateStartup> for HeldPreparationSource {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

impl WorkerPreparationSource<PoolRole, HoldWorker, ImmediateStartup> for HeldPreparationSource {
    async fn prepare_first(
        &mut self,
        role: &PoolRole,
    ) -> WorkerPreparationStart<HoldWorker, ImmediateStartup, Never, Never> {
        if let Some(prepared) = self.prepared.take() {
            let _notified = prepared.send(());
        }
        if let Some(release) = self.release.take() {
            let _released = release.await;
        }
        WorkerPreparationStart::Submitted(WorkerSubmission::immediate(HoldWorker::new(
            *role,
            Arc::clone(&self.admitted),
        )))
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the worker preparation trait is async; single-role test prepares once"
    )]
    async fn prepare_next(
        &mut self,
        _: &PoolRole,
    ) -> Result<WorkerSubmission<HoldWorker, ImmediateStartup>, Never> {
        panic!("one held preparation role cannot request a second worker in the same batch")
    }
}

struct ActivationSignal {
    generation: usize,
    activations: mpsc::Sender<usize>,
}

impl StartupPlan for ActivationSignal {
    type Ready = ();
    type Rejection = Never;

    async fn start(self) -> Result<Self::Ready, Self::Rejection> {
        let _sent = self.activations.send(self.generation).await;
        Ok(())
    }
}

type TaggedOutcomes = MessageProtocol<MailAddr, FifoOutcome<PoolRole, TaggedJob, u16>>;
type CancelReplies = MessageProtocol<MailAddr, FifoCancelReply>;
type TaggedPoolCommand =
    MessageProtocol<MailAddr, FifoCommand<MailAddr, PoolRole, TaggedJob, u16, ExactReplies>>;

async fn next_outcome(
    caller: &mut ExternalActor<TaggedOutcomes>,
) -> FifoOutcome<PoolRole, TaggedJob, u16> {
    within(caller.receive())
        .await
        .expect("the pool reports the customer outcome")
        .message
}

async fn next_cancel(caller: &mut ExternalActor<CancelReplies>) -> FifoCancelReply {
    within(caller.receive())
        .await
        .expect("the pool reports the cancellation verdict")
        .message
}

async fn next_ticket(requests: &mut mpsc::Receiver<HoldTicket>) -> HoldTicket {
    within(requests.recv())
        .await
        .expect("the worker submits its async hold gate")
}

async fn next_assigned_ticket(
    requests: &mut mpsc::Receiver<HoldTicket>,
    expected_role: PoolRole,
    expected_label: &'static str,
    expected_value: u16,
) -> HoldTicket {
    let ticket = next_ticket(requests).await;
    assert_eq!(
        *ticket.operation(),
        HoldRequestKind::AssignedJob {
            role: expected_role,
            label: expected_label,
            value: expected_value,
        }
    );
    ticket
}

async fn submit_accepted(
    customer: &mut ExternalActor<TaggedOutcomes>,
    pool: &EstablishedRecipient<TaggedPoolCommand>,
    id: u64,
    label: &'static str,
    value: u16,
) -> JobId {
    customer
        .send(
            pool,
            FifoCommand::submit(
                SubmissionId::new(id),
                TaggedJob { label, value },
                customer.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("submit job to FIFO pool");
    let (submission, job) = next_outcome(customer)
        .await
        .into_accepted()
        .unwrap_or_else(|_| panic!("job {id} accepted"));
    assert_eq!(submission, SubmissionId::new(id));
    job
}

async fn expect_completed(
    customer: &mut ExternalActor<TaggedOutcomes>,
    expected_job: &JobId,
    expected_role: PoolRole,
    expected_value: u16,
) {
    let outcome = next_outcome(customer).await;
    assert_eq!(outcome.role(), Some(&expected_role));
    let (completed_job, result) = outcome
        .into_completed()
        .unwrap_or_else(|_| panic!("expected Completed outcome"));
    assert_eq!(completed_job, *expected_job);
    assert_eq!(result, expected_value);
}

async fn expect_rejected(
    customer: &mut ExternalActor<TaggedOutcomes>,
    pool: &EstablishedRecipient<TaggedPoolCommand>,
    id: u64,
    label: &'static str,
    value: u16,
    expected_reason: AdmissionRejection,
) {
    let payload = TaggedJob { label, value };
    customer
        .send(
            pool,
            FifoCommand::submit(
                SubmissionId::new(id),
                payload.clone(),
                customer.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("submit rejected job to FIFO pool");
    let (sub, returned, reason) = next_outcome(customer)
        .await
        .into_rejected()
        .unwrap_or_else(|_| panic!("job {id} rejected"));
    assert_eq!(sub, SubmissionId::new(id));
    assert_eq!(returned, payload);
    assert_eq!(reason, expected_reason);
}

async fn send_cancel(
    customer: &ExternalActor<TaggedOutcomes>,
    cancel_replies: &mut ExternalActor<CancelReplies>,
    pool: &EstablishedRecipient<TaggedPoolCommand>,
    job: JobId,
) -> FifoCancelReply {
    customer
        .send(pool, FifoCommand::cancel(job, cancel_replies.recipient()))
        .await
        .expect("send cancel command");
    next_cancel(cancel_replies).await
}

fn assert_single_pool_retired(report: &ShutdownReport, pool: MailAddr) {
    let [retired] = report.actors() else {
        panic!("expected exactly one launched root actor in shutdown report");
    };
    assert_eq!(retired.address(), pool);
    assert!(matches!(
        retired.notifications(),
        ActorNotificationReceipts {
            termination: Ok(()),
            retirement: Ok(()),
        }
    ));
}

#[tokio::test]
async fn fifo_pool_assigns_fifo_and_completes_out_of_order_across_workers() {
    let CapabilityHost {
        sender,
        mut requests,
    } = capability_host::<HoldRequestKind, Never>(
        MailboxCapacity::new(8).expect("positive capability host capacity"),
    );
    let admitted = Arc::new(AtomicUsize::new(0));
    let worker_admitted = Arc::clone(&admitted);
    let (activation_tx, mut activation_rx) = mpsc::channel(4);
    let pool = queue::new(
        move |role: &PoolRole| {
            let generation = match role {
                PoolRole::Primary => 1,
                PoolRole::Secondary => 2,
            };
            WorkerSubmission::with_startup(
                HoldWorker::new(*role, Arc::clone(&worker_admitted)),
                ActivationSignal {
                    generation,
                    activations: activation_tx.clone(),
                },
            )
        },
        OrderedRoles::new(PoolRole::Primary, [PoolRole::Secondary])
            .expect("two distinct worker roles"),
        queue::Config {
            startup: StartupLimit::new(1).expect("serial startup preserves Primary then Secondary"),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(4),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("two-worker FIFO pool builds cleanly"));

    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let root = app
        .launch(pool.with_interpreter(move || sender.clone()))
        .await
        .expect("pool launches");
    let first_started = within(activation_rx.recv()).await;
    assert_eq!(first_started, Some(1));
    let second_started = within(activation_rx.recv()).await;
    assert_eq!(second_started, Some(2));
    let pool_recipient = root.established_recipient();
    let mut customer = app
        .external::<TaggedOutcomes>()
        .expect("customer mailbox established");

    let job1 = submit_accepted(&mut customer, &pool_recipient, 1, "slow-first", 10).await;
    let ticket1 = next_assigned_ticket(&mut requests, PoolRole::Primary, "slow-first", 10).await;

    let job2 = submit_accepted(&mut customer, &pool_recipient, 2, "fast-second", 20).await;
    let ticket2 = next_assigned_ticket(&mut requests, PoolRole::Secondary, "fast-second", 20).await;

    // Queue jobs 3 and 4 while both workers are busy to prove strict FIFO backlog assignment.
    let job3 = submit_accepted(&mut customer, &pool_recipient, 3, "queued-third", 30).await;
    let job4 = submit_accepted(&mut customer, &pool_recipient, 4, "queued-fourth", 40).await;

    // Complete job 2 on Secondary BEFORE slow job 1 on Primary.
    ticket2
        .complete(WorkerVerdict::Complete(20))
        .unwrap_or_else(|_| panic!("release job 2"));
    expect_completed(&mut customer, &job2, PoolRole::Secondary, 20).await;

    // Secondary receives FIFO head job 3, not job 4.
    let ticket3 =
        next_assigned_ticket(&mut requests, PoolRole::Secondary, "queued-third", 30).await;

    ticket1
        .complete(WorkerVerdict::Complete(10))
        .unwrap_or_else(|_| panic!("release job 1"));
    expect_completed(&mut customer, &job1, PoolRole::Primary, 10).await;

    let ticket4 = next_assigned_ticket(&mut requests, PoolRole::Primary, "queued-fourth", 40).await;

    ticket3
        .complete(WorkerVerdict::Complete(30))
        .unwrap_or_else(|_| panic!("release job 3"));
    expect_completed(&mut customer, &job3, PoolRole::Secondary, 30).await;

    ticket4
        .complete(WorkerVerdict::Complete(40))
        .unwrap_or_else(|_| panic!("release job 4"));
    expect_completed(&mut customer, &job4, PoolRole::Primary, 40).await;

    assert_eq!(admitted.load(Ordering::Relaxed), 4);
    customer
        .send(&pool_recipient, FifoCommand::shutdown())
        .await
        .expect("shutdown pool");
    let exit = within(root.termination()).await;
    assert_eq!(exit, Ok(Exit::Normal));
    let report = retired_clean(app).await;
    assert_single_pool_retired(&report, root.address());
}

struct ImmediateTaggedWorker;

#[pool_worker(addr = MailAddr, result = u16)]
#[allow(
    clippy::unused_self,
    clippy::unnecessary_wraps,
    reason = "the pool-worker contract is a state-capable, fallible Behavior fold"
)]
impl ImmediateTaggedWorker {
    fn transition(&mut self, assignment: Assignment<TaggedJob>) -> WorkerActed<Self> {
        let value = assignment.payload().value;
        Ok(Actions::cont().with_send(assignment.complete(value)))
    }
}

fn build_draining_gate_pool<Diagnostics>(
    admitted: &Arc<AtomicUsize>,
    prep_held_tx: oneshot::Sender<()>,
    prep_release_rx: oneshot::Receiver<()>,
    backlog: usize,
    diagnostics: DiagnosticDisposition<Diagnostics>,
) -> FifoPool<
    PoolRole,
    HoldWorker,
    ImmediateStartup,
    HeldPreparationSource,
    Diagnostics,
    TaggedJob,
    u16,
    ExactReplies,
    FailOnInterruption,
> {
    let worker_admitted = Arc::clone(admitted);
    let source_admitted = Arc::clone(admitted);
    queue::new(
        move |role: &PoolRole| match role {
            PoolRole::Primary => {
                WorkerSubmission::immediate(HoldWorker::new(*role, Arc::clone(&worker_admitted)))
            }
            PoolRole::Secondary => WorkerSubmission::immediate(HoldWorker::stopping_while_idle(
                *role,
                Arc::clone(&worker_admitted),
            )),
        },
        OrderedRoles::new(PoolRole::Primary, [PoolRole::Secondary])
            .expect("primary active role plus draining-gate secondary role"),
        queue::Config {
            startup: StartupLimit::new(2).expect("two activations"),
            recovery: PoolRecovery::permanent(
                HeldPreparationSource {
                    admitted: source_admitted,
                    prepared: Some(prep_held_tx),
                    release: Some(prep_release_rx),
                },
                RecoveryPolicy {
                    limit: RestartLimit::new(1, Duration::from_secs(30)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
            backlog: BacklogCapacity::new(backlog),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics,
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("draining-gate pool builds"))
}

async fn park_secondary_in_preparation(
    requests: &mut mpsc::Receiver<HoldTicket>,
    prep_held_rx: oneshot::Receiver<()>,
) {
    let secondary_idle = next_ticket(requests).await;
    assert_eq!(*secondary_idle.operation(), HoldRequestKind::IdleExit);
    secondary_idle
        .complete(WorkerVerdict::StopIdle)
        .unwrap_or_else(|_| panic!("stop idle secondary worker to enter held preparation"));
    within(prep_held_rx)
        .await
        .expect("secondary replacement enters held preparation");
}

async fn mint_foreign_job_id(
    app: &mut bombay::RunningApp,
    customer: &mut ExternalActor<TaggedOutcomes>,
) -> JobId {
    let foreign_pool = queue::new(
        |_: &PoolRole| WorkerSubmission::immediate(ImmediateTaggedWorker),
        OrderedRoles::new(PoolRole::Primary, []).expect("single foreign role"),
        queue::Config {
            startup: StartupLimit::new(1).expect("one activation"),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(1),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("foreign pool builds"));
    let foreign_root = app
        .launch(foreign_pool)
        .await
        .expect("foreign pool launches");
    let foreign_recipient = foreign_root.established_recipient();
    let foreign_job = submit_accepted(customer, &foreign_recipient, 90, "foreign", 90).await;
    expect_completed(customer, &foreign_job, PoolRole::Primary, 90).await;
    customer
        .send(&foreign_recipient, FifoCommand::shutdown())
        .await
        .expect("shutdown foreign pool");
    let foreign_exit = within(foreign_root.termination()).await;
    assert_eq!(foreign_exit, Ok(Exit::Normal));
    foreign_job
}

#[tokio::test]
async fn fifo_pool_queued_cancellation_releases_backlog_and_reports_exact_verdicts() {
    let CapabilityHost {
        sender,
        mut requests,
    } = capability_host::<HoldRequestKind, Never>(
        MailboxCapacity::new(8).expect("positive capability host capacity"),
    );
    let (prep_held_tx, prep_held_rx) = oneshot::channel();
    let (prep_release_tx, prep_release_rx) = oneshot::channel();
    let admitted = Arc::new(AtomicUsize::new(0));
    let pool = build_draining_gate_pool(
        &admitted,
        prep_held_tx,
        prep_release_rx,
        1,
        DiagnosticDisposition::terminate(),
    );

    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let root = app
        .launch(pool.with_interpreter(move || sender.clone()))
        .await
        .expect("primary pool launches");
    park_secondary_in_preparation(&mut requests, prep_held_rx).await;
    let pool_recipient = root.established_recipient();

    let mut customer = app
        .external::<TaggedOutcomes>()
        .expect("customer mailbox established");
    let mut cancel_replies = app
        .external::<CancelReplies>()
        .expect("cancel reply mailbox established");

    let foreign_job = mint_foreign_job_id(&mut app, &mut customer).await;

    // Job 1 active, job 2 fills sole backlog slot, job 3 rejected as BacklogFull.
    let job1 = submit_accepted(&mut customer, &pool_recipient, 1, "active-one", 1).await;
    let ticket1 = next_ticket(&mut requests).await;
    let job2 = submit_accepted(&mut customer, &pool_recipient, 2, "queued-two", 2).await;
    expect_rejected(
        &mut customer,
        &pool_recipient,
        3,
        "overflow-three",
        3,
        AdmissionRejection::BacklogFull,
    )
    .await;

    // Witness AlreadyAssigned, Unknown, Removed + ReturnedQueued(Cancelled), and Stale.
    assert_cancel_verdicts(
        &mut customer,
        &mut cancel_replies,
        &pool_recipient,
        &job1,
        &job2,
        foreign_job,
    )
    .await;

    // Job 4 admitted while job 1 is still active proves BacklogCapacity was released without leak.
    let job4 = submit_accepted(&mut customer, &pool_recipient, 4, "freed-four", 4).await;
    ticket1
        .complete(WorkerVerdict::Complete(1))
        .unwrap_or_else(|_| panic!("release job 1"));
    expect_completed(&mut customer, &job1, PoolRole::Primary, 1).await;
    next_ticket(&mut requests)
        .await
        .complete(WorkerVerdict::Complete(4))
        .unwrap_or_else(|_| panic!("release job 4"));
    expect_completed(&mut customer, &job4, PoolRole::Primary, 4).await;

    // Witness FifoCancelReply::ShuttingDown while pool is draining.
    assert_cancel_during_shutdown(
        &mut customer,
        &mut cancel_replies,
        &pool_recipient,
        &mut requests,
        prep_release_tx,
    )
    .await;
    let pool_exit = within(root.termination()).await;
    assert_eq!(pool_exit, Ok(Exit::Normal));
    assert_eq!(
        admitted.load(Ordering::Relaxed),
        3,
        "only active jobs 1, 4, and 5 enter a worker; cancelled job 2 and rejected job 3 must not"
    );
    let _report = retired_clean(app).await;
}

async fn assert_cancel_verdicts(
    customer: &mut ExternalActor<TaggedOutcomes>,
    cancel_replies: &mut ExternalActor<CancelReplies>,
    pool_recipient: &EstablishedRecipient<TaggedPoolCommand>,
    active_job: &JobId,
    queued_job: &JobId,
    foreign_job: JobId,
) {
    let active_reply =
        send_cancel(customer, cancel_replies, pool_recipient, active_job.clone()).await;
    assert_eq!(
        active_reply,
        FifoCancelReply::AlreadyAssigned {
            job: active_job.clone(),
        }
    );
    let foreign_reply = send_cancel(
        customer,
        cancel_replies,
        pool_recipient,
        foreign_job.clone(),
    )
    .await;
    assert_eq!(foreign_reply, FifoCancelReply::Unknown { job: foreign_job });
    let removed_reply =
        send_cancel(customer, cancel_replies, pool_recipient, queued_job.clone()).await;
    assert_eq!(
        removed_reply,
        FifoCancelReply::Removed {
            job: queued_job.clone(),
        }
    );
    let (cancelled_job, cancelled_payload, cancelled_reason) = next_outcome(customer)
        .await
        .into_returned_queued()
        .unwrap_or_else(|_| panic!("job 2 returned queued"));
    assert_eq!(cancelled_job, *queued_job);
    assert_eq!(
        cancelled_payload,
        TaggedJob {
            label: "queued-two",
            value: 2,
        }
    );
    assert_eq!(cancelled_reason, QueuedReturnReason::Cancelled);
    let stale_reply =
        send_cancel(customer, cancel_replies, pool_recipient, queued_job.clone()).await;
    assert_eq!(
        stale_reply,
        FifoCancelReply::Stale {
            job: queued_job.clone(),
        }
    );
}

async fn assert_cancel_during_shutdown(
    customer: &mut ExternalActor<TaggedOutcomes>,
    cancel_replies: &mut ExternalActor<CancelReplies>,
    pool_recipient: &EstablishedRecipient<TaggedPoolCommand>,
    requests: &mut mpsc::Receiver<HoldTicket>,
    prep_release_tx: oneshot::Sender<()>,
) {
    let job5 = submit_accepted(customer, pool_recipient, 5, "draining-five", 5).await;
    let ticket5 = next_ticket(requests).await;
    customer
        .send(pool_recipient, FifoCommand::shutdown())
        .await
        .expect("shutdown pool");
    let failed = next_outcome(customer).await;
    assert_eq!(failed.role(), Some(&PoolRole::Primary));
    assert_eq!(failed.payload(), None);
    let (shutdown_job, shutdown_reason) = failed
        .into_assigned_failed()
        .unwrap_or_else(|_| panic!("job 5 fails in its worker's hands on shutdown"));
    assert_eq!(shutdown_job, job5);
    assert_eq!(shutdown_reason, AssignedReturnReason::PoolShutdown);
    let shutting_down_reply =
        send_cancel(customer, cancel_replies, pool_recipient, job5.clone()).await;
    assert_eq!(
        shutting_down_reply,
        FifoCancelReply::ShuttingDown { job: job5 }
    );
    // Stop Primary cleanly without emitting a late Completion against DiagnosticDisposition::terminate().
    ticket5
        .complete(WorkerVerdict::StopWithoutCompleting)
        .unwrap_or_else(|_| panic!("stop draining worker without late completion"));
    prep_release_tx
        .send(())
        .unwrap_or_else(|()| panic!("release held secondary preparation"));
}

type ReplacementFactoryFn =
    Box<dyn FnMut(&PoolRole) -> WorkerSubmission<HoldWorker, ActivationSignal> + Send>;
type ReplacementFactory =
    WorkerFactory<PoolRole, ReplacementFactoryFn, WorkerSubmission<HoldWorker, ActivationSignal>>;
type ReplacementPool = FifoPool<
    PoolRole,
    HoldWorker,
    ActivationSignal,
    ReplacementFactory,
    core::convert::Infallible,
    TaggedJob,
    u16,
    ExactReplies,
    FailOnInterruption,
>;

fn build_replacement_pool(
    initial_mode: WorkerStartMode,
    gen1_admitted: Arc<AtomicUsize>,
    gen2_admitted: Arc<AtomicUsize>,
    activation_tx: mpsc::Sender<usize>,
) -> ReplacementPool {
    let initial_activations = activation_tx.clone();
    let replacement_source = WorkerFactory::new(Box::new(move |role: &PoolRole| {
        WorkerSubmission::with_startup(
            HoldWorker::new(*role, Arc::clone(&gen2_admitted)),
            ActivationSignal {
                generation: 2,
                activations: activation_tx.clone(),
            },
        )
    })
        as Box<dyn FnMut(&PoolRole) -> WorkerSubmission<HoldWorker, ActivationSignal> + Send>);
    queue::new(
        move |role: &PoolRole| {
            let worker = match initial_mode {
                WorkerStartMode::ServeAssignments => {
                    HoldWorker::new(*role, Arc::clone(&gen1_admitted))
                }
                WorkerStartMode::StopWhenIdle => {
                    HoldWorker::stopping_while_idle(*role, Arc::clone(&gen1_admitted))
                }
            };
            WorkerSubmission::with_startup(
                worker,
                ActivationSignal {
                    generation: 1,
                    activations: initial_activations.clone(),
                },
            )
        },
        OrderedRoles::new(PoolRole::Primary, []).expect("single role"),
        queue::Config {
            startup: StartupLimit::new(1).expect("one activation"),
            recovery: PoolRecovery::permanent(
                replacement_source,
                RecoveryPolicy {
                    limit: RestartLimit::new(2, Duration::from_secs(30)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
            backlog: BacklogCapacity::new(4),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("replacement pool builds"))
}

#[tokio::test]
async fn fifo_pool_idle_worker_death_before_admission_routes_to_replacement_worker() {
    let CapabilityHost {
        sender,
        mut requests,
    } = capability_host::<HoldRequestKind, Never>(
        MailboxCapacity::new(8).expect("positive capability host capacity"),
    );
    let gen1_admitted = Arc::new(AtomicUsize::new(0));
    let gen2_admitted = Arc::new(AtomicUsize::new(0));
    let (activation_tx, mut activation_rx) = mpsc::channel(4);
    let pool = build_replacement_pool(
        WorkerStartMode::StopWhenIdle,
        Arc::clone(&gen1_admitted),
        Arc::clone(&gen2_admitted),
        activation_tx,
    );

    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let root = app
        .launch(pool.with_interpreter(move || sender.clone()))
        .await
        .expect("pool launches");
    let pool_recipient = root.established_recipient();
    let mut customer = app
        .external::<TaggedOutcomes>()
        .expect("customer mailbox established");

    let gen1_started = within(activation_rx.recv()).await;
    assert_eq!(gen1_started, Some(1));
    let idle_ticket = next_ticket(&mut requests).await;
    assert_eq!(*idle_ticket.operation(), HoldRequestKind::IdleExit);

    // Stop idle gen 1 before any submission and wait for replacement gen 2.
    idle_ticket
        .complete(WorkerVerdict::StopIdle)
        .unwrap_or_else(|_| panic!("stop idle worker gen 1"));
    let gen2_started = within(activation_rx.recv()).await;
    assert_eq!(gen2_started, Some(2));

    let job = submit_accepted(&mut customer, &pool_recipient, 1, "after-idle-exit", 55).await;
    let ticket = next_ticket(&mut requests).await;
    assert_eq!(
        *ticket.operation(),
        HoldRequestKind::AssignedJob {
            role: PoolRole::Primary,
            label: "after-idle-exit",
            value: 55,
        }
    );
    ticket
        .complete(WorkerVerdict::Complete(55))
        .unwrap_or_else(|_| panic!("complete job on gen 2"));
    expect_completed(&mut customer, &job, PoolRole::Primary, 55).await;
    assert_eq!(
        gen1_admitted.load(Ordering::Relaxed),
        0,
        "dead idle worker gen 1 must never receive an assignment"
    );
    assert_eq!(gen2_admitted.load(Ordering::Relaxed), 1);

    customer
        .send(&pool_recipient, FifoCommand::shutdown())
        .await
        .expect("shutdown pool");
    let exit = within(root.termination()).await;
    assert_eq!(exit, Ok(Exit::Normal));
    let report = retired_clean(app).await;
    assert_single_pool_retired(&report, root.address());
}

#[tokio::test]
async fn fifo_pool_worker_death_after_admission_returns_outcome_unknown_without_retry() {
    let CapabilityHost {
        sender,
        mut requests,
    } = capability_host::<HoldRequestKind, Never>(
        MailboxCapacity::new(8).expect("positive capability host capacity"),
    );
    let total_admitted = Arc::new(AtomicUsize::new(0));
    let (activation_tx, mut activation_rx) = mpsc::channel(4);
    let pool = build_replacement_pool(
        WorkerStartMode::ServeAssignments,
        Arc::clone(&total_admitted),
        Arc::clone(&total_admitted),
        activation_tx,
    );

    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let root = app
        .launch(pool.with_interpreter(move || sender.clone()))
        .await
        .expect("pool launches");
    let pool_recipient = root.established_recipient();
    let mut customer = app
        .external::<TaggedOutcomes>()
        .expect("customer mailbox established");

    let gen1_started = within(activation_rx.recv()).await;
    assert_eq!(gen1_started, Some(1));

    let job1 = submit_accepted(&mut customer, &pool_recipient, 1, "admitted-stop", 66).await;
    // Receiving ticket 1 proves AssignWorker admission succeeded and worker gen 1 entered execution.
    let ticket1 = next_ticket(&mut requests).await;
    assert_eq!(total_admitted.load(Ordering::Relaxed), 1);
    ticket1
        .complete(WorkerVerdict::StopWithoutCompleting)
        .unwrap_or_else(|_| panic!("stop admitted worker without completion"));

    let failed = next_outcome(&mut customer).await;
    assert_eq!(failed.role(), Some(&PoolRole::Primary));
    assert_eq!(failed.payload(), None);
    let (failed_job, reason) = failed
        .into_assigned_failed()
        .unwrap_or_else(|_| panic!("admitted interruption reports AssignedFailed"));
    assert_eq!(failed_job, job1);
    assert_eq!(reason, AssignedReturnReason::WorkerStopped);

    // Wait for replacement worker gen 2 and submit follow-up job; verifying the first ticket gen 2
    // receives is "follow-up" (and total_admitted == 2) proves job 1 was never silently retried.
    let gen2_started = within(activation_rx.recv()).await;
    assert_eq!(gen2_started, Some(2));
    let job2 = submit_accepted(&mut customer, &pool_recipient, 2, "follow-up", 77).await;
    let ticket2 = next_ticket(&mut requests).await;
    assert_eq!(
        *ticket2.operation(),
        HoldRequestKind::AssignedJob {
            role: PoolRole::Primary,
            label: "follow-up",
            value: 77,
        },
        "FailOnInterruption must not replay job 1 ahead of follow-up work"
    );
    ticket2
        .complete(WorkerVerdict::Complete(77))
        .unwrap_or_else(|_| panic!("complete follow-up job"));
    expect_completed(&mut customer, &job2, PoolRole::Primary, 77).await;
    assert_eq!(total_admitted.load(Ordering::Relaxed), 2);

    customer
        .send(&pool_recipient, FifoCommand::shutdown())
        .await
        .expect("shutdown pool");
    let exit = within(root.termination()).await;
    assert_eq!(exit, Ok(Exit::Normal));
    let report = retired_clean(app).await;
    assert_single_pool_retired(&report, root.address());
}

enum StaleGenMode {
    StashAndStop,
    ReplayStaleThenGenuine,
}

struct StaleFenceWorker {
    mode: StaleGenMode,
    stashed: Arc<Mutex<Option<Assignment<u8>>>>,
}

#[pool_worker(addr = MailAddr, result = u16)]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the pool-worker contract is a fallible Behavior fold"
)]
impl StaleFenceWorker {
    fn transition(&mut self, assignment: Assignment<u8>) -> WorkerActed<Self> {
        match self.mode {
            StaleGenMode::StashAndStop => {
                let mut slot = self.stashed.lock();
                *slot = Some(assignment);
                drop(slot);
                Ok(Actions::stop())
            }
            StaleGenMode::ReplayStaleThenGenuine => {
                let stale = {
                    let mut slot = self.stashed.lock();
                    slot.take()
                        .expect("gen 1 stashed its assignment before stopping")
                };
                let genuine_value = u16::from(*assignment.payload());
                Ok(Actions::cont()
                    .with_send(stale.complete(999))
                    .with_send(assignment.complete(genuine_value)))
            }
        }
    }
}

type StaleOutcomes = MessageProtocol<MailAddr, FifoOutcome<PoolRole, u8, u16>>;
type StaleFactory = WorkerFactory<
    PoolRole,
    Box<dyn FnMut(&PoolRole) -> WorkerSubmission<StaleFenceWorker, ImmediateStartup> + Send>,
    WorkerSubmission<StaleFenceWorker, ImmediateStartup>,
>;
type StaleDiagnostic = FifoDiagnostic<
    PoolRole,
    StaleFenceWorker,
    ImmediateStartup,
    StaleFactory,
    u8,
    u16,
    ExactReplies,
>;
type StaleDiagnostics = MessageProtocol<MailAddr, StaleDiagnostic>;

type StalePool = FifoPool<
    PoolRole,
    StaleFenceWorker,
    ImmediateStartup,
    StaleFactory,
    EstablishedRecipient<StaleDiagnostics>,
    u8,
    u16,
    ExactReplies,
    RetryOnInterruption,
>;

fn build_stale_fence_pool(
    stashed: &Arc<Mutex<Option<Assignment<u8>>>>,
    diagnostics: EstablishedRecipient<StaleDiagnostics>,
) -> StalePool {
    let gen1_stash = Arc::clone(stashed);
    let gen2_stash = Arc::clone(stashed);
    let replacement_source: StaleFactory = WorkerFactory::new(Box::new(move |_: &PoolRole| {
        WorkerSubmission::immediate(StaleFenceWorker {
            mode: StaleGenMode::ReplayStaleThenGenuine,
            stashed: Arc::clone(&gen2_stash),
        })
    }));
    queue::new(
        move |_: &PoolRole| {
            WorkerSubmission::immediate(StaleFenceWorker {
                mode: StaleGenMode::StashAndStop,
                stashed: Arc::clone(&gen1_stash),
            })
        },
        OrderedRoles::new(PoolRole::Primary, []).expect("single role"),
        queue::Config {
            startup: StartupLimit::new(1).expect("one activation"),
            recovery: PoolRecovery::permanent(
                replacement_source,
                RecoveryPolicy {
                    limit: RestartLimit::new(2, Duration::from_secs(30)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
            backlog: BacklogCapacity::new(4),
            dwell: None,
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(diagnostics),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("stale-fence pool builds"))
}

#[tokio::test]
async fn fifo_pool_fences_stale_worker_generation_completion_to_diagnostics() {
    let stashed = Arc::new(Mutex::new(None));

    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let mut diagnostics = app
        .external::<StaleDiagnostics>()
        .expect("diagnostics mailbox established");
    let mut customer = app
        .external::<StaleOutcomes>()
        .expect("customer mailbox established");

    let pool = build_stale_fence_pool(&stashed, diagnostics.recipient());

    let root = app.launch(pool).await.expect("stale-fence pool launches");
    let pool_recipient = root.established_recipient();

    customer
        .send(
            &pool_recipient,
            FifoCommand::submit(
                SubmissionId::new(1),
                77_u8,
                customer.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("submit job");
    let (sub, job) = within(customer.receive())
        .await
        .expect("accepted outcome")
        .message
        .into_accepted()
        .unwrap_or_else(|_| panic!("job accepted"));
    assert_eq!(sub, SubmissionId::new(1));

    // Stale gen-1 completion (999) must be fenced to diagnostics; customer receives strictly 77.
    let fenced_diagnostic = within(diagnostics.receive())
        .await
        .expect("diagnostic mailbox receives fenced stale completion")
        .message;
    assert_eq!(fenced_diagnostic.role(), None);

    let completed = within(customer.receive())
        .await
        .expect("completed outcome")
        .message;
    assert_eq!(completed.role(), Some(&PoolRole::Primary));
    let (completed_job, result) = completed
        .into_completed()
        .unwrap_or_else(|_| panic!("genuine completion delivered"));
    assert_eq!(completed_job, job);
    assert_eq!(result, 77);

    customer
        .send(&pool_recipient, FifoCommand::shutdown())
        .await
        .expect("shutdown pool");
    let exit = within(root.termination()).await;
    assert_eq!(exit, Ok(Exit::Normal));

    customer.close_admission();
    let extra_customer = customer.receive().await;
    assert!(
        extra_customer.is_none(),
        "stale gen-1 completion must never reach customer"
    );

    diagnostics.close_admission();
    let extra_diagnostic = diagnostics.receive().await;
    assert!(
        extra_diagnostic.is_none(),
        "strictly one stale gen-1 completion diagnostic should be emitted"
    );

    let report = retired_clean(app).await;
    assert_single_pool_retired(&report, root.address());
}

type HoldDiagnostic = FifoDiagnostic<
    PoolRole,
    HoldWorker,
    ImmediateStartup,
    HeldPreparationSource,
    TaggedJob,
    u16,
    ExactReplies,
>;
type HoldDiagnostics = MessageProtocol<MailAddr, HoldDiagnostic>;

#[tokio::test]
async fn fifo_pool_shutdown_returns_queued_and_fails_inflight_jobs_and_rejects_new_submissions() {
    let CapabilityHost {
        sender,
        mut requests,
    } = capability_host::<HoldRequestKind, Never>(
        MailboxCapacity::new(8).expect("positive capability host capacity"),
    );
    let (prep_held_tx, prep_held_rx) = oneshot::channel();
    let (prep_release_tx, prep_release_rx) = oneshot::channel();
    let admitted = Arc::new(AtomicUsize::new(0));

    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let diagnostics = app
        .external::<HoldDiagnostics>()
        .expect("diagnostics mailbox established");
    let mut customer = app
        .external::<TaggedOutcomes>()
        .expect("customer mailbox established");

    let pool = build_draining_gate_pool(
        &admitted,
        prep_held_tx,
        prep_release_rx,
        2,
        DiagnosticDisposition::deliver_to(diagnostics.recipient()),
    );
    let root = app
        .launch(pool.with_interpreter(move || sender.clone()))
        .await
        .expect("shutdown pool launches");
    park_secondary_in_preparation(&mut requests, prep_held_rx).await;
    let pool_recipient = root.established_recipient();

    let inflight_job = submit_accepted(&mut customer, &pool_recipient, 1, "inflight-one", 11).await;
    let ticket1 = next_ticket(&mut requests).await;
    let queued_job = submit_accepted(&mut customer, &pool_recipient, 2, "queued-two", 22).await;

    customer
        .send(&pool_recipient, FifoCommand::shutdown())
        .await
        .expect("send shutdown");

    let (returned_queued_job, returned_queued_payload, returned_queued_reason) =
        next_outcome(&mut customer)
            .await
            .into_returned_queued()
            .unwrap_or_else(|_| panic!("queued job returned on shutdown"));
    assert_eq!(returned_queued_job, queued_job);
    assert_eq!(
        returned_queued_payload,
        TaggedJob {
            label: "queued-two",
            value: 22,
        }
    );
    assert_eq!(returned_queued_reason, QueuedReturnReason::PoolShutdown);

    let assigned_outcome = next_outcome(&mut customer).await;
    assert_eq!(assigned_outcome.role(), Some(&PoolRole::Primary));
    assert_eq!(assigned_outcome.payload(), None);
    let (failed_job, failed_reason) = assigned_outcome
        .into_assigned_failed()
        .unwrap_or_else(|_| panic!("in-flight job fails on shutdown"));
    assert_eq!(failed_job, inflight_job);
    assert_eq!(failed_reason, AssignedReturnReason::PoolShutdown);

    // Submitting a new job while draining must reject immediately with ShuttingDown.
    expect_rejected(
        &mut customer,
        &pool_recipient,
        3,
        "after-shutdown",
        33,
        AdmissionRejection::ShuttingDown,
    )
    .await;

    ticket1
        .complete(WorkerVerdict::Complete(11))
        .unwrap_or_else(|_| panic!("release held worker during drain"));
    prep_release_tx
        .send(())
        .unwrap_or_else(|()| panic!("release held secondary preparation"));
    let exit = within(root.termination()).await;
    assert_eq!(exit, Ok(Exit::Normal));

    customer.close_admission();
    let extra_customer = customer.receive().await;
    assert!(
        extra_customer.is_none(),
        "shutdown must never emit a late customer Completed outcome"
    );

    let report = retired_clean(app).await;
    assert_eq!(
        admitted.load(Ordering::Relaxed),
        1,
        "only the in-flight job enters a worker; queued and post-shutdown jobs must not"
    );
    assert_single_pool_retired(&report, root.address());
    drop(diagnostics);
}
