mod application_support;
use application_support::{retired, retired_clean, within};
use bombay::composition::replies::ExactReplies;
use bombay::{
    ActorFailureAssessment, ActorNotificationReceipts, App, ExternalActor, RetirementAssessment,
    ShutdownReport,
};
use core::convert::Infallible;
use core::time::Duration;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue::{
    self, AdmissionRejection, AssignedReturnReason, FifoCommand, FifoOutcome, FifoPool,
};
use behavior_actors::pool::{
    Admission, Assignment, BacklogCapacity, FailOnInterruption, InterruptionPolicy,
    PoolFailureReaction, PoolRecovery, RecoveryPolicy, RetryOnInterruption, SubmissionId,
    pool_worker,
};
use behavior_actors::worker::{
    OrderedRoles, RestartLimit, RestartRelease, StartupLimit, StartupPlan, WorkerSource,
    WorkerSubmission,
};
use behavior_actors::{Crash, Exit};
use bombay::behavior::{Actions, MessageProtocol, Never};
use bombay::prelude::MailAddr;
use bombay::{WorkerFactory, WorkerPreparationSource, WorkerPreparationStart};
use tokio::sync::{Notify, oneshot};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerRole {
    Primary,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerAvailability {
    RetireAfterAssignment,
    RetireWithoutCompletion,
    RemainAvailable,
}

struct RecoverableWorker {
    availability: WorkerAvailability,
}

#[pool_worker(addr = MailAddr, result = u16)]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the worker's pure transition uses the owning Behavior result contract"
)]
impl RecoverableWorker {
    fn transition(&mut self, assignment: Assignment<u8>) -> WorkerActed<Self> {
        match self.availability {
            WorkerAvailability::RetireAfterAssignment => {
                let result = u16::from(*assignment.payload());
                Ok(Actions::stop().with_send(assignment.complete(result)))
            }
            WorkerAvailability::RetireWithoutCompletion => Ok(Actions::stop()),
            WorkerAvailability::RemainAvailable => {
                let result = u16::from(*assignment.payload());
                Ok(Actions::cont().with_send(assignment.complete(result)))
            }
        }
    }
}

/// Counts each worker the pool actually activates, so a test observes how
/// many workers joined the pool's graph without reading its terminal state.
struct CountedActivation {
    activations: Arc<AtomicUsize>,
}

impl StartupPlan for CountedActivation {
    type Ready = ();
    type Rejection = Never;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the startup contract is asynchronous; counting needs no suspension"
    )]
    async fn start(self) -> Result<Self::Ready, Self::Rejection> {
        self.activations.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// What a recovery scenario observes from outside the pool.
struct Recovery {
    preparations: Arc<AtomicUsize>,
    prepared: Arc<Notify>,
    activations: Arc<AtomicUsize>,
}

impl Recovery {
    fn new() -> Self {
        Self {
            preparations: Arc::new(AtomicUsize::new(0)),
            prepared: Arc::new(Notify::new()),
            activations: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn worker(
        &self,
        availability: WorkerAvailability,
    ) -> WorkerSubmission<RecoverableWorker, CountedActivation> {
        counted(&self.activations, availability)
    }
}

fn counted(
    activations: &Arc<AtomicUsize>,
    availability: WorkerAvailability,
) -> WorkerSubmission<RecoverableWorker, CountedActivation> {
    WorkerSubmission::with_startup(
        RecoverableWorker { availability },
        CountedActivation {
            activations: Arc::clone(activations),
        },
    )
}

struct RecoveryWorkshop {
    preparations: Arc<AtomicUsize>,
    prepared: Arc<Notify>,
    activations: Arc<AtomicUsize>,
    release: PreparationRelease,
}

enum PreparationRelease {
    Immediate,
    Await(oneshot::Receiver<()>),
    Panic,
}

impl WorkerSource<WorkerRole, RecoverableWorker, CountedActivation> for RecoveryWorkshop {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

impl WorkerPreparationSource<WorkerRole, RecoverableWorker, CountedActivation>
    for RecoveryWorkshop
{
    async fn prepare_first(
        &mut self,
        role: &WorkerRole,
    ) -> WorkerPreparationStart<RecoverableWorker, CountedActivation, Never, Never> {
        assert_eq!(*role, WorkerRole::Primary);
        self.preparations.fetch_add(1, Ordering::SeqCst);
        self.prepared.notify_one();
        match &mut self.release {
            PreparationRelease::Immediate => {}
            PreparationRelease::Await(release) => {
                release.await.expect("the test releases worker preparation");
            }
            PreparationRelease::Panic => panic!("the replacement source failed"),
        }
        WorkerPreparationStart::Submitted(counted(
            &self.activations,
            WorkerAvailability::RemainAvailable,
        ))
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Defer trait-port work and owned inputs until the future is polled."
    )]
    async fn prepare_next(
        &mut self,
        _: &WorkerRole,
    ) -> Result<WorkerSubmission<RecoverableWorker, CountedActivation>, Never> {
        panic!("one role cannot request another worker in the same preparation")
    }
}

type Pool<Policy> = FifoPool<
    WorkerRole,
    RecoverableWorker,
    CountedActivation,
    RecoveryWorkshop,
    Infallible,
    u8,
    u16,
    ExactReplies,
    Policy,
>;

type Outcomes = MessageProtocol<MailAddr, FifoOutcome<WorkerRole, u8, u16>>;

fn recovery_pool<Policy: InterruptionPolicy<u8>>(
    observed: &Recovery,
    initial_availability: WorkerAvailability,
    interruption: Policy,
    release: PreparationRelease,
) -> Pool<Policy> {
    let roles =
        OrderedRoles::new(WorkerRole::Primary, []).expect("one role is a valid worker roster");
    let activations = Arc::clone(&observed.activations);
    queue::new(
        move |_: &WorkerRole| counted(&activations, initial_availability),
        roles,
        queue::Config {
            startup: StartupLimit::new(1).expect("one activation is valid capacity"),
            recovery: PoolRecovery::permanent(
                RecoveryWorkshop {
                    preparations: Arc::clone(&observed.preparations),
                    prepared: Arc::clone(&observed.prepared),
                    activations: Arc::clone(&observed.activations),
                    release,
                },
                RecoveryPolicy {
                    limit: RestartLimit::new(1, Duration::from_secs(30)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
            backlog: BacklogCapacity::new(8),
            dwell: None,
            interruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("the first worker is prepared"))
}

async fn outcome(caller: &mut ExternalActor<Outcomes>) -> FifoOutcome<WorkerRole, u8, u16> {
    within(caller.receive())
        .await
        .expect("the pool reports the customer outcome")
        .message
}

/// The pool's single row assesses the pool and every worker it owned, and
/// both notification stages published.
fn assert_pool_row(report: &ShutdownReport, pool: MailAddr) {
    let [retired] = report.actors() else {
        panic!("the application launched exactly the pool");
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
async fn fifo_pool_prepares_one_replacement_and_drains_both_workers() {
    let observed = Recovery::new();
    let pool = recovery_pool(
        &observed,
        WorkerAvailability::RetireAfterAssignment,
        RetryOnInterruption,
        PreparationRelease::Immediate,
    );
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let root = app.launch(pool).await.expect("the pool launches");
    let pool = root.established_recipient();
    let mut caller = app
        .external::<Outcomes>()
        .expect("the pool caller is established");
    caller
        .send(
            &pool,
            FifoCommand::submit(
                SubmissionId::new(7),
                3,
                caller.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("the first job reaches the pool");
    let (first_id, first_job) = outcome(&mut caller)
        .await
        .into_accepted()
        .unwrap_or_else(|_| panic!("the first outcome accepts the first job"));
    assert_eq!(first_id, SubmissionId::new(7));
    let first_completed = outcome(&mut caller).await;
    assert_eq!(first_completed.role(), Some(&WorkerRole::Primary));
    let (completed_job, first_result) = first_completed
        .into_completed()
        .unwrap_or_else(|_| panic!("the second outcome completes the first job"));
    assert_eq!(completed_job, first_job);
    assert_eq!(first_result, 3);

    within(observed.prepared.notified()).await;
    assert_eq!(observed.preparations.load(Ordering::SeqCst), 1);
    caller
        .send(
            &pool,
            FifoCommand::submit(
                SubmissionId::new(8),
                4,
                caller.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("the second job reaches the pool");
    let (second_id, second_job) = outcome(&mut caller)
        .await
        .into_accepted()
        .unwrap_or_else(|_| panic!("the third outcome accepts the second job"));
    assert_eq!(second_id, SubmissionId::new(8));
    let second_completed = outcome(&mut caller).await;
    assert_eq!(second_completed.role(), Some(&WorkerRole::Primary));
    let (completed_job, second_result) = second_completed
        .into_completed()
        .unwrap_or_else(|_| panic!("the fourth outcome completes the second job"));
    assert_eq!(completed_job, second_job);
    assert_eq!(second_result, 4);
    caller
        .send(&pool, FifoCommand::shutdown())
        .await
        .expect("the pool receives orderly shutdown");
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    let report = retired_clean(app).await;
    assert_pool_row(&report, root.address());
    assert_eq!(observed.preparations.load(Ordering::SeqCst), 1);
    assert_eq!(
        observed.activations.load(Ordering::SeqCst),
        2,
        "the first worker and its one replacement both joined the pool"
    );
}

#[tokio::test]
async fn fifo_pool_retries_the_exact_assigned_job_after_worker_stop() {
    let observed = Recovery::new();
    let pool = recovery_pool(
        &observed,
        WorkerAvailability::RetireWithoutCompletion,
        RetryOnInterruption,
        PreparationRelease::Immediate,
    );
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let root = app.launch(pool).await.expect("the pool launches");
    let pool = root.established_recipient();
    let mut caller = app
        .external::<Outcomes>()
        .expect("the retry customer is established");
    caller
        .send(
            &pool,
            FifoCommand::submit(
                SubmissionId::new(9),
                5,
                caller.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("the interrupted job reaches the pool");
    let (submission, job) = outcome(&mut caller)
        .await
        .into_accepted()
        .unwrap_or_else(|_| panic!("the first customer outcome admits the job"));
    assert_eq!(submission, SubmissionId::new(9));

    within(observed.prepared.notified()).await;
    assert_eq!(observed.preparations.load(Ordering::SeqCst), 1);
    let completed = outcome(&mut caller).await;
    assert_eq!(completed.role(), Some(&WorkerRole::Primary));
    let (completed_job, result) = completed
        .into_completed()
        .unwrap_or_else(|_| panic!("the retry completes without returning the job"));
    assert_eq!(completed_job, job);
    assert_eq!(result, 5);
    caller
        .send(&pool, FifoCommand::shutdown())
        .await
        .expect("the pool receives orderly shutdown after retry");
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    let report = retired_clean(app).await;
    assert_pool_row(&report, root.address());
    assert_eq!(observed.preparations.load(Ordering::SeqCst), 1);
    assert_eq!(observed.activations.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn fifo_pool_fails_the_assigned_job_without_a_payload_when_its_worker_stops() {
    let observed = Recovery::new();
    let pool = recovery_pool(
        &observed,
        WorkerAvailability::RetireWithoutCompletion,
        FailOnInterruption,
        PreparationRelease::Immediate,
    );
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let root = app.launch(pool).await.expect("the pool launches");
    let pool = root.established_recipient();
    let mut caller = app
        .external::<Outcomes>()
        .expect("the interrupted customer is established");
    caller
        .send(
            &pool,
            FifoCommand::submit(
                SubmissionId::new(10),
                6,
                caller.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("the first job reaches the pool");
    let (submission, job) = outcome(&mut caller)
        .await
        .into_accepted()
        .unwrap_or_else(|_| panic!("the first outcome admits the interrupted job"));
    assert_eq!(submission, SubmissionId::new(10));
    let failed = outcome(&mut caller).await;
    assert_eq!(failed.role(), Some(&WorkerRole::Primary));
    assert_eq!(failed.payload(), None);
    let (failed_job, reason) = failed
        .into_assigned_failed()
        .unwrap_or_else(|_| panic!("the pool fails the exact assigned job"));
    assert_eq!(failed_job, job);
    assert_eq!(reason, AssignedReturnReason::WorkerStopped);

    within(observed.prepared.notified()).await;
    assert_eq!(observed.preparations.load(Ordering::SeqCst), 1);
    caller
        .send(
            &pool,
            FifoCommand::submit(
                SubmissionId::new(11),
                7,
                caller.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("the replacement receives another job");
    let (submission, job) = outcome(&mut caller)
        .await
        .into_accepted()
        .unwrap_or_else(|_| panic!("the third outcome admits the second job"));
    assert_eq!(submission, SubmissionId::new(11));
    let completed = outcome(&mut caller).await;
    assert_eq!(completed.role(), Some(&WorkerRole::Primary));
    let (completed_job, result) = completed
        .into_completed()
        .unwrap_or_else(|_| panic!("the fourth outcome completes the second job"));
    assert_eq!(completed_job, job);
    assert_eq!(result, 7);
    caller
        .send(&pool, FifoCommand::shutdown())
        .await
        .expect("the pool receives orderly shutdown");
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    let report = retired_clean(app).await;
    assert_pool_row(&report, root.address());
    assert_eq!(observed.preparations.load(Ordering::SeqCst), 1);
    assert_eq!(observed.activations.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn shutdown_while_worker_source_is_held_avoids_replacement() {
    let observed = Recovery::new();
    let (release_preparation, release) = oneshot::channel();
    let pool = recovery_pool(
        &observed,
        WorkerAvailability::RetireAfterAssignment,
        RetryOnInterruption,
        PreparationRelease::Await(release),
    );
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let root = app.launch(pool).await.expect("the pool launches");
    let pool = root.established_recipient();
    let mut caller = app
        .external::<Outcomes>()
        .expect("the customer is established");
    caller
        .send(
            &pool,
            FifoCommand::submit(
                SubmissionId::new(12),
                8,
                caller.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("the first job reaches the pool");
    let (submission, job) = outcome(&mut caller)
        .await
        .into_accepted()
        .unwrap_or_else(|_| panic!("the first outcome admits the job"));
    assert_eq!(submission, SubmissionId::new(12));
    let (completed_job, result) = outcome(&mut caller)
        .await
        .into_completed()
        .unwrap_or_else(|_| panic!("the completed outcome retains the job"));
    assert_eq!(completed_job, job);
    assert_eq!(result, 8);
    within(observed.prepared.notified()).await;
    caller
        .send(&pool, FifoCommand::shutdown())
        .await
        .expect("shutdown is admitted while preparation is held");
    caller
        .send(
            &pool,
            FifoCommand::submit(
                SubmissionId::new(13),
                9,
                caller.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("the later job is admitted while preparation is held");
    let shutdown_response = tokio::time::timeout(Duration::from_secs(1), caller.receive()).await;
    release_preparation
        .send(())
        .unwrap_or_else(|()| panic!("the source still awaits release"));
    let rejected = shutdown_response
        .expect("shutdown must fold while preparation is held")
        .expect("the pool returns the later job")
        .message;
    let (submission, payload, reason) = rejected
        .into_rejected()
        .unwrap_or_else(|_| panic!("the later job is rejected after shutdown"));
    assert_eq!(submission, SubmissionId::new(13));
    assert_eq!(payload, 9);
    assert_eq!(reason, AdmissionRejection::ShuttingDown);
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    let report = retired_clean(app).await;
    assert_pool_row(&report, root.address());
    assert_eq!(observed.preparations.load(Ordering::SeqCst), 1);
    assert_eq!(
        observed.activations.load(Ordering::SeqCst),
        1,
        "shutdown must suppress replacement"
    );
}

#[tokio::test]
async fn source_task_failure_terminates_the_active_pool() {
    let observed = Recovery::new();
    let pool = recovery_pool(
        &observed,
        WorkerAvailability::RetireAfterAssignment,
        RetryOnInterruption,
        PreparationRelease::Panic,
    );
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let root = app.launch(pool).await.expect("the pool launches");
    let pool = root.established_recipient();
    let mut caller = app
        .external::<Outcomes>()
        .expect("the customer is established");
    caller
        .send(
            &pool,
            FifoCommand::submit(
                SubmissionId::new(41),
                8,
                caller.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("the first job reaches the pool");
    drop(outcome(&mut caller).await);
    drop(outcome(&mut caller).await);
    within(observed.prepared.notified()).await;
    assert_eq!(
        within(root.termination()).await,
        Err(Crash::CapabilityFailed)
    );
    let report = retired(app).await;
    assert_pool_row(&report, root.address());
    let retirement = report.actors()[0].retirement();
    assert_eq!(retirement.retirement(), RetirementAssessment::Established);
    assert_eq!(retirement.failures(), ActorFailureAssessment::FailuresFound);
    assert_eq!(observed.preparations.load(Ordering::SeqCst), 1);
    assert_eq!(observed.activations.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn fifo_factory_replaces_workers_and_drains_the_complete_graph() {
    let observed = Recovery::new();
    let source_preparations = Arc::clone(&observed.preparations);
    let source_prepared = Arc::clone(&observed.prepared);
    let source_activations = Arc::clone(&observed.activations);
    let first = observed.worker(WorkerAvailability::RetireAfterAssignment);
    let mut first = Some(first);
    let pool = queue::new(
        move |_| {
            first
                .take()
                .expect("the single role starts one first worker")
        },
        OrderedRoles::new(WorkerRole::Primary, []).expect("one distinct role"),
        queue::Config {
            startup: StartupLimit::new(1).expect("one activation"),
            recovery: PoolRecovery::permanent(
                WorkerFactory::new(move |role| {
                    assert_eq!(*role, WorkerRole::Primary);
                    source_preparations.fetch_add(1, Ordering::SeqCst);
                    source_prepared.notify_one();
                    counted(&source_activations, WorkerAvailability::RemainAvailable)
                }),
                RecoveryPolicy {
                    limit: RestartLimit::new(1, Duration::from_secs(30)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
            backlog: BacklogCapacity::new(8),
            dwell: None,
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("the first worker is prepared"));
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let root = app.launch(pool).await.expect("the pool launches");
    let pool = root.established_recipient();
    let mut caller = app
        .external::<Outcomes>()
        .expect("the pool caller is established");
    let customer = caller.recipient();
    let submission =
        |id, job| FifoCommand::submit(id, job, customer.clone(), Admission::at(Instant::now()));
    caller
        .send(&pool, submission(SubmissionId::new(7), 3))
        .await
        .expect("the first job reaches the pool");
    let (first_id, first_job) = outcome(&mut caller)
        .await
        .into_accepted()
        .unwrap_or_else(|_| panic!("the first outcome accepts the first job"));
    assert_eq!(first_id, SubmissionId::new(7));
    let first_completed = outcome(&mut caller).await;
    assert_eq!(first_completed.role(), Some(&WorkerRole::Primary));
    let (completed_job, first_result) = first_completed
        .into_completed()
        .unwrap_or_else(|_| panic!("the second outcome completes the first job"));
    assert_eq!(completed_job, first_job);
    assert_eq!(first_result, 3);

    within(observed.prepared.notified()).await;
    assert_eq!(observed.preparations.load(Ordering::SeqCst), 1);
    caller
        .send(&pool, submission(SubmissionId::new(8), 4))
        .await
        .expect("the second job reaches the pool");
    let (second_id, second_job) = outcome(&mut caller)
        .await
        .into_accepted()
        .unwrap_or_else(|_| panic!("the third outcome accepts the second job"));
    assert_eq!(second_id, SubmissionId::new(8));
    let second_completed = outcome(&mut caller).await;
    assert_eq!(second_completed.role(), Some(&WorkerRole::Primary));
    let (completed_job, second_result) = second_completed
        .into_completed()
        .unwrap_or_else(|_| panic!("the fourth outcome completes the second job"));
    assert_eq!(completed_job, second_job);
    assert_eq!(second_result, 4);
    caller
        .send(&pool, FifoCommand::shutdown())
        .await
        .expect("the pool receives orderly shutdown");
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    let report = retired_clean(app).await;
    assert_pool_row(&report, root.address());
    assert_eq!(observed.preparations.load(Ordering::SeqCst), 1);
    assert_eq!(observed.activations.load(Ordering::SeqCst), 2);
}
