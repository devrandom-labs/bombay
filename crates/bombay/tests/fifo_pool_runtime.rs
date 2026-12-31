mod application_support;
use application_support::{retired_clean, within};
use bombay::composition::replies::ExactReplies;
use bombay::{ActorNotificationReceipts, App, ExternalActor, ShutdownReport};
use core::convert::Infallible;
use std::time::Instant;

use behavior_actors::Exit;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue::{self, AdmissionRejection, FifoCommand, FifoOutcome, FifoPool};
use behavior_actors::pool::{
    Admission, BacklogCapacity, PoolFailureReaction, PoolRecovery, RetryOnInterruption,
    SubmissionId,
};
use behavior_actors::worker::{OrderedRoles, StartupLimit, StartupPlan, WorkerSubmission};
use bombay::behavior::{Actions, MessageProtocol, Never};
use bombay::pool::{Assignment, pool_worker};
use bombay::prelude::MailAddr;
use tokio::sync::oneshot;

#[derive(Clone, Debug, Eq, PartialEq)]
struct SearchJob {
    document: String,
    needle: char,
}

#[derive(Debug, Eq, PartialEq)]
struct SearchResult {
    matches: usize,
}

struct SearchWorker;

#[pool_worker(addr = MailAddr, result = SearchResult)]
#[allow(
    clippy::unused_self,
    clippy::unnecessary_wraps,
    reason = "the pool-worker contract is a state-capable, fallible Behavior fold"
)]
impl SearchWorker {
    fn transition(&mut self, assignment: Assignment<SearchJob>) -> WorkerActed<Self> {
        let job = assignment.payload();
        let matches = job
            .document
            .chars()
            .filter(|character| *character == job.needle)
            .count();
        Ok(Actions::cont().with_send(assignment.complete(SearchResult { matches })))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerRole {
    Primary,
}

struct ActivationNotice {
    started: oneshot::Sender<()>,
    released: oneshot::Receiver<()>,
}

impl StartupPlan for ActivationNotice {
    type Ready = ();
    type Rejection = Never;

    async fn start(self) -> Result<Self::Ready, Self::Rejection> {
        self.started
            .send(())
            .unwrap_or_else(|()| panic!("the application awaits worker activation"));
        self.released
            .await
            .expect("the customer releases the worker after queued admission");
        Ok(())
    }
}

type Pool = FifoPool<
    WorkerRole,
    SearchWorker,
    ActivationNotice,
    Never,
    Infallible,
    SearchJob,
    SearchResult,
    ExactReplies,
    RetryOnInterruption,
>;

type Outcomes = MessageProtocol<MailAddr, FifoOutcome<WorkerRole, SearchJob, SearchResult>>;

fn prepared_pool(
    activation_started: oneshot::Sender<()>,
    activation_release: oneshot::Receiver<()>,
    backlog: BacklogCapacity,
) -> Pool {
    let mut initial_activation = Some(ActivationNotice {
        started: activation_started,
        released: activation_release,
    });
    let roles =
        OrderedRoles::new(WorkerRole::Primary, []).expect("the single declared role is unique");
    queue::new(
        move |_: &WorkerRole| {
            let activation = initial_activation
                .take()
                .expect("the initial role owns one activation notice");
            WorkerSubmission::with_startup(SearchWorker, activation)
        },
        roles,
        queue::Config {
            startup: StartupLimit::new(1).expect("one activation is positive capacity"),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog,
            dwell: None,
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("the declared worker is prepared"))
}

async fn outcome(
    caller: &mut ExternalActor<Outcomes>,
) -> FifoOutcome<WorkerRole, SearchJob, SearchResult> {
    within(caller.receive())
        .await
        .expect("the pool reports the customer outcome")
        .message
}

/// The pool and the worker it owns retire together: the pool's single row
/// assesses its whole subtree, and both notification stages published.
fn assert_orderly_pool_retirement(report: &ShutdownReport, pool: MailAddr) {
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
async fn fifo_pool_admits_queued_job_before_activation_and_drains_worker() {
    let (activation_started, activation_received) = oneshot::channel();
    let (activation_release, release_received) = oneshot::channel();
    let pool = prepared_pool(
        activation_started,
        release_received,
        BacklogCapacity::new(8),
    );
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let root = app.launch(pool).await.expect("the pool launches");
    let pool = root.established_recipient();
    within(activation_received)
        .await
        .expect("the pool activates its worker");
    let mut caller = app
        .external::<Outcomes>()
        .expect("the pool caller is established");
    caller
        .send(
            &pool,
            FifoCommand::submit(
                SubmissionId::new(7),
                SearchJob {
                    document: String::from("bombay behavior"),
                    needle: 'b',
                },
                caller.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("the pool accepts its search submission");
    let (submission, job) = outcome(&mut caller)
        .await
        .into_accepted()
        .unwrap_or_else(|_| panic!("the first customer outcome accepts the job"));
    assert_eq!(submission, SubmissionId::new(7));
    activation_release
        .send(())
        .unwrap_or_else(|()| panic!("the activation task still owns its release"));
    let completed = outcome(&mut caller).await;
    assert_eq!(completed.role(), Some(&WorkerRole::Primary));
    let (completed_job, result) = completed
        .into_completed()
        .unwrap_or_else(|_| panic!("the second customer outcome completes the job"));
    assert_eq!(completed_job, job);
    assert_eq!(result.matches, 3);
    caller
        .send(&pool, FifoCommand::shutdown())
        .await
        .expect("the pool accepts its shutdown command");
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    let report = retired_clean(app).await;
    assert_orderly_pool_retirement(&report, root.address());
}

#[tokio::test]
async fn fifo_pool_returns_the_exact_payload_when_backlog_is_full() {
    let (activation_started, activation_received) = oneshot::channel();
    let (activation_release, release_received) = oneshot::channel();
    let pool = prepared_pool(
        activation_started,
        release_received,
        BacklogCapacity::new(1),
    );
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let root = app.launch(pool).await.expect("the pool launches");
    let pool = root.established_recipient();
    within(activation_received)
        .await
        .expect("the pool activates its worker");
    let mut caller = app
        .external::<Outcomes>()
        .expect("the pool caller is established");
    caller
        .send(
            &pool,
            FifoCommand::submit(
                SubmissionId::new(7),
                SearchJob {
                    document: String::from("bombay behavior"),
                    needle: 'b',
                },
                caller.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("the first search reaches the pool");
    let (submission, job) = outcome(&mut caller)
        .await
        .into_accepted()
        .unwrap_or_else(|_| panic!("the first outcome accepts the queued search"));
    assert_eq!(submission, SubmissionId::new(7));

    let rejected_job = SearchJob {
        document: String::from("worker recovery"),
        needle: 'r',
    };
    caller
        .send(
            &pool,
            FifoCommand::submit(
                SubmissionId::new(8),
                rejected_job.clone(),
                caller.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("the second search reaches the pool");
    let (rejected_submission, returned_job, reason) = outcome(&mut caller)
        .await
        .into_rejected()
        .unwrap_or_else(|_| panic!("the second outcome rejects the saturated search"));
    assert_eq!(rejected_submission, SubmissionId::new(8));
    assert_eq!(returned_job, rejected_job);
    assert_eq!(reason, AdmissionRejection::BacklogFull);

    activation_release
        .send(())
        .unwrap_or_else(|()| panic!("worker activation awaits release"));
    let completed = outcome(&mut caller).await;
    assert_eq!(completed.role(), Some(&WorkerRole::Primary));
    let (completed_job, result) = completed
        .into_completed()
        .unwrap_or_else(|_| panic!("the admitted search completes"));
    assert_eq!(completed_job, job);
    assert_eq!(result.matches, 3);
    caller
        .send(&pool, FifoCommand::shutdown())
        .await
        .expect("the pool receives orderly shutdown");
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    let report = retired_clean(app).await;
    assert_orderly_pool_retirement(&report, root.address());
}

#[tokio::test]
async fn fifo_search_completes_and_drains_its_worker() {
    let roles =
        OrderedRoles::new(WorkerRole::Primary, []).expect("the single search role is unique");
    let pool = queue::new(
        |_: &WorkerRole| WorkerSubmission::immediate(SearchWorker),
        roles,
        queue::Config {
            startup: StartupLimit::new(1).expect("one activation is positive capacity"),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(8),
            dwell: None,
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("the declared search worker is prepared"));
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let root = app.launch(pool).await.expect("the pool launches");
    let pool = root.established_recipient();
    let mut customer = app
        .external::<Outcomes>()
        .expect("the search customer is established");
    customer
        .send(
            &pool,
            FifoCommand::submit(
                SubmissionId::new(7),
                SearchJob {
                    document: String::from("bombay behavior"),
                    needle: 'b',
                },
                customer.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("the pool accepts the search submission");
    let (submission, job) = outcome(&mut customer)
        .await
        .into_accepted()
        .unwrap_or_else(|_| panic!("the first customer outcome accepts the job"));
    assert_eq!(submission, SubmissionId::new(7));
    let completed = outcome(&mut customer).await;
    assert_eq!(completed.role(), Some(&WorkerRole::Primary));
    let (completed_job, result) = completed
        .into_completed()
        .unwrap_or_else(|_| panic!("the second customer outcome completes the job"));
    assert_eq!(completed_job, job);
    assert_eq!(result.matches, 3);
    customer
        .send(&pool, FifoCommand::shutdown())
        .await
        .expect("the pool accepts orderly shutdown");
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    let report = retired_clean(app).await;
    assert_orderly_pool_retirement(&report, root.address());
}
