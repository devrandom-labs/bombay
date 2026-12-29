mod application_support;
use application_support::{retired, within};
use bombay::composition::replies::ExactReplies;
use core::convert::Infallible;
use core::time::Duration;
use std::sync::Arc;

use bombay::behavior::{Actions, MessageProtocol};
use bombay::diagnostic::DiagnosticDisposition;
use bombay::lifecycle::ActorDrainPolicy;
use bombay::pool::queue::{self, FifoCommand, FifoOutcome, FifoPool};
use bombay::pool::{
    Admission, Assignment, BacklogCapacity, PoolFailureReaction, PoolRecovery, RecoveryPolicy,
    RetryOnInterruption, SubmissionId, pool_worker,
};
use bombay::prelude::{Exit, MailAddr};
use bombay::worker::{
    ImmediateStartup, OrderedRoles, RestartLimit, RestartRelease, StartupLimit, WorkerSource,
    WorkerSubmission,
};
use bombay::{
    ActorFailureAssessment, App, RetirementAssessment, WorkerPreparationSource,
    WorkerPreparationStart,
};
use std::collections::VecDeque;
use std::time::Instant;
use tokio::sync::Semaphore;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerRole {
    Primary,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerAvailability {
    RetireAfterAssignment,
    RemainAvailable,
}

struct RecoverableWorker {
    #[expect(
        dead_code,
        reason = "held only so the test can count the worker states still alive"
    )]
    retained: Arc<()>,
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
            WorkerAvailability::RemainAvailable => {
                let result = u16::from(*assignment.payload());
                Ok(Actions::cont().with_send(assignment.complete(result)))
            }
        }
    }
}

struct RecoveryWorkshop {
    admission: Arc<Semaphore>,
    workers: VecDeque<RecoverableWorker>,
}

#[derive(Debug)]
enum WorkerRejection {
    SourceClosed,
    Exhausted,
}

struct WorkshopClosed {
    #[expect(
        dead_code,
        reason = "the refusal returns the unstarted worker; this suite reads only its release"
    )]
    worker: RecoverableWorker,
}

impl WorkerSource<WorkerRole, RecoverableWorker, ImmediateStartup> for RecoveryWorkshop {
    type WorkerRejection = WorkerRejection;
    type SourceRejection = WorkshopClosed;
}

impl WorkerPreparationSource<WorkerRole, RecoverableWorker, ImmediateStartup> for RecoveryWorkshop {
    async fn prepare_first(
        &mut self,
        role: &WorkerRole,
    ) -> WorkerPreparationStart<RecoverableWorker, ImmediateStartup, WorkerRejection, WorkshopClosed>
    {
        assert_eq!(*role, WorkerRole::Primary);
        let Some(worker) = self.workers.pop_front() else {
            return WorkerPreparationStart::WorkerRejected(WorkerRejection::Exhausted);
        };
        match self.admission.acquire().await {
            Ok(permit) => {
                drop(permit);
                WorkerPreparationStart::Submitted(WorkerSubmission::immediate(worker))
            }
            Err(_) => WorkerPreparationStart::SourceRejected(WorkshopClosed { worker }),
        }
    }

    async fn prepare_next(
        &mut self,
        role: &WorkerRole,
    ) -> Result<WorkerSubmission<RecoverableWorker, ImmediateStartup>, WorkerRejection> {
        assert_eq!(*role, WorkerRole::Primary);
        let permit = self
            .admission
            .acquire()
            .await
            .map_err(|_closed| WorkerRejection::SourceClosed)?;
        let worker = self.workers.pop_front().ok_or(WorkerRejection::Exhausted)?;
        drop(permit);
        Ok(WorkerSubmission::immediate(worker))
    }
}

type Pool = FifoPool<
    WorkerRole,
    RecoverableWorker,
    ImmediateStartup,
    RecoveryWorkshop,
    Infallible,
    u8,
    u16,
    ExactReplies,
    RetryOnInterruption,
>;

type Outcomes = MessageProtocol<MailAddr, FifoOutcome<WorkerRole, u8, u16>>;

#[tokio::test(flavor = "current_thread")]
async fn closed_replacement_source_stops_the_pool_after_its_original_worker_completes() {
    let retained = Arc::new(());
    let admission = Arc::new(Semaphore::new(1));
    admission.close();
    let mut initial = Some(RecoverableWorker {
        retained: Arc::clone(&retained),
        availability: WorkerAvailability::RetireAfterAssignment,
    });
    let pool: Pool = queue::new(
        move |_: &WorkerRole| {
            WorkerSubmission::immediate(initial.take().expect("one original worker"))
        },
        OrderedRoles::new(WorkerRole::Primary, []).expect("one real role"),
        queue::Config {
            startup: StartupLimit::new(1).expect("one active worker"),
            recovery: PoolRecovery::permanent(
                RecoveryWorkshop {
                    admission: Arc::clone(&admission),
                    workers: VecDeque::from([RecoverableWorker {
                        retained: Arc::clone(&retained),
                        availability: WorkerAvailability::RemainAvailable,
                    }]),
                },
                RecoveryPolicy {
                    limit: RestartLimit::new(1, Duration::from_secs(30)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::StopPool,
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
    .unwrap_or_else(|_| panic!("initial worker definition prepared"));
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let root = app.launch(pool).await.expect("the pool launches");
    let mut caller = app.external::<Outcomes>().expect("real customer");
    caller
        .send(
            &root.established_recipient(),
            FifoCommand::submit(
                SubmissionId::new(41),
                8,
                caller.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("job admitted");
    let admitted = within(caller.receive())
        .await
        .expect("exact admission outcome")
        .message;
    let (submission, job) = admitted.into_accepted().unwrap_or_else(|original| {
        drop(original);
        panic!("first outcome is original job admission");
    });
    assert_eq!(submission, SubmissionId::new(41));
    let completed = within(caller.receive())
        .await
        .expect("exact completion outcome")
        .message;
    assert_eq!(completed.role(), Some(&WorkerRole::Primary));
    let (completed_job, result) = completed.into_completed().unwrap_or_else(|original| {
        drop(original);
        panic!("second outcome completes the original job");
    });
    assert_eq!(completed_job, job);
    assert_eq!(result, 8);
    // The closed source refuses the replacement; the configured reaction
    // stops the pool without any request from this caller.
    let termination = within(root.termination()).await;
    assert_eq!(termination, Ok(Exit::Normal));
    let report = retired(app).await;
    let [pool] = report.actors() else {
        panic!("the launched pool is the only reported actor");
    };
    assert_eq!(pool.address(), root.address());
    assert_eq!(
        pool.retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        pool.retirement().failures(),
        ActorFailureAssessment::NoFailuresFound,
        "a refused replacement follows the configured normal pool shutdown"
    );
    assert_eq!(
        Arc::strong_count(&retained),
        1,
        "the original worker and the refused replacement are both released"
    );
}
