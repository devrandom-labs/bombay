mod application_support;
use application_support::{retired_clean, within};
use bombay::actors::ActorExt;
use bombay::behavior::{
    Actions, BehaviorActed, CreateChild, CreationKind, CreationSequence, Creations, Never, NoSends,
    Step, Stopped,
};
use bombay::prelude::StopOnShutdown;
use bombay::{
    ActorFailureAssessment, App, LaunchError, LaunchPhase, MailAddr, RetirementAssessment,
};
use std::sync::{Arc, mpsc};

struct Worker {
    payload: Box<[u8]>,
    born: mpsc::SyncSender<usize>,
    #[expect(
        dead_code,
        reason = "held only so the test can count the worker states still alive"
    )]
    retained: Arc<()>,
}

#[bombay::actor(message = Never)]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the pure owning Behavior contract returns typed Actions"
)]
impl Worker {
    fn init(&mut self) -> BehaviorActed<Self> {
        self.born
            .try_send(self.payload.as_ptr().addr())
            .expect("the test awaits each born worker");
        Ok(Actions::cont())
    }
}

type ManagedWorker = StopOnShutdown<Worker>;

struct Creator {
    children: Option<Creations<CreateChild<MailAddr, ManagedWorker>>>,
}

#[derive(Debug)]
enum CreatorError {
    ChildrenAlreadyTransferred,
}

#[bombay::actor(
    message = Never,
    error = CreatorError,
    births = { worker: ManagedWorker },
    creation_settlements = retain_for_retirement,
)]
impl Creator {
    fn init(&mut self) -> BehaviorActed<Self> {
        let children = self
            .children
            .take()
            .ok_or(CreatorError::ChildrenAlreadyTransferred)?;
        Ok(Actions::new(NoSends, children, Step::Stop(Stopped)))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn recorded_creation_correlation_rejects_the_original_child_and_keeps_later_births() {
    let mut sequence = CreationSequence::new();
    let first_id = sequence.issue().expect("two fresh requests fit");
    let second_id = sequence.issue().expect("later fresh request fits");
    for rejected_kind in [CreationKind::Birth, CreationKind::replacement(first_id)] {
        let (born, births) = mpsc::sync_channel(4);
        let retained = Arc::new(());
        let worker = |payload: [u8; 2]| {
            let payload: Box<[u8]> = Box::from(payload);
            let allocation = payload.as_ptr().addr();
            let worker = Worker {
                payload,
                born: born.clone(),
                retained: Arc::clone(&retained),
            }
            .stop_on_shutdown();
            (worker, allocation)
        };
        let (first, first_allocation) = worker([2, 5]);
        let (second, second_allocation) = worker([11, 19]);
        let (rejected, _) = worker([23, 29]);
        let (replay, _) = worker([31, 37]);
        let children = Creations::one(CreateChild::birth(first_id, first))
            .and(match rejected_kind {
                CreationKind::Birth => CreateChild::birth(first_id, rejected),
                CreationKind::Replacement { previous } => {
                    CreateChild::replacement(first_id, previous, rejected)
                }
            })
            .and(CreateChild::birth(first_id, replay))
            .and(CreateChild::birth(second_id, second));
        let app = App::begin().open().await.expect("the application starts");
        let mut app = app.ready().await.expect("the application starts");
        let launched = within(
            app.launch(
                Creator {
                    children: Some(children),
                }
                .stop_on_shutdown(),
            ),
        )
        .await;
        let Err(LaunchError::Actor { phase, retirement }) = launched else {
            panic!("a creator that stops at initialization never publishes readiness");
        };
        assert_eq!(phase, LaunchPhase::Unpublished);
        assert_eq!(retirement.retirement(), RetirementAssessment::Established);
        assert_eq!(
            retirement.failures(),
            ActorFailureAssessment::FailuresFound,
            "the rejected duplicate correlations fail the creator's initialization effects"
        );
        assert_eq!(
            births.try_iter().collect::<Vec<_>>(),
            [first_allocation, second_allocation],
            "only the first and the independent later request are born"
        );
        assert_eq!(
            Arc::strong_count(&retained),
            1,
            "born and rejected workers are all released before the report"
        );
        let report = retired_clean(app).await;
        assert_eq!(report.actors().len(), 0);
    }
}
