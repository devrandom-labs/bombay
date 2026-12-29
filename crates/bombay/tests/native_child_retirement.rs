mod application_support;
use application_support::{retired_clean, within};
use bombay::actors::ActorExt;
use bombay::behavior::{
    Actions, BehaviorActed, CreateChild, CreationSequence, Creations, Never, NoSends, Step, Stopped,
};
use bombay::lifecycle::StopOnShutdown;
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
async fn a_parent_stopping_at_initialization_joins_every_born_child_before_its_report() {
    let first: Box<[u8]> = Box::from([2, 5]);
    let first_allocation = first.as_ptr().addr();
    let second: Box<[u8]> = Box::from([11, 19]);
    let second_allocation = second.as_ptr().addr();
    let (born, births) = mpsc::sync_channel(4);
    let retained = Arc::new(());
    let mut sequence = CreationSequence::new();
    let first_id = sequence.issue().expect("two fresh requests fit");
    let second_id = sequence.issue().expect("two fresh requests fit");
    let children = Creations::one(CreateChild::birth(
        first_id,
        Worker {
            payload: first,
            born: born.clone(),
            retained: Arc::clone(&retained),
        }
        .stop_on_shutdown(),
    ))
    .and(CreateChild::birth(
        second_id,
        Worker {
            payload: second,
            born,
            retained: Arc::clone(&retained),
        }
        .stop_on_shutdown(),
    ));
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
        ActorFailureAssessment::NoFailuresFound
    );
    assert_eq!(
        births.try_iter().collect::<Vec<_>>(),
        [first_allocation, second_allocation],
        "both original workers are born in request order"
    );
    assert_eq!(
        Arc::strong_count(&retained),
        1,
        "the parent joined and released both workers before reporting"
    );
    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 0);
}
