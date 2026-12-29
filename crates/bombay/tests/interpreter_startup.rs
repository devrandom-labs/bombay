//! Guarded service construction runs after pure initialization and before any effect.
mod application_support;
use application_support::{retired_clean, within};
use bombay::actors::ActorExt;
use bombay::behavior::{
    Actions, BehaviorActed, EstablishedDelivery, EstablishedRecipient, InterpreterRequests,
    MessageProtocol, Never,
};
use bombay::{
    ActorFailureAssessment, App, ExternalActor, LaunchError, LaunchPhase, MailAddr,
    RetirementAssessment, RunningApp,
};
use core::future::Future;
use core::task::{Context, Poll, Waker};
use std::mem;
use std::panic::resume_unwind;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

#[path = "application_services/requests.rs"]
mod requests;
use requests::{FileAccess, OpenFile, Services};

impl bombay::ExternalRequest for OpenFile {
    type Interpreter = Services;
}

type DocumentReady = MessageProtocol<MailAddr, u8>;

fn file_request() -> OpenFile {
    OpenFile {
        path: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml"),
        access: FileAccess::Ready,
    }
}

struct Notice {
    original: Box<[u8]>,
    file: Option<OpenFile>,
    ready: EstablishedRecipient<DocumentReady>,
    startup: NoticeStartup,
}

enum NoticeStartup {
    Ready,
    Rejected(NoticeError),
    Panicking(Box<[u8; 2]>),
}

#[derive(Debug, PartialEq)]
enum NoticeError {
    Restricted(Box<[u8]>),
}

#[bombay::actor(
    message = Never,
    error = NoticeError,
    sends = {
        files: InterpreterRequests<OpenFile>,
        ready: Vec<EstablishedDelivery<DocumentReady>>,
    },
)]
impl Notice {
    fn init(&mut self) -> BehaviorActed<Self> {
        match mem::replace(&mut self.startup, NoticeStartup::Ready) {
            NoticeStartup::Ready => {}
            NoticeStartup::Rejected(error) => return Err(error),
            NoticeStartup::Panicking(cause) => resume_unwind(cause),
        }
        let file = self.file.take().expect("the original notice file request");
        Ok(Actions::cont()
            .send_files(file)
            .send_ready(EstablishedDelivery::new(
                self.ready.clone(),
                self.original[0],
            )))
    }
}

fn notice(
    original: [u8; 2],
    ready: &ExternalActor<DocumentReady>,
    startup: NoticeStartup,
) -> Notice {
    Notice {
        original: Box::from(original),
        file: Some(file_request()),
        ready: ready.recipient(),
        startup,
    }
}

async fn started() -> (RunningApp, ExternalActor<DocumentReady>) {
    let app = App::begin().open().await.expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let replies = app
        .external::<DocumentReady>()
        .expect("the reply endpoint is established");
    (app, replies)
}

/// The launch failed in `phase`; return the runtime's joined assessment.
fn failed_launch<Started>(
    launched: &Result<Started, LaunchError>,
    phase: LaunchPhase,
) -> ActorFailureAssessment {
    let Err(LaunchError::Actor {
        phase: failed,
        retirement,
    }) = launched
    else {
        panic!("the actor must fail to start");
    };
    assert_eq!(*failed, phase);
    assert_eq!(retirement.retirement(), RetirementAssessment::Established);
    retirement.failures()
}

fn assert_no_ready(replies: &mut ExternalActor<DocumentReady>) {
    let mut receive = pin!(replies.receive());
    let pending = receive
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()));
    assert!(
        matches!(pending, Poll::Pending),
        "a failed startup commits no initialization effect"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn constructor_unwind_fails_the_launch_before_any_effect_and_a_fresh_launch_recovers() {
    let (mut app, mut replies) = started().await;
    let attempts = Arc::new(AtomicUsize::new(0));
    let observed_attempts = Arc::clone(&attempts);
    let constructor_failure = Mutex::new(Some(Box::new([31_u8, 37])));
    let launched = within(
        app.launch(
            notice([17, 19], &replies, NoticeStartup::Ready)
                .stop_on_shutdown()
                .with_interpreter(move || {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    let cause = constructor_failure
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .take();
                    if let Some(cause) = cause {
                        resume_unwind(cause);
                    }
                    Services
                }),
        ),
    )
    .await;
    assert_eq!(
        failed_launch(&launched, LaunchPhase::Unpublished),
        ActorFailureAssessment::FailuresFound
    );
    assert_eq!(observed_attempts.load(Ordering::SeqCst), 1);
    assert_no_ready(&mut replies);

    let recovered = Arc::new(AtomicUsize::new(0));
    let observed_recovered = Arc::clone(&recovered);
    let root = within(
        app.launch(
            notice([17, 19], &replies, NoticeStartup::Ready)
                .stop_on_shutdown()
                .with_interpreter(move || {
                    recovered.fetch_add(1, Ordering::SeqCst);
                    Services
                }),
        ),
    )
    .await
    .expect("a fresh interpreter factory lets the same actor definition start");
    let ready = within(replies.receive())
        .await
        .expect("the recovered actor commits its initialization effects");
    assert_eq!(ready.message, 17);
    assert_eq!(ready.from, root.address());
    assert_eq!(observed_recovered.load(Ordering::SeqCst), 1);
    let report = retired_clean(app).await;
    let [retired] = report.actors() else {
        panic!("only the recovered actor is reported");
    };
    assert_eq!(retired.address(), root.address());
    assert_eq!(observed_attempts.load(Ordering::SeqCst), 1);
    assert_eq!(observed_recovered.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn pure_initialization_refusal_never_constructs_services_even_during_retirement() {
    let (mut app, mut replies) = started().await;
    let attempts = Arc::new(AtomicUsize::new(0));
    let observed_attempts = Arc::clone(&attempts);
    let launched = within(
        app.launch(
            notice(
                [41, 43],
                &replies,
                NoticeStartup::Rejected(NoticeError::Restricted(Box::from([47, 53]))),
            )
            .stop_on_shutdown()
            .with_interpreter(move || {
                attempts.fetch_add(1, Ordering::SeqCst);
                Services
            }),
        ),
    )
    .await;
    assert_eq!(
        failed_launch(&launched, LaunchPhase::InitializationRejected),
        ActorFailureAssessment::FailuresFound
    );
    assert_no_ready(&mut replies);
    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 0);
    assert_eq!(observed_attempts.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn pure_initialization_panic_fails_the_launch_without_constructing_services() {
    let (mut app, mut replies) = started().await;
    let attempts = Arc::new(AtomicUsize::new(0));
    let observed_attempts = Arc::clone(&attempts);
    let launched = within(
        app.launch(
            notice(
                [103, 107],
                &replies,
                NoticeStartup::Panicking(Box::new([109, 113])),
            )
            .stop_on_shutdown()
            .with_interpreter(move || {
                attempts.fetch_add(1, Ordering::SeqCst);
                Services
            }),
        ),
    )
    .await;
    assert_eq!(
        failed_launch(&launched, LaunchPhase::InitializationPanicked),
        ActorFailureAssessment::FailuresFound
    );
    assert_no_ready(&mut replies);
    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 0);
    assert_eq!(observed_attempts.load(Ordering::SeqCst), 0);
}
