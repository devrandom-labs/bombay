//! Independent interpreter owners must not unwind through one another.
mod application_support;
use application_support::{retired_clean, within};
use bombay::actors::ActorExt;
use bombay::behavior::{
    ActionItem, Actions, BehaviorActed, InterpretItem, InterpreterRequests, Never,
};
use bombay::{
    ActorFailureAssessment, App, InterpreterFactory, LaunchError, LaunchPhase, RetirementAssessment,
};
use core::future::Future;
use std::env;
use std::panic::resume_unwind;
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Mutex, PoisonError, mpsc};

#[path = "application_services/requests.rs"]
mod requests;
use requests::{FileAccess, OpenFile, Services};

impl bombay::ExternalRequest for OpenFile {
    type Interpreter = Files;
}

/// Which independent interpreter owner ran its destructor.
#[derive(Debug, PartialEq, Eq)]
enum Owner {
    Service,
    Constructor,
}

struct Config {
    cause: Option<Box<[u8; 2]>>,
    service_cause: Mutex<Option<Box<[u8; 2]>>>,
    dropped: mpsc::SyncSender<Owner>,
}

impl InterpreterFactory for Config {
    type Interpreter = Files;
    fn create(&self) -> Files {
        let cause = self
            .service_cause
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        Files {
            cause,
            service: Services,
            dropped: self.dropped.clone(),
        }
    }
}

impl Drop for Config {
    fn drop(&mut self) {
        drop(self.dropped.try_send(Owner::Constructor));
        if let Some(cause) = self.cause.take() {
            resume_unwind(cause);
        }
    }
}

struct Files {
    cause: Option<Box<[u8; 2]>>,
    service: Services,
    dropped: mpsc::SyncSender<Owner>,
}

impl<Event, Path> InterpretItem<OpenFile, Event, Path> for Files {
    fn interpret_item<'a>(
        &'a mut self,
        input: <OpenFile as ActionItem>::Input<'a>,
        received: &'a mut Option<<OpenFile as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        OpenFile: 'a,
    {
        <Services as InterpretItem<OpenFile, Event, Path>>::interpret_item(
            &mut self.service,
            input,
            received,
        )
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        drop(self.dropped.try_send(Owner::Service));
        if let Some(cause) = self.cause.take() {
            resume_unwind(cause);
        }
    }
}

struct Document {
    file: Option<OpenFile>,
}

#[bombay::actor(message = Never, sends = { files: InterpreterRequests<OpenFile> })]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the actor contract returns typed Actions through its success or error carrier"
)]
impl Document {
    fn init(&mut self) -> BehaviorActed<Self> {
        let file = self.file.take().expect("the original real file request");
        Ok(Actions::stop().with_send(file))
    }
}

#[test]
fn independent_service_and_constructor_destructors_preserve_both_causes() {
    let executable = env::current_exe().expect("the actual native test executable");
    let child = Command::new(executable)
        .args([
            "--exact",
            "service_and_constructor_retirement_child",
            "--ignored",
            "--nocapture",
        ])
        .env("RUST_BACKTRACE", "0")
        .output()
        .expect("the isolated native retirement witness starts");
    assert!(
        child.status.success(),
        "independent retirement owners must not abort or lose causes: status={}\nstdout={}\nstderr={}",
        child.status,
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
    );
    let stdout = String::from_utf8(child.stdout).expect("native test output is UTF-8");
    assert_eq!(
        stdout
            .lines()
            .filter(|line| *line == "test service_and_constructor_retirement_child ... ok")
            .count(),
        1,
        "the named ignored child must actually execute exactly once: {stdout}"
    );
    assert!(
        stdout.contains("test result: ok. 1 passed; 0 failed; 0 ignored;"),
        "a successful process with zero selected tests is not evidence: {stdout}"
    );
}

/// What one launch observed after both independent owners were retired.
#[derive(Debug, PartialEq, Eq)]
struct Retired {
    dropped: Vec<Owner>,
    failures: ActorFailureAssessment,
}

/// Whether an owner's destructor unwinds with its own cause.
#[derive(Clone, Copy)]
enum Destructor {
    Quiet,
    Unwinding,
}

impl Destructor {
    fn cause(self, cause: [u8; 2]) -> Option<Box<[u8; 2]>> {
        match self {
            Self::Quiet => None,
            Self::Unwinding => Some(Box::new(cause)),
        }
    }
}

async fn retired_owners(service: Destructor, constructor: Destructor) -> Retired {
    let (dropped, drops) = mpsc::sync_channel(2);
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let document = Document {
        file: Some(OpenFile {
            path: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml"),
            access: FileAccess::Ready,
        }),
    };
    let launched = within(
        app.launch(document.stop_on_shutdown().with_interpreter(Config {
            cause: constructor.cause([67, 71]),
            service_cause: Mutex::new(service.cause([73, 79])),
            dropped,
        })),
    )
    .await;
    let Err(LaunchError::Actor { phase, retirement }) = launched else {
        panic!("an actor stopped during initialization cannot publish readiness");
    };
    assert_eq!(phase, LaunchPhase::Unpublished);
    assert_eq!(retirement.retirement(), RetirementAssessment::Established);
    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 0);
    Retired {
        dropped: drops.try_iter().collect(),
        failures: retirement.failures(),
    }
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "invoked by the parent so a double-panic defect cannot abort the test harness"]
async fn service_and_constructor_retirement_child() {
    let both_owners = || vec![Owner::Service, Owner::Constructor];
    assert_eq!(
        retired_owners(Destructor::Quiet, Destructor::Quiet).await,
        Retired {
            dropped: both_owners(),
            failures: ActorFailureAssessment::NoFailuresFound,
        },
        "quiet destructors leave the successful file open as the only evidence"
    );
    assert_eq!(
        retired_owners(Destructor::Unwinding, Destructor::Quiet).await,
        Retired {
            dropped: both_owners(),
            failures: ActorFailureAssessment::FailuresFound,
        },
        "the service destructor's unwind alone is reported"
    );
    assert_eq!(
        retired_owners(Destructor::Quiet, Destructor::Unwinding).await,
        Retired {
            dropped: both_owners(),
            failures: ActorFailureAssessment::FailuresFound,
        },
        "the constructor destructor's unwind alone is reported"
    );
    assert_eq!(
        retired_owners(Destructor::Unwinding, Destructor::Unwinding).await,
        Retired {
            dropped: both_owners(),
            failures: ActorFailureAssessment::FailuresFound,
        },
        "the service unwind does not skip the constructor's destructor"
    );
}
