//! Native absence and a supplied unit interpreter are distinct capabilities.
mod application_support;
use application_support::{retired_clean, within};
use bombay::actors::ActorExt;
use bombay::behavior::{
    ActionItem, Actions, BehaviorActed, InterpretItem, InterpreterRequests, Never,
};
use bombay::{ActorFailureAssessment, App, LaunchError, LaunchPhase, RetirementAssessment};
use core::future::Future;
use std::path::PathBuf;

#[path = "application_services/requests.rs"]
mod requests;
use requests::{FileAccess, OpenFile, Services};

impl bombay::ExternalRequest for OpenFile {
    type Interpreter = ();
}

impl<Event, Path> InterpretItem<OpenFile, Event, Path> for () {
    #[expect(
        clippy::manual_async_fn,
        reason = "the receiving loan captures no event or route lifetime"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <OpenFile as ActionItem>::Input<'a>,
        received: &'a mut Option<<OpenFile as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        OpenFile: 'a,
    {
        async move {
            let mut files = Services;
            <Services as InterpretItem<OpenFile, Event, Path>>::interpret_item(
                &mut files, input, received,
            )
            .await;
        }
    }
}

struct Document {
    files: Vec<OpenFile>,
}

#[bombay::actor(message = Never, sends = { files: InterpreterRequests<OpenFile> })]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the actor returns its complete typed Actions through the standard error carrier"
)]
impl Document {
    fn init(&mut self) -> BehaviorActed<Self> {
        let mut actions = Actions::stop();
        for file in self.files.drain(..) {
            actions = actions.with_send(file);
        }
        Ok(actions)
    }
}

/// Launch a document that opens `paths` on the supplied unit interpreter and
/// stops; return the failures its joined retirement found.
async fn opened_by_the_unit_interpreter(paths: Vec<PathBuf>) -> ActorFailureAssessment {
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let document = Document {
        files: paths
            .into_iter()
            .map(|path| OpenFile {
                path,
                access: FileAccess::Ready,
            })
            .collect(),
    };
    let launched = within(app.launch(document.stop_on_shutdown().with_interpreter(|| ()))).await;
    let Err(LaunchError::Actor { phase, retirement }) = launched else {
        panic!("a document that stops at initialization never publishes readiness");
    };
    assert_eq!(phase, LaunchPhase::Unpublished);
    assert_eq!(retirement.retirement(), RetirementAssessment::Established);
    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 0);
    retirement.failures()
}

#[tokio::test(flavor = "current_thread")]
async fn explicit_unit_interpreter_performs_real_io_and_reports_the_rejected_open() {
    let existing = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
    let missing = existing.join("missing");
    assert_eq!(
        opened_by_the_unit_interpreter(vec![existing.clone()]).await,
        ActorFailureAssessment::NoFailuresFound,
        "the supplied unit interpreter opens the actual file"
    );
    assert_eq!(
        opened_by_the_unit_interpreter(vec![existing, missing]).await,
        ActorFailureAssessment::FailuresFound,
        "the operating system's refusal of the second open is the only difference"
    );
}

#[test]
#[cfg_attr(
    feature = "durable",
    ignore = "these snapshots are recorded for the workspace features; durable adds crates that change the paths and impl lists rustc prints (#779)"
)]
fn native_interpreter_rejects_absence_and_wrong_owner() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/compile/fail/interpreter_missing.rs");
    cases.compile_fail("tests/compile/fail/interpreter_owner.rs");
}
