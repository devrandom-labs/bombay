//! Native file and environment services run beside the actor on one supplied interpreter.
mod application_support;
use application_support::{retired, within};
use bombay::actors::ActorExt;
use bombay::behavior::{
    ActionItem, Actions, BehaviorActed, InterpretItem, InterpreterRequests, ItemSettlement,
    MessageProtocol, Never,
};
use bombay::prelude::{Crash, Exit};
use bombay::{
    ActorFailureAssessment, App, InterpreterFactory, MailAddr, RetirementAssessment, ShutdownReport,
};
use core::future::Future;
use core::pin::pin;
use core::time::Duration;
use std::env::VarError;
use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, mpsc};
use tokio::sync::{Notify, oneshot};

#[path = "application_services/background.rs"]
mod background;
#[path = "application_services/requests.rs"]
mod requests;

use requests::{FileAccess, OpenFile, ReadEnvironment, Services};

impl bombay::ExternalRequest for OpenFile {
    type Interpreter = Recorded;
}

impl bombay::ExternalRequest for ReadEnvironment {
    type Interpreter = Recorded;
}

/// One original service result, witnessed where the interpreter settles it.
/// Paths and names are the addresses of the original request allocations.
#[derive(Debug, PartialEq, Eq)]
enum Settled {
    Opened { path: usize, contents: String },
    OpenRefused { path: usize, reason: io::ErrorKind },
    Read { name: usize, value: String },
    ReadRefused { name: usize, reason: VarError },
}

/// The real services, reporting each settlement they hand back to the actor.
struct Recorded {
    services: Services,
    settled: mpsc::SyncSender<Settled>,
}

struct Recording(mpsc::SyncSender<Settled>);

impl InterpreterFactory for Recording {
    type Interpreter = Recorded;

    fn create(&self) -> Recorded {
        Recorded {
            services: Services,
            settled: self.0.clone(),
        }
    }
}

fn allocation(path: &Path) -> usize {
    path.as_os_str().as_encoded_bytes().as_ptr().addr()
}

fn contents(mut file: &File) -> String {
    let mut contents = String::new();
    file.read_to_string(&mut contents)
        .expect("the acquired file is usable");
    contents
}

impl<Event, Route> InterpretItem<OpenFile, Event, Route> for Recorded {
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
            if received.is_some() {
                return;
            }
            let Some(requested) = input.as_ref().map(|request| allocation(&request.path)) else {
                return;
            };
            <Services as InterpretItem<OpenFile, Event, Route>>::interpret_item(
                &mut self.services,
                &mut *input,
                &mut *received,
            )
            .await;
            let settled = match received.as_ref() {
                Some(ItemSettlement::Accepted(file)) => Settled::Opened {
                    path: requested,
                    contents: contents(file),
                },
                Some(ItemSettlement::Rejected { item, reason }) => Settled::OpenRefused {
                    path: allocation(&item.path),
                    reason: reason.kind(),
                },
                Some(ItemSettlement::Blocked { .. } | ItemSettlement::Corrupt { .. }) | None => {
                    return;
                }
            };
            self.settled
                .try_send(settled)
                .expect("the journey reads every settlement");
        }
    }
}

impl<Event, Route> InterpretItem<ReadEnvironment, Event, Route> for Recorded {
    #[expect(
        clippy::manual_async_fn,
        reason = "the receiving loan captures no event or route lifetime"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <ReadEnvironment as ActionItem>::Input<'a>,
        received: &'a mut Option<<ReadEnvironment as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        ReadEnvironment: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(requested) = input.as_ref().map(|request| request.name.as_ptr().addr()) else {
                return;
            };
            <Services as InterpretItem<ReadEnvironment, Event, Route>>::interpret_item(
                &mut self.services,
                &mut *input,
                &mut *received,
            )
            .await;
            let settled = match received.as_ref() {
                Some(ItemSettlement::Accepted(value)) => Settled::Read {
                    name: requested,
                    value: value.clone(),
                },
                Some(ItemSettlement::Rejected { item, reason }) => Settled::ReadRefused {
                    name: item.name.as_ptr().addr(),
                    reason: reason.clone(),
                },
                Some(ItemSettlement::Blocked { .. } | ItemSettlement::Corrupt { .. }) | None => {
                    return;
                }
            };
            self.settled
                .try_send(settled)
                .expect("the journey reads every settlement");
        }
    }
}

/// The requests a retired behavior never emitted, by original allocation.
#[derive(Debug, PartialEq, Eq)]
struct Unemitted {
    files: Vec<usize>,
    settings: Vec<usize>,
}

struct Documents {
    files: Vec<OpenFile>,
    settings: Vec<ReadEnvironment>,
    retired_with: mpsc::SyncSender<Unemitted>,
}

impl Drop for Documents {
    fn drop(&mut self) {
        drop(
            self.retired_with.try_send(Unemitted {
                files: self
                    .files
                    .iter()
                    .map(|file| allocation(&file.path))
                    .collect(),
                settings: self
                    .settings
                    .iter()
                    .map(|setting| setting.name.as_ptr().addr())
                    .collect(),
            }),
        );
    }
}

struct DocumentRequest {
    files: Vec<OpenFile>,
    settings: Vec<ReadEnvironment>,
}

#[bombay::actor(sends = {
    files: InterpreterRequests<OpenFile>,
    settings: InterpreterRequests<ReadEnvironment>,
})]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the actor contract returns typed Actions through its success or error carrier"
)]
impl Documents {
    fn init(&mut self) -> BehaviorActed<Self> {
        let mut actions = Actions::cont();
        for request in self.files.drain(..self.files.len().min(1)) {
            actions = actions.send_files(request);
        }
        for request in self.settings.drain(..self.settings.len().min(1)) {
            actions = actions.send_settings(request);
        }
        Ok(actions)
    }

    fn receive(&mut self, _: MailAddr, request: DocumentRequest) -> BehaviorActed<Self> {
        let mut actions = Actions::cont();
        for file in request.files {
            actions = actions.send_files(file);
        }
        for setting in request.settings {
            actions = actions.send_settings(setting);
        }
        Ok(actions)
    }
}

/// The joined assessments of the only launched actor.
#[derive(Debug, PartialEq, Eq)]
struct Assessed {
    retirement: RetirementAssessment,
    failures: ActorFailureAssessment,
}

fn only_actor(report: &ShutdownReport, root: MailAddr) -> Assessed {
    let [actor] = report.actors() else {
        panic!("the launched documents actor is the only reported actor");
    };
    assert_eq!(actor.address(), root);
    Assessed {
        retirement: actor.retirement().retirement(),
        failures: actor.retirement().failures(),
    }
}

fn manifest() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml")
}

fn ready(path: PathBuf) -> OpenFile {
    OpenFile {
        path,
        access: FileAccess::Ready,
    }
}

#[tokio::test(flavor = "current_thread")]
async fn file_and_environment_services_compose_beside_native_timers() {
    let opened_path = manifest();
    let opened = allocation(&opened_path);
    let rejected_path = manifest().join("missing");
    let rejected = allocation(&rejected_path);
    let read_name = String::from("CARGO_MANIFEST_DIR");
    let read = read_name.as_ptr().addr();
    let rejected_name = String::from("=");
    let refused = rejected_name.as_ptr().addr();
    let (settled, settlements) = mpsc::sync_channel(4);
    let (retired_with, unemitted) = mpsc::sync_channel(1);
    let documents = Documents {
        files: vec![ready(opened_path), ready(rejected_path)],
        settings: vec![
            ReadEnvironment { name: read_name },
            ReadEnvironment {
                name: rejected_name,
            },
        ],
        retired_with,
    };
    let root = documents
        .with_one_shot(Duration::ZERO, |documents| {
            let mut actions = Actions::stop();
            for request in documents.files.drain(..) {
                actions = actions.with_send(request);
            }
            for request in documents.settings.drain(..) {
                actions = actions.with_send(request);
            }
            actions
        })
        .stop_on_shutdown();
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let root = within(app.launch(root.with_interpreter(Recording(settled))))
        .await
        .expect("both initialization lanes finish before the real timer");
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    let report = retired(app).await;
    assert_eq!(
        only_actor(&report, root.address()),
        Assessed {
            retirement: RetirementAssessment::Established,
            failures: ActorFailureAssessment::FailuresFound,
        },
        "the stopping turn's refused open and refused read are reported"
    );
    assert_eq!(
        settlements.try_iter().collect::<Vec<_>>(),
        [
            Settled::Opened {
                path: opened,
                contents: String::from(include_str!("../Cargo.toml")),
            },
            Settled::Read {
                name: read,
                value: String::from(env!("CARGO_MANIFEST_DIR")),
            },
            Settled::OpenRefused {
                path: rejected,
                reason: io::ErrorKind::NotADirectory,
            },
            Settled::ReadRefused {
                name: refused,
                reason: VarError::NotPresent,
            },
        ],
        "file rejection cannot suppress the independent environment lane"
    );
    assert_eq!(
        unemitted.try_iter().collect::<Vec<_>>(),
        [Unemitted {
            files: vec![],
            settings: vec![],
        }]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn native_interpreter_panic_settles_only_the_acquired_file_and_attempts_neither_suffix() {
    let acquired_path = manifest();
    let acquired = allocation(&acquired_path);
    let entered = Arc::new(Notify::new());
    let (release, permission) = oneshot::channel();
    let request = DocumentRequest {
        files: vec![
            ready(acquired_path),
            OpenFile {
                path: manifest(),
                access: FileAccess::Panicking {
                    entered: Arc::clone(&entered),
                    cause: permission,
                },
            },
            ready(manifest()),
        ],
        settings: vec![ReadEnvironment {
            name: String::from("CARGO_MANIFEST_DIR"),
        }],
    };
    let (settled, settlements) = mpsc::sync_channel(4);
    let (retired_with, unemitted) = mpsc::sync_channel(1);
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let documents = Documents {
        files: vec![],
        settings: vec![],
        retired_with,
    };
    let root = within(
        app.launch(
            documents
                .stop_on_shutdown()
                .with_interpreter(Recording(settled)),
        ),
    )
    .await
    .expect("the documents actor launches");
    let sender = app
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("the sending actor");
    sender
        .try_send(&root.established_recipient(), request)
        .unwrap_or_else(|_| panic!("the exact concrete command is admitted"));
    within(entered.notified()).await;
    release
        .send(Box::new([59, 61]))
        .expect("the original pending provider receives the actual cause");
    assert_eq!(within(root.termination()).await, Err(Crash::Panicked));
    let report = retired(app).await;
    assert_eq!(
        only_actor(&report, root.address()),
        Assessed {
            retirement: RetirementAssessment::Established,
            failures: ActorFailureAssessment::FailuresFound,
        }
    );
    assert_eq!(
        settlements.try_iter().collect::<Vec<_>>(),
        [Settled::Opened {
            path: acquired,
            contents: String::from(include_str!("../Cargo.toml")),
        }],
        "the panicking request, the later file and the later lane never settle"
    );
    assert_eq!(
        unemitted.try_iter().collect::<Vec<_>>(),
        [Unemitted {
            files: vec![],
            settings: vec![],
        }]
    );
    assert_eq!(
        Arc::strong_count(&entered),
        1,
        "retirement releases the pending request with its provider state"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_waits_for_the_inflight_effect_and_settles_its_complete_batch() {
    let first_path = manifest();
    let first = allocation(&first_path);
    let waiting_path = manifest();
    let waiting = allocation(&waiting_path);
    let last_path = manifest();
    let last = allocation(&last_path);
    let name = String::from("CARGO_MANIFEST_DIR");
    let read = name.as_ptr().addr();
    let entered = Arc::new(Notify::new());
    let (release, permission) = oneshot::channel();
    let request = DocumentRequest {
        files: vec![
            ready(first_path),
            OpenFile {
                path: waiting_path,
                access: FileAccess::Waiting {
                    entered: Arc::clone(&entered),
                    permission,
                },
            },
            ready(last_path),
        ],
        settings: vec![ReadEnvironment { name }],
    };
    let (settled, settlements) = mpsc::sync_channel(4);
    let (retired_with, unemitted) = mpsc::sync_channel(1);
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let documents = Documents {
        files: vec![],
        settings: vec![],
        retired_with,
    };
    let root = within(
        app.launch(
            documents
                .stop_on_shutdown()
                .with_interpreter(Recording(settled)),
        ),
    )
    .await
    .expect("the documents actor launches");
    let sender = app
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("the sending actor");
    sender
        .try_send(&root.established_recipient(), request)
        .unwrap_or_else(|_| panic!("the original batch is admitted"));
    within(entered.notified()).await;
    let opened = |path| Settled::Opened {
        path,
        contents: String::from(include_str!("../Cargo.toml")),
    };
    let mut shutdown = pin!(app.shutdown_with_report());
    let premature = tokio::time::timeout(Duration::from_millis(100), &mut shutdown).await;
    assert!(
        premature.is_err(),
        "shutdown cannot preempt the in-flight effect"
    );
    assert!(
        !release.is_closed(),
        "the pending original provider remains owned"
    );
    assert_eq!(settlements.try_iter().collect::<Vec<_>>(), [opened(first)]);
    release
        .send(())
        .expect("the accepted effect receives its original permission");
    let Ok(report) = within(shutdown).await else {
        panic!("shutdown joins after the in-flight batch settles");
    };
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    assert_eq!(
        only_actor(&report, root.address()),
        Assessed {
            retirement: RetirementAssessment::Established,
            failures: ActorFailureAssessment::NoFailuresFound,
        }
    );
    assert_eq!(
        settlements.try_iter().collect::<Vec<_>>(),
        [
            opened(waiting),
            opened(last),
            Settled::Read {
                name: read,
                value: String::from(env!("CARGO_MANIFEST_DIR")),
            },
        ],
        "each original effect of the admitted batch completes before shutdown is observed"
    );
    assert_eq!(
        unemitted.try_iter().collect::<Vec<_>>(),
        [Unemitted {
            files: vec![],
            settings: vec![],
        }]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn timer_outside_shutdown_keeps_io_receipts_and_unemitted_requests() {
    let opened_path = manifest();
    let opened = allocation(&opened_path);
    let kept_path = manifest().join("missing");
    let kept_file = allocation(&kept_path);
    let read_name = String::from("CARGO_MANIFEST_DIR");
    let read = read_name.as_ptr().addr();
    let kept_name = String::from("=");
    let kept_setting = kept_name.as_ptr().addr();
    let (settled, settlements) = mpsc::sync_channel(4);
    let (retired_with, unemitted) = mpsc::sync_channel(1);
    let documents = Documents {
        files: vec![ready(opened_path), ready(kept_path)],
        settings: vec![
            ReadEnvironment { name: read_name },
            ReadEnvironment { name: kept_name },
        ],
        retired_with,
    };
    let root = documents
        .stop_on_shutdown()
        .with_one_shot(Duration::ZERO, |_| Actions::stop());
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let root = within(app.launch(root.with_interpreter(Recording(settled))))
        .await
        .expect("both initialization lanes finish before the real timer");
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    let report = retired(app).await;
    assert_eq!(
        only_actor(&report, root.address()),
        Assessed {
            retirement: RetirementAssessment::Established,
            failures: ActorFailureAssessment::NoFailuresFound,
        }
    );
    assert_eq!(
        settlements.try_iter().collect::<Vec<_>>(),
        [
            Settled::Opened {
                path: opened,
                contents: String::from(include_str!("../Cargo.toml")),
            },
            Settled::Read {
                name: read,
                value: String::from(env!("CARGO_MANIFEST_DIR")),
            },
        ]
    );
    assert_eq!(
        unemitted.try_iter().collect::<Vec<_>>(),
        [Unemitted {
            files: vec![kept_file],
            settings: vec![kept_setting],
        }],
        "the stopping timer leaves the later requests with the behavior, unemitted"
    );
}
