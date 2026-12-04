use bombay::RootRetirement;
use bombay::actors::ActorExt;
use bombay::actors::external::{AsyncRequest, Outcome, Service};
use bombay::behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EstablishedDelivery,
    EstablishedRecipient, EventLayer, InitializationTurn, InterpreterRequests, MessageProtocol,
    Never, NoBirths, NoSends, OwnedItem, SendLayer, Step, User,
};
use bombay::prelude::{Crash, Exit, StopOnShutdown};
use bombay::testing::{CapabilityHost, CapabilitySender, PendingCapability, capability_host};
use bombay::{
    ActorRetirement, ApplicationParts, ApplicationScope, CompletedWork, Completion, ExternalActor,
    InterpreterFactory, MailAddr, MailboxCapacity, RetirementOutcome,
};
use core::time::Duration;
use std::fs;
use std::io;
use std::path::PathBuf;
use tokio::sync::mpsc;
use tokio::task;
use tokio::time::timeout;

#[derive(Debug)]
struct ReadFile {
    correlation: u8,
    path: PathBuf,
}

struct Receipt {
    correlation: u8,
    bytes: Vec<u8>,
}

struct Interrupted;

enum Refusal {
    Unreadable(io::Error),
    Denied(Box<str>),
}

impl OwnedItem for ReadFile {
    type Accepted = Receipt;
    type Rejection = Refusal;
    type Prerequisite = Never;
}

type ReadOutcome = Outcome<ReadFile, Interrupted>;
type ReadTicket = PendingCapability<ReadFile, Interrupted>;
type TestSender = CapabilitySender<ReadFile, Interrupted>;
type Event = EventLayer<ReadOutcome, User<MailAddr, ReadFile>>;

#[derive(Debug, PartialEq, Eq)]
enum Notice {
    Requested(u8),
    Completed(u8),
    Rejected(u8),
    Uncertain(u8),
}

type Notices = MessageProtocol<MailAddr, Notice>;

struct Reader {
    initial: Option<ReadFile>,
    replies: EstablishedRecipient<Notices>,
    outcomes: Vec<ReadOutcome>,
}

impl BehaviorBase for Reader {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for Reader {
    type Protocol = MessageProtocol<MailAddr, ReadFile>;
    type Event = Event;
    type Sends = SendLayer<
        InterpreterRequests<AsyncRequest<ReadFile, Interrupted>>,
        Vec<EstablishedDelivery<Notices>>,
    >;
    type Ph = Never;
    type Birth = NoBirths;
    type Error = Never;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        let read = self.initial.take().expect("one initialization read");
        Ok(Actions::cont().with_send(AsyncRequest::new(read)))
    }

    fn transition(&mut self, _: ActiveTurn, event: Event) -> BehaviorActed<Self> {
        let mut actions = Actions::cont();
        let notice = match event {
            EventLayer::Inner(User { message, .. }) => {
                let correlation = message.correlation;
                actions = actions.with_send(AsyncRequest::new(message));
                Notice::Requested(correlation)
            }
            EventLayer::Owned(outcome) => {
                let notice = match &outcome {
                    Outcome::Completed(receipt) => Notice::Completed(receipt.correlation),
                    Outcome::Rejected { operation, .. } => Notice::Rejected(operation.correlation),
                    Outcome::Uncertain { operation, .. } => {
                        Notice::Uncertain(operation.correlation)
                    }
                };
                self.outcomes.push(outcome);
                notice
            }
        };
        Ok(actions.with_send(EstablishedDelivery::new(self.replies.clone(), notice)))
    }
}

struct FileService;

impl Service<ReadFile, Interrupted> for FileService {
    type Runner = ();

    fn prepare(&mut self) -> Self::Runner {}

    async fn run((): Self::Runner, operation: ReadFile) -> ReadOutcome {
        task::spawn_blocking(move || match fs::read(&operation.path) {
            Ok(bytes) => Outcome::Completed(Receipt {
                correlation: operation.correlation,
                bytes,
            }),
            Err(reason) => Outcome::Rejected {
                operation,
                reason: Refusal::Unreadable(reason),
            },
        })
        .await
        .expect("the blocking file read finishes")
    }
}

struct TestFiles(TestSender);

impl InterpreterFactory for TestFiles {
    type Interpreter = TestSender;

    fn create(&self) -> Self::Interpreter {
        self.0.clone()
    }
}

type Root = StopOnShutdown<Reader>;

bombay::topology! {
    files {
        interpreter: TestFiles;
        root: Root {}
    }
}

fn reader() -> (ApplicationScope, Root, ExternalActor<Notices>) {
    let scope = ApplicationScope::new().mailbox_capacity(capacity());
    let replies = scope
        .external()
        .expect("establish the exact reply recipient");
    let root = Reader {
        initial: Some(read(1, "Cargo.toml")),
        replies: replies.recipient(),
        outcomes: Vec::new(),
    }
    .stop_on_shutdown();
    (scope, root, replies)
}

fn capacity() -> MailboxCapacity {
    MailboxCapacity::new(2).expect("two simultaneous reads")
}

fn read(correlation: u8, name: &str) -> ReadFile {
    ReadFile {
        correlation,
        path: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(name),
    }
}

fn allocation(read: &ReadFile) -> *const u8 {
    read.path.as_os_str().as_encoded_bytes().as_ptr()
}

async fn expect_notice(replies: &mut ExternalActor<Notices>, expected: Notice) {
    let received = replies.receive().await.expect("the reader replies");
    assert_eq!(received.message, expected);
}

async fn expect_no_more_notices(mut replies: ExternalActor<Notices>) {
    replies.close_admission();
    let extra = replies.receive().await;
    assert!(extra.is_none(), "unexpected reader notice: {extra:?}");
}

async fn ticket(requests: &mut mpsc::Receiver<ReadTicket>, correlation: u8) -> ReadTicket {
    let ticket = requests.recv().await.expect("capture the original read");
    assert_eq!(ticket.operation().correlation, correlation);
    ticket
}

fn expect_stopped(outcome: RetirementOutcome<Root>) {
    let RetirementOutcome::Completed {
        completion: Completion::Stopped,
        settlements,
        interpretation: None,
        source: None,
    } = outcome
    else {
        panic!("the reader completes all its turns before stopping");
    };
    let [terminal] = settlements.as_slice() else {
        panic!("only the terminal turn remains, without refused requests or notices");
    };
    assert!(matches!(terminal.become_, Step::Stop(_)));
    assert_eq!(terminal.creations.len(), 0);
    assert_eq!(terminal.sends.owned, NoSends);
    assert_eq!(terminal.sends.inner.owned.len(), 0);
    assert_eq!(terminal.sends.inner.inner.len(), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn the_reader_uses_a_real_async_service() {
    timeout(Duration::from_secs(10), async {
        let (scope, root, mut replies) = reader();
        let application = scope
            .with_root(root)
            .with_interpreter(|| FileService)
            .run_with(|app| async move {
                expect_notice(&mut replies, Notice::Completed(1)).await;
                let sender = app.sender().expect("the reader is active");
                sender
                    .try_send(read(2, "Cargo.toml/missing"))
                    .expect("send the unreadable path");
                expect_notice(&mut replies, Notice::Requested(2)).await;
                expect_notice(&mut replies, Notice::Rejected(2)).await;
                app.shutdown().expect("stop after folding both outcomes");
                let termination = app.termination().await;
                assert_eq!(termination, Ok(Exit::Normal));
                replies
            })
            .await
            .unwrap_or_else(|_| panic!("the real provider starts"));
        let ApplicationParts {
            disposition: work,
            root: native,
            families: (),
            ..
        } = application.into_parts();
        let CompletedWork {
            output: replies,
            cleanup,
        } = work
            .try_into_completed()
            .unwrap_or_else(|_| panic!("the real test work finishes"));
        cleanup.expect("the real reader retires");
        expect_no_more_notices(replies).await;
        let RootRetirement {
            retirement: ActorRetirement::Retained { custody, outcome },
            ..
        } = native.expect("the real reader joins")
        else {
            panic!("the real reader retains its outcomes");
        };
        expect_stopped(outcome);
        let [
            Outcome::Completed(receipt),
            Outcome::Rejected {
                operation,
                reason: Refusal::Unreadable(reason),
            },
        ] = custody.behavior.base().outcomes.as_slice()
        else {
            panic!("the real reader folds the receipt and the filesystem refusal");
        };
        assert_eq!(receipt.correlation, 1);
        assert_eq!(receipt.bytes, include_bytes!("../../Cargo.toml"));
        assert_eq!(operation.correlation, 2);
        assert_eq!(operation.path, read(2, "Cargo.toml/missing").path);
        assert_eq!(reason.kind(), io::ErrorKind::NotADirectory);
        assert!(custody.control.is_empty());
        assert!(custody.user.is_empty());
        assert!(custody.capability_failures.is_empty());
    })
    .await
    .expect("the real provider and reader finish");
}

#[tokio::test(flavor = "current_thread")]
async fn the_test_host_settles_reads_in_the_tests_chosen_order() {
    timeout(Duration::from_secs(10), async {
        let (scope, root, mut replies) = reader();
        let held_allocation = allocation(root.base().initial.as_ref().expect("the initial read"));
        let CapabilityHost {
            sender: host,
            mut requests,
        } = capability_host(capacity());
        let application = scope
            .with_topology(root, files::Topology::new(TestFiles(host)))
            .run_with(|app| async move {
                let sender = app.sender().expect("the reader is active");
                let held = ticket(&mut requests, 1).await;
                assert_eq!(held.operation().path, read(1, "Cargo.toml").path);
                assert_eq!(allocation(held.operation()), held_allocation);
                let readme = read(2, "README.md");
                sender.try_send(readme).expect("send the second read");
                expect_notice(&mut replies, Notice::Requested(2)).await;
                let ready = ticket(&mut requests, 2).await;
                assert_eq!(ready.operation().path, read(2, "README.md").path);
                let receipt = Receipt {
                    correlation: 2,
                    bytes: vec![3, 5, 7],
                };
                let receipt_allocation = receipt.bytes.as_ptr();
                let sent = ready.complete(receipt);
                assert!(sent.is_ok());
                expect_notice(&mut replies, Notice::Completed(2)).await;

                let third = read(3, "src/lib.rs");
                let third_allocation = allocation(&third);
                sender.try_send(third).expect("send a separate third read");
                expect_notice(&mut replies, Notice::Requested(3)).await;
                let uncertain = ticket(&mut requests, 3).await;
                assert_eq!(allocation(uncertain.operation()), third_allocation);
                let reason = Box::<str>::from("access refused");
                let reason_allocation = reason.as_ptr();
                let sent = held.reject(Refusal::Denied(reason));
                assert!(sent.is_ok());
                expect_notice(&mut replies, Notice::Rejected(1)).await;
                let sent = uncertain.uncertain(Interrupted);
                assert!(sent.is_ok());
                expect_notice(&mut replies, Notice::Uncertain(3)).await;
                app.shutdown().expect("stop after folding each outcome");
                let termination = app.termination().await;
                assert_eq!(termination, Ok(Exit::Normal));
                (
                    [
                        receipt_allocation,
                        held_allocation,
                        reason_allocation,
                        third_allocation,
                    ],
                    replies,
                )
            })
            .await
            .unwrap_or_else(|_| panic!("the named test topology starts"));
        let ApplicationParts {
            disposition: work,
            root: native,
            families: (),
            ..
        } = application.into_parts();
        let CompletedWork {
            output: (allocations, replies),
            cleanup,
        } = work
            .try_into_completed()
            .unwrap_or_else(|_| panic!("the test work finishes"));
        cleanup.expect("the original reader retires");
        expect_no_more_notices(replies).await;
        let RootRetirement {
            retirement: ActorRetirement::Retained { custody, outcome },
            ..
        } = native.expect("the original reader joins")
        else {
            panic!("the original reader retains its outcomes");
        };
        expect_stopped(outcome);
        expect_host_outcomes(&custody.behavior.base().outcomes, allocations);
        assert!(custody.control.is_empty());
        assert!(custody.user.is_empty());
        assert!(custody.capability_failures.is_empty());
    })
    .await
    .expect("each captured operation is explicitly settled and joined");
}

fn expect_host_outcomes(outcomes: &[ReadOutcome], allocations: [*const u8; 4]) {
    let [
        Outcome::Completed(receipt),
        Outcome::Rejected {
            operation: held,
            reason: Refusal::Denied(reason),
        },
        Outcome::Uncertain {
            operation: third,
            reason: Interrupted,
        },
    ] = outcomes
    else {
        panic!("the reader folded only the three selected outcomes in order");
    };
    assert_eq!(receipt.correlation, 2);
    assert_eq!(receipt.bytes, [3, 5, 7]);
    assert_eq!(held.correlation, 1);
    assert_eq!(held.path, read(1, "Cargo.toml").path);
    assert_eq!(reason.as_ref(), "access refused");
    assert_eq!(third.correlation, 3);
    assert_eq!(third.path, read(3, "src/lib.rs").path);
    assert_eq!(
        [
            receipt.bytes.as_ptr(),
            allocation(held),
            reason.as_ptr(),
            allocation(third),
        ],
        allocations
    );
}

async fn cancelled_ticket(correlation: u8) -> ReadTicket {
    let CapabilityHost {
        sender: host,
        mut requests,
    } = capability_host(capacity());
    let runner = task::spawn(TestSender::run(host, read(correlation, "Cargo.toml")));
    let pending = ticket(&mut requests, correlation).await;
    runner.abort();
    let Err(cancelled) = runner.await else {
        panic!("the provider is cancelled before the reply");
    };
    assert!(cancelled.is_cancelled());
    pending
}

#[test]
fn the_request_queue_uses_the_effective_mailbox_capacity() {
    let rounded = MailboxCapacity::new(3).expect("the runtime rounds this to four slots");
    let CapabilityHost { sender: host, .. } = capability_host::<ReadFile, Interrupted>(rounded);
    assert_eq!(host.max_capacity(), 4);
}

#[tokio::test(flavor = "current_thread")]
async fn a_closed_reply_returns_the_exact_selected_outcome() {
    timeout(Duration::from_secs(10), async {
        let completed = cancelled_ticket(1).await;
        let receipt = Receipt {
            correlation: 1,
            bytes: vec![11, 13],
        };
        let bytes = receipt.bytes.as_ptr();
        let Err(Outcome::Completed(receipt)) = completed.complete(receipt) else {
            panic!("the complete receipt returns on closure");
        };
        assert_eq!(receipt.correlation, 1);
        assert_eq!(receipt.bytes, [11, 13]);
        assert_eq!(receipt.bytes.as_ptr(), bytes);

        let rejected = cancelled_ticket(2).await;
        let rejected_allocation = allocation(rejected.operation());
        let reason = Box::<str>::from("access refused");
        let reason_allocation = reason.as_ptr();
        let Err(Outcome::Rejected {
            operation,
            reason: Refusal::Denied(reason),
        }) = rejected.reject(Refusal::Denied(reason))
        else {
            panic!("the rejection returns on closure");
        };
        assert_eq!(operation.correlation, 2);
        assert_eq!(operation.path, read(2, "Cargo.toml").path);
        assert_eq!(allocation(&operation), rejected_allocation);
        assert_eq!(reason.as_ref(), "access refused");
        assert_eq!(reason.as_ptr(), reason_allocation);

        let uncertain = cancelled_ticket(3).await;
        let uncertain_allocation = allocation(uncertain.operation());
        let Err(Outcome::Uncertain {
            operation,
            reason: Interrupted,
        }) = uncertain.uncertain(Interrupted)
        else {
            panic!("the uncertainty returns on closure");
        };
        assert_eq!(operation.correlation, 3);
        assert_eq!(operation.path, read(3, "Cargo.toml").path);
        assert_eq!(allocation(&operation), uncertain_allocation);
    })
    .await
    .expect("each cancelled provider returns its chosen reply");
}

#[tokio::test(flavor = "current_thread")]
async fn abandoning_the_host_or_a_pending_read_fails_the_provider_task() {
    timeout(Duration::from_secs(10), async {
        let CapabilityHost {
            sender: host,
            requests,
        } = capability_host(capacity());
        drop(requests);
        let Err(closed) = task::spawn(TestSender::run(host, read(1, "Cargo.toml"))).await else {
            panic!("an absent test host fails the provider");
        };
        assert!(closed.is_panic());
        assert!(
            closed
                .to_string()
                .contains("the test capability host dropped its receiver"),
            "{closed}"
        );

        let (scope, root, _replies) = reader();
        let CapabilityHost {
            sender: host,
            mut requests,
        } = capability_host(capacity());
        let application = scope
            .with_root(root)
            .with_interpreter(move || host.clone())
            .run_with(|app| async move {
                let pending = ticket(&mut requests, 1).await;
                drop(pending);
                let terminated = app.termination().await;
                assert_eq!(terminated, Err(Crash::CapabilityFailed));
            })
            .await
            .unwrap_or_else(|_| panic!("the test provider starts"));
        let ApplicationParts {
            root: native,
            families: (),
            ..
        } = application.into_parts();
        let RootRetirement {
            retirement:
                ActorRetirement::Retained {
                    custody,
                    outcome:
                        RetirementOutcome::CapabilityFailed {
                            error: abandoned, ..
                        },
                },
            ..
        } = native.expect("the original provider panic remains in retirement")
        else {
            panic!("an unanswered ticket fails the provider and the actor");
        };
        assert!(abandoned.is_panic());
        assert!(
            abandoned
                .to_string()
                .contains("the test left a pending capability unanswered"),
            "{abandoned}"
        );
        assert!(custody.behavior.base().outcomes.is_empty());
    })
    .await
    .expect("abandoned test work terminates");
}
