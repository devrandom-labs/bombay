use super::{NativeConstruction, Runtime};
use crate::actors::ActorExt;
use crate::actors::external::{AsyncRequest, Outcome, Service};
use crate::address::{ApplicationAddresses, MailAddr};
use crate::capabilities::children::{NoChildBindings, StructuralOrigins};
use crate::capabilities::{
    ActionInterpreter, ApplicationCapabilities, ApplicationCapabilityInputs,
};
use crate::interface::ExternalActor;
use crate::launch::{RootActor, spawn_root_with};
use crate::local::endpoint::{ActorSpace, request_actor_shutdown};
use crate::local::environment::{LocalResidual, RetirementResources};
use crate::local::execution::{ActivationTasks, LocalRetirementRequest, OwnerCancellation};
use crate::local::observation::TerminationObservations;
use crate::local::reports::LocalTerminalReports;
use crate::local::timers::LocalTimers;
use crate::testing::{CapabilityHost, capability_host};
use crate::{ActorExecutionOutcome, MailboxCapacity};
#[cfg(not(bombay_layer_check))]
use crate::{
    ActorRetirement, Application, ApplicationParts, CompletedWork, RetirementOutcome,
    RootRetirement,
};
#[cfg(not(bombay_layer_check))]
use behavior::SettledItem;
use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EstablishedDelivery,
    EstablishedRecipient, EventLayer, Here, InitializationTurn, Inside, InterpretItem,
    InterpretationProgress, InterpreterRequests, ItemSettlement, MessageProtocol, Never, NoBirths,
    OwnedItem, SendLayer, User,
};
#[cfg(not(bombay_layer_check))]
use behavior_actors::Exit;
use behavior_actors::{Crash, StopOnShutdown};
use bombay_engine::Completion;
use communication::{Config, mailbox_channel};
use core::{future::Future, time::Duration};
use std::panic::panic_any;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::oneshot;
use tokio::task::{self, Id};
use tokio::time::timeout;

#[derive(Debug)]
struct Operation {
    correlation: u64,
    bytes: Box<[u8]>,
    started: Option<oneshot::Sender<()>>,
    release: oneshot::Receiver<Resolution>,
}

#[derive(Debug, PartialEq, Eq)]
struct Receipt {
    correlation: u64,
    bytes: Box<[u8]>,
}

#[derive(Debug, PartialEq, Eq)]
enum Rejection {
    Missing,
}

#[derive(Debug, PartialEq, Eq)]
enum Uncertainty {
    Disconnected,
}

impl OwnedItem for Operation {
    type Accepted = Receipt;
    type Rejection = Rejection;
    type Prerequisite = Never;
}

type ExternalOutcome = Outcome<Operation, Uncertainty>;

#[derive(Debug)]
enum Resolution {
    Complete,
    Reject,
    Disconnect,
    Panic(Box<[u8]>),
}

struct Gate {
    started: oneshot::Receiver<()>,
    release: oneshot::Sender<Resolution>,
    allocation: usize,
}

fn operation(correlation: u64, bytes: [u8; 2]) -> (Operation, Gate) {
    let bytes = Box::<[u8]>::from(bytes);
    let allocation = bytes.as_ptr() as usize;
    let (started, reached) = oneshot::channel();
    let (release, released) = oneshot::channel();
    (
        Operation {
            correlation,
            bytes,
            started: Some(started),
            release: released,
        },
        Gate {
            started: reached,
            release,
            allocation,
        },
    )
}

#[derive(Clone, Default)]
struct Provider {
    preparations: Arc<AtomicUsize>,
    preparation: Preparation,
}

#[derive(Clone, Copy, Default)]
enum Preparation {
    #[default]
    Start,
    Panic,
}

struct PreparationPanic;

impl Service<Operation, Uncertainty> for Provider {
    type Runner = Option<Id>;

    fn prepare(&mut self) -> Self::Runner {
        self.preparations.fetch_add(1, Ordering::Relaxed);
        match self.preparation {
            Preparation::Start => task::try_id(),
            Preparation::Panic => panic_any(PreparationPanic),
        }
    }

    fn run(
        actor_task: Self::Runner,
        mut operation: Operation,
    ) -> impl Future<Output = ExternalOutcome> + Send {
        let provider_task = Some(task::id());
        assert_ne!(
            provider_task, actor_task,
            "construct the future inside its own task"
        );
        async move {
            let started = operation.started.take().expect("one provider entry");
            started.send(()).expect("the test observes provider entry");
            let resolution = (&mut operation.release)
                .await
                .expect("the test selects an exact provider outcome");
            match resolution {
                Resolution::Complete => Outcome::Completed(Receipt {
                    correlation: operation.correlation,
                    bytes: operation.bytes,
                }),
                Resolution::Reject => Outcome::Rejected {
                    operation,
                    reason: Rejection::Missing,
                },
                Resolution::Disconnect => Outcome::Uncertain {
                    operation,
                    reason: Uncertainty::Disconnected,
                },
                Resolution::Panic(payload) => panic_any(payload),
            }
        }
    }
}

#[derive(Debug)]
enum Command {
    Submit(Operation),
    Mark(u64),
}

type Event = EventLayer<ExternalOutcome, User<MailAddr, Command>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Notice {
    Submitted(u64),
    Marked(u64),
    Completed(u64, u8),
    Rejected(u64),
    Uncertain(u64),
}

type Notices = MessageProtocol<MailAddr, Notice>;
type Commands = MessageProtocol<MailAddr, Command>;

struct Recorder {
    initial: Option<Operation>,
    recipient: EstablishedRecipient<Notices>,
    trace: Vec<Notice>,
    outcomes: Vec<ExternalOutcome>,
}

impl Recorder {
    fn new(initial: Option<Operation>, recipient: EstablishedRecipient<Notices>) -> Self {
        Self {
            initial,
            recipient,
            trace: Vec::new(),
            outcomes: Vec::new(),
        }
    }
}

impl BehaviorBase for Recorder {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for Recorder {
    type Protocol = Commands;
    type Event = Event;
    type Sends = SendLayer<
        InterpreterRequests<AsyncRequest<Operation, Uncertainty>>,
        Vec<EstablishedDelivery<Notices>>,
    >;
    type Ph = Never;
    type Birth = NoBirths;
    type Error = Never;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        let mut actions = Actions::cont();
        if let Some(operation) = self.initial.take() {
            actions = actions.with_send(AsyncRequest::new(operation));
        }
        Ok(actions)
    }

    fn transition(&mut self, _: ActiveTurn, event: Event) -> BehaviorActed<Self> {
        let mut actions = Actions::cont();
        let notice = match event {
            EventLayer::Inner(User {
                message: Command::Submit(operation),
                ..
            }) => {
                let correlation = operation.correlation;
                actions = actions.with_send(AsyncRequest::new(operation));
                Notice::Submitted(correlation)
            }
            EventLayer::Inner(User {
                message: Command::Mark(mark),
                ..
            }) => Notice::Marked(mark),
            EventLayer::Owned(outcome) => {
                let notice = match &outcome {
                    Outcome::Completed(receipt) => {
                        Notice::Completed(receipt.correlation, receipt.bytes[0])
                    }
                    Outcome::Rejected { operation, .. } => Notice::Rejected(operation.correlation),
                    Outcome::Uncertain { operation, .. } => {
                        Notice::Uncertain(operation.correlation)
                    }
                };
                self.outcomes.push(outcome);
                notice
            }
        };
        self.trace.push(notice);
        Ok(actions.with_send(EstablishedDelivery::new(self.recipient.clone(), notice)))
    }
}

type RecorderActor = StopOnShutdown<Recorder>;
type RecorderEvent = <RecorderActor as Behavior>::Event;
type RecorderRoot = RootActor<RecorderActor, (Vec<Never>, Vec<Never>)>;

fn mailbox() -> MailboxCapacity {
    MailboxCapacity::new(2).expect("two tracked jobs")
}

fn reply_endpoint() -> ExternalActor<Notices> {
    ExternalActor::establish(&ApplicationAddresses::new(), mailbox())
        .expect("the notice recipient is established")
}

async fn launch<Services>(
    space: &ActorSpace<Commands>,
    address: MailAddr,
    recorder: Recorder,
    provider: &Services,
) -> RecorderRoot
where
    Services: Service<Operation, Uncertainty> + Clone + Sync + 'static,
{
    let provider = provider.clone();
    let host = Arc::new((
        space.clone(),
        Runtime::with_interpreter(move || provider.clone()),
    ));
    spawn_root_with(
        space.clone(),
        Config::new(mailbox().get()),
        address,
        recorder.stop_on_shutdown(),
        move |control, terminal_reports, timers, observations| {
            let inputs = ApplicationCapabilityInputs {
                actor_spaces: host,
                address,
                mailbox_capacity: mailbox(),
                allocations: ApplicationAddresses::new(),
                control,
                timers,
                observations,
                terminal_reports,
            };
            ActionInterpreter::new(Runtime::<_>::capabilities::<
                RecorderActor,
                _,
                _,
                StructuralOrigins<RecorderActor>,
            >(inputs, NoChildBindings::<Never>::default()))
        },
    )
    .await
    .unwrap_or_else(|_| panic!("the configured root activates at {address:?}"))
}

async fn notice(replies: &mut ExternalActor<Notices>) -> Notice {
    replies
        .receive()
        .await
        .expect("the actor committed a notice")
        .message
}

async fn mark(root: &RecorderRoot, replies: &mut ExternalActor<Notices>, label: u64) {
    root.actor
        .send_from(replies.address(), Command::Mark(label))
        .await
        .expect("the exact actor still accepts input");
    let observed = notice(replies).await;
    assert_eq!(observed, Notice::Marked(label));
}

fn shutdown(root: &RecorderRoot) {
    let control = root
        .shutdown_control
        .upgrade()
        .expect("the root control is live");
    let result = request_actor_shutdown(&root.actor, &control, behavior::Ingress::new());
    assert_eq!(result, Ok(()));
}

fn joined_receipt(events: &[RecorderEvent]) -> &Receipt {
    let [EventLayer::Inner(EventLayer::Owned(Outcome::Completed(receipt)))] = events else {
        panic!("the original task set returned exactly one completed result");
    };
    receipt
}

#[tokio::test(flavor = "current_thread")]
async fn preparation_panic_keeps_the_unstarted_request_and_empty_reply() {
    timeout(Duration::from_secs(10), async {
        let space = ActorSpace::<Commands>::new();
        let replies = reply_endpoint();
        let provider = Provider {
            preparation: Preparation::Panic,
            ..Provider::default()
        };
        let root = launch(
            &space,
            MailAddr(109),
            Recorder::new(None, replies.recipient()),
            &provider,
        )
        .await;
        let (original, mut ticket) = operation(7, [11, 17]);
        root.actor
            .send_from(replies.address(), Command::Submit(original))
            .await
            .expect("the active actor accepts the request");
        let stopped = root.actor.termination().await;
        assert_eq!(stopped, Err(Crash::Panicked));
        let (outcome, notification) = root.task.finish().await;
        notification.expect("the original termination was published");
        let Ok(ActorExecutionOutcome::HostExecutionPanicked {
            behavior,
            residual:
                LocalResidual::Retired {
                    interpretation,
                    resources:
                        RetirementResources {
                            ingress,
                            activation_tasks,
                            capability_failures,
                            ..
                        },
                    ..
                },
            payload,
            ..
        }) = outcome
        else {
            panic!("preparation unwound within the original action transaction");
        };
        assert!(payload.is::<PreparationPanic>());
        assert_eq!(behavior.base().trace, [Notice::Submitted(7)]);
        assert!(behavior.base().outcomes.is_empty());
        assert!(ingress.control.is_empty());
        assert!(activation_tasks.is_empty());
        assert!(capability_failures.is_empty());
        let Some(InterpretationProgress::Interpreting((
            (_, Some(InterpretationProgress::Interpreting(shutdown))),
            _,
        ))) = interpretation
        else {
            panic!("the partial turn survives retirement");
        };
        let Some(InterpretationProgress::Interpreting(recording)) = shutdown.inner else {
            panic!("the recording actor retains its original send lanes");
        };
        let Some(InterpretationProgress::Interpreting(items)) = recording.owned else {
            panic!("the external request reached interpretation");
        };
        let Ok([Some(InterpretationProgress::Interpreting((Some(request), None)))]) =
            <[_; 1]>::try_from(items)
        else {
            panic!("preparation keeps the original request beside an empty reply");
        };
        let operation = request.into_operation();
        assert_eq!(operation.correlation, 7);
        assert_eq!(operation.bytes.as_ref(), [11, 17]);
        assert_eq!(operation.bytes.as_ptr() as usize, ticket.allocation);
        assert!(operation.started.is_some());
        let entry = ticket.started.try_recv();
        assert_eq!(entry, Err(oneshot::error::TryRecvError::Empty));
        assert!(!ticket.release.is_closed());
        assert_eq!(provider.preparations.load(Ordering::Relaxed), 1);
    })
    .await
    .expect("the guarded panic reaches joined retirement");
}

#[tokio::test(flavor = "current_thread")]
async fn provider_task_panic_reports_its_cause_and_joins_the_sibling() {
    let scenario = async {
        let space = ActorSpace::<Commands>::new();
        let replies = reply_endpoint();
        let provider = Provider::default();
        let (sibling, waiting) = operation(17, [19, 23]);
        let root = launch(
            &space,
            MailAddr(101),
            Recorder::new(Some(sibling), replies.recipient()),
            &provider,
        )
        .await;
        waiting.started.await.expect("the sibling is held");
        let (panicking, failing) = operation(29, [31, 37]);
        root.actor
            .send_from(replies.address(), Command::Submit(panicking))
            .await
            .expect("the panicking operation is accepted");
        failing.started.await.expect("the failing task also starts");

        let cause = Box::<[u8]>::from([41, 43]);
        let cause_allocation = cause.as_ptr() as usize;
        failing
            .release
            .send(Resolution::Panic(cause))
            .expect("panic in the registered task");
        let stopped = root.actor.termination().await;
        assert_eq!(stopped, Err(Crash::CapabilityFailed));
        waiting
            .release
            .send(Resolution::Complete)
            .expect("retirement still owns the sibling");
        let (outcome, notification) = root.task.finish().await;
        notification.expect("the capability stop was published");
        let Ok(ActorExecutionOutcome::Completed {
            behavior,
            residual:
                LocalResidual::Retired {
                    resources:
                        RetirementResources {
                            ingress,
                            activation_tasks,
                            capability_failures,
                            ..
                        },
                    ..
                },
            completion:
                Completion::RetirementRequested(LocalRetirementRequest::CapabilityFailed(failure)),
            ..
        }) = outcome
        else {
            panic!("the native capability failure remains the primary retirement cause");
        };
        assert!(failure.is_panic());
        let cause = failure
            .into_panic()
            .downcast::<Box<[u8]>>()
            .expect("the original panic payload is retained");
        assert_eq!(cause.as_ref().as_ref(), [41, 43]);
        assert_eq!(cause.as_ptr() as usize, cause_allocation);
        assert_eq!(behavior.base().trace, [Notice::Submitted(29)]);
        assert!(behavior.base().outcomes.is_empty());
        assert!(activation_tasks.is_empty());
        assert!(capability_failures.is_empty());
        let receipt = joined_receipt(&ingress.control);
        assert_eq!(receipt.correlation, 17);
        assert_eq!(receipt.bytes.as_ref(), [19, 23]);
        assert_eq!(receipt.bytes.as_ptr() as usize, waiting.allocation);
    };
    timeout(Duration::from_secs(10), scenario)
        .await
        .expect("the guarded task panic and sibling join both finish");
}

async fn fill_admission_slots(tasks: &mut ActivationTasks<RecorderEvent>) -> oneshot::Sender<()> {
    let (finish_startup, startup_gate) = oneshot::channel();
    tasks.spawn(async move {
        startup_gate.await.expect("the test releases startup");
        Ok(())
    });
    let (completed, completion) = oneshot::channel();
    tasks.spawn_event(async move {
        completed
            .send(())
            .expect("the test observes the completed task");
        EventLayer::Inner(EventLayer::Inner(User::new(
            MailAddr(103),
            Command::Mark(17),
        )))
    });
    // On this single-thread runtime the task returns the event before this waiter can run.
    completion
        .await
        .expect("the task returned without its result being joined");
    finish_startup
}

#[tokio::test(flavor = "current_thread")]
async fn startup_and_completed_unreaped_work_both_occupy_admission_slots() {
    let scenario = async {
        let provider = Provider::default();
        let (control, _owner, _endpoint, _consumer) =
            mailbox_channel::<RecorderEvent, Command>(Config::new(mailbox().get()));
        let inputs = ApplicationCapabilityInputs::<RecorderActor, ()> {
            actor_spaces: Arc::new(()),
            address: MailAddr(107),
            mailbox_capacity: mailbox(),
            allocations: ApplicationAddresses::new(),
            control,
            timers: LocalTimers::new(),
            observations: TerminationObservations::new(),
            terminal_reports: LocalTerminalReports::new(oneshot::channel().0),
        };
        let mut capabilities = ApplicationCapabilities::<
            RecorderActor,
            _,
            _,
            _,
            StructuralOrigins<RecorderActor>,
            _,
        >::new_with_services(
            inputs,
            NoChildBindings::<Never>::default(),
            Some(provider.clone()),
        );
        let tasks = capabilities
            .activation_tasks
            .as_mut()
            .expect("the live task set");
        let finish_startup = fill_admission_slots(tasks).await;

        let (original, ticket) = operation(9, [13, 17]);
        let mut input = Some(AsyncRequest::new(original));
        let mut reply = None;
        InterpretItem::<AsyncRequest<Operation, Uncertainty>, RecorderEvent, Inside<Here>>::interpret_item(
            &mut capabilities, &mut input, &mut reply,
        ).await;
        let Some(ItemSettlement::Rejected { item, reason: () }) = reply.take() else {
            panic!("startup and a finished unreaped task fill both slots");
        };
        assert!(input.is_none());
        assert_eq!(provider.preparations.load(Ordering::Relaxed), 0);

        let tasks = capabilities
            .activation_tasks
            .as_mut()
            .expect("the live task set");
        let reaped = tasks.next_event().await;
        assert!(matches!(
            reaped,
            Ok(EventLayer::Inner(EventLayer::Inner(User {
                from: MailAddr(103),
                message: Command::Mark(17),
            })))
        ));
        input = Some(item);
        InterpretItem::<AsyncRequest<Operation, Uncertainty>, RecorderEvent, Inside<Here>>::interpret_item(
            &mut capabilities, &mut input, &mut reply,
        ).await;
        assert!(input.is_none());
        assert!(matches!(reply, Some(ItemSettlement::Accepted(()))));
        ticket
            .started
            .await
            .expect("the released slot admitted one task");
        ticket
            .release
            .send(Resolution::Complete)
            .expect("the new job is held");
        finish_startup
            .send(())
            .expect("startup still owns the other slot");
        let tasks = capabilities
            .activation_tasks
            .take()
            .expect("the live task set");
        let (events, failures) = tasks.settle().await;
        assert!(failures.is_empty());
        let receipt = joined_receipt(&events);
        assert_eq!(receipt.correlation, 9);
        assert_eq!(receipt.bytes.as_ref(), [13, 17]);
        assert_eq!(receipt.bytes.as_ptr() as usize, ticket.allocation);
        assert_eq!(provider.preparations.load(Ordering::Relaxed), 1);
    };
    timeout(Duration::from_secs(10), scenario)
        .await
        .expect("each task is explicitly completed and joined");
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "the full input, lease release, replacement, late completion and retirement trace is one forced schedule"
)]
async fn late_external_completion_stays_with_retired_occurrence() {
    timeout(Duration::from_secs(10), async {
        let space = ActorSpace::<Commands>::new();
        let address = MailAddr(113);
        let mut replies = reply_endpoint();
        let provider = Provider::default();
        let (original, old_ticket) = operation(71, [11, 13]);
        let mut old = launch(
            &space,
            address,
            Recorder::new(Some(original), replies.recipient()),
            &provider,
        )
        .await;
        old_ticket
            .started
            .await
            .expect("old job is held at the gate");
        mark(&old, &mut replies, 19).await;

        let other = launch(
            &space,
            MailAddr(127),
            Recorder::new(None, replies.recipient()),
            &provider,
        )
        .await;
        mark(&other, &mut replies, 23).await;
        shutdown(&other);
        let (outcome, notification) = other.task.finish().await;
        notification.expect("unrelated actor published termination");
        let Ok(ActorExecutionOutcome::Completed {
            behavior,
            completion: Completion::Stopped,
            ..
        }) = outcome
        else {
            panic!("unrelated actor completed with its original behavior");
        };
        assert_eq!(behavior.base().trace, [Notice::Marked(23)]);

        old.task.request_retirement();
        let stopped = old.actor.termination().await;
        assert_eq!(stopped, Err(Crash::Cancelled));
        assert!(
            space.resolve(&address).is_none(),
            "old lease has been released"
        );
        let (replacement, fresh_ticket) = operation(71, [29, 31]);
        let fresh = launch(
            &space,
            address,
            Recorder::new(Some(replacement), replies.recipient()),
            &provider,
        )
        .await;
        fresh_ticket
            .started
            .await
            .expect("replacement job is also held");
        assert_eq!(fresh.actor.address(), old.actor.address());
        assert_ne!(fresh.actor, old.actor);
        let resolved = space
            .resolve(&address)
            .expect("the replacement owns the address");
        assert_eq!(resolved, fresh.actor);

        old_ticket
            .release
            .send(Resolution::Complete)
            .expect("old job still has custody of its gate");
        let (old_outcome, old_notice) = old.task.finish().await;
        old_notice.expect("old termination publication was received");

        fresh_ticket
            .release
            .send(Resolution::Complete)
            .expect("release only the replacement's gate");
        let observed = notice(&mut replies).await;
        assert_eq!(observed, Notice::Completed(71, 29));
        shutdown(&fresh);
        let (fresh_outcome, fresh_notice) = fresh.task.finish().await;
        fresh_notice.expect("replacement published termination");
        let Ok(ActorExecutionOutcome::Completed {
            behavior,
            residual:
                LocalResidual::Retired {
                    resources:
                        RetirementResources {
                            ingress,
                            capability_failures,
                            ..
                        },
                    ..
                },
            completion: Completion::Stopped,
            ..
        }) = fresh_outcome
        else {
            panic!("replacement joined after shutdown");
        };
        assert_eq!(behavior.base().trace, [Notice::Completed(71, 29)]);
        let [Outcome::Completed(receipt)] = behavior.base().outcomes.as_slice() else {
            panic!("replacement received only its own completion");
        };
        assert_eq!(receipt.correlation, 71);
        assert_eq!(receipt.bytes.as_ref(), [29, 31]);
        assert_eq!(receipt.bytes.as_ptr() as usize, fresh_ticket.allocation);
        assert!(ingress.control.is_empty());
        assert!(ingress.user.is_empty());
        assert!(capability_failures.is_empty());

        let Ok(ActorExecutionOutcome::Completed {
            behavior,
            residual:
                LocalResidual::Retired {
                    resources:
                        RetirementResources {
                            ingress,
                            activation_tasks,
                            capability_failures,
                            ..
                        },
                    ..
                },
            completion:
                Completion::RetirementRequested(LocalRetirementRequest::OwnerCancellation(
                    OwnerCancellation,
                )),
            ..
        }) = old_outcome
        else {
            panic!("old joined occurrence returned its retired residual");
        };
        assert_eq!(behavior.base().trace, [Notice::Marked(19)]);
        assert!(behavior.base().outcomes.is_empty());
        assert!(activation_tasks.is_empty());
        assert!(capability_failures.is_empty());
        assert!(ingress.user.is_empty());
        let receipt = joined_receipt(&ingress.control);
        assert_eq!(receipt.correlation, 71);
        assert_eq!(receipt.bytes.as_ref(), [11, 13]);
        assert_eq!(receipt.bytes.as_ptr() as usize, old_ticket.allocation);
        assert_eq!(provider.preparations.load(Ordering::Relaxed), 2);
    })
    .await
    .expect("the deterministic gates make progress");
}

#[tokio::test(flavor = "current_thread")]
async fn shared_test_host_keeps_equal_correlations_with_their_own_actor() {
    timeout(Duration::from_secs(10), async {
        let space = ActorSpace::<Commands>::new();
        let address = MailAddr(113);
        let mut replies = reply_endpoint();
        let CapabilityHost {
            sender: host,
            mut requests,
        } = capability_host(mailbox());
        let (original, original_gate) = operation(71, [11, 13]);
        let mut old = launch(
            &space,
            address,
            Recorder::new(Some(original), replies.recipient()),
            &host,
        )
        .await;
        let original = requests.recv().await.expect("capture the original request");
        assert_eq!(original.operation().correlation, 71);
        assert_eq!(original.operation().bytes.as_ref(), [11, 13]);
        old.task.request_retirement();
        let stopped = old.actor.termination().await;
        assert_eq!(stopped, Err(Crash::Cancelled));
        assert!(space.resolve(&address).is_none());

        let (replacement, replacement_gate) = operation(71, [29, 31]);
        let fresh = launch(
            &space,
            address,
            Recorder::new(Some(replacement), replies.recipient()),
            &host,
        )
        .await;
        let replacement = requests
            .recv()
            .await
            .expect("capture the replacement request");
        assert_eq!(replacement.operation().correlation, 71);
        assert_eq!(replacement.operation().bytes.as_ref(), [29, 31]);
        assert_eq!(old.actor.address(), fresh.actor.address());
        assert_ne!(old.actor, fresh.actor);

        let sent = original.reject(Rejection::Missing);
        assert!(sent.is_ok());
        let (old_outcome, published) = old.task.finish().await;
        published.expect("the original termination was published");
        let Ok(ActorExecutionOutcome::Completed {
            behavior,
            residual: LocalResidual::Retired { resources, .. },
            completion:
                Completion::RetirementRequested(LocalRetirementRequest::OwnerCancellation(
                    OwnerCancellation,
                )),
            ..
        }) = old_outcome
        else {
            panic!("the original actor joins with its request");
        };
        assert_eq!(behavior.base().trace, []);
        assert!(behavior.base().outcomes.is_empty());
        assert!(resources.activation_tasks.is_empty());
        assert!(resources.capability_failures.is_empty());
        assert!(resources.ingress.user.is_empty());
        expect_retired_rejection(&resources.ingress.control, original_gate.allocation);

        let sent = replacement.uncertain(Uncertainty::Disconnected);
        assert!(sent.is_ok());
        let observed = notice(&mut replies).await;
        assert_eq!(observed, Notice::Uncertain(71));
        shutdown(&fresh);
        let (fresh_outcome, published) = fresh.task.finish().await;
        published.expect("the replacement termination was published");
        let Ok(ActorExecutionOutcome::Completed {
            behavior,
            residual: LocalResidual::Retired { resources, .. },
            completion: Completion::Stopped,
            ..
        }) = fresh_outcome
        else {
            panic!("the replacement joins after shutdown");
        };
        assert_eq!(behavior.base().trace, [Notice::Uncertain(71)]);
        let [
            Outcome::Uncertain {
                operation: replacement,
                reason: Uncertainty::Disconnected,
            },
        ] = behavior.base().outcomes.as_slice()
        else {
            panic!("the replacement receives exactly its own uncertainty");
        };
        assert_eq!(replacement.correlation, 71);
        assert_eq!(replacement.bytes.as_ref(), [29, 31]);
        assert_eq!(
            replacement.bytes.as_ptr() as usize,
            replacement_gate.allocation
        );
        assert!(resources.ingress.control.is_empty());
        assert!(resources.ingress.user.is_empty());
        assert!(resources.capability_failures.is_empty());
    })
    .await
    .expect("both requests are independently settled and joined");
}

fn expect_retired_rejection(events: &[RecorderEvent], allocation: usize) {
    let [
        EventLayer::Inner(EventLayer::Owned(Outcome::Rejected {
            operation,
            reason: Rejection::Missing,
        })),
    ] = events
    else {
        panic!("exactly the original rejection remains in the old actor");
    };
    assert_eq!(operation.correlation, 71);
    assert_eq!(operation.bytes.as_ref(), [11, 13]);
    assert_eq!(operation.bytes.as_ptr() as usize, allocation);
}

#[cfg(not(bombay_layer_check))]
#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "the bounded registration trace relates exact refused operations and all three provider outcomes to their original inputs"
)]
async fn external_admission_retains_full_requests_and_reuses_reaped_slots() {
    timeout(Duration::from_secs(10), async {
        let mut replies = reply_endpoint();
        let provider = Provider::default();
        let observed_preparations = Arc::clone(&provider.preparations);
        let (original, first) = operation(1, [11, 13]);
        let (next, second) = operation(2, [17, 19]);
        let (refused, mut third) = operation(3, [23, 29]);
        let (also_refused, mut fourth) = operation(4, [31, 37]);
        let (after_reap, fifth) = operation(5, [41, 43]);
        let allocations = [
            first.allocation,
            second.allocation,
            third.allocation,
            fourth.allocation,
            fifth.allocation,
        ];
        let run =
            Application::new(Recorder::new(Some(original), replies.recipient()).stop_on_shutdown())
                .with_interpreter(move || provider.clone())
                .mailbox_capacity(mailbox())
                .run_with(move |app| async move {
                    let sender = app.sender().expect("the configured root published");
                    first
                        .started
                        .await
                        .expect("initialization admitted the first operation");
                    sender
                        .try_send(Command::Submit(next))
                        .expect("the next turn fits");
                    let observed = notice(&mut replies).await;
                    assert_eq!(observed, Notice::Submitted(2));
                    second
                        .started
                        .await
                        .expect("the second slot is also occupied");

                    for (operation, ticket, correlation) in
                        [(refused, &mut third, 3), (also_refused, &mut fourth, 4)]
                    {
                        sender
                            .try_send(Command::Submit(operation))
                            .expect("the next turn fits");
                        let observed = notice(&mut replies).await;
                        assert_eq!(observed, Notice::Submitted(correlation));
                        // The independent turn proves the entire previous action was interpreted.
                        sender
                            .try_send(Command::Mark(correlation))
                            .expect("the marker fits");
                        let observed = notice(&mut replies).await;
                        assert_eq!(observed, Notice::Marked(correlation));
                        let start = ticket.started.try_recv();
                        assert_eq!(start, Err(oneshot::error::TryRecvError::Empty));
                        assert_eq!(observed_preparations.load(Ordering::Relaxed), 2);
                    }

                    first
                        .release
                        .send(Resolution::Complete)
                        .expect("release the oldest job");
                    let observed = notice(&mut replies).await;
                    assert_eq!(observed, Notice::Completed(1, 11));
                    sender
                        .try_send(Command::Submit(after_reap))
                        .expect("the next turn fits");
                    let observed = notice(&mut replies).await;
                    assert_eq!(observed, Notice::Submitted(5));
                    fifth.started.await.expect("the reaped job freed one slot");
                    assert_eq!(observed_preparations.load(Ordering::Relaxed), 3);
                    second
                        .release
                        .send(Resolution::Reject)
                        .expect("reject with provider evidence");
                    let observed = notice(&mut replies).await;
                    assert_eq!(observed, Notice::Rejected(2));
                    fifth
                        .release
                        .send(Resolution::Disconnect)
                        .expect("return uncertainty");
                    let observed = notice(&mut replies).await;
                    assert_eq!(observed, Notice::Uncertain(5));
                    app.shutdown()
                        .expect("shut down after the last observable turn");
                    let stopped = app.termination().await;
                    assert_eq!(stopped, Ok(Exit::Normal));
                })
                .await
                .unwrap_or_else(|_| panic!("the pinned Tokio runtime is entered"));
        let ApplicationParts {
            disposition: work,
            root,
            notifications,
            families: (),
            ..
        } = run.into_parts();
        let CompletedWork {
            output: (),
            cleanup,
        } = work
            .try_into_completed()
            .unwrap_or_else(|_| panic!("the caller completed its gated schedule"));
        cleanup.expect("ordinary application cleanup completed");
        let notifications = notifications.expect("both notification receipts returned");
        notifications
            .termination
            .expect("root termination published");
        notifications.retirement.expect("root retirement published");
        let RootRetirement { retirement, .. } = root.expect("root retirement arrived");
        let ActorRetirement::Retained {
            custody,
            outcome:
                RetirementOutcome::Completed {
                    completion: Completion::Stopped,
                    settlements,
                    ..
                },
        } = retirement
        else {
            panic!("ordinary shutdown returns the original actor and action settlements");
        };
        assert_eq!(
            custody.behavior.base().trace,
            [
                Notice::Submitted(2),
                Notice::Submitted(3),
                Notice::Marked(3),
                Notice::Submitted(4),
                Notice::Marked(4),
                Notice::Completed(1, 11),
                Notice::Submitted(5),
                Notice::Rejected(2),
                Notice::Uncertain(5),
            ]
        );
        let [
            Outcome::Completed(receipt),
            Outcome::Rejected {
                operation: rejected,
                reason: Rejection::Missing,
            },
            Outcome::Uncertain {
                operation: uncertain,
                reason: Uncertainty::Disconnected,
            },
        ] = custody.behavior.base().outcomes.as_slice()
        else {
            panic!("each registered operation returned its exact typed outcome once");
        };
        assert_eq!(receipt.correlation, 1);
        assert_eq!(receipt.bytes.as_ref(), [11, 13]);
        assert_eq!(receipt.bytes.as_ptr() as usize, allocations[0]);
        assert_eq!(rejected.correlation, 2);
        assert_eq!(rejected.bytes.as_ref(), [17, 19]);
        assert_eq!(rejected.bytes.as_ptr() as usize, allocations[1]);
        assert_eq!(uncertain.correlation, 5);
        assert_eq!(uncertain.bytes.as_ref(), [41, 43]);
        assert_eq!(uncertain.bytes.as_ptr() as usize, allocations[4]);
        assert!(custody.control.is_empty());
        assert!(custody.user.is_empty());
        assert!(custody.capability_failures.is_empty());

        let mut refusals = settlements
            .into_iter()
            .flat_map(|turn| turn.sends.inner.owned);
        // Active action settlements are retired newest first.
        for (correlation, bytes, allocation) in
            [(4, [31, 37], allocations[3]), (3, [23, 29], allocations[2])]
        {
            let Some(SettledItem::Attempted(ItemSettlement::Rejected { item, reason: () })) =
                refusals.next()
            else {
                panic!("the saturated turn retained its original unstarted request");
            };
            let operation = item.into_operation();
            assert_eq!(operation.correlation, correlation);
            assert_eq!(operation.bytes.as_ref(), bytes);
            assert_eq!(operation.bytes.as_ptr() as usize, allocation);
            assert!(operation.started.is_some());
        }
        let tail = refusals.next();
        assert!(tail.is_none());
    })
    .await
    .expect("the deterministic gates make progress");
}
