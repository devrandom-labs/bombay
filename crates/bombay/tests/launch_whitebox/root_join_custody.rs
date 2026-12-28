use crate::address::MailAddr;
use crate::launch::{
    InertCapabilities, LocalExecution, LocalRetirement, ObserveActionsWithRetirement,
    ObserveInertActions, OwnedTask, ReportedTask, SpawnError, keep_unread, spawn_local_execution,
    spawn_owned_with, spawn_root_with,
};
use crate::local::environment::{LocalEnvironment, LocalResidual, RetirementResources};
use crate::local::execution::{ActivationTasks, LocalRetirementRequest, OwnerCancellation};
use crate::local::ingress::StandardIngress;
use crate::local::settlement::ActionSettlementOf;
use crate::local::settlement::{CapabilityRetirement, CommitActions};
use crate::terminal::{
    ActorFailureAssessment, ActorNotificationReceipts, ActorRetirementReport, LocalOutcome,
    RetirementAssessment, RetirementNotificationError,
};
use crate::termination::TerminationPublication;
use crate::{ActorExecution, ActorExecutionOutcome, ActorSpace, observe};
use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorSettlements, EventLayer, Here,
    InitializationTurn, InterpretationProgress, MessageProtocol, Never, NoBirths, NoSends,
    SourceProgress, SourceSettlementCustody, Step, Stopped, User,
};
use behavior_actors::ShutdownRequested;
use bombay_engine::{ActionsOf, Completion, Driver};
use communication::Config;
use core::future::{Future, IntoFuture, pending};
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use std::any::Any;
use std::panic::resume_unwind;
use std::ptr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::Wake;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RootFinish {
    Stop,
    Cancel,
    Unpublished,
}
#[derive(Clone, Copy, Debug)]
enum ResultCustody {
    Retain,
    Surrender,
}
impl ResultCustody {
    async fn finish_root_cleanup<T>(
        self,
        receipt: JoinHandle<T>,
        release: oneshot::Sender<()>,
        released: &Weak<Vec<u8>>,
        verification: oneshot::Receiver<()>,
    ) {
        match self {
            ResultCustody::Retain => {
                let sent = release.send(());
                sent.expect("root cleanup remains owned");
                let result = receipt
                    .await
                    .expect("exact root receipt remains after wait drop");
                assert_eq!(released.strong_count(), 1);
                drop(result);
            }
            ResultCustody::Surrender => {
                drop(receipt);
                assert_eq!(released.strong_count(), 1);
                let sent = release.send(());
                sent.expect("receiverless cleanup remains owned");
                while released.strong_count() != 0 {
                    tokio::task::yield_now().await;
                }
            }
        }
        verification.await.expect("root oracles verified");
    }
}

struct RootState {
    values: Arc<Vec<u8>>,
    finish: RootFinish,
}
impl Behavior for RootState {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = EventLayer<ShutdownRequested, User<MailAddr, Never>>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;
    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(match self.finish {
            RootFinish::Unpublished => Actions::stop(),
            _ => Actions::cont(),
        })
    }
    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Owned(_) => Ok(Actions::stop()),
            EventLayer::Inner(user) => match user.message {},
        }
    }
}
struct RootCleanup<Descendants> {
    decisions: Arc<Mutex<Vec<Step<Never, Stopped>>>>,
    initializing: Option<(Option<oneshot::Sender<()>>, oneshot::Receiver<()>)>,
    retiring: Option<oneshot::Sender<()>>,
    release: oneshot::Receiver<()>,
    activation_tasks: ActivationTasks<<RootState as Behavior>::Event>,
    descendants: Descendants,
    descendant_report: ActorRetirementReport,
}
impl<Descendants: Send> CommitActions<RootState> for RootCleanup<Descendants> {
    type Retired = Descendants;
    async fn commit(
        &mut self,
        progress: &mut Option<
            InterpretationProgress<
                ActionsOf<RootState>,
                <RootState as BehaviorSettlements>::InterpretationCustody,
                ActionSettlementOf<RootState>,
            >,
        >,
    ) {
        if let Some((initializing, admitted)) = self.initializing.as_mut() {
            if let Some(initializing) = initializing.take() {
                let sent = initializing.send(());
                sent.expect("startup observer remains");
            }
            admitted
                .await
                .expect("initial action interpretation is explicitly admitted");
            drop(self.initializing.take());
        }
        if let Some(InterpretationProgress::Original(actions)) = progress.as_ref() {
            assert_eq!(actions.sends, NoSends);
            assert!(actions.creates.is_empty());
            self.decisions.lock().unwrap().push(actions.become_);
        }
        ActionsOf::<RootState>::interpret::<_, <RootState as Behavior>::Event, Here>(
            progress,
            &mut InertCapabilities,
        )
        .await;
    }
    async fn offer_next(
        &mut self,
        progress: &mut Option<
            SourceProgress<
                ActionSettlementOf<RootState>,
                <RootState as BehaviorSettlements>::SourceCustody,
            >,
        >,
    ) {
        <ActionSettlementOf<RootState> as SourceSettlementCustody<
            InertCapabilities,
            <RootState as Behavior>::Event,
        >>::prepare_source(progress);
        if let Some(SourceProgress::Offering(custody)) = progress {
            <ActionSettlementOf<RootState> as SourceSettlementCustody<
                InertCapabilities,
                <RootState as Behavior>::Event,
            >>::offer_next_to_source(custody, &mut InertCapabilities)
            .await;
        }
        <ActionSettlementOf<RootState> as SourceSettlementCustody<
            InertCapabilities,
            <RootState as Behavior>::Event,
        >>::finish_source(progress);
    }
    async fn next_local_event(
        &mut self,
    ) -> Result<<RootState as Behavior>::Event, tokio::task::JoinError> {
        pending().await
    }
    async fn receive_retirement(
        interpreter: &mut Option<Self>,
        received: &mut Option<CapabilityRetirement<<RootState as Behavior>::Event, Descendants>>,
    ) {
        if received.is_some() {
            return;
        }
        let Some(original) = interpreter.as_mut() else {
            return;
        };
        if let Some(retiring) = original.retiring.take() {
            let sent = retiring.send(());
            sent.expect("cleanup observer remains");
        }
        (&mut original.release)
            .await
            .expect("cleanup must explicitly finish");
        let original = interpreter
            .take()
            .expect("the owning retirement remains acquired");
        *received = Some(CapabilityRetirement {
            activation_tasks: original.activation_tasks,
            descendants: original.descendants,
            operation_failures: ActorFailureAssessment::Incomplete,
            descendant_report: original.descendant_report,
            terminal_report: None,
            retirement_failures: Vec::new(),
        });
    }
}
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
fn assert_root_retirement(
    outcome: &LocalOutcome<RootState, ()>,
    finish: RootFinish,
    allocation: usize,
    expected_descendant_report: ActorRetirementReport,
) {
    let ActorExecutionOutcome::Completed {
        behavior,
        residual,
        additional_failures,
        retirement_panics,
        completion,
    } = outcome
    else {
        panic!("complete actor state must survive")
    };
    assert!(additional_failures.is_empty());
    assert!(retirement_panics.is_empty());
    assert_eq!(behavior.values.as_slice(), [31, 37]);
    assert_eq!(behavior.finish, finish);
    assert_eq!(behavior.values.as_ptr() as usize, allocation);
    match (finish, completion) {
        (RootFinish::Stop | RootFinish::Unpublished, Completion::Stopped)
        | (
            RootFinish::Cancel,
            Completion::RetirementRequested(LocalRetirementRequest::OwnerCancellation(
                OwnerCancellation,
            )),
        ) => {}
        _ => panic!("the exact root retirement cause must survive"),
    }
    let LocalResidual::Retired {
        interpretation,
        source,
        settlements,
        received_interpretation,
        received_source,
        source_index,
        acquired_ingress,
        resources:
            RetirementResources {
                operation_failures,
                descendant_report,
                terminal_report,
                retirement_failures,
                ingress,
                activation_tasks,
                descendants,
                capability_failures,
                unread_owner_cancellation,
            },
    } = residual
    else {
        panic!("retirement keeps all ambient fields")
    };
    assert_eq!(*operation_failures, ActorFailureAssessment::Incomplete);
    assert_eq!(*descendant_report, expected_descendant_report);
    assert!(interpretation.is_none());
    assert!(source.is_none());
    assert!(received_interpretation.is_none());
    assert!(received_source.is_none());
    assert!(source_index.is_none());
    assert!(acquired_ingress.is_none());
    assert!(terminal_report.is_none());
    assert!(retirement_failures.is_empty());
    let expected = match finish {
        RootFinish::Cancel => 0,
        _ => 1,
    };
    assert_eq!(settlements.len(), expected);
    for (index, settlement) in settlements.iter().enumerate() {
        assert_eq!(settlement.sends, NoSends);
        assert!(settlement.creations.is_empty());
        match (finish, index, &settlement.become_) {
            (RootFinish::Unpublished | RootFinish::Stop, 0, Step::Stop(_)) => {}
            _ => panic!("exact fold sequence survives"),
        }
    }
    assert_eq!(ingress.control.len(), 0);
    assert_eq!(ingress.high.len(), 0);
    assert_eq!(ingress.normal.len(), 0);
    assert!(activation_tasks.is_empty());
    assert_eq!(*descendants, ());
    assert!(capability_failures.is_empty());
    assert!(unread_owner_cancellation.is_none());
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "the held cleanup trace proves actual join ordering and complete native custody for retain and surrender policies"
)]
async fn root_join_receipt_preserves_exact_outcome_through_cleanup() {
    for finish in [
        RootFinish::Stop,
        RootFinish::Cancel,
        RootFinish::Unpublished,
    ] {
        for custody in [ResultCustody::Retain, ResultCustody::Surrender] {
            let addresses = ActorSpace::new();
            let bytes = vec![31, 37];
            let allocation = bytes.as_ptr() as usize;
            let values = Arc::new(bytes);
            let released_root = Arc::downgrade(&values);
            let decisions = Arc::new(Mutex::new(Vec::new()));
            let interpreted = decisions.clone();
            let (initializing, initialization) = oneshot::channel();
            let (admit, admitted) = oneshot::channel();
            let (retiring, retirement) = oneshot::channel();
            let (release, released) = oneshot::channel();
            let LocalExecution {
                cancellation: authority,
                startup,
                control,
                task,
                termination_notification,
            } = spawn_local_execution::<RootState, _, StandardIngress, _, _, _>(
                addresses.clone(),
                Config::new(2),
                MailAddr::APPLICATION_ROOT,
                RootState { values, finish },
                |_, _, _, _| RootCleanup {
                    decisions: interpreted,
                    initializing: Some((Some(initializing), admitted)),
                    retiring: Some(retiring),
                    release: released,
                    activation_tasks: ActivationTasks::new(),
                    descendants: (),
                    descendant_report: ActorRetirementReport::new(
                        RetirementAssessment::Established,
                        ActorFailureAssessment::NoFailuresFound,
                    ),
                },
                |environment| {
                    let (publication, startup) = oneshot::channel();
                    let control = environment.shutdown_control();
                    let environment = environment.publish_with(move |actor| {
                        drop(publication.send(actor));
                    });
                    (environment, startup, control)
                },
            );
            let authority = match finish {
                RootFinish::Cancel => {
                    drop(authority);
                    None
                }
                _ => Some(authority),
            };
            initialization.await.expect("initial actions admitted");
            assert!(addresses.resolve(&MailAddr::APPLICATION_ROOT).is_none());
            let sent = admit.send(());
            sent.expect("the original actor remains owned");
            let startup = match finish {
                RootFinish::Cancel | RootFinish::Unpublished => Some(startup),
                RootFinish::Stop => {
                    let actor = startup.await.expect("continuing root is published");
                    let control = control.upgrade().expect("the actor owns control");
                    let sent = control.send(EventLayer::Owned(ShutdownRequested));
                    sent.expect("the root accepts shutdown");
                    drop(actor);
                    None
                }
            };
            retirement.await.expect("actual root cleanup begins");
            let expected_decisions = match finish {
                RootFinish::Stop => vec![Step::Continue, Step::Stop(Stopped)],
                RootFinish::Cancel => vec![Step::Continue],
                RootFinish::Unpublished => vec![Step::Stop(Stopped)],
            };
            assert_eq!(*decisions.lock().unwrap(), expected_decisions);
            let (verified, verification) = oneshot::channel();
            let mut receipt = tokio::spawn(async move {
                let outcome = task.await.expect("actor joined");
                let notification = termination_notification
                    .await
                    .expect("the actual first producer transferred");
                notification.expect("the first publication succeeded");
                let startup_rejection = match startup {
                    Some(startup) => Some(startup.await.expect_err("root unpublished")),
                    None => None,
                };
                assert_root_retirement(
                    &outcome,
                    finish,
                    allocation,
                    ActorRetirementReport::new(
                        RetirementAssessment::Established,
                        ActorFailureAssessment::NoFailuresFound,
                    ),
                );
                let notified = verified.send(());
                notified.expect("the root oracle receiver remains");
                (outcome, startup_rejection)
            });
            let mut waiting = Box::pin(&mut receipt);
            let polled = waiting
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()));
            assert!(matches!(polled, Poll::Pending));
            drop(waiting);
            assert_eq!(released_root.strong_count(), 1);
            custody
                .finish_root_cleanup(receipt, release, &released_root, verification)
                .await;
            assert_eq!(released_root.strong_count(), 0);
            assert!(addresses.resolve(&MailAddr::APPLICATION_ROOT).is_none());
            drop(authority);
        }
    }
}
enum NotificationWake {
    Return,
    Unwind(Box<dyn Any + Send>),
}

struct TerminationWaiter {
    publication: Mutex<Option<NotificationWake>>,
    attempts: AtomicUsize,
}

impl Wake for TerminationWaiter {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        let publication = self.publication.lock().unwrap().take();
        match publication {
            Some(NotificationWake::Return) | None => {}
            Some(NotificationWake::Unwind(original)) => resume_unwind(original),
        }
    }
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "the matched notification traces retain the original panic payload and complete native actor retirement"
)]
async fn termination_notification_preserves_original_native_retirement() {
    for notification in [
        NotificationWake::Return,
        NotificationWake::Unwind(Box::new(Arc::new(vec![43_u8, 47]))),
    ] {
        let addresses = ActorSpace::new();
        let values = Arc::new(vec![31, 37]);
        let allocation = values.as_ptr() as usize;
        let original_state = Arc::downgrade(&values);
        let decisions = Arc::new(Mutex::new(Vec::new()));
        let interpreted = decisions.clone();
        let (admit, admitted) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let LocalExecution {
            cancellation: authority,
            startup,
            control,
            task,
            termination_notification,
        } = spawn_local_execution::<RootState, _, StandardIngress, _, _, _>(
            addresses.clone(),
            Config::new(2),
            MailAddr::APPLICATION_ROOT,
            RootState {
                values,
                finish: RootFinish::Stop,
            },
            |_, _, _, _| RootCleanup {
                decisions: interpreted,
                initializing: Some((None, admitted)),
                retiring: None,
                release: released,
                activation_tasks: ActivationTasks::new(),
                descendants: (),
                descendant_report: ActorRetirementReport::new(
                    RetirementAssessment::Established,
                    ActorFailureAssessment::NoFailuresFound,
                ),
            },
            |environment| {
                let (publication, startup) = oneshot::channel();
                let control = environment.shutdown_control();
                let environment = environment.publish_with(move |actor| {
                    drop(publication.send(actor));
                });
                (environment, startup, control)
            },
        );
        let sent = admit.send(());
        sent.expect("the original startup remains owned");
        let actor = startup.await.expect("the root is active");
        let expected_panic = match &notification {
            NotificationWake::Return => None,
            NotificationWake::Unwind(payload) => {
                let original = payload
                    .downcast_ref::<Arc<Vec<u8>>>()
                    .expect("the original observer payload");
                Some((Arc::downgrade(original), ptr::from_ref(payload.as_ref())))
            }
        };
        let waiter = Arc::new(TerminationWaiter {
            publication: Mutex::new(Some(notification)),
            attempts: AtomicUsize::new(0),
        });
        let waker = Waker::from(waiter.clone());
        let mut termination = Box::pin(actor.termination());
        let registered = termination.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(matches!(registered, Poll::Pending));
        let control = control
            .upgrade()
            .expect("the exact root retains its control");
        let accepted = control.send(EventLayer::Owned(ShutdownRequested));
        accepted.expect("the exact shutdown is accepted");
        let released = release.send(());
        released.expect("the owning retirement remains waiting");
        let joined = task.await;
        assert_eq!(
            original_state.strong_count(),
            1,
            "termination notification must conserve the original acquired native actor state"
        );
        let outcome = joined.expect("notification cannot erase the native joined result");
        assert_root_retirement(
            &outcome,
            RootFinish::Stop,
            allocation,
            ActorRetirementReport::new(
                RetirementAssessment::Established,
                ActorFailureAssessment::NoFailuresFound,
            ),
        );
        let notification = termination_notification
            .await
            .expect("the actual first producer transferred");
        let terminated = termination.await;
        assert_eq!(terminated, Ok(behavior_actors::Exit::Normal));
        assert_eq!(waiter.attempts.load(Ordering::SeqCst), 1);
        assert_eq!(
            *decisions.lock().unwrap(),
            [Step::Continue, Step::Stop(Stopped)]
        );
        assert!(addresses.resolve(&MailAddr::APPLICATION_ROOT).is_none());
        match (expected_panic, notification) {
            (None, Ok(())) => {}
            (
                Some((original, identity)),
                Err(RetirementNotificationError::Panicked { payload }),
            ) => {
                assert!(ptr::eq(ptr::from_ref(payload.as_ref()), identity));
                assert_eq!(original.strong_count(), 1);
                drop(payload);
                assert_eq!(original.strong_count(), 0);
            }
            _ => {
                panic!("the exact publication result must survive alongside the native result")
            }
        }
        let replayed = actor.termination().await;
        assert_eq!(replayed, terminated);
        assert_eq!(waiter.attempts.load(Ordering::SeqCst), 1);
        drop((outcome, actor, control, authority));
        assert_eq!(original_state.strong_count(), 0);
    }
}
#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one held-task trace proves settlement ordering, cancelled borrowing waits, and complete native and notification custody"
)]
async fn termination_notification_waits_for_owned_task_settlement_and_survives_wait_cancellation() {
    let values = Arc::new(vec![31, 37]);
    let allocation = values.as_ptr() as usize;
    let original_state = Arc::downgrade(&values);
    let original_panic = Arc::new(vec![53_u8, 59]);
    let retained_panic = Arc::downgrade(&original_panic);
    let payload: Box<dyn Any + Send> = Box::new(original_panic);
    let identity = ptr::from_ref(payload.as_ref());
    let (complete, completed) = oneshot::channel();
    let joined_work = Arc::new(AtomicUsize::new(0));
    let settled_work = joined_work.clone();
    let mut activation_tasks = ActivationTasks::new();
    activation_tasks.spawn(async move {
        completed.await.expect("the actual owned task remains held");
        settled_work.fetch_add(1, Ordering::SeqCst);
        Ok(())
    });
    let decisions = Arc::new(Mutex::new(Vec::new()));
    let interpreted = decisions.clone();
    let (admit, admitted) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let LocalExecution {
        cancellation: authority,
        startup,
        control,
        task,
        termination_notification,
    } = spawn_local_execution::<RootState, _, StandardIngress, _, _, _>(
        ActorSpace::new(),
        Config::new(2),
        MailAddr::APPLICATION_ROOT,
        RootState {
            values,
            finish: RootFinish::Stop,
        },
        |_, _, _, _| RootCleanup {
            decisions: interpreted,
            initializing: Some((None, admitted)),
            retiring: None,
            release: released,
            activation_tasks,
            descendants: (),
            descendant_report: ActorRetirementReport::new(
                RetirementAssessment::Established,
                ActorFailureAssessment::NoFailuresFound,
            ),
        },
        |environment| {
            let (publication, startup) = oneshot::channel();
            let control = environment.shutdown_control();
            let environment = environment.publish_with(move |actor| {
                drop(publication.send(actor));
            });
            (environment, startup, control)
        },
    );
    let admitted = admit.send(());
    admitted.expect("startup remains owned");
    let actor = startup.await.expect("the exact root is active");
    let waiter = Arc::new(TerminationWaiter {
        publication: Mutex::new(Some(NotificationWake::Unwind(payload))),
        attempts: AtomicUsize::new(0),
    });
    let waker = Waker::from(waiter.clone());
    let mut registered = Box::pin(actor.termination());
    let initial = registered.as_mut().poll(&mut Context::from_waker(&waker));
    assert!(matches!(initial, Poll::Pending));
    let control = control.upgrade().expect("the exact actor retains control");
    let sent = control.send(EventLayer::Owned(ShutdownRequested));
    sent.expect("the exact actor accepts shutdown");
    let released = release.send(());
    released.expect("capability retirement remains owned");
    let terminated = actor.termination().await;
    assert_eq!(terminated, Ok(behavior_actors::Exit::Normal));
    let mut owned = Some(OwnedTask {
        task: Some(task),
        cancellation: authority,
        termination_notification,
    });
    let mut native = None;
    let mut notification = None;
    let mut waiting = Box::pin(OwnedTask::receive_finish(
        &mut owned,
        &mut native,
        &mut notification,
    ));
    let first_wait = waiting
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()));
    assert!(matches!(first_wait, Poll::Pending));
    drop(waiting);
    assert!(owned.is_some());
    assert!(native.is_none());
    assert!(notification.is_none());
    assert_eq!(joined_work.load(Ordering::SeqCst), 0);
    assert_eq!(original_state.strong_count(), 1);
    assert_eq!(retained_panic.strong_count(), 1);
    let released = complete.send(());
    released.expect("the actual owned task remains held after the wait is cancelled");
    OwnedTask::receive_finish(&mut owned, &mut native, &mut notification).await;
    assert!(owned.is_none());
    assert_eq!(joined_work.load(Ordering::SeqCst), 1);
    let outcome = native
        .take()
        .expect("the actual native join is acquired")
        .expect("the native actor state survives");
    assert_root_retirement(
        &outcome,
        RootFinish::Stop,
        allocation,
        ActorRetirementReport::new(
            RetirementAssessment::Established,
            ActorFailureAssessment::NoFailuresFound,
        ),
    );
    assert_eq!(
        *decisions.lock().unwrap(),
        [Step::Continue, Step::Stop(Stopped)]
    );
    let Err(RetirementNotificationError::Panicked { payload }) = notification
        .as_ref()
        .expect("the actual first receipt is acquired")
    else {
        panic!("the original notification panic survives the join");
    };
    assert!(ptr::eq(ptr::from_ref(payload.as_ref()), identity));
    OwnedTask::receive_finish(&mut owned, &mut native, &mut notification).await;
    assert!(native.is_none());
    assert_eq!(waiter.attempts.load(Ordering::SeqCst), 1);
    drop(notification);
    assert_eq!(retained_panic.strong_count(), 0);
    drop((registered, outcome, actor, control));
    assert_eq!(original_state.strong_count(), 0);
}

enum GuardRetirement {
    Cancel,
    Unwind(Box<dyn Any + Send>),
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "the matched guard cancellation and unwind traces retain each actual join cause and notification payload"
)]
async fn termination_notification_survives_actual_terminal_guard_cancellation_and_unwind() {
    for guard in [
        GuardRetirement::Cancel,
        GuardRetirement::Unwind(Box::new(vec![61_u8, 67])),
    ] {
        let addresses = ActorSpace::new();
        let values = Arc::new(vec![31, 37]);
        let original_state = Arc::downgrade(&values);
        let panic = Arc::new(vec![71_u8, 73]);
        let original_panic = Arc::downgrade(&panic);
        let payload: Box<dyn Any + Send> = Box::new(panic);
        let identity = ptr::from_ref(payload.as_ref());
        let (publisher, termination) = observe::pair();
        let (report, selected) = oneshot::channel();
        drop(report);
        let (notification_publication, notification_receipt) = oneshot::channel();
        let (_authority, cancellation) = oneshot::channel();
        let decisions = Arc::new(Mutex::new(Vec::new()));
        let interpreted = decisions.clone();
        let environment = LocalEnvironment::<RootState, _, StandardIngress>::prepare(
            MailAddr::APPLICATION_ROOT,
            addresses.clone(),
            Config::new(2),
            termination,
            cancellation,
            |_, _, _| {
                ObserveInertActions(move |actions: &ActionsOf<RootState>| {
                    assert_eq!(actions.sends, NoSends);
                    assert!(actions.creates.is_empty());
                    interpreted.lock().unwrap().push(actions.become_);
                })
            },
        );
        let (publication, startup) = oneshot::channel();
        let environment = environment.publish_with(move |actor| {
            drop(publication.send(actor));
        });
        let retirement = LocalRetirement::<RootState>::new(
            TerminationPublication::new(publisher, selected),
            notification_publication,
        );
        let execution = ActorExecution::new(
            Driver::new(
                RootState {
                    values,
                    finish: RootFinish::Stop,
                },
                environment,
            ),
            retirement,
        );
        let (release, released) = oneshot::channel();
        let expected_guard = match &guard {
            GuardRetirement::Cancel => (behavior_actors::Crash::Cancelled, None),
            GuardRetirement::Unwind(payload) => (
                behavior_actors::Crash::Panicked,
                Some(ptr::from_ref(payload.as_ref())),
            ),
        };
        let task = tokio::spawn(async move {
            let mut execution = Box::pin(execution.run());
            let active = execution
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()));
            assert!(matches!(active, Poll::Pending));
            released
                .await
                .expect("the outside guard gate remains owned");
            match guard {
                GuardRetirement::Cancel => pending::<()>().await,
                GuardRetirement::Unwind(payload) => resume_unwind(payload),
            }
            drop(execution);
        });
        let task_id = task.id();
        let actor = startup
            .await
            .expect("the actual actor is active before guard retirement");
        let waiter = Arc::new(TerminationWaiter {
            publication: Mutex::new(Some(NotificationWake::Unwind(payload))),
            attempts: AtomicUsize::new(0),
        });
        let waker = Waker::from(waiter.clone());
        let mut termination = Box::pin(actor.termination());
        let registered = termination.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(matches!(registered, Poll::Pending));
        if expected_guard.1.is_none() {
            task.abort();
        } else {
            let released = release.send(());
            released.expect("the outside unwind gate remains owned");
        }
        let error = task
            .await
            .expect_err("the actual terminal guard preserves native cancellation or unwind");
        assert_eq!(error.id(), task_id);
        match expected_guard.1 {
            None => assert!(error.is_cancelled()),
            Some(identity) => {
                assert!(error.is_panic());
                let original = error.into_panic();
                assert!(ptr::eq(ptr::from_ref(original.as_ref()), identity));
                drop(original);
            }
        }
        let notification = notification_receipt
            .await
            .expect("the guard transfers the exact publication cause");
        let Err(RetirementNotificationError::Panicked { payload }) = notification else {
            panic!("the guard's acquired notification cause is retained independently");
        };
        assert!(ptr::eq(ptr::from_ref(payload.as_ref()), identity));
        assert_eq!(original_panic.strong_count(), 1);
        let terminated = termination.await;
        assert_eq!(terminated, Err(expected_guard.0));
        let replayed = actor.termination().await;
        assert_eq!(replayed, terminated);
        assert_eq!(waiter.attempts.load(Ordering::SeqCst), 1);
        assert_eq!(original_state.strong_count(), 0);
        assert_eq!(*decisions.lock().unwrap(), [Step::Continue]);
        assert!(addresses.resolve(&MailAddr::APPLICATION_ROOT).is_none());
        drop(payload);
        assert_eq!(original_panic.strong_count(), 0);
    }
}
struct RefusedNotification {
    original: Arc<Vec<u8>>,
    joined_tasks: Arc<AtomicUsize>,
    disposal: Arc<Mutex<Vec<usize>>>,
    disposal_panic: Option<Box<dyn Any + Send>>,
}

impl Drop for RefusedNotification {
    fn drop(&mut self) {
        self.disposal
            .lock()
            .unwrap()
            .push(self.joined_tasks.load(Ordering::SeqCst));
        assert_eq!(self.original.as_slice(), [79, 83]);
        if let Some(payload) = self.disposal_panic.take() {
            resume_unwind(payload);
        }
    }
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "the held-task and destructor trace proves receiver abandonment cannot dispose the original cause before settlement"
)]
async fn termination_notification_receiver_abandonment_cannot_preempt_owned_task_settlement() {
    let values = Arc::new(vec![31, 37]);
    let original_state = Arc::downgrade(&values);
    let original = Arc::new(vec![79_u8, 83]);
    let refused_original = Arc::downgrade(&original);
    let disposal_cause = Arc::new(vec![89_u8, 97]);
    let disposal_original = Arc::downgrade(&disposal_cause);
    let disposal_panic: Box<dyn Any + Send> = Box::new(disposal_cause);
    let disposal_identity = ptr::from_ref(disposal_panic.as_ref());
    let joined_tasks = Arc::new(AtomicUsize::new(0));
    let disposal = Arc::new(Mutex::new(Vec::new()));
    let payload = Box::new(RefusedNotification {
        original,
        joined_tasks: joined_tasks.clone(),
        disposal: disposal.clone(),
        disposal_panic: Some(disposal_panic),
    });
    let (complete, completed) = oneshot::channel();
    let settled_tasks = joined_tasks.clone();
    let mut activation_tasks = ActivationTasks::new();
    activation_tasks.spawn(async move {
        completed
            .await
            .expect("the original owned task remains held");
        settled_tasks.fetch_add(1, Ordering::SeqCst);
        Ok(())
    });
    let decisions = Arc::new(Mutex::new(Vec::new()));
    let interpreted = decisions.clone();
    let (admit, admitted) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let LocalExecution {
        cancellation: authority,
        startup,
        control,
        mut task,
        termination_notification,
    } = spawn_local_execution::<RootState, _, StandardIngress, _, _, _>(
        ActorSpace::new(),
        Config::new(2),
        MailAddr::APPLICATION_ROOT,
        RootState {
            values,
            finish: RootFinish::Stop,
        },
        |_, _, _, _| RootCleanup {
            decisions: interpreted,
            initializing: Some((None, admitted)),
            retiring: None,
            release: released,
            activation_tasks,
            descendants: (),
            descendant_report: ActorRetirementReport::new(
                RetirementAssessment::Established,
                ActorFailureAssessment::NoFailuresFound,
            ),
        },
        |environment| {
            let (publication, startup) = oneshot::channel();
            let control = environment.shutdown_control();
            let environment = environment.publish_with(move |actor| {
                drop(publication.send(actor));
            });
            (environment, startup, control)
        },
    );
    let sent = admit.send(());
    sent.expect("startup remains owned");
    let actor = startup.await.expect("the original actor is active");
    let waiter = Arc::new(TerminationWaiter {
        publication: Mutex::new(Some(NotificationWake::Unwind(payload))),
        attempts: AtomicUsize::new(0),
    });
    let waker = Waker::from(waiter.clone());
    let mut registered = Box::pin(actor.termination());
    let initial = registered.as_mut().poll(&mut Context::from_waker(&waker));
    assert!(matches!(initial, Poll::Pending));
    drop(termination_notification);
    let control = control
        .upgrade()
        .expect("the exact actor retains its control");
    let sent = control.send(EventLayer::Owned(ShutdownRequested));
    sent.expect("the exact actor accepts shutdown");
    let released = release.send(());
    released.expect("capability retirement remains held");
    let terminated = actor.termination().await;
    assert_eq!(terminated, Ok(behavior_actors::Exit::Normal));
    assert!(
        disposal.lock().unwrap().is_empty(),
        "a refused original cannot be disposed before owned-task settlement"
    );
    assert_eq!(joined_tasks.load(Ordering::SeqCst), 0);
    assert_eq!(refused_original.strong_count(), 1);
    assert_eq!(original_state.strong_count(), 1);
    let joined = Pin::new(&mut task).poll(&mut Context::from_waker(Waker::noop()));
    assert!(matches!(joined, Poll::Pending));
    let released = complete.send(());
    released.expect("the original activation task survives receiver abandonment");
    let task_id = task.id();
    let error = match task.await {
        Err(error) => error,
        Ok(outcome) => {
            drop(outcome);
            panic!("explicit disposal must retain its actual later destructor panic");
        }
    };
    assert_eq!(error.id(), task_id);
    assert!(error.is_panic());
    assert_eq!(joined_tasks.load(Ordering::SeqCst), 1);
    assert_eq!(*disposal.lock().unwrap(), [1]);
    assert_eq!(refused_original.strong_count(), 0);
    assert_eq!(original_state.strong_count(), 0);
    let original = error.into_panic();
    assert!(ptr::eq(ptr::from_ref(original.as_ref()), disposal_identity));
    assert_eq!(disposal_original.strong_count(), 1);
    assert_eq!(
        *decisions.lock().unwrap(),
        [Step::Continue, Step::Stop(Stopped)]
    );
    let replay = actor.termination().await;
    assert_eq!(replay, terminated);
    assert_eq!(waiter.attempts.load(Ordering::SeqCst), 1);
    drop((original, authority, registered, actor, control));
    assert_eq!(disposal_original.strong_count(), 0);
}
#[derive(Clone, Copy)]
enum RetirementDestinations {
    Native,
    Notification,
    Both,
}

struct CoexistingRetirementWaiter {
    attempts: AtomicUsize,
}

impl Wake for CoexistingRetirementWaiter {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        panic!("an occupied receiving destination cannot register a producer waiter");
    }
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "the complete occupied-destination matrix proves unchanged custody before join and resumed acquisition after join"
)]
async fn termination_notification_preserves_coexisting_destinations_before_actual_actor_join() {
    for destinations in [
        RetirementDestinations::Native,
        RetirementDestinations::Notification,
        RetirementDestinations::Both,
    ] {
        let other_values = Arc::new(vec![31, 37]);
        let other_allocation = other_values.as_ptr() as usize;
        let other_state = Arc::downgrade(&other_values);
        let unrelated = spawn_root_with(
            ActorSpace::new(),
            Config::new(2),
            MailAddr(281),
            RootState {
                values: other_values,
                finish: RootFinish::Unpublished,
            },
            |_, _, _, _| {
                ObserveInertActions(|actions: &ActionsOf<RootState>| {
                    assert_eq!(actions.sends, NoSends);
                    assert!(actions.creates.is_empty());
                    assert!(matches!(actions.become_, Step::Stop(Stopped)));
                })
            },
        )
        .await;
        let Err(SpawnError::Unpublished {
            outcome: other_native,
            termination_notification: other_notification,
            retirement_report: other_report,
        }) = unrelated
        else {
            drop(unrelated);
            panic!("the unrelated actor's actual original retirement remains owned");
        };
        assert_root_retirement(
            &other_native,
            RootFinish::Unpublished,
            other_allocation,
            ActorRetirementReport::new(
                RetirementAssessment::NotEstablished,
                ActorFailureAssessment::Incomplete,
            ),
        );
        assert_eq!(
            other_report,
            ActorRetirementReport::new(
                RetirementAssessment::NotEstablished,
                ActorFailureAssessment::Incomplete
            )
        );
        let (mut native, mut notification) = match destinations {
            RetirementDestinations::Native => {
                other_notification.expect("the unrelated actual publication succeeded");
                (Some(Ok(other_native)), None)
            }
            RetirementDestinations::Notification => {
                drop(other_native);
                (None, Some(other_notification))
            }
            RetirementDestinations::Both => (Some(Ok(other_native)), Some(other_notification)),
        };
        let values = Arc::new(vec![31, 37]);
        let allocation = values.as_ptr() as usize;
        let original_state = Arc::downgrade(&values);
        let panic = Arc::new(vec![101_u8, 103]);
        let original_panic = Arc::downgrade(&panic);
        let payload: Box<dyn Any + Send> = Box::new(panic);
        let identity = ptr::from_ref(payload.as_ref());
        let decisions = Arc::new(Mutex::new(Vec::new()));
        let interpreted = decisions.clone();
        let (admit, admitted) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let LocalExecution {
            cancellation: authority,
            startup,
            control,
            task,
            termination_notification,
        } = spawn_local_execution::<RootState, _, StandardIngress, _, _, _>(
            ActorSpace::new(),
            Config::new(2),
            MailAddr::APPLICATION_ROOT,
            RootState {
                values,
                finish: RootFinish::Stop,
            },
            |_, _, _, _| RootCleanup {
                decisions: interpreted,
                initializing: Some((None, admitted)),
                retiring: None,
                release: released,
                activation_tasks: ActivationTasks::new(),
                descendants: (),
                descendant_report: ActorRetirementReport::new(
                    RetirementAssessment::Established,
                    ActorFailureAssessment::NoFailuresFound,
                ),
            },
            |environment| {
                let (publication, startup) = oneshot::channel();
                let control = environment.shutdown_control();
                let environment = environment.publish_with(move |actor| {
                    drop(publication.send(actor));
                });
                (environment, startup, control)
            },
        );
        let admitted = admit.send(());
        admitted.expect("the real actor startup remains owned");
        let actor = startup.await.expect("the exact producer is active");
        let waiter = Arc::new(TerminationWaiter {
            publication: Mutex::new(Some(NotificationWake::Unwind(payload))),
            attempts: AtomicUsize::new(0),
        });
        let waker = Waker::from(waiter.clone());
        let mut termination = Box::pin(actor.termination());
        let registered = termination.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(matches!(registered, Poll::Pending));
        let mut owned = Some(OwnedTask {
            task: Some(task),
            cancellation: authority,
            termination_notification,
        });
        let blocked = Arc::new(CoexistingRetirementWaiter {
            attempts: AtomicUsize::new(0),
        });
        let waker = Waker::from(blocked.clone());
        let mut receiving = Box::pin(OwnedTask::receive_finish(
            &mut owned,
            &mut native,
            &mut notification,
        ));
        let admission = receiving.as_mut().poll(&mut Context::from_waker(&waker));
        drop(receiving);
        assert!(
            matches!(admission, Poll::Ready(())),
            "occupied destinations must refuse acquisition without polling either producer"
        );
        assert!(
            owned
                .as_ref()
                .expect("the exact owner remains retained")
                .task
                .is_some()
        );
        let mut retiring = Box::pin(OwnedTask::receive_retirement(
            &mut owned,
            &mut native,
            &mut notification,
        ));
        let refused_retirement = retiring.as_mut().poll(&mut Context::from_waker(&waker));
        drop(retiring);
        assert!(matches!(refused_retirement, Poll::Ready(())));
        assert!(
            owned
                .as_ref()
                .expect("the original owner remains")
                .cancellation
                .sender
                .is_some()
        );

        match destinations {
            RetirementDestinations::Native | RetirementDestinations::Both => {
                let original = native
                    .as_ref()
                    .expect("the unrelated native slot remains")
                    .as_ref()
                    .unwrap_or_else(|_| panic!("the unrelated native result is unchanged"));
                assert_root_retirement(
                    original,
                    RootFinish::Unpublished,
                    other_allocation,
                    ActorRetirementReport::new(
                        RetirementAssessment::NotEstablished,
                        ActorFailureAssessment::Incomplete,
                    ),
                );
                assert_eq!(other_state.strong_count(), 1);
            }
            RetirementDestinations::Notification => assert!(native.is_none()),
        }
        match destinations {
            RetirementDestinations::Notification | RetirementDestinations::Both => {
                assert!(matches!(notification, Some(Ok(()))));
            }
            RetirementDestinations::Native => assert!(notification.is_none()),
        }
        assert_eq!(blocked.attempts.load(Ordering::SeqCst), 0);
        assert_eq!(waiter.attempts.load(Ordering::SeqCst), 0);
        assert_eq!(original_state.strong_count(), 1);
        drop(native.take());
        drop(notification.take());
        assert_eq!(other_state.strong_count(), 0);
        let control = control
            .upgrade()
            .expect("the exact actor's control remains live");
        let sent = control.send(EventLayer::Owned(ShutdownRequested));
        sent.expect("the exact actor accepts shutdown after occupied slots are cleared");
        let released = release.send(());
        released.expect("the original capability retirement remains held");
        OwnedTask::receive_finish(&mut owned, &mut native, &mut notification).await;
        assert!(owned.is_none());
        let outcome = native
            .as_ref()
            .expect("the actual native result is acquired")
            .as_ref()
            .unwrap_or_else(|_| panic!("early receipt polling cannot erase native actor custody"));
        assert_root_retirement(
            outcome,
            RootFinish::Stop,
            allocation,
            ActorRetirementReport::new(
                RetirementAssessment::Established,
                ActorFailureAssessment::NoFailuresFound,
            ),
        );
        let Err(RetirementNotificationError::Panicked { payload }) = notification
            .as_ref()
            .expect("the actual first result is acquired")
        else {
            panic!("the original first publication cause remains separately owned");
        };
        assert!(ptr::eq(ptr::from_ref(payload.as_ref()), identity));
        let terminated = termination.await;
        assert_eq!(terminated, Ok(behavior_actors::Exit::Normal));
        assert_eq!(blocked.attempts.load(Ordering::SeqCst), 0);
        assert_eq!(waiter.attempts.load(Ordering::SeqCst), 1);
        assert_eq!(
            *decisions.lock().unwrap(),
            [Step::Continue, Step::Stop(Stopped)]
        );
        OwnedTask::receive_finish(&mut owned, &mut native, &mut notification).await;
        drop((native, notification, actor, control));
        assert_eq!(original_state.strong_count(), 0);
        assert_eq!(original_panic.strong_count(), 0);
    }
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "the complete occupied-destination matrix proves reported join ordering and preserves both real notification stages"
)]
async fn termination_notification_preserves_coexisting_destinations_before_actual_reported_join() {
    for destinations in [
        RetirementDestinations::Native,
        RetirementDestinations::Notification,
        RetirementDestinations::Both,
    ] {
        let other_values = Arc::new(vec![31, 37]);
        let other_state = Arc::downgrade(&other_values);
        let mut unrelated = spawn_owned_with(
            ActorSpace::new(),
            Config::new(2),
            MailAddr(283),
            RootState {
                values: other_values,
                finish: RootFinish::Unpublished,
            },
            |_, _, _, _| ObserveActionsWithRetirement {
                observe: |actions: &ActionsOf<RootState>| {
                    assert_eq!(actions.sends, NoSends);
                    assert!(actions.creates.is_empty());
                    assert!(matches!(actions.become_, Step::Stop(Stopped)));
                },
                retirement: (),
            },
        )
        .await
        .expect("the unrelated exact child is privately committed");
        unrelated.acknowledge_binding();
        let (other_publisher, other_report) = observe::pair();
        let (other_native, other_notification) =
            ReportedTask::report(unrelated.task, other_publisher, Box::new(keep_unread))
                .finish()
                .await;
        other_native
            .expect("the actual unrelated disposal joined")
            .expect("the actual unrelated actor joined");
        assert_eq!(
            other_state.strong_count(),
            0,
            "the reported join disposes the unrelated native outcome"
        );
        let other_report = other_report.await;
        assert_eq!(
            other_report,
            ActorRetirementReport::new(
                RetirementAssessment::NotEstablished,
                ActorFailureAssessment::Incomplete
            )
        );
        let (mut native, mut notification) = match destinations {
            RetirementDestinations::Native => {
                let other_notification = other_notification
                    .expect("the unrelated complete notification product transferred");
                other_notification
                    .termination
                    .expect("the unrelated actual termination publication succeeded");
                other_notification
                    .retirement
                    .expect("the unrelated actual joined report publication succeeded");
                (Some(Ok(Ok(()))), None)
            }
            RetirementDestinations::Notification => (None, Some(other_notification)),
            RetirementDestinations::Both => (Some(Ok(Ok(()))), Some(other_notification)),
        };
        let values = Arc::new(vec![31, 37]);
        let original_state = Arc::downgrade(&values);
        let panic = Arc::new(vec![107_u8, 109]);
        let original_panic = Arc::downgrade(&panic);
        let payload: Box<dyn Any + Send> = Box::new(panic);
        let identity = ptr::from_ref(payload.as_ref());
        let decisions = Arc::new(Mutex::new(Vec::new()));
        let interpreted = decisions.clone();
        let mut actor = spawn_owned_with(
            ActorSpace::new(),
            Config::new(2),
            MailAddr(293),
            RootState {
                values,
                finish: RootFinish::Stop,
            },
            |_, _, _, _| ObserveActionsWithRetirement {
                observe: move |actions: &ActionsOf<RootState>| {
                    assert_eq!(actions.sends, NoSends);
                    assert!(actions.creates.is_empty());
                    interpreted.lock().unwrap().push(actions.become_);
                },
                retirement: (),
            },
        )
        .await
        .expect("the exact producer child is privately committed");
        actor.acknowledge_binding();
        let waiter = Arc::new(TerminationWaiter {
            publication: Mutex::new(Some(NotificationWake::Unwind(payload))),
            attempts: AtomicUsize::new(0),
        });
        let waker = Waker::from(waiter.clone());
        let mut termination = Box::pin(actor.actor.termination());
        let registered = termination.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(matches!(registered, Poll::Pending));
        let (retirement_publisher, retirement_report) = observe::pair();
        let mut owned = Some(ReportedTask::report(
            actor.task,
            retirement_publisher,
            Box::new(keep_unread),
        ));
        let blocked = Arc::new(CoexistingRetirementWaiter {
            attempts: AtomicUsize::new(0),
        });
        let waker = Waker::from(blocked.clone());
        let mut receiving = Box::pin(ReportedTask::receive_retirement(
            &mut owned,
            &mut native,
            &mut notification,
        ));
        let admission = receiving.as_mut().poll(&mut Context::from_waker(&waker));
        drop(receiving);
        assert!(
            matches!(admission, Poll::Ready(())),
            "occupied destinations cannot request retirement or poll either producer"
        );
        assert!(
            owned
                .as_ref()
                .expect("the exact reported owner remains")
                .task
                .is_some()
        );
        assert!(
            owned
                .as_ref()
                .expect("the original reported owner remains")
                .cancellation
                .sender
                .is_some()
        );

        match destinations {
            RetirementDestinations::Native | RetirementDestinations::Both => {
                assert!(
                    matches!(native, Some(Ok(Ok(())))),
                    "the unrelated occupied join result stays in place"
                );
            }
            RetirementDestinations::Notification => assert!(native.is_none()),
        }
        match destinations {
            RetirementDestinations::Notification | RetirementDestinations::Both => {
                assert!(matches!(
                    notification,
                    Some(Ok(ActorNotificationReceipts {
                        termination: Ok(()),
                        retirement: Ok(())
                    }))
                ));
            }
            RetirementDestinations::Native => assert!(notification.is_none()),
        }
        assert_eq!(blocked.attempts.load(Ordering::SeqCst), 0);
        assert_eq!(waiter.attempts.load(Ordering::SeqCst), 0);
        assert_eq!(original_state.strong_count(), 1);
        drop(native.take());
        drop(notification.take());
        assert_eq!(other_state.strong_count(), 0);
        ReportedTask::receive_retirement(&mut owned, &mut native, &mut notification).await;
        assert!(owned.is_none());
        assert!(
            matches!(native, Some(Ok(Ok(())))),
            "the original actor and its disposal both join after the first publication fault"
        );
        assert_eq!(
            original_state.strong_count(),
            0,
            "the reported join disposes the original native outcome"
        );
        let notifications = notification
            .as_ref()
            .expect("the complete notification product is acquired")
            .as_ref()
            .expect("the actual reported join transferred both results");
        assert!(notifications.retirement.is_ok());
        let report = retirement_report.await;
        assert_eq!(
            report,
            ActorRetirementReport::new(
                RetirementAssessment::NotEstablished,
                ActorFailureAssessment::FailuresFound
            )
        );
        let Err(RetirementNotificationError::Panicked { payload }) = &notifications.termination
        else {
            panic!("the first publication fault coexists with original native custody");
        };
        assert!(ptr::eq(ptr::from_ref(payload.as_ref()), identity));
        let terminated = termination.await;
        assert_eq!(terminated, Err(behavior_actors::Crash::Cancelled));
        assert_eq!(blocked.attempts.load(Ordering::SeqCst), 0);
        assert_eq!(waiter.attempts.load(Ordering::SeqCst), 1);
        assert_eq!(*decisions.lock().unwrap(), [Step::Continue]);
        ReportedTask::receive_retirement(&mut owned, &mut native, &mut notification).await;
        drop((native, notification, actor.actor, actor.control));
        assert_eq!(original_state.strong_count(), 0);
        assert_eq!(original_panic.strong_count(), 0);
    }
}

struct PanickingDisposal {
    state: RootState,
    payload: Option<Box<dyn Any + Send>>,
}

impl Drop for PanickingDisposal {
    fn drop(&mut self) {
        if let Some(payload) = self.payload.take() {
            resume_unwind(payload);
        }
    }
}

impl Behavior for PanickingDisposal {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = EventLayer<ShutdownRequested, User<MailAddr, Never>>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;
    fn init(&mut self, turn: InitializationTurn) -> BehaviorActed<Self> {
        self.state.init(turn)
    }
    fn transition(&mut self, turn: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        self.state.transition(turn, event)
    }
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "the complete first-notification and later-disposal panic trace retains both original causes"
)]
async fn termination_notification_survives_later_disposal_panic_with_both_notification_results() {
    for report_notification in [
        NotificationWake::Return,
        NotificationWake::Unwind(Box::new(Arc::new(vec![151_u8, 157]))),
    ] {
        let values = Arc::new(vec![31, 37]);
        let original_state = Arc::downgrade(&values);
        let first_panic = Arc::new(vec![113_u8, 127]);
        let first_original = Arc::downgrade(&first_panic);
        let first_payload: Box<dyn Any + Send> = Box::new(first_panic);
        let first_identity = ptr::from_ref(first_payload.as_ref());
        let disposal_panic = Arc::new(vec![131_u8, 137]);
        let disposal_original = Arc::downgrade(&disposal_panic);
        let disposal_payload: Box<dyn Any + Send> = Box::new(disposal_panic);
        let disposal_identity = ptr::from_ref(disposal_payload.as_ref());
        let decisions = Arc::new(Mutex::new(Vec::new()));
        let interpreted = decisions.clone();
        let mut actor = spawn_owned_with(
            ActorSpace::new(),
            Config::new(2),
            MailAddr(307),
            PanickingDisposal {
                state: RootState {
                    values,
                    finish: RootFinish::Stop,
                },
                payload: Some(disposal_payload),
            },
            |_, _, _, _| {
                ObserveInertActions(move |actions: &ActionsOf<PanickingDisposal>| {
                    assert_eq!(actions.sends, NoSends);
                    assert!(actions.creates.is_empty());
                    interpreted.lock().unwrap().push(actions.become_);
                })
            },
        )
        .await
        .expect("the exact live child is privately committed");
        actor.acknowledge_binding();
        let waiter = Arc::new(TerminationWaiter {
            publication: Mutex::new(Some(NotificationWake::Unwind(first_payload))),
            attempts: AtomicUsize::new(0),
        });
        let waker = Waker::from(waiter.clone());
        let mut termination = Box::pin(actor.actor.termination());
        let registered = termination.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(matches!(registered, Poll::Pending));
        let (retirement_publisher, retirement_report) = observe::pair();
        let expected_report_panic = match &report_notification {
            NotificationWake::Return => None,
            NotificationWake::Unwind(payload) => {
                let original = payload
                    .downcast_ref::<Arc<Vec<u8>>>()
                    .expect("the original report observer payload");
                Some((Arc::downgrade(original), ptr::from_ref(payload.as_ref())))
            }
        };
        let report_waiter = Arc::new(TerminationWaiter {
            publication: Mutex::new(Some(report_notification)),
            attempts: AtomicUsize::new(0),
        });
        let report_waker = Waker::from(report_waiter.clone());
        let replay_report = retirement_report.clone();
        let mut report_wait = Box::pin(retirement_report.into_future());
        let registered_report = report_wait
            .as_mut()
            .poll(&mut Context::from_waker(&report_waker));
        assert!(matches!(registered_report, Poll::Pending));
        let reported =
            ReportedTask::report(actor.task, retirement_publisher, Box::new(keep_unread));
        let task_id = reported
            .task
            .as_ref()
            .expect("the exact disposal join remains owned")
            .id();
        let sent = actor.control.send(EventLayer::Owned(ShutdownRequested));
        sent.expect("the exact child accepts ordinary shutdown before its disposal");
        let (joined, notification) = reported.finish().await;
        let error = joined.expect_err("the disposal task preserves its genuine task panic");
        assert_eq!(error.id(), task_id);
        assert!(error.is_panic());
        let disposal_payload = error.into_panic();
        assert!(ptr::eq(
            ptr::from_ref(disposal_payload.as_ref()),
            disposal_identity
        ));
        let notifications =
            notification.expect("both real notification results transfer before disposal unwind");
        let report = report_wait.await;
        match (expected_report_panic, notifications.retirement) {
            (None, Ok(())) => {}
            (
                Some((original, identity)),
                Err(RetirementNotificationError::Panicked { payload }),
            ) => {
                assert!(ptr::eq(ptr::from_ref(payload.as_ref()), identity));
                assert_eq!(original.strong_count(), 1);
                drop(payload);
                assert_eq!(original.strong_count(), 0);
            }
            _ => panic!(
                "the original report notification cause must coexist with first-notification and disposal custody"
            ),
        }
        let replayed_report = replay_report.await;
        assert_eq!(replayed_report, report);
        assert_eq!(report_waiter.attempts.load(Ordering::SeqCst), 1);
        assert_eq!(
            report,
            ActorRetirementReport::new(
                RetirementAssessment::NotEstablished,
                ActorFailureAssessment::FailuresFound
            )
        );
        let Err(RetirementNotificationError::Panicked {
            payload: first_payload,
        }) = notifications.termination
        else {
            panic!("the first cause must transfer before the consuming disposal can panic");
        };
        assert!(ptr::eq(
            ptr::from_ref(first_payload.as_ref()),
            first_identity
        ));
        assert_eq!(first_original.strong_count(), 1);
        assert_eq!(disposal_original.strong_count(), 1);
        assert_eq!(
            original_state.strong_count(),
            0,
            "the unwinding disposal still releases the remaining native state"
        );
        let terminated = termination.await;
        assert_eq!(terminated, Ok(behavior_actors::Exit::Normal));
        let replay = actor.actor.termination().await;
        assert_eq!(replay, terminated);
        assert_eq!(waiter.attempts.load(Ordering::SeqCst), 1);
        assert_eq!(
            *decisions.lock().unwrap(),
            [Step::Continue, Step::Stop(Stopped)]
        );
        drop((first_payload, disposal_payload, actor.actor, actor.control));
        assert_eq!(first_original.strong_count(), 0);
        assert_eq!(disposal_original.strong_count(), 0);
    }
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "the held-task trace proves report publication follows actual join and preserves original native and notification custody"
)]
async fn joined_child_report_waits_for_owned_tasks_and_preserves_notification_custody() {
    for report_notification in [
        NotificationWake::Return,
        NotificationWake::Unwind(Box::new(Arc::new(vec![139_u8, 149]))),
    ] {
        let values = Arc::new(vec![31, 37]);
        let original_state = Arc::downgrade(&values);
        let completed_tasks = Arc::new(AtomicUsize::new(0));
        let completed = completed_tasks.clone();
        let (complete, completion) = oneshot::channel();
        let mut activation_tasks = ActivationTasks::new();
        activation_tasks.spawn(async move {
            completion
                .await
                .expect("the genuine child-owned task must finish");
            completed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        let decisions = Arc::new(Mutex::new(Vec::new()));
        let interpreted = decisions.clone();
        let (release, released) = oneshot::channel();
        let (retiring, retirement) = oneshot::channel();
        let addresses = ActorSpace::new();
        let mut child = spawn_owned_with(
            addresses.clone(),
            Config::new(2),
            MailAddr(311),
            RootState {
                values,
                finish: RootFinish::Stop,
            },
            |_, _, _, _| RootCleanup {
                decisions: interpreted,
                initializing: None,
                retiring: Some(retiring),
                release: released,
                activation_tasks,
                descendants: (),
                descendant_report: ActorRetirementReport::new(
                    RetirementAssessment::Established,
                    ActorFailureAssessment::NoFailuresFound,
                ),
            },
        )
        .await
        .expect("the exact child is privately committed");
        child.acknowledge_binding();
        let expected_panic = match &report_notification {
            NotificationWake::Return => None,
            NotificationWake::Unwind(payload) => {
                let original = payload
                    .downcast_ref::<Arc<Vec<u8>>>()
                    .expect("the original report observer payload");
                Some((Arc::downgrade(original), ptr::from_ref(payload.as_ref())))
            }
        };
        let (publisher, report) = observe::pair::<ActorRetirementReport>();
        let independent_report = report.clone();
        let replay_report = report.clone();
        let waiter = Arc::new(TerminationWaiter {
            publication: Mutex::new(Some(report_notification)),
            attempts: AtomicUsize::new(0),
        });
        let waker = Waker::from(waiter.clone());
        let mut report_wait = Box::pin(report.clone().into_future());
        let registered = report_wait.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(matches!(registered, Poll::Pending));
        let reported = ReportedTask::report(child.task, publisher, Box::new(keep_unread));
        let accepted = child.control.send(EventLayer::Owned(ShutdownRequested));
        accepted.expect("the exact child accepts ordinary shutdown");
        retirement
            .await
            .expect("the real capability owner began retiring");
        let released = release.send(());
        released.expect("the real capability owner may finish retiring");
        let terminated = child.actor.termination().await;
        assert_eq!(terminated, Ok(behavior_actors::Exit::Normal));
        assert_eq!(completed_tasks.load(Ordering::SeqCst), 0);
        assert_eq!(original_state.strong_count(), 1);
        assert_eq!(
            report.try_get(),
            None,
            "ordinary termination cannot establish joined child retirement while owned work is held"
        );
        assert_eq!(waiter.attempts.load(Ordering::SeqCst), 0);
        let mut joining = Box::pin(reported.finish());
        let pending_join = joining
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
        assert!(matches!(pending_join, Poll::Pending));
        let completed = complete.send(());
        completed.expect("the original child-owned task remains held");
        let (native, notifications) = joining.await;
        assert_eq!(completed_tasks.load(Ordering::SeqCst), 1);
        native
            .expect("the actual disposal joins")
            .expect("the actual child joins");
        assert_eq!(
            original_state.strong_count(),
            0,
            "the reported join disposes the native child state only after the actual join"
        );
        let notifications = notifications.expect("both actual notification results transfer");
        notifications
            .termination
            .expect("the actual ordinary termination publication succeeded");
        let joined_report = report_wait.await;
        assert_eq!(
            joined_report,
            ActorRetirementReport::new(
                RetirementAssessment::Established,
                ActorFailureAssessment::Incomplete
            )
        );
        let independent = independent_report.await;
        assert_eq!(independent, joined_report);
        let replayed = replay_report.await;
        assert_eq!(replayed, joined_report);
        assert_eq!(waiter.attempts.load(Ordering::SeqCst), 1);
        match (expected_panic, notifications.retirement) {
            (None, Ok(())) => {}
            (
                Some((original, identity)),
                Err(RetirementNotificationError::Panicked { payload }),
            ) => {
                assert!(ptr::eq(ptr::from_ref(payload.as_ref()), identity));
                assert_eq!(original.strong_count(), 1);
                drop(payload);
                assert_eq!(original.strong_count(), 0);
            }
            _ => panic!(
                "the report observer's original notification result must survive beside native custody"
            ),
        }
        assert_eq!(
            *decisions.lock().unwrap(),
            [Step::Continue, Step::Stop(Stopped)]
        );
        assert!(addresses.resolve(&MailAddr(311)).is_none());
        let replayed = child.actor.termination().await;
        assert_eq!(replayed, terminated);
        drop((child.actor, child.control));
        assert_eq!(original_state.strong_count(), 0);
    }
}
