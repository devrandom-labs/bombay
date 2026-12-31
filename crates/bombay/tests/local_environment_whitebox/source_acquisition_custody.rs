use crate::launch::{ActorSpace, InertCapabilities};
use crate::local::environment::{LocalEnvironment, LocalResidual, RetirementResources};
use crate::local::execution::{ActivationTasks, LocalRetirementRequest, OwnerCancellation};
use crate::local::ingress::StandardIngress;
use crate::local::settlement::ActionSettlementOf;
use crate::local::settlement::{CapabilityRetirement, CommitActions};
use crate::observe;
use crate::{ActorFailureAssessment, ActorRetirementReport, MailAddr, RetirementAssessment};
use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorSettlements, ClassifySettlement, Here,
    Interpretation, InterpretationProgress, MessageProtocol, Never, NoBirths, NoSends,
    SettlementStatus, SourceProgress, SourceSettlementCustody, Step, User, UserEvent,
};
use bombay_engine::{ActionsOf, Activated, ActiveEnvironment, Environment, RetirementLoans};
use communication::Config;
use core::future::Future;
use core::ops::ControlFlow;
use core::task::{Context, Poll, Waker};
use std::panic::panic_any;
use std::sync::{Arc, Weak};
use tokio::sync::oneshot;
use tokio::task::{self, JoinError};

#[derive(Debug)]
enum ActorInput {
    Mailbox(Arc<Vec<u64>>),
    Capability(Arc<Vec<u64>>),
}
impl UserEvent for ActorInput {
    type Addr = MailAddr;
    type Message = Never;
    fn user(_: MailAddr, message: Never) -> Self {
        match message {}
    }
    fn into_user(self) -> Result<User<MailAddr, Never>, Self> {
        Err(self)
    }
}
struct SourceCustodyActor {
    retained: Vec<ActorInput>,
}
impl Behavior for SourceCustodyActor {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = ActorInput;
    type Sends = NoSends;
    type Ph = Never;
    type Birth = NoBirths;
    type Error = Never;
    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        self.retained.push(event);
        Ok(Actions::cont())
    }
}
struct SourceCapabilityCustody {
    activation_tasks: ActivationTasks<ActorInput>,
}
impl CommitActions<SourceCustodyActor> for SourceCapabilityCustody {
    type Retired = ();
    async fn commit(
        &mut self,
        interpretation: &mut Option<
            InterpretationProgress<
                ActionsOf<SourceCustodyActor>,
                <SourceCustodyActor as BehaviorSettlements>::InterpretationCustody,
                ActionSettlementOf<SourceCustodyActor>,
            >,
        >,
    ) {
        ActionsOf::<SourceCustodyActor>::interpret::<_, ActorInput, Here>(
            interpretation,
            &mut InertCapabilities,
        )
        .await;
    }
    async fn offer_next(
        &mut self,
        source: &mut Option<
            SourceProgress<
                ActionSettlementOf<SourceCustodyActor>,
                <SourceCustodyActor as BehaviorSettlements>::SourceCustody,
            >,
        >,
    ) {
        <ActionSettlementOf<SourceCustodyActor> as SourceSettlementCustody<
            InertCapabilities,
            ActorInput,
        >>::prepare_source(source);
        if let Some(SourceProgress::Offering(custody)) = source {
            <ActionSettlementOf<SourceCustodyActor> as SourceSettlementCustody<
                InertCapabilities,
                ActorInput,
            >>::offer_next_to_source(custody, &mut InertCapabilities)
            .await;
        }
        <ActionSettlementOf<SourceCustodyActor> as SourceSettlementCustody<
            InertCapabilities,
            ActorInput,
        >>::finish_source(source);
    }
    async fn next_local_event(&mut self) -> Result<ActorInput, JoinError> {
        self.activation_tasks.next_event().await
    }
    async fn receive_retirement(
        interpreter: &mut Option<Self>,
        received: &mut Option<CapabilityRetirement<ActorInput, Self::Retired>>,
    ) where
        Self: Sized + Send,
        Self::Retired: Send,
    {
        if received.is_some() {
            return;
        }
        let Some(owner) = interpreter.take() else {
            return;
        };
        *received = Some(CapabilityRetirement {
            activation_tasks: owner.activation_tasks,
            descendants: (),
            operation_failures: ActorFailureAssessment::Incomplete,
            descendant_report: ActorRetirementReport::new(
                RetirementAssessment::NotEstablished,
                ActorFailureAssessment::Incomplete,
            ),
            terminal_report: None,
            retirement_failures: Vec::new(),
        });
    }
}

enum CancellationTiming {
    OwnerReady,
    SourcePending,
}

#[tokio::test(flavor = "current_thread")]
async fn ready_owner_retirement_retains_joint_ready_move_only_source_inputs() {
    preserve_source_cancellation(CancellationTiming::OwnerReady).await;
}
#[tokio::test(flavor = "current_thread")]
async fn owner_cancels_pending_source_acquisition_retaining_joint_ready_move_only_inputs() {
    preserve_source_cancellation(CancellationTiming::SourcePending).await;
}
#[expect(
    clippy::too_many_lines,
    reason = "keep the complete outside-fold controller, joined disposal and whole typed original-value oracles together; shortening it would split the single custody law or weaken observations"
)]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn preserve_source_cancellation(timing: CancellationTiming) {
    let mailbox = Arc::new(vec![11, 111]);
    let capability = Arc::new(vec![22, 122]);
    let retained_inputs = (Arc::downgrade(&mailbox), Arc::downgrade(&capability));
    let allocations = (mailbox.as_ptr(), capability.as_ptr());
    let (publisher, termination) = observe::pair();
    let (request, cancellation) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let (completed, completion) = oneshot::channel();
    let mut activation_tasks = ActivationTasks::new();
    activation_tasks.spawn(async move {
        released
            .await
            .expect("the local source work is explicitly released");
        completed
            .send(())
            .expect("the completed source observer stays retained");
        Err(ActorInput::Capability(capability))
    });
    let environment =
        LocalEnvironment::<SourceCustodyActor, SourceCapabilityCustody, StandardIngress>::prepare(
            MailAddr(96),
            ActorSpace::new(),
            Config::new(2),
            termination,
            cancellation,
            move |_, _, _| SourceCapabilityCustody { activation_tasks },
        );
    let control = environment.control();
    let Ok(Activated {
        mut active,
        interpretation,
    }) = ({
        let mut environment = Some(environment);
        let mut initialization = Some(Actions::cont());
        let mut acquired = None;
        <_ as Environment<SourceCustodyActor>>::activate(
            &mut environment,
            &mut initialization,
            &mut acquired,
        )
        .await;
        assert!(environment.is_none());
        assert!(initialization.is_none());
        acquired.expect("the actual local activation result is acquired outside its producer")
    })
    else {
        panic!("the actual local environment installs the source custody actor");
    };
    let Interpretation::Complete(initialization) = interpretation else {
        panic!("the complete exact empty initialization product is accepted");
    };
    let mut acquiring = Box::pin(active.next_source());
    match timing {
        CancellationTiming::OwnerReady => {}
        CancellationTiming::SourcePending => {
            let mut context = Context::from_waker(Waker::noop());
            let polled = acquiring.as_mut().poll(&mut context);
            assert!(matches!(polled, Poll::Pending));
        }
    }
    let admitted = control.send(ActorInput::Mailbox(mailbox));
    assert!(admitted.is_ok());
    release
        .send(())
        .expect("the real capability task receives one release");
    completion
        .await
        .expect("the real task returns its exact rejected source event");
    let sent = request.send(OwnerCancellation);
    assert!(sent.is_ok());
    let acquired = acquiring.await;
    match acquired {
        ControlFlow::Break(LocalRetirementRequest::OwnerCancellation(OwnerCancellation)) => {}
        ControlFlow::Break(LocalRetirementRequest::CapabilityFailed(failure)) => {
            panic!("this successful source task must not fail: {failure}")
        }
        ControlFlow::Continue(Some(event)) => panic!(
            "ready owner request must retain both exact source inputs instead of acquiring {event:?}"
        ),
        ControlFlow::Continue(None) => {
            panic!("ready owner request is not source closure")
        }
    }
    let mut retirement_environment = Some(active);
    let mut retirement_actions = None;
    let mut received_interpretation = None;
    let mut received_source = None;
    let mut source_index = None;
    let mut acquired_ingress = None;
    let mut settlements = Some(vec![initialization]);
    let mut received_retirement = None;
    <_ as ActiveEnvironment<SourceCustodyActor>>::retire(RetirementLoans {
        environment: &mut retirement_environment,
        actions: &mut retirement_actions,
        interpretation: &mut received_interpretation,
        source: &mut received_source,
        source_index: &mut source_index,
        ingress: &mut acquired_ingress,
        settlements: &mut settlements,
        received: &mut received_retirement,
    })
    .await;
    assert!(retirement_environment.is_none());
    assert!(retirement_actions.is_none());
    assert!(received_interpretation.is_none());
    assert!(received_source.is_none());
    assert!(source_index.is_none());
    assert!(acquired_ingress.is_none());
    assert!(settlements.is_none());
    let residual = received_retirement
        .expect("the complete original local residual is acquired outside retirement");
    let settled = residual.settle_activation_tasks().await;
    verify_source_input_retirement(settled, allocations, &retained_inputs);
    drop((control, publisher));
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
fn verify_source_input_retirement(
    settled: <LocalEnvironment<SourceCustodyActor, SourceCapabilityCustody, StandardIngress> as Environment<SourceCustodyActor>>::Residual,
    allocations: (*const u64, *const u64),
    retained_inputs: &(Weak<Vec<u64>>, Weak<Vec<u64>>),
) {
    let LocalResidual::Retired {
        settlements,
        interpretation,
        source,
        received_interpretation,
        received_source,
        source_index,
        acquired_ingress,
        resources:
            RetirementResources {
                capability_failures,
                terminal_report,
                unread_owner_cancellation,
                ingress,
                activation_tasks,
                descendants,
                retirement_failures,
                ..
            },
        ..
    } = settled
    else {
        panic!("actual task retirement preserves all available source event custody");
    };
    assert!(interpretation.is_none());
    assert!(source.is_none());
    assert!(received_interpretation.is_none());
    assert!(received_source.is_none());
    assert!(source_index.is_none());
    assert!(acquired_ingress.is_none());
    assert!(terminal_report.is_none());
    assert!(retirement_failures.is_empty());
    assert!(capability_failures.is_empty());
    assert!(unread_owner_cancellation.is_none());
    let [initialization] = settlements.as_slice() else {
        panic!("the complete initialization settlement remains owned exactly once");
    };
    assert!(initialization.creations.is_empty());
    assert_eq!(
        (&initialization.sends, &initialization.become_),
        (&NoSends, &Step::Continue)
    );
    assert_eq!(
        initialization.settlement_status(),
        SettlementStatus::Accepted
    );
    assert!(activation_tasks.is_empty());
    assert_eq!(ingress.high.len(), 0);
    assert_eq!(ingress.normal.len(), 0);
    assert_eq!(descendants, ());
    let [
        ActorInput::Mailbox(mailbox),
        ActorInput::Capability(capability),
    ] = ingress.control.as_slice()
    else {
        panic!(
            "the full control trace is original mailbox input followed by actual returned task input"
        );
    };
    assert_eq!(
        (mailbox.as_slice(), capability.as_slice()),
        (&[11, 111][..], &[22, 122][..])
    );
    assert_eq!((mailbox.as_ptr(), capability.as_ptr()), allocations);
    assert_eq!(
        (
            retained_inputs.0.strong_count(),
            retained_inputs.1.strong_count()
        ),
        (1, 1)
    );
    drop(ingress);
    assert_eq!(
        (
            retained_inputs.0.strong_count(),
            retained_inputs.1.strong_count()
        ),
        (0, 0)
    );
}
enum AcquisitionPort {
    Ordinary,
    Source,
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "keep the complete outside-fold controller, joined disposal and whole typed original-value oracles together; shortening it would split the single custody law or weaken observations"
)]
async fn owner_first_acquisition_retains_joint_ready_capability_failure_on_both_ports() {
    for port in [AcquisitionPort::Ordinary, AcquisitionPort::Source] {
        let original = Box::new(vec![44_u64, 144]);
        let (completed, completion) = oneshot::channel();
        let mut activation_tasks = ActivationTasks::new();
        activation_tasks.spawn(async move {
            completed
                .send(task::id())
                .expect("the owner observes task completion");
            panic_any(original)
        });
        // The task cannot suspend between the signal and panic; on this
        // current-thread runtime its failed join is ready before we resume.
        let failed_task_id = completion
            .await
            .expect("the actual capability task reached its panic");
        let (publisher, termination) = observe::pair();
        let (request, cancellation) = oneshot::channel();
        let environment = LocalEnvironment::<SourceCustodyActor, _, StandardIngress>::prepare(
            MailAddr(97),
            ActorSpace::new(),
            Config::new(2),
            termination,
            cancellation,
            move |_, _, _| SourceCapabilityCustody { activation_tasks },
        );
        let Ok(Activated {
            mut active,
            interpretation: initialization,
        }) = ({
            let mut environment = Some(environment);
            let mut initialization = Some(Actions::cont());
            let mut acquired = None;
            <_ as Environment<SourceCustodyActor>>::activate(
                &mut environment,
                &mut initialization,
                &mut acquired,
            )
            .await;
            assert!(environment.is_none());
            assert!(initialization.is_none());
            acquired.expect("the actual local activation result is acquired outside its producer")
        })
        else {
            panic!("the actual local actor installs before input acquisition");
        };
        let Interpretation::Complete(initialization) = initialization else {
            panic!("the complete initialization product is retained");
        };
        let admitted = request.send(OwnerCancellation);
        assert!(admitted.is_ok());
        let acquired = match port {
            AcquisitionPort::Ordinary => active.next().await,
            AcquisitionPort::Source => active.next_source().await,
        };
        let ControlFlow::Break(LocalRetirementRequest::OwnerCancellation(OwnerCancellation)) =
            acquired
        else {
            panic!("the ready owner request has priority over the ready task failure");
        };
        let mut retirement_environment = Some(active);
        let mut retirement_actions = None;
        let mut received_interpretation = None;
        let mut received_source = None;
        let mut source_index = None;
        let mut acquired_ingress = None;
        let mut settlements = Some(vec![initialization]);
        let mut received_retirement = None;
        <_ as ActiveEnvironment<SourceCustodyActor>>::retire(RetirementLoans {
            environment: &mut retirement_environment,
            actions: &mut retirement_actions,
            interpretation: &mut received_interpretation,
            source: &mut received_source,
            source_index: &mut source_index,
            ingress: &mut acquired_ingress,
            settlements: &mut settlements,
            received: &mut received_retirement,
        })
        .await;
        assert!(retirement_environment.is_none());
        assert!(retirement_actions.is_none());
        assert!(received_interpretation.is_none());
        assert!(received_source.is_none());
        assert!(source_index.is_none());
        assert!(acquired_ingress.is_none());
        assert!(settlements.is_none());
        let residual = received_retirement
            .expect("the complete original local residual is acquired outside retirement");
        let residual = residual.settle_activation_tasks().await;
        let LocalResidual::Retired {
            settlements,
            interpretation,
            source,
            received_interpretation,
            received_source,
            source_index,
            acquired_ingress,
            resources:
                RetirementResources {
                    ingress,
                    activation_tasks,
                    descendants,
                    mut capability_failures,
                    unread_owner_cancellation,
                    terminal_report,
                    retirement_failures,
                    ..
                },
            ..
        } = residual
        else {
            panic!("the actual retirement retains its complete environment");
        };
        assert!(interpretation.is_none());
        assert!(source.is_none());
        assert!(received_interpretation.is_none());
        assert!(received_source.is_none());
        assert!(source_index.is_none());
        assert!(acquired_ingress.is_none());
        assert!(terminal_report.is_none());
        assert!(retirement_failures.is_empty());
        assert_eq!(settlements.len(), 1);
        assert!(ingress.control.is_empty());
        assert_eq!(ingress.high.len(), 0);
        assert_eq!(ingress.normal.len(), 0);
        assert!(activation_tasks.is_empty());
        assert_eq!(descendants, ());
        assert!(unread_owner_cancellation.is_none());
        assert_eq!(capability_failures.len(), 1);
        let failure = capability_failures
            .pop()
            .expect("the one failure is retained as late");
        assert!(failure.is_panic());
        assert_eq!(failure.id(), failed_task_id);
        drop(publisher);
    }
}
#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "keep the complete outside-fold controller, joined disposal and whole typed original-value oracles together; shortening it would split the single custody law or weaken observations"
)]
async fn primary_capability_failure_returns_original_error_once_on_both_local_ports() {
    for port in [AcquisitionPort::Ordinary, AcquisitionPort::Source] {
        let original = Box::new(vec![55_u64, 155]);
        let (completed, completion) = oneshot::channel();
        let mut activation_tasks = ActivationTasks::new();
        activation_tasks.spawn(async move {
            completed
                .send(task::id())
                .expect("the caller observes the actual task completing");
            panic_any(original)
        });
        let failed_task_id = completion
            .await
            .expect("the failed task is ready before acquisition");
        let (publisher, termination) = observe::pair();
        let (owner, cancellation) = oneshot::channel();
        let environment = LocalEnvironment::<SourceCustodyActor, _, StandardIngress>::prepare(
            MailAddr(98),
            ActorSpace::new(),
            Config::new(2),
            termination,
            cancellation,
            move |_, _, _| SourceCapabilityCustody { activation_tasks },
        );
        let Ok(Activated {
            mut active,
            interpretation: initialization,
        }) = ({
            let mut environment = Some(environment);
            let mut initialization = Some(Actions::cont());
            let mut acquired = None;
            <_ as Environment<SourceCustodyActor>>::activate(
                &mut environment,
                &mut initialization,
                &mut acquired,
            )
            .await;
            assert!(environment.is_none());
            assert!(initialization.is_none());
            acquired.expect("the actual local activation result is acquired outside its producer")
        })
        else {
            panic!("the real local environment installs before acquiring the task failure");
        };
        let Interpretation::Complete(initialization) = initialization else {
            panic!("the complete initialization settlement is retained");
        };
        let acquired = match port {
            AcquisitionPort::Ordinary => active.next().await,
            AcquisitionPort::Source => active.next_source().await,
        };
        let ControlFlow::Break(LocalRetirementRequest::CapabilityFailed(failure)) = acquired else {
            panic!(
                "the acquired source failure cannot become source closure, exhaustion, or owner cancellation"
            );
        };
        assert!(failure.is_panic());
        // A second poll on the same live port cannot acquire that task again.
        let mut replay = Box::pin(async {
            match port {
                AcquisitionPort::Ordinary => active.next().await,
                AcquisitionPort::Source => active.next_source().await,
            }
        });
        let mut context = Context::from_waker(Waker::noop());
        let polled = replay.as_mut().poll(&mut context);
        assert!(matches!(polled, Poll::Pending));
        drop(replay);
        let mut retirement_environment = Some(active);
        let mut retirement_actions = None;
        let mut received_interpretation = None;
        let mut received_source = None;
        let mut source_index = None;
        let mut acquired_ingress = None;
        let mut settlements = Some(vec![initialization]);
        let mut received_retirement = None;
        <_ as ActiveEnvironment<SourceCustodyActor>>::retire(RetirementLoans {
            environment: &mut retirement_environment,
            actions: &mut retirement_actions,
            interpretation: &mut received_interpretation,
            source: &mut received_source,
            source_index: &mut source_index,
            ingress: &mut acquired_ingress,
            settlements: &mut settlements,
            received: &mut received_retirement,
        })
        .await;
        assert!(retirement_environment.is_none());
        assert!(retirement_actions.is_none());
        assert!(received_interpretation.is_none());
        assert!(received_source.is_none());
        assert!(source_index.is_none());
        assert!(acquired_ingress.is_none());
        assert!(settlements.is_none());
        let residual = received_retirement
            .expect("the complete original local residual is acquired outside retirement");
        let residual = residual.settle_activation_tasks().await;
        let LocalResidual::Retired {
            settlements,
            interpretation,
            source,
            received_interpretation,
            received_source,
            source_index,
            acquired_ingress,
            resources:
                RetirementResources {
                    ingress,
                    activation_tasks,
                    descendants,
                    capability_failures,
                    terminal_report,
                    unread_owner_cancellation,
                    retirement_failures,
                    ..
                },
            ..
        } = residual
        else {
            panic!("actual retirement preserves the complete available residual");
        };
        assert!(interpretation.is_none());
        assert!(source.is_none());
        assert!(received_interpretation.is_none());
        assert!(received_source.is_none());
        assert!(source_index.is_none());
        assert!(acquired_ingress.is_none());
        assert!(terminal_report.is_none());
        assert!(retirement_failures.is_empty());
        let [initialization] = settlements.as_slice() else {
            panic!("the full original initialization product remains owned");
        };
        assert_eq!(initialization.sends, NoSends);
        assert!(initialization.creations.is_empty());
        assert_eq!(initialization.become_, Step::Continue);
        assert_eq!(
            initialization.settlement_status(),
            SettlementStatus::Accepted
        );
        assert!(ingress.control.is_empty());
        assert_eq!(ingress.high.len(), 0);
        assert_eq!(ingress.normal.len(), 0);
        assert!(activation_tasks.is_empty());
        assert_eq!(descendants, ());
        assert!(capability_failures.is_empty());
        assert!(unread_owner_cancellation.is_none());
        assert!(failure.is_panic());
        assert_eq!(failure.id(), failed_task_id);
        drop((owner, publisher));
    }
}
