use crate::MailboxCapacity;

use super::ActorExecution;
use crate::ActorExecutionOutcome;
use crate::MailAddr;
use crate::address::ApplicationAddresses;
use crate::capabilities::ActionInterpreter;
use crate::capabilities::children::NoChildBindings;
use crate::capabilities::{ApplicationCapabilities, ApplicationCapabilityInputs};
use crate::launch::LocalRetirement;
use crate::local::endpoint::ActorSpace;
use crate::local::environment::{LocalEnvironment, LocalResidual, RetirementResources};
use crate::local::execution::{LocalRetirementRequest, OwnerCancellation};
use crate::local::ingress::StandardIngress;
use crate::local::reports::LocalTerminalReports;
use crate::local::settlement::ActionSettlementOf;
use crate::local::settlement::{CapabilityRetirement, CommitActions};
use crate::observe;
use crate::terminal::LocalOutcome;
use crate::termination::TerminationPublication;
use behavior::{
    ActionItemResult, Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorSettlements,
    ClassifySettlement, EventIngress, Here, InitializationTurn, InjectEvent,
    InterpretationProgress, ItemSettlement, MessageProtocol, Never, NoBirths, Own, SourceActions,
    SourceCustody, SourceProgress, Step, User, UserEvent,
};
use behavior_actors::{
    Crash, ScheduleAfter, ShutdownRequested, TimerElapsed, TimerGeneration, TimerId,
};
use bombay_engine::{ActionsOf, Completion, Driver};
use communication::{Config, Drained};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use tokio::task::JoinError;

enum SourceCycleEvent {
    Scheduling(ActionItemResult<ScheduleAfter>),
    Elapsed(TimerElapsed),
    Shutdown(ShutdownRequested),
}
impl UserEvent for SourceCycleEvent {
    type Addr = MailAddr;
    type Message = Never;
    fn user(_: MailAddr, message: Never) -> Self {
        match message {}
    }
    fn into_user(self) -> Result<User<MailAddr, Never>, Self> {
        Err(self)
    }
}
impl EventIngress<ScheduleAfter, ActionItemResult<ScheduleAfter>> for SourceCycleEvent {
    fn ingress(report: ActionItemResult<ScheduleAfter>) -> Self {
        Self::Scheduling(report)
    }
}
impl InjectEvent<TimerElapsed, Here> for SourceCycleEvent {
    fn inject_at(elapsed: TimerElapsed) -> Self {
        Self::Elapsed(elapsed)
    }
}
impl InjectEvent<ShutdownRequested, Here> for SourceCycleEvent {
    fn inject_at(shutdown: ShutdownRequested) -> Self {
        Self::Shutdown(shutdown)
    }
}
struct SourceCycleActor {
    scheduling_receipts: usize,
}
impl SourceCycleActor {
    fn schedule_again() -> ActionsOf<Self> {
        Actions::cont().with_send::<ScheduleAfter, Own>(ScheduleAfter::new(
            TimerId(1),
            TimerGeneration(1),
            Duration::from_hours(1),
        ))
    }
}
impl Behavior for SourceCycleActor {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = SourceCycleEvent;
    type Sends = SourceActions<ScheduleAfter>;
    type Ph = Never;
    type Birth = NoBirths;
    type Error = Never;
    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(
            Self::schedule_again().with_send::<ScheduleAfter, Own>(ScheduleAfter::new(
                TimerId(2),
                TimerGeneration(1),
                Duration::from_hours(1),
            )),
        )
    }
    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            SourceCycleEvent::Scheduling(report) => {
                match report {
                    behavior::SettledItem::Attempted(ItemSettlement::Accepted(_)) => {
                        self.scheduling_receipts += 1;
                        Ok(Self::schedule_again())
                    }
                    behavior::SettledItem::Attempted(ItemSettlement::Rejected {
                        item,
                        reason: _,
                    }) => {
                        // This research actor deliberately retries the exact rejected schedule,
                        // including after timer queue resource exhaustion.
                        Ok(Actions::cont().with_send::<ScheduleAfter, Own>(item))
                    }
                    _ => Ok(Actions::stop()),
                }
            }
            SourceCycleEvent::Elapsed(TimerElapsed {
                id: _,
                generation: _,
            })
            | SourceCycleEvent::Shutdown(_) => Ok(Actions::stop()),
        }
    }
}
type SourceCycleInterpreter = ActionInterpreter<ApplicationCapabilities<SourceCycleActor, ()>>;
struct YieldingSourceInterpreter {
    interpreter: Option<SourceCycleInterpreter>,
    source_offers: usize,
    entered: Option<oneshot::Sender<()>>,
    release_first: Option<oneshot::Receiver<()>>,
    progressed: Option<oneshot::Sender<()>>,
    release_progress: Option<oneshot::Receiver<()>>,
}
impl CommitActions<SourceCycleActor> for YieldingSourceInterpreter {
    type Retired = ();
    async fn commit(
        &mut self,
        progress: &mut Option<
            InterpretationProgress<
                ActionsOf<SourceCycleActor>,
                <SourceCycleActor as BehaviorSettlements>::InterpretationCustody,
                ActionSettlementOf<SourceCycleActor>,
            >,
        >,
    ) {
        let interpreter = self
            .interpreter
            .as_mut()
            .expect("the original source interpreter remains installed");
        <SourceCycleInterpreter as CommitActions<SourceCycleActor>>::commit(interpreter, progress)
            .await;
    }
    async fn offer_next(
        &mut self,
        progress: &mut Option<
            SourceProgress<
                ActionSettlementOf<SourceCycleActor>,
                <SourceCycleActor as BehaviorSettlements>::SourceCustody,
            >,
        >,
    ) {
        let interpreter = self
            .interpreter
            .as_mut()
            .expect("the original source interpreter remains installed");
        <SourceCycleInterpreter as CommitActions<SourceCycleActor>>::offer_next(
            interpreter,
            progress,
        )
        .await;
        if matches!(
            progress,
            Some(SourceProgress::Completed(SourceCustody::Admitted(_)))
        ) {
            self.source_offers += 1;
            if self.source_offers == 1 {
                let sent = self
                    .entered
                    .take()
                    .expect("the first offer has one observer")
                    .send(());
                sent.expect("the first offer observer remains live");
                let released = self
                    .release_first
                    .take()
                    .expect("the first offer has one release")
                    .await;
                released.expect("owner cancellation precedes first source acquisition");
            }
            tokio::task::yield_now().await;
            if self.source_offers == 16 {
                let sent = self
                    .progressed
                    .take()
                    .expect("source progress has one observer")
                    .send(());
                sent.expect("the continued source observer remains live");
                let released = self
                    .release_progress
                    .take()
                    .expect("source progress has one release")
                    .await;
                released.expect("the external shutdown releases the progress gate");
            }
        }
    }
    async fn next_local_event(&mut self) -> Result<SourceCycleEvent, JoinError> {
        <SourceCycleInterpreter as CommitActions<SourceCycleActor>>::next_local_event(
            self.interpreter
                .as_mut()
                .expect("the live source interpreter remains installed"),
        )
        .await
    }
    fn next_deadline(&mut self) -> Option<Instant> {
        <SourceCycleInterpreter as CommitActions<SourceCycleActor>>::next_deadline(
            self.interpreter
                .as_mut()
                .expect("the live source interpreter remains installed"),
        )
    }
    fn pop_due(&mut self, now: Instant) -> Option<SourceCycleEvent> {
        <SourceCycleInterpreter as CommitActions<SourceCycleActor>>::pop_due(
            self.interpreter
                .as_mut()
                .expect("the live source interpreter remains installed"),
            now,
        )
    }
    async fn receive_retirement(
        interpreter: &mut Option<Self>,
        received: &mut Option<CapabilityRetirement<SourceCycleEvent, Self::Retired>>,
    ) {
        let Some(owner) = interpreter.as_mut() else {
            return;
        };
        <SourceCycleInterpreter as CommitActions<SourceCycleActor>>::receive_retirement(
            &mut owner.interpreter,
            received,
        )
        .await;
        if owner.interpreter.is_none() && received.is_some() {
            drop(interpreter.take());
        }
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the complete typed source trace distinguishes admitted receipts from the original unoffered suffix"
)]
async fn typed_source_owner_retirement_preserves_admitted_and_unoffered_receipts() {
    let (publisher, termination) = observe::pair();
    let terminal_observer = termination.clone();
    let (report, selected_report) = oneshot::channel();
    let (cancel, cancellation) = oneshot::channel();
    let (entered, first_offer) = oneshot::channel();
    let (release_first, first_release) = oneshot::channel();
    let (progressed, continued_source) = oneshot::channel();
    let (release_progress, progress_release) = oneshot::channel();
    let addresses = ActorSpace::new();
    let observer = addresses.clone();
    let address = MailAddr(91);
    let environment =
        LocalEnvironment::<SourceCycleActor, YieldingSourceInterpreter, StandardIngress>::prepare(
            address,
            addresses,
            Config::new(2),
            termination,
            cancellation,
            move |control, timers, observations| {
                let capabilities =
                    ApplicationCapabilities::<SourceCycleActor, ()>::new_with_bindings(
                        ApplicationCapabilityInputs {
                            address,
                            actor_spaces: Arc::new(()),
                            allocations: ApplicationAddresses::new(),
                            mailbox_capacity: MailboxCapacity::default(),
                            control,
                            timers,
                            observations,
                            terminal_reports: LocalTerminalReports::new(report),
                        },
                        NoChildBindings,
                    );
                YieldingSourceInterpreter {
                    interpreter: Some(ActionInterpreter::new(capabilities)),
                    source_offers: 0,
                    entered: Some(entered),
                    release_first: Some(first_release),
                    progressed: Some(progressed),
                    release_progress: Some(progress_release),
                }
            },
        );
    let control = environment.control();
    let (notification_publication, notification_receipt) = oneshot::channel();
    let retirement = LocalRetirement::<SourceCycleActor>::new(
        TerminationPublication::new(publisher, selected_report),
        notification_publication,
    );
    let task = tokio::spawn(
        ActorExecution::new(
            Driver::new(
                SourceCycleActor {
                    scheduling_receipts: 0,
                },
                environment,
            ),
            retirement,
        )
        .run(),
    );
    first_offer
        .await
        .expect("actual timer receipt was admitted before cancellation");
    let requested = cancel.send(OwnerCancellation);
    assert!(
        requested.is_ok(),
        "the running local environment owns its cancellation receiver"
    );
    release_first
        .send(())
        .expect("the first source gate remains owned");
    let mut task = task;
    let retirement = tokio::select! {
        biased;
        retirement = &mut task => retirement.expect("typed owner retirement completes actual Driver cleanup"),
        progressed = continued_source => {
            progressed.expect("continued source progress is observational evidence of the original omitted retirement boundary");
            release_progress.send(()).expect("the test releases the bounded observer before testing unbounded recurrence");
            if let Ok(retirement) = tokio::time::timeout(Duration::from_millis(250), &mut task).await {
                retirement.expect("a later typed boundary still returns exact retirement")
            } else {
                task.abort();
                let _aborted_test_execution = task.await;
                panic!("selected typed owner retirement cannot wait for the fair transitive source chain");
            }
        }
    };
    assert_eq!(
        terminal_observer.await,
        Err(Crash::Cancelled),
        "actual LocalRetirement publishes cancellation from its exact owning request"
    );
    let (retirement, refused_notification) = retirement;
    assert!(refused_notification.is_none());
    let notification = notification_receipt
        .await
        .expect("the actual termination cause transferred");
    notification.expect("the actual publication succeeded");
    verify_source_retirement_custody(retirement, &observer, address);

    drop(control);
}
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one native panic trace accounts for the original source remainder, admitted receipt, row position, actor, cause and independent cleanup"
)]
async fn source_offer_panic_returns_the_original_admitted_receipt_and_unoffered_suffix() {
    let (publisher, termination) = observe::pair();
    let terminal_observer = termination.clone();
    let (report, selected_report) = oneshot::channel();
    let (_cancel, cancellation) = oneshot::channel();
    let (entered, rejected_offer) = oneshot::channel();
    // Reject the outside-fold observer only after the real source has admitted
    // its first receipt. The existing interpreter then panics before returning.
    drop(rejected_offer);
    let addresses = ActorSpace::new();
    let observer = addresses.clone();
    let address = MailAddr(93);
    let environment =
        LocalEnvironment::<SourceCycleActor, YieldingSourceInterpreter, StandardIngress>::prepare(
            address,
            addresses,
            Config::new(2),
            termination,
            cancellation,
            move |control, timers, observations| {
                let capabilities =
                    ApplicationCapabilities::<SourceCycleActor, ()>::new_with_bindings(
                        ApplicationCapabilityInputs {
                            address,
                            actor_spaces: Arc::new(()),
                            allocations: ApplicationAddresses::new(),
                            mailbox_capacity: MailboxCapacity::default(),
                            control,
                            timers,
                            observations,
                            terminal_reports: LocalTerminalReports::new(report),
                        },
                        NoChildBindings,
                    );
                YieldingSourceInterpreter {
                    interpreter: Some(ActionInterpreter::new(capabilities)),
                    source_offers: 0,
                    entered: Some(entered),
                    release_first: None,
                    progressed: None,
                    release_progress: None,
                }
            },
        );
    let control = environment.control();
    let (notification_publication, notification_receipt) = oneshot::channel();
    let retirement = LocalRetirement::<SourceCycleActor>::new(
        TerminationPublication::new(publisher, selected_report),
        notification_publication,
    );
    let task = tokio::spawn(
        ActorExecution::new(
            Driver::new(
                SourceCycleActor {
                    scheduling_receipts: 0,
                },
                environment,
            ),
            retirement,
        )
        .run(),
    );
    let (retirement, refused_notification) = task
        .await
        .expect("the actual source panic is retained by native execution");
    assert!(refused_notification.is_none());
    assert_eq!(terminal_observer.await, Err(Crash::Panicked));
    let notification = notification_receipt
        .await
        .expect("the real termination notification is independently received");
    notification.expect("publication succeeds beside the source panic");
    let ActorExecutionOutcome::HostExecutionPanicked {
        behavior,
        residual:
            LocalResidual::Retired {
                interpretation,
                source,
                settlements,
                received_interpretation,
                received_source,
                source_index,
                acquired_ingress,
                resources,
            },
        additional_failures,
        retirement_panics,
        payload: _,
    } = retirement
    else {
        panic!(
            "the original source-offer panic remains the primary outcome with complete native custody"
        );
    };
    assert!(interpretation.is_none());
    assert!(settlements.is_empty());
    let Some(SourceProgress::Completed(SourceCustody::Admitted(settlement))) = source else {
        panic!("the complete original nonempty source remainder survives its offer panic");
    };
    assert_eq!(
        settlement.settlement_status(),
        behavior::SettlementStatus::Accepted
    );
    assert!(settlement.creations.is_empty());
    assert_eq!(settlement.become_, Step::Continue);
    let mut unoffered = settlement.sends.into_inputs();
    assert_eq!(unoffered.len(), 1);
    let behavior::SettledItem::Attempted(ItemSettlement::Accepted(receipt)) = unoffered
        .pop()
        .expect("the original second receipt remains unoffered")
    else {
        panic!("the source remainder keeps its exact accepted receipt");
    };
    assert_eq!(
        (receipt.id, receipt.generation),
        (TimerId(2), TimerGeneration(1))
    );
    assert_eq!(behavior.scheduling_receipts, 0);
    assert_eq!(source_index, Some(0));
    assert!(received_source.is_none());
    assert!(received_interpretation.is_none());
    assert!(acquired_ingress.is_none());
    assert!(resources.terminal_report.is_none());
    assert!(resources.retirement_failures.is_empty());
    assert!(additional_failures.is_empty());
    assert!(retirement_panics.is_empty());
    assert!(resources.capability_failures.is_empty());
    assert!(resources.unread_owner_cancellation.is_none());
    assert_eq!(resources.ingress.high.len(), 0);
    assert_eq!(resources.ingress.normal.len(), 0);
    assert_eq!(resources.ingress.control.len(), 1);
    let SourceCycleEvent::Scheduling(behavior::SettledItem::Attempted(ItemSettlement::Accepted(
        receipt,
    ))) = resources
        .ingress
        .control
        .into_iter()
        .next()
        .expect("one original admitted receipt")
    else {
        panic!("the first receipt remains admitted without being folded or duplicated");
    };
    assert_eq!(
        (receipt.id, receipt.generation),
        (TimerId(1), TimerGeneration(1))
    );
    assert!(observer.resolve(&address).is_none());
    drop(control);
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
fn verify_source_retirement_custody(
    retirement: LocalOutcome<SourceCycleActor, ()>,
    observer: &ActorSpace<<SourceCycleActor as Behavior>::Protocol>,
    address: MailAddr,
) {
    let ActorExecutionOutcome::Completed {
        completion:
            Completion::RetirementRequested(LocalRetirementRequest::OwnerCancellation(
                OwnerCancellation,
            )),
        residual:
            LocalResidual::Retired {
                interpretation,
                source,
                settlements,
                received_interpretation,
                received_source,
                source_index,
                acquired_ingress,
                resources:
                    RetirementResources {
                        ingress:
                            Drained {
                                control: admitted,
                                high,
                                normal,
                            },
                        activation_tasks,
                        descendants: (),
                        capability_failures,
                        terminal_report,
                        retirement_failures,
                        unread_owner_cancellation,
                        ..
                    },
            },
        additional_failures,
        retirement_panics,
        behavior,
    } = retirement
    else {
        panic!(
            "the single affine request selects retirement while complete retired fields remain owned"
        );
    };
    assert!(activation_tasks.is_empty());
    assert!(interpretation.is_none());
    assert!(source.is_none());
    assert!(received_interpretation.is_none());
    assert!(received_source.is_none());
    assert!(source_index.is_none());
    assert!(acquired_ingress.is_none());
    assert!(terminal_report.is_none());
    assert!(retirement_failures.is_empty());
    assert!(additional_failures.is_empty());
    assert!(retirement_panics.is_empty());
    assert!(capability_failures.is_empty());
    assert!(unread_owner_cancellation.is_none());
    assert_eq!(
        behavior.scheduling_receipts, 0,
        "an admitted receipt remains exact custody when owner retirement wins before its fold"
    );
    assert_eq!((high.len(), normal.len()), (0, 0));
    assert_eq!(admitted.len(), 1);
    let SourceCycleEvent::Scheduling(behavior::SettledItem::Attempted(ItemSettlement::Accepted(
        receipt,
    ))) = admitted
        .into_iter()
        .next()
        .expect("one admitted source receipt stays owned")
    else {
        panic!("the exact first accepted receipt remains admitted, not replayed or folded");
    };
    assert_eq!(receipt.id, TimerId(1));
    assert_eq!(receipt.generation, TimerGeneration(1));
    assert_eq!(settlements.len(), 1);
    let settlement = settlements
        .into_iter()
        .next()
        .expect("the exact initialization product remains owned");
    let status = settlement.settlement_status();
    assert_eq!(status, behavior::SettlementStatus::Accepted);
    assert!(settlement.creations.is_empty());
    assert!(matches!(settlement.become_, Step::Continue));
    let mut unoffered = settlement.sends.into_inputs();
    assert_eq!(unoffered.len(), 1);
    let behavior::SettledItem::Attempted(ItemSettlement::Accepted(receipt)) = unoffered
        .pop()
        .expect("the untouched accepted suffix is owned")
    else {
        panic!(
            "source retirement keeps the second exact accepted receipt without reinterpretation"
        );
    };
    assert_eq!(receipt.id, TimerId(2));
    assert_eq!(receipt.generation, TimerGeneration(1));
    assert!(observer.resolve(&address).is_none());
    eprintln!(
        "RetirementRequested(OwnerCancellation)/Retired -> public OwnerCancelled; coarse Cancelled; state0; admitted accepted id1/gen1; unoffered accepted id2/gen1; one exact Accepted product; no publication/user/task/descendant"
    );
}
