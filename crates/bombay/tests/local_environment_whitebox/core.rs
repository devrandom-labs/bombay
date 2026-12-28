use crate::MailboxCapacity;
use crate::local::endpoint::request_actor_shutdown;
use crate::local::ingress::{EndpointMailbox, EntityIngress, LocalIngress, ResidentActivity};
use behavior::InjectEvent;
use core::task::{Context, Waker};
use std::convert::Infallible;
use std::mem::size_of;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Wake;
use std::time::Duration;

use behavior::{
    ActionItem, ActionSettlement, Actions, ActiveTurn, BehaviorActed, EventIngress, EventLayer,
    Here, Ingress, InitializationTurn, InterpretItem, InterpreterFault, InterpreterRequest,
    InterpreterRequests, ItemSettlement, MessageProtocol, Never, NoBirthProtocols, NoBirths,
    NoReturnToEmitter, NoSends, Own, SettledItem, SettlementStatus, SourceAdmission, Step, User,
    UserEvent, finish_item, prepare_item,
};
use behavior_actors::{
    Crash, Exit, PeerStopped, ScheduleAt, ShutdownRejection, ShutdownRequested, StopOnShutdown,
    TimerElapsed, TimerGeneration, TimerId,
};
use communication::{Config, Mailbox, mailbox_channel};

use crate::address::ApplicationAddresses;
use crate::capabilities::ActionInterpreter;
use crate::capabilities::children::NoChildBindings;
use crate::capabilities::{ApplicationCapabilities, ApplicationCapabilityInputs};
use crate::local::endpoint::ActorSpace;
use crate::local::endpoint::InstalledActor;
use crate::local::execution::ActivationTasks;
use crate::local::reports::LocalTerminalReports;
use crate::observe::{self, pair};
use crate::{ActorExecutionOutcome, MailAddr, RetirementAssessment};
use bombay_engine::{Activated, Completion, Driver, DriverRetirement, RetirementLoans};
use tokio::sync::oneshot::error::TryRecvError;
use tokio::task;

use super::*;

struct FenceProbe;

impl Behavior for FenceProbe {
    type Protocol = behavior::MessageProtocol<MailAddr, ()>;
    type Event = User<MailAddr, ()>;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = Infallible;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }

    fn transition(&mut self, _: behavior::ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

#[test]
fn standard_and_entity_ingress_preserve_exact_user_and_retired_payload() {
    let address = MailAddr(7);
    let mut serving = ResidentActivity::begin_work(None);
    let standard = <StandardIngress as IngressMode<FenceProbe>>::into_event(
        User::new(address, ()),
        &mut serving,
    );
    assert_eq!(standard, Some(User::new(address, ())));

    let entity = <EntityIngress as IngressMode<FenceProbe>>::into_event(
        LocalIngress::Message {
            user: User::new(address, ()),
            work: ResidentActivity::begin_work(None),
        },
        &mut serving,
    );
    assert_eq!(entity, Some(User::new(address, ())));

    let retired =
        <EntityIngress as IngressMode<FenceProbe>>::retain_at_retirement(LocalIngress::Message {
            user: User::new(address, ()),
            work: ResidentActivity::begin_work(None),
        });
    assert_eq!(retired, Some(User::new(address, ())));
}

#[test]
fn exact_actor_and_installed_authority_debug_identify_their_address() {
    let Mailbox {
        control,
        owner: mailbox_owner,
        actor_ref: mailbox,
        consumer: receiver,
    } = mailbox_channel::<User<MailAddr, ()>, User<MailAddr, ()>>(Config::new(1));
    let admission = Arc::new(Admission::new(mailbox_owner));
    let (publisher, observation) = pair();
    let actor = ActorRef::<MessageProtocol<MailAddr, ()>>::external(
        MailAddr(73),
        mailbox,
        Arc::downgrade(&admission),
        observation,
    );
    let (retirement_publisher, retirement) = pair();
    let installed = InstalledActor::<FenceProbe>::new(actor.clone(), control, retirement);

    let actor_description = format!("{actor:?}");
    assert!(actor_description.contains("ActorRef"));
    assert!(actor_description.contains("MailAddr(73)"));
    let installed_description = format!("{installed:?}");
    assert!(installed_description.contains("InstalledActor"));
    assert!(installed_description.contains("MailAddr(73)"));
    drop((publisher, retirement_publisher, admission, receiver));
}

type ActivationEvent = EventLayer<ShutdownRequested, User<MailAddr, ()>>;

#[derive(Debug, PartialEq, Eq)]
struct InitializationRequest(u8);

#[derive(Debug, PartialEq, Eq)]
struct InitializationReceipt(u8);

#[derive(Debug, PartialEq, Eq)]
enum InitializationRejection {
    Refused,
}

impl ActionItem for InitializationRequest {
    type Accepted = InitializationReceipt;
    type Rejection = InitializationRejection;
    type Prerequisite = Never;
    type Custody = (Option<Self>, Option<Self::Reply>);
    type Input<'a>
        = &'a mut Option<Self>
    where
        Self: 'a;
    type Reply = ItemSettlement<Self, Self::Accepted, Self::Rejection, Self::Prerequisite>;

    fn prepare_interpretation(
        progress: &mut Option<InterpretationProgress<Self, Self::Custody, Self::Reply>>,
    ) {
        prepare_item::<Self>(progress);
    }

    fn interpretation_input<'a>(
        custody: &'a mut Self::Custody,
    ) -> Option<(Self::Input<'a>, &'a mut Option<Self::Reply>)>
    where
        Self: 'a,
    {
        let (input, received) = custody;
        match (&*input, &*received) {
            (Some(_), None) => Some((input, received)),
            _ => None,
        }
    }

    fn finish_interpretation(
        progress: &mut Option<InterpretationProgress<Self, Self::Custody, Self::Reply>>,
    ) {
        finish_item::<Self>(progress);
    }
}

impl InterpreterRequest for InitializationRequest {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

struct ActivationProbe;

impl Behavior for ActivationProbe {
    type Protocol = MessageProtocol<MailAddr, ()>;
    type Event = ActivationEvent;
    type Sends = InterpreterRequests<InitializationRequest>;
    type Ph = Never;
    type Error = Infallible;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(Actions::cont().with_send::<InitializationRequest, Own>(InitializationRequest(23)))
    }

    fn transition(&mut self, _: behavior::ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

#[derive(Clone, Copy)]
enum InitializationDisposition {
    Accepted,
    Rejected,
    Corrupt,
}

#[derive(Debug, PartialEq, Eq)]
struct RetirementCustody(u8);

struct GatedInitializationInterpreter {
    disposition: InitializationDisposition,
    entered: Option<oneshot::Sender<()>>,
    release: Option<oneshot::Receiver<()>>,
    retirement_task: Option<RetirementTask>,
}

struct RetirementTask {
    entered: oneshot::Sender<task::Id>,
    release: oneshot::Receiver<()>,
    completion: RetirementTaskCompletion,
}

enum RetirementTaskCompletion {
    Signal(oneshot::Sender<()>),
    Panic,
}

impl InterpretItem<InitializationRequest, ActivationEvent, Here>
    for GatedInitializationInterpreter
{
    #[expect(
        clippy::manual_async_fn,
        reason = "retain the original receiving-loan opaque future and exact capture contract without introducing new route or phase lifetime bounds"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<InitializationRequest>,
        received: &'a mut Option<<InitializationRequest as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        InitializationRequest: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(item) = input.take() else {
                return;
            };
            *received = Some(match self.disposition {
                InitializationDisposition::Accepted => {
                    ItemSettlement::Accepted(InitializationReceipt(item.0))
                }
                InitializationDisposition::Rejected => ItemSettlement::Rejected {
                    item,
                    reason: InitializationRejection::Refused,
                },
                InitializationDisposition::Corrupt => ItemSettlement::Corrupt {
                    item,
                    fault: InterpreterFault::CorruptTraversal,
                },
            });
        }
    }
}

impl CommitActions<ActivationProbe> for GatedInitializationInterpreter {
    type Retired = RetirementCustody;

    async fn next_local_event(&mut self) -> Result<ActivationEvent, JoinError> {
        core::future::pending().await
    }

    async fn commit(
        &mut self,
        interpretation: &mut Option<
            InterpretationProgress<
                ActionsOf<ActivationProbe>,
                <ActivationProbe as BehaviorSettlements>::InterpretationCustody,
                ActionSettlementOf<ActivationProbe>,
            >,
        >,
    ) {
        let entered = self
            .entered
            .take()
            .expect("initialization enters commitment exactly once");
        let release = self
            .release
            .as_mut()
            .expect("initialization owns one commit gate");
        let entered_result = entered.send(());
        assert!(entered_result.is_ok(), "the commit observer remains live");
        let release_result = release.await;
        assert!(release_result.is_ok(), "the commit gate is released once");
        drop(self.release.take());
        ActionsOf::<ActivationProbe>::interpret::<Self, ActivationEvent, Here>(
            interpretation,
            self,
        )
        .await;
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Defer trait-port work and owned inputs until the future is polled."
    )]
    async fn offer_next(
        &mut self,
        source: &mut Option<
            SourceProgress<
                ActionSettlementOf<ActivationProbe>,
                <ActivationProbe as BehaviorSettlements>::SourceCustody,
            >,
        >,
    ) {
        match source.take() {
            Some(SourceProgress::Original(settlement)) => {
                *source = Some(SourceProgress::Completed(SourceCustody::Exhausted(
                    settlement,
                )));
            }
            retained => *source = retained,
        }
    }

    async fn receive_retirement(
        interpreter: &mut Option<Self>,
        received: &mut Option<CapabilityRetirement<ActivationEvent, Self::Retired>>,
    ) where
        Self: Sized + Send,
        Self::Retired: Send,
    {
        if received.is_some() {
            return;
        }
        let Some(owner) = interpreter.as_mut() else {
            return;
        };
        let mut activation_tasks = ActivationTasks::new();
        if let Some(task) = owner.retirement_task.take() {
            activation_tasks.spawn(async move {
                let entered = task.entered.send(task::id());
                assert!(entered.is_ok(), "the task-start observer remains live");
                let release = task.release.await;
                assert!(release.is_ok(), "the activation task receives its release");
                match task.completion {
                    RetirementTaskCompletion::Signal(completed) => {
                        let completed = completed.send(());
                        assert!(completed.is_ok(), "the completion observer remains live");
                    }
                    RetirementTaskCompletion::Panic => {
                        panic!("the actor-owned activation task panicked")
                    }
                }
                Ok(())
            });
        }
        *received = Some(CapabilityRetirement {
            activation_tasks,
            descendants: RetirementCustody(23),
            operation_failures: ActorFailureAssessment::Incomplete,
            descendant_report: ActorRetirementReport::new(
                RetirementAssessment::NotEstablished,
                ActorFailureAssessment::Incomplete,
            ),
            terminal_report: None,
            retirement_failures: Vec::new(),
        });
        drop(interpreter.take());
    }
}

#[derive(Debug, PartialEq, Eq)]
enum AddressVisibility {
    Absent,
    Present,
}

fn address_visibility(
    addresses: &AddressSpace<MailAddr, ActorRef<MessageProtocol<MailAddr, ()>>>,
    address: MailAddr,
) -> AddressVisibility {
    match addresses.resolve(&address) {
        Some(_) => AddressVisibility::Present,
        None => AddressVisibility::Absent,
    }
}

type ActivationEnvironment =
    LocalEnvironment<ActivationProbe, GatedInitializationInterpreter, StandardIngress>;

struct GatedActivation {
    environment: ActivationEnvironment,
    initialization: ActionsOf<ActivationProbe>,
    addresses: AddressSpace<MailAddr, ActorRef<MessageProtocol<MailAddr, ()>>>,
    commit_entered: oneshot::Receiver<()>,
    release_commit: oneshot::Sender<()>,
}

fn prepare_gated_activation(disposition: InitializationDisposition) -> GatedActivation {
    let address = MailAddr(23);
    let addresses = AddressSpace::new();
    let observer = addresses.clone();
    let (_termination_publisher, termination) = crate::observe::pair();
    let (_owner_cancellation, owner_cancellation) = oneshot::channel();
    let (entered, commit_entered) = oneshot::channel();
    let (release_commit, release) = oneshot::channel();
    let environment = ActivationEnvironment::prepare(
        address,
        addresses,
        Config::new(2),
        termination,
        owner_cancellation,
        move |_, _, _| GatedInitializationInterpreter {
            disposition,
            entered: Some(entered),
            release: Some(release),
            retirement_task: None,
        },
    );
    let mut behavior = ActivationProbe;
    let initialization =
        behavior::initialize(&mut behavior).expect("the activation probe initializes successfully");

    GatedActivation {
        environment,
        initialization,
        addresses: observer,
        commit_entered,
        release_commit,
    }
}

#[tokio::test]
async fn dropped_root_activation_waiter_releases_its_reservation() {
    let address = MailAddr(24);
    let addresses = AddressSpace::new();
    let observer = addresses.clone();
    let (entered, mut commitment_entered) = oneshot::channel();
    let (release_commitment, release) = oneshot::channel();
    let mut launch = Box::pin(crate::launch::spawn_root_with(
        addresses,
        Config::new(2),
        address,
        ActivationProbe,
        move |_, _, _, _| GatedInitializationInterpreter {
            disposition: InitializationDisposition::Accepted,
            entered: Some(entered),
            release: Some(release),
            retirement_task: None,
        },
    ));

    tokio::select! {
        _ = &mut launch => panic!("activation settled before the test gate"),
        entry = &mut commitment_entered => {
            entry.expect("the actor entered interpretation after spawn");
        }
    }
    assert!(
        observer.resolve(&address).is_none(),
        "the reservation must remain invisible during interpretation"
    );
    drop(launch);
    let release_result = release_commitment.send(());

    let reservation_released = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            match observer.try_reserve(address) {
                Ok(reservation) => {
                    drop(reservation);
                    break;
                }
                Err(ClaimError::AddressInUse(_)) => tokio::task::yield_now().await,
                Err(error) => panic!("the reservation probe failed: {error:?}"),
            }
        }
    })
    .await;
    assert!(
        reservation_released.is_ok(),
        "dropping the startup waiter left a reserved actor without a cleanup owner; gate release: {release_result:?}"
    );
}

#[tokio::test]
async fn dropped_finish_waiter_retains_actor_cleanup() {
    let (entered, mut commitment_entered) = oneshot::channel();
    let (release_commitment, release) = oneshot::channel();
    let mut launch = Box::pin(crate::launch::spawn_root_with(
        AddressSpace::new(),
        Config::new(2),
        MailAddr(25),
        ActivationProbe,
        move |_, _, _, _| GatedInitializationInterpreter {
            disposition: InitializationDisposition::Accepted,
            entered: Some(entered),
            release: Some(release),
            retirement_task: None,
        },
    ));
    tokio::select! {
        _ = &mut launch => panic!("activation settled before the test gate"),
        entry = &mut commitment_entered => {
            entry.expect("the root entered initialization interpretation");
        }
    }
    release_commitment
        .send(())
        .expect("the root still owns its initialization");
    let root = launch.await.expect("the root becomes active");
    let actor = root.actor.clone();
    let mut finishing = Box::pin(root.task.finish());
    tokio::select! {
        biased;
        _ = &mut finishing => panic!("the waiting root finished without an input"),
        () = tokio::task::yield_now() => {}
    }
    drop(finishing);

    let termination = tokio::time::timeout(Duration::from_secs(1), actor.termination()).await;
    assert!(
        termination.is_ok(),
        "dropping the finish waiter left the active actor without a cleanup owner"
    );
}

#[tokio::test]
async fn dropped_finish_waiter_settles_actor_owned_activation_task() {
    let (commit_entered, mut entered_commitment) = oneshot::channel();
    let (release_commitment, commit_release) = oneshot::channel();
    let (task_entered, entered_task) = oneshot::channel();
    let (release_task, task_release) = oneshot::channel();
    let (task_completed, completed_task) = oneshot::channel();
    let mut launch = Box::pin(crate::launch::spawn_root_with(
        AddressSpace::new(),
        Config::new(2),
        MailAddr(26),
        ActivationProbe,
        move |_, _, _, _| GatedInitializationInterpreter {
            disposition: InitializationDisposition::Accepted,
            entered: Some(commit_entered),
            release: Some(commit_release),
            retirement_task: Some(RetirementTask {
                entered: task_entered,
                release: task_release,
                completion: RetirementTaskCompletion::Signal(task_completed),
            }),
        },
    ));
    tokio::select! {
        _ = &mut launch => panic!("the root activated before its initialization gate"),
        entered = &mut entered_commitment => {
            entered.expect("the root entered interpretation");
        }
    }
    release_commitment
        .send(())
        .expect("the root still owns its initialization");
    let root = launch.await.expect("the root becomes active");
    let actor = root.actor.clone();
    let mut finishing = Box::pin(root.task.finish());
    tokio::select! {
        biased;
        _ = &mut finishing => panic!("the root finished before owner cancellation"),
        () = tokio::task::yield_now() => {}
    }
    drop(finishing);

    let termination = tokio::time::timeout(Duration::from_secs(1), actor.termination())
        .await
        .expect("owner cancellation publishes the root termination");
    assert_eq!(termination, Err(Crash::Cancelled));
    let entered = tokio::time::timeout(Duration::from_secs(1), entered_task)
        .await
        .expect("the actor-owned activation task starts");
    assert!(entered.is_ok(), "retirement did not abort task startup");
    let released = release_task.send(());
    assert!(
        released.is_ok(),
        "the task retains its receiver after termination"
    );
    let completed = tokio::time::timeout(Duration::from_secs(1), completed_task)
        .await
        .expect("the actor-owned activation task finishes");
    assert!(
        completed.is_ok(),
        "the actor-owned task completed exactly once"
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "keep the gated activation, the retirement and the whole typed residual oracle together"
)]
async fn owner_retirement_preserves_later_activation_task_panic() {
    let (commit_entered, mut entered_commitment) = oneshot::channel();
    let (release_commitment, commit_release) = oneshot::channel();
    let (task_entered, entered_task) = oneshot::channel();
    let (release_task, task_release) = oneshot::channel();
    let mut launch = Box::pin(crate::launch::spawn_root_with(
        AddressSpace::new(),
        Config::new(2),
        MailAddr(27),
        ActivationProbe,
        move |_, _, _, _| GatedInitializationInterpreter {
            disposition: InitializationDisposition::Accepted,
            entered: Some(commit_entered),
            release: Some(commit_release),
            retirement_task: Some(RetirementTask {
                entered: task_entered,
                release: task_release,
                completion: RetirementTaskCompletion::Panic,
            }),
        },
    ));
    tokio::select! {
        _ = &mut launch => panic!("the root activated before its initialization gate"),
        entered = &mut entered_commitment => {
            entered.expect("the root entered interpretation");
        }
    }
    release_commitment
        .send(())
        .expect("the root still owns its initialization");
    let root = launch.await.expect("the root becomes active");
    let retirement = tokio::spawn(root.task.retire());
    let failed_task_id = entered_task
        .await
        .expect("the activation task starts during retirement");
    release_task
        .send(())
        .expect("the activation task retains its release receiver");
    let (outcome, termination_notification) = retirement
        .await
        .expect("the owner joins without erasing available actor values");
    termination_notification.expect("the actual ordinary termination notification succeeded");
    let Ok(ActorExecutionOutcome::Completed {
        completion:
            Completion::RetirementRequested(LocalRetirementRequest::OwnerCancellation(
                OwnerCancellation,
            )),
        residual:
            LocalResidual::Retired {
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
            },
        behavior: ActivationProbe,
        additional_failures,
        retirement_panics,
    }) = outcome
    else {
        panic!("the acquired owner request remains the primary cause");
    };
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
    assert_eq!(settlements.len(), 0);
    assert_eq!(ingress.control.len(), 0);
    assert_eq!(ingress.high.len(), 0);
    assert_eq!(ingress.normal.len(), 0);
    assert!(activation_tasks.is_empty());
    assert_eq!(descendants.0, 23);
    assert!(unread_owner_cancellation.is_none());
    assert_eq!(capability_failures.len(), 1);
    let failure = capability_failures
        .pop()
        .expect("one exact later failure is retained");
    assert!(failure.is_panic());
    assert_eq!(failure.id(), failed_task_id);
    let terminal = root.actor.termination().await;
    assert_eq!(terminal, Err(Crash::Cancelled));
    let replay = root.actor.termination().await;
    assert_eq!(replay, terminal);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "keep the complete outside-fold controller, joined disposal and whole typed original-value oracles together; shortening it would split the single custody law or weaken observations"
)]
async fn ready_owner_request_prevents_actual_address_publication() {
    let address = MailAddr(43);
    let addresses = AddressSpace::new();
    let notice_addresses = addresses.clone();
    let (termination_publisher, termination) = pair();
    let (owner, cancellation) = oneshot::channel();
    let (entered, commit_entered) = oneshot::channel();
    let (release_commit, release) = oneshot::channel();
    let (notice, mut published) = oneshot::channel();
    let environment = ActivationEnvironment::prepare(
        address,
        addresses.clone(),
        Config::new(2),
        termination,
        cancellation,
        move |_, _, _| GatedInitializationInterpreter {
            disposition: InitializationDisposition::Accepted,
            entered: Some(entered),
            release: Some(release),
            retirement_task: None,
        },
    )
    .publish_with(move |actor| {
        let resolved = notice_addresses.resolve(&address);
        let sent = notice.send((actor, resolved));
        sent.expect("the complete publication observer remains owned");
    });
    let execution = tokio::spawn(Driver::new(ActivationProbe, environment).run());
    commit_entered
        .await
        .expect("actual Driver initialization enters runtime interpretation");
    let before_commit = addresses.resolve(&address);
    let admitted = owner.send(OwnerCancellation);
    let released = release_commit.send(());
    // All runtime gates are released before the joined outcome or final oracle.
    released.expect("the original commit gate remains owned");
    let DriverRetirement {
        behavior: ActivationProbe,
        disposition,
        residual,
        additional_failures,
        retirement_panics,
    } = execution
        .await
        .expect("the original Driver remains independently joined")
        .unwrap_or_else(|driver| {
            drop(driver);
            panic!("the concrete local Driver completes retirement")
        });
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
        panic!("actual interpreted activation retires through its owning port");
    };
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
    let publication = published.try_recv();
    let after_retirement = addresses.resolve(&address);
    let Ok(()) = admitted else {
        panic!("the earlier original request was accepted, not a closed sender");
    };
    assert!(before_commit.is_none());
    assert!(matches!(
        disposition,
        Ok(Completion::RetirementRequested(
            LocalRetirementRequest::OwnerCancellation(OwnerCancellation)
        ))
    ));
    assert_eq!(settlements.len(), 0);
    assert!(ingress.control.is_empty() && ingress.high.is_empty() && ingress.normal.is_empty());
    assert!(activation_tasks.is_empty());
    assert_eq!(descendants, RetirementCustody(23));
    assert!(capability_failures.is_empty());
    assert!(unread_owner_cancellation.is_none());
    assert!(after_retirement.is_none());
    match &publication {
        Ok((actor, Some(resolved))) => {
            assert_eq!(actor.address(), address);
            assert_eq!(resolved.address(), address);
        }
        Ok((_, None)) => panic!("the notice must preserve actual Address visibility"),
        Err(TryRecvError::Closed) => {}
        Err(TryRecvError::Empty) => panic!("joined retirement must discharge pending notice"),
    }
    drop(termination_publisher);
    assert!(
        matches!(publication, Err(TryRecvError::Closed)),
        "an owner request admitted before publication must keep the incarnation invisible"
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "keep the complete outside-fold controller, joined disposal and whole typed original-value oracles together; shortening it would split the single custody law or weaken observations"
)]
async fn disarmed_owner_sender_still_allows_actual_publication() {
    let address = MailAddr(43);
    let addresses = AddressSpace::new();
    let notice_addresses = addresses.clone();
    let (termination_publisher, termination) = pair();
    let (owner, cancellation) = oneshot::channel();
    let (entered, commit_entered) = oneshot::channel();
    let (release_commit, release) = oneshot::channel();
    let (notice, mut published) = oneshot::channel();
    let environment = ActivationEnvironment::prepare(
        address,
        addresses.clone(),
        Config::new(2),
        termination,
        cancellation,
        move |_, _, _| GatedInitializationInterpreter {
            disposition: InitializationDisposition::Accepted,
            entered: Some(entered),
            release: Some(release),
            retirement_task: None,
        },
    )
    .publish_with(move |actor| {
        let resolved = notice_addresses.resolve(&address);
        let sent = notice.send((actor, resolved));
        sent.expect("the complete publication observer remains owned");
    });
    drop(owner);
    let mut behavior = ActivationProbe;
    let initialization =
        behavior::initialize(&mut behavior).expect("the original pure initialization succeeds");
    let activation = tokio::spawn(async move {
        let mut environment = Some(environment);
        let mut initialization = Some(initialization);
        let mut acquired = None;
        <_ as Environment<ActivationProbe>>::activate(
            &mut environment,
            &mut initialization,
            &mut acquired,
        )
        .await;
        assert!(environment.is_none());
        assert!(initialization.is_none());
        acquired.expect("the actual local activation result is acquired outside its producer")
    });
    commit_entered
        .await
        .expect("actual interpretation reached its runtime gate");
    let before_commit = addresses.resolve(&address);
    let released = release_commit.send(());
    released.expect("the actual initialization still owns its gate");
    let activated = activation
        .await
        .expect("the exact activation task is joined");
    let Ok(Activated {
        mut active,
        interpretation,
    }) = activated
    else {
        panic!("the actual accepted initialization returns its local owner");
    };
    let status = interpretation.settlement_status();
    let settlement = interpretation.into_settlement();
    let [SettledItem::Attempted(ItemSettlement::Accepted(InitializationReceipt(23)))] =
        settlement.sends.as_slice()
    else {
        panic!("the complete original initialization send receipt is retained before offering");
    };
    assert!(settlement.creations.is_empty());
    assert!(matches!(settlement.become_, Step::Continue));
    let publication_result = active.publish();
    let visible = addresses.resolve(&address);
    let mut retirement_environment = Some(active);
    let mut retirement_actions = None;
    let mut received_interpretation = None;
    let mut received_source = None;
    let mut source_index = None;
    let mut acquired_ingress = None;
    let mut settlements = Some(vec![settlement]);
    let mut received_retirement = None;
    <_ as ActiveEnvironment<ActivationProbe>>::retire(RetirementLoans {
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
    let absent = addresses.resolve(&address);
    match &publication_result {
        ControlFlow::Continue(()) => {}
        ControlFlow::Break(_) => panic!("this contrast must publish before actual retirement"),
    }
    let publication = published.try_recv();
    let Ok((actor, Some(resolved))) = publication else {
        panic!("actual publication returns both original actor and complete resolved snapshot");
    };
    assert_eq!(actor.address(), address);
    assert_eq!(resolved.address(), address);
    assert!(before_commit.is_none());
    assert!(visible.is_some());
    assert!(absent.is_none());
    assert_eq!(status, SettlementStatus::Accepted);
    assert_retired_initialization(residual, SettlementStatus::Accepted);
    drop(termination_publisher);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "keep the complete outside-fold controller, joined disposal and whole typed original-value oracles together; shortening it would split the single custody law or weaken observations"
)]
async fn request_after_actual_publication_remains_admissible() {
    let address = MailAddr(43);
    let addresses = AddressSpace::new();
    let notice_addresses = addresses.clone();
    let (termination_publisher, termination) = pair();
    let (owner, cancellation) = oneshot::channel();
    let (entered, commit_entered) = oneshot::channel();
    let (release_commit, release) = oneshot::channel();
    let (notice, mut published) = oneshot::channel();
    let environment = ActivationEnvironment::prepare(
        address,
        addresses.clone(),
        Config::new(2),
        termination,
        cancellation,
        move |_, _, _| GatedInitializationInterpreter {
            disposition: InitializationDisposition::Accepted,
            entered: Some(entered),
            release: Some(release),
            retirement_task: None,
        },
    )
    .publish_with(move |actor| {
        let resolved = notice_addresses.resolve(&address);
        let sent = notice.send((actor, resolved));
        sent.expect("the complete publication observer remains owned");
    });
    let mut behavior = ActivationProbe;
    let initialization =
        behavior::initialize(&mut behavior).expect("the original pure initialization succeeds");
    let activation = tokio::spawn(async move {
        let mut environment = Some(environment);
        let mut initialization = Some(initialization);
        let mut acquired = None;
        <_ as Environment<ActivationProbe>>::activate(
            &mut environment,
            &mut initialization,
            &mut acquired,
        )
        .await;
        assert!(environment.is_none());
        assert!(initialization.is_none());
        acquired.expect("the actual local activation result is acquired outside its producer")
    });
    commit_entered
        .await
        .expect("actual interpretation reached its runtime gate");
    let before_commit = addresses.resolve(&address);
    let released = release_commit.send(());
    released.expect("the actual initialization still owns its gate");
    let activated = activation
        .await
        .expect("the exact activation task is joined");
    let Ok(Activated {
        mut active,
        interpretation,
    }) = activated
    else {
        panic!("the actual accepted initialization returns its local owner");
    };
    let status = interpretation.settlement_status();
    let settlement = interpretation.into_settlement();
    let [SettledItem::Attempted(ItemSettlement::Accepted(InitializationReceipt(23)))] =
        settlement.sends.as_slice()
    else {
        panic!("the complete original initialization send receipt is retained before offering");
    };
    assert!(settlement.creations.is_empty());
    assert!(matches!(settlement.become_, Step::Continue));
    let publication_result = active.publish();
    let visible = addresses.resolve(&address);
    let admitted = owner.send(OwnerCancellation);
    let acquired = active.next().await;
    let mut retirement_environment = Some(active);
    let mut retirement_actions = None;
    let mut received_interpretation = None;
    let mut received_source = None;
    let mut source_index = None;
    let mut acquired_ingress = None;
    let mut settlements = Some(vec![settlement]);
    let mut received_retirement = None;
    <_ as ActiveEnvironment<ActivationProbe>>::retire(RetirementLoans {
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
    let absent = addresses.resolve(&address);
    match &publication_result {
        ControlFlow::Continue(()) => {}
        ControlFlow::Break(_) => panic!("this contrast must publish before actual retirement"),
    }
    let publication = published.try_recv();
    let Ok((actor, Some(resolved))) = publication else {
        panic!("actual publication returns both original actor and complete resolved snapshot");
    };
    assert_eq!(actor.address(), address);
    assert_eq!(resolved.address(), address);
    let Ok(()) = admitted else {
        panic!("publication must retain the original later cancellation port");
    };
    assert!(matches!(
        acquired,
        ControlFlow::Break(LocalRetirementRequest::OwnerCancellation(OwnerCancellation))
    ));
    assert!(before_commit.is_none());
    assert!(visible.is_some());
    assert!(absent.is_none());
    assert_eq!(status, SettlementStatus::Accepted);
    assert_retired_initialization(residual, SettlementStatus::Accepted);
    drop(termination_publisher);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "keep the complete outside-fold controller, joined disposal and whole typed original-value oracles together; shortening it would split the single custody law or weaken observations"
)]
async fn owner_request_during_publication_remains_available_to_local_environment() {
    let address = MailAddr(43);
    let addresses = AddressSpace::new();
    let notice_addresses = addresses.clone();
    let (termination_publisher, termination) = pair();
    let (owner, cancellation) = oneshot::channel();
    let (entered, commit_entered) = oneshot::channel();
    let (release_commit, release) = oneshot::channel();
    let (notice, mut published) = oneshot::channel();
    let environment = ActivationEnvironment::prepare(
        address,
        addresses.clone(),
        Config::new(2),
        termination,
        cancellation,
        move |_, _, _| GatedInitializationInterpreter {
            disposition: InitializationDisposition::Accepted,
            entered: Some(entered),
            release: Some(release),
            retirement_task: None,
        },
    )
    .publish_with(move |actor| {
        let resolved = notice_addresses.resolve(&address);
        let admitted = owner.send(OwnerCancellation);
        let sent = notice.send((actor, resolved, admitted));
        let Ok(()) = sent else {
            panic!("the complete publication observer remains owned");
        };
    });
    let mut behavior = ActivationProbe;
    let initialization =
        behavior::initialize(&mut behavior).expect("the original pure initialization succeeds");
    let activation = tokio::spawn(async move {
        let mut environment = Some(environment);
        let mut initialization = Some(initialization);
        let mut acquired = None;
        <_ as Environment<ActivationProbe>>::activate(
            &mut environment,
            &mut initialization,
            &mut acquired,
        )
        .await;
        assert!(environment.is_none());
        assert!(initialization.is_none());
        acquired.expect("the actual local activation result is acquired outside its producer")
    });
    commit_entered
        .await
        .expect("actual interpretation reached its runtime gate");
    let before_commit = addresses.resolve(&address);
    let released = release_commit.send(());
    released.expect("the actual initialization still owns its gate");
    let activated = activation
        .await
        .expect("the exact activation task is joined");
    let Ok(Activated {
        mut active,
        interpretation,
    }) = activated
    else {
        panic!("the actual accepted initialization returns its local owner");
    };
    let status = interpretation.settlement_status();
    let settlement = interpretation.into_settlement();
    let [SettledItem::Attempted(ItemSettlement::Accepted(InitializationReceipt(23)))] =
        settlement.sends.as_slice()
    else {
        panic!("the complete original initialization send receipt is retained before offering");
    };
    assert!(settlement.creations.is_empty());
    assert!(matches!(settlement.become_, Step::Continue));
    let publication_result = active.publish();
    let visible = addresses.resolve(&address);
    let publication = published.try_recv();
    let Ok((actor, resolved, admitted)) = publication else {
        panic!("the actual synchronous notice returns before publication completes");
    };
    let acquired = match &admitted {
        Ok(()) => Some(active.next().await),
        Err(_) => None,
    };
    let mut retirement_environment = Some(active);
    let mut retirement_actions = None;
    let mut received_interpretation = None;
    let mut received_source = None;
    let mut source_index = None;
    let mut acquired_ingress = None;
    let mut settlements = Some(vec![settlement]);
    let mut received_retirement = None;
    <_ as ActiveEnvironment<ActivationProbe>>::retire(RetirementLoans {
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
    let absent = addresses.resolve(&address);
    assert!(absent.is_none());
    assert_eq!(status, SettlementStatus::Accepted);
    assert_retired_initialization(residual, SettlementStatus::Accepted);
    match &publication_result {
        ControlFlow::Continue(()) => {}
        ControlFlow::Break(_) => panic!("this contrast must publish before actual retirement"),
    }
    let Some(resolved) = resolved else {
        panic!("actual publication returns both original actor and complete resolved snapshot");
    };
    assert_eq!(actor.address(), address);
    assert_eq!(resolved.address(), address);
    let Ok(()) = admitted else {
        panic!("publication must retain the original later cancellation port");
    };
    assert!(matches!(
        acquired,
        Some(ControlFlow::Break(
            LocalRetirementRequest::OwnerCancellation(OwnerCancellation)
        ))
    ));
    assert!(before_commit.is_none());
    assert!(visible.is_some());
    drop(termination_publisher);
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
fn assert_retired_initialization(
    residual: LocalResidual<ActivationProbe, User<MailAddr, ()>, RetirementCustody>,
    expected_status: SettlementStatus,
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
    } = residual
    else {
        panic!("interpreted initialization was returned as uncommitted")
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
    let statuses = settlements
        .iter()
        .map(ClassifySettlement::settlement_status)
        .collect::<Vec<_>>();

    assert_eq!(statuses, [expected_status]);
    assert_eq!(settlements.len(), 1);
    assert_eq!(settlements[0].creations.len(), 0);
    assert!(matches!(settlements[0].become_, behavior::Step::Continue));
    assert_eq!(ingress.control.len(), 0);
    assert_eq!(ingress.high.len(), 0);
    assert_eq!(ingress.normal.len(), 0);
    assert!(activation_tasks.is_empty());
    assert_eq!(descendants, RetirementCustody(23));
}

#[tokio::test]
async fn address_is_absent_until_accepted_initialization_commit_completes() {
    let address = MailAddr(23);
    let GatedActivation {
        environment,
        initialization,
        addresses,
        commit_entered,
        release_commit,
    } = prepare_gated_activation(InitializationDisposition::Accepted);
    let activation = tokio::spawn(async move {
        let mut environment = Some(environment);
        let mut initialization = Some(initialization);
        let mut acquired = None;
        <_ as Environment<ActivationProbe>>::activate(
            &mut environment,
            &mut initialization,
            &mut acquired,
        )
        .await;
        assert!(environment.is_none());
        assert!(initialization.is_none());
        acquired.expect("the actual local activation result is acquired outside its producer")
    });
    let entered_result = commit_entered.await;
    assert!(entered_result.is_ok(), "initialization commit must start");
    let pending_visibility = address_visibility(&addresses, address);
    let release_result = release_commit.send(());
    assert!(release_result.is_ok(), "initialization commit must resume");
    let activation_result = activation
        .await
        .expect("the activation task must retain ownership");
    let Ok(Activated {
        mut active,
        interpretation,
    }) = activation_result
    else {
        panic!("accepted initialization was rejected")
    };
    let committed_visibility = address_visibility(&addresses, address);
    let status = interpretation.settlement_status();
    let settlement = interpretation.into_settlement();
    let publication_result = active.publish();
    let published_visibility = address_visibility(&addresses, address);
    let mut retirement_environment = Some(active);
    let mut retirement_actions = None;
    let mut received_interpretation = None;
    let mut received_source = None;
    let mut source_index = None;
    let mut acquired_ingress = None;
    let mut settlements = Some(vec![settlement]);
    let mut received_retirement = None;
    <_ as ActiveEnvironment<ActivationProbe>>::retire(RetirementLoans {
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
    let retired_visibility = address_visibility(&addresses, address);
    match &publication_result {
        ControlFlow::Continue(()) => {}
        ControlFlow::Break(_) => {
            panic!("accepted initialization must publish before retirement")
        }
    }

    assert_eq!(pending_visibility, AddressVisibility::Absent);
    assert_eq!(committed_visibility, AddressVisibility::Absent);
    assert_eq!(published_visibility, AddressVisibility::Present);
    assert_eq!(status, SettlementStatus::Accepted);
    assert_eq!(retired_visibility, AddressVisibility::Absent);
    assert_retired_initialization(residual, SettlementStatus::Accepted);
}

#[tokio::test]
async fn panicking_publication_notice_keeps_address_until_retirement() {
    let address = MailAddr(23);
    let GatedActivation {
        environment,
        initialization,
        addresses,
        commit_entered,
        release_commit,
    } = prepare_gated_activation(InitializationDisposition::Accepted);
    let mut environment = Some(environment.publish_with(|_| panic!("publication notice")));
    let mut initialization = Some(initialization);
    let mut activated = None;
    release_commit.send(()).expect("the commit gate is owned");
    <_ as Environment<ActivationProbe>>::activate(
        &mut environment,
        &mut initialization,
        &mut activated,
    )
    .await;
    commit_entered
        .await
        .expect("initialization reached the commit gate");
    let Some(Ok(Activated {
        mut active,
        interpretation,
    })) = activated
    else {
        panic!("accepted initialization must return its active owner");
    };

    let publication = catch_unwind(AssertUnwindSafe(|| active.publish()));
    let visible_after_panic = address_visibility(&addresses, address);
    let mut retiring = Some(active);
    let mut settlements = Some(vec![interpretation.into_settlement()]);
    let mut retired = None;
    <_ as ActiveEnvironment<ActivationProbe>>::retire(RetirementLoans {
        environment: &mut retiring,
        actions: &mut None,
        interpretation: &mut None,
        source: &mut None,
        source_index: &mut None,
        ingress: &mut None,
        settlements: &mut settlements,
        received: &mut retired,
    })
    .await;

    let Err(payload) = publication else {
        panic!("the publication notice must panic");
    };
    assert_eq!(payload.downcast_ref::<&str>(), Some(&"publication notice"));
    assert_eq!(visible_after_panic, AddressVisibility::Present);
    assert!(retiring.is_none());
    assert_eq!(
        address_visibility(&addresses, address),
        AddressVisibility::Absent
    );
    assert_retired_initialization(
        retired.expect("retirement must return the original residual"),
        SettlementStatus::Accepted,
    );
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn assert_failed_initialization_never_claims(
    disposition: InitializationDisposition,
    expected_status: SettlementStatus,
) {
    let address = MailAddr(23);
    let GatedActivation {
        environment,
        initialization,
        addresses,
        commit_entered,
        release_commit,
    } = prepare_gated_activation(disposition);
    let activation = tokio::spawn(async move {
        let mut environment = Some(environment);
        let mut initialization = Some(initialization);
        let mut acquired = None;
        <_ as Environment<ActivationProbe>>::activate(
            &mut environment,
            &mut initialization,
            &mut acquired,
        )
        .await;
        assert!(environment.is_none());
        assert!(initialization.is_none());
        acquired.expect("the actual local activation result is acquired outside its producer")
    });
    let entered_result = commit_entered.await;
    assert!(entered_result.is_ok(), "initialization commit must start");
    let pending_visibility = address_visibility(&addresses, address);
    let release_result = release_commit.send(());
    assert!(release_result.is_ok(), "initialization commit must resume");
    let activation_result = activation
        .await
        .expect("the activation task must retain ownership");
    let committed_visibility = address_visibility(&addresses, address);
    let Ok(Activated {
        active,
        interpretation,
    }) = activation_result
    else {
        panic!("settlement failure lost its unpublished retirement owner")
    };
    let status = interpretation.settlement_status();
    let settlement = interpretation.into_settlement();
    let mut retirement_environment = Some(active);
    let mut retirement_actions = None;
    let mut received_interpretation = None;
    let mut received_source = None;
    let mut source_index = None;
    let mut acquired_ingress = None;
    let mut settlements = Some(vec![settlement]);
    let mut received_retirement = None;
    <_ as ActiveEnvironment<ActivationProbe>>::retire(RetirementLoans {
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
    let retired_visibility = address_visibility(&addresses, address);

    assert_eq!(pending_visibility, AddressVisibility::Absent);
    assert_eq!(committed_visibility, AddressVisibility::Absent);
    assert_eq!(status, expected_status);
    assert_eq!(retired_visibility, AddressVisibility::Absent);
    assert_retired_initialization(residual, expected_status);
}

#[tokio::test]
async fn rejected_initialization_never_becomes_addressable() {
    assert_failed_initialization_never_claims(
        InitializationDisposition::Rejected,
        SettlementStatus::Rejected,
    )
    .await;
}

#[tokio::test]
async fn corrupt_initialization_never_becomes_addressable() {
    assert_failed_initialization_never_claims(
        InitializationDisposition::Corrupt,
        SettlementStatus::Corrupt,
    )
    .await;
}

struct PanickingFenceProbe;

impl Behavior for PanickingFenceProbe {
    type Protocol = behavior::MessageProtocol<MailAddr, ()>;
    type Event = User<MailAddr, ()>;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = Infallible;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }

    fn transition(&mut self, _: behavior::ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        panic!("deliberate failure before the queued fence")
    }
}

#[test]
fn ordinary_ingress_retains_the_exact_user_item_layout() {
    type Hosted = StopOnShutdown<FenceProbe>;
    type StandardItem = <StandardIngress as IngressMode<Hosted>>::Item;

    assert_eq!(size_of::<StandardItem>(), size_of::<User<MailAddr, ()>>());
    assert!(size_of::<LocalIngress<MailAddr, ()>>() > size_of::<StandardItem>());
}

#[tokio::test]
async fn retirement_returns_every_queued_ingress_item_in_fifo_order() {
    let Mailbox {
        control,
        owner: admission_owner,
        actor_ref: user_mailbox,
        consumer,
    } = mailbox_channel::<User<MailAddr, ()>, User<MailAddr, ()>>(Config::new(2));
    control.send(User::new(MailAddr(71), ())).unwrap();
    control.send(User::new(MailAddr(73), ())).unwrap();
    user_mailbox
        .send(User::new(MailAddr(79), ()))
        .await
        .unwrap();
    let mut inbox = LocalInbox::<FenceProbe, StandardIngress>::new(consumer);

    let retired = inbox
        .drain()
        .expect("the local inbox retains its consumer before retirement");
    let origins = retired
        .control
        .into_iter()
        .map(|event| event.from)
        .collect::<Vec<_>>();
    assert_eq!(retired.high.len(), 0);
    let user_origins = retired
        .normal
        .into_iter()
        .map(|event| event.from)
        .collect::<Vec<_>>();

    assert_eq!(origins, vec![MailAddr(71), MailAddr(73)]);
    assert_eq!(user_origins, vec![MailAddr(79)]);
    drop((admission_owner, user_mailbox));
}

#[test]
fn admission_closure_names_first_and_repeated_dispositions() {
    let Mailbox {
        control: _control,
        owner,
        actor_ref: _mailbox,
        consumer: _consumer,
    } = mailbox_channel::<(), ()>(Config::new(2));
    let admission = Admission::new(owner);

    let first = admission.close();
    let repeated = admission.close();

    assert!(matches!(first, AdmissionClosure::Closed));
    assert!(matches!(repeated, AdmissionClosure::AlreadyClosed));
}

#[tokio::test]
async fn exact_shutdown_classifies_repeated_and_stopped_requests_without_resending() {
    type ProbeProtocol = MessageProtocol<MailAddr, ()>;
    type ShutdownEvent = <StopOnShutdown<FenceProbe> as Behavior>::Event;

    let Mailbox {
        control,
        owner,
        actor_ref: mailbox,
        mut consumer,
    } = mailbox_channel::<ShutdownEvent, User<MailAddr, ()>>(Config::new(2));
    let admission = Arc::new(Admission::new(owner));
    let (termination_publisher, termination) = crate::observe::pair();
    let actor = ActorRef::<ProbeProtocol>::new(
        MailAddr(36),
        EndpointMailbox::Standard {
            mailbox,
            admission: Arc::downgrade(&admission),
        },
        termination,
    );

    let accepted = request_actor_shutdown(&actor, &control, Ingress::new());
    let repeated = request_actor_shutdown(&actor, &control, Ingress::new());

    assert_eq!(accepted, Ok(()));
    assert_eq!(repeated, Err(ShutdownRejection::AlreadyStopping));
    let accepted_event = consumer.recv_control().await;
    assert!(accepted_event.is_some());

    termination_publisher.complete(Ok(Exit::Normal));
    let stopped = request_actor_shutdown(&actor, &control, Ingress::new());

    assert_eq!(stopped, Err(ShutdownRejection::AlreadyStopped));
    drop(control);
    let closed_control = consumer.recv_control().await;
    assert!(closed_control.is_none());
    drop((actor, admission, consumer));
}

#[tokio::test]
async fn ordinary_actor_does_not_admit_entity_fences() {
    let actor = crate::launch::launch_inert(
        crate::ActorSpace::new(),
        Config::new(2),
        MailAddr(37),
        StopOnShutdown::new(FenceProbe),
        |_| {},
    )
    .await
    .unwrap();

    let fence = actor.actor.fence().await;
    assert_eq!(fence, Err(crate::local::ingress::FenceFailure::Enqueue));
    actor
        .actor
        .send_from(actor.actor.address(), ())
        .await
        .unwrap();
    let control = actor.shutdown_control.upgrade().unwrap();
    let shutdown = request_actor_shutdown(&actor.actor, &control, Ingress::new());
    assert_eq!(shutdown, Ok(()));
    let termination = actor.actor.termination().await;
    assert_eq!(termination, Ok(Exit::Normal));
}

#[tokio::test]
async fn entity_launch_preserves_the_exact_conflicting_address() {
    let actors = crate::ActorSpace::new();
    let first = crate::launch::launch_inert_entity(
        actors.clone(),
        Config::new(2),
        MailAddr(40),
        StopOnShutdown::new(FenceProbe),
        |_| {},
    )
    .await
    .unwrap();
    let conflict = crate::launch::launch_inert_entity(
        actors,
        Config::new(2),
        MailAddr(40),
        StopOnShutdown::new(FenceProbe),
        |_| {},
    )
    .await;

    match conflict {
        Err(crate::launch::SpawnError::HostRejected {
            error: ClaimError::AddressInUse(address),
            ..
        }) => {
            assert_eq!(address, MailAddr(40));
        }
        Err(error) => panic!("address conflict was misclassified: {error:?}"),
        Ok(_) => panic!("duplicate address was accepted"),
    }
    let shutdown = request_actor_shutdown(&first.actor, &first.control, Ingress::new());
    assert_eq!(shutdown, Ok(()));
    let termination = first.actor.termination().await;
    assert_eq!(termination, Ok(Exit::Normal));
}

#[tokio::test]
async fn user_lane_fence_follows_the_preceding_applied_action() {
    let committed = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&committed);
    let actor = crate::launch::launch_inert_entity(
        crate::ActorSpace::new(),
        Config::new(4),
        MailAddr(41),
        StopOnShutdown::new(FenceProbe),
        move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
        },
    )
    .await
    .unwrap();

    actor
        .actor
        .send_from(actor.actor.address(), ())
        .await
        .unwrap();
    actor.actor.fence().await.unwrap();

    assert_eq!(committed.load(Ordering::SeqCst), 2);
    let shutdown = request_actor_shutdown(&actor.actor, &actor.control, Ingress::new());
    assert_eq!(shutdown, Ok(()));
    let termination = actor.actor.termination().await;
    assert_eq!(termination, Ok(Exit::Normal));
}

#[tokio::test]
async fn fence_rejected_before_enqueue_reports_the_exact_stage() {
    let actor = crate::launch::launch_inert_entity(
        crate::ActorSpace::new(),
        Config::new(2),
        MailAddr(43),
        StopOnShutdown::new(FenceProbe),
        |_| {},
    )
    .await
    .unwrap();
    let shutdown = request_actor_shutdown(&actor.actor, &actor.control, Ingress::new());
    assert_eq!(shutdown, Ok(()));
    let termination = actor.actor.termination().await;
    assert_eq!(termination, Ok(Exit::Normal));

    let fence = actor.actor.fence().await;
    assert_eq!(fence, Err(crate::local::ingress::FenceFailure::Enqueue));
}

#[tokio::test]
async fn accepted_fence_collected_during_failure_reports_acknowledgement() {
    let actor = crate::launch::launch_inert_entity(
        crate::ActorSpace::new(),
        Config::new(2),
        MailAddr(47),
        StopOnShutdown::new(PanickingFenceProbe),
        |_| {},
    )
    .await
    .unwrap();

    actor
        .actor
        .send_from(actor.actor.address(), ())
        .await
        .unwrap();
    let fence = actor.actor.fence().await;
    assert_eq!(
        fence,
        Err(crate::local::ingress::FenceFailure::Acknowledgement)
    );
    let termination = actor.actor.termination().await;
    assert_eq!(termination, Err(Crash::Panicked));
}

struct ReadyActor;
struct ReadySource;

#[derive(Debug, PartialEq, Eq)]
enum ReadyEvent {
    Mailbox(User<MailAddr, u64>),
    SourceInput(u64),
    Observation(PeerStopped<MailAddr>),
    Timer(TimerElapsed),
}

impl UserEvent for ReadyEvent {
    type Addr = MailAddr;
    type Message = u64;
    fn user(from: MailAddr, message: u64) -> Self {
        Self::Mailbox(User::new(from, message))
    }
    fn into_user(self) -> Result<User<MailAddr, u64>, Self> {
        match self {
            Self::Mailbox(user) => Ok(user),
            other => Err(other),
        }
    }
}
impl EventIngress<ReadySource, u64> for ReadyEvent {
    fn ingress(input: u64) -> Self {
        Self::SourceInput(input)
    }
}
impl InjectEvent<PeerStopped<MailAddr>, Here> for ReadyEvent {
    fn inject_at(stopped: PeerStopped<MailAddr>) -> Self {
        Self::Observation(stopped)
    }
}
impl InjectEvent<TimerElapsed, Here> for ReadyEvent {
    fn inject_at(elapsed: TimerElapsed) -> Self {
        Self::Timer(elapsed)
    }
}
impl Behavior for ReadyActor {
    type Protocol = MessageProtocol<MailAddr, u64>;
    type Event = ReadyEvent;
    type Sends = NoSends;
    type Ph = Never;
    type Birth = NoBirths;
    type Error = Never;
    fn transition(&mut self, _: ActiveTurn, _: ReadyEvent) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

type ReadyEnvironment =
    ActiveLocalEnvironment<ReadyActor, ActionInterpreter<ApplicationCapabilities<ReadyActor, ()>>>;

async fn fairness_environment(
    observations: Vec<Observation<Termination<MailAddr>>>,
    timer_count: u64,
) -> (
    ReadyEnvironment,
    ActorRef<MessageProtocol<MailAddr, u64>>,
    oneshot::Sender<OwnerCancellation>,
) {
    let (_, termination) = observe::pair();
    let (owner, cancellation) = oneshot::channel();
    let (terminal, _) = oneshot::channel();
    let deadline = Instant::now().checked_sub(Duration::from_secs(1)).unwrap();
    let mailbox_capacity =
        MailboxCapacity::new(1024).expect("the actual fairness mailbox capacity");
    let prepared = LocalEnvironment::<ReadyActor, _, StandardIngress>::prepare(
        MailAddr(1),
        ActorSpace::new(),
        Config::new(mailbox_capacity.get()),
        termination,
        cancellation,
        move |control, mut timers, mut pending| {
            for (index, observation) in observations.into_iter().enumerate() {
                pending.insert_peer::<Here>(MailAddr(u64::try_from(index).unwrap()), observation);
            }
            for sequence in 0..timer_count {
                timers
                    .schedule_at::<Here>(ScheduleAt::new(
                        TimerId(sequence),
                        TimerGeneration(1),
                        deadline,
                    ))
                    .unwrap();
            }
            ActionInterpreter::new(
                ApplicationCapabilities::<ReadyActor, ()>::new_with_bindings(
                    ApplicationCapabilityInputs {
                        actor_spaces: Arc::new(()),
                        allocations: ApplicationAddresses::new(),
                        address: MailAddr(1),
                        mailbox_capacity,
                        control,
                        timers,
                        observations: pending,
                        terminal_reports: LocalTerminalReports::new(terminal),
                    },
                    NoChildBindings,
                ),
            )
        },
    );
    let endpoint = prepared.endpoint.clone();
    let mut prepared = Some(prepared);
    let mut actions = Some(Actions::cont());
    let mut activated = None;
    <_ as Environment<ReadyActor>>::activate(&mut prepared, &mut actions, &mut activated).await;
    let Some(Ok(Activated {
        mut active,
        interpretation,
    })) = activated
    else {
        panic!("native activation must succeed")
    };
    assert!(matches!(interpretation, Interpretation::Complete(_)));
    let published = active.publish();
    assert!(matches!(published, ControlFlow::Continue(())));
    (active, endpoint, owner)
}

#[tokio::test]
async fn fairness_all_ready_and_single_source_floods_have_bounded_service() {
    for counts in [[256_u64, 256, 256], [512, 1, 1], [1, 512, 1], [1, 1, 512]] {
        let observations = (0..counts[1])
            .map(|_| {
                let (publisher, observation) = observe::pair();
                publisher.complete(Ok(Exit::Normal));
                observation
            })
            .collect();
        let (mut active, endpoint, owner) = fairness_environment(observations, counts[2]).await;
        for sequence in 0..counts[0] {
            endpoint.send_from(MailAddr(7), sequence).await.unwrap();
        }
        let mut acquired = [Vec::new(), Vec::new(), Vec::new()];
        let mut waiting = [0; 3];
        for _ in 0..counts.iter().sum::<u64>() {
            let event = active.next().await;
            let (family, event) = match event {
                ControlFlow::Continue(Some(event @ ReadyEvent::Mailbox(_))) => (0, event),
                ControlFlow::Continue(Some(event @ ReadyEvent::Observation(_))) => (1, event),
                ControlFlow::Continue(Some(event @ ReadyEvent::Timer(_))) => (2, event),
                _ => panic!("every acquisition must retain a queued native event"),
            };
            for index in 0..3 {
                if index == family {
                    waiting[index] = 0;
                } else if acquired[index].len() < usize::try_from(counts[index]).unwrap() {
                    waiting[index] += 1;
                }
                assert!(
                    waiting[index] < 3,
                    "ready family {index} exceeded two other acquisitions"
                );
            }
            acquired[family].push(event);
        }
        let expected = [
            (0..counts[0])
                .map(|sequence| ReadyEvent::Mailbox(User::new(MailAddr(7), sequence)))
                .collect::<Vec<_>>(),
            (0..counts[1])
                .map(|sequence| {
                    ReadyEvent::Observation(PeerStopped::new(MailAddr(sequence), Ok(Exit::Normal)))
                })
                .collect(),
            (0..counts[2])
                .map(|sequence| {
                    ReadyEvent::Timer(TimerElapsed::new(TimerId(sequence), TimerGeneration(1)))
                })
                .collect(),
        ];
        assert_eq!(
            acquired, expected,
            "complete FIFO payloads survive every losing selection"
        );
        let exhausted = {
            let mut next = pin!(active.next());
            next.as_mut().poll(&mut Context::from_waker(Waker::noop()))
        };
        assert!(matches!(exhausted, Poll::Pending));
        drop((endpoint, owner));
    }
}

#[tokio::test]
async fn fairness_settlement_cannot_reset_ordinary_service() {
    let observations = (0..8)
        .map(|_| {
            let (publisher, observation) = observe::pair();
            publisher.complete(Ok(Exit::Normal));
            observation
        })
        .collect();
    let (mut active, endpoint, owner) = fairness_environment(observations, 1).await;
    endpoint.send_from(MailAddr(7), 17).await.unwrap();
    let mut ordinary = Vec::new();
    for sequence in 0..3 {
        match active.next().await {
            ControlFlow::Continue(Some(event)) => ordinary.push(event),
            _ => panic!("all ordinary sources remain available"),
        }
        active
            .control_liveness
            .as_ref()
            .unwrap()
            .send(ReadyEvent::SourceInput(sequence))
            .unwrap();
        // Complete each admitted control before the next ordinary turn.
        loop {
            match active.next_source().await {
                ControlFlow::Continue(Some(ReadyEvent::SourceInput(value))) => {
                    assert_eq!(value, sequence);
                    break;
                }
                ControlFlow::Continue(Some(ReadyEvent::Observation(_))) => {}
                _ => panic!("settlement only acquires eligible results"),
            }
        }
    }
    assert_eq!(
        ordinary,
        [
            ReadyEvent::Mailbox(User::new(MailAddr(7), 17)),
            ReadyEvent::Observation(PeerStopped::new(MailAddr(0), Ok(Exit::Normal))),
            ReadyEvent::Timer(TimerElapsed::new(TimerId(0), TimerGeneration(1))),
        ],
        "settlement cannot erase ordinary service entitlements"
    );
    drop((endpoint, owner));
}

#[tokio::test]
async fn fairness_standard_mailbox_bounds_user_wait_under_control_flood() {
    let (mut active, endpoint, owner) = fairness_environment(Vec::new(), 0).await;
    for sequence in 0..256 {
        active
            .control_liveness
            .as_ref()
            .unwrap()
            .send(ReadyEvent::SourceInput(sequence))
            .unwrap();
        endpoint.send_from(MailAddr(7), sequence).await.unwrap();
    }
    let mut acquired = Vec::new();
    for _ in 0..512 {
        match active.next().await {
            ControlFlow::Continue(Some(event)) => acquired.push(event),
            _ => panic!("both mailbox lanes remain ready"),
        }
    }
    let expected = (0..256)
        .flat_map(|sequence| {
            [
                ReadyEvent::SourceInput(sequence),
                ReadyEvent::Mailbox(User::new(MailAddr(7), sequence)),
            ]
        })
        .collect::<Vec<_>>();
    assert_eq!(
        acquired, expected,
        "standard user ingress waits for at most one control"
    );
    drop((endpoint, owner));
}

#[tokio::test]
async fn fairness_source_settlement_rotates_without_admitting_users_or_timers() {
    let observations = (0..256)
        .map(|_| {
            let (publisher, observation) = observe::pair();
            publisher.complete(Ok(Exit::Normal));
            observation
        })
        .collect();
    let (mut active, endpoint, owner) = fairness_environment(observations, 1).await;
    endpoint.send_from(MailAddr(7), 17).await.unwrap();
    for sequence in 0..256 {
        active
            .control_liveness
            .as_ref()
            .unwrap()
            .send(ReadyEvent::SourceInput(sequence))
            .unwrap();
    }
    let mut acquired = Vec::new();
    for _ in 0..512 {
        match active.next_source().await {
            ControlFlow::Continue(Some(event)) => acquired.push(event),
            _ => panic!("source settlement must retain admitted results"),
        }
    }
    let expected = (0..256)
        .flat_map(|sequence| {
            [
                ReadyEvent::SourceInput(sequence),
                ReadyEvent::Observation(PeerStopped::new(MailAddr(sequence), Ok(Exit::Normal))),
            ]
        })
        .collect::<Vec<_>>();
    assert_eq!(acquired, expected);
    let waiting = {
        let mut next = pin!(active.next_source());
        next.as_mut().poll(&mut Context::from_waker(Waker::noop()))
    };
    assert!(
        matches!(waiting, Poll::Pending),
        "ordinary inputs cannot bypass settlement"
    );
    let mailbox = active.next().await;
    assert!(matches!(
        mailbox,
        ControlFlow::Continue(Some(ReadyEvent::Mailbox(User {
            from: MailAddr(7),
            message: 17
        })))
    ));
    let timer = active.next().await;
    assert!(matches!(
        timer,
        ControlFlow::Continue(Some(ReadyEvent::Timer(TimerElapsed {
            id: TimerId(0),
            generation: TimerGeneration(1)
        })))
    ));
    active
        .control_liveness
        .as_ref()
        .unwrap()
        .send(ReadyEvent::SourceInput(257))
        .unwrap();
    let requested = owner.send(OwnerCancellation);
    assert!(requested.is_ok());
    let stopped = active.next_source().await;
    assert!(matches!(
        stopped,
        ControlFlow::Break(LocalRetirementRequest::OwnerCancellation(_))
    ));
    let retained = active.inbox.drain().unwrap();
    assert_eq!(retained.control, [ReadyEvent::SourceInput(257)]);
    assert_eq!(retained.high, []);
    assert_eq!(retained.normal, []);
    drop(endpoint);
}

#[tokio::test]
async fn fairness_mailbox_flood_yields_to_the_executor() {
    let (mut active, endpoint, owner) = fairness_environment(Vec::new(), 0).await;
    for sequence in 0..512 {
        endpoint.send_from(MailAddr(7), sequence).await.unwrap();
    }
    let mut receiving = Box::pin(async {
        let mut acquired = Vec::new();
        for _ in 0..512 {
            match active.next().await {
                ControlFlow::Continue(Some(event)) => acquired.push(event),
                _ => panic!("the finite mailbox flood stays live"),
            }
        }
        acquired
    });
    let first_poll = receiving
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()));
    assert!(
        matches!(first_poll, Poll::Pending),
        "a mailbox flood must return control to the host"
    );
    let acquired = receiving.await;
    let expected = (0..512)
        .map(|sequence| ReadyEvent::Mailbox(User::new(MailAddr(7), sequence)))
        .collect::<Vec<_>>();
    assert_eq!(acquired, expected);
    drop((endpoint, owner));
}

#[derive(Default)]
struct EventWake(AtomicUsize);
impl Wake for EventWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn fairness_idle_cancellation_and_notifications_preserve_selection() {
    let (publisher, observation) = observe::pair();
    let (mut active, endpoint, owner) = fairness_environment(vec![observation], 0).await;
    let notification = Arc::new(EventWake::default());
    let waker = Waker::from(Arc::clone(&notification));
    for _ in 0..4 {
        let waiting = {
            let mut next = pin!(active.next());
            next.as_mut().poll(&mut Context::from_waker(&waker))
        };
        assert!(matches!(waiting, Poll::Pending));
    }
    assert_eq!(
        notification.0.load(Ordering::SeqCst),
        0,
        "idle receivers must not self-wake"
    );
    publisher.complete(Ok(Exit::Normal));
    assert!(
        notification.0.load(Ordering::SeqCst) > 0,
        "the original observation wakes the parked receiver"
    );
    let event = active.next().await;
    assert!(matches!(
        event,
        ControlFlow::Continue(Some(ReadyEvent::Observation(_)))
    ));
    notification.0.store(0, Ordering::SeqCst);
    {
        let mut next = pin!(active.next());
        let waiting = next.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(matches!(waiting, Poll::Pending));
        endpoint.send_from(MailAddr(7), 91).await.unwrap();
        assert!(
            notification.0.load(Ordering::SeqCst) > 0,
            "mailbox arrival wakes the parked receiver"
        );
        // Cancel the notified receiver before acquisition; its payload must
        // remain available to retirement when owner cancellation wins.
    }
    let requested = owner.send(OwnerCancellation);
    assert!(requested.is_ok());
    let stopped = active.next().await;
    assert!(matches!(
        stopped,
        ControlFlow::Break(LocalRetirementRequest::OwnerCancellation(_))
    ));
    let retained = active.inbox.drain().unwrap();
    assert_eq!(retained.high, []);
    assert_eq!(retained.normal, [User::new(MailAddr(7), 91)]);
    assert_eq!(retained.control, []);
}

#[tokio::test(flavor = "current_thread")]
async fn fairness_jointly_ready_sources_rotate() {
    acquire_ready_campaign(Vec::new()).await;
}

#[tokio::test(flavor = "current_thread")]
async fn fairness_mailbox_flood_cannot_postpone_observation_or_timer() {
    acquire_ready_campaign(vec![13, 17, 19, 23, 29, 31, 37, 41]).await;
}

#[expect(
    clippy::too_many_lines,
    reason = "Keep simultaneous native readiness, replenishment, exact retirement, and full event trace in one controller."
)]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn acquire_ready_campaign(mailbox_inputs: Vec<u64>) {
    let address = MailAddr(141);
    let sender = MailAddr(143);
    let peer = MailAddr(149);
    let timer = TimerId(151);
    let generation = TimerGeneration(3);
    let (publication, termination) = observe::pair();
    let (peer_publication, peer_termination) = observe::pair();
    let (owner_request, owner_cancellation) = oneshot::channel();
    let (terminal_sender, terminal_receiver) = oneshot::channel();
    let deadline = Instant::now()
        .checked_sub(Duration::from_secs(1))
        .expect("the deterministic already-due deadline is representable");
    peer_publication.complete(Ok(Exit::Normal));
    let environment = LocalEnvironment::<
        ReadyActor,
        ActionInterpreter<ApplicationCapabilities<ReadyActor, ()>>,
        StandardIngress,
    >::prepare(
        address,
        ActorSpace::new(),
        Config::new(mailbox_inputs.len() + 2),
        termination,
        owner_cancellation,
        move |control, mut timers, mut observations| {
            observations.insert_peer::<Here>(peer, peer_termination);
            timers
                .schedule_at::<Here>(ScheduleAt::new(timer, generation, deadline))
                .expect("the original finite timer is scheduled once");
            let inputs = ApplicationCapabilityInputs::<ReadyActor, ()> {
                actor_spaces: Arc::new(()),
                allocations: ApplicationAddresses::new(),
                mailbox_capacity: MailboxCapacity::default(),
                address,
                control,
                timers,
                observations,
                terminal_reports: LocalTerminalReports::new(terminal_sender),
            };
            let mut capabilities = ApplicationCapabilities::<ReadyActor, ()>::new_with_bindings(
                inputs,
                NoChildBindings,
            );
            // Genuine source admission, before any Behavior fold, stores the
            // exact SourceInput on this actor's existing control mailbox.
            {
                let mut source_input = Some(47);
                let mut received_admission = None;
                let admitted = {
                    let admission = SourceAdmission::<ReadyEvent, ReadySource, u64>::admit_source(
                        &mut capabilities,
                        &mut source_input,
                        &mut received_admission,
                    );
                    let mut admission = pin!(admission);
                    let mut context = Context::from_waker(Waker::noop());
                    admission.as_mut().poll(&mut context)
                };
                assert_eq!(admitted, Poll::Ready(()));
                assert_eq!(source_input, None);
                assert_eq!(received_admission, Some(Ok(())));
            }
            ActionInterpreter::new(capabilities)
        },
    );
    let endpoint = environment.endpoint.clone();
    let queued = endpoint.send_from(sender, 11).await;
    queued.expect("the original live endpoint accepts this exact mailbox input");
    for input in &mailbox_inputs {
        endpoint.send_from(sender, *input).await.unwrap();
    }
    let mut prepared = Some(environment);
    let mut initialization_actions = Some(Actions::cont());
    let mut received_activation = None;
    <_ as Environment<ReadyActor>>::activate(
        &mut prepared,
        &mut initialization_actions,
        &mut received_activation,
    )
    .await;
    let Some(Ok(Activated {
        mut active,
        interpretation,
    })) = received_activation
    else {
        panic!("the original native environment must install this closed actor");
    };
    assert!(prepared.is_none());
    assert!(initialization_actions.is_none());
    let Interpretation::Complete(initialization) = interpretation else {
        panic!("the genuine empty initialization is complete");
    };
    let published = active.publish();
    assert!(matches!(published, ControlFlow::Continue(())));
    let mut acquired = Vec::new();
    // The real source is control ingress: Communication prioritizes it over
    // ordinary user ingress. It is not a fourth independent select branch.
    for _ in 0..mailbox_inputs.len() + 4 {
        match active.next().await {
            ControlFlow::Continue(Some(event)) => acquired.push(event),
            _ => panic!("ready native ingress must return its exact event"),
        }
    }
    let mut retiring = Some(active);
    let mut uncommitted_actions = None;
    let mut received_interpretation = None;
    let mut received_source = None;
    let mut source_index = None;
    let mut acquired_ingress = None;
    let mut original_settlements = Some(vec![initialization]);
    let mut received_retirement = None;
    <_ as ActiveEnvironment<ReadyActor>>::retire(RetirementLoans {
        environment: &mut retiring,
        actions: &mut uncommitted_actions,
        interpretation: &mut received_interpretation,
        source: &mut received_source,
        source_index: &mut source_index,
        ingress: &mut acquired_ingress,
        settlements: &mut original_settlements,
        received: &mut received_retirement,
    })
    .await;
    let retired = received_retirement
        .expect("native retirement receives the original complete residual outside its producer");
    let retired = retired.settle_activation_tasks().await;
    assert!(retiring.is_none());
    assert!(uncommitted_actions.is_none());
    assert!(received_interpretation.is_none());
    assert!(received_source.is_none());
    assert!(source_index.is_none());
    assert!(acquired_ingress.is_none());
    assert!(original_settlements.is_none());
    let LocalResidual::Retired {
        interpretation,
        source,
        received_interpretation,
        received_source,
        source_index,
        acquired_ingress,
        settlements,
        resources:
            RetirementResources {
                terminal_report,
                retirement_failures,
                ingress,
                activation_tasks,
                descendants: (),
                descendant_report,
                capability_failures,
                unread_owner_cancellation,
                ..
            },
        ..
    } = retired
    else {
        panic!("native acquisition comparison must return the actual joined retirement");
    };
    drop((endpoint, owner_request, publication, terminal_receiver));
    let mut expected = vec![
        ReadyEvent::SourceInput(47),
        ReadyEvent::Observation(PeerStopped::new(peer, Ok(Exit::Normal))),
        ReadyEvent::Timer(TimerElapsed::new(timer, generation)),
        ReadyEvent::Mailbox(User::new(sender, 11)),
    ];
    expected.extend(
        mailbox_inputs
            .into_iter()
            .map(|input| ReadyEvent::Mailbox(User::new(sender, input))),
    );
    assert_eq!(acquired, expected);
    let [initialization] = settlements.as_slice() else {
        panic!("native retirement retains the single whole initialization settlement");
    };
    let ActionSettlement {
        creations,
        sends,
        become_,
    } = initialization;
    assert!(creations.is_empty());
    assert_eq!(*sends, NoSends);
    assert!(matches!(become_, Step::Continue));
    assert_eq!(ingress.control, []);
    assert_eq!(ingress.high, []);
    assert_eq!(ingress.normal, []);
    assert!(activation_tasks.is_empty());
    assert_eq!(
        descendant_report,
        ActorRetirementReport::new(
            RetirementAssessment::Established,
            ActorFailureAssessment::NoFailuresFound,
        )
    );
    assert!(capability_failures.is_empty());
    assert_eq!(unread_owner_cancellation, None);
    assert!(interpretation.is_none());
    assert!(source.is_none());
    assert!(received_interpretation.is_none());
    assert!(received_source.is_none());
    assert!(source_index.is_none());
    assert!(acquired_ingress.is_none());
    assert!(terminal_report.is_none());
    assert!(retirement_failures.is_empty());
}
