use crate::actor_execution::tests::{
    allocations_during, begin_allocations, current_allocations, finish_allocations,
};
use std::collections::HashMap;
use std::convert::Infallible;
use std::future::{Future, pending};
use std::hint::black_box;
use std::sync::{Arc, Mutex, mpsc};
use std::thread::{self, ThreadId};
use std::time::Instant;

use crate::actors::ActorExt;
use behavior::{
    ActionItem, Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, BehaviorSettlements,
    Here, InitializationTurn, Inside, InterpretItem, InterpretationProgress, InterpreterRequest,
    InterpreterRequests, ItemSettlement, MessageProtocol, Never, NoBirthProtocols, NoBirths,
    NoReturnToEmitter, NoSends, Own, SendEffects, SettledItem, SourceCustody, SourceProgress,
    SourceSettlementCustody, Step, User, finish_item, prepare_item,
};
use behavior_actors::StopOnShutdown;
use bombay_address::AddressSpace;
use bombay_engine::{ActionsOf, Completion};
use communication::Config;
use tokio::runtime::Builder;
use tokio::sync::oneshot;
use tokio::sync::{Barrier as WorkBarrier, Mutex as WorkMutex};
use tokio::task::{Id, JoinError};

use super::spawn_root_with;
use crate::local::environment::{LocalResidual, RetirementResources};
use crate::local::settlement::ActionSettlementOf;
use crate::local::settlement::{CapabilityRetirement, CommitActions};
use crate::terminal::{
    ActorFailureAssessment, ActorRetirementReport, LocalOutcome, RetirementAssessment,
};
use crate::{ActorExecutionOutcome, MailAddr};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum WorkOwner {
    Oak,
    Ash,
}

#[derive(Debug)]
pub(crate) enum WorkCommand {
    Compute(Vec<u64>),
    Finish,
}

#[derive(Debug)]
struct ComputeWork {
    values: Vec<u64>,
}

#[derive(Debug)]
struct ComputedWork {
    values: Vec<u64>,
    sum: u64,
}

impl InterpreterRequest for ComputeWork {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl ActionItem for ComputeWork {
    type Accepted = ComputedWork;
    type Rejection = Never;
    type Prerequisite = Never;
    type Custody = (Option<Self>, Option<Self::Reply>);
    type Input<'a>
        = &'a mut Option<Self>
    where
        Self: 'a;
    type Reply = ItemSettlement<Self, ComputedWork, Never, Never>;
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
        match custody {
            (input @ Some(_), received @ None) => Some((input, received)),
            _ => None,
        }
    }
    fn finish_interpretation(
        progress: &mut Option<InterpretationProgress<Self, Self::Custody, Self::Reply>>,
    ) {
        finish_item::<Self>(progress);
    }

    fn retain_accepted(work: ComputedWork) -> Option<ComputedWork> {
        Some(work)
    }
}

struct ComputingActor {
    initialization_count: usize,
    commands: Vec<MailAddr>,
}

impl BehaviorBase for ComputingActor {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for ComputingActor {
    type Protocol = MessageProtocol<MailAddr, WorkCommand>;
    type Event = User<MailAddr, WorkCommand>;
    type Sends = InterpreterRequests<ComputeWork>;
    type Ph = Never;
    type Error = Infallible;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        self.initialization_count += 1;
        Ok(Actions::cont())
    }

    fn transition(&mut self, _: ActiveTurn, user: Self::Event) -> BehaviorActed<Self> {
        self.commands.push(user.from);
        match user.message {
            WorkCommand::Compute(values) => {
                let mut actions: ActionsOf<Self> = Actions::cont();
                actions.sends.send::<_, Own>(ComputeWork { values });
                Ok(actions)
            }
            WorkCommand::Finish => Ok(Actions::stop()),
        }
    }
}

type HostedComputingActor = StopOnShutdown<ComputingActor>;
type WorkEvent = <HostedComputingActor as Behavior>::Event;

#[derive(Clone)]
enum WorkAdmission {
    Independent,
    Serialized(Arc<WorkMutex<()>>),
}

#[derive(Debug)]
enum ExecutionObservation {
    PollStarted {
        task: Id,
        ordinal: u64,
        worker: ThreadId,
    },
    PollReturned {
        task: Id,
        ordinal: u64,
        worker: ThreadId,
    },
    SourceOffered {
        owner: WorkOwner,
        retained_work: usize,
    },
    WaitingForCommand(WorkOwner),
    WorkEntered {
        owner: WorkOwner,
        worker: ThreadId,
        allocation: usize,
        length: usize,
    },
    WorkReturned(WorkOwner),
    PollViolation(Id),
    TaskTerminated(Id),
}

enum PollOwnership {
    Returned { next: u64 },
    Running { ordinal: u64, worker: ThreadId },
}

struct PollAdmission {
    task: Id,
    permit: mpsc::Receiver<()>,
}

struct ActorPolls {
    tasks: HashMap<Id, PollOwnership>,
    admission: Option<PollAdmission>,
    observations: mpsc::SyncSender<ExecutionObservation>,
}

impl ActorPolls {
    fn begin(&mut self, task: Id) -> Option<mpsc::Receiver<()>> {
        let worker = thread::current().id();
        let ordinal = match self.tasks.remove(&task) {
            None => 0,
            Some(PollOwnership::Returned { next }) => next,
            Some(PollOwnership::Running { .. }) => {
                self.observations
                    .try_send(ExecutionObservation::PollViolation(task))
                    .expect("observation channel has sufficient test capacity");
                0
            }
        };
        self.tasks
            .insert(task, PollOwnership::Running { ordinal, worker });
        self.observations
            .try_send(ExecutionObservation::PollStarted {
                task,
                ordinal,
                worker,
            })
            .expect("observation channel has sufficient test capacity");
        if self
            .admission
            .as_ref()
            .is_some_and(|admission| admission.task == task)
        {
            self.admission.take().map(|admission| admission.permit)
        } else {
            None
        }
    }

    fn finish(&mut self, task: Id) {
        match self.tasks.remove(&task) {
            Some(PollOwnership::Running { ordinal, worker }) => {
                self.tasks
                    .insert(task, PollOwnership::Returned { next: ordinal + 1 });
                self.observations
                    .try_send(ExecutionObservation::PollReturned {
                        task,
                        ordinal,
                        worker,
                    })
                    .expect("observation channel has sufficient test capacity");
            }
            None | Some(PollOwnership::Returned { .. }) => {
                self.observations
                    .try_send(ExecutionObservation::PollViolation(task))
                    .expect("observation channel has sufficient test capacity");
            }
        }
    }
}

struct WorkRelease(Vec<mpsc::SyncSender<()>>);

impl Drop for WorkRelease {
    fn drop(&mut self) {
        for release in &self.0 {
            let _gate_release = release.try_send(());
        }
    }
}

struct WorkInterpreter {
    owner: WorkOwner,
    admission: WorkAdmission,
    work_permit: mpsc::Receiver<()>,
    observations: mpsc::SyncSender<ExecutionObservation>,
    waiting_notice: Option<mpsc::SyncSender<ExecutionObservation>>,
}

impl InterpretItem<ComputeWork, WorkEvent, Inside<Here>> for WorkInterpreter {
    #[expect(
        clippy::manual_async_fn,
        reason = "preserve the original receiving-loan future and its qualified native poll attribution"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <ComputeWork as ActionItem>::Input<'a>,
        received: &'a mut Option<<ComputeWork as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        ComputeWork: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(work) = input.as_ref() else {
                return;
            };
            let _exclusive_work = match &self.admission {
                WorkAdmission::Independent => None,
                WorkAdmission::Serialized(admission) => Some(admission.lock().await),
            };
            drop(self.observations.send(ExecutionObservation::WorkEntered {
                owner: self.owner,
                worker: thread::current().id(),
                allocation: work.values.as_ptr() as usize,
                length: work.values.len(),
            }));
            // The runtime owns this gate. No fold contains or calls it.
            let _work_permission = self.work_permit.recv();
            let sum = work.values.iter().sum();
            drop(
                self.observations
                    .send(ExecutionObservation::WorkReturned(self.owner)),
            );
            let Some(work) = input.take() else {
                return;
            };
            *received = Some(ItemSettlement::Accepted(ComputedWork {
                values: work.values,
                sum,
            }));
        }
    }
}

impl CommitActions<HostedComputingActor> for WorkInterpreter {
    type Retired = ();

    async fn commit(
        &mut self,
        progress: &mut Option<
            InterpretationProgress<
                ActionsOf<HostedComputingActor>,
                <HostedComputingActor as BehaviorSettlements>::InterpretationCustody,
                ActionSettlementOf<HostedComputingActor>,
            >,
        >,
    ) {
        ActionsOf::<HostedComputingActor>::interpret::<_, WorkEvent, Here>(progress, self).await;
    }

    async fn offer_next(
        &mut self,
        progress: &mut Option<
            SourceProgress<
                ActionSettlementOf<HostedComputingActor>,
                <HostedComputingActor as BehaviorSettlements>::SourceCustody,
            >,
        >,
    ) {
        <ActionSettlementOf<HostedComputingActor> as SourceSettlementCustody<
            Self,
            WorkEvent,
        >>::prepare_source(progress);
        if let Some(SourceProgress::Offering(custody)) = progress.as_mut() {
            <ActionSettlementOf<HostedComputingActor> as SourceSettlementCustody<
                Self,
                WorkEvent,
            >>::offer_next_to_source(custody, self)
            .await;
        }
        <ActionSettlementOf<HostedComputingActor> as SourceSettlementCustody<
            Self,
            WorkEvent,
        >>::finish_source(progress);
        let Some(SourceProgress::Completed(custody)) = progress.as_ref() else {
            return;
        };
        match custody {
            SourceCustody::Exhausted(settlement) | SourceCustody::Retained(settlement) => {
                // All source lanes are checked before the next-port notice.
                match &settlement.become_ {
                    Step::Continue => {}
                    Step::Goto(never) => match *never {},
                    Step::Stop(_) => panic!("a stop settlement was offered while active"),
                }
                assert!(settlement.creations.is_empty());
                assert_eq!(settlement.sends.owned, NoSends);
                drop(self.observations.send(ExecutionObservation::SourceOffered {
                    owner: self.owner,
                    retained_work: settlement.sends.inner.len(),
                }));
            }
            SourceCustody::Admitted(_) | SourceCustody::Closed(_) => {
                panic!("computation has no emitter source input")
            }
        }
    }

    async fn next_local_event(&mut self) -> Result<WorkEvent, JoinError> {
        if let Some(notice) = self.waiting_notice.take() {
            drop(notice.send(ExecutionObservation::WaitingForCommand(self.owner)));
        }
        pending().await
    }

    async fn receive_retirement(
        interpreter: &mut Option<Self>,
        received: &mut Option<CapabilityRetirement<WorkEvent, ()>>,
    ) {
        if received.is_some() || interpreter.is_none() {
            return;
        }
        *received = Some(CapabilityRetirement::without_activations(()));
        drop(interpreter.take());
    }
}

struct ActorPairExecution {
    observations: Vec<ExecutionObservation>,
    oak_task: Id,
    ash_task: Id,
    oak_outcome: LocalOutcome<HostedComputingActor, ()>,
    ash_outcome: LocalOutcome<HostedComputingActor, ()>,
    oak_allocation: usize,
    ash_allocation: usize,
    ash_work_poll: u64,
}

fn observe_until(
    observation_receiver: &mpsc::Receiver<ExecutionObservation>,
    observations: &mut Vec<ExecutionObservation>,
    accepted: impl Fn(&ExecutionObservation) -> bool,
) {
    loop {
        let observation = observation_receiver
            .recv()
            .expect("the owning runtime observation lane closed");
        if let ExecutionObservation::TaskTerminated(task) = &observation {
            panic!("actor task {task} terminated before its required host observation");
        }
        let matches = accepted(&observation);
        observations.push(observation);
        if matches {
            return;
        }
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "Keep the actual actor ownership, source frontier, and deterministic releases in one trace."
)]
fn execute_actor_pair(admission: WorkAdmission) -> ActorPairExecution {
    let (observation_sender, observation_receiver) = mpsc::sync_channel(64);
    let polls = Arc::new(Mutex::new(ActorPolls {
        tasks: HashMap::new(),
        admission: None,
        observations: observation_sender.clone(),
    }));
    let before_polls = Arc::clone(&polls);
    let after_polls = Arc::clone(&polls);
    let terminated = observation_sender.clone();
    let runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .on_before_task_poll(move |task| {
            let permit = before_polls.lock().unwrap().begin(task.id());
            if let Some(permit) = permit {
                let _poll_permission = permit.recv();
            }
        })
        .on_after_task_poll(move |task| after_polls.lock().unwrap().finish(task.id()))
        .on_task_terminate(move |task| {
            terminated
                .try_send(ExecutionObservation::TaskTerminated(task.id()))
                .expect("observation channel has sufficient test capacity");
        })
        .build()
        .unwrap();
    let (oak_release, oak_permit) = mpsc::sync_channel(1);
    let (ash_release, ash_permit) = mpsc::sync_channel(1);
    let (poll_release, poll_permit) = mpsc::sync_channel(1);
    // This guard is declared after Runtime, so unwinding releases every
    // blocked host/hook before Runtime::drop joins its workers.
    let release = WorkRelease(vec![
        oak_release.clone(),
        ash_release.clone(),
        poll_release.clone(),
    ]);
    let addresses = AddressSpace::new();
    let oak = runtime
        .block_on(spawn_root_with(
            addresses.clone(),
            Config::new(4),
            MailAddr(71),
            ComputingActor {
                initialization_count: 0,
                commands: vec![],
            }
            .stop_on_shutdown(),
            {
                let observations = observation_sender.clone();
                let admission = admission.clone();
                move |_, _, _, _| WorkInterpreter {
                    owner: WorkOwner::Oak,
                    admission,
                    work_permit: oak_permit,
                    waiting_notice: Some(observations.clone()),
                    observations,
                }
            },
        ))
        .unwrap();
    let ash = runtime
        .block_on(spawn_root_with(
            addresses.clone(),
            Config::new(4),
            MailAddr(73),
            ComputingActor {
                initialization_count: 0,
                commands: vec![],
            }
            .stop_on_shutdown(),
            {
                let observations = observation_sender.clone();
                move |_, _, _, _| WorkInterpreter {
                    owner: WorkOwner::Ash,
                    admission,
                    work_permit: ash_permit,
                    waiting_notice: Some(observations.clone()),
                    observations,
                }
            },
        ))
        .unwrap();
    let oak_task = oak
        .task
        .task
        .as_ref()
        .expect("the launched actor owns its join handle")
        .id();
    let ash_task = ash
        .task
        .task
        .as_ref()
        .expect("the launched actor owns its join handle")
        .id();
    let mut observations = vec![];
    // Startup has already offered the complete initialization. Observe
    // the actual pending next port and its enclosing poll return too.
    let mut waiting_actors = Vec::new();
    let mut returned_actor_polls = Vec::new();
    while !(waiting_actors.contains(&WorkOwner::Oak)
        && waiting_actors.contains(&WorkOwner::Ash)
        && returned_actor_polls.contains(&oak_task)
        && returned_actor_polls.contains(&ash_task))
    {
        let observation = observation_receiver.recv().unwrap();
        match &observation {
            ExecutionObservation::WaitingForCommand(owner) => waiting_actors.push(*owner),
            ExecutionObservation::PollReturned { task, .. }
                if (*task == oak_task && waiting_actors.contains(&WorkOwner::Oak))
                    || (*task == ash_task && waiting_actors.contains(&WorkOwner::Ash)) =>
            {
                returned_actor_polls.push(*task);
            }
            ExecutionObservation::TaskTerminated(task) => {
                panic!("actor {task} terminated before its initial source boundary")
            }
            _ => {}
        }
        observations.push(observation);
    }
    let oak_values = vec![17, 23, 31];
    let ash_values = vec![43, 47, 61];
    let oak_allocation = oak_values.as_ptr() as usize;
    let ash_allocation = ash_values.as_ptr() as usize;
    runtime
        .block_on(
            oak.actor
                .send_from(MailAddr(79), WorkCommand::Compute(oak_values)),
        )
        .unwrap();
    observe_until(&observation_receiver, &mut observations, |observation| {
        matches!(
            observation,
            ExecutionObservation::WorkEntered {
                owner: WorkOwner::Oak,
                ..
            }
        )
    });
    polls.lock().unwrap().admission = Some(PollAdmission {
        task: ash_task,
        permit: poll_permit,
    });
    // Queue the whole typed User before letting its exact task poll run.
    runtime
        .block_on(
            ash.actor
                .send_from(MailAddr(83), WorkCommand::Compute(ash_values)),
        )
        .unwrap();
    observe_until(
        &observation_receiver,
        &mut observations,
        |observation| matches!(observation, ExecutionObservation::PollStarted { task, .. } if *task == ash_task),
    );
    let ash_work_poll = match observations.last().unwrap() {
        ExecutionObservation::PollStarted { ordinal, .. } => *ordinal,
        other => panic!("expected PollStarted for ash_task, observed {other:?}"),
    };
    let _poll_release = poll_release.send(());
    observe_until(
        &observation_receiver,
        &mut observations,
        |observation| match observation {
            ExecutionObservation::WorkEntered {
                owner: WorkOwner::Ash,
                ..
            } => true,
            ExecutionObservation::PollReturned { task, ordinal, .. } => {
                *task == ash_task && *ordinal == ash_work_poll
            }
            _ => false,
        },
    );
    let _oak_release = oak_release.send(());
    match observations.last() {
        Some(ExecutionObservation::WorkEntered {
            owner: WorkOwner::Ash,
            ..
        }) => {}
        Some(ExecutionObservation::PollReturned { .. }) => {
            observe_until(&observation_receiver, &mut observations, |observation| {
                matches!(
                    observation,
                    ExecutionObservation::WorkEntered {
                        owner: WorkOwner::Ash,
                        ..
                    }
                )
            });
        }
        other => panic!("the exact work poll produced a different observation: {other:?}"),
    }
    let _ash_release = ash_release.send(());
    runtime
        .block_on(oak.actor.send_from(MailAddr(89), WorkCommand::Finish))
        .unwrap();
    runtime
        .block_on(ash.actor.send_from(MailAddr(97), WorkCommand::Finish))
        .unwrap();
    let (oak_retirement, oak_notification) = runtime.block_on(oak.task.finish());
    let (ash_retirement, ash_notification) = runtime.block_on(ash.task.finish());
    oak_notification.expect("oak first termination was published");
    ash_notification.expect("ash first termination was published");
    drop(release);
    drop(runtime);
    observations.extend(observation_receiver.try_iter());
    let (oak_outcome, ash_outcome) = match (oak_retirement, ash_retirement) {
        (Ok(oak_outcome), Ok(ash_outcome)) => (oak_outcome, ash_outcome),
        retirements => {
            drop(retirements);
            panic!("both independently joined actors must return their original outcomes");
        }
    };
    ActorPairExecution {
        observations,
        oak_task,
        ash_task,
        oak_outcome,
        ash_outcome,
        oak_allocation,
        ash_allocation,
        ash_work_poll,
    }
}

#[allow(
    clippy::cognitive_complexity,
    reason = "verify the joined actor and its exact source and notification custody together"
)]
fn verify_retirement(
    outcome: LocalOutcome<HostedComputingActor, ()>,
    allocation: usize,
    values: &[u64],
    origins: &[MailAddr],
) {
    let ActorExecutionOutcome::Completed {
        behavior,
        residual:
            LocalResidual::Retired {
                interpretation,
                source,
                received_interpretation,
                received_source,
                source_index,
                acquired_ingress,
                settlements,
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
            },
        completion,
        additional_failures,
    } = outcome
    else {
        panic!("the actual actor did not complete its retirement")
    };
    assert_eq!(operation_failures, ActorFailureAssessment::Incomplete);
    assert_eq!(
        descendant_report,
        ActorRetirementReport::new(
            RetirementAssessment::NotEstablished,
            ActorFailureAssessment::Incomplete
        )
    );
    assert!(interpretation.is_none());
    assert!(source.is_none());
    assert!(received_interpretation.is_none());
    assert!(received_source.is_none());
    assert!(source_index.is_none());
    assert!(acquired_ingress.is_none());
    assert!(terminal_report.is_none());
    assert!(retirement_failures.is_empty());
    assert!(additional_failures.is_empty());
    assert!(capability_failures.is_empty());
    assert!(unread_owner_cancellation.is_none());
    assert!(matches!(completion, Completion::Stopped));
    assert_eq!(behavior.base().initialization_count, 1);
    assert_eq!(behavior.base().commands, origins);
    assert!(ingress.control.is_empty());
    assert!(ingress.high.is_empty());
    assert!(ingress.normal.is_empty());
    assert!(activation_tasks.is_empty());
    assert_eq!(descendants, ());
    assert_eq!(settlements.len(), 2);
    let mut settlements = settlements.into_iter();
    let stopped = settlements.next().unwrap();
    assert!(stopped.creations.is_empty());
    assert_eq!(stopped.sends.owned, NoSends);
    assert!(stopped.sends.inner.is_empty());
    assert!(matches!(stopped.become_, Step::Stop(_)));
    let computed = settlements.next().unwrap();
    assert!(computed.creations.is_empty());
    assert_eq!(computed.sends.owned, NoSends);
    assert_eq!(computed.become_, Step::Continue);
    assert_eq!(computed.sends.inner.len(), 1);
    let SettledItem::Attempted(ItemSettlement::Accepted(work)) =
        computed.sends.inner.into_iter().next().unwrap()
    else {
        panic!("the complete computation receipt was lost")
    };
    assert_eq!(work.values, values);
    assert_eq!(work.values.as_ptr() as usize, allocation);
    let expected_sum: u64 = values.iter().sum();
    assert_eq!(work.sum, expected_sum);
}

#[expect(
    clippy::too_many_lines,
    reason = "Verify the complete independent poll, work, and terminal trace together."
)]
#[allow(
    clippy::cognitive_complexity,
    reason = "verify the complete independent poll, work, and terminal trace together"
)]
fn verify_actor_pair(execution: ActorPairExecution) -> usize {
    let ActorPairExecution {
        observations,
        oak_task,
        ash_task,
        oak_outcome,
        ash_outcome,
        oak_allocation,
        ash_allocation,
        ash_work_poll,
    } = execution;
    assert_ne!(oak_task, ash_task);
    let mut active = HashMap::new();
    let mut ordinals = HashMap::new();
    let mut entered = Vec::new();
    let mut maximum_overlap = 0;
    let mut worker_owners = HashMap::new();
    let mut initial_offers = HashMap::new();
    let mut work_offers = HashMap::new();
    let mut waiting_notices = HashMap::new();
    let mut terminations = Vec::new();
    for observation in &observations {
        match observation {
            ExecutionObservation::PollStarted {
                task,
                ordinal,
                worker,
            } => {
                let previous = active.insert(*task, (*ordinal, *worker));
                assert_eq!(previous, None, "one actor task was polled concurrently");
                let expected = ordinals.entry(*task).or_insert(0);
                assert_eq!(*ordinal, *expected);
            }
            ExecutionObservation::PollReturned {
                task,
                ordinal,
                worker,
            } => {
                let started = active.remove(task);
                assert_eq!(started, Some((*ordinal, *worker)));
                ordinals.insert(*task, ordinal + 1);
            }
            ExecutionObservation::SourceOffered {
                owner,
                retained_work,
            } => {
                assert!(*retained_work <= 1);
                if *retained_work == 0 {
                    assert!(!worker_owners.contains_key(owner));
                    *initial_offers.entry(*owner).or_insert(0) += 1;
                } else {
                    *work_offers.entry(*owner).or_insert(0) += 1;
                }
            }
            ExecutionObservation::WorkEntered {
                owner,
                worker,
                allocation,
                length,
            } => {
                let task = match owner {
                    WorkOwner::Oak => oak_task,
                    WorkOwner::Ash => ash_task,
                };
                assert_eq!(active.get(&task).map(|(_, worker)| worker), Some(worker));
                if *owner == WorkOwner::Ash {
                    assert!(
                        active
                            .get(&task)
                            .is_some_and(|(ordinal, _)| *ordinal >= ash_work_poll)
                    );
                }
                assert_eq!(*length, 3);
                assert_eq!(
                    *allocation,
                    match owner {
                        WorkOwner::Oak => oak_allocation,
                        WorkOwner::Ash => ash_allocation,
                    }
                );
                let prior_worker = worker_owners.insert(*owner, *worker);
                assert_eq!(
                    prior_worker, None,
                    "one original work request entered twice"
                );
                entered.push(*owner);
                maximum_overlap = maximum_overlap.max(entered.len());
            }
            ExecutionObservation::WorkReturned(owner) => {
                let index = entered.iter().position(|entered| entered == owner).unwrap();
                entered.remove(index);
            }
            ExecutionObservation::WaitingForCommand(owner) => {
                assert_eq!(initial_offers.get(owner), Some(&1));
                *waiting_notices.entry(*owner).or_insert(0) += 1;
            }
            ExecutionObservation::TaskTerminated(task) => terminations.push(*task),
            ExecutionObservation::PollViolation(task) => {
                panic!("invalid task poll ownership: {task}")
            }
        }
    }
    assert!(active.is_empty());
    assert_eq!(entered, []);
    assert_eq!(worker_owners.len(), 2);
    assert_eq!(ordinals.len(), 2);
    for owner in [WorkOwner::Oak, WorkOwner::Ash] {
        assert_eq!(initial_offers.get(&owner), Some(&1));
        assert_eq!(work_offers.get(&owner), Some(&1));
        assert_eq!(waiting_notices.get(&owner), Some(&1));
    }
    let actor_terminations = terminations
        .iter()
        .filter(|task| **task == oak_task || **task == ash_task)
        .collect::<Vec<_>>();
    assert_eq!(actor_terminations.len(), 2);
    assert!(actor_terminations.contains(&&oak_task));
    assert!(actor_terminations.contains(&&ash_task));
    // Task hooks do not count folds. The stronger implication uses the
    // sole consumed Driver, whose exclusive mutable Behavior is owned by
    // this exact actor task for initialization and every event fold.
    verify_retirement(
        oak_outcome,
        oak_allocation,
        &[17, 23, 31],
        &[MailAddr(79), MailAddr(89)],
    );
    verify_retirement(
        ash_outcome,
        ash_allocation,
        &[43, 47, 61],
        &[MailAddr(83), MailAddr(97)],
    );
    maximum_overlap
}

#[test]
fn independent_actors_overlap_runtime_work_on_distinct_workers() {
    let execution = execute_actor_pair(WorkAdmission::Independent);
    let workers = execution
        .observations
        .iter()
        .filter_map(|observation| match observation {
            ExecutionObservation::WorkEntered { worker, .. } => Some(*worker),
            _ => None,
        })
        .collect::<Vec<_>>();
    let overlap = verify_actor_pair(execution);
    assert_eq!(overlap, 2, "independent actor runtime work was serialized");
    assert_eq!(workers.len(), 2);
    assert_ne!(workers[0], workers[1]);
}

#[test]
fn shared_work_serialization_is_observable_without_a_deadline() {
    let execution = execute_actor_pair(WorkAdmission::Serialized(Arc::new(WorkMutex::new(()))));
    let overlap = verify_actor_pair(execution);
    assert_eq!(overlap, 1);
}
#[derive(Clone, Copy)]
enum WorkAllocation {
    Original,
    Additional,
}

struct MeasuredWork {
    start: Option<Arc<WorkBarrier>>,
    completion: Option<oneshot::Sender<()>>,
    expected: usize,
    allocation: WorkAllocation,
    observations: Vec<(usize, usize)>,
}

impl InterpretItem<ComputeWork, WorkEvent, Inside<Here>> for MeasuredWork {
    #[expect(
        clippy::manual_async_fn,
        reason = "preserve the original receiving-loan future and its qualified native poll attribution"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <ComputeWork as ActionItem>::Input<'a>,
        received: &'a mut Option<<ComputeWork as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        ComputeWork: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(work) = input.as_ref() else {
                return;
            };
            if let Some(start) = self.start.take() {
                start.wait().await;
            }
            // An awaited gate may resume in another poll; snapshot only now.
            let before = current_allocations();
            match self.allocation {
                WorkAllocation::Original => {}
                WorkAllocation::Additional => {
                    let original = Box::new(black_box(137_u64));
                    black_box(&original);
                    drop(original);
                }
            }
            let sum = work.values.iter().sum();
            for _ in 0..256 {
                let repeated: u64 = black_box(&work.values).iter().sum();
                black_box(repeated);
            }
            let after = current_allocations();
            self.observations.push((before, after));
            let Some(work) = input.take() else {
                return;
            };
            *received = Some(ItemSettlement::Accepted(ComputedWork {
                values: work.values,
                sum,
            }));
        }
    }
}

impl CommitActions<HostedComputingActor> for MeasuredWork {
    type Retired = Vec<(usize, usize)>;
    async fn commit(
        &mut self,
        progress: &mut Option<
            InterpretationProgress<
                ActionsOf<HostedComputingActor>,
                <HostedComputingActor as BehaviorSettlements>::InterpretationCustody,
                ActionSettlementOf<HostedComputingActor>,
            >,
        >,
    ) {
        ActionsOf::<HostedComputingActor>::interpret::<_, WorkEvent, Here>(progress, self).await;
    }
    async fn offer_next(
        &mut self,
        progress: &mut Option<
            SourceProgress<
                ActionSettlementOf<HostedComputingActor>,
                <HostedComputingActor as BehaviorSettlements>::SourceCustody,
            >,
        >,
    ) {
        <ActionSettlementOf<HostedComputingActor> as SourceSettlementCustody<
            Self,
            WorkEvent,
        >>::prepare_source(progress);
        if let Some(SourceProgress::Offering(custody)) = progress.as_mut() {
            <ActionSettlementOf<HostedComputingActor> as SourceSettlementCustody<
                Self,
                WorkEvent,
            >>::offer_next_to_source(custody, self)
            .await;
        }
        <ActionSettlementOf<HostedComputingActor> as SourceSettlementCustody<
            Self,
            WorkEvent,
        >>::finish_source(progress);
        if !matches!(progress, Some(SourceProgress::Completed(_))) {
            return;
        }
        if self.observations.len() == self.expected
            && let Some(completion) = self.completion.take()
        {
            let delivered = completion.send(());
            assert!(delivered.is_ok());
        }
    }
    async fn next_local_event(&mut self) -> Result<WorkEvent, JoinError> {
        pending().await
    }
    async fn receive_retirement(
        interpreter: &mut Option<Self>,
        received: &mut Option<CapabilityRetirement<WorkEvent, Self::Retired>>,
    ) {
        if received.is_some() {
            return;
        }
        let Some(original) = interpreter.take() else {
            return;
        };
        *received = Some(CapabilityRetirement::without_activations(
            original.observations,
        ));
    }
}

#[derive(Default)]
pub(crate) struct TaskMeasurements {
    pub(crate) spawned: Vec<Id>,
    pub(crate) polls: HashMap<Id, (usize, usize)>,
}

#[expect(
    clippy::too_many_lines,
    reason = "Keep measured region boundaries and whole joined originals visible together."
)]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep measured region boundaries and whole joined originals visible together"
)]
fn measure_actor_work(allocation: WorkAllocation, requests: usize) -> (usize, usize) {
    let measurements = Arc::new(Mutex::new(TaskMeasurements {
        spawned: Vec::with_capacity(8),
        polls: HashMap::with_capacity(8),
    }));
    let spawned = Arc::clone(&measurements);
    let returned = Arc::clone(&measurements);
    let runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .on_task_spawn(move |task| spawned.lock().unwrap().spawned.push(task.id()))
        .on_before_task_poll(|_| begin_allocations())
        .on_after_task_poll(move |task| {
            // Disable counting before host instrumentation allocates or locks.
            let count = finish_allocations().expect("finite actor-poll allocation count");
            let mut measurements = returned.lock().unwrap();
            let totals = measurements.polls.entry(task.id()).or_default();
            totals.0 = totals
                .0
                .checked_add(count)
                .expect("finite measurement total");
            totals.1 += 1;
        })
        .build()
        .unwrap();
    let addresses = AddressSpace::new();
    let start = Arc::new(WorkBarrier::new(3));
    let mut actors = Vec::with_capacity(2);
    let mut completed_work = Vec::with_capacity(2);
    let construction = allocations_during(|| {
        for address in [MailAddr(1019), MailAddr(1021)] {
            let (completion, completed) = oneshot::channel();
            let first_work = Arc::clone(&start);
            completed_work.push(completed);
            let actor = runtime
                .block_on(spawn_root_with(
                    addresses.clone(),
                    Config::new(requests + 1),
                    address,
                    ComputingActor {
                        initialization_count: 0,
                        commands: Vec::with_capacity(requests + 1),
                    }
                    .stop_on_shutdown(),
                    move |_, _, _, _| MeasuredWork {
                        start: Some(first_work),
                        completion: Some(completion),
                        expected: requests,
                        allocation,
                        observations: Vec::with_capacity(requests),
                    },
                ))
                .unwrap();
            actors.push(actor);
        }
    });
    let ids: Vec<_> = actors
        .iter()
        .map(|actor| {
            actor
                .task
                .task
                .as_ref()
                .expect("the launched actor owns its join handle")
                .id()
        })
        .collect();
    assert_ne!(ids[0], ids[1]);
    let mut originals = Vec::with_capacity(requests * 2);
    let mut submissions = Vec::with_capacity(requests * 2);
    for actor in 0..2 {
        for ordinal in 0..requests {
            let values: Vec<_> = (0..1024).map(|value| value + ordinal as u64).collect();
            originals.push((
                actor,
                ordinal,
                values.as_ptr() as usize,
                values.iter().sum::<u64>(),
            ));
            submissions.push((actor, values));
        }
    }
    let started = Instant::now();
    runtime.block_on(async {
        for (actor, values) in submissions {
            let sent = actors[actor]
                .actor
                .send_from(MailAddr(1031), WorkCommand::Compute(values))
                .await;
            assert!(sent.is_ok());
        }
        // Every original typed input is admitted before the shared start.
        start.wait().await;
        for completed in completed_work {
            let completed = completed.await;
            assert!(completed.is_ok());
        }
    });
    let elapsed = started.elapsed();
    let mut outcomes = Vec::with_capacity(2);
    let cleanup = allocations_during(|| {
        runtime.block_on(async {
            for actor in actors {
                let sent = actor
                    .actor
                    .send_from(MailAddr(1033), WorkCommand::Finish)
                    .await;
                assert!(sent.is_ok());
                let (outcome, notification) = actor.task.finish().await;
                notification.expect("the actual termination was published");
                outcomes.push(outcome.expect("the joined actor returns its exact outcome"));
            }
        });
    });
    // Joining can wake before its after-poll hook; runtime drop completes it.
    drop(runtime);
    let mut work_allocations = 0;
    for (actor, outcome) in outcomes.into_iter().enumerate() {
        let ActorExecutionOutcome::Completed {
            behavior,
            residual:
                LocalResidual::Retired {
                    interpretation,
                    source,
                    received_interpretation,
                    received_source,
                    source_index,
                    acquired_ingress,
                    settlements,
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
                },
            completion,
            additional_failures,
        } = outcome
        else {
            panic!("whole measured actor retirement")
        };
        assert_eq!(operation_failures, ActorFailureAssessment::Incomplete);
        assert_eq!(
            descendant_report,
            ActorRetirementReport::new(
                RetirementAssessment::NotEstablished,
                ActorFailureAssessment::Incomplete
            )
        );
        assert!(interpretation.is_none());
        assert!(source.is_none());
        assert!(received_interpretation.is_none());
        assert!(received_source.is_none());
        assert!(source_index.is_none());
        assert!(acquired_ingress.is_none());
        assert!(terminal_report.is_none());
        assert!(retirement_failures.is_empty());
        assert!(additional_failures.is_empty());
        assert!(capability_failures.is_empty());
        assert!(unread_owner_cancellation.is_none());
        assert!(matches!(completion, Completion::Stopped));
        assert_eq!(behavior.base().initialization_count, 1);
        assert_eq!(behavior.base().commands.len(), requests + 1);
        assert_eq!(
            &behavior.base().commands[..requests],
            vec![MailAddr(1031); requests]
        );
        assert_eq!(behavior.base().commands[requests], MailAddr(1033));
        assert!(ingress.control.is_empty() && ingress.high.is_empty() && ingress.normal.is_empty());
        assert!(activation_tasks.is_empty());
        assert_eq!(descendants.len(), requests);
        for &(before, after) in &descendants {
            let expected = match allocation {
                WorkAllocation::Original => 0,
                WorkAllocation::Additional => 1,
            };
            assert_eq!(
                after - before,
                expected,
                "interpreted allocation was not attributed to its actual actor poll"
            );
            work_allocations += after - before;
        }
        assert_eq!(settlements.len(), requests + 1);
        let mut returned = Vec::with_capacity(requests);
        for settlement in settlements {
            assert!(settlement.creations.is_empty());
            assert_eq!(settlement.sends.owned, NoSends);
            match settlement.become_ {
                Step::Continue => {
                    assert_eq!(settlement.sends.inner.len(), 1);
                    for work in settlement.sends.inner {
                        let SettledItem::Attempted(ItemSettlement::Accepted(work)) = work else {
                            panic!("complete original work receipt")
                        };
                        returned.push(work);
                    }
                }
                Step::Stop(_) => assert!(settlement.sends.inner.is_empty()),
                Step::Goto(never) => match never {},
            }
        }
        assert_eq!(returned.len(), requests);
        for (turn, work) in returned.into_iter().enumerate() {
            // Driver retains the newest settlement at the front.
            let ordinal = requests - 1 - turn;
            let (_, _, pointer, sum) = originals[actor * requests + ordinal];
            assert_eq!(work.values.as_ptr() as usize, pointer);
            assert_eq!(
                work.values,
                (0..1024)
                    .map(|value| value + ordinal as u64)
                    .collect::<Vec<_>>()
            );
            assert_eq!(work.sum, sum);
        }
    }
    let measurements = measurements.lock().unwrap();
    for id in &ids {
        assert!(measurements.spawned.contains(id));
    }
    let actor_allocations: usize = ids.iter().map(|id| measurements.polls[id].0).sum();
    let actor_polls: usize = ids.iter().map(|id| measurements.polls[id].1).sum();
    println!(
        "workers=2 actor_ids={ids:?} observed_spawned_ids={:?} requests={} elapsed={elapsed:?} requests_per_second={} controller_construction={construction} controller_joined_cleanup={cleanup} selected_actor_polls={actor_polls} selected_actor_poll_allocations={actor_allocations} interpreted_work_allocations={work_allocations}; timing includes typed delivery/shared async batch-start/custody completion; runtime construction/off-poll worker allocations and host reporting excluded; no whole-runtime total",
        measurements.spawned,
        requests * 2,
        f64::from(u32::try_from(requests * 2).expect("measured workload fits u32"))
            / elapsed.as_secs_f64()
    );
    (work_allocations, actor_allocations)
}

#[test]
fn interpreted_allocations_belong_to_actual_actor_polls() {
    let original = measure_actor_work(WorkAllocation::Original, 4);
    let additional = measure_actor_work(WorkAllocation::Additional, 4);
    assert_eq!(original.0, 0);
    assert_eq!(additional.0, 8);
}

#[test]
#[ignore = "Explicit scoped execution measurement, not an ordinary test or full EV30 benchmark."]
fn measure_independent_actor_throughput_and_scoped_allocations() {
    let measurement = measure_actor_work(WorkAllocation::Original, 128);
    assert_eq!(measurement.0, 0);
}
#[test]
fn task_poll_allocation_measurement_finishes_after_future_panic() {
    let observed = Arc::new(Mutex::new(Vec::with_capacity(4)));
    let returned = Arc::clone(&observed);
    let runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .on_before_task_poll(|_| begin_allocations())
        .on_after_task_poll(move |task| {
            let count = finish_allocations();
            returned.lock().unwrap().push((task.id(), count));
        })
        .build()
        .unwrap();
    let task = runtime.spawn(async { panic!("measured task future panicked") });
    let id = task.id();
    let joined = runtime.block_on(task);
    drop(runtime);
    let failure = joined.expect_err("original task panic");
    assert!(failure.is_panic());
    assert_eq!(failure.id(), id);
    let observed = observed.lock().unwrap();
    assert_eq!(observed.len(), 1);
    assert_eq!(observed[0].0, id);
    assert!(observed[0].1.is_ok());
}
