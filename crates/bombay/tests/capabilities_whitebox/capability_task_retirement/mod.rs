use crate::MailboxCapacity;

use crate::address::{ApplicationAddresses, MailAddr};
use crate::capabilities::children::{ChildBindings, ChildBindingsIn};
use crate::capabilities::reports::TerminalReportTransaction;
use crate::capabilities::{ActionInterpreter, RetireCapabilities};
use crate::capabilities::{ApplicationCapabilities, ApplicationCapabilityInputs, NoParent};
use crate::launch::{ActorSpace, LocalExecution, spawn_local_execution};
use crate::local::environment::{LocalResidual, RetirementResources};
use crate::local::execution::LocalRetirementRequest;
use crate::local::ingress::StandardIngress;
use crate::local::settlement::CapabilityRetirement;
use crate::termination::TerminalReportDisposition;
use crate::topology::AppSpaces;
use crate::worker_preparation::{WorkerPreparationSource, WorkerPreparationStart};
use crate::{
    ActorExecutionOutcome, ActorFailureAssessment, ActorRetirementReport, RetirementAssessment,
};
use behavior::{
    ActionItem, ActionItemResult, Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorAddr,
    BehaviorBase, ChildCons, ChildCreationOutcome, ChildProduct, Children, ComposedEvent,
    CreateChild, CreationId, CreationRejection, CreationSequence, Creations, EndpointAddress,
    EstablishChild, EstablishedRecipient, EventIngress, Here, InitializationTurn, InjectEvent,
    Inside, InterpretItem, InterpreterRequests, ItemSettlement, MessageProtocol, Never, NoBirths,
    NoChildren, NoSends, Protocol, RetirementBirths, RoutedCreation, SendEffects, SendLayer,
    SourceActions, SourceAdmission, Step, Stopped, User, UserEvent,
};
use behavior_actors::ShutdownRequested;
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, PendingWorkerPreparation, PrepareWorkers, StartWorker,
    StartingWorkerPreparation, StartupPermit, StartupPlan, WorkerPreparation, WorkerSource,
    WorkerStartup, WorkerStartupGrant,
};
use bombay_engine::Completion;
use communication::{Config, ControlClosed, ControlSender, Drained};
use core::future::{Future, poll_fn};
use core::ops::ControlFlow;
use core::task::Poll;
use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Instant;
use tokio::sync::Mutex as TaskCustody;
use tokio::sync::oneshot;
use tokio::task::{self, Id, JoinError};
/// Factual identity of the original Tokio producer, before or after its first poll.
#[derive(Debug, Eq, PartialEq)]
enum WorkerCapabilityTask {
    Unpolled,
    Started(Id),
}

/// Exact source boundary of the original payload moved into Tokio's `JoinError`.
#[derive(Debug, Eq, PartialEq)]
enum WorkerCapabilityOperation {
    Construction,
    Execution,
    Disposal,
    Receiving,
}

/// Original native cause at one known task-owned boundary.
struct WorkerCapabilityFailure {
    operation: WorkerCapabilityOperation,
    payload: Box<dyn Any + Send>,
}

impl WorkerCapabilityFailure {
    fn into_parts(self) -> (WorkerCapabilityOperation, Box<dyn Any + Send>) {
        (self.operation, self.payload)
    }
}

/// Only source phases whose concrete values remain owned by the runtime.
enum WorkerPreparationPhase<Source, Role, Worker, Plan, Context>
where
    Source: WorkerSource<Role, Worker, Plan>,
    Worker: Behavior + Send,
    Plan: StartupPlan,
{
    Starting(StartingWorkerPreparation<Source, Role, Worker, Plan, Context>),
    Pending(PendingWorkerPreparation<Source, Role, Worker, Plan, Context>),
    /// The completed report was actually moved into `Event::inject_at`.
    ReportTransferred,
}

/// Outside-task source phase, acquired Event and additional original failures.
struct WorkerPreparationCustody<Source, Role, Worker, Plan, Context, Event>
where
    Source: WorkerSource<Role, Worker, Plan>,
    Worker: Behavior + Send,
    Plan: StartupPlan,
{
    task: WorkerCapabilityTask,
    phase: Option<WorkerPreparationPhase<Source, Role, Worker, Plan, Context>>,
    event: Option<Event>,
    failures: Vec<WorkerCapabilityFailure>,
    resumed_failure_origin: Option<WorkerCapabilityOperation>,
}

/// Preserve actual Ready reply across disposal of its borrowing future.
/// The output remains caller-local until the source borrow has ended.
async fn capability_work_reply<Work>(
    constructed: Result<Work, WorkerCapabilityFailure>,
) -> (
    Result<Work::Output, WorkerCapabilityFailure>,
    Option<WorkerCapabilityFailure>,
)
where
    Work: Future + Send,
{
    let mut work = match constructed {
        Ok(work) => Some(Box::pin(work)),
        Err(failure) => return (Err(failure), None),
    };
    poll_fn(move |cx| {
        let polled = {
            let current = work.as_mut().expect("only pending work can be polled");
            catch_unwind(AssertUnwindSafe(|| current.as_mut().poll(cx)))
        };
        match polled {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(reply)) => {
                // reply is closure-local, not captured across a Pending.
                // take removes the owning pinned future before wrapper Ready.
                let disposal = catch_unwind(AssertUnwindSafe(|| drop(work.take())))
                    .err()
                    .map(|payload| WorkerCapabilityFailure {
                        operation: WorkerCapabilityOperation::Disposal,
                        payload,
                    });
                Poll::Ready((Ok(reply), disposal))
            }
            Err(payload) => {
                // Drop runs after catch returned, outside primary unwind.
                let disposal = catch_unwind(AssertUnwindSafe(|| drop(work.take())))
                    .err()
                    .map(|payload| WorkerCapabilityFailure {
                        operation: WorkerCapabilityOperation::Disposal,
                        payload,
                    });
                Poll::Ready((
                    Err(WorkerCapabilityFailure {
                        operation: WorkerCapabilityOperation::Execution,
                        payload,
                    }),
                    disposal,
                ))
            }
        }
    })
    .await
}

/// Keep original source metadata outside the task without output lifetime bounds.
#[expect(
    clippy::type_complexity,
    clippy::too_many_lines,
    reason = "Keep the original source/role/worker/plan/Event cell and its exhaustive borrowing work, acquired reply, disposal, phase advancement and native handoff in one owning transaction."
)]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn prepare_workers<Source, Role, Worker, Plan, Context, Event, Path>(
    custody: &Arc<
        TaskCustody<WorkerPreparationCustody<Source, Role, Worker, Plan, Context, Event>>,
    >,
    control: &ControlSender<Event>,
) where
    Source: WorkerPreparationSource<Role, Worker, Plan>,
    Role: Send + Sync,
    Worker: Behavior + Send,
    Plan: StartupPlan,
    Context: Send + Sync,
    Event: InjectEvent<WorkerPreparation<Source, Role, Worker, Plan>, Path>,
{
    loop {
        let mut original = custody.lock().await;
        original.task = WorkerCapabilityTask::Started(task::id());
        let WorkerPreparationCustody {
            phase,
            event,
            failures,
            resumed_failure_origin,
            task: _,
        } = &mut *original;
        let completed = match phase
            .as_mut()
            .expect("original source phase stays installed during work")
        {
            WorkerPreparationPhase::Starting(request) => {
                let (source, role) = request.source_and_role();
                let constructed = catch_unwind(AssertUnwindSafe(move || {
                    let source = source;
                    source.prepare_first(role)
                }))
                .map_err(|payload| WorkerCapabilityFailure {
                    operation: WorkerCapabilityOperation::Construction,
                    payload,
                });
                let (reply, disposal) = capability_work_reply(constructed).await;
                let reply = match reply {
                    Ok(reply) => Some(reply),
                    Err(failure) => {
                        failures.push(failure);
                        None
                    }
                };
                if let Some(failure) = disposal {
                    failures.push(failure);
                }
                match reply {
                    Some(reply) => {
                        let WorkerPreparationPhase::Starting(request) =
                            phase.take().expect("same original starting phase")
                        else {
                            panic!("polled the starting phase");
                        };
                        let next = match reply {
                            WorkerPreparationStart::Submitted(submission) => {
                                request.accept(submission)
                            }
                            WorkerPreparationStart::WorkerRejected(reason) => {
                                ControlFlow::Break(request.reject(reason))
                            }
                            WorkerPreparationStart::SourceRejected(reason) => {
                                ControlFlow::Break(request.reject_source(reason))
                            }
                        };
                        match next {
                            ControlFlow::Continue(request) => {
                                *phase = Some(WorkerPreparationPhase::Pending(request));
                                None
                            }
                            ControlFlow::Break(report) => Some(report),
                        }
                    }
                    None => None,
                }
            }
            WorkerPreparationPhase::Pending(request) => {
                let (source, role) = request.source_and_role();
                let constructed = catch_unwind(AssertUnwindSafe(move || {
                    let source = source;
                    source.prepare_next(role)
                }))
                .map_err(|payload| WorkerCapabilityFailure {
                    operation: WorkerCapabilityOperation::Construction,
                    payload,
                });
                let (reply, disposal) = capability_work_reply(constructed).await;
                let reply = match reply {
                    Ok(reply) => Some(reply),
                    Err(failure) => {
                        failures.push(failure);
                        None
                    }
                };
                if let Some(failure) = disposal {
                    failures.push(failure);
                }
                match reply {
                    Some(reply) => {
                        let WorkerPreparationPhase::Pending(request) =
                            phase.take().expect("same original pending phase")
                        else {
                            panic!("polled the pending phase");
                        };
                        let next = match reply {
                            Ok(submission) => request.accept(submission),
                            Err(reason) => ControlFlow::Break(request.reject(reason)),
                        };
                        match next {
                            ControlFlow::Continue(request) => {
                                *phase = Some(WorkerPreparationPhase::Pending(request));
                                None
                            }
                            ControlFlow::Break(report) => Some(report),
                        }
                    }
                    None => None,
                }
            }
            WorkerPreparationPhase::ReportTransferred => {
                panic!("one producer owns its report transfer")
            }
        };
        if let Some(report) = completed {
            // The original report is deliberately consumed by this actual
            // receiving conversion. No intact source is claimed afterward.
            *phase = Some(WorkerPreparationPhase::ReportTransferred);
            match catch_unwind(AssertUnwindSafe(|| Event::inject_at(report))) {
                Ok(acquired) => *event = Some(acquired),
                Err(payload) => failures.push(WorkerCapabilityFailure {
                    operation: WorkerCapabilityOperation::Receiving,
                    payload,
                }),
            }
        }
        if !failures.is_empty() {
            // Every other actual failure and the surviving phase/Event stay in
            // the actor-owned cell. Tokio receives the exact earliest payload.
            let (origin, first) = failures.remove(0).into_parts();
            *resumed_failure_origin = Some(origin);
            resume_unwind(first);
        }
        match phase {
            Some(WorkerPreparationPhase::ReportTransferred) => {
                let acquired = event
                    .take()
                    .expect("normal receiving acquired its exact Event");
                match control.send(acquired) {
                    Ok(()) => {}
                    Err(ControlClosed(acquired)) => *event = Some(acquired),
                }
                return;
            }
            Some(WorkerPreparationPhase::Starting(_) | WorkerPreparationPhase::Pending(_)) => {}
            None => panic!("pure phase transition reinstalls original custody"),
        }
    }
}

/// Original grant and endpoint remain outside the Plan's owning future.
struct WorkerStartupCustody<W, P, Event>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    P: StartupPlan,
{
    task: WorkerCapabilityTask,
    permit: StartupPermit<W>,
    grant: WorkerStartupGrant<W, P>,
    event: Option<Event>,
    failures: Vec<WorkerCapabilityFailure>,
    resumed_failure_origin: Option<WorkerCapabilityOperation>,
}

async fn activate_worker<W, P, Event, Path>(
    plan: P,
    custody: &Arc<TaskCustody<WorkerStartupCustody<W, P, Event>>>,
    control: &ControlSender<Event>,
) where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    P: StartupPlan,
    Event: InjectEvent<WorkerStartup<W, P>, Path>,
{
    let mut original = custody.lock().await;
    original.task = WorkerCapabilityTask::Started(task::id());
    let constructed = catch_unwind(AssertUnwindSafe(move || plan.start())).map_err(|payload| {
        WorkerCapabilityFailure {
            operation: WorkerCapabilityOperation::Construction,
            payload,
        }
    });
    let (reply, disposal) = capability_work_reply(constructed).await;
    let reply = match reply {
        Ok(reply) => Some(reply),
        Err(failure) => {
            original.failures.push(failure);
            None
        }
    };
    if let Some(failure) = disposal {
        original.failures.push(failure);
    }
    if let Some(reply) = reply {
        // Selected StartupPlan outputs are already Send. No output static
        // bound or additional Send bound is imposed by this disposal boundary.
        // Original grant is borrowed; conversion may consume only its input.
        let input = original.grant.resolve(reply, Instant::now());
        match catch_unwind(AssertUnwindSafe(|| Event::inject_at(input))) {
            Ok(event) => original.event = Some(event),
            Err(payload) => original.failures.push(WorkerCapabilityFailure {
                operation: WorkerCapabilityOperation::Receiving,
                payload,
            }),
        }
    }
    if !original.failures.is_empty() {
        let (origin, payload) = original.failures.remove(0).into_parts();
        original.resumed_failure_origin = Some(origin);
        resume_unwind(payload);
    }
    let event = original
        .event
        .take()
        .expect("normal reply produced the actual Event");
    match control.send(event) {
        Ok(()) => {}
        Err(ControlClosed(event)) => original.event = Some(event),
    }
}

// This ordinary product has no lookup, scheduling or second task owner.
// Each vector is a passive ordered result lane; the original ActivationTasks
// remains the only owner of every spawned task and every resulting JoinError.
impl<Inner, Activation, Preparation> TerminalReportTransaction
    for (
        Option<Inner>,
        Activation,
        Preparation,
        Option<CapabilityRetirement<Inner::Event, Inner::Descendants>>,
    )
where
    Inner: TerminalReportTransaction + RetireCapabilities,
{
    fn finish_terminal_reports(&mut self, disposition: TerminalReportDisposition) {
        if let Some(inner) = self.0.as_mut() {
            inner.finish_terminal_reports(disposition);
        }
    }
}

impl<Inner, Activation, Preparation> RetireCapabilities
    for (
        Option<Inner>,
        Activation,
        Preparation,
        Option<CapabilityRetirement<Inner::Event, Inner::Descendants>>,
    )
where
    Inner: RetireCapabilities + Send,
    Inner::Event: Send,
    Inner::Descendants: Send,
    Activation: Send,
    Preparation: Send,
{
    type Event = Inner::Event;
    type Descendants = (Inner::Descendants, (Activation, Preparation));
    async fn next_local_event(&mut self) -> Result<Self::Event, JoinError> {
        self.0
            .as_mut()
            .expect("live original capabilities remain")
            .next_local_event()
            .await
    }
    fn next_deadline(&mut self) -> Option<Instant> {
        self.0
            .as_mut()
            .expect("live original capabilities remain")
            .next_deadline()
    }
    fn pop_due(&mut self, now: Instant) -> Option<Self::Event> {
        self.0
            .as_mut()
            .expect("live original capabilities remain")
            .pop_due(now)
    }
    async fn receive_retirement(
        capabilities: &mut Option<Self>,
        received: &mut Option<CapabilityRetirement<Self::Event, Self::Descendants>>,
    ) {
        if received.is_some() {
            return;
        }
        let Some(original) = capabilities.as_mut() else {
            return;
        };
        Inner::receive_retirement(&mut original.0, &mut original.3).await;
        if !matches!((&original.0, &original.3), (None, Some(_))) {
            return;
        }
        let Some((None, activation, preparation, Some(lower))) = capabilities.take() else {
            panic!("the complete lower retirement was checked without another callback");
        };
        let CapabilityRetirement {
            activation_tasks,
            descendants,
            operation_failures,
            descendant_report,
            terminal_report,
            retirement_failures,
        } = lower;
        *received = Some(CapabilityRetirement {
            activation_tasks,
            descendants: (descendants, (activation, preparation)),
            operation_failures,
            descendant_report,
            terminal_report,
            retirement_failures,
        });
    }
    async fn retire(self) -> CapabilityRetirement<Self::Event, Self::Descendants> {
        let mut capabilities = Some(self);
        let mut received = None;
        Self::receive_retirement(&mut capabilities, &mut received).await;
        received.expect("normal lower retirement installs its actual output")
    }
}

impl<Inner, Activation, Preparation, Event, Source, Input> SourceAdmission<Event, Source, Input>
    for ActionInterpreter<(
        Option<Inner>,
        Activation,
        Preparation,
        Option<CapabilityRetirement<Inner::Event, Inner::Descendants>>,
    )>
where
    Inner: SourceAdmission<Event, Source, Input> + RetireCapabilities + Send,
    Event: EventIngress<Source, Input>,
    Inner::Event: Send,
    Inner::Descendants: Send,
    Activation: Send,
    Preparation: Send,
    Input: Send,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "retain the original receiving-loan opaque future; an async function captures unused route tags and would require new lifetime bounds"
    )]
    fn admit_source(
        &mut self,
        input: &mut Option<Input>,
        received: &mut Option<Result<(), Input>>,
    ) -> impl Future<Output = ()> + Send {
        async move {
            self.capabilities_mut()
                .0
                .as_mut()
                .expect("live original capabilities remain")
                .admit_source(input, received)
                .await;
        }
    }
}

impl<Inner, Activation, Preparation, New, Event, Path>
    InterpretItem<Creations<CreateChild<MailAddr, New>>, Event, Path>
    for ActionInterpreter<(
        Option<Inner>,
        Activation,
        Preparation,
        Option<CapabilityRetirement<Inner::Event, Inner::Descendants>>,
    )>
where
    Inner: InterpretItem<Creations<CreateChild<MailAddr, New>>, Event, Path>
        + RetireCapabilities
        + Send,
    New: Send,
    Inner::Event: Send,
    Inner::Descendants: Send,
    Activation: Send,
    Preparation: Send,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "retain the original receiving-loan opaque future; an async function captures unused route tags and would require new lifetime bounds"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <Creations<CreateChild<MailAddr, New>> as ActionItem>::Input<'a>,
        received: &'a mut Option<<Creations<CreateChild<MailAddr, New>> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        Creations<CreateChild<MailAddr, New>>: 'a,
    {
        async move {
            <Inner as InterpretItem<Creations<CreateChild<MailAddr, New>>, Event, Path>>::interpret_item(
                self.capabilities_mut().0.as_mut().expect("live original capabilities remain"), input, received,
            ).await;
        }
    }
}

impl<Inner, Activation, Preparation, Position, Child> EstablishChild<Position, Child>
    for ActionInterpreter<(
        Option<Inner>,
        Activation,
        Preparation,
        Option<CapabilityRetirement<Inner::Event, Inner::Descendants>>,
    )>
where
    Inner: EstablishChild<Position, Child> + RetireCapabilities + Send,
    Child: Behavior<Protocol: Protocol<Addr = MailAddr>> + Send,
    Inner::Event: Send,
    Inner::Descendants: Send,
    Activation: Send,
    Preparation: Send,
{
    async fn establish_child(
        &mut self,
        creation: RoutedCreation<MailAddr, Child>,
    ) -> ItemSettlement<
        RoutedCreation<MailAddr, Child>,
        ChildCreationOutcome<Child, Position>,
        CreationRejection,
        Never,
    > {
        self.capabilities_mut()
            .0
            .as_mut()
            .expect("live original capabilities remain")
            .establish_child(creation)
            .await
    }
}

impl<C, N, Parent, Bindings, W, P, Preparation, Path>
    InterpretItem<StartWorker<W, P>, C::Event, Path>
    for ActionInterpreter<(
        Option<ApplicationCapabilities<C, N, Parent, Bindings>>,
        Arc<Mutex<Vec<Arc<TaskCustody<WorkerStartupCustody<W, P, C::Event>>>>>>,
        Preparation,
        Option<CapabilityRetirement<
            <ApplicationCapabilities<C, N, Parent, Bindings> as RetireCapabilities>::Event,
            <ApplicationCapabilities<C, N, Parent, Bindings> as RetireCapabilities>::Descendants,
        >>,
    )>
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    C::Event: InjectEvent<WorkerStartup<W, P>, Path> + Send + 'static,
    W: Behavior + 'static,
    BehaviorAddr<W>: EndpointAddress,
    EstablishedRecipient<W::Protocol>: Send,
    StartupPermit<W>: Send,
    P: StartupPlan + 'static,
    Preparation: Send,
    ApplicationCapabilities<C, N, Parent, Bindings>: RetireCapabilities,
    Self: Send,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "retain the original receiving-loan opaque future; an async function captures unused route tags and would require new lifetime bounds"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <StartWorker<W, P> as ActionItem>::Input<'a>,
        received: &'a mut Option<<StartWorker<W, P> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        StartWorker<W, P>: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(request) = input.as_ref() else {
                return;
            };
            self.capabilities_mut().0.as_mut().expect("live original capabilities remain").inject_control_event::<_, Path>(request.started());
            let Some(request) = input.take() else {
                return;
            };
            let settlement = {
        let (permit, plan, grant) = request.into_parts();
        let custody = Arc::new(TaskCustody::new(WorkerStartupCustody {
            task: WorkerCapabilityTask::Unpolled,
            permit,
            grant,
            event: None,
            failures: Vec::new(),
            resumed_failure_origin: None,
        }));
        self.capabilities_mut()
            .1
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(custody.clone());
        let control = self.capabilities_mut().0.as_ref().expect("live original capabilities remain").control.clone();
        self.capabilities_mut()
            .0
            .as_mut().expect("live original capabilities remain")
            .activation_tasks
            .as_mut().expect("live original capability tasks remain")
            .spawn(async move {
                activate_worker::<W, P, C::Event, Path>(plan, &custody, &control).await;
                Ok(())
            });
        ItemSettlement::Accepted(())

            };
            *received = Some(settlement);

        }
    }
}

impl<C, N, Parent, Bindings, Source, Role, W, P, Context, Activation, Path>
    InterpretItem<PrepareWorkers<Source, Role, W, P, Context>, C::Event, Path>
    for ActionInterpreter<(
        Option<ApplicationCapabilities<C, N, Parent, Bindings>>,
        Activation,
        Arc<
            Mutex<
                Vec<Arc<TaskCustody<WorkerPreparationCustody<Source, Role, W, P, Context, C::Event>>>>,
            >,
        >,
        Option<CapabilityRetirement<
            <ApplicationCapabilities<C, N, Parent, Bindings> as RetireCapabilities>::Event,
            <ApplicationCapabilities<C, N, Parent, Bindings> as RetireCapabilities>::Descendants,
        >>,
    )>
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    C::Event: InjectEvent<WorkerPreparation<Source, Role, W, P>, Path> + Send + 'static,
    Source: WorkerPreparationSource<Role, W, P> + Send + 'static,
    Role: Send + Sync + 'static,
    W: Behavior + Send + 'static,
    P: StartupPlan + 'static,
    Context: Send + Sync + 'static,
    Activation: Send,
    ApplicationCapabilities<C, N, Parent, Bindings>: RetireCapabilities,
    Self: Send,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "retain the original receiving-loan opaque future; an async function captures unused route tags and would require new lifetime bounds"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <PrepareWorkers<Source, Role, W, P, Context> as ActionItem>::Input<'a>,
        received: &'a mut Option<<PrepareWorkers<Source, Role, W, P, Context> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        PrepareWorkers<Source, Role, W, P, Context>: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(request) = input.take() else {
                return;
            };
            let settlement = {
        let (receipt, starting) = request.start();
        let custody = Arc::new(TaskCustody::new(WorkerPreparationCustody {
            task: WorkerCapabilityTask::Unpolled,
            phase: Some(WorkerPreparationPhase::Starting(starting)),
            event: None,
            failures: Vec::new(),
            resumed_failure_origin: None,
        }));
        self.capabilities_mut()
            .2
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(custody.clone());
        let control = self.capabilities_mut().0.as_ref().expect("live original capabilities remain").control.clone();
        self.capabilities_mut()
            .0
            .as_mut().expect("live original capabilities remain")
            .activation_tasks
            .as_mut().expect("live original capability tasks remain")
            .spawn(async move {
                prepare_workers::<Source, Role, W, P, Context, C::Event, Path>(&custody, &control).await;
                Ok(())
            });
        ItemSettlement::Accepted(receipt)

            };
            *received = Some(settlement);

        }
    }
}

mod activation_declaration;
mod grouped_preparation;

use std::mem;
use std::panic::panic_any;
use std::pin::Pin;
use std::rc::Rc;
use std::task::Context;

enum WorkDisposal {
    Ordinary,
    Panicked(Arc<Vec<u8>>),
}
struct BorrowedCapabilityWork<'a> {
    original: &'a Vec<u8>,
    disposal: WorkDisposal,
}
impl<'a> Future for BorrowedCapabilityWork<'a> {
    type Output = (&'a Vec<u8>, Rc<Vec<u8>>);
    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Ready((self.original, Rc::new(vec![151, 157])))
    }
}
impl Drop for BorrowedCapabilityWork<'_> {
    fn drop(&mut self) {
        let disposal = mem::replace(&mut self.disposal, WorkDisposal::Ordinary);
        match disposal {
            WorkDisposal::Ordinary => {}
            WorkDisposal::Panicked(payload) => panic_any(payload),
        }
    }
}

#[tokio::test]
async fn borrowed_ready_reply_survives_native_disposal_without_output_send_bound() {
    let source = vec![139, 149];
    let original_source_pointer = source.as_ptr();
    let cause = Arc::new(vec![163, 167]);
    let original_cause = Arc::downgrade(&cause);
    let (reply, disposal) = capability_work_reply(Ok(BorrowedCapabilityWork {
        original: &source,
        disposal: WorkDisposal::Panicked(cause),
    }))
    .await;
    let (copied, original_reply) = match reply {
        Ok(reply) => reply,
        Err(failure) => {
            drop(failure);
            panic!("actual Ready is acquired before disposal")
        }
    };
    let reply_original = Rc::downgrade(&original_reply);
    assert_eq!(copied, &source);
    assert_eq!(copied.as_ptr(), original_source_pointer);
    assert_eq!(original_reply.as_slice(), [151, 157]);
    let failure = disposal.expect("actual original future destructor panicked");
    assert_eq!(failure.operation, WorkerCapabilityOperation::Disposal);
    assert_eq!(original_cause.strong_count(), 1);
    assert_eq!(reply_original.strong_count(), 1);
    drop(failure);
    let cause_released = original_cause.strong_count();
    let reply_retained = reply_original.strong_count();
    drop(original_reply);
    let reply_released = reply_original.strong_count();
    assert_eq!(cause_released, 0);
    assert_eq!(reply_retained, 1);
    assert_eq!(reply_released, 0);
}

struct PanickingCapabilityWork {
    poll: Option<Arc<Vec<u8>>>,
    disposal: Option<Arc<Vec<u8>>>,
}
impl Future for PanickingCapabilityWork {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        panic_any(self.poll.take().expect("one original poll cause"));
    }
}
impl Drop for PanickingCapabilityWork {
    fn drop(&mut self) {
        if let Some(payload) = self.disposal.take() {
            panic_any(payload);
        }
    }
}
#[tokio::test]
async fn capability_poll_and_disposal_keep_both_original_native_causes() {
    let poll = Arc::new(vec![173]);
    let poll_original = Arc::downgrade(&poll);
    let disposal = Arc::new(vec![179]);
    let disposal_original = Arc::downgrade(&disposal);
    let (reply, disposed) = capability_work_reply(Ok(PanickingCapabilityWork {
        poll: Some(poll),
        disposal: Some(disposal),
    }))
    .await;
    let Err(primary) = reply else {
        panic!("the genuine poll panics")
    };
    let secondary = disposed.expect("the genuine destructor independently panics");
    assert_eq!(primary.operation, WorkerCapabilityOperation::Execution);
    assert_eq!(secondary.operation, WorkerCapabilityOperation::Disposal);
    assert_eq!(poll_original.strong_count(), 1);
    assert_eq!(disposal_original.strong_count(), 1);
    drop((primary, secondary));
    let released = (
        poll_original.strong_count(),
        disposal_original.strong_count(),
    );
    assert_eq!(released, (0, 0));
}
use activation_declaration::{
    ActivationEndpoint, ActivationWork, ActivationWorker, initialize_activation,
};
use behavior::{ChildChoice, CreationKind, CreationSettlement, SettledItem};
use grouped_preparation::{
    GroupedPreparation, PreparationSource, ReplacementWorker, WorkerRole, admitted_group,
};

struct CapabilityChild {
    #[expect(
        dead_code,
        reason = "the child owns its original allocation; the test observes its disposal through a weak owner"
    )]
    original: Arc<Vec<u8>>,
}
impl BehaviorBase for CapabilityChild {
    type Base = Self;
    fn base(&self) -> &Self {
        self
    }
}
impl Behavior for CapabilityChild {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = User<MailAddr, Never>;
    type Sends = NoSends;
    type Birth = NoBirths;
    type Ph = Never;
    type Error = Never;
    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(Actions::stop())
    }
    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {}
    }
}

enum CapabilityEvent {
    Activation(WorkerStartup<ActivationWorker, ActivationWork>),
    Preparation(
        WorkerPreparation<PreparationSource, WorkerRole, ReplacementWorker, ImmediateStartup>,
    ),
    ActivationSource(ActionItemResult<StartWorker<ActivationWorker, ActivationWork>>),
    PreparationSource(ActionItemResult<GroupedPreparation>),
    Shutdown(ShutdownRequested),
}
impl UserEvent for CapabilityEvent {
    type Addr = MailAddr;
    type Message = Never;
    fn user(_: MailAddr, message: Never) -> Self {
        match message {}
    }
    fn into_user(self) -> Result<User<MailAddr, Never>, Self> {
        Err(self)
    }
}
impl ComposedEvent for CapabilityEvent {
    type Inner = User<MailAddr, Never>;
    fn from_inner(event: Self::Inner) -> Self {
        match event.message {}
    }
}
impl InjectEvent<WorkerStartup<ActivationWorker, ActivationWork>, Here> for CapabilityEvent {
    fn inject_at(event: WorkerStartup<ActivationWorker, ActivationWork>) -> Self {
        Self::Activation(event)
    }
}
impl
    InjectEvent<
        WorkerPreparation<PreparationSource, WorkerRole, ReplacementWorker, ImmediateStartup>,
        Inside<Here>,
    > for CapabilityEvent
{
    fn inject_at(
        event: WorkerPreparation<
            PreparationSource,
            WorkerRole,
            ReplacementWorker,
            ImmediateStartup,
        >,
    ) -> Self {
        Self::Preparation(event)
    }
}
impl
    EventIngress<
        StartWorker<ActivationWorker, ActivationWork>,
        ActionItemResult<StartWorker<ActivationWorker, ActivationWork>>,
    > for CapabilityEvent
{
    fn ingress(event: ActionItemResult<StartWorker<ActivationWorker, ActivationWork>>) -> Self {
        Self::ActivationSource(event)
    }
}
impl EventIngress<GroupedPreparation, ActionItemResult<GroupedPreparation>> for CapabilityEvent {
    fn ingress(event: ActionItemResult<GroupedPreparation>) -> Self {
        Self::PreparationSource(event)
    }
}
impl InjectEvent<ShutdownRequested, Here> for CapabilityEvent {
    fn inject_at(event: ShutdownRequested) -> Self {
        Self::Shutdown(event)
    }
}

struct CapabilityParent {
    original: Arc<Vec<u8>>,
    child: Option<CapabilityChild>,
    creation: CreationId,
    activation: Option<StartWorker<ActivationWorker, ActivationWork>>,
    preparation: Option<GroupedPreparation>,
    received: Vec<CapabilityEvent>,
}
impl BehaviorBase for CapabilityParent {
    type Base = Self;
    fn base(&self) -> &Self {
        self
    }
}
impl Behavior for CapabilityParent {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = CapabilityEvent;
    type Sends = SendLayer<
        InterpreterRequests<StartWorker<ActivationWorker, ActivationWork>>,
        SourceActions<GroupedPreparation>,
    >;
    type Birth = RetirementBirths<
        <ChildCons<MailAddr, CapabilityChild, NoChildren> as ChildProduct<MailAddr>>::Choice,
    >;
    type Ph = Never;
    type Error = Never;
    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        let child = self.child.take().expect("one genuine original leaf child");
        let activation = self
            .activation
            .take()
            .expect("one actual public activation request");
        let preparation = self
            .preparation
            .take()
            .expect("one actual public grouped request");
        let creates = Children::<MailAddr>::new()
            .child(self.creation, child)
            .into_creates();
        Ok(Actions::new(
            SendLayer::new(
                InterpreterRequests::one(activation),
                SourceActions::sending(preparation),
            ),
            creates,
            Step::Continue,
        ))
    }
    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        self.received.push(event);
        // This test-only domain policy stops on its first actual control
        // input. Environment retirement still joins both admitted tasks.
        Ok(Actions::stop())
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the single actual startup/source arbitration, original task/child joins and every complete typed custody/discharge oracle together so finite omissions fail only after cleanup."
)]
async fn actual_parent_retirement_keeps_both_capability_lanes_and_joined_child() {
    let endpoint = Arc::new(vec![107, 109]);
    let endpoint_original = Arc::downgrade(&endpoint);
    let cause = Arc::new(vec![113, 127]);
    let cause_original = Arc::downgrade(&cause);
    let (mut proxy, report, activation_creation) =
        initialize_activation(endpoint, ActivationWork::Panicked(cause));
    let actions = proxy
        .on(report)
        .unwrap_or_else(|_| panic!("genuine proxy activation issuance"));
    activation_declaration::assert_proxy_actions(&actions, 0, &[], 0, 1, 0);
    let mut requests = actions.sends.worker_startups.into_requests();
    let activation = requests.pop().expect("one genuine StartWorker");
    assert_eq!(requests.len(), 0);
    let expected_worker = activation.worker();
    assert_eq!(expected_worker.creation(), activation_creation);
    let material = Arc::new(vec![40, 41]);
    let worker = Arc::new(vec![50, 51]);
    let first = Arc::new(vec![10]);
    let current = Arc::new(vec![20]);
    let tail = Arc::new(vec![30]);
    let originals = [
        Arc::downgrade(&material),
        Arc::downgrade(&worker),
        Arc::downgrade(&first),
        Arc::downgrade(&current),
        Arc::downgrade(&tail),
    ];
    let roles = OrderedRoles::new(WorkerRole(first), [WorkerRole(current), WorkerRole(tail)])
        .expect("three distinct original roles");
    let preparation = admitted_group(
        PreparationSource {
            material,
            first_worker: Some(worker),
            requested_roles: Vec::new(),
        },
        roles,
    )
    .await;
    let original_parent = Arc::new(vec![43, 47]);
    let parent_original = Arc::downgrade(&original_parent);
    let original_child = Arc::new(vec![31, 37]);
    let child_original = Arc::downgrade(&original_child);
    let mut creations = CreationSequence::new();
    let creation = creations.issue().expect("actual parent namespace");
    let roots = ActorSpace::<MessageProtocol<MailAddr, Never>>::new();
    let actor_spaces = Arc::new(AppSpaces::default());
    let allocations = ApplicationAddresses::new();
    let activation_lane = Arc::new(Mutex::new(Vec::new()));
    let preparation_lane = Arc::new(Mutex::new(Vec::new()));
    let receiving_activation = activation_lane.clone();
    let receiving_preparation = preparation_lane.clone();
    let parent = CapabilityParent {
        original: original_parent,
        child: Some(CapabilityChild {
            original: original_child,
        }),
        creation,
        activation: Some(activation),
        preparation: Some(preparation),
        received: Vec::new(),
    };
    let LocalExecution {
        cancellation: authority,
        startup,
        control: (),
        task,
        termination_notification,
    } = spawn_local_execution::<CapabilityParent, _, StandardIngress, _, _, _>(
        roots.clone(),
        Config::new(2),
        MailAddr::APPLICATION_ROOT,
        parent,
        move |control, terminal_reports, timers, observations| {
            let capabilities = ApplicationCapabilities::<
                CapabilityParent,
                AppSpaces,
                NoParent,
                ChildBindings<CapabilityParent>,
            >::new_with_bindings(
                ApplicationCapabilityInputs {
                    address: MailAddr::APPLICATION_ROOT,
                    actor_spaces: actor_spaces.clone(),
                    allocations,
                    mailbox_capacity: MailboxCapacity::default(),
                    control,
                    timers,
                    observations,
                    terminal_reports,
                },
                ChildBindingsIn::<CapabilityParent, AppSpaces>::new_in(actor_spaces.as_ref()),
            );
            ActionInterpreter::new((
                Some(capabilities),
                receiving_activation,
                receiving_preparation,
                None,
            ))
        },
        |environment| {
            let (publication, startup) = oneshot::channel();
            let environment = environment.publish_with(move |actor| {
                let admitted = publication.send(actor);
                match admitted {
                    Ok(()) => {}
                    Err(actor) => drop(actor),
                }
            });
            (environment, startup, ())
        },
    );
    let original_root_task = task.id();
    // The initial source admission is transitive Driver work before publication.
    // Both background tasks remain owned by the original retirement path.
    let publication = startup.await;
    let joined = task.await;
    let notification = termination_notification
        .await
        .expect("the actual termination producer transferred its result");
    notification.expect("the ordinary termination publication succeeded");
    drop(authority);
    let outcome = match joined {
        Ok(outcome) => outcome,
        Err(error) => panic!("unexpected raw root fault {error:?}"),
    };
    let (mut behavior, residual, additional_failures, retirement_panics, disposition) =
        match outcome {
            ActorExecutionOutcome::Completed {
                behavior,
                residual,
                additional_failures,
                retirement_panics,
                completion:
                    Completion::RetirementRequested(LocalRetirementRequest::CapabilityFailed(error)),
            } => (
                behavior,
                residual,
                additional_failures,
                retirement_panics,
                Err(error),
            ),
            ActorExecutionOutcome::Completed {
                behavior,
                residual,
                additional_failures,
                retirement_panics,
                completion,
            } => (
                behavior,
                residual,
                additional_failures,
                retirement_panics,
                Ok(completion),
            ),
            other => {
                drop(other);
                panic!(
                    "actual source arbitration returns Stop or the original capability task failure"
                )
            }
        };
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
                ingress:
                    Drained {
                        control,
                        high,
                        normal,
                    },
                descendants: ((), (returned_activation, returned_preparation)),
                descendant_report,
                mut capability_failures,
                terminal_report,
                retirement_failures,
                unread_owner_cancellation: unread,
                ..
            },
    } = residual
    else {
        panic!("normal joined residual owns its actual lane product")
    };
    assert!(Arc::ptr_eq(&activation_lane, &returned_activation));
    assert!(Arc::ptr_eq(&preparation_lane, &returned_preparation));
    drop((returned_activation, returned_preparation));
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
    // The source port deliberately arbitrates control and task completion
    // without priority. Preserve its actual primary cause, never predict it.
    match disposition {
        Ok(completion) => {
            assert!(matches!(completion, Completion::Stopped));
            assert_eq!(behavior.received.len(), 1);
            assert_eq!(control.len(), 1);
            assert_eq!(settlements.len(), 2);
            assert_eq!(capability_failures.len(), 2);
        }
        Err(failure) => {
            assert!(failure.is_panic());
            assert_eq!(behavior.received.len(), 0);
            assert_eq!(control.len(), 2);
            assert_eq!(settlements.len(), 1);
            assert_eq!(capability_failures.len(), 1);
            // This is the exact separately acquired primary JoinError;
            // append it to the outside receiving collection once.
            capability_failures.push(failure);
        }
    }
    assert_eq!(behavior.original.as_slice(), [43, 47]);
    assert!(behavior.child.is_none());
    assert!(behavior.activation.is_none());
    assert!(behavior.preparation.is_none());
    assert_eq!(behavior.creation, creation);
    assert!(publication.is_err());
    assert_eq!((high.len(), normal.len()), (0, 0));
    assert!(unread.is_none());
    let mut observed_inputs = mem::take(&mut behavior.received).into_iter().chain(control);
    let activation_input = observed_inputs
        .next()
        .expect("one original synchronous Started input");
    match activation_input {
        CapabilityEvent::Activation(report) => {
            assert_eq!(report.worker(), expected_worker);
            let started = proxy.on(report).unwrap_or_else(|_| {
                panic!("original proxy admits the exact actually received grant")
            });
            activation_declaration::assert_proxy_actions(&started, 0, &[], 0, 0, 0);
        }
        CapabilityEvent::Preparation(report) => {
            drop(report);
            panic!("unexpected completed preparation before the original Started")
        }
        CapabilityEvent::ActivationSource(receipt) => {
            drop(receipt);
            panic!("unexpected activation source receipt before the original Started")
        }
        CapabilityEvent::PreparationSource(_) | CapabilityEvent::Shutdown(_) => {
            panic!("the actual synchronous Started precedes source admission")
        }
    }
    let preparation_start = match observed_inputs
        .next()
        .expect("the actual preparation start returns to its source")
    {
        CapabilityEvent::PreparationSource(SettledItem::Attempted(ItemSettlement::Accepted(
            started,
        ))) => started,
        CapabilityEvent::Preparation(report) => {
            drop(report);
            panic!("unexpected completed preparation instead of its original start receipt")
        }
        CapabilityEvent::ActivationSource(receipt) => {
            drop(receipt);
            panic!("unexpected activation source receipt instead of the original preparation start")
        }
        CapabilityEvent::Activation(_)
        | CapabilityEvent::PreparationSource(_)
        | CapabilityEvent::Shutdown(_) => {
            panic!("the whole original accepted preparation start remains unread")
        }
    };
    let extra_input = observed_inputs.next();
    assert!(extra_input.is_none());
    assert_eq!(
        descendant_report,
        ActorRetirementReport::new(
            RetirementAssessment::Established,
            ActorFailureAssessment::NoFailuresFound
        ),
        "the pure stop leaf joins into its parent's report without a failure"
    );
    // Stop adds one actual front settlement; a primary task failure does
    // not. In either case preserve the whole original initialization row.
    let mut rows = settlements.into_iter();
    let first = rows
        .next()
        .expect("the whole original initialization remains");
    let initial = match &first.become_ {
        Step::Stop(Stopped) => {
            assert_eq!(first.sends.owned.len(), 0);
            let stopped_preparation = first.sends.inner.into_inputs();
            assert_eq!(stopped_preparation.len(), 0);
            let CreationSettlement::Settled(empty_births) = first.creations.into_settlement()
            else {
                panic!("actual empty stop creation settlement")
            };
            assert_eq!(empty_births.len(), 0);
            drop((stopped_preparation, empty_births));
            rows.next()
                .expect("original initialization follows the actual Stop row")
        }
        Step::Continue => first,
        Step::Goto(phase) => match *phase {},
    };
    let extra = rows.next();
    assert!(extra.is_none());
    assert!(matches!(initial.become_, Step::Continue));
    assert_eq!(initial.sends.owned.len(), 1);
    let mut initial_activation = initial.sends.owned.into_iter();
    let accepted_activation = initial_activation.next();
    let Some(SettledItem::Attempted(ItemSettlement::Accepted(()))) = accepted_activation else {
        panic!("the original activation unit acceptance remains before its source discharge")
    };
    let extra_activation = initial_activation.next();
    assert!(extra_activation.is_none());
    let initial_preparation = initial.sends.inner.into_inputs();
    assert_eq!(initial_preparation.len(), 0);
    let CreationSettlement::Settled(births) = initial.creations.into_settlement() else {
        panic!("actual committed creation row")
    };
    assert_eq!(births.len(), 1);
    let birth = births
        .into_iter()
        .next()
        .expect("one actual attempted birth");
    let SettledItem::Attempted(ItemSettlement::Accepted(ChildChoice::Head(
        ChildCreationOutcome::Established(committed),
    ))) = birth
    else {
        panic!("exact original committed child")
    };
    assert_eq!(committed.id(), creation);
    assert_eq!(committed.kind(), CreationKind::Birth);
    assert_eq!(capability_failures.len(), 2);
    assert!(capability_failures.iter().all(JoinError::is_panic));
    let ids: Vec<_> = capability_failures.iter().map(JoinError::id).collect();
    assert_ne!(ids[0], ids[1]);
    assert!(ids.iter().all(|id| *id != original_root_task));
    let activation_cells = activation_lane
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    let preparation_cells = preparation_lane
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert_eq!(activation_cells.len(), 1);
    assert_eq!(preparation_cells.len(), 1);
    let activation = activation_cells[0].lock().await;
    let activation_task: Id = match &activation.task {
        WorkerCapabilityTask::Started(id) => id.to_owned(),
        WorkerCapabilityTask::Unpolled => {
            panic!("the original activation task actually polled")
        }
    };
    assert!(ids.contains(&activation_task));
    assert_eq!(activation.permit.worker(), expected_worker);
    assert_eq!(
        activation.resumed_failure_origin,
        Some(WorkerCapabilityOperation::Execution)
    );
    assert_eq!(activation.failures.len(), 0);
    assert!(activation.event.is_none());
    let mut observed = ActivationEndpoint(Arc::new(Vec::new()));
    activation.permit.target().interpret(&mut observed);
    assert_eq!(observed.0.as_slice(), [107, 109]);
    assert_eq!(Arc::as_ptr(&observed.0), endpoint_original.as_ptr());
    drop((observed, activation));
    let mut preparation = preparation_cells[0].lock().await;
    let preparation_task: Id = match &preparation.task {
        WorkerCapabilityTask::Started(id) => id.to_owned(),
        WorkerCapabilityTask::Unpolled => {
            panic!("the original preparation task actually polled")
        }
    };
    assert!(ids.contains(&preparation_task));
    assert_ne!(activation_task, preparation_task);
    assert_eq!(
        preparation.resumed_failure_origin,
        Some(WorkerCapabilityOperation::Execution)
    );
    assert_eq!(preparation.failures.len(), 0);
    assert!(preparation.event.is_none());
    let Some(WorkerPreparationPhase::Pending(pending)) = &mut preparation.phase else {
        panic!("whole prepared prefix and current/tail remain after later panic")
    };
    let (source, role) = pending.source_and_role();
    let original_source = originals[0].upgrade().expect("original source live");
    assert_eq!(source.material.as_slice(), [40, 41]);
    assert_eq!(Arc::as_ptr(&source.material), Arc::as_ptr(&original_source));
    drop(original_source);
    assert_eq!(source.requested_roles, vec![vec![10], vec![20]]);
    assert!(source.first_worker.is_none());
    assert_eq!(role.0.as_slice(), [20]);
    assert_eq!(Arc::as_ptr(&role.0), originals[3].as_ptr());
    drop(preparation);
    // Normal and unread control inputs are typed policy observations, not
    // extra copies of a native cause. Their complete values are surrendered
    // together only after the actual parent and child task owners join.
    drop((
        proxy,
        preparation_start,
        observed_inputs,
        initial_preparation,
        initial_activation,
        behavior,
        committed,
        publication,
    ));
    let retained: Vec<_> = originals.iter().map(Weak::strong_count).collect();
    let endpoint_retained = endpoint_original.strong_count();
    let cause_retained = cause_original.strong_count();
    drop(capability_failures);
    let cause_released = cause_original.strong_count();
    drop((
        activation_cells,
        preparation_cells,
        activation_lane,
        preparation_lane,
    ));
    let released: Vec<_> = originals.iter().map(Weak::strong_count).collect();
    let endpoint_released = endpoint_original.strong_count();
    let parent_released = parent_original.strong_count();
    let child_released = child_original.strong_count();
    assert_eq!(retained, vec![1, 1, 1, 1, 1]);
    assert_eq!(endpoint_retained, 1);
    assert_eq!(cause_retained, 1);
    assert_eq!(cause_released, 0);
    assert_eq!(released, vec![0, 0, 0, 0, 0]);
    assert_eq!(endpoint_released, 0);
    assert_eq!(parent_released, 0);
    assert_eq!(child_released, 0);
}
