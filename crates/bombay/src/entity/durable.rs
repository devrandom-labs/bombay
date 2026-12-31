//! Native Entity hosting and reply custody for durable families.

use core::fmt;
use core::future::{Future, ready};
use core::hash::Hash;
use core::mem;
use core::time::Duration;
use std::any::Any;
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::sync::{Arc, Mutex, PoisonError};

use behavior::{
    ActionItem, ActionItemResult, Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase,
    ComposedEvent, EventIngress, Inside, InterpretItem, InterpreterRequests, ItemSettlement,
    MessageProtocol, Never, NoBirthProtocols, NoBirths, Own, OwnedItem, Protocol, SendLayer,
    SettledItem, SourceAction, SourceActions, User, UserEvent,
};
use behavior_actors::StopOnShutdown;
use bombay_engine::ActionsOf;
use futures_util::FutureExt;
use tokio::sync::{OwnedSemaphorePermit, oneshot};

use crate::address::MailAddr;
use crate::capabilities::ApplicationCapabilities;
use crate::local::reply::{Reply, ReplyToCaller};

use super::bombay::{HydrationHost, Scans};
use super::{ActivationId, EntityDefinition, EntityId, FenceFailure, HydrationTiming};
#[cfg(all(test, not(bombay_layer_check)))]
use crate::ActorRetirementReport;

pub(crate) mod sealed {
    pub(crate) trait Sealed {}
}

/// The store-independent operation owned by one native durable job.
pub(crate) trait DurablePort: sealed::Sealed + Send + Sync + 'static {
    type Id: Clone + Eq + Hash + Send + Sync + 'static;
    type Request: Send + 'static;
    type Outcome: Send + 'static;
    type Session: Send + 'static;

    fn open(&self, id: EntityId<Self::Id>) -> Self::Session;

    fn execute(
        &self,
        session: Self::Session,
        request: Self::Request,
        progress: &mut Progress<Self::Outcome>,
    ) -> impl Future<Output = SessionUpdate<Self::Session>> + Send;
}

/// Why an ordered processing barrier has not settled every admitted turn yet (`FAIL-07`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the ordered processing barrier has no production caller since planned migration left (#1070); the entity whitebox suites settle residents through it"
    )
)]
pub(crate) enum BarrierPending {
    /// An activation is in flight; retry once it settles.
    Activating,
    /// The family is shutting down and owns every remaining incarnation. It can no longer
    /// quiesce, so retrying is useless: abort the attempt or let the source lease lapse.
    ShuttingDown,
    /// The fence could not be enqueued on the active incarnation.
    FenceEnqueue,
    /// The fence was enqueued but its acknowledgement was lost.
    FenceAcknowledgement,
}

impl From<FenceFailure> for BarrierPending {
    fn from(failure: FenceFailure) -> Self {
        match failure {
            FenceFailure::Enqueue => Self::FenceEnqueue,
            FenceFailure::Acknowledgement => Self::FenceAcknowledgement,
        }
    }
}

/// Bind a durable port to the application's native Entity host.
pub(crate) struct DurableEntity<Port: DurablePort> {
    port: Arc<Port>,
    idle_passivate_after: Option<Duration>,
    #[cfg(all(test, not(bombay_layer_check)))]
    interrupt_fence: Option<()>,
    #[cfg(all(test, not(bombay_layer_check)))]
    retired: Option<tokio::sync::mpsc::Sender<DurableRetirement>>,
}

#[cfg(all(test, not(bombay_layer_check)))]
type DurableRetirement = Result<(), tokio::task::JoinError>;

impl<Port: DurablePort> DurableEntity<Port> {
    /// Use the native directory, mailbox and task owner for this family.
    #[must_use]
    pub(crate) fn new(port: Port) -> Self {
        Self {
            port: Arc::new(port),
            idle_passivate_after: None,
            #[cfg(all(test, not(bombay_layer_check)))]
            interrupt_fence: None,
            #[cfg(all(test, not(bombay_layer_check)))]
            retired: None,
        }
    }

    /// Passivate dormant activations after `idle_after` (`B14`).
    #[must_use]
    pub(crate) const fn with_idle_passivate_after(mut self, idle_after: Option<Duration>) -> Self {
        self.idle_passivate_after = idle_after;
        self
    }

    #[cfg(all(test, not(bombay_layer_check)))]
    pub(crate) fn losing_fence(mut self) -> Self {
        self.interrupt_fence = Some(());
        self
    }
}

#[cfg(all(test, not(bombay_layer_check)))]
impl<Port: DurablePort> DurableEntity<Port> {
    pub(crate) fn observe_retirement(
        mut self,
        retired: tokio::sync::mpsc::Sender<DurableRetirement>,
    ) -> Self {
        self.retired = Some(retired);
        self
    }
}

/// The protocol to include in the application topology.
pub(crate) type DurableProtocol<Port> = MessageProtocol<MailAddr, DurableCall<Port>>;

impl<Port: DurablePort> EntityDefinition for DurableEntity<Port> {
    type Id = Port::Id;
    type Behavior = StopOnShutdown<DurableActor<Port>>;
    type HydrationError = Never;

    fn hydrate(
        &self,
        id: EntityId<Self::Id>,
    ) -> impl Future<Output = Result<Self::Behavior, Self::HydrationError>> + Send {
        ready(id).map(move |id| {
            Ok(StopOnShutdown::new(DurableActor {
                session: Session::Ready(self.port.open(id)),
                port: Arc::clone(&self.port),
            }))
        })
    }

    fn idle_timeout(&self) -> Option<Duration> {
        self.idle_passivate_after
    }

    fn hydration_timing(&self, _host: HydrationHost) -> HydrationTiming {
        HydrationTiming::Replay
    }

    #[cfg(all(test, not(bombay_layer_check)))]
    fn interrupt_fence(&self) -> Option<()> {
        self.interrupt_fence
    }

    #[cfg(all(test, not(bombay_layer_check)))]
    fn retired(
        &self,
        _id: &EntityId<Self::Id>,
        _activation: ActivationId,
        joined: DurableRetirement,
        _report: ActorRetirementReport,
    ) {
        if let Some(observer) = &self.retired {
            drop(observer.try_send(joined));
        }
    }
}

pub(crate) type ReplyOf<Port> =
    Answer<<Port as DurablePort>::Request, <Port as DurablePort>::Outcome>;

/// A request and its unique publication capability, carried by the native mailbox.
///
/// Declines the caller's reply automatically if dropped unread during forced
/// retirement or panic so no `EntityRef` caller can ever hang indefinitely (`H4`).
pub(crate) struct DurableCall<Port: DurablePort> {
    request: Option<Port::Request>,
    reply: Option<Reply<ReplyOf<Port>>>,
}

impl<Port: DurablePort> DurableCall<Port> {
    /// Build the owned input to `EntityRef::call`.
    #[must_use]
    pub(crate) const fn new(request: Port::Request, reply: Reply<ReplyOf<Port>>) -> Self {
        Self {
            request: Some(request),
            reply: Some(reply),
        }
    }

    fn busy(mut self) -> ReplyToCaller<ReplyOf<Port>> {
        let request = self.request.take().expect("DurableCall request taken once");
        let reply = self.reply.take().expect("DurableCall reply taken once");
        reply.respond(Answer::Busy(request))
    }

    fn take_request_and_reply(mut self) -> (Port::Request, Reply<ReplyOf<Port>>) {
        let request = self.request.take().expect("DurableCall request taken once");
        let reply = self.reply.take().expect("DurableCall reply taken once");
        (request, reply)
    }
}

impl<Port: DurablePort> Drop for DurableCall<Port> {
    fn drop(&mut self) {
        if let Some(reply) = self.reply.take() {
            reply.decline().publish();
        }
    }
}

/// The exact answer owned by the originating call.
#[derive(Debug)]
pub(crate) enum Answer<Request, Outcome> {
    Outcome(Outcome),
    /// No durable job started. The original request is available for retry.
    Busy(Request),
    Interrupted(Interruption),
}

/// Where the job stopped when an outcome could not be established.
#[derive(Debug)]
pub(crate) enum Interruption {
    BeforeSubmission(InterruptedBy),
    Uncertain(InterruptedBy),
}

/// A panic or loss of the task that owned the operation.
#[derive(Debug)]
pub enum InterruptedBy {
    Panic(Arc<DurablePanic>),
    TaskLost,
    ReturnedWithoutOutcome,
}

/// The original panic, shared by the call answer and the family join result.
pub struct DurablePanic(Mutex<Box<dyn Any + Send>>);

impl DurablePanic {
    /// Observe the original payload without moving it out of either report.
    pub fn inspect<Value>(&self, read: impl FnOnce(&(dyn Any + Send)) -> Value) -> Value {
        let payload = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        read(payload.as_ref())
    }
}

impl fmt::Debug for DurablePanic {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DurablePanic")
            .finish_non_exhaustive()
    }
}

/// Session custody returned to the activation that started the job.
pub(crate) enum SessionUpdate<Value> {
    Resume(Value),
    Drain,
}

enum Session<Value> {
    Ready(Value),
    Waiting,
    Draining,
}

/// The durable behavior selected by the native Entity definition.
pub(crate) struct DurableActor<Port: DurablePort> {
    port: Arc<Port>,
    session: Session<Port::Session>,
}

/// Native user input and the settlement of a registered operation.
pub(crate) enum DurableEvent<Port: DurablePort> {
    Call(User<MailAddr, DurableCall<Port>>),
    Returned(ActionItemResult<DurableEffect<Port>>),
}

impl<Port: DurablePort> UserEvent for DurableEvent<Port> {
    type Addr = MailAddr;
    type Message = DurableCall<Port>;

    fn user(from: MailAddr, message: Self::Message) -> Self {
        Self::Call(User::new(from, message))
    }

    fn into_user(self) -> Result<User<MailAddr, Self::Message>, Self> {
        match self {
            Self::Call(call) => Ok(call),
            returned @ Self::Returned(_) => Err(returned),
        }
    }
}

impl<Port: DurablePort> ComposedEvent for DurableEvent<Port> {
    type Inner = User<MailAddr, DurableCall<Port>>;

    fn from_inner(input: Self::Inner) -> Self {
        Self::Call(input)
    }
}

/// The source of a durable operation's causal settlement.
pub(crate) struct DurableSource;

impl<Port: DurablePort> EventIngress<DurableSource, ActionItemResult<DurableEffect<Port>>>
    for DurableEvent<Port>
{
    fn ingress(input: ActionItemResult<DurableEffect<Port>>) -> Self {
        Self::Returned(input)
    }
}

impl<Port: DurablePort> BehaviorBase for DurableActor<Port> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Port: DurablePort> Behavior for DurableActor<Port> {
    type Protocol = DurableProtocol<Port>;
    type Event = DurableEvent<Port>;
    type Sends = SendLayer<
        SourceActions<DurableEffect<Port>>,
        InterpreterRequests<ReplyToCaller<ReplyOf<Port>>>,
    >;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        Ok(match event {
            DurableEvent::Call(User { message: call, .. }) => {
                match mem::replace(&mut self.session, Session::Waiting) {
                    Session::Ready(session) => {
                        Actions::cont().with_send::<_, (Own, Own)>(DurableEffect {
                            port: Arc::clone(&self.port),
                            session,
                            call,
                        })
                    }
                    session @ (Session::Draining | Session::Waiting) => {
                        self.session = session;
                        Self::busy(call)
                    }
                }
            }
            DurableEvent::Returned(SettledItem::Attempted(ItemSettlement::Accepted(returned))) => {
                self.session = match returned.update {
                    SessionUpdate::Resume(session) => Session::Ready(session),
                    SessionUpdate::Drain => Session::Draining,
                };
                Actions::cont()
            }
            DurableEvent::Returned(SettledItem::Attempted(ItemSettlement::Rejected {
                item,
                reason: Busy,
            })) => {
                self.session = Session::Ready(item.session);
                Self::busy(item.call)
            }
            DurableEvent::Returned(SettledItem::Attempted(ItemSettlement::Blocked {
                prerequisite,
                ..
            })) => match prerequisite {},
            DurableEvent::Returned(
                SettledItem::Attempted(ItemSettlement::Corrupt { .. })
                | SettledItem::Unattempted(_),
            ) => Actions::stop(),
        })
    }
}

impl<Port: DurablePort> DurableActor<Port> {
    fn busy(call: DurableCall<Port>) -> ActionsOf<Self> {
        Actions::cont().with_send::<_, Inside<Own>>(call.busy())
    }
}

/// Owned source action for one request.
pub(crate) struct DurableEffect<Port: DurablePort> {
    port: Arc<Port>,
    session: Port::Session,
    call: DurableCall<Port>,
}

/// The operation was refused before consuming its request and session.
pub(crate) struct Busy;

/// A native operation returned session custody.
pub(crate) struct Returned<Value> {
    activation: ActivationId,
    update: SessionUpdate<Value>,
}

impl<Port: DurablePort> OwnedItem for DurableEffect<Port> {
    type Accepted = Returned<Port::Session>;
    type Rejection = Busy;
    type Prerequisite = Never;
}

impl<Port: DurablePort> SourceAction for DurableEffect<Port> {
    type Source = DurableSource;
    type LogicalProtocols = NoBirthProtocols;
}

enum Submission<Outcome> {
    Unsubmitted,
    Submitted,
    Settled(Outcome),
}

/// Interpreter-owned progress. The port records a definitive outcome before
/// operating on any state that could fail to return to the actor.
pub(crate) struct Progress<Outcome> {
    submission: Submission<Outcome>,
    pub(crate) scans: Scans,
}

impl<Outcome> Progress<Outcome> {
    pub(crate) fn submitted(&mut self) {
        self.submission = Submission::Submitted;
    }

    /// The store proved that it did not apply what was submitted.
    pub(crate) fn not_applied(&mut self) {
        self.submission = Submission::Unsubmitted;
    }

    pub(crate) fn settle(&mut self, outcome: Outcome) {
        self.submission = Submission::Settled(outcome);
    }
}

impl<Outcome> Progress<Outcome> {
    fn answer<Request>(&mut self, cause: InterruptedBy) -> Answer<Request, Outcome> {
        match mem::replace(&mut self.submission, Submission::Unsubmitted) {
            Submission::Unsubmitted => Answer::Interrupted(Interruption::BeforeSubmission(cause)),
            Submission::Submitted => Answer::Interrupted(Interruption::Uncertain(cause)),
            Submission::Settled(outcome) => Answer::Outcome(outcome),
        }
    }
}

struct Completion<Port: DurablePort> {
    progress: Progress<Port::Outcome>,
    reply: Option<Reply<ReplyOf<Port>>>,
    drop_cause: Option<InterruptedBy>,
}

impl<Port: DurablePort> Completion<Port> {
    fn prepare(&mut self, update: SessionUpdate<Port::Session>) -> SessionUpdate<Port::Session> {
        self.drop_cause = Some(InterruptedBy::ReturnedWithoutOutcome);
        if matches!(self.progress.submission, Submission::Settled(_)) {
            update
        } else {
            SessionUpdate::Drain
        }
    }

    fn publish(&mut self, cause: InterruptedBy) {
        if let Some(reply) = self.reply.take() {
            reply.respond(self.progress.answer(cause)).publish();
        }
    }
}

impl<Port: DurablePort> Drop for Completion<Port> {
    fn drop(&mut self) {
        let cause = self.drop_cause.take().unwrap_or(InterruptedBy::TaskLost);
        self.publish(cause);
    }
}

struct Handoff<Value>(Arc<Mutex<Option<Value>>>);

impl<Value> Drop for Handoff<Value> {
    fn drop(&mut self) {
        let orphan = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        drop(orphan);
    }
}

struct Admission {
    _permit: OwnedSemaphorePermit,
    _released: oneshot::Sender<()>,
}

struct MarkEpilogueOnDrop(Arc<crate::local::ingress::ResidentActivity>);

impl Drop for MarkEpilogueOnDrop {
    fn drop(&mut self) {
        self.0.mark_turn_epilogue();
    }
}

struct DurableJob<Port: DurablePort> {
    // Field drop order ensures unwind or cancellation releases `in_flight` and
    // marks turn epilogue before `completion` publishes to the caller, and
    // disposes any orphan session before `_admission` releases.
    in_flight: Option<crate::local::ingress::InFlightWorkGuard>,
    _epilogue_on_drop: MarkEpilogueOnDrop,
    completion: Completion<Port>,
    handoff: Handoff<Returned<Port::Session>>,
    _admission: Admission,
}

impl<Actor, Spaces, Parent, Bindings, Services, Port, Path>
    InterpretItem<DurableEffect<Port>, Actor::Event, Path>
    for ApplicationCapabilities<Actor, Spaces, Parent, Bindings, Services>
where
    Actor: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Port: DurablePort,
    Self: Send,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "the receiving future does not capture the unused route tag"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <DurableEffect<Port> as ActionItem>::Input<'a>,
        received: &'a mut Option<<DurableEffect<Port> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        DurableEffect<Port>: 'a,
    {
        async move {
            if received.is_some() || input.is_none() {
                return;
            }
            let Some((work, permit)) = self
                .entity_work
                .as_ref()
                .and_then(|work| work.reserve().map(|permit| (work, permit)))
            else {
                *received = input
                    .take()
                    .map(|item| ItemSettlement::Rejected { item, reason: Busy });
                return;
            };
            let activation = work.activation;
            let DurableEffect {
                port,
                session,
                call,
            } = input
                .take()
                .expect("reservation was made for the original effect");
            let (request, reply) = call.take_request_and_reply();
            let completion = Completion::<Port> {
                progress: Progress {
                    submission: Submission::Unsubmitted,
                    scans: work.scans.clone(),
                },
                reply: Some(reply),
                drop_cause: None,
            };
            let (returned, waiting) = oneshot::channel();
            let (claimed, claiming) = oneshot::channel();
            let (released, releasing) = oneshot::channel();
            let handoff = Arc::new(Mutex::new(None));
            let in_flight = work.begin_in_flight_work();
            let epilogue_activity = work.activity_clone();
            let mut job = DurableJob {
                in_flight: Some(in_flight),
                _epilogue_on_drop: MarkEpilogueOnDrop(Arc::clone(&epilogue_activity)),
                completion,
                handoff: Handoff(Arc::clone(&handoff)),
                _admission: Admission {
                    _permit: permit,
                    _released: released,
                },
            };
            work.spawn(async move {
                let result = AssertUnwindSafe(async {
                    port.execute(session, request, &mut job.completion.progress)
                        .await
                })
                .catch_unwind()
                .await;
                match result {
                    Ok(update) => {
                        let update = job.completion.prepare(update);
                        *job.handoff.0.lock().unwrap_or_else(PoisonError::into_inner) =
                            Some(Returned { activation, update });
                        drop(job.in_flight.take());
                        epilogue_activity.mark_turn_epilogue();
                        if returned.send(()).is_ok() {
                            let _claimed = claiming.await;
                        }
                        job.completion
                            .publish(InterruptedBy::ReturnedWithoutOutcome);
                        drop(job);
                    }
                    Err(payload) => {
                        let cause = Arc::new(DurablePanic(Mutex::new(payload)));
                        drop(job.in_flight.take());
                        epilogue_activity.mark_turn_epilogue();
                        job.completion
                            .publish(InterruptedBy::Panic(Arc::clone(&cause)));
                        resume_unwind(Box::new(cause));
                    }
                }
            });
            tokio::select! {
                biased;
                () = work.retirement.clone() => {}
                _ = waiting => {
                    let update = handoff.lock().unwrap_or_else(PoisonError::into_inner).take();
                    let _claim = claimed.send(());
                    let _released = releasing.await;
                    let returned = update.unwrap_or(Returned {
                        activation,
                        update: SessionUpdate::Drain,
                    });
                    if returned.activation == activation {
                        if matches!(returned.update, SessionUpdate::Drain) {
                            work.drain().await;
                        }
                        *received = Some(ItemSettlement::Accepted(returned));
                    }
                }
            }
        }
    }
}
