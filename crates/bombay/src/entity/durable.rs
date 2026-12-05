//! Native Entity hosting and reply custody for durable families.

use core::fmt;
use core::future::{Future, ready};
use core::hash::Hash;
use core::marker::PhantomData;
use core::mem;
use std::any::Any;
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::sync::{Arc, Mutex, PoisonError};

use behavior::{
    ActionItem, ActionItemResult, Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase,
    ComposedEvent, EventIngress, Inside, InterpretItem, InterpreterRequests, ItemSettlement,
    MessageProtocol, Never, NoBirths, Own, OwnedItem, Protocol, SendLayer, SettledItem,
    SourceAction, SourceActions, User, UserEvent,
};
use behavior_actors::StopOnShutdown;
use bombay_engine::ActionsOf;
use futures_util::FutureExt;
use tokio::sync::{OwnedSemaphorePermit, oneshot};

use crate::ApplicationHandle;
use crate::address::MailAddr;
use crate::capabilities::ApplicationCapabilities;
use crate::interface::{ExternalTarget, target_sealed};
use crate::local::reply::{ApplicationCallResult, Reply, ReplyToCaller};
use crate::topology::Hosts;

#[cfg(all(test, not(bombay_layer_check)))]
use super::EntityRetirement;
use super::bombay::{HostIdentity, HydrationHost, Scans};
use super::{
    ActivationId, AdmissionFailure, EntityDefinition, EntityId, EntityRef, HydrationTiming,
    NativeEntityHost,
};
#[cfg(all(test, not(bombay_layer_check)))]
use crate::{ActorRetirement, ActorRetirementReport};

pub(crate) mod sealed {
    pub trait Sealed {}
}

/// The store-independent operation owned by one native durable job.
pub trait DurablePort: sealed::Sealed + Send + Sync + 'static {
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

/// Bind a durable port to the application's native Entity host.
pub struct DurableEntity<Port: DurablePort, Spaces> {
    port: Arc<Port>,
    spaces: PhantomData<fn() -> Spaces>,
    #[cfg(all(test, not(bombay_layer_check)))]
    interrupt_fence: Option<()>,
    #[cfg(all(test, not(bombay_layer_check)))]
    retired: Option<tokio::sync::mpsc::Sender<DurableRetirement<Port>>>,
}

#[cfg(all(test, not(bombay_layer_check)))]
type DurableRetirement<Port> = Result<
    ActorRetirement<StopOnShutdown<DurableActor<Port>>, Never, Vec<Never>>,
    tokio::task::JoinError,
>;

impl<Port: DurablePort, Spaces> DurableEntity<Port, Spaces> {
    pub(crate) fn port(&self) -> &Port {
        &self.port
    }

    /// Use the native directory, mailbox and task owner for this family.
    #[must_use]
    pub fn new(port: Port) -> Self {
        Self {
            port: Arc::new(port),
            spaces: PhantomData,
            #[cfg(all(test, not(bombay_layer_check)))]
            interrupt_fence: None,
            #[cfg(all(test, not(bombay_layer_check)))]
            retired: None,
        }
    }

    #[cfg(all(test, not(bombay_layer_check)))]
    pub(crate) fn losing_fence(mut self) -> Self {
        self.interrupt_fence = Some(());
        self
    }
}

#[cfg(all(test, not(bombay_layer_check)))]
impl<Port, Spaces> DurableEntity<Port, Spaces>
where
    Port: DurablePort,
    Spaces: Hosts<DurableProtocol<Port>> + Send + Sync + 'static,
{
    pub(crate) fn observe_retirement(
        mut self,
        retired: tokio::sync::mpsc::Sender<DurableRetirement<Port>>,
    ) -> Self {
        self.retired = Some(retired);
        self
    }
}

/// The protocol to include in the application topology.
pub type DurableProtocol<Port> = MessageProtocol<MailAddr, DurableCall<Port>>;

impl<Port, Spaces> EntityDefinition for DurableEntity<Port, Spaces>
where
    Port: DurablePort,
    Spaces: Hosts<DurableProtocol<Port>> + Send + Sync + 'static,
{
    type Id = Port::Id;
    type Behavior = StopOnShutdown<DurableActor<Port>>;
    type Hosts = Spaces;
    type HydrationError = Never;
    type Terminal = Never;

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
        retirement: EntityRetirement<Self>,
        _report: ActorRetirementReport,
    ) {
        if let Some(observer) = &self.retired {
            drop(observer.try_send(retirement));
        }
    }
}

pub(crate) type ReplyOf<Port> =
    Answer<<Port as DurablePort>::Request, <Port as DurablePort>::Outcome>;

/// A request and its unique publication capability, carried by the native mailbox.
pub struct DurableCall<Port: DurablePort> {
    request: Port::Request,
    reply: Reply<ReplyOf<Port>>,
    target: Option<Arc<DurableScope>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DurableScope {
    pub(crate) placement: crate::domain::placement::PlacementScope,
    pub(crate) family: crate::ports::identity::ProtocolName,
    pub(crate) entity: Arc<[u8]>,
}

/// A cold protected route selection, checked against its installed family before use.
pub struct DurableDescriptor<Port: DurablePort> {
    pub(crate) port: Port,
    pub(crate) id: EntityId<Port::Id>,
    pub(crate) scope: DurableScope,
}

impl<Port: DurablePort> DurableDescriptor<Port> {
    #[must_use]
    pub const fn scope(&self) -> &crate::domain::placement::PlacementScope {
        &self.scope.placement
    }

    #[must_use]
    pub const fn protocol(&self) -> &crate::ports::identity::ProtocolName {
        &self.scope.family
    }
}

/// An installed durable target whose entity identity cannot change at dispatch.
pub struct DurableTarget<Definition: EntityDefinition> {
    pub(crate) entity: EntityRef<Definition>,
    pub(crate) scope: Arc<DurableScope>,
}

impl<Definition: EntityDefinition> DurableTarget<Definition> {
    #[must_use]
    pub fn scope(&self) -> &crate::domain::placement::PlacementScope {
        &self.scope.placement
    }

    #[must_use]
    pub fn protocol(&self) -> &crate::ports::identity::ProtocolName {
        &self.scope.family
    }
}

impl<Port: DurablePort, Spaces> target_sealed::Sealed for DurableTarget<DurableEntity<Port, Spaces>> where
    Spaces: Hosts<DurableProtocol<Port>> + Send + Sync + 'static
{
}

impl<Port: DurablePort, Spaces> ExternalTarget for DurableTarget<DurableEntity<Port, Spaces>>
where
    Spaces: Hosts<DurableProtocol<Port>>
        + NativeEntityHost<StopOnShutdown<DurableActor<Port>>, Never>
        + Send
        + Sync
        + 'static,
{
    type Message = DurableCall<Port>;
    type Error = AdmissionFailure<Self::Message>;

    async fn send_from(&self, origin: MailAddr, message: Self::Message) -> Result<(), Self::Error> {
        self.entity
            .admit_from(origin, message.with_target(self.scope.clone()))
            .await
    }
}

#[cfg(feature = "remote")]
impl<Port: DurablePort, Spaces> DurableTarget<DurableEntity<Port, Spaces>>
where
    Spaces: Hosts<DurableProtocol<Port>> + Send + Sync + 'static,
{
    pub(crate) fn dispatch(
        &self,
        origin: MailAddr,
        message: DurableCall<Port>,
    ) -> Result<
        super::EntityDispatch<DurableEntity<Port, Spaces>>,
        AdmissionFailure<DurableCall<Port>>,
    >
    where
        Spaces: NativeEntityHost<StopOnShutdown<DurableActor<Port>>, Never>,
    {
        self.entity
            .dispatch_from(origin, message.with_target(self.scope.clone()))
    }
}

impl<Port: DurablePort, Spaces> DurableTarget<DurableEntity<Port, Spaces>>
where
    Spaces: Hosts<DurableProtocol<Port>> + Send + Sync + 'static,
    Self: ExternalTarget<Message = DurableCall<Port>, Error = AdmissionFailure<DurableCall<Port>>>,
{
    /// Call the installed target using its immutable route and Entity ID.
    pub fn call<'call, Root: Protocol, Event, Families, Value, Build>(
        &'call self,
        application: &'call ApplicationHandle<Root, Event, Families>,
        build: Build,
    ) -> impl Future<
        Output = ApplicationCallResult<Value, Build, AdmissionFailure<DurableCall<Port>>>,
    > + Send
    + use<'call, Port, Spaces, Root, Event, Families, Value, Build>
    where
        Value: Send,
        Build: FnOnce(Reply<Value>) -> DurableCall<Port> + Send,
    {
        application.call_to(self, build)
    }
}

impl<Port: DurablePort> DurableCall<Port> {
    /// Build the owned input to `EntityRef::call`.
    #[must_use]
    pub const fn new(request: Port::Request, reply: Reply<ReplyOf<Port>>) -> Self {
        Self {
            request,
            reply,
            target: None,
        }
    }

    pub(crate) fn with_target(mut self, target: Arc<DurableScope>) -> Self {
        self.target = Some(target);
        self
    }

    fn busy(self) -> ReplyToCaller<ReplyOf<Port>> {
        self.reply.respond(Answer::Busy(self.request))
    }
}

/// The exact answer owned by the originating call.
#[derive(Debug)]
pub enum Answer<Request, Outcome> {
    Outcome(Outcome),
    /// No durable job started. The original request is available for retry.
    Busy(Request),
    Interrupted(Interruption),
}

/// Where the job stopped when an outcome could not be established.
#[derive(Debug)]
pub enum Interruption {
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
pub enum SessionUpdate<Value> {
    Resume(Value),
    Drain,
}

enum Session<Value> {
    Ready(Value),
    Waiting,
    Draining,
}

/// The durable behavior selected by the native Entity definition.
pub struct DurableActor<Port: DurablePort> {
    port: Arc<Port>,
    session: Session<Port::Session>,
}

/// Native user input and the settlement of a registered operation.
pub enum DurableEvent<Port: DurablePort> {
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
pub struct DurableSource;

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
pub struct DurableEffect<Port: DurablePort> {
    port: Arc<Port>,
    session: Port::Session,
    call: DurableCall<Port>,
}

/// The operation was refused before consuming its request and session.
pub struct Busy;

/// A native operation returned session custody.
pub struct Returned<Value> {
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
}

enum Submission<Outcome> {
    Unsubmitted,
    Submitted,
    Settled(Outcome),
}

/// Interpreter-owned progress. The port records a definitive outcome before
/// operating on any state that could fail to return to the actor.
pub struct Progress<Outcome> {
    submission: Submission<Outcome>,
    pub(crate) scans: Scans,
    host: Option<Arc<HostIdentity>>,
    target: Option<Arc<DurableScope>>,
}

impl<Outcome> Progress<Outcome> {
    pub(crate) fn host(&self) -> Option<&HostIdentity> {
        self.host.as_deref()
    }

    pub(crate) fn target(&self) -> Option<&DurableScope> {
        self.target.as_deref()
    }

    pub(crate) fn submitted(&mut self) {
        self.submission = Submission::Submitted;
    }

    pub(crate) fn confirmed_no_effect(&mut self) {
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
}

impl<Port: DurablePort> Completion<Port> {
    fn finish(&mut self, update: SessionUpdate<Port::Session>) -> SessionUpdate<Port::Session> {
        let update = if matches!(self.progress.submission, Submission::Settled(_)) {
            update
        } else {
            SessionUpdate::Drain
        };
        self.publish(InterruptedBy::ReturnedWithoutOutcome);
        update
    }

    fn publish(&mut self, cause: InterruptedBy) {
        if let Some(reply) = self.reply.take() {
            reply.respond(self.progress.answer(cause)).publish();
        }
    }
}

impl<Port: DurablePort> Drop for Completion<Port> {
    fn drop(&mut self) {
        self.publish(InterruptedBy::TaskLost);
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

struct DurableJob<Port: DurablePort> {
    completion: Completion<Port>,
    handoff: Handoff<Returned<Port::Session>>,
    // Field order keeps publication and orphan disposal ahead of release,
    // including when the detached task unwinds or is itself dropped.
    _admission: Admission,
}

impl<Actor, Spaces, Parent, Bindings, Origins, Services, Port, Path>
    InterpretItem<DurableEffect<Port>, Actor::Event, Path>
    for ApplicationCapabilities<Actor, Spaces, Parent, Bindings, Origins, Services>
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
            let DurableCall {
                request,
                reply,
                target,
            } = call;
            let completion = Completion::<Port> {
                progress: Progress {
                    submission: Submission::Unsubmitted,
                    scans: work.scans.clone(),
                    host: work.identity.clone(),
                    target,
                },
                reply: Some(reply),
            };
            let (returned, waiting) = oneshot::channel();
            let (claimed, claiming) = oneshot::channel();
            let (released, releasing) = oneshot::channel();
            let handoff = Arc::new(Mutex::new(None));
            let mut job = DurableJob {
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
                        let update = job.completion.finish(update);
                        *job.handoff.0.lock().unwrap_or_else(PoisonError::into_inner) =
                            Some(Returned { activation, update });
                        if returned.send(()).is_ok() {
                            let _claimed = claiming.await;
                        }
                        drop(job);
                    }
                    Err(payload) => {
                        let cause = Arc::new(DurablePanic(Mutex::new(payload)));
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
                            work.drain();
                        }
                        *received = Some(ItemSettlement::Accepted(returned));
                    }
                }
            }
        }
    }
}
