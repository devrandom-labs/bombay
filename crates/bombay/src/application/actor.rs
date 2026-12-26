//! Typed local authority over one registered actor.

use core::fmt;
use core::future::{Future, poll_fn};
use core::hash::Hash;
use core::ops::Deref;
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;
use std::sync::Arc;

use behavior::{
    Actions, ActiveTurn, AllocationRejection, Behavior, BehaviorActed, BehaviorBase,
    EstablishedRecipient, EventLayer, InitializationTurn, InterpreterRequests, Never, NoBirths,
    Protocol, User,
};
use behavior_actors::pool::queue::{AdmissionRejection, QueuedReturnReason};
use behavior_actors::pool::router::{KeyedAdmissionRejection, KeyedQueuedReturnReason};
use behavior_actors::{FinalizeOnShutdown, StopOnShutdown};
use communication::TrySendError;

use super::answer::{
    ActorAnswer, ActorContinuation, Answer, CallReply, IntoMethodAnswer, ReplyHandle,
};
use super::keyed_pool::KeyedPooled;
use super::periodic::PeriodicActor;
use super::pool::{PoolRoute, Pooled};
#[cfg(feature = "remote")]
use super::remote_topic_actor::TopicActor;
use super::root::RootBehavior;
use super::routed::RoutedTarget;
use super::supervision::Supervised;
use crate::address::{ApplicationAddresses, MailAddr};
use crate::interface::{ExternalActorError, ExternalTarget, try_send_from};
use crate::local::endpoint::SendError;
use crate::local::reply::{AwaitedReply, CallError, Reply, correlate};
#[cfg(feature = "remote")]
use crate::ports::topic::{TopicCheckpointPort, TopicName, TopicSubscriberConfig};
#[cfg(feature = "remote")]
use crate::remote_adapter::TopicDelivery;

/// The behavior the runtime executes for registered actor `A`.
pub type BehaviorOf<A> = <A as RegisteredActor>::Behavior;
/// The protocol registered actor `A` receives.
pub type ProtocolOf<A> = <BehaviorOf<A> as Behavior>::Protocol;
/// The message registered actor `A` receives.
pub type MessageOf<A> = <ProtocolOf<A> as Protocol>::Msg;

/// An actor type one [`App`](crate::App) can register, run and look up.
///
/// `#[bombay::actor]` implements this trait for an `impl` of ordinary
/// methods. A behavior written with a raw `receive` registers as
/// `actor.stop_on_shutdown()` or `actor.finalize_on_shutdown(..)`. The actor type is the lookup key of
/// [`RunningApp::actor`](crate::RunningApp::actor), so one application
/// registers each actor type at most once.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not an actor this `App` can register",
    label = "not a registrable actor",
    note = "an `#[mnesis::aggregate]` needs a store first: `App::new().store(store).actor(Aggregate)`",
    note = "a raw behavior registers as `behavior.stop_on_shutdown()` or `behavior.finalize_on_shutdown(..)`"
)]
#[allow(
    private_bounds,
    reason = "the runtime alone decides which behaviors it can launch; applications name the behavior type without implementing the launch contract"
)]
pub trait RegisteredActor: Sized + Send + 'static {
    /// The complete behavior stack the runtime executes.
    type Behavior: RootBehavior;
    /// The typed client projected by [`ActorRef`].
    type Client: From<LocalClient<Self>> + AsRef<LocalClient<Self>> + Clone + Send + Sync + 'static;

    /// Wrap this actor state into its executed behavior stack.
    fn into_behavior(self) -> Self::Behavior;

    /// Settle the messages this actor's mailbox still held, unread, when it
    /// retired.
    ///
    /// Runs once after the actor stopped, outside every transition. The
    /// default keeps them untouched for [`RetiredActor::unread`](crate::RetiredActor::unread).
    /// `#[bombay::actor]` answers each unread method call with
    /// [`LocalCallError::Unread`].
    fn settle_unread(_unread: &mut Vec<User<MailAddr, MessageOf<Self>>>) {}
}

/// Live typed authority over one registered actor.
///
/// Dereferences to the actor's generated client, whose methods mirror the
/// actor's own. Clones share the same actor.
pub struct ActorRef<A: RegisteredActor> {
    client: A::Client,
}

/// Non-blocking reply-delegation client projected by `#[bombay::actor]` (`B2`).
pub trait ForwardCalls: RegisteredActor {
    /// Typed non-blocking delegation client reached via [`ActorRef::forward`].
    type ForwardClient: From<LocalClient<Self>>;
}

/// Non-blocking fire-and-forget cast client projected by `#[bombay::actor]` for `-> ()` methods (`B2`).
pub trait CastCalls: RegisteredActor {
    /// Typed fire-and-forget client reached via [`ActorRef::cast`].
    type CastClient: From<LocalClient<Self>>;
}

/// Synchronous mailbox attempts projected by `#[bombay::actor]` for `-> ()` methods.
///
/// See [`ActorRef::try_tell`] for where these attempts belong.
pub trait TryTellCalls: RegisteredActor {
    /// Typed non-waiting client reached via [`ActorRef::try_tell`].
    type TryTellClient: From<LocalClient<Self>>;
}

impl<A: RegisteredActor> ActorRef<A> {
    pub(crate) const fn new(client: A::Client) -> Self {
        Self { client }
    }

    /// The message-level client beneath the typed methods.
    ///
    /// An associated function, `ActorRef::local(&actor)`, so it never hides
    /// an actor method of the same name reached through the client.
    #[must_use]
    pub fn local(actor: &Self) -> &LocalClient<A> {
        actor.client.as_ref()
    }

    /// Non-blocking reply-delegation client for forwarding a [`ReplyHandle`] to
    /// another actor, worker pool, or keyed pool shard without blocking the
    /// sender's mailbox (`B2`).
    #[must_use]
    pub fn forward(actor: &Self) -> A::ForwardClient
    where
        A: ForwardCalls,
    {
        A::ForwardClient::from(Self::local(actor).clone())
    }

    /// Non-blocking fire-and-forget client for enqueuing `-> ()` method calls
    /// onto another actor, worker pool, or keyed pool shard (`B2`).
    #[must_use]
    pub fn cast(actor: &Self) -> A::CastClient
    where
        A: CastCalls,
    {
        A::CastClient::from(Self::local(actor).clone())
    }

    /// Client whose `-> ()` methods attempt the mailbox at once and return
    /// `Result<(), LocalTrySendError<()>>` without waiting for capacity.
    ///
    /// Methods returning a value or taking a [`ReplyHandle`] are absent: an
    /// attempt observes admission only, never an answer. Every `async fn`
    /// method is absent too, even one returning `()`: its effect ends after
    /// the turn, which an attempt cannot observe.
    ///
    /// For external boundaries only: a `Service`, an Axum route, an
    /// orchestrator. Never call it inside a `Behavior` transition or an actor
    /// method, which must stay a pure fold; emit [`Self::cast`] there.
    ///
    /// ```
    /// use bombay::prelude::*;
    ///
    /// struct Journal;
    /// #[bombay::actor]
    /// impl Journal {
    ///     fn record(&mut self, _entry: String) {}
    /// }
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let app = App::new().actor(Journal).start().await?;
    /// let journal: ActorRef<Journal> = app.actor();
    /// match ActorRef::try_tell(&journal).record("opened".to_owned()) {
    ///     Ok(()) => {}
    ///     Err(LocalTrySendError::Full(())) => println!("shed the entry"),
    ///     Err(refused) => return Err(refused.into()),
    /// }
    /// app.shutdown().await?;
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn try_tell(actor: &Self) -> A::TryTellClient
    where
        A: TryTellCalls,
    {
        A::TryTellClient::from(Self::local(actor).clone())
    }
}

impl<B> RegisteredActor for StopOnShutdown<B>
where
    Self: RootBehavior,
{
    type Behavior = Self;
    type Client = LocalClient<Self>;

    fn into_behavior(self) -> Self {
        self
    }
}

impl<B: Behavior> RegisteredActor for FinalizeOnShutdown<B>
where
    Self: RootBehavior,
{
    type Behavior = Self;
    type Client = LocalClient<Self>;

    fn into_behavior(self) -> Self {
        self
    }
}

/// An actor whose messages are calls to its own methods.
///
/// `#[bombay::actor]` implements this trait for an `impl` of ordinary
/// `&self` and `&mut self` methods. The methods stay plain functions: call
/// them directly in tests, with no runtime.
pub trait MethodCalls: Sized + Send + 'static {
    /// One call to one method: its arguments and its reply token.
    type Call: Send + 'static;

    /// Run the called method and stage its answer for publication.
    fn answer(&mut self, call: Self::Call) -> ActorAnswer<Self>;

    /// Answer a call the actor retired without reading as
    /// [`LocalCallError::Unread`].
    fn settle_unread(_call: &mut Self::Call) {}

    /// Run `count` copies of this actor behind one bounded FIFO queue.
    ///
    /// Each call runs on one free worker. Every worker starts from a clone
    /// of this state and keeps its own copy afterwards.
    fn workers(self, count: usize) -> Pooled<Self>
    where
        Self: Clone,
    {
        Pooled::new(self, count)
    }

    /// Run `count` copies of this actor behind one keyed pool with per-worker
    /// bounded queues and generation-exact affinity for a bounded keyspace.
    fn keyed_workers<Key>(self, count: usize) -> KeyedPooled<Self, Key>
    where
        Self: Clone,
        Key: Ord + Hash + Clone + Send + Sync + 'static,
    {
        KeyedPooled::new(self, count)
    }

    /// Restart this actor from a clone of this state whenever it fails.
    fn supervise(self) -> Supervised<Self>
    where
        Self: Clone,
    {
        Supervised::new(self)
    }

    /// Run `tick` on this actor every `interval`, between its calls,
    /// supervised by default; see [`PeriodicActor`].
    ///
    /// `tick` is a function or closure returning `()`, an [`Answer`] or an
    /// [`ActorAnswer<Self>`], so a tick may fold an awaited value back into
    /// the actor with [`Answer::then`].
    fn every<Tick, Out>(self, interval: Duration, tick: Tick) -> PeriodicActor<Self, Tick>
    where
        Self: Clone,
        Tick: FnMut(&mut Self) -> Out + Clone + Send + 'static,
        Out: IntoMethodAnswer<Self>,
    {
        PeriodicActor::new(self, interval, tick)
    }

    /// Deliver each verified publication of `topic` to this actor through
    /// `on_message`, between its calls, supervised by default; see
    /// [`TopicActor`].
    ///
    /// `on_message` is a function or closure returning `()`, an [`Answer`]
    /// or an [`ActorAnswer<Self>`]. The next publication is pulled only once
    /// that answer ran to its end.
    #[cfg(feature = "remote")]
    fn on_topic<Payload, OnMessage, Out>(
        self,
        topic: TopicName,
        config: TopicSubscriberConfig,
        on_message: OnMessage,
    ) -> TopicActor<Self, Payload, OnMessage>
    where
        Self: Clone,
        OnMessage: FnMut(&mut Self, TopicDelivery<Payload>) -> Out + Clone + Send + 'static,
        Out: IntoMethodAnswer<Self>,
    {
        TopicActor::new(self, topic, config, None, on_message)
    }

    /// Deliver each verified publication of the replayable `topic` to this
    /// actor through `on_message`, resuming from `checkpoints`; see
    /// [`TopicActor`].
    ///
    /// Each publisher's checkpoint is stored only after the answer
    /// `on_message` returned ran to its end, every [`Answer::then`] step
    /// included. A restarted actor first asks each checkpointed publisher
    /// for what it published since, without waiting for it to publish again.
    #[cfg(feature = "remote")]
    fn on_replayable_topic<Payload, Checkpoints, OnMessage, Out>(
        self,
        topic: TopicName,
        config: TopicSubscriberConfig,
        checkpoints: Arc<Checkpoints>,
        on_message: OnMessage,
    ) -> TopicActor<Self, Payload, OnMessage, Checkpoints>
    where
        Self: Clone,
        Checkpoints: TopicCheckpointPort,
        OnMessage: FnMut(&mut Self, TopicDelivery<Payload>) -> Out + Clone + Send + 'static,
        Out: IntoMethodAnswer<Self>,
    {
        TopicActor::new(self, topic, config, Some(checkpoints), on_message)
    }
}

/// What a method actor's behavior receives: a continuation one of its own
/// answers staged, or the next call.
pub type MethodEvent<A> =
    EventLayer<ActorContinuation<A>, User<MailAddr, <A as MethodCalls>::Call>>;

/// Run one event of a method actor: fold a continuation, or run a call.
pub(crate) fn fold_method_event<A: MethodCalls>(
    state: &mut A,
    event: MethodEvent<A>,
) -> ActorAnswer<A> {
    match event {
        EventLayer::Owned(continuation) => continuation.apply(state),
        EventLayer::Inner(call) => state.answer(call.message),
    }
}

/// The behavior that runs one [`MethodCalls`] actor: each received call runs
/// its method and emits the staged answer.
#[derive(Clone, Debug)]
pub struct MethodActor<A> {
    state: A,
}

impl<A> MethodActor<A> {
    /// Run `state` as an actor.
    pub const fn new(state: A) -> Self {
        Self { state }
    }

    /// Borrow the actor state.
    pub const fn state(&self) -> &A {
        &self.state
    }
}

impl<A: MethodCalls> Protocol for MethodActor<A> {
    type Addr = MailAddr;
    type Msg = A::Call;
}

impl<A: MethodCalls> BehaviorBase for MethodActor<A> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<A: MethodCalls> Behavior for MethodActor<A> {
    type Protocol = Self;
    type Event = MethodEvent<A>;
    type Sends = InterpreterRequests<ActorAnswer<A>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::send(InterpreterRequests::one(fold_method_event(
            &mut self.state,
            event,
        ))))
    }
}

impl<A: RegisteredActor> Deref for ActorRef<A> {
    type Target = A::Client;

    fn deref(&self) -> &Self::Target {
        &self.client
    }
}

impl<A: RegisteredActor> Clone for ActorRef<A> {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
        }
    }
}

impl<A: RegisteredActor> fmt::Debug for ActorRef<A> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ActorRef")
            .field("actor", &core::any::type_name::<A>())
            .finish_non_exhaustive()
    }
}

/// Message-level local delivery to one registered actor.
///
/// Generated clients wrap this value. Actors written with a raw `receive`
/// use it directly, building their own messages.
pub struct LocalClient<A: RegisteredActor> {
    target: Target<A>,
    allocations: ApplicationAddresses,
}

enum Target<A: RegisteredActor> {
    Actor(EstablishedRecipient<ProtocolOf<A>>),
    Pool(PoolRoute<MessageOf<A>>),
    Routed(Arc<dyn RoutedTarget<MessageOf<A>>>),
}

impl<A: RegisteredActor> LocalClient<A> {
    pub(crate) const fn new(
        target: EstablishedRecipient<ProtocolOf<A>>,
        allocations: ApplicationAddresses,
    ) -> Self {
        Self {
            target: Target::Actor(target),
            allocations,
        }
    }

    pub(crate) const fn pooled(
        pool: PoolRoute<MessageOf<A>>,
        allocations: ApplicationAddresses,
    ) -> Self {
        Self {
            target: Target::Pool(pool),
            allocations,
        }
    }

    pub(crate) fn routed(
        target: impl RoutedTarget<MessageOf<A>>,
        allocations: ApplicationAddresses,
    ) -> Self {
        Self {
            target: Target::Routed(Arc::new(target)),
            allocations,
        }
    }

    /// The exact recipient capability of a single or supervised actor.
    ///
    /// `None` for a pooled or keyed-pool actor: its workers are reached only
    /// through the pool. `None` for a member of a supervisor group: the
    /// address it is reached at receives the protocol its whole group shares.
    #[must_use]
    pub fn recipient(&self) -> Option<EstablishedRecipient<ProtocolOf<A>>> {
        match &self.target {
            Target::Actor(actor) => Some(actor.clone()),
            Target::Pool(_) | Target::Routed(_) => None,
        }
    }

    pub(crate) const fn allocations(&self) -> &ApplicationAddresses {
        &self.allocations
    }
}

impl<A> LocalClient<A>
where
    A: RegisteredActor,
    ProtocolOf<A>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
{
    fn origin(&self) -> Result<MailAddr, LocalCallError> {
        self.allocations.allocate().map_err(|rejection| {
            LocalCallError::Allocation(ExternalActorError::Allocation(rejection))
        })
    }

    /// Deliver one message from a fresh caller identity.
    ///
    /// A pooled actor's delivery completes once the pool's queue admitted
    /// the message into its mailbox; a later refusal by the pool is not
    /// reported.
    ///
    /// # Errors
    /// Returns [`LocalCallError::Allocation`], [`LocalCallError::Closed`], or
    /// [`LocalCallError::Full`] from a pool that sheds on overload. Each
    /// proves the actor did not receive the message.
    pub async fn send(&self, message: MessageOf<A>) -> Result<(), LocalCallError> {
        let origin = self.origin()?;
        match &self.target {
            Target::Actor(actor) => actor.send_from(origin, message).await.map_err(closed),
            Target::Pool(pool) => {
                let (refusal, _unobserved) = correlate();
                pool.submit(origin, message, refusal).await
            }
            Target::Routed(routed) => {
                let (refusal, _unobserved) = correlate();
                routed.submit(origin, message, refusal).await
            }
        }
    }

    /// Attempt delivery from a fresh caller identity without waiting for
    /// mailbox capacity.
    ///
    /// Success proves mailbox admission, not processing. A pooled actor's
    /// attempt is admitted by its queue's mailbox; a later refusal by the pool
    /// is not reported. A dormant virtual actor admits the message that
    /// activates it and stays [`LocalTrySendError::Full`] until that message
    /// reached its mailbox; a later activation failure is not reported.
    ///
    /// For external boundaries only (a `Service`, an Axum route, an
    /// orchestrator), never inside a `Behavior` transition: emit
    /// [`Self::deliver`] there.
    ///
    /// # Errors
    /// Returns [`LocalTrySendError`] with the original message. Every variant
    /// proves the actor did not receive it.
    pub fn try_send(&self, message: MessageOf<A>) -> Result<(), LocalTrySendError<MessageOf<A>>> {
        let origin = match self.allocations.allocate() {
            Ok(origin) => origin,
            Err(rejection) => return Err(LocalTrySendError::unallocated(message, rejection)),
        };
        match &self.target {
            Target::Actor(actor) => Ok(try_send_from(actor, origin, message)?),
            Target::Pool(pool) => {
                let (refusal, _unobserved) = correlate();
                pool.try_submit(origin, message, refusal)
            }
            Target::Routed(routed) => {
                let (refusal, _unobserved) = correlate();
                routed.try_submit(origin, message, refusal)
            }
        }
    }

    /// Deliver the message `build` forms and wait for its correlated answer.
    ///
    /// The wait ends only with an answer. A token the actor drops or retains
    /// unanswered never wakes the caller; use [`Self::call_method`] for a
    /// token that answers when it is dropped or left unread.
    ///
    /// # Errors
    /// Returns [`LocalCallError::Allocation`], [`LocalCallError::Closed`],
    /// [`LocalCallError::Full`], [`LocalCallError::Refused`], [`LocalCallError::Returned`],
    /// [`LocalCallError::KeyedRefused`], [`LocalCallError::KeyedReturned`] or
    /// [`LocalCallError::Unread`] when the actor did not receive the message,
    /// or [`LocalCallError::Unanswered`] when the actor ended the call without
    /// a value.
    pub async fn call<Value, Build>(&self, build: Build) -> Result<Value, LocalCallError>
    where
        Value: Send,
        Build: FnOnce(Reply<Value>) -> MessageOf<A> + Send,
    {
        let origin = self.origin()?;
        let (reply, awaited) = correlate();
        match &self.target {
            Target::Actor(actor) => {
                actor
                    .send_from(origin, build(reply))
                    .await
                    .map_err(closed)?;
                awaited.answer().await.map_err(ended)
            }
            Target::Pool(pool) => {
                let (refusal, refused) = correlate();
                pool.submit(origin, build(reply), refusal).await?;
                await_pooled(refused, awaited, || ()).await
            }
            Target::Routed(routed) => {
                let (refusal, refused) = correlate();
                routed.submit(origin, build(reply), refusal).await?;
                await_pooled(refused, awaited, || ()).await
            }
        }
    }
}

impl<A> LocalClient<A>
where
    A: RegisteredActor,
    ProtocolOf<A>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
{
    /// Deliver the method call `build` forms around a [`CallReply`] and wait
    /// for the method's value.
    ///
    /// Generated `#[bombay::actor]` clients call this.
    ///
    /// # Errors
    /// Returns the errors of [`Self::call`], and [`LocalCallError::Unread`]
    /// when the actor retired with the call unread in its mailbox.
    pub async fn call_method<Value, Build>(&self, build: Build) -> Result<Value, LocalCallError>
    where
        Value: Send,
        Build: FnOnce(CallReply<Value>) -> MessageOf<A> + Send,
    {
        self.call(|reply| build(CallReply::from(reply))).await?
    }

    /// Stage non-blocking delivery of `message` into this actor's mailbox
    /// outside a pure transition (`B2`).
    pub fn deliver(&self, message: MessageOf<A>) -> Answer {
        let client = self.clone();
        Answer::effect(async move {
            drop(client.send(message).await);
        })
    }

    /// Stage non-blocking delegation of `reply` into a call on this actor,
    /// worker pool, or keyed pool shard outside a pure transition (`B2`).
    pub fn deliver_with_reply<Value, Build>(
        &self,
        reply: ReplyHandle<Value>,
        build: Build,
    ) -> Answer
    where
        Value: Send + 'static,
        Build: FnOnce(CallReply<Value>) -> MessageOf<A> + Send + 'static,
    {
        let client = self.clone();
        Answer::effect(async move {
            let Ok(origin) = client.origin() else {
                drop(reply);
                return;
            };
            let call_reply = reply.into_call_reply();
            match &client.target {
                Target::Actor(actor) => {
                    drop(actor.send_from(origin, build(call_reply)).await);
                }
                Target::Pool(pool) => {
                    let (refusal, _unobserved) = correlate();
                    drop(pool.submit(origin, build(call_reply), refusal).await);
                }
                Target::Routed(routed) => {
                    let (refusal, _unobserved) = correlate();
                    drop(routed.submit(origin, build(call_reply), refusal).await);
                }
            }
        })
    }
}

fn ended(call: CallError<LocalCallError>) -> LocalCallError {
    match call {
        CallError::Refused(refusal) => refusal,
        CallError::Declined => LocalCallError::Unanswered,
        CallError::Uncertain(unknown) => match unknown {},
    }
}

/// Wait for a pooled call's answer or pool-level refusal.
///
/// The pool publishes `refused` before dropping an unrun call (whose drop
/// declines `awaited`); once a worker takes the call, `refused` stays pending
/// and drops silently with the slot. Re-polling `refused` after an `awaited`
/// decline ensures a cross-thread refusal+drop between the two polls still
/// reports the proven refusal rather than [`LocalCallError::Unanswered`].
async fn await_pooled<Value>(
    refused: AwaitedReply<LocalCallError>,
    awaited: AwaitedReply<Value>,
    mut between_polls: impl FnMut(),
) -> Result<Value, LocalCallError> {
    let mut refused = pin!(refused.answer::<Never>());
    let mut awaited = pin!(awaited.answer());
    poll_fn(|context| {
        if let Poll::Ready(Ok(refusal)) = refused.as_mut().poll(context) {
            return Poll::Ready(Err(refusal));
        }
        between_polls();
        match awaited.as_mut().poll(context) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(value)) => Poll::Ready(Ok(value)),
            Poll::Ready(Err(call)) => match refused.as_mut().poll(context) {
                Poll::Ready(Ok(refusal)) => Poll::Ready(Err(refusal)),
                Poll::Pending | Poll::Ready(Err(_)) => Poll::Ready(Err(ended(call))),
            },
        }
    })
    .await
}

/// Admission proved the message undelivered. A non-generic error cannot carry
/// the typed message back, so it is disposed here.
pub(crate) fn closed<Message>(refused: SendError<Message>) -> LocalCallError {
    drop(refused);
    LocalCallError::Closed
}

impl<A: RegisteredActor> AsRef<Self> for LocalClient<A> {
    fn as_ref(&self) -> &Self {
        self
    }
}

impl<A: RegisteredActor> Clone for LocalClient<A> {
    fn clone(&self) -> Self {
        Self {
            target: match &self.target {
                Target::Actor(actor) => Target::Actor(actor.clone()),
                Target::Pool(pool) => Target::Pool(pool.clone()),
                Target::Routed(routed) => Target::Routed(Arc::clone(routed)),
            },
            allocations: self.allocations.clone(),
        }
    }
}

impl<A: RegisteredActor> fmt::Debug for LocalClient<A> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LocalClient")
            .field("actor", &core::any::type_name::<A>())
            .finish_non_exhaustive()
    }
}

/// Why a local call or send produced no value.
///
/// `Allocation`, `Closed`, `Full`, `Refused`, `Returned`, `KeyedRefused`,
/// `KeyedReturned` and `Unread` prove the method never ran. `Unanswered` means
/// the actor received the call and ended without answering it: it failed while
/// handling the call, or dropped the call's reply.
#[derive(Debug, thiserror::Error)]
pub enum LocalCallError {
    /// No caller identity could be allocated; nothing was delivered.
    #[error("the application could not allocate a caller identity")]
    Allocation(#[source] ExternalActorError),
    /// The actor no longer admits messages; nothing was delivered.
    #[error("the actor no longer admits messages")]
    Closed,
    /// A pool that sheds on overload had no room in its mailbox; nothing was
    /// delivered.
    #[error("the shedding pool's mailbox is full")]
    Full,
    /// The pool refused the call at admission; no worker received it.
    #[error("the pool refused the call at admission: {0:?}")]
    Refused(AdmissionRejection),
    /// The pool returned the queued call before any worker received it.
    #[error("the pool returned the queued call unassigned: {0:?}")]
    Returned(QueuedReturnReason),
    /// The keyed pool refused the call at admission; no worker received it.
    #[error("the keyed pool refused the call at admission: {0:?}")]
    KeyedRefused(KeyedAdmissionRejection),
    /// The keyed pool returned the queued call unassigned; no worker received it.
    #[error("the keyed pool returned the queued call unassigned: {0:?}")]
    KeyedReturned(KeyedQueuedReturnReason),
    /// The actor received the call and ended it without a value.
    #[error("the actor ended the call without answering")]
    Unanswered,
    /// The actor retired before reading the call; the method never ran.
    #[error("the actor retired with the call unread in its mailbox")]
    Unread,
}

impl LocalCallError {
    /// Whether the actor shed this call under load: the method never ran and
    /// a later attempt can succeed.
    ///
    /// True only for [`Self::Full`], a full pool backlog, a full keyed-pool
    /// role backlog and an exhausted keyed-pool binding table. A pool that is
    /// shutting down or has no recoverable worker is not overloaded.
    #[must_use]
    pub const fn is_overloaded(&self) -> bool {
        matches!(
            self,
            Self::Full
                | Self::Refused(AdmissionRejection::BacklogFull)
                | Self::KeyedRefused(
                    KeyedAdmissionRejection::RoleBacklogFull
                        | KeyedAdmissionRejection::BindingCapacityExhausted
                )
        )
    }
}

/// Why a non-waiting local attempt delivered nothing.
///
/// Every variant returns the original message and proves the actor did not
/// receive it. `Debug` omits the message, so the message needs no `Debug` bound.
#[derive(thiserror::Error)]
pub enum LocalTrySendError<Message> {
    /// No caller identity could be allocated.
    #[error("the application could not allocate a caller identity")]
    Allocation {
        /// The undelivered message.
        message: Message,
        /// The exact allocation refusal.
        #[source]
        cause: ExternalActorError,
    },
    /// The mailbox cannot take the message now; a later attempt can succeed.
    ///
    /// A virtual actor also reports this while it activates or passivates.
    #[error("the actor's mailbox is full")]
    Full(Message),
    /// The actor no longer admits messages.
    #[error("the actor no longer admits messages")]
    Closed(Message),
}

impl<Message> LocalTrySendError<Message> {
    pub(crate) const fn unallocated(message: Message, rejection: AllocationRejection) -> Self {
        Self::Allocation {
            message,
            cause: ExternalActorError::Allocation(rejection),
        }
    }

    /// Report a shedding pool's refused submission and dispose its call: a
    /// non-generic error cannot carry the typed call back.
    pub(crate) fn shed(self) -> LocalCallError {
        match self {
            Self::Allocation { cause, .. } => LocalCallError::Allocation(cause),
            Self::Full(_) => LocalCallError::Full,
            Self::Closed(_) => LocalCallError::Closed,
        }
    }

    /// Recover the undelivered message.
    #[must_use]
    pub fn into_message(self) -> Message {
        match self {
            Self::Allocation { message, .. } | Self::Full(message) | Self::Closed(message) => {
                message
            }
        }
    }

    /// Project the undelivered message, keeping why it was refused.
    #[must_use]
    pub fn map_message<Projected>(
        self,
        project: impl FnOnce(Message) -> Projected,
    ) -> LocalTrySendError<Projected> {
        match self {
            Self::Allocation { message, cause } => LocalTrySendError::Allocation {
                message: project(message),
                cause,
            },
            Self::Full(message) => LocalTrySendError::Full(project(message)),
            Self::Closed(message) => LocalTrySendError::Closed(project(message)),
        }
    }
}

impl<Message> From<TrySendError<Message>> for LocalTrySendError<Message> {
    fn from(refused: TrySendError<Message>) -> Self {
        match refused {
            TrySendError::Full(message) => Self::Full(message),
            TrySendError::Closed(message) => Self::Closed(message),
        }
    }
}

impl<Message> fmt::Debug for LocalTrySendError<Message> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Allocation { cause, .. } => formatter
                .debug_struct("Allocation")
                .field("cause", cause)
                .finish_non_exhaustive(),
            Self::Full(_) => formatter.debug_struct("Full").finish_non_exhaustive(),
            Self::Closed(_) => formatter.debug_struct("Closed").finish_non_exhaustive(),
        }
    }
}

#[cfg(test)]
mod tests {
    use behavior::{AllocationRejection, MessageProtocol};
    use behavior_actors::pool::queue::QueuedReturnReason;

    use super::{LocalCallError, LocalTrySendError, await_pooled};
    use crate::address::{ApplicationAddresses, MailAddr};
    use crate::application::endpoint::EndpointRef;
    use crate::interface::{ExternalActor, ExternalActorError};
    use crate::local::mailbox::MailboxCapacity;
    use crate::local::reply::correlate;

    #[tokio::test]
    async fn an_exhausted_allocator_returns_the_message_and_its_cause() {
        let mut target = ExternalActor::<MessageProtocol<MailAddr, Vec<u64>>>::establish(
            &ApplicationAddresses::new(),
            MailboxCapacity::default(),
        )
        .expect("the target is established");
        let endpoint = EndpointRef::new(
            target.recipient(),
            ApplicationAddresses::from_next(u64::MAX),
        );
        let refused = endpoint.try_send(vec![43, 47]);
        let Err(LocalTrySendError::Allocation { message, cause }) = refused else {
            panic!("expected the allocation refusal, got {refused:?}");
        };
        assert_eq!(message, [43, 47]);
        assert!(matches!(
            cause,
            ExternalActorError::Allocation(AllocationRejection::Exhausted)
        ));
        target.close_admission();
        assert!(target.receive().await.is_none(), "nothing was delivered");
    }

    #[tokio::test]
    async fn refusal_published_between_refused_and_awaited_polls_wins_over_decline() {
        let (refusal, refused) = correlate();
        let (reply, awaited) = correlate::<u64>();
        let mut refusal = Some(refusal);
        let mut reply = Some(reply);
        let outcome = await_pooled(refused, awaited, || {
            if let (Some(refusal), Some(reply)) = (refusal.take(), reply.take()) {
                refusal
                    .respond(LocalCallError::Returned(QueuedReturnReason::PoolShutdown))
                    .publish();
                reply.decline().publish();
            }
        })
        .await;
        assert!(
            matches!(
                outcome,
                Err(LocalCallError::Returned(QueuedReturnReason::PoolShutdown))
            ),
            "expected proven pool return, got {outcome:?}"
        );
    }
}
