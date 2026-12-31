//! Typed local authority over one registered actor.

use core::fmt;
use core::future::{Future, poll_fn};
use core::hash::Hash;
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;
use std::sync::Arc;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EstablishedRecipient, EventLayer,
    InitializationTurn, InterpreterRequests, Never, NoBirths, Protocol, User,
};
use behavior_actors::routing::RatePolicy;
use behavior_actors::{FinalizeOnShutdown, StopOnShutdown};
use communication::UserPriority;
use tokio::sync::oneshot;

pub use super::call_error::{LocalCallError, LocalTrySendError};

use super::answer::{
    ActorAnswer, ActorContinuation, Answer, CallReply, IntoMethodAnswer, ReplyHandle,
};
use super::batch_pool::BatchingRoute;
use super::keyed_pool::KeyedPooled;
use super::periodic::PeriodicActor;
use super::pool::{PoolRoute, Pooled};
use super::rate_limited::Gated;
use super::rate_limited::{FlowOf, RateLimited};
#[cfg(feature = "remote")]
use super::remote_topic_actor::TopicActor;
use super::root::RootBehavior;
use super::routed::{AttemptTarget, CallSubmission, RoutedSubmission, RoutedTarget};
use super::stash::{StashingActor, UnstashedCalls};
use super::supervision::Supervised;
use crate::address::{ApplicationAddresses, MailAddr};
use crate::interface::{ExternalActorError, exact_endpoint};
use crate::local::endpoint::SendError;
use crate::local::mailbox::MailboxCapacity;
use crate::local::reply::{AwaitedReply, CallError, Reply, correlate, correlate_call};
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

/// An actor type one [`App`](crate::App) can register and run.
///
/// `#[bombay::actor]` implements this trait for an `impl` of ordinary
/// methods. A behavior written with a raw `receive` registers as
/// `actor.stop_on_shutdown()` or `actor.finalize_on_shutdown(..)`. One application
/// registers each actor type at most once.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not an actor this `App` can register",
    label = "not a registrable actor",
    note = "an `#[mnesis::aggregate]` is hosted with `app.entity(Aggregate)` on an application with a store: `App::begin().store(store)`",
    note = "a raw behavior registers as `behavior.stop_on_shutdown()` or `behavior.finalize_on_shutdown(..)`"
)]
#[allow(
    private_bounds,
    reason = "the runtime alone decides which behaviors it can launch; applications name the behavior type without implementing the launch contract"
)]
pub trait RegisteredActor: Sized + Send + 'static {
    /// The complete behavior stack the runtime executes.
    type Behavior: RootBehavior;
    /// The user lanes this actor's mailbox needs.
    /// `#[bombay::actor]` copies [`MethodCalls::LANES`].
    const MAILBOX_LANES: CallLanes = CallLanes::Single;

    /// How this actor takes its calls. `#[bombay::actor]` selects
    /// [`CallDispatch::Batched`] for an actor with a `#[bombay(batch)]` method.
    const DISPATCH: CallDispatch = CallDispatch::Single;

    /// The typed client [`ActorRef`] names.
    type Client: From<LocalClient<Self>>
        + AsRef<LocalClient<Self>>
        + Clone
        + fmt::Debug
        + Send
        + Sync
        + 'static;

    /// Wrap this actor state into its executed behavior stack.
    fn into_behavior(self) -> Self::Behavior;

    /// The lane one message travels on. `#[bombay::actor]` answers with
    /// [`MethodCalls::priority`].
    fn message_priority(_message: &MessageOf<Self>) -> UserPriority {
        UserPriority::Normal
    }

    /// Settle the messages this actor's mailbox still held, unread, when it
    /// retired.
    ///
    /// Runs once after the actor stopped, outside every transition. The
    /// default keeps them untouched for [`RetiredActor::unread`](crate::RetiredActor::unread).
    /// `#[bombay::actor]` answers each unread method call with
    /// [`LocalCallError::Unread`].
    fn settle_unread(_unread: &mut Vec<User<MailAddr, MessageOf<Self>>>) {}

    /// Admit at most `policy` calls per partition of `partition` and refuse
    /// the rest at once; see [`RateLimited`].
    fn rate_limited_by<Part, Select>(
        self,
        policy: RatePolicy,
        partition: Select,
    ) -> RateLimited<Self, Select>
    where
        Part: Clone + Eq + Hash + Send + 'static,
        Select: Fn(&MessageOf<Self>) -> Part + Send + Sync + 'static,
    {
        RateLimited::new(self, policy, partition)
    }

    /// Admit at most `policy` calls per flow of this actor and refuse the rest
    /// at once; see [`FlowCalls`] and [`RateLimited`].
    fn rate_limited(self, policy: RatePolicy) -> RateLimited<Self, FlowOf<Self>>
    where
        Self: FlowCalls,
    {
        self.rate_limited_by(policy, Self::flow)
    }
}

/// An actor whose calls name the flow they belong to: a tenant, a session, a
/// caller.
///
/// `#[bombay::actor]` implements this trait for an actor that marks a key with
/// `#[bombay(flow_key)]`. An actor with a message type of its own implements it
/// by hand. `.fair()` takes turns between flows and `.rate_limited(policy)`
/// bounds each one, whether the actor runs alone, supervised or pooled.
///
/// A `#[bombay::actor(remote)]` actor that marks no other key names the flow of
/// each method that takes a [`CallContext`](crate::CallContext) after its
/// verified caller.
#[diagnostic::on_unimplemented(
    message = "the calls of `{Self}` name no flow",
    label = "no `flow_key`",
    note = "mark the argument that names the flow with `#[bombay(flow_key)]`, or name a function that reads it: `#[bombay(flow_key = Self::tenant)]`"
)]
pub trait FlowCalls: RegisteredActor {
    /// What names one flow. An actor with a key on only some of its methods
    /// names an `Option` of it, and its other calls share `None`.
    type Flow: Clone + Eq + Hash + Send + 'static;

    /// The flow `call` belongs to.
    fn flow(call: &MessageOf<Self>) -> Self::Flow;
}

/// Live typed authority over one registered actor: the client
/// `#[bombay::actor]` generates for it, whose methods mirror the actor's own.
///
/// Clones share the same actor. The functions of [`calls`](crate::calls) reach
/// the message-level client beneath the typed methods.
pub type ActorRef<A> = <A as RegisteredActor>::Client;

/// Non-blocking reply-delegation client projected by `#[bombay::actor]` (`B2`).
pub trait ForwardCalls: RegisteredActor {
    /// Typed non-blocking delegation client reached via [`calls::forward`](crate::calls::forward).
    type ForwardClient: From<LocalClient<Self>>;
}

/// Non-blocking fire-and-forget cast client projected by `#[bombay::actor]` for `-> ()` methods (`B2`).
pub trait CastCalls: RegisteredActor {
    /// Typed fire-and-forget client reached via [`calls::cast`](crate::calls::cast).
    type CastClient: From<LocalClient<Self>>;
}

/// Synchronous mailbox attempts projected by `#[bombay::actor]` for `-> ()` methods.
///
/// See [`calls::try_tell`](crate::calls::try_tell) for where these attempts belong.
pub trait TryTellCalls: RegisteredActor {
    /// Typed non-waiting client reached via [`calls::try_tell`](crate::calls::try_tell).
    type TryTellClient: From<LocalClient<Self>>;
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

/// Whether a registration may hand an actor its calls one at a time.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CallDispatch {
    /// The actor answers each call by itself.
    Single,
    /// The actor answers some calls only in batches, which
    /// [`Pooled::batch_workers`](super::Pooled::batch_workers) forms.
    Batched,
}

/// Fail to compile a registration that hands calls one at a time to an actor that answers
/// them only in batches, and so would drop every request.
pub(crate) const fn takes_single_calls<A: RegisteredActor>() {
    assert!(
        matches!(A::DISPATCH, CallDispatch::Single),
        "an actor with a `#[bombay(batch)]` method registers as `actor.workers(n).batch_workers(limits)`"
    );
}

/// Whether an actor's mailbox needs the high lane.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CallLanes {
    /// Every call travels on one lane, in arrival order.
    Single,
    /// High-priority calls travel on a lane of their own, served first.
    Prioritized,
}

impl CallLanes {
    /// The mailbox of `configured` slots with the lanes these calls need.
    pub(crate) const fn mailbox(self, configured: MailboxCapacity) -> MailboxCapacity {
        match self {
            Self::Single => configured,
            Self::Prioritized => configured.prioritized(),
        }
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

    /// The lanes this actor's calls travel on.
    ///
    /// A method marked `#[bombay(priority = "high")]` selects
    /// [`CallLanes::Prioritized`].
    const LANES: CallLanes = CallLanes::Single;

    /// The lane `call` travels on.
    ///
    /// Calls of one sender keep their order within one lane. A high call may
    /// overtake a normal call the same sender made earlier.
    fn priority(_call: &Self::Call) -> UserPriority {
        UserPriority::Normal
    }

    /// Put this actor behind the stash its calls wait in.
    fn behind_stash(self) -> StashingActor<Self> {
        StashingActor::delivering(self)
    }

    /// Run the called method and stage its answer for publication.
    fn answer(&mut self, call: Self::Call) -> ActorAnswer<Self>;

    /// Answer a call the actor retired without reading as
    /// [`LocalCallError::Unread`].
    fn settle_unread(_call: &mut Self::Call) {}

    /// Answer a call the actor's full stash refused as
    /// [`LocalCallError::StashFull`].
    fn settle_stash_full(_call: &mut Self::Call) {}

    /// Run `count` copies of this actor behind one bounded FIFO queue.
    ///
    /// Each call runs on one free worker. Every worker starts from a clone
    /// of this state and keeps its own copy afterwards.
    ///
    /// An actor with `#[bombay(stash_unless = ...)]` does not compile here:
    /// its calls wait for one actor to be ready, not for any of its copies.
    fn workers(self, count: usize) -> Pooled<Self>
    where
        Self: UnstashedCalls + Clone,
    {
        Pooled::new(self, count)
    }

    /// Run `count` copies of this actor behind one keyed pool with per-worker
    /// bounded queues and generation-exact affinity for a bounded keyspace.
    ///
    /// An actor with `#[bombay(stash_unless = ...)]` does not compile here, as
    /// for [`Self::workers`].
    fn keyed_workers<Key>(self, count: usize) -> KeyedPooled<Self, Key>
    where
        Self: UnstashedCalls + Clone,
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
    ///
    /// An actor with `#[bombay(stash_unless = ...)]` keeps holding its calls;
    /// its ticks are never held.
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
    ///
    /// An actor with `#[bombay(stash_unless = ...)]` does not compile here:
    /// nothing would hold its calls.
    #[cfg(feature = "remote")]
    fn on_topic<Payload, OnMessage, Out>(
        self,
        topic: TopicName,
        config: TopicSubscriberConfig,
        on_message: OnMessage,
    ) -> TopicActor<Self, Payload, OnMessage>
    where
        Self: UnstashedCalls + Clone,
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
    ///
    /// An actor with `#[bombay(stash_unless = ...)]` does not compile here, as
    /// for [`Self::on_topic`].
    #[cfg(feature = "remote")]
    fn on_replayable_topic<Payload, Checkpoints, OnMessage, Out>(
        self,
        topic: TopicName,
        config: TopicSubscriberConfig,
        checkpoints: Arc<Checkpoints>,
        on_message: OnMessage,
    ) -> TopicActor<Self, Payload, OnMessage, Checkpoints>
    where
        Self: UnstashedCalls + Clone,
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
    pub(super) state: A,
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
    Batched(BatchingRoute<MessageOf<A>>),
    Limited(Arc<Gated<MessageOf<A>, LocalClient<A>>>),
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

    pub(crate) const fn batched(
        batcher: BatchingRoute<MessageOf<A>>,
        allocations: ApplicationAddresses,
    ) -> Self {
        Self {
            target: Target::Batched(batcher),
            allocations,
        }
    }

    pub(crate) fn limited(
        gated: Gated<MessageOf<A>, Self>,
        allocations: ApplicationAddresses,
    ) -> Self {
        Self {
            target: Target::Limited(Arc::new(gated)),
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
    /// `None` for a rate-limited actor: its calls pass the limiter first.
    #[must_use]
    pub fn recipient(&self) -> Option<EstablishedRecipient<ProtocolOf<A>>> {
        match &self.target {
            Target::Actor(actor) => Some(actor.clone()),
            Target::Pool(_) | Target::Batched(_) | Target::Limited(_) | Target::Routed(_) => None,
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
    /// [`LocalCallError::Full`] from a pool that sheds on overload or from a
    /// supervisor-group member that is being replaced. Each proves the actor
    /// did not receive the message.
    pub async fn send(&self, message: MessageOf<A>) -> Result<(), LocalCallError> {
        let origin = self.origin()?;
        match &self.target {
            Target::Actor(actor) => deliver_to::<A>(actor, origin, message).await,
            routed => {
                let (refusal, _unobserved) = correlate();
                routed
                    .submit(submission::<A>(origin, message, refusal))
                    .await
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
            Target::Actor(actor) => {
                let priority = A::message_priority(&message);
                Ok(exact_endpoint(actor).try_send_at(priority, origin, message)?)
            }
            routed => {
                let (refusal, _unobserved) = correlate();
                routed.try_submit(submission::<A>(origin, message, refusal))
            }
        }
    }

    /// Deliver the message `build` forms and wait for its correlated answer.
    ///
    /// The wait ends only with an answer. A token the actor drops answers as
    /// [`LocalCallError::Unanswered`], and one it retains leaves the caller
    /// waiting. Use [`Self::call_method`] for a token that also tells a call
    /// left unread apart.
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
        let (reply, awaited) = correlate_call();
        match &self.target {
            Target::Actor(actor) => {
                deliver_to::<A>(actor, origin, build(reply)).await?;
                awaited.answer().await.map_err(ended)
            }
            routed => {
                let (refusal, refused) = correlate();
                routed
                    .submit(submission::<A>(origin, build(reply), refusal))
                    .await?;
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
    ///
    /// A refusal by the target answers the delegated call with that refusal.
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
            let mut call_reply = reply.into_call_reply();
            let origin = match client.origin() {
                Ok(origin) => origin,
                Err(error) => {
                    call_reply.refuse(error);
                    return;
                }
            };
            let (refusal, refused) = correlate();
            let (returned, mut unsent) = oneshot::channel();
            let message = build(call_reply.delegated(refused, returned));
            let submitted = match &client.target {
                Target::Actor(actor) => deliver_to::<A>(actor, origin, message).await,
                routed => {
                    routed
                        .submit(submission::<A>(origin, message, refusal))
                        .await
                }
            };
            if let (Err(error), Ok(reply)) = (submitted, unsent.try_recv()) {
                CallReply::from(reply).refuse(error);
            }
        })
    }
}

impl<A> Target<A>
where
    A: RegisteredActor,
    ProtocolOf<A>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
{
    /// Admit the call, waiting for room.
    async fn submit(
        &self,
        mut submission: CallSubmission<MessageOf<A>>,
    ) -> Result<(), LocalCallError> {
        let mut target = self;
        loop {
            match target {
                Self::Actor(actor) => {
                    let CallSubmission {
                        origin,
                        priority,
                        call,
                        refusal: _,
                    } = submission;
                    return exact_endpoint(actor)
                        .send_at(priority, origin, call)
                        .await
                        .map_err(closed);
                }
                Self::Pool(pool) => return pool.submit(submission).await,
                Self::Batched(batcher) => return batcher.submit(submission).await,
                Self::Routed(routed) => return routed.submit(submission).await,
                Self::Limited(gated) => {
                    submission = gated.limiter().admit(submission).await?;
                    target = &gated.target().target;
                }
            }
        }
    }

    /// Admit the call only if its target has room now, or return it.
    fn try_submit(
        &self,
        submission: CallSubmission<MessageOf<A>>,
    ) -> Result<(), LocalTrySendError<MessageOf<A>>> {
        match self {
            Self::Actor(actor) => {
                let CallSubmission {
                    origin,
                    priority,
                    call,
                    refusal: _,
                } = submission;
                Ok(exact_endpoint(actor).try_send_at(priority, origin, call)?)
            }
            Self::Pool(pool) => pool.try_submit(submission),
            Self::Batched(batcher) => batcher.try_submit(submission),
            Self::Limited(gated) => gated.try_submit(submission),
            Self::Routed(routed) => routed.try_submit(submission),
        }
    }
}

/// An actor's own client is the target a rate limiter forwards attempts to.
impl<A> AttemptTarget<MessageOf<A>> for LocalClient<A>
where
    A: RegisteredActor,
    ProtocolOf<A>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
{
    fn try_submit(
        &self,
        submission: CallSubmission<MessageOf<A>>,
    ) -> Result<(), LocalTrySendError<MessageOf<A>>> {
        self.target.try_submit(submission)
    }
}

impl<A> RoutedTarget<MessageOf<A>> for LocalClient<A>
where
    A: RegisteredActor,
    ProtocolOf<A>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
{
    fn submit(&self, submission: CallSubmission<MessageOf<A>>) -> RoutedSubmission<'_> {
        Box::pin(self.target.submit(submission))
    }
}

/// Admit `message` into the mailbox of `actor`, on the lane its call selects.
async fn deliver_to<A>(
    actor: &EstablishedRecipient<ProtocolOf<A>>,
    origin: MailAddr,
    message: MessageOf<A>,
) -> Result<(), LocalCallError>
where
    A: RegisteredActor,
    ProtocolOf<A>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
{
    let priority = A::message_priority(&message);
    exact_endpoint(actor)
        .send_at(priority, origin, message)
        .await
        .map_err(closed)
}

/// Pair `message` with the lane its call selects, for a target that routes it.
fn submission<A: RegisteredActor>(
    origin: MailAddr,
    message: MessageOf<A>,
    refusal: Reply<LocalCallError>,
) -> CallSubmission<MessageOf<A>> {
    CallSubmission {
        origin,
        priority: A::message_priority(&message),
        call: message,
        refusal,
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
                Target::Batched(batcher) => Target::Batched(batcher.clone()),
                Target::Limited(gated) => Target::Limited(Arc::clone(gated)),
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
