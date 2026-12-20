//! Typed local authority over one registered actor.

use core::fmt;
use core::future::{Future, poll_fn};
use core::hash::Hash;
use core::ops::Deref;
use core::pin::{Pin, pin};
use core::task::{Context, Poll};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use behavior::{
    ActionItem, Actions, Behavior, BehaviorActed, EstablishedRecipient, InterpretItem,
    InterpreterRequest, InterpreterRequests, ItemSettlement, Never, NoBirthProtocols,
    NoReturnToEmitter, OwnedItem, Protocol, User,
};
use behavior_actors::pool::queue::{AdmissionRejection, QueuedReturnReason};
use behavior_actors::pool::router::{KeyedAdmissionRejection, KeyedQueuedReturnReason};
use behavior_actors::{FinalizeOnShutdown, StopOnShutdown};

use super::keyed_admission::KeyReplySlot;
use super::keyed_pool::{KeyedPooled, KeyedSubmit};
use super::pool::{PoolRoute, Pooled};
use super::root::RootBehavior;
use super::supervision::Supervised;
use crate::address::{ApplicationAddresses, MailAddr};
use crate::capabilities::ApplicationCapabilities;
use crate::interface::{ExternalActorError, ExternalTarget};
use crate::local::endpoint::SendError;
use crate::local::reply::{AwaitedReply, CallError, Reply, correlate};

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
    fn answer(&mut self, call: Self::Call) -> Answer;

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

#[bombay::actor(sends = InterpreterRequests<Answer>)]
impl<A: MethodCalls> MethodActor<A> {
    fn receive(&mut self, call: A::Call) -> BehaviorActed<Self> {
        Ok(Actions::send(InterpreterRequests::one(
            self.state.answer(call),
        )))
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
    Keyed(Arc<dyn KeyedSubmit<MessageOf<A>>>),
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

    pub(crate) fn keyed(
        target: impl KeyedSubmit<MessageOf<A>>,
        allocations: ApplicationAddresses,
    ) -> Self {
        Self {
            target: Target::Keyed(Arc::new(target)),
            allocations,
        }
    }

    /// The exact recipient capability of a single or supervised actor.
    ///
    /// `None` for a pooled or keyed-pool actor: its workers are reached only
    /// through the pool.
    #[must_use]
    pub fn recipient(&self) -> Option<EstablishedRecipient<ProtocolOf<A>>> {
        match &self.target {
            Target::Actor(actor) => Some(actor.clone()),
            Target::Pool(_) | Target::Keyed(_) => None,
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
    /// Returns [`LocalCallError::Allocation`] or [`LocalCallError::Closed`].
    /// Both prove the actor did not receive the message.
    pub async fn send(&self, message: MessageOf<A>) -> Result<(), LocalCallError> {
        let origin = self.origin()?;
        match &self.target {
            Target::Actor(actor) => actor.send_from(origin, message).await.map_err(closed),
            Target::Pool(pool) => {
                let (refusal, _unobserved) = correlate();
                pool.submit(origin, message, refusal).await
            }
            Target::Keyed(keyed) => {
                let (refusal, _unobserved) = correlate();
                keyed.submit(origin, message, refusal, None).await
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
    /// [`LocalCallError::Refused`], [`LocalCallError::Returned`],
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
            Target::Keyed(keyed) => {
                let (refusal, refused) = correlate();
                keyed.submit(origin, build(reply), refusal, None).await?;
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
        match &self.target {
            Target::Keyed(keyed) => {
                let origin = self.origin()?;
                let (reply, awaited) = correlate();
                let (refusal, refused) = correlate();
                let slot = KeyReplySlot::new();
                let call_reply = CallReply::with_keyed_slot(reply, Arc::clone(&slot));
                keyed
                    .submit(origin, build(call_reply), refusal, Some(slot))
                    .await?;
                await_pooled(refused, awaited, || ()).await?
            }
            Target::Actor(_) | Target::Pool(_) => {
                self.call(|reply| build(CallReply::from(reply))).await?
            }
        }
    }

    /// Stage non-blocking delivery of `message` into this actor's mailbox
    /// outside a pure transition (`B2`).
    #[must_use]
    pub fn deliver(&self, message: MessageOf<A>) -> Answer {
        let client = self.clone();
        Answer::effect(async move {
            drop(client.send(message).await);
        })
    }

    /// Stage non-blocking delegation of `reply` into a call on this actor,
    /// worker pool, or keyed pool shard outside a pure transition (`B2`).
    #[must_use]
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
            let mut call_reply = reply.into_call_reply();
            match &client.target {
                Target::Actor(actor) => {
                    drop(actor.send_from(origin, build(call_reply)).await);
                }
                Target::Pool(pool) => {
                    let (refusal, _unobserved) = correlate();
                    drop(pool.submit(origin, build(call_reply), refusal).await);
                }
                Target::Keyed(keyed) => {
                    let (refusal, _unobserved) = correlate();
                    let slot = KeyReplySlot::new();
                    call_reply.attach_keyed_slot(Arc::clone(&slot));
                    drop(
                        keyed
                            .submit(origin, build(call_reply), refusal, Some(slot))
                            .await,
                    );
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
                Target::Keyed(keyed) => Target::Keyed(Arc::clone(keyed)),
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
/// `Allocation`, `Closed`, `Refused`, `Returned`, `KeyedRefused`,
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

/// A correlated-call token that never leaves its caller waiting.
///
/// Dropping the token unanswered answers the call as
/// [`LocalCallError::Unanswered`], so a caller observes an actor that failed
/// while holding it. A call the actor retired without reading answers
/// [`LocalCallError::Unread`]. Generated actor calls carry this token.
pub struct CallReply<Value> {
    reply: Option<Reply<Result<Value, LocalCallError>>>,
    keyed_slots: Vec<Arc<KeyReplySlot>>,
}

impl<Value> CallReply<Value> {
    /// Detached one-way token used by fire-and-forget [`ActorRef::cast`] sends (`B2`).
    #[must_use]
    pub const fn detached() -> Self {
        Self {
            reply: None,
            keyed_slots: Vec::new(),
        }
    }

    pub(crate) fn with_keyed_slot(
        reply: Reply<Result<Value, LocalCallError>>,
        slot: Arc<KeyReplySlot>,
    ) -> Self {
        Self {
            reply: Some(reply),
            keyed_slots: vec![slot],
        }
    }

    pub(crate) fn attach_keyed_slot(&mut self, slot: Arc<KeyReplySlot>) {
        self.keyed_slots.push(slot);
    }
}

impl<Value: Send + 'static> CallReply<Value> {
    /// Stage `value` as this call's answer.
    ///
    /// The answer is published when the runtime interprets the returned
    /// action; dropping it unpublished answers the call as unanswered.
    pub fn respond(self, value: Value) -> Answer {
        Answer::publishing(Responded { reply: self, value })
    }

    pub(crate) fn publish_now(&mut self, value: Value) {
        if let Some(reply) = self.reply.take() {
            let publication = catch_unwind(AssertUnwindSafe(|| {
                reply.respond(Ok(value)).publish();
            }));
            drop(publication);
        }
    }
}

/// Affine one-shot reply custody for deferred local and remote method calls (`!Clone`, `B2`).
///
/// Declare a trailing `reply: ReplyHandle<T>` parameter on a `#[bombay::actor]`
/// or `#[bombay::actor(remote)]` method to delegate or defer answering across
/// multi-hop actor, pool, entity, or service turns while keeping client method
/// signatures (`async fn(...) -> Result<T, ...>`) identical.
///
/// Dropping `ReplyHandle<Value>` without calling [`Self::stage`] or
/// [`Self::respond`] automatically settles local callers as
/// [`LocalCallError::Unanswered`] (and remote callers according to wire outcome
/// conservation), never leaving callers hung.
#[must_use = "a ReplyHandle must be answered with .stage(value) / .respond(value) or stored for a later turn; dropping it leaves the caller unanswered"]
pub struct ReplyHandle<Value> {
    inner: CallReply<Value>,
}

impl<Value: Send + 'static> ReplyHandle<Value> {
    /// Stage `value` as an [`Answer`] action published outside a pure actor turn.
    pub fn stage(self, value: Value) -> Answer {
        self.inner.respond(value)
    }

    /// Publish `value` immediately from outside a pure actor fold (for example,
    /// inside an async `Service`, entity pipeline, or worker completion).
    pub fn respond(mut self, value: Value) {
        self.inner.publish_now(value);
    }

    /// Run `compute` outside the pure actor fold under Driver capability custody
    /// and publish its resulting value to the caller (`B2`).
    #[must_use]
    pub fn respond_async<Fut>(self, compute: Fut) -> Answer
    where
        Fut: Future<Output = Value> + Send + 'static,
    {
        Answer::effect(async move {
            let value = compute.await;
            self.respond(value);
        })
    }

    pub(crate) fn into_call_reply(self) -> CallReply<Value> {
        self.inner
    }
}

impl<Value> From<CallReply<Value>> for ReplyHandle<Value> {
    fn from(inner: CallReply<Value>) -> Self {
        Self { inner }
    }
}

impl<Value> fmt::Debug for ReplyHandle<Value> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReplyHandle")
            .finish_non_exhaustive()
    }
}

/// Return contract accepted by `#[bombay::actor]` methods declaring a trailing
/// [`ReplyHandle`] parameter (`B2`).
pub trait IntoMethodAnswer {
    /// Convert a deferred method turn's return value into a staged [`Answer`].
    fn into_method_answer(self) -> Answer;
}

impl IntoMethodAnswer for () {
    fn into_method_answer(self) -> Answer {
        Answer::deferred()
    }
}

impl IntoMethodAnswer for Answer {
    fn into_method_answer(self) -> Answer {
        self
    }
}

impl IntoMethodAnswer for Option<Answer> {
    fn into_method_answer(self) -> Answer {
        self.unwrap_or_else(Answer::deferred)
    }
}

impl IntoMethodAnswer for Vec<Answer> {
    fn into_method_answer(self) -> Answer {
        Answer::batch(self)
    }
}

impl IntoMethodAnswer for InterpreterRequests<Answer> {
    fn into_method_answer(self) -> Answer {
        Answer::batch(self.into_iter().collect())
    }
}

impl<Value> CallReply<Value> {
    /// Answer this call as [`LocalCallError::Unread`]: the actor retired
    /// before reading it.
    ///
    /// The runtime calls this once the actor stopped, outside every
    /// transition. A caller's panicking waker does not unwind it.
    pub fn settle_unread(&mut self) {
        if let Some(reply) = self.reply.take() {
            let publication = catch_unwind(AssertUnwindSafe(|| {
                reply.respond(Err(LocalCallError::Unread)).publish();
            }));
            drop(publication);
        }
    }
}

impl<Value> From<Reply<Result<Value, LocalCallError>>> for CallReply<Value> {
    fn from(reply: Reply<Result<Value, LocalCallError>>) -> Self {
        Self {
            reply: Some(reply),
            keyed_slots: Vec::new(),
        }
    }
}

impl<Value> Drop for CallReply<Value> {
    fn drop(&mut self) {
        if let Some(reply) = self.reply.take() {
            // This drop can run while a failed method unwinds; a caller's
            // panicking waker must not turn that into a double panic.
            let publication = catch_unwind(AssertUnwindSafe(|| reply.decline().publish()));
            drop(publication);
        }
    }
}

impl<Value> fmt::Debug for CallReply<Value> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("CallReply").finish_non_exhaustive()
    }
}

/// One method's value staged for its caller.
///
/// Dropped unpublished, its [`CallReply`] answers the call as unanswered.
struct Responded<Value> {
    reply: CallReply<Value>,
    value: Value,
}

/// A synchronous publication the capability interpreter runs outside the transition.
pub(crate) trait SyncPublish: Send {
    fn publish(self);
}

/// An asynchronous or synchronous publication interpreted outside the transition.
pub(crate) trait Publish: Send {
    fn poll_publish(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()>;
}

struct SyncPublished<Item> {
    item: Option<Item>,
}

impl<Item> Unpin for SyncPublished<Item> {}

impl<Item: SyncPublish> Publish for SyncPublished<Item> {
    fn poll_publish(mut self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<()> {
        if let Some(item) = self.item.take() {
            item.publish();
        }
        Poll::Ready(())
    }
}

struct AsyncPublished<Fut> {
    future: Pin<Box<Fut>>,
}

impl<Fut> Unpin for AsyncPublished<Fut> {}

impl<Fut: Future<Output = ()> + Send> Publish for AsyncPublished<Fut> {
    fn poll_publish(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        self.future.as_mut().poll(context)
    }
}

impl<Value: Send> SyncPublish for Responded<Value> {
    fn publish(self) {
        let Self { mut reply, value } = self;
        if let Some(reply) = reply.reply.take() {
            reply.respond(Ok(value)).publish();
        }
    }
}

enum AnswerKind {
    Deferred,
    Single(Pin<Box<dyn Publish>>),
    Batch(Vec<Answer>),
}

/// One method call's staged answer, published outside the transition.
#[must_use = "emit this answer in the actor's actions to complete the call"]
pub struct Answer {
    staged: AnswerKind,
}

impl Answer {
    /// Zero-allocation deferred turn marker when a [`ReplyHandle`] is retained
    /// for a subsequent turn or downstream actor.
    #[must_use]
    pub const fn deferred() -> Self {
        Self {
            staged: AnswerKind::Deferred,
        }
    }

    /// Stage an asynchronous capability effect interpreted outside the pure
    /// transition under Driver custody (`B2`).
    #[must_use]
    pub fn effect<Fut>(effect: Fut) -> Self
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        Self {
            staged: AnswerKind::Single(Box::pin(AsyncPublished {
                future: Box::pin(effect),
            })),
        }
    }

    /// Combine multiple staged [`Answer`]s into one turn emission.
    #[must_use]
    pub fn batch(mut answers: Vec<Self>) -> Self {
        match answers.len() {
            0 => Self::deferred(),
            1 => answers.pop().unwrap_or_else(Self::deferred),
            _ => Self {
                staged: AnswerKind::Batch(answers),
            },
        }
    }

    // One allocation erases the staged type so a single lane carries every
    // method's answer.
    pub(crate) fn publishing(staged: impl SyncPublish + 'static) -> Self {
        Self {
            staged: AnswerKind::Single(Box::pin(SyncPublished { item: Some(staged) })),
        }
    }

    /// Publish now; only outside every transition.
    async fn publish(self) {
        let mut stack = vec![self];
        while let Some(next) = stack.pop() {
            match next.staged {
                AnswerKind::Deferred => {}
                AnswerKind::Single(mut staged) => {
                    poll_fn(|context| staged.as_mut().poll_publish(context)).await;
                }
                AnswerKind::Batch(mut answers) => {
                    while let Some(answer) = answers.pop() {
                        stack.push(answer);
                    }
                }
            }
        }
    }
}

impl fmt::Debug for Answer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Answer").finish_non_exhaustive()
    }
}

impl OwnedItem for Answer {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

impl InterpreterRequest for Answer {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl<Responder, Spaces, Parent, Bindings, Path, Services>
    InterpretItem<Answer, Responder::Event, Path>
    for ApplicationCapabilities<Responder, Spaces, Parent, Bindings, Services>
where
    Responder: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Self: Send,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "retain the original receiving-loan opaque future; an async function captures unused route tags and would require new lifetime bounds"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <Answer as ActionItem>::Input<'a>,
        received: &'a mut Option<<Answer as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        Answer: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(answer) = input.take() else {
                return;
            };
            answer.publish().await;
            *received = Some(ItemSettlement::Accepted(()));
        }
    }
}

#[cfg(test)]
mod tests {
    use behavior_actors::pool::queue::QueuedReturnReason;

    use super::{LocalCallError, await_pooled};
    use crate::local::reply::correlate;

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
