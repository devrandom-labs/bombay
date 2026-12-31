//! Calls of one method grouped into batches in front of a worker pool.

use core::hash::Hash;
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, OnceLock};

use behavior::{
    ActionItemResult, Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, Delivery,
    EstablishedRecipient, EventIngress, Here, InjectEvent, InterpreterRequests, MessageProtocol,
    Never, NoBirths, NoSends, Protocol, Recipient, RecoverEvent, SendEffects, SourceActions, User,
    UserEvent, delegate_transition,
};
use behavior_actors::pool::FlowId;
use behavior_actors::routing::{
    Batch, BatchLimits, BatchToken, Batcher, BatcherEvent, BatcherMessage, BatcherOutcome,
    BatcherSends,
};
use behavior_actors::{ScheduleAfter, StopOnShutdown, TimerElapsed};
use communication::UserPriority;

use super::actor::{
    LocalCallError, LocalClient, LocalTrySendError, MethodCalls, ProtocolOf, RegisteredActor,
    closed,
};
use super::answer::{Answer, ReplyHandle, SyncPublish};
use super::custody::NodeVitalSigns;
use super::inspect::ActorNodeKind;
use super::pool::{LaunchPool, OverloadPolicy, PoolEntry, PoolRoute, Pooled, StartedPool};
use super::pool_job::{PoolJob, PoolRefusal, PoolTicket, settle_each};
use super::registration::{ActorRegistration, StartRegistration, Started, StartupRefusal};
use super::root::{Outermost, RootHost, start_root_with_host};
use super::routed::CallSubmission;
use super::{Custody, actor_name};
use crate::address::MailAddr;
use crate::interface::exact_endpoint;
use crate::local::mailbox::MailboxCapacity;
use crate::local::reply::Reply;

/// An actor that answers several calls of one method in one turn.
///
/// `#[bombay(batch)]` on a method taking `Batch<Partition, BatchedCall<..>>`
/// implements it. Register the actor with [`Pooled::batch_workers`].
pub trait BatchCalls: MethodCalls + RegisteredActor {
    /// One caller's request, with the handle that answers that caller.
    type Item: Send + 'static;
    /// What the requests of one batch have in common.
    type Partition: Clone + Eq + Hash + Send + 'static;

    /// The partition `item` belongs to.
    fn partition(item: &Self::Item) -> Self::Partition;
}

/// One caller's request inside a batch, with the handle that answers that
/// caller.
///
/// Dropped unanswered, it answers its caller as
/// [`LocalCallError::Unanswered`].
#[must_use = "a batched call must be answered with .reply(value); dropping it leaves its caller unanswered"]
#[derive(Debug)]
pub struct BatchedCall<Request, Output> {
    request: Request,
    reply: ReplyHandle<Output>,
}

impl<Request, Output> BatchedCall<Request, Output> {
    /// Pair `request` with the handle that answers its caller.
    pub const fn new(request: Request, reply: ReplyHandle<Output>) -> Self {
        Self { request, reply }
    }

    /// The caller's request.
    #[must_use]
    pub const fn request(&self) -> &Request {
        &self.request
    }
}

impl<Request, Output: Send + 'static> BatchedCall<Request, Output> {
    /// Answer this caller. A call is answered at most once.
    pub fn reply(self, output: Output) {
        self.reply.respond(output);
    }

    /// Answer the call as [`LocalCallError::Unread`].
    #[doc(hidden)]
    pub fn settle_unread(&mut self) {
        self.reply.settle_unread();
    }

    /// Answer the call as [`LocalCallError::StashFull`].
    #[doc(hidden)]
    pub fn settle_stash_full(&mut self) {
        self.reply.settle_stash_full();
    }
}

/// A [`Pooled`] actor whose workers receive the calls of its batch method in
/// groups, built by [`Pooled::batch_workers`].
///
/// A call whose partition has no batch running starts one at once, or after
/// [`BatchLimits::linger`]. Calls that arrive while it runs form the next
/// batch of that partition, which starts when the running one ended: its turn
/// returned, its worker failed, or the pool refused it. Batches of different
/// partitions run in parallel.
///
/// A call the batcher cannot hold fails with
/// [`LocalCallError::BatchRefused`], which is an overload. The actor's other
/// methods reach the pool one call at a time, behind the batcher.
#[derive(Clone, Debug)]
pub struct BatchPooled<Actor> {
    pool: Pooled<Actor>,
    limits: BatchLimits,
}

impl<Actor> Pooled<Actor> {
    /// Hand workers groups of calls instead of one call at a time; see
    /// [`BatchPooled`].
    #[must_use]
    pub const fn batch_workers(self, limits: BatchLimits) -> BatchPooled<Actor>
    where
        Actor: BatchCalls,
    {
        BatchPooled { pool: self, limits }
    }
}

type PartitionOf<A> = <A as BatchCalls>::Partition;
type EntryOf<A> = BatchEntry<<A as BatchCalls>::Item>;
type BatchRoute<A> = Recipient<MessageProtocol<MailAddr, Batch<PartitionOf<A>, EntryOf<A>>>>;
type OutcomeRoute<A> = Recipient<MessageProtocol<MailAddr, BatcherOutcome<EntryOf<A>>>>;
type Grouping<A> = Batcher<PartitionOf<A>, EntryOf<A>, BatchRoute<A>, OutcomeRoute<A>>;
type GroupingEvent<A> = BatcherEvent<
    PartitionOf<A>,
    EntryOf<A>,
    MessageProtocol<MailAddr, Batch<PartitionOf<A>, EntryOf<A>>>,
    OutcomeRoute<A>,
>;
type BatchingProtocol<Call> = MessageProtocol<MailAddr, BatchingCall<Call>>;
/// The batcher's own mailbox, known once the batcher started.
type OwnMailbox<Call> = Arc<OnceLock<EstablishedRecipient<BatchingProtocol<Call>>>>;

/// Reports a call's refusal, or that the batcher ended while it held the call.
struct HeldRefusal {
    reply: Option<Reply<LocalCallError>>,
}

impl HeldRefusal {
    const fn take(&mut self) -> Option<Reply<LocalCallError>> {
        self.reply.take()
    }
}

impl Drop for HeldRefusal {
    fn drop(&mut self) {
        if let Some(reply) = self.reply.take() {
            // This drop can run while the batcher unwinds; a caller's
            // panicking waker must not turn that into a double panic.
            let publication = catch_unwind(AssertUnwindSafe(|| {
                reply.respond(LocalCallError::Unread).publish();
            }));
            drop(publication);
        }
    }
}

/// One call the batcher holds until its batch starts.
struct BatchEntry<Item> {
    // Declared first, so a dropped entry reports its refusal before the item
    // drops and declines its own reply.
    refusal: HeldRefusal,
    item: Item,
}

/// What the batcher's mailbox receives.
pub(crate) enum BatchingCall<Call> {
    Submit(CallSubmission<Call>),
    /// The batch `token` names has ended.
    Done {
        token: BatchToken,
    },
}

/// Tells the batcher that one batch ended, exactly once, when dropped.
struct BatchRelease<Call: Send + 'static> {
    token: BatchToken,
    batcher: OwnMailbox<Call>,
}

impl<Call: Send + 'static> Drop for BatchRelease<Call> {
    fn drop(&mut self) {
        let Some(batcher) = self.batcher.get() else {
            return;
        };
        // The high lane carries nothing else and holds one entry per
        // partition, and a partition runs one batch at a time: this attempt is
        // refused only by a batcher that retired.
        drop(exact_endpoint(batcher).try_send_at(
            UserPriority::High,
            MailAddr::APPLICATION_ROOT,
            BatchingCall::Done { token: self.token },
        ));
    }
}

/// What accompanies one call, or one batch of calls, through the pool.
pub(crate) enum BatchTicket<Call: Send + 'static> {
    Single(Reply<LocalCallError>),
    Batch(RunningBatch<Call>),
}

pub(crate) struct RunningBatch<Call: Send + 'static> {
    refusals: Vec<Reply<LocalCallError>>,
    release: BatchRelease<Call>,
}

impl<Call: Send + 'static> PoolTicket for BatchTicket<Call> {
    fn refuse(self, refusal: PoolRefusal) {
        match self {
            Self::Single(caller) => caller.refuse(refusal),
            Self::Batch(RunningBatch { refusals, release }) => {
                settle_each(refusals, |caller| caller.refuse(refusal));
                drop(release);
            }
        }
    }
}

/// What the batcher receives: calls and ended batches, and the timers of the
/// batches that wait for more calls.
pub(crate) enum BatchingEvent<Call> {
    Received(User<MailAddr, BatchingCall<Call>>),
    LingerScheduled(ActionItemResult<ScheduleAfter>),
    LingerElapsed(TimerElapsed),
}

impl<Call> UserEvent for BatchingEvent<Call> {
    type Addr = MailAddr;
    type Message = BatchingCall<Call>;

    fn user(from: MailAddr, message: BatchingCall<Call>) -> Self {
        Self::Received(User::new(from, message))
    }

    fn into_user(self) -> Result<User<MailAddr, BatchingCall<Call>>, Self> {
        match self {
            Self::Received(received) => Ok(received),
            event => Err(event),
        }
    }
}

impl<Call> InjectEvent<TimerElapsed, Here> for BatchingEvent<Call> {
    fn inject_at(elapsed: TimerElapsed) -> Self {
        Self::LingerElapsed(elapsed)
    }
}

impl<Call> RecoverEvent<TimerElapsed, Here> for BatchingEvent<Call> {
    fn recover(event: Self) -> Result<TimerElapsed, Self> {
        match event {
            Self::LingerElapsed(elapsed) => Ok(elapsed),
            event => Err(event),
        }
    }
}

impl<Call> EventIngress<ScheduleAfter, ActionItemResult<ScheduleAfter>> for BatchingEvent<Call> {
    fn ingress(settled: ActionItemResult<ScheduleAfter>) -> Self {
        Self::LingerScheduled(settled)
    }
}

/// The batcher in front of a pool: it folds the upstream batcher, hands each
/// batch to the pool, and answers the calls it cannot hold.
struct Batching<A: BatchCalls> {
    grouping: Grouping<A>,
    /// The partition of every batch handed to the pool and not yet ended.
    running: HashMap<BatchToken, A::Partition>,
    pool: PoolRoute<A::Call, BatchTicket<A::Call>>,
    own: OwnMailbox<A::Call>,
}

impl<A> Batching<A>
where
    A: BatchCalls,
    A::Call: From<Batch<A::Partition, A::Item>>,
    A::Item: TryFrom<A::Call, Error = A::Call>,
{
    /// Hand one batch to the pool. The batcher waits for room in the pool's
    /// mailbox, which makes its own callers wait.
    fn run(&mut self, batch: Batch<A::Partition, EntryOf<A>>) -> Answer {
        let Batch {
            partition,
            token,
            items: entries,
            cause,
        } = batch;
        self.running.insert(token, partition.clone());
        let release = BatchRelease {
            token,
            batcher: Arc::clone(&self.own),
        };
        let mut items = Vec::with_capacity(entries.len());
        let mut refusals = Vec::with_capacity(entries.len());
        for BatchEntry { mut refusal, item } in entries {
            refusals.extend(refusal.take());
            items.push(item);
        }
        let call = A::Call::from(Batch {
            partition,
            token,
            items,
            cause,
        });
        let entry = PoolEntry {
            origin: MailAddr::APPLICATION_ROOT,
            priority: <A as MethodCalls>::priority(&call),
            flow: FlowId::SHARED,
        };
        let ticket = BatchTicket::Batch(RunningBatch { refusals, release });
        self.admit(entry, PoolJob::new(call, ticket))
    }

    fn admit(&self, entry: PoolEntry, job: PoolJob<A::Call, BatchTicket<A::Call>>) -> Answer {
        let pool = self.pool.clone();
        Answer::effect(async move {
            // A refused job already reported why to each of its callers.
            let _already_reported = pool.admit(entry, job).await;
        })
    }

    /// Fold one event of the upstream batcher and act on what it decided.
    fn group(&mut self, event: GroupingEvent<A>) -> BehaviorActed<Self> {
        let actions = delegate_transition(&mut self.grouping, event)?;
        Ok(actions.map_sends(|sends| {
            let BatcherSends {
                linger_timers,
                batches,
                outcomes,
                ..
            } = sends;
            let batches = batches
                .into_items()
                .into_iter()
                .map(|batch| self.run(batch.message))
                .collect();
            BatcherSends {
                observations: NoSends,
                linger_timers,
                batches: InterpreterRequests::new(batches),
                outcomes: InterpreterRequests::new(
                    outcomes.into_iter().filter_map(refused_entry).collect(),
                ),
                lifecycle: NoSends,
            }
        }))
    }
}

/// The lanes of the upstream batcher, with its batches and outcomes already
/// turned into what the batcher does about them.
type BatchingSends = BatcherSends<
    NoSends,
    SourceActions<ScheduleAfter>,
    InterpreterRequests<Answer>,
    InterpreterRequests<Answer>,
    NoSends,
>;

impl<A: BatchCalls> BehaviorBase for Batching<A> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<A> Behavior for Batching<A>
where
    A: BatchCalls,
    A::Call: From<Batch<A::Partition, A::Item>>,
    A::Item: TryFrom<A::Call, Error = A::Call>,
{
    type Protocol = BatchingProtocol<A::Call>;
    type Event = BatchingEvent<A::Call>;
    type Sends = BatchingSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let received = match event {
            BatchingEvent::Received(received) => received,
            BatchingEvent::LingerScheduled(settled) => {
                return self.group(BatcherEvent::LingerScheduled(settled));
            }
            BatchingEvent::LingerElapsed(elapsed) => {
                return self.group(BatcherEvent::LingerElapsed(elapsed));
            }
        };
        let message = match received.message {
            BatchingCall::Done { token } => {
                // A batch ends once, so its partition is still here.
                let Some(partition) = self.running.remove(&token) else {
                    return Ok(Actions::cont());
                };
                BatcherMessage::Done { partition, token }
            }
            BatchingCall::Submit(submission) => {
                let CallSubmission {
                    origin,
                    priority,
                    call,
                    refusal,
                } = submission;
                match A::Item::try_from(call) {
                    Ok(item) => BatcherMessage::Add {
                        // The batcher serves every caller, so a partition function
                        // that panics on one call must not end it.
                        partition: match catch_unwind(AssertUnwindSafe(|| A::partition(&item))) {
                            Ok(partition) => partition,
                            Err(_panic) => {
                                return Ok(Actions::send(BatcherSends {
                                    observations: NoSends,
                                    linger_timers: SourceActions::empty(),
                                    batches: InterpreterRequests::new(Vec::new()),
                                    outcomes: InterpreterRequests::one(Answer::publishing(
                                        UnpartitionedItem { item },
                                    )),
                                    lifecycle: NoSends,
                                }));
                            }
                        },
                        item: BatchEntry {
                            refusal: HeldRefusal {
                                reply: Some(refusal),
                            },
                            item,
                        },
                        // Never delivered to: the turn publishes the outcome.
                        reply_to: Recipient::global(MailAddr::APPLICATION_ROOT),
                    },
                    Err(call) => {
                        let entry = PoolEntry {
                            origin,
                            priority,
                            flow: FlowId::SHARED,
                        };
                        let job = PoolJob::new(call, BatchTicket::Single(refusal));
                        return Ok(Actions::send(BatcherSends {
                            observations: NoSends,
                            linger_timers: SourceActions::empty(),
                            batches: InterpreterRequests::one(self.admit(entry, job)),
                            outcomes: InterpreterRequests::new(Vec::new()),
                            lifecycle: NoSends,
                        }));
                    }
                }
            }
        };
        self.group(BatcherEvent::Command(User::new(received.from, message)))
    }
}

/// One call whose partition function panicked: dropped outside the transition,
/// it answers its caller as unanswered.
struct UnpartitionedItem<Item> {
    item: Item,
}

impl<Item: Send> SyncPublish for UnpartitionedItem<Item> {
    fn publish(self) {
        drop(self.item);
    }
}

/// The answer to a call the batcher could not hold.
fn refused_entry<Item: Send + 'static>(
    outcome: Delivery<MessageProtocol<MailAddr, BatcherOutcome<BatchEntry<Item>>>>,
) -> Option<Answer> {
    match outcome.message {
        BatcherOutcome::Accepted => None,
        BatcherOutcome::Rejected { item, reason } => Some(Answer::publishing(RefusedEntry {
            entry: item,
            error: LocalCallError::BatchRefused(reason),
        })),
    }
}

/// One call the batcher could not hold, answered outside the transition.
struct RefusedEntry<Item> {
    entry: BatchEntry<Item>,
    error: LocalCallError,
}

impl<Item: Send> SyncPublish for RefusedEntry<Item> {
    fn publish(self) {
        let Self { mut entry, error } = self;
        if let Some(reply) = entry.refusal.take() {
            reply.respond(error).publish();
        }
    }
}

/// Where the client of a batching pool submits its calls.
pub(crate) struct BatchingRoute<Call> {
    batcher: EstablishedRecipient<BatchingProtocol<Call>>,
    overload: OverloadPolicy,
}

impl<Call> Clone for BatchingRoute<Call> {
    fn clone(&self) -> Self {
        Self {
            batcher: self.batcher.clone(),
            overload: self.overload,
        }
    }
}

impl<Call: Send + 'static> BatchingRoute<Call> {
    /// Admit the call, waiting for room unless the pool sheds on overload.
    pub(crate) async fn submit(
        &self,
        submission: CallSubmission<Call>,
    ) -> Result<(), LocalCallError> {
        match self.overload {
            OverloadPolicy::WaitForMailbox => {
                // Calls never use the high lane, whatever their priority: it is
                // kept free for ended batches.
                exact_endpoint(&self.batcher)
                    .send_at(
                        UserPriority::Normal,
                        submission.origin,
                        BatchingCall::Submit(submission),
                    )
                    .await
                    .map_err(closed)
            }
            OverloadPolicy::Shed => self.try_submit(submission).map_err(LocalTrySendError::shed),
        }
    }

    /// Admit the call only if the batcher has room now, or return it.
    pub(crate) fn try_submit(
        &self,
        submission: CallSubmission<Call>,
    ) -> Result<(), LocalTrySendError<Call>> {
        exact_endpoint(&self.batcher)
            .try_send_at(
                UserPriority::Normal,
                submission.origin,
                BatchingCall::Submit(submission),
            )
            .map_err(|refused| {
                LocalTrySendError::from(refused).map_message(|returned| {
                    submitted_call(returned).expect("a mailbox returns the submission it was given")
                })
            })
    }
}

/// The call of a submission the batcher's mailbox gave back.
fn submitted_call<Call>(returned: BatchingCall<Call>) -> Option<Call> {
    match returned {
        BatchingCall::Submit(submission) => Some(submission.call),
        BatchingCall::Done { .. } => None,
    }
}

impl<A> BatchPooled<A>
where
    A: BatchCalls,
{
    /// The batcher's mailbox: its high lane has room for the end of one batch
    /// of every partition.
    fn mailbox(&self, configured: MailboxCapacity) -> Result<MailboxCapacity, StartupRefusal> {
        let partitions = self.limits.max_partitions;
        MailboxCapacity::new(partitions.get().max(configured.get()))
            .map(MailboxCapacity::prioritized)
            .map_err(|cause| StartupRefusal::BatchPartitions {
                actor: actor_name::<A>(),
                cause,
            })
    }
}

impl<A> ActorRegistration for BatchPooled<A>
where
    A: BatchCalls + LaunchPool<BatchTicket<<A as MethodCalls>::Call>>,
    ProtocolOf<A>: Protocol<Msg = A::Call>,
    A::Call: From<Batch<A::Partition, A::Item>>,
    A::Item: TryFrom<A::Call, Error = A::Call>,
{
    type Actor = A;
}

impl<A> StartRegistration for BatchPooled<A>
where
    A: BatchCalls + LaunchPool<BatchTicket<<A as MethodCalls>::Call>>,
    ProtocolOf<A>: Protocol<Msg = A::Call>,
    A::Call: From<Batch<A::Partition, A::Item>>,
    A::Item: TryFrom<A::Call, Error = A::Call>,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        self.mailbox(MailboxCapacity::default())?;
        self.pool.check_startable()
    }

    async fn start(self, custody: &mut Custody) -> Result<Started<A>, StartupRefusal> {
        let host = RootHost {
            mailbox_capacity: self.mailbox(custody.host().mailbox_capacity)?,
            ..custody.host().clone()
        };
        let Self { pool, limits } = self;
        let overload = pool.overload_policy();
        let StartedPool { route, termination } = A::launch(pool, custody).await?;
        let own: OwnMailbox<A::Call> = Arc::new(OnceLock::new());
        let batching = Batching::<A> {
            // Never delivered to: each turn hands its batches to the pool.
            grouping: Batcher::new(limits, Recipient::global(MailAddr::APPLICATION_ROOT)),
            running: HashMap::new(),
            pool: route,
            own: Arc::clone(&own),
        };
        let root = start_root_with_host::<_, _, Outermost>(
            actor_name::<BatchPooled<A>>(),
            StopOnShutdown::new(batching),
            Arc::clone(&host.spaces),
            |unread| {
                settle_each(unread.drain(..), |received| {
                    if let BatchingCall::Submit(submission) = received.message {
                        let CallSubmission { call, refusal, .. } = submission;
                        PoolJob::new(call, refusal).refuse(PoolRefusal::Unread);
                    }
                });
            },
            &host,
        )
        .await
        .map_err(|refusal| refusal.of(actor_name::<A>()))?;
        // No client exists before this, so no batch ended before it either.
        let batcher = own
            .get_or_init(|| root.endpoint.established_recipient())
            .clone();
        custody.track(
            root.running
                .reported_as(NodeVitalSigns::Plain(ActorNodeKind::Batcher {
                    max_items: limits.max_items.get(),
                    max_partitions: limits.max_partitions.get(),
                })),
        );
        let client = LocalClient::<A>::batched(
            BatchingRoute { batcher, overload },
            custody.host().allocations.clone(),
        );
        Ok(Started {
            client: client.into(),
            termination,
        })
    }
}

#[cfg(test)]
#[path = "../../tests/application_whitebox/batch_pool.rs"]
mod tests;
