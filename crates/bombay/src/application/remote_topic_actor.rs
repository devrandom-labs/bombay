//! One method actor that also folds a topic's publications, supervised by
//! default (`feature = "remote"`).

use core::convert::Infallible;
use core::error::Error;
use core::fmt;
use core::future::ready;
use core::marker::PhantomData;
use core::mem;
use core::num::{NonZeroU32, NonZeroUsize};
use core::time::Duration;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, BirthMode, EventLayer,
    InitializationTurn, InterpreterRequests, Never, NoBirths, Protocol, SendLayer, User,
};
use behavior_actors::StopOnShutdown;
use behavior_actors::proxy::StableProxy;
use behavior_actors::worker::{ImmediateStartup, RestartLimit};
use serde::de::DeserializeOwned;

use super::Custody;
use super::actor::{MethodActor, MethodCalls, ProtocolOf, RegisteredActor};
use super::answer::{ActorAnswer, ActorContinuation, Answer, IntoMethodAnswer};
use super::inspect::ActorNodeKind;
use super::registration::{
    Registration, RegistrationSlot, Standalone, StartEntry, Started, StartupRefusal,
    register_behavior,
};
use super::remote::{Meshed, resolve_topic_actor};
use super::root::{InterpretedHost, LaunchOn, Outermost, RootBehavior, ShutdownLane};
use super::supervision::{
    MemberSource, RestartBudget, Restarts, Supervised, SupervisorCommand, SupervisorOf,
    start_supervised,
};
use crate::address::MailAddr;
use crate::capabilities::interpreters::Runtime;
use crate::local::stream_port::{StreamSubscription, StreamSubscriptionFactory};
use crate::observe;
use crate::ports::identity::ScopedActorId;
use crate::ports::stream::{StreamCommand, StreamEvent, StreamSource};
use crate::ports::topic::{
    PublisherKey, SequenceExhausted, TopicCheckpointAdvance, TopicCheckpointError,
    TopicCheckpointKey, TopicCheckpointPort, TopicCheckpointRevisionState, TopicContract,
    TopicName, TopicPublicationBinding, TopicSequenceProvenance, TopicSubscriberConfig,
    TopicSubscriptionEnd,
};
use crate::remote_adapter::{
    CheckpointCommit, Mesh, MeshIdentity, TopicCheckpointCommitError, TopicDelivery,
    TopicHealingLimits, TopicPullSource, TopicRecv, TopicSubscribeError,
    TopicSubscriberOpenRequest, commit_advance,
};
use crate::termination::Termination;

/// What a [`TopicActor`] tells its actor besides the publications it
/// delivers.
#[must_use]
#[derive(Debug)]
pub enum TopicNotice<CheckpointError: Error + Send + Sync + 'static = Infallible> {
    /// A verified publication the provenance tracker fenced: a stale epoch,
    /// an epoch conflict, or a retired session. Its payload is not delivered.
    RejectedProvenance {
        /// The publication's signed metadata.
        binding: TopicPublicationBinding,
        /// Why it was fenced.
        provenance: TopicSequenceProvenance,
    },
    /// A publisher's stored checkpoint did not load, so its publication was
    /// not delivered.
    CheckpointLoadFailed {
        /// The publisher whose checkpoint did not load.
        publisher: PublisherKey,
        /// The store's exact failure.
        error: TopicCheckpointError<CheckpointError>,
    },
    /// The actor folded the publication `binding` names, but its checkpoint
    /// was not stored: a restarted actor may fold it again. After an
    /// uncertain outcome the next commit for that publisher reloads the
    /// stored checkpoint first.
    CheckpointCommitFailed {
        /// The folded publication's signed metadata.
        binding: TopicPublicationBinding,
        /// The store's exact failure.
        error: TopicCheckpointCommitError<CheckpointError>,
    },
    /// The subscription did not open. Nothing is delivered until the actor
    /// restarts.
    ///
    /// The cause downcasts to the exact refusal,
    /// `TopicSubscribeError<<Identity as MeshIdentity>::Error, CheckpointError>`.
    /// `Identity` is the [`MeshIdentity`] the application's mesh runs on, and
    /// `CheckpointError` is this notice's own: the error of the
    /// [`TopicCheckpointPort`] a replayable actor resumes from, and
    /// [`Infallible`] for an actor built by [`MethodCalls::on_topic`].
    SubscribeFailed(Box<dyn core::error::Error + Send + Sync>),
    /// The subscription ended. Nothing more is delivered until the actor
    /// restarts.
    Ended(TopicSubscriptionEnd),
}

/// What a [`TopicActor`] folds for each `Input`, a
/// [`TopicDelivery`] or a [`TopicNotice`]: a function or closure over the
/// actor returning `()`, an [`Answer`] or an [`ActorAnswer`].
pub trait TopicAction<Actor, Input>: Clone + Send + 'static {
    /// Fold `input` into `actor` and stage what it publishes.
    fn fold(&mut self, actor: &mut Actor, input: Input) -> ActorAnswer<Actor>;
}

impl<Actor, Input, Action, Out> TopicAction<Actor, Input> for Action
where
    Action: FnMut(&mut Actor, Input) -> Out + Clone + Send + 'static,
    Out: IntoMethodAnswer<Actor>,
{
    fn fold(&mut self, actor: &mut Actor, input: Input) -> ActorAnswer<Actor> {
        self(actor, input).into_method_answer()
    }
}

/// The notices a [`TopicActor`] drops until [`TopicActor::on_notice`] names
/// what folds them.
pub type IgnoredNotices<A, Checkpoints = Infallible> =
    fn(&mut A, TopicNotice<<Checkpoints as TopicCheckpointPort>::Error>);

fn ignore_notice<A, CheckpointError>(_actor: &mut A, _notice: TopicNotice<CheckpointError>)
where
    CheckpointError: Error + Send + Sync + 'static,
{
}

/// One method actor the runtime also delivers a topic's verified
/// publications to, built by [`MethodCalls::on_topic`] or
/// [`MethodCalls::on_replayable_topic`].
///
/// Calls and deliveries share the actor's one mailbox turn order. The actor
/// asks for one publication at a time: the next is pulled only once the
/// answer `on_message` returned ran to its end, every
/// [`Answer::then`] step included, so a slow actor never queues more than
/// its subscription's bounded buffer.
///
/// A replayable topic actor stores each publisher's checkpoint after that
/// answer ended, never before: an `on_message` or continuation that panics
/// leaves the checkpoint where it was, and that publication is delivered
/// again. What the actor missed is fetched from its publisher's replay
/// buffer and delivered first, in sequence, within [`TopicHealingLimits`]:
///
/// - **A publisher with a stored checkpoint** is asked, as soon as the
///   subscription opens, for what it published after that checkpoint,
///   whether or not it publishes again. One that does not answer within
///   [`TopicHealingLimits::replay_timeout`], or that restarted into another
///   session since, is not asked again until its next publication arrives.
/// - **A publication that arrives after a gap** waits while the
///   publications before it are fetched.
/// - **A publisher with no stored checkpoint** is first heard of through a
///   publication it sends while the actor is subscribed. When that is not
///   its session's first, the earlier ones are fetched from the first on.
///   So a first delivery that panicked before anything was stored is
///   delivered again once that publisher publishes next, not before.
///
/// Publications the publisher no longer buffers stay missing, and the
/// delivery after them reports the gap. The live copy of a publication the
/// actor was already delivered through a fetch, or that a checkpoint it
/// resumed from covers, is not delivered again while it is among that
/// publisher's 64 most recent sequences.
///
/// Supervised by default: a method, delivery or continuation that panics
/// stops the running actor, and the supervisor restarts it, with a fresh
/// subscription, from a clone of the registered state behind the same
/// [`ActorRef`](crate::ActorRef), allowing [`Self::DEFAULT_RESTART_LIMIT`]
/// restarts before the supervisor stops and
/// [`RunningApp::stopped`](crate::RunningApp::stopped) wakes.
///
/// A graceful shutdown lets the pausing step in flight finish. An
/// [unsupervised](Self::unsupervised) actor then runs the rest of a pausing
/// answer and stores its checkpoint before it stops; non-blocking
/// [`Answer::pipe`] futures still pending at retirement cancel cooperatively
/// without storing that delivery's checkpoint so a replayable topic delivers
/// it again after the next start. A supervised actor is retired by its
/// stopping supervisor: steps after the one in flight are dropped unrun, so
/// nothing is stored for that delivery and a replayable topic delivers it
/// again after the next start.
///
/// A subscription that the application's identity refuses fails
/// [`App::start`](crate::App::start). One that ends later, or does not open
/// after a restart, reaches [`Self::on_notice`] and leaves the actor
/// serving its calls.
pub struct TopicActor<
    A,
    Payload,
    OnMessage,
    Checkpoints: TopicCheckpointPort = Infallible,
    OnNotice = IgnoredNotices<A, Checkpoints>,
> {
    subscribing: Subscribing<A, Payload, OnMessage, Checkpoints, OnNotice>,
    recovery: Option<RestartBudget>,
}

/// The registered state and subscription each member starts from.
struct Subscribing<A, Payload, OnMessage, Checkpoints, OnNotice> {
    state: A,
    topic: TopicName,
    config: TopicSubscriberConfig,
    on_message: OnMessage,
    on_notice: OnNotice,
    checkpoints: Option<Arc<Checkpoints>>,
    healing: TopicHealingLimits,
    payload: PhantomData<fn() -> Payload>,
}

impl<A: Clone, Payload, OnMessage: Clone, Checkpoints, OnNotice: Clone> Clone
    for Subscribing<A, Payload, OnMessage, Checkpoints, OnNotice>
{
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
            topic: self.topic.clone(),
            config: self.config.clone(),
            on_message: self.on_message.clone(),
            on_notice: self.on_notice.clone(),
            checkpoints: self.checkpoints.clone(),
            healing: self.healing,
            payload: PhantomData,
        }
    }
}

impl<A, Payload, OnMessage, Checkpoints: TopicCheckpointPort, OnNotice> fmt::Debug
    for TopicActor<A, Payload, OnMessage, Checkpoints, OnNotice>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TopicActor")
            .field("topic", &self.subscribing.topic)
            .field("recovery", &self.recovery)
            .finish_non_exhaustive()
    }
}

impl<A, Payload, OnMessage, Checkpoints: TopicCheckpointPort>
    TopicActor<A, Payload, OnMessage, Checkpoints>
{
    pub(crate) fn new(
        state: A,
        topic: TopicName,
        config: TopicSubscriberConfig,
        checkpoints: Option<Arc<Checkpoints>>,
        on_message: OnMessage,
    ) -> Self {
        Self {
            subscribing: Subscribing {
                state,
                topic,
                config,
                on_message,
                on_notice: ignore_notice,
                checkpoints,
                healing: TopicHealingLimits::standard(),
                payload: PhantomData,
            },
            recovery: Some(RestartBudget::DEFAULT),
        }
    }
}

impl<A, Payload, OnMessage, Checkpoints: TopicCheckpointPort, OnNotice>
    TopicActor<A, Payload, OnMessage, Checkpoints, OnNotice>
{
    /// Restarts allowed before the supervisor gives up: identical to
    /// [`Supervised::DEFAULT_RESTART_LIMIT`].
    pub const DEFAULT_RESTART_LIMIT: RestartLimit = Supervised::<A>::DEFAULT_RESTART_LIMIT;

    /// Fold every [`TopicNotice`] into the actor with `on_notice`, between
    /// its calls and deliveries. Without it, notices are dropped.
    #[must_use]
    pub fn on_notice<Notice, Out>(
        self,
        on_notice: Notice,
    ) -> TopicActor<A, Payload, OnMessage, Checkpoints, Notice>
    where
        Notice: FnMut(&mut A, TopicNotice<Checkpoints::Error>) -> Out + Clone + Send + 'static,
        Out: IntoMethodAnswer<A>,
    {
        let Subscribing {
            state,
            topic,
            config,
            on_message,
            on_notice: _replaced,
            checkpoints,
            healing,
            payload,
        } = self.subscribing;
        TopicActor {
            subscribing: Subscribing {
                state,
                topic,
                config,
                on_message,
                on_notice,
                checkpoints,
                healing,
                payload,
            },
            recovery: self.recovery,
        }
    }

    /// Bound how a publisher's missed publications are fetched before the
    /// one that revealed them is delivered; [`TopicHealingLimits::standard`]
    /// by default.
    #[must_use]
    pub const fn healing(mut self, limits: TopicHealingLimits) -> Self {
        self.subscribing.healing = limits;
        self
    }

    /// Restart the actor and its subscription using
    /// [`Self::DEFAULT_RESTART_LIMIT`], the default.
    #[must_use]
    pub const fn supervise(mut self) -> Self {
        self.recovery = Some(RestartBudget::DEFAULT);
        self
    }

    /// Allow at most `maximum` restarts within any `window`.
    #[must_use]
    pub const fn restart_limit(mut self, maximum: u32, window: Duration) -> Self {
        self.recovery = Some(RestartBudget { maximum, window });
        self
    }

    /// Never restart the actor: a method, delivery or continuation that
    /// panics stops it and ends its subscription.
    #[must_use]
    pub const fn unsupervised(mut self) -> Self {
        self.recovery = None;
        self
    }
}

/// Whether the stream is owed the credit that pulls its next publication.
enum Credit {
    /// The pulled publication's answer has not ended.
    Spent,
    /// That answer ended; the next transition grants one credit.
    Due,
}

/// Where a replayable topic actor stores each publisher's place.
struct Checkpointing<Checkpoints> {
    store: Arc<Checkpoints>,
    subscriber: ScopedActorId,
    /// The stored revision last seen for each publisher. A publisher missing
    /// here is reloaded before its next commit.
    revisions: BTreeMap<PublisherKey, TopicCheckpointRevisionState>,
    max_publishers: NonZeroUsize,
}

impl<Checkpoints> Checkpointing<Checkpoints> {
    fn remember(&mut self, publisher: PublisherKey, revision: TopicCheckpointRevisionState) {
        if !self.revisions.contains_key(&publisher)
            && self.revisions.len() >= self.max_publishers.get()
        {
            self.revisions.clear();
        }
        self.revisions.insert(publisher, revision);
    }
}

type TopicPull<Payload, Id, Checkpoints> =
    <TopicPullSource<Payload, Id, Checkpoints> as StreamSource>::Item;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PullTurn {
    None,
    Resumed,
}

/// The method-actor behavior of a [`TopicActor`]: each call runs its
/// method, and each pulled publication runs `on_message`.
pub(crate) struct TopicMethodActor<
    A,
    Payload,
    Id: MeshIdentity,
    OnMessage,
    Checkpoints: TopicCheckpointPort,
    OnNotice,
> {
    state: A,
    on_message: OnMessage,
    on_notice: OnNotice,
    /// The subscription the stream opens while the actor initializes.
    ///
    /// Boxed: a worker travels by value through its supervisor's events and
    /// through every slot of its proxy's mailbox blocks, and the source is
    /// most of its size.
    opening: Option<Box<TopicPullSource<Payload, Id, Checkpoints>>>,
    checkpointing: Option<Checkpointing<Checkpoints>>,
    credit: Credit,
    pull_turn: PullTurn,
    pull_continuations: usize,
    after_pull: VecDeque<ActorAnswer<Self>>,
}

impl<A, Payload, Id: MeshIdentity, OnMessage, Checkpoints: TopicCheckpointPort, OnNotice>
    BehaviorBase for TopicMethodActor<A, Payload, Id, OnMessage, Checkpoints, OnNotice>
{
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

/// Speaks [`MethodActor`]'s own protocol, so the actor's client reaches it.
impl<A, Payload, Id, OnMessage, Checkpoints, OnNotice> Behavior
    for TopicMethodActor<A, Payload, Id, OnMessage, Checkpoints, OnNotice>
where
    A: MethodCalls,
    Payload: DeserializeOwned + Send + 'static,
    Id: MeshIdentity,
    OnMessage: TopicAction<A, TopicDelivery<Payload>>,
    Checkpoints: TopicCheckpointPort,
    OnNotice: TopicAction<A, TopicNotice<Checkpoints::Error>>,
{
    type Protocol = MethodActor<A>;
    type Event = EventLayer<
        StreamEvent<(), TopicPull<Payload, Id, Checkpoints>>,
        EventLayer<ActorContinuation<Self>, User<MailAddr, A::Call>>,
    >;
    type Sends = SendLayer<
        InterpreterRequests<StreamCommand<(), TopicPullSource<Payload, Id, Checkpoints>>>,
        InterpreterRequests<ActorAnswer<Self>>,
    >;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(match self.opening.take() {
            Some(source) => Actions::cont().with_send(StreamCommand::Open {
                id: (),
                source: *source,
                initial_credit: NonZeroU32::MIN,
            }),
            None => Actions::cont(),
        })
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let answer = match event {
            EventLayer::Owned(StreamEvent::Item { item, .. }) => self.pulled(item),
            // The source ends by its own item and never reports a live tail.
            EventLayer::Owned(StreamEvent::ReachedLiveTail { .. } | StreamEvent::Ended { .. }) => {
                ActorAnswer::deferred()
            }
            EventLayer::Inner(EventLayer::Owned(continuation)) => {
                self.pull_turn = PullTurn::None;
                let answer = continuation.apply(self);
                match mem::replace(&mut self.pull_turn, PullTurn::None) {
                    PullTurn::Resumed => self.advance_pull_stage(answer),
                    PullTurn::None => answer,
                }
            }
            EventLayer::Inner(EventLayer::Inner(call)) => {
                self.state.answer(call.message).within(Self::state)
            }
        };
        let actions = Actions::cont().with_send(answer);
        Ok(match mem::replace(&mut self.credit, Credit::Spent) {
            Credit::Due => actions.with_send(StreamCommand::GrantCredit {
                id: (),
                items: NonZeroU32::MIN,
            }),
            Credit::Spent => actions,
        })
    }
}

impl<A, Payload, Id, OnMessage, Checkpoints, OnNotice>
    TopicMethodActor<A, Payload, Id, OnMessage, Checkpoints, OnNotice>
where
    A: MethodCalls,
    Payload: DeserializeOwned + Send + 'static,
    Id: MeshIdentity,
    OnMessage: TopicAction<A, TopicDelivery<Payload>>,
    Checkpoints: TopicCheckpointPort,
    OnNotice: TopicAction<A, TopicNotice<Checkpoints::Error>>,
{
    const fn state(actor: &mut Self) -> &mut A {
        &mut actor.state
    }

    fn mark_pull_resumed(&mut self) {
        debug_assert!(
            self.pull_continuations > 0,
            "topic pull continuation resumed with zero pending pull continuations"
        );
        self.pull_continuations = self.pull_continuations.saturating_sub(1);
        self.pull_turn = PullTurn::Resumed;
    }

    fn advance_pull_stage(&mut self, mut answer: ActorAnswer<Self>) -> ActorAnswer<Self> {
        loop {
            let spawned = answer.spawned_continuations();
            self.pull_continuations = self.pull_continuations.saturating_add(spawned);
            if self.pull_continuations > 0 {
                return answer;
            }
            let Some(next_stage) = self.after_pull.pop_front() else {
                return answer;
            };
            answer = answer.and(next_stage);
        }
    }

    fn pulled(&mut self, item: TopicPull<Payload, Id, Checkpoints>) -> ActorAnswer<Self> {
        debug_assert_eq!(
            self.pull_continuations, 0,
            "topic actor received a new stream item before prior pull continuations settled"
        );
        debug_assert!(
            self.after_pull.is_empty(),
            "topic actor received a new stream item with unrun pull stages"
        );
        let answer = match item {
            Ok(TopicRecv::Delivered(delivery)) => {
                let commit = delivery
                    .provenance()
                    .advances_high_water()
                    .then(|| self.commit_after(delivery.binding()))
                    .flatten();
                if let Some(commit) = commit {
                    self.after_pull.push_back(commit);
                }
                self.after_pull.push_back(Self::next_pull());
                self.deliver(delivery)
            }
            Ok(TopicRecv::RejectedProvenance {
                binding,
                provenance,
            }) => {
                self.after_pull.push_back(Self::next_pull());
                self.notify(TopicNotice::RejectedProvenance {
                    binding,
                    provenance,
                })
            }
            Ok(TopicRecv::CheckpointLoadFailed { publisher, error }) => {
                self.after_pull.push_back(Self::next_pull());
                self.notify(TopicNotice::CheckpointLoadFailed { publisher, error })
            }
            Ok(TopicRecv::Ended(ended)) => self.notify(TopicNotice::Ended(ended)),
            Err(refused) => self.notify(TopicNotice::SubscribeFailed(Box::new(refused))),
        };
        self.advance_pull_stage(answer)
    }

    /// The last step of one pull's answer: only its fold asks for the next
    /// publication.
    fn next_pull() -> ActorAnswer<Self> {
        Answer::then(ready(()), |actor: &mut Self, ()| {
            actor.mark_pull_resumed();
            actor.credit = Credit::Due;
        })
    }

    fn notify(&mut self, notice: TopicNotice<Checkpoints::Error>) -> ActorAnswer<Self> {
        self.on_notice
            .fold(&mut self.state, notice)
            .within_pull(Self::state, Self::mark_pull_resumed)
    }

    fn deliver(&mut self, delivery: TopicDelivery<Payload>) -> ActorAnswer<Self> {
        self.on_message
            .fold(&mut self.state, delivery)
            .within_pull(Self::state, Self::mark_pull_resumed)
    }

    /// The step that stores `binding`'s checkpoint. Staged after the
    /// delivery's own answer, it runs once every step of that answer ended.
    fn commit_after(&self, binding: &TopicPublicationBinding) -> Option<ActorAnswer<Self>> {
        let checkpointing = self.checkpointing.as_ref()?;
        let publisher = binding.publisher.key();
        let advance = TopicCheckpointAdvance::new(
            TopicCheckpointKey {
                deployment: binding.deployment.clone(),
                tenant: binding.tenant.clone(),
                subscriber: checkpointing.subscriber.clone(),
                topic: binding.topic.clone(),
                publisher: publisher.clone(),
            },
            binding.epoch,
            binding.publisher.runtime.clone(),
            binding.sequence,
        );
        let binding = binding.clone();
        Some(match advance {
            Ok(advance) => {
                let store = Arc::clone(&checkpointing.store);
                let known = checkpointing.revisions.get(&publisher).copied();
                Answer::then(
                    async move { commit_advance(&*store, known, advance).await },
                    move |actor: &mut Self, commit| {
                        actor.mark_pull_resumed();
                        actor.committed(binding, commit)
                    },
                )
            }
            Err(SequenceExhausted) => Answer::then(ready(()), move |actor: &mut Self, ()| {
                actor.mark_pull_resumed();
                actor.notify(TopicNotice::CheckpointCommitFailed {
                    binding,
                    error: TopicCheckpointCommitError::SequenceExhausted,
                })
            }),
        })
    }

    fn committed(
        &mut self,
        binding: TopicPublicationBinding,
        commit: CheckpointCommit<Checkpoints::Error>,
    ) -> ActorAnswer<Self> {
        let CheckpointCommit { outcome, revision } = commit;
        if let (Some(checkpointing), Some(revision)) = (self.checkpointing.as_mut(), revision) {
            checkpointing.remember(binding.publisher.key(), revision);
        }
        match outcome {
            Ok(_stored) => ActorAnswer::deferred(),
            Err(error) => self.notify(TopicNotice::CheckpointCommitFailed {
                binding,
                error: TopicCheckpointCommitError::Store(error),
            }),
        }
    }
}

/// One member of a [`TopicActor`]: the subscribed actor under shutdown.
pub(crate) type TopicMember<A, Payload, Id, OnMessage, Checkpoints, OnNotice> =
    StopOnShutdown<TopicMethodActor<A, Payload, Id, OnMessage, Checkpoints, OnNotice>>;

/// The host a [`TopicActor`]'s member and supervisor launch on: the
/// application's namespaces beside the stream that pulls its subscription.
type TopicHost<Payload, Id, Checkpoints> =
    InterpretedHost<StreamSubscriptionFactory<(), TopicPullSource<Payload, Id, Checkpoints>>>;

/// A [`TopicActor`] bound to the running mesh it subscribes on.
pub(crate) struct Subscribed<A, Payload, Id: MeshIdentity, OnMessage, Checkpoints, OnNotice> {
    subscribing: Subscribing<A, Payload, OnMessage, Checkpoints, OnNotice>,
    mesh: Arc<Mesh<Id>>,
    subscriber: ScopedActorId,
}

impl<A: Clone, Payload, Id: MeshIdentity, OnMessage: Clone, Checkpoints, OnNotice: Clone> Clone
    for Subscribed<A, Payload, Id, OnMessage, Checkpoints, OnNotice>
{
    fn clone(&self) -> Self {
        Self {
            subscribing: self.subscribing.clone(),
            mesh: Arc::clone(&self.mesh),
            subscriber: self.subscriber.clone(),
        }
    }
}

impl<A, Payload, Id, OnMessage, Checkpoints, OnNotice>
    Subscribed<A, Payload, Id, OnMessage, Checkpoints, OnNotice>
where
    Id: MeshIdentity,
    Checkpoints: TopicCheckpointPort,
{
    const fn contract(&self) -> TopicContract {
        match self.subscribing.checkpoints {
            Some(_) => TopicContract::ReplayableHistory,
            None => TopicContract::Ephemeral,
        }
    }

    /// The subscription one member opens. The member's stream owns it, so it
    /// ends with the member rather than with a termination published here.
    fn request(&self) -> TopicSubscriberOpenRequest {
        let (_never_published, owner_termination) = observe::pair::<Termination<MailAddr>>();
        TopicSubscriberOpenRequest {
            topic: self.subscribing.topic.clone(),
            config: self.subscribing.config.clone(),
            actor: self.subscriber.clone(),
            owner_termination,
        }
    }

    fn into_member(self) -> TopicMember<A, Payload, Id, OnMessage, Checkpoints, OnNotice> {
        let request = self.request();
        let Self {
            subscribing,
            mesh,
            subscriber,
        } = self;
        let max_publishers = subscribing.config.provenance().max_tracked_publishers;
        let checkpointing = subscribing.checkpoints.as_ref().map(|store| Checkpointing {
            store: Arc::clone(store),
            subscriber,
            revisions: BTreeMap::new(),
            max_publishers,
        });
        StopOnShutdown::new(TopicMethodActor {
            state: subscribing.state,
            on_message: subscribing.on_message,
            on_notice: subscribing.on_notice,
            opening: Some(Box::new(TopicPullSource::new(
                mesh,
                request,
                subscribing.checkpoints,
                subscribing.healing,
            ))),
            checkpointing,
            credit: Credit::Spent,
            pull_turn: PullTurn::None,
            pull_continuations: 0,
            after_pull: VecDeque::new(),
        })
    }
}

impl<A, Payload, Id, OnMessage, Checkpoints, OnNotice> MemberSource
    for Subscribed<A, Payload, Id, OnMessage, Checkpoints, OnNotice>
where
    A: MethodCalls + Clone,
    Payload: DeserializeOwned + Send + 'static,
    Id: MeshIdentity,
    OnMessage: TopicAction<A, TopicDelivery<Payload>>,
    Checkpoints: TopicCheckpointPort,
    OnNotice: TopicAction<A, TopicNotice<Checkpoints::Error>>,
    TopicMember<A, Payload, Id, OnMessage, Checkpoints, OnNotice>: RootBehavior,
{
    type Member = TopicMember<A, Payload, Id, OnMessage, Checkpoints, OnNotice>;

    fn member(&self) -> Self::Member {
        self.clone().into_member()
    }
}

impl<A, Payload, OnMessage, Checkpoints, OnNotice> RegistrationSlot
    for TopicActor<A, Payload, OnMessage, Checkpoints, OnNotice>
where
    A: RegisteredActor,
    Payload: 'static,
    OnMessage: Send + 'static,
    Checkpoints: TopicCheckpointPort,
    OnNotice: Send + 'static,
{
    type Key = A;
    type Started = Started<A>;
    type Start = Standalone;
}

/// [`Registration`] kind of a [`TopicActor`].
pub enum TopicActorRegistration {}

impl<A, Payload, OnMessage, Checkpoints, OnNotice, Store, Identity>
    Registration<Store, Identity, TopicActorRegistration>
    for TopicActor<A, Payload, OnMessage, Checkpoints, OnNotice>
where
    Checkpoints: TopicCheckpointPort,
    Identity: Meshed,
    Self: StartEntry<Identity> + RegistrationSlot<Start = Standalone>,
{
    type Entry = Self;

    fn entry(self, _store: &Store) -> Self {
        self
    }
}

impl<A, Payload, OnMessage, Checkpoints, OnNotice, Identity> StartEntry<Identity>
    for TopicActor<A, Payload, OnMessage, Checkpoints, OnNotice>
where
    A: MethodCalls + RegisteredActor + Clone,
    Payload: DeserializeOwned + Send + 'static,
    OnMessage: TopicAction<A, TopicDelivery<Payload>>,
    Checkpoints: TopicCheckpointPort,
    OnNotice: TopicAction<A, TopicNotice<Checkpoints::Error>>,
    Identity: Meshed,
    ProtocolOf<A>: Protocol<Msg = A::Call>,
    TopicMember<A, Payload, Identity::Id, OnMessage, Checkpoints, OnNotice>: RootBehavior
        + Behavior<Protocol = ProtocolOf<A>>
        + LaunchOn<TopicHost<Payload, Identity::Id, Checkpoints>>
        + ShutdownLane<Outermost>,
    StableProxy<
        TopicMember<A, Payload, Identity::Id, OnMessage, Checkpoints, OnNotice>,
        ImmediateStartup,
    >: Behavior<
            Protocol = ProtocolOf<A>,
            Event: Send,
            Sends: Send,
            Error: Send,
            Ph: Send,
            Birth: BirthMode<Child: Send>,
        >,
    SupervisorOf<
        TopicMember<A, Payload, Identity::Id, OnMessage, Checkpoints, OnNotice>,
        Subscribed<A, Payload, Identity::Id, OnMessage, Checkpoints, OnNotice>,
    >: LaunchOn<TopicHost<Payload, Identity::Id, Checkpoints>> + ShutdownLane<Outermost>,
    <SupervisorOf<
        TopicMember<A, Payload, Identity::Id, OnMessage, Checkpoints, OnNotice>,
        Subscribed<A, Payload, Identity::Id, OnMessage, Checkpoints, OnNotice>,
    > as Behavior>::Protocol: Protocol<Addr = MailAddr, Msg = SupervisorCommand<A>>,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        Ok(())
    }

    async fn start(
        self,
        custody: &mut Custody,
        identity: &Identity::Running,
    ) -> Result<Started<A>, StartupRefusal> {
        let Self {
            subscribing,
            recovery,
        } = self;
        let mesh = Arc::clone(Identity::mesh(identity));
        let topic = subscribing.topic.clone();
        let refuse = |error: TopicSubscribeError<
            <Identity::Id as MeshIdentity>::Error,
            Checkpoints::Error,
        >| StartupRefusal::TopicSubscriber {
            topic: topic.clone(),
            error: Box::new(error),
        };
        let subscribed = Subscribed {
            subscriber: resolve_topic_actor::<A, _>(
                &mesh,
                subscribing.config.actor_name().cloned(),
            )
            .map_err(|cause| refuse(TopicSubscribeError::InvalidActorName(cause)))?,
            subscribing,
            mesh,
        };
        // A subscription the identity refuses fails the start; the member
        // checks again when it opens it.
        let _route = subscribed
            .mesh
            .validate_subscriber_open(&subscribed.request(), subscribed.contract())
            .map_err(refuse)?;
        let host: Arc<TopicHost<Payload, Identity::Id, Checkpoints>> = Arc::new((
            Arc::clone(&custody.host().spaces),
            Runtime::with_interpreter(StreamSubscription::factory()),
        ));
        match recovery {
            Some(budget) => {
                let restarts = Restarts {
                    budget,
                    kind: ActorNodeKind::TopicSubscriber {
                        topic: topic.to_string(),
                        max_restarts: budget.maximum,
                        window: budget.window,
                    },
                };
                start_supervised::<A, _, _>(subscribed, restarts, host, custody).await
            }
            None => {
                register_behavior::<A, _, _>(
                    subscribed.into_member(),
                    Box::new(|unread: &mut Vec<User<MailAddr, A::Call>>| {
                        for unread in unread.iter_mut() {
                            <A as MethodCalls>::settle_unread(&mut unread.message);
                        }
                    }),
                    host,
                    custody,
                )
                .await
            }
        }
    }
}
