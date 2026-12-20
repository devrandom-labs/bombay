//! Supervised snapshot persistence and idle-passivation custodians for hosted
//! aggregates (`B14`).
//!
//! Both custodians run as pure Bombay behaviors under application root custody
//! (zero raw `tokio::spawn`, zero `Box<dyn>` trait erasure, zero `Mutex`),
//! delegating directly to `mnesis_store::state::{SnapshotStore, EveryNEvents}`
//! and `timers::TimerQueue`.

use core::hash::Hash;
use core::marker::PhantomData;
use core::num::{NonZeroU32, NonZeroU64};
use core::time::Duration;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EstablishedRecipient, EventLayer,
    InterpreterRequests, MessageProtocol, Never, NoBirths, User,
};
use behavior_actors::{ScheduleAt, TimerElapsed, TimerGeneration, TimerId};
use mnesis::{Id as MnesisId, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::state::{EveryNEvents, Hydrated, PersistTrigger, SnapshotStore};
use mnesis_store::{Decode, Encode, PersistedEnvelope, Store, StreamKey};
use timers::TimerQueue;

use crate::address::{ApplicationAddresses, MailAddr};
use crate::application::Answer;
use crate::entity::{Entities, EntityDefinition, EntityId};
use crate::interface::ExternalTarget;
use crate::local::endpoint::ActorRef as LocalEndpoint;
use crate::local::reply::{Reply, correlate};

use super::Hosted;
use super::namespace::FamilyPort;

const SNAPSHOT_SCHEMA_V1: NonZeroU32 = NonZeroU32::MIN;
const IDLE_SWEEP_TIMER: TimerId = TimerId(1);

/// Shared `Store<B>` adapter implementing `SnapshotStore<Vec<u8>, Version>` without requiring `B: Clone`.
pub(crate) struct SharedSnapshotBackend<B>(pub(crate) Store<B>);

impl<B> SnapshotStore<Vec<u8>, Version> for SharedSnapshotBackend<B>
where
    B: SnapshotStore<Vec<u8>, Version>,
{
    type Error = B::Error;

    fn hydrate(
        &self,
        id: &impl MnesisId,
        schema_version: NonZeroU32,
    ) -> impl core::future::Future<Output = Result<Hydrated<Vec<u8>, Version>, Self::Error>> + Send
    {
        self.0.raw().hydrate(id, schema_version)
    }

    fn commit(
        &self,
        id: &impl MnesisId,
        schema_version: NonZeroU32,
        position: Version,
        state: &Vec<u8>,
    ) -> impl core::future::Future<Output = Result<(), Self::Error>> + Send {
        self.0.raw().commit(id, schema_version, position, state)
    }
}

/// Shared `Arc<FamilyPort>` codec adapter implementing `Encode<S>` + `Decode<S>` (`OwningCodec<S>`)
/// without requiring `Codec: Clone` (e.g. `mnesis_store::JsonCodec`).
pub(crate) struct SharedFamilyCodec<Backend, Codec, Authority>(
    pub(crate) Arc<FamilyPort<Backend, Codec, Authority>>,
);

impl<S, Backend, Codec, Authority> Encode<S> for SharedFamilyCodec<Backend, Codec, Authority>
where
    Backend: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Codec: Encode<S> + Send + Sync + 'static,
{
    type Error = <Codec as Encode<S>>::Error;

    fn encode(&self, event: &S) -> Result<Bytes, Self::Error> {
        self.0.codec.encode(event)
    }
}

impl<S, Backend, Codec, Authority> Decode<S> for SharedFamilyCodec<Backend, Codec, Authority>
where
    Backend: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Codec: for<'a> Decode<S, Output<'a> = S> + Send + Sync + 'static,
{
    type Output<'a>
        = S
    where
        Self: 'a;
    type Error = <Codec as Decode<S>>::Error;

    fn decode<'a>(
        &'a self,
        envelope: &'a PersistedEnvelope,
    ) -> Result<Self::Output<'a>, Self::Error> {
        self.0.codec.decode(envelope)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct HydratedSnapshot<State> {
    pub(crate) version: Version,
    pub(crate) state: State,
}

pub(crate) enum SnapshotRequest<A: Hosted> {
    Hydrate {
        stream: StreamKey,
        reply: Reply<Option<HydratedSnapshot<A::State>>>,
    },
    Commit {
        stream: StreamKey,
        version: Version,
        state: A::State,
        reply: Reply<()>,
    },
}

pub(crate) struct SnapshotCustodian<A, SS> {
    store: Arc<SS>,
    aggregate: PhantomData<fn() -> A>,
}

impl<A, SS> SnapshotCustodian<A, SS> {
    pub(crate) fn new(store: SS) -> Self {
        Self {
            store: Arc::new(store),
            aggregate: PhantomData,
        }
    }
}

impl<A, SS> BehaviorBase for SnapshotCustodian<A, SS>
where
    A: Hosted,
    SS: SnapshotStore<A::State, Version> + Send + Sync + 'static,
{
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<A, SS> Behavior for SnapshotCustodian<A, SS>
where
    A: Hosted,
    SS: SnapshotStore<A::State, Version> + Send + Sync + 'static,
{
    type Protocol = MessageProtocol<MailAddr, SnapshotRequest<A>>;
    type Event = User<MailAddr, SnapshotRequest<A>>;
    type Sends = InterpreterRequests<Answer>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let store = Arc::clone(&self.store);
        let answer = match event.message {
            SnapshotRequest::Hydrate { stream, reply } => Answer::effect(async move {
                let found = match store.hydrate(&stream, SNAPSHOT_SCHEMA_V1).await {
                    Ok(Hydrated::Found { position, state }) => Some(HydratedSnapshot {
                        version: position,
                        state,
                    }),
                    Ok(Hydrated::Absent | Hydrated::Stale { .. }) | Err(_) => None,
                };
                reply.respond(found).publish();
            }),
            SnapshotRequest::Commit {
                stream,
                version,
                state,
                reply,
            } => Answer::effect(async move {
                let _best_effort = store
                    .commit(&stream, SNAPSHOT_SCHEMA_V1, version, &state)
                    .await;
                reply.respond(()).publish();
            }),
        };
        Ok(Actions::send(InterpreterRequests::one(answer)))
    }
}

/// Cloneable client handle connecting `Mnesis` aggregate actors to their
/// supervised [`SnapshotCustodian`] (`B14`).
pub(crate) struct SnapshotClient<A: Hosted> {
    trigger: EveryNEvents,
    recipient: EstablishedRecipient<MessageProtocol<MailAddr, SnapshotRequest<A>>>,
    allocations: ApplicationAddresses,
}

impl<A: Hosted> Clone for SnapshotClient<A> {
    fn clone(&self) -> Self {
        Self {
            trigger: self.trigger,
            recipient: self.recipient.clone(),
            allocations: self.allocations.clone(),
        }
    }
}

impl<A: Hosted> SnapshotClient<A> {
    pub(crate) const fn new(
        cadence: NonZeroU64,
        recipient: EstablishedRecipient<MessageProtocol<MailAddr, SnapshotRequest<A>>>,
        allocations: ApplicationAddresses,
    ) -> Self {
        Self {
            trigger: EveryNEvents(cadence),
            recipient,
            allocations,
        }
    }

    pub(crate) fn should_persist(
        &self,
        old_version: Option<Version>,
        new_version: Version,
    ) -> bool {
        self.trigger
            .should_persist(old_version, new_version, core::iter::empty::<&str>())
    }

    pub(crate) async fn hydrate(&self, stream: &StreamKey) -> Option<HydratedSnapshot<A::State>> {
        let origin = self.allocations.allocate().ok()?;
        let (reply, awaited) = correlate();
        self.recipient
            .send_from(
                origin,
                SnapshotRequest::Hydrate {
                    stream: stream.clone(),
                    reply,
                },
            )
            .await
            .ok()?;
        awaited.answer::<Never>().await.ok()?
    }

    pub(crate) async fn commit(&self, stream: &StreamKey, version: Version, state: A::State) {
        let Ok(origin) = self.allocations.allocate() else {
            return;
        };
        let (reply, awaited) = correlate();
        if self
            .recipient
            .send_from(
                origin,
                SnapshotRequest::Commit {
                    stream: stream.clone(),
                    version,
                    state,
                    reply,
                },
            )
            .await
            .is_ok()
        {
            let _done = awaited.answer::<Never>().await;
        }
    }
}

pub(crate) enum IdlePassivationMsg<Id> {
    TurnStarted(EntityId<Id>),
    TurnCompleted(EntityId<Id>),
}

/// Supervised idle-passivation actor backed by `timers::TimerQueue` (`B14`).
pub(crate) struct IdlePassivationCustodian<Family: EntityDefinition> {
    entities: Entities<Family>,
    idle_after: Duration,
    active_turns: HashMap<EntityId<Family::Id>, usize>,
    generations: HashMap<EntityId<Family::Id>, u64>,
    next_entity_gen: u64,
    timer_gen: u64,
    queue: TimerQueue<Instant, EntityId<Family::Id>, u64>,
}

impl<Family: EntityDefinition> IdlePassivationCustodian<Family> {
    pub(crate) fn new(entities: Entities<Family>, idle_after: Duration) -> Self {
        Self {
            entities,
            idle_after,
            active_turns: HashMap::new(),
            generations: HashMap::new(),
            next_entity_gen: 1,
            timer_gen: 0,
            queue: TimerQueue::new(),
        }
    }

    fn arm_next_timer(&mut self) -> Option<ScheduleAt> {
        let next = self.queue.next_deadline()?;
        self.timer_gen = self.timer_gen.saturating_add(1);
        Some(ScheduleAt::new(
            IDLE_SWEEP_TIMER,
            TimerGeneration(self.timer_gen),
            next,
        ))
    }
}

impl<Family: EntityDefinition> BehaviorBase for IdlePassivationCustodian<Family> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Family: EntityDefinition> Behavior for IdlePassivationCustodian<Family> {
    type Protocol = MessageProtocol<MailAddr, IdlePassivationMsg<Family::Id>>;
    type Event = EventLayer<TimerElapsed, User<MailAddr, IdlePassivationMsg<Family::Id>>>;
    type Sends = InterpreterRequests<ScheduleAt>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let maybe_schedule = match event {
            EventLayer::Owned(_elapsed) => {
                let now = Instant::now();
                while let Some(expired) = self.queue.pop_due(now) {
                    let active = self.active_turns.get(&expired.key).copied().unwrap_or(0);
                    let current_gen = self.generations.get(&expired.key).copied();
                    if active == 0 && current_gen == Some(expired.value) {
                        self.generations.remove(&expired.key);
                        self.active_turns.remove(&expired.key);
                        let _passivated = self.entities.passivate(expired.key.get());
                    }
                }
                self.arm_next_timer()
            }
            EventLayer::Inner(User { message, .. }) => match message {
                IdlePassivationMsg::TurnStarted(id) => {
                    self.next_entity_gen = self.next_entity_gen.saturating_add(1);
                    self.generations.insert(id.clone(), self.next_entity_gen);
                    let count = self.active_turns.entry(id).or_insert(0);
                    *count = count.saturating_add(1);
                    None
                }
                IdlePassivationMsg::TurnCompleted(id) => {
                    let mut became_idle = false;
                    if let Some(count) = self.active_turns.get_mut(&id) {
                        *count = count.saturating_sub(1);
                        became_idle = *count == 0;
                    }
                    if became_idle {
                        self.active_turns.remove(&id);
                        self.next_entity_gen = self.next_entity_gen.saturating_add(1);
                        let entity_gen = self.next_entity_gen;
                        self.generations.insert(id.clone(), entity_gen);
                        if let Some(deadline) = Instant::now().checked_add(self.idle_after) {
                            let _scheduled = self.queue.schedule(id, deadline, entity_gen);
                        }
                        self.arm_next_timer()
                    } else {
                        None
                    }
                }
            },
        };
        Ok(match maybe_schedule {
            Some(schedule) => Actions::send(InterpreterRequests::one(schedule)),
            None => Actions::cont(),
        })
    }
}

#[derive(Clone)]
pub(crate) struct IdlePassivationClient<Id> {
    endpoint: LocalEndpoint<MessageProtocol<MailAddr, IdlePassivationMsg<Id>>>,
    allocations: ApplicationAddresses,
}

impl<Id: Clone + Eq + Hash + Send + Sync + 'static> IdlePassivationClient<Id> {
    pub(crate) const fn new(
        endpoint: LocalEndpoint<MessageProtocol<MailAddr, IdlePassivationMsg<Id>>>,
        allocations: ApplicationAddresses,
    ) -> Self {
        Self {
            endpoint,
            allocations,
        }
    }

    pub(crate) async fn begin_turn(&self, id: &EntityId<Id>) -> IdleTurnGuard<Id> {
        if let Ok(origin) = self.allocations.allocate() {
            let _sent = self
                .endpoint
                .established_recipient()
                .send_from(origin, IdlePassivationMsg::TurnStarted(id.clone()))
                .await;
        }
        IdleTurnGuard {
            client: self.clone(),
            id: Some(id.clone()),
        }
    }
}

pub(crate) struct IdleTurnGuard<Id: Clone + Eq + Hash + Send + Sync + 'static> {
    client: IdlePassivationClient<Id>,
    id: Option<EntityId<Id>>,
}

impl<Id: Clone + Eq + Hash + Send + Sync + 'static> IdleTurnGuard<Id> {
    pub(crate) async fn finish(mut self) {
        if let Some(id) = self.id.take()
            && let Ok(origin) = self.client.allocations.allocate()
        {
            let _sent = self
                .client
                .endpoint
                .established_recipient()
                .send_from(origin, IdlePassivationMsg::TurnCompleted(id))
                .await;
        }
    }
}

impl<Id: Clone + Eq + Hash + Send + Sync + 'static> Drop for IdleTurnGuard<Id> {
    fn drop(&mut self) {
        if let Some(id) = self.id.take()
            && let Ok(origin) = self.client.allocations.allocate()
        {
            let _sent = self
                .client
                .endpoint
                .try_send_from(origin, IdlePassivationMsg::TurnCompleted(id));
        }
    }
}
