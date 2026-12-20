//! Supervised snapshot persistence and idle-passivation custodians for hosted
//! aggregates (`B14`).
//!
//! Both custodians run as pure Bombay behaviors under application root custody
//! (zero raw `tokio::spawn`, zero `Box<dyn>` trait erasure, zero `Mutex`),
//! delegating directly to `mnesis_store::state::{SnapshotStore, EveryNEvents}`
//! and `timers::TimerQueue`.

use core::marker::PhantomData;
use core::num::{NonZeroU32, NonZeroU64};
use std::sync::Arc;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EstablishedRecipient,
    InterpreterRequests, MessageProtocol, Never, NoBirths, User,
};
use mnesis::{Id as MnesisId, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::state::{EveryNEvents, Hydrated, PersistTrigger, SnapshotStore};
use mnesis_store::{Decode, Encode, PersistedEnvelope, Store, StreamKey};

use crate::address::{ApplicationAddresses, MailAddr};
use crate::application::Answer;
use crate::interface::ExternalTarget;
use crate::local::reply::{Reply, correlate};

use super::Hosted;
use super::namespace::FamilyPort;

const SNAPSHOT_SCHEMA_V1: NonZeroU32 = NonZeroU32::MIN;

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
