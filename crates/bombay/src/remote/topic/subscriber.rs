//! Authorized, actor-scoped Zenoh topic subscriber with single-queue bounded
//! overflow handling, provenance tracking, and optional durable checkpoints
//! (`TOPIC-01..05`).

use core::convert::Infallible;
use core::error::Error;
use core::fmt;
use core::future::{Future, IntoFuture as _, ready};
use core::marker::PhantomData;
use core::num::{NonZeroU64, NonZeroUsize};
use core::time::Duration;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use serde::de::DeserializeOwned;
use tokio::sync::{Notify, Semaphore, oneshot};
use tokio::time::MissedTickBehavior;
use zenoh::pubsub::Subscriber;
use zenoh::sample::{Sample, SampleKind};

use super::super::ingress::{Charged, IngressError, try_charge};
use super::super::mesh::{Mesh, MeshCloseError, MeshIdentity};
use super::{
    TopicRegistrationError, bounded_deadline, build_topic_authority_request, join_topic_entry,
};
use crate::address::MailAddr;
use crate::domain::wire::json;
use crate::domain::wire::topic as wire_topic;
use crate::observe::Observation;
use crate::ports::identity::{ProofEvidence, VerificationContext, VerificationInput};
use crate::ports::topic::{
    AuthorizationRefusal, BoundedTopicIngress, PublisherKey, RecycledIngressItem, ScopedActorId,
    SequenceExhausted, SubscriberOverflowNotice, SubscriberOverflowPolicy, TopicCheckpoint,
    TopicCheckpointAdvance, TopicCheckpointError, TopicCheckpointExpectation, TopicCheckpointKey,
    TopicCheckpointPort, TopicCheckpointRevisionState, TopicCheckpointScope, TopicContract,
    TopicIngressPush, TopicIngressState, TopicName, TopicOperation, TopicProvenanceTracker,
    TopicPublicationBinding, TopicSequenceProvenance, TopicSubscriberConfig, TopicSubscriptionEnd,
};
use crate::termination::Termination;

/// Compile-time marker selecting [`TopicContract::Ephemeral`] (no durable
/// checkpoint port) on [`TopicSubscriber`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct NoCheckpoint;

/// One verified, deserialized topic delivery with explicit provenance and
/// optional subscriber-side overflow notice (`TOPIC-03`, `TOPIC-04`).
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TopicDelivery<Payload> {
    binding: TopicPublicationBinding,
    provenance: TopicSequenceProvenance,
    overflow: Option<SubscriberOverflowNotice>,
    payload: Payload,
}

impl<Payload> TopicDelivery<Payload> {
    /// Borrow the verified signed publication metadata.
    #[must_use]
    pub const fn binding(&self) -> &TopicPublicationBinding {
        &self.binding
    }

    /// Borrow the publisher sequence/epoch provenance classification.
    #[must_use]
    pub const fn provenance(&self) -> &TopicSequenceProvenance {
        &self.provenance
    }

    /// Read any subscriber-side overflow accumulated before this delivery.
    #[must_use]
    pub const fn overflow(&self) -> Option<SubscriberOverflowNotice> {
        self.overflow
    }

    /// Borrow the decoded application payload.
    #[must_use]
    pub const fn payload(&self) -> &Payload {
        &self.payload
    }

    /// Consume this delivery and extract its decoded application payload.
    #[must_use]
    pub fn into_payload(self) -> Payload {
        self.payload
    }
}

/// Outcome of receiving one event from [`TopicSubscriber::recv`].
#[must_use]
#[derive(Debug)]
pub enum TopicRecv<Payload, CheckpointError: Error + Send + Sync + 'static = Infallible> {
    /// Verified topic publication with provenance and optional overflow notice.
    Delivered(TopicDelivery<Payload>),
    /// Verified publication rejected by provenance fencing (`StaleEpoch`,
    /// `EpochConflict`, or `StaleSession`); payload is never delivered.
    RejectedProvenance {
        binding: TopicPublicationBinding,
        provenance: TopicSequenceProvenance,
    },
    /// Durable checkpoint lazy load failed closed (Law 2: never falls back to `Initial`).
    CheckpointLoadFailed {
        publisher: PublisherKey,
        error: TopicCheckpointError<CheckpointError>,
    },
    /// Subscription terminated with its exact terminal reason.
    Ended(TopicSubscriptionEnd),
}

/// Why opening a [`TopicSubscriber`] did not complete.
#[must_use]
#[derive(Debug, thiserror::Error)]
pub enum TopicSubscribeError<
    ProviderError: Error + 'static,
    CheckpointError: Error + Send + Sync + 'static = Infallible,
> {
    /// Local subscribe authority refused the open request.
    #[error("topic subscribe authority refused: {0:?}")]
    Revoked(AuthorizationRefusal),
    /// Owning actor already retired.
    #[error("owning actor retired")]
    OwnerRetired,
    /// Mesh is closing or closed.
    #[error("mesh is closed")]
    MeshClosed,
    /// Identity provider assurance changed since startup.
    #[error("identity provider assurance changed")]
    Assurance,
    /// Topic key failed single-segment concrete key construction.
    #[error("topic route key was refused")]
    InvalidKey(#[source] wire_topic::TopicKeyError),
    /// Resolved actor name failed identity-name validation.
    #[error("topic subscriber actor name is invalid: {0:?}")]
    InvalidActorName(crate::ports::identity::IdentityNameError),
    /// Initial durable checkpoint seeding failed before subscribing.
    #[error("initial topic checkpoint load failed")]
    CheckpointLoad(#[source] TopicCheckpointError<CheckpointError>),
    /// Transport refused to declare the Zenoh subscriber.
    #[error("transport refused topic subscriber declaration")]
    Declaration(#[source] Box<dyn Error + Send + Sync>),
    /// Identity provider reported an error while preparing the subscription.
    #[error("identity provider error while subscribing")]
    Provider(#[source] ProviderError),
}

/// Why committing a durable checkpoint for a received [`TopicDelivery`] failed.
#[must_use]
#[derive(Debug, thiserror::Error)]
pub enum TopicCheckpointCommitError<CheckpointError: Error + Send + Sync + 'static> {
    /// Delivery metadata did not match this subscriber's `(deployment, tenant, topic, ReplayableHistory)`.
    #[error("delivery does not belong to this replayable topic subscriber")]
    WrongSubscriber,
    /// Rejected provenance (`StaleEpoch`, `EpochConflict`, `StaleSession`) cannot advance checkpoints.
    #[error("rejected provenance cannot commit a topic checkpoint")]
    RejectedProvenance,
    /// Non-advancing provenance (`Duplicate`, `OutOfOrder`, `StaleOrDuplicate`) does not mutate checkpoints.
    #[error("non-advancing provenance cannot commit a topic checkpoint")]
    NonAdvancingProvenance,
    /// Delivery sequence `u64::MAX` is exhausted and cannot be checkpointed.
    #[error("topic checkpoint sequence exhausted")]
    SequenceExhausted,
    /// Underlying [`TopicCheckpointPort`] returned a typed store failure (including `Uncertain`).
    #[error("topic checkpoint store operation failed")]
    Store(#[source] TopicCheckpointError<CheckpointError>),
}

struct TopicIngressShared {
    ingress: Mutex<BoundedTopicIngress<Charged<Sample>>>,
    capacity: NonZeroUsize,
    policy: SubscriberOverflowPolicy,
    permits: Arc<Semaphore>,
    data_notify: Notify,
    terminal_notify: Notify,
}

impl TopicIngressShared {
    fn new(capacity: NonZeroUsize, policy: SubscriberOverflowPolicy) -> Self {
        // `capacity` permits for queued samples plus `1` for `&mut self` `recv()` in-flight verification.
        let total_permits = capacity.get().saturating_add(1).min(Semaphore::MAX_PERMITS);
        Self {
            ingress: Mutex::new(BoundedTopicIngress::new(capacity, policy)),
            capacity,
            policy,
            permits: Arc::new(Semaphore::new(total_permits)),
            data_notify: Notify::new(),
            terminal_notify: Notify::new(),
        }
    }

    fn latch_terminal(&self, terminal: TopicIngressState) -> TopicSubscriptionEnd {
        let (final_state, drained) = {
            let mut ingress = self.ingress.lock();
            let drained = ingress.terminate(terminal);
            (ingress.state(), drained)
        };
        // Drop drained `Charged<Sample>` values strictly outside the mutex.
        drop(drained);
        self.terminal_notify.notify_one();
        self.data_notify.notify_one();
        ingress_state_to_end(final_state).unwrap_or(TopicSubscriptionEnd::Closed)
    }

    fn current_terminal(&self) -> Option<TopicSubscriptionEnd> {
        let state = {
            let ingress = self.ingress.lock();
            ingress.state()
        };
        ingress_state_to_end(state)
    }

    fn admit_sample(&self, sample: Sample) {
        let mut dropped_sample = None;
        let mut evicted_sample = None;
        let mut drained_items = Vec::new();
        let mut wake_data = false;
        let mut wake_terminal = false;
        {
            let mut ingress = self.ingress.lock();
            if ingress.state() != TopicIngressState::Active {
                dropped_sample = Some(sample);
            } else if ingress.len() < self.capacity.get() {
                match try_charge(&self.permits, sample) {
                    Ok(charged) => match ingress.push(charged) {
                        TopicIngressPush::Admitted => {
                            wake_data = true;
                        }
                        TopicIngressPush::EvictedOldest { evicted, .. } => {
                            drained_items.push(evicted);
                            wake_data = true;
                        }
                        TopicIngressPush::DroppedNewest { .. }
                        | TopicIngressPush::RejectedTerminal(_) => {}
                        TopicIngressPush::TrippedOverflow { drained, .. } => {
                            drained_items = drained;
                            wake_terminal = true;
                            wake_data = true;
                        }
                    },
                    Err(IngressError::Capacity { original, .. }) => {
                        dropped_sample = Some(original);
                        if let TopicIngressPush::TrippedOverflow { drained, .. } =
                            ingress.record_overflow::<Sample>()
                        {
                            drained_items = drained;
                            wake_terminal = true;
                            wake_data = true;
                        }
                    }
                    Err(IngressError::Queue { .. }) => {}
                }
            } else if self.policy == SubscriberOverflowPolicy::DropOldest {
                match ingress.evict_oldest_and_replace(|oldest| RecycledIngressItem {
                    admitted: Charged {
                        original: sample,
                        permit: oldest.permit,
                    },
                    evicted: oldest.original,
                }) {
                    TopicIngressPush::EvictedOldest { evicted, .. } => {
                        evicted_sample = Some(evicted);
                        wake_data = true;
                    }
                    TopicIngressPush::TrippedOverflow { drained, .. } => {
                        drained_items = drained;
                        wake_terminal = true;
                        wake_data = true;
                    }
                    TopicIngressPush::Admitted
                    | TopicIngressPush::DroppedNewest { .. }
                    | TopicIngressPush::RejectedTerminal(_) => {}
                }
            } else {
                dropped_sample = Some(sample);
                if let TopicIngressPush::TrippedOverflow { drained, .. } =
                    ingress.record_overflow::<Sample>()
                {
                    drained_items = drained;
                    wake_terminal = true;
                    wake_data = true;
                }
            }
        }
        // Dispose rejected/evicted/drained samples strictly outside the mutex.
        drop(dropped_sample);
        drop(evicted_sample);
        drop(drained_items);
        if wake_terminal {
            self.terminal_notify.notify_one();
        }
        if wake_data {
            self.data_notify.notify_one();
        }
    }
}

const fn ingress_state_to_end(state: TopicIngressState) -> Option<TopicSubscriptionEnd> {
    match state {
        TopicIngressState::Active => None,
        TopicIngressState::Closed => Some(TopicSubscriptionEnd::Closed),
        TopicIngressState::OwnerRetired => Some(TopicSubscriptionEnd::OwnerRetired),
        TopicIngressState::Revoked(refusal) => Some(TopicSubscriptionEnd::Revoked(refusal)),
        TopicIngressState::Overflowed { dropped } => {
            Some(TopicSubscriptionEnd::Overflowed { dropped })
        }
    }
}

/// Live, permission-gated, actor-scoped Zenoh topic subscriber (`TOPIC-01..05`).
///
/// `Checkpoints = NoCheckpoint` represents an [`TopicContract::Ephemeral`]
/// subscription; `Checkpoints: TopicCheckpointPort` represents a
/// [`TopicContract::ReplayableHistory`] subscription exposing
/// [`Self::commit_checkpoint`].
pub struct TopicSubscriber<Payload, Id: MeshIdentity, Checkpoints = NoCheckpoint> {
    mesh: Arc<Mesh<Id>>,
    registration_id: Option<u64>,
    topic: TopicName,
    contract: TopicContract,
    schema_version: NonZeroU64,
    actor: ScopedActorId,
    owner_termination: Observation<Termination<MailAddr>>,
    shared: Arc<TopicIngressShared>,
    tracker: TopicProvenanceTracker,
    checkpoints: Option<Arc<Checkpoints>>,
    _payload: PhantomData<fn() -> Payload>,
}

impl<Payload, Id: MeshIdentity, Checkpoints> fmt::Debug
    for TopicSubscriber<Payload, Id, Checkpoints>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TopicSubscriber")
            .field("topic", &self.topic)
            .field("contract", &self.contract)
            .field("actor", &self.actor)
            .finish_non_exhaustive()
    }
}

impl<Payload, Id: MeshIdentity, Checkpoints> TopicSubscriber<Payload, Id, Checkpoints> {
    /// Borrow the topic name this subscriber consumes.
    #[must_use]
    pub fn topic(&self) -> &TopicName {
        &self.topic
    }

    /// Read the declared [`TopicContract`].
    #[must_use]
    pub const fn contract(&self) -> TopicContract {
        self.contract
    }

    /// Read the expected payload schema version.
    #[must_use]
    pub const fn schema_version(&self) -> NonZeroU64 {
        self.schema_version
    }

    /// Borrow the owning actor's scoped identity.
    #[must_use]
    pub const fn actor(&self) -> &ScopedActorId {
        &self.actor
    }

    /// Re-verify live local subscribe authority immediately; revocation latches
    /// `Revoked` and wakes the watchdog to undeclare the Zenoh subscriber.
    ///
    /// # Errors
    /// Returns the exact [`TopicSubscriptionEnd`] if already ended or newly revoked.
    pub fn recheck_authority(
        &mut self,
    ) -> impl Future<Output = Result<(), TopicSubscriptionEnd>> + Send + '_ {
        ready(self.recheck_authority_now())
    }

    fn recheck_authority_now(&self) -> Result<(), TopicSubscriptionEnd> {
        if self.owner_termination.try_get().is_some() {
            return Err(self.shared.latch_terminal(TopicIngressState::OwnerRetired));
        }
        if let Some(ended) = self.shared.current_terminal() {
            return Err(ended);
        }
        if self.mesh.is_topics_closed() {
            return Err(self.shared.latch_terminal(TopicIngressState::Closed));
        }
        if !self.mesh.assurance_matches() {
            return Err(self
                .shared
                .latch_terminal(TopicIngressState::Revoked(AuthorizationRefusal::Assurance)));
        }
        let request = build_topic_authority_request(
            &self.mesh,
            &self.topic,
            self.contract,
            TopicOperation::Subscribe,
            &self.actor,
        );
        if let Err(refusal) = self.mesh.identity_ref().authorize_topic(&request) {
            return Err(self
                .shared
                .latch_terminal(TopicIngressState::Revoked(refusal)));
        }
        Ok(())
    }

    /// Deterministically stop the watchdog and `undeclare()` the underlying
    /// Zenoh subscriber, conserving any teardown failure.
    ///
    /// Idempotent with `Mesh::close()`.
    ///
    /// # Errors
    /// Returns [`MeshCloseError`] if undeclaration or watchdog join failed.
    pub async fn close(mut self) -> Result<(), MeshCloseError> {
        let _ended = self.shared.latch_terminal(TopicIngressState::Closed);
        if let Some(id) = self.registration_id.take()
            && let Some(entry) = self.mesh.take_topic_task(id)
        {
            return join_topic_entry(entry).await;
        }
        Ok(())
    }

    fn checkpoint_key_for(&self, publisher: PublisherKey) -> TopicCheckpointKey {
        let identity = self.mesh.identity_ref();
        TopicCheckpointKey {
            deployment: identity.deployment().clone(),
            tenant: identity.tenant().clone(),
            subscriber: self.actor.clone(),
            topic: self.topic.clone(),
            publisher,
        }
    }

    async fn pop_next_charged(&mut self) -> Result<Charged<Sample>, TopicSubscriptionEnd> {
        let owner_retired = self.owner_termination.clone().into_future();
        tokio::pin!(owner_retired);
        loop {
            if self.owner_termination.try_get().is_some() {
                return Err(self.shared.latch_terminal(TopicIngressState::OwnerRetired));
            }
            let notified = self.shared.data_notify.notified();
            tokio::pin!(notified);
            // Register waiter BEFORE inspecting the ingress ring so a wake fired
            // between unlock and await can never be lost.
            notified.as_mut().enable();
            {
                let mut ingress = self.shared.ingress.lock();
                if let Some(ended) = ingress_state_to_end(ingress.state()) {
                    return Err(ended);
                }
                if let Some(charged) = ingress.pop() {
                    return Ok(charged);
                }
            }
            tokio::select! {
                () = &mut notified => {}
                _retired = &mut owner_retired => {
                    return Err(self.shared.latch_terminal(TopicIngressState::OwnerRetired));
                }
            }
        }
    }

    async fn verify_and_decode_sample(
        &self,
        sample: &Sample,
    ) -> Option<wire_topic::DecodedTopicPublication> {
        let attachment = sample.attachment()?;
        let limits = self.mesh.limits_ref();
        if sample.payload().len() > limits.input_bytes.get()
            || attachment.len() > limits.proof_bytes.get()
        {
            return None;
        }
        let protected = sample.payload().to_bytes();
        let proof = attachment.to_bytes();
        if json::check(&protected, &proof, limits).is_err() {
            return None;
        }
        let decoded = wire_topic::decode_topic_publication(&protected).ok()?;
        let identity = self.mesh.identity_ref();
        if &decoded.binding.deployment != identity.deployment()
            || &decoded.binding.tenant != identity.tenant()
            || decoded.binding.topic != self.topic
            || decoded.binding.contract != self.contract
            || decoded.binding.schema_version != self.schema_version
        {
            return None;
        }
        let claims = identity
            .verify(VerificationInput {
                protected: &protected,
                proof: &proof,
                context: VerificationContext::InboundTopicPublication {
                    deployment: identity.deployment(),
                    tenant: identity.tenant(),
                    topic: &self.topic,
                },
            })
            .await
            .ok()?;
        if !matches!(
            &claims.proof,
            ProofEvidence::TopicPublication(claimed) if claimed == &decoded.binding
        ) {
            return None;
        }
        let now = identity.authority_time();
        let effective_expiry = decoded.binding.expires_at.0.min(claims.expires_at.0);
        if now.0 >= effective_expiry {
            return None;
        }
        if identity
            .authorize_inbound_publication(&claims, &decoded.binding)
            .is_err()
        {
            return None;
        }
        Some(decoded)
    }

    async fn recv_with_loader<CheckpointError, Loader, LoadFut>(
        &mut self,
        mut load_checkpoint: Loader,
    ) -> TopicRecv<Payload, CheckpointError>
    where
        Payload: DeserializeOwned,
        CheckpointError: Error + Send + Sync + 'static,
        Loader: FnMut(TopicCheckpointKey) -> LoadFut,
        LoadFut:
            Future<Output = Result<Option<TopicCheckpoint>, TopicCheckpointError<CheckpointError>>>,
    {
        loop {
            let charged = match self.pop_next_charged().await {
                Ok(charged) => charged,
                Err(ended) => return TopicRecv::Ended(ended),
            };
            if let Err(ended) = self.recheck_authority().await {
                drop(charged);
                return TopicRecv::Ended(ended);
            }
            let Some(decoded) = self.verify_and_decode_sample(&charged.original).await else {
                drop(charged);
                continue;
            };
            // Re-check live authority, retirement, assurance, and terminal
            // ingress state after async verification before mutating provenance
            // or delivering (TOCTOU fence).
            if let Err(ended) = self.recheck_authority_now() {
                drop(charged);
                return TopicRecv::Ended(ended);
            }
            let publisher_key = decoded.binding.publisher.key();
            if self.contract == TopicContract::ReplayableHistory
                && !self.tracker.contains_publisher(&publisher_key)
            {
                let cp_key = self.checkpoint_key_for(publisher_key.clone());
                let loaded = load_checkpoint(cp_key.clone()).await;
                if let Err(ended) = self.recheck_authority_now() {
                    drop(charged);
                    return TopicRecv::Ended(ended);
                }
                match loaded {
                    Ok(Some(checkpoint)) => {
                        if checkpoint.key != cp_key
                            || self
                                .tracker
                                .seed_checkpoint(
                                    publisher_key.clone(),
                                    checkpoint.epoch,
                                    checkpoint.publisher_runtime,
                                    checkpoint.last_sequence,
                                    TopicCheckpointRevisionState::Known(checkpoint.revision),
                                )
                                .is_err()
                        {
                            drop(charged);
                            return TopicRecv::CheckpointLoadFailed {
                                publisher: publisher_key,
                                error: TopicCheckpointError::Regression,
                            };
                        }
                    }
                    Ok(None) => {}
                    Err(error) => {
                        drop(charged);
                        return TopicRecv::CheckpointLoadFailed {
                            publisher: publisher_key,
                            error,
                        };
                    }
                }
            }
            // Deserialize payload BEFORE mutating provenance so undecodable
            // frames never advance sequence watermarks and mask real gaps.
            let Ok(payload) = Payload::deserialize(&decoded.payload) else {
                drop(charged);
                continue;
            };
            let Ok(provenance) = self.tracker.observe(
                &decoded.binding.publisher,
                decoded.binding.epoch,
                decoded.binding.sequence,
            ) else {
                drop(charged);
                continue;
            };
            if provenance.is_rejected() {
                drop(charged);
                return TopicRecv::RejectedProvenance {
                    binding: decoded.binding,
                    provenance,
                };
            }
            let overflow = {
                let mut ingress = self.shared.ingress.lock();
                ingress.take_overflow_notice()
            };
            drop(charged);
            return TopicRecv::Delivered(TopicDelivery {
                binding: decoded.binding,
                provenance,
                overflow,
                payload,
            });
        }
    }
}

impl<Payload: DeserializeOwned, Id: MeshIdentity> TopicSubscriber<Payload, Id, NoCheckpoint> {
    /// Receive the next verified publication, rejected provenance notice, or
    /// terminal subscription end (`TOPIC-01..04`).
    pub async fn recv(&mut self) -> TopicRecv<Payload> {
        self.recv_with_loader(|_key| ready(Ok(None))).await
    }
}

impl<Payload: DeserializeOwned, Id: MeshIdentity, C: TopicCheckpointPort>
    TopicSubscriber<Payload, Id, C>
{
    /// Receive the next verified publication, rejected provenance notice,
    /// fail-closed checkpoint load error, or terminal subscription end
    /// (`TOPIC-01..05`).
    pub async fn recv(&mut self) -> TopicRecv<Payload, C::Error> {
        let checkpoints = self.checkpoints.clone();
        self.recv_with_loader(move |key| {
            let checkpoints = checkpoints.clone();
            async move {
                match checkpoints {
                    Some(store) => store.load(&key).await,
                    None => Ok(None),
                }
            }
        })
        .await
    }
}

impl<Payload, Id: MeshIdentity, C: TopicCheckpointPort> TopicSubscriber<Payload, Id, C> {
    /// Atomically advance the durable checkpoint for `delivery` using cached
    /// CAS revisions, idempotent post-`Uncertain` reload reconciliation, and
    /// `Conflict` cache refresh (`TOPIC-05`).
    ///
    /// # Errors
    /// Returns [`TopicCheckpointCommitError`] if `delivery` belongs to another
    /// subscriber, carries rejected/non-advancing provenance, or the port
    /// returns `Conflict`, `Regression`, `CapacityExhausted`, `Unavailable`,
    /// or `Uncertain`.
    pub async fn commit_checkpoint(
        &mut self,
        delivery: &TopicDelivery<Payload>,
    ) -> Result<TopicCheckpoint, TopicCheckpointCommitError<C::Error>> {
        let identity = self.mesh.identity_ref();
        let binding = delivery.binding();
        if &binding.deployment != identity.deployment()
            || &binding.tenant != identity.tenant()
            || binding.topic != self.topic
            || binding.contract != TopicContract::ReplayableHistory
            || self.contract != TopicContract::ReplayableHistory
        {
            return Err(TopicCheckpointCommitError::WrongSubscriber);
        }
        if delivery.provenance().is_rejected() {
            return Err(TopicCheckpointCommitError::RejectedProvenance);
        }
        if !delivery.provenance().advances_high_water() {
            return Err(TopicCheckpointCommitError::NonAdvancingProvenance);
        }
        let Some(store) = self.checkpoints.as_ref().map(Arc::clone) else {
            return Err(TopicCheckpointCommitError::WrongSubscriber);
        };
        let publisher_key = binding.publisher.key();
        let cp_key = self.checkpoint_key_for(publisher_key.clone());
        let advance = TopicCheckpointAdvance::new(
            cp_key.clone(),
            binding.epoch,
            binding.publisher.runtime.clone(),
            binding.sequence,
        )
        .map_err(|SequenceExhausted| TopicCheckpointCommitError::SequenceExhausted)?;

        let expected = match self.tracker.checkpoint_revision(&publisher_key) {
            Some(TopicCheckpointRevisionState::Initial) => TopicCheckpointExpectation::Initial,
            Some(TopicCheckpointRevisionState::Known(revision)) => {
                TopicCheckpointExpectation::Revision(revision)
            }
            None | Some(TopicCheckpointRevisionState::UncertainReloadRequired) => {
                if let Some(loaded) = store
                    .load(&cp_key)
                    .await
                    .map_err(TopicCheckpointCommitError::Store)?
                {
                    if loaded.key != cp_key {
                        return Err(TopicCheckpointCommitError::Store(
                            TopicCheckpointError::Regression,
                        ));
                    }
                    self.tracker.set_checkpoint_revision(
                        &publisher_key,
                        TopicCheckpointRevisionState::Known(loaded.revision),
                    );
                    if loaded.epoch == binding.epoch
                        && loaded.publisher_runtime == binding.publisher.runtime
                        && loaded.last_sequence == binding.sequence
                    {
                        return Ok(loaded);
                    }
                    TopicCheckpointExpectation::Revision(loaded.revision)
                } else {
                    self.tracker.set_checkpoint_revision(
                        &publisher_key,
                        TopicCheckpointRevisionState::Initial,
                    );
                    TopicCheckpointExpectation::Initial
                }
            }
        };

        match store.commit(expected, advance).await {
            Ok(committed) => {
                self.tracker.set_checkpoint_revision(
                    &publisher_key,
                    TopicCheckpointRevisionState::Known(committed.revision),
                );
                Ok(committed)
            }
            Err(TopicCheckpointError::Conflict { expected, stored }) => {
                let next_state = stored.map_or(
                    TopicCheckpointRevisionState::Initial,
                    TopicCheckpointRevisionState::Known,
                );
                self.tracker
                    .set_checkpoint_revision(&publisher_key, next_state);
                Err(TopicCheckpointCommitError::Store(
                    TopicCheckpointError::Conflict { expected, stored },
                ))
            }
            Err(TopicCheckpointError::Uncertain(cause)) => {
                self.tracker.set_checkpoint_revision(
                    &publisher_key,
                    TopicCheckpointRevisionState::UncertainReloadRequired,
                );
                Err(TopicCheckpointCommitError::Store(
                    TopicCheckpointError::Uncertain(cause),
                ))
            }
            Err(other) => Err(TopicCheckpointCommitError::Store(other)),
        }
    }
}

impl<Payload, Id: MeshIdentity, Checkpoints> Drop for TopicSubscriber<Payload, Id, Checkpoints> {
    fn drop(&mut self) {
        let _ended = self.shared.latch_terminal(TopicIngressState::Closed);
        if let Some(id) = self.registration_id.take() {
            self.mesh.retire_topic_task_nonblocking(id);
        }
    }
}

struct SubscriberWatchdogContext {
    topic: TopicName,
    contract: TopicContract,
    actor: ScopedActorId,
    owner_termination: Observation<Termination<MailAddr>>,
    shared: Arc<TopicIngressShared>,
    recheck_interval: Option<Duration>,
}

fn evaluate_watchdog_tick<Id: MeshIdentity>(
    mesh: &Weak<Mesh<Id>>,
    context: &SubscriberWatchdogContext,
) -> Option<TopicIngressState> {
    let Some(mesh) = mesh.upgrade() else {
        return Some(TopicIngressState::Closed);
    };
    if !mesh.assurance_matches() {
        return Some(TopicIngressState::Revoked(AuthorizationRefusal::Assurance));
    }
    let request = build_topic_authority_request(
        &mesh,
        &context.topic,
        context.contract,
        TopicOperation::Subscribe,
        &context.actor,
    );
    mesh.identity_ref()
        .authorize_topic(&request)
        .err()
        .map(TopicIngressState::Revoked)
}

async fn next_recheck_tick(ticker: &mut Option<tokio::time::Interval>) {
    match ticker {
        Some(interval) => {
            let _tick = interval.tick().await;
        }
        None => core::future::pending::<()>().await,
    }
}

async fn run_subscriber_watchdog<Id: MeshIdentity>(
    mesh: Weak<Mesh<Id>>,
    subscriber: Subscriber<()>,
    context: SubscriberWatchdogContext,
    mut stop: oneshot::Receiver<()>,
) -> Result<(), MeshCloseError> {
    let owner_retired = context.owner_termination.clone().into_future();
    tokio::pin!(owner_retired);
    let mut ticker = context.recheck_interval.map(|duration| {
        let mut interval = tokio::time::interval_at(bounded_deadline(duration), duration);
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        interval
    });
    let terminal_reason = loop {
        if context.owner_termination.try_get().is_some() {
            break TopicIngressState::OwnerRetired;
        }
        let terminal_wait = context.shared.terminal_notify.notified();
        tokio::pin!(terminal_wait);
        terminal_wait.as_mut().enable();
        let current_state = {
            let ingress = context.shared.ingress.lock();
            ingress.state()
        };
        if current_state != TopicIngressState::Active {
            break current_state;
        }
        tokio::select! {
            _stopped = &mut stop => break TopicIngressState::Closed,
            _retired = &mut owner_retired => break TopicIngressState::OwnerRetired,
            () = &mut terminal_wait => {}
            () = next_recheck_tick(&mut ticker) => {
                if let Some(reason) = evaluate_watchdog_tick(&mesh, &context) {
                    break reason;
                }
            }
        }
    };
    let _ended = context.shared.latch_terminal(terminal_reason);
    subscriber
        .undeclare()
        .await
        .map_err(MeshCloseError::Withdraw)
}

pub(crate) struct TopicSubscriberOpenRequest {
    pub(crate) topic: TopicName,
    pub(crate) config: TopicSubscriberConfig,
    pub(crate) actor: ScopedActorId,
    pub(crate) owner_termination: Observation<Termination<MailAddr>>,
}

impl<Id: MeshIdentity> Mesh<Id> {
    /// Open one authorized, actor-scoped [`TopicContract::Ephemeral`] subscriber.
    pub(crate) async fn open_ephemeral_topic_subscriber<Payload>(
        self: &Arc<Self>,
        request: TopicSubscriberOpenRequest,
    ) -> Result<TopicSubscriber<Payload, Id, NoCheckpoint>, TopicSubscribeError<Id::Error>> {
        self.open_topic_subscriber_inner(request, TopicContract::Ephemeral, None, Vec::new())
            .await
    }

    /// Open one authorized, actor-scoped [`TopicContract::ReplayableHistory`]
    /// subscriber seeded from `checkpoints` before Zenoh declaration.
    pub(crate) async fn open_replayable_topic_subscriber<Payload, C: TopicCheckpointPort>(
        self: &Arc<Self>,
        request: TopicSubscriberOpenRequest,
        checkpoints: Arc<C>,
    ) -> Result<TopicSubscriber<Payload, Id, C>, TopicSubscribeError<Id::Error, C::Error>> {
        let _route_key =
            self.validate_subscriber_open(&request, TopicContract::ReplayableHistory)?;
        let identity = self.identity_ref();
        let scope = TopicCheckpointScope {
            deployment: identity.deployment(),
            tenant: identity.tenant(),
            subscriber: &request.actor,
            topic: &request.topic,
        };
        let initial_checkpoints = checkpoints
            .load_topic(scope, request.config.provenance().max_tracked_publishers)
            .await
            .map_err(TopicSubscribeError::CheckpointLoad)?;

        self.open_topic_subscriber_inner(
            request,
            TopicContract::ReplayableHistory,
            Some(checkpoints),
            initial_checkpoints,
        )
        .await
    }

    async fn open_topic_subscriber_inner<Payload, Checkpoints, CheckpointError>(
        self: &Arc<Self>,
        request: TopicSubscriberOpenRequest,
        contract: TopicContract,
        checkpoints: Option<Arc<Checkpoints>>,
        initial_checkpoints: Vec<TopicCheckpoint>,
    ) -> Result<
        TopicSubscriber<Payload, Id, Checkpoints>,
        TopicSubscribeError<Id::Error, CheckpointError>,
    >
    where
        CheckpointError: Error + Send + Sync + 'static,
    {
        let route_key = self.validate_subscriber_open(&request, contract)?;
        let identity = self.identity_ref();
        let scope = TopicCheckpointScope {
            deployment: identity.deployment(),
            tenant: identity.tenant(),
            subscriber: &request.actor,
            topic: &request.topic,
        };
        let tracker = seed_initial_tracker(&request.config, scope, initial_checkpoints)?;
        let shared = Arc::new(TopicIngressShared::new(
            request.config.capacity(),
            request.config.overflow_policy(),
        ));
        let subscriber = self
            .declare_topic_subscriber(route_key, Arc::clone(&shared))
            .await?;

        let (stop, stopped) = oneshot::channel();
        let watchdog_context = SubscriberWatchdogContext {
            topic: request.topic.clone(),
            contract,
            actor: request.actor.clone(),
            owner_termination: request.owner_termination.clone(),
            shared: Arc::clone(&shared),
            recheck_interval: request.config.authority_recheck_interval(),
        };
        let task = tokio::spawn(run_subscriber_watchdog(
            Arc::downgrade(self),
            subscriber,
            watchdog_context,
            stopped,
        ));
        let registration_id = match self.register_topic_task(&request.owner_termination, stop, task)
        {
            Ok(id) => id,
            Err((reason, entry)) => {
                let _ended = shared.latch_terminal(match reason {
                    TopicRegistrationError::MeshClosed => TopicIngressState::Closed,
                    TopicRegistrationError::OwnerRetired => TopicIngressState::OwnerRetired,
                });
                drop(join_topic_entry(entry).await);
                return Err(match reason {
                    TopicRegistrationError::MeshClosed => TopicSubscribeError::MeshClosed,
                    TopicRegistrationError::OwnerRetired => TopicSubscribeError::OwnerRetired,
                });
            }
        };
        Ok(TopicSubscriber {
            mesh: Arc::clone(self),
            registration_id: Some(registration_id),
            topic: request.topic,
            contract,
            schema_version: request.config.schema_version(),
            actor: request.actor,
            owner_termination: request.owner_termination,
            shared,
            tracker,
            checkpoints,
            _payload: PhantomData,
        })
    }

    fn validate_subscriber_open<CheckpointError: Error + Send + Sync + 'static>(
        &self,
        request: &TopicSubscriberOpenRequest,
        contract: TopicContract,
    ) -> Result<super::super::key::QueryKey, TopicSubscribeError<Id::Error, CheckpointError>> {
        if request.owner_termination.try_get().is_some() {
            return Err(TopicSubscribeError::OwnerRetired);
        }
        if self.is_topics_closed() {
            return Err(TopicSubscribeError::MeshClosed);
        }
        if !self.assurance_matches() {
            return Err(TopicSubscribeError::Assurance);
        }
        let identity = self.identity_ref();
        let route_key =
            wire_topic::topic_key(identity.deployment(), identity.tenant(), &request.topic)
                .map_err(TopicSubscribeError::InvalidKey)?;
        let auth_request = build_topic_authority_request(
            self,
            &request.topic,
            contract,
            TopicOperation::Subscribe,
            &request.actor,
        );
        identity
            .authorize_topic(&auth_request)
            .map_err(TopicSubscribeError::Revoked)?;
        Ok(route_key)
    }

    async fn declare_topic_subscriber<CheckpointError: Error + Send + Sync + 'static>(
        &self,
        route_key: super::super::key::QueryKey,
        shared: Arc<TopicIngressShared>,
    ) -> Result<Subscriber<()>, TopicSubscribeError<Id::Error, CheckpointError>> {
        let expected_route_key: Arc<str> = Arc::from(route_key.as_str());
        let limits = *self.limits_ref();
        self.session_ref()
            .native()
            .declare_subscriber(String::from(route_key))
            .callback(move |sample| {
                admit_filtered_sample(&shared, sample, expected_route_key.as_ref(), &limits);
            })
            .await
            .map_err(TopicSubscribeError::Declaration)
    }
}

fn sample_header_admissible(
    sample: &Sample,
    expected_route_key: &str,
    limits: &json::Limits,
) -> bool {
    if sample.kind() != SampleKind::Put {
        return false;
    }
    // Reject mismatched/wildcard key expressions before inspecting payload or charging permits.
    if sample.key_expr().as_str() != expected_route_key {
        return false;
    }
    let Some(attachment) = sample.attachment() else {
        return false;
    };
    sample.payload().len() <= limits.input_bytes.get()
        && attachment.len() <= limits.proof_bytes.get()
}

fn admit_filtered_sample(
    shared: &TopicIngressShared,
    sample: Sample,
    expected_route_key: &str,
    limits: &json::Limits,
) {
    if !sample_header_admissible(&sample, expected_route_key, limits) {
        return;
    }
    shared.admit_sample(sample);
}

fn seed_initial_tracker<ProviderError, CheckpointError>(
    config: &TopicSubscriberConfig,
    scope: TopicCheckpointScope<'_>,
    initial_checkpoints: Vec<TopicCheckpoint>,
) -> Result<TopicProvenanceTracker, TopicSubscribeError<ProviderError, CheckpointError>>
where
    ProviderError: Error + 'static,
    CheckpointError: Error + Send + Sync + 'static,
{
    let mut tracker = TopicProvenanceTracker::new(config.provenance());
    for checkpoint in initial_checkpoints {
        if !scope.matches(&checkpoint.key) {
            return Err(TopicSubscribeError::CheckpointLoad(
                TopicCheckpointError::Regression,
            ));
        }
        tracker
            .seed_checkpoint(
                checkpoint.key.publisher,
                checkpoint.epoch,
                checkpoint.publisher_runtime,
                checkpoint.last_sequence,
                TopicCheckpointRevisionState::Known(checkpoint.revision),
            )
            .map_err(|SequenceExhausted| {
                TopicSubscribeError::CheckpointLoad(TopicCheckpointError::Regression)
            })?;
    }
    Ok(tracker)
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroUsize;

    use zenoh::key_expr::KeyExpr;
    use zenoh::sample::SampleBuilder;

    use super::*;

    #[test]
    fn filtered_ingress_rejects_wildcard_key_and_delete_without_charging_permits() {
        let expected_key = "bombay/v1-topic/dep-a/tenant-a/orders/created";
        let limits = json::Limits::default();
        let shared = TopicIngressShared::new(
            NonZeroUsize::new(1).expect("non-zero capacity"),
            SubscriberOverflowPolicy::FailSubscription,
        );

        let wildcard_sample = SampleBuilder::put(
            KeyExpr::try_from("bombay/v1-topic/**").expect("valid wildcard keyexpr"),
            b"{}".as_slice(),
        )
        .attachment(b"proof".as_slice())
        .into();
        admit_filtered_sample(&shared, wildcard_sample, expected_key, &limits);
        let state_after_wildcard = shared.current_terminal();
        assert_eq!(state_after_wildcard, None);
        assert_eq!(shared.permits.available_permits(), 2);

        let delete_sample =
            SampleBuilder::delete(KeyExpr::try_from(expected_key).expect("valid concrete keyexpr"))
                .attachment(b"proof".as_slice())
                .into();
        admit_filtered_sample(&shared, delete_sample, expected_key, &limits);
        let state_after_delete = shared.current_terminal();
        assert_eq!(state_after_delete, None);
        assert_eq!(shared.permits.available_permits(), 2);

        let valid_sample = SampleBuilder::put(
            KeyExpr::try_from(expected_key).expect("valid concrete keyexpr"),
            b"{}".as_slice(),
        )
        .attachment(b"proof".as_slice())
        .into();
        admit_filtered_sample(&shared, valid_sample, expected_key, &limits);
        assert_eq!(shared.permits.available_permits(), 1);
        assert_eq!(shared.current_terminal(), None);

        // Even with the 1-slot capacity saturated, another wildcard/delete frame
        // must NOT trip FailSubscription.
        let second_wildcard = SampleBuilder::put(
            KeyExpr::try_from("bombay/v1-topic/**").expect("valid wildcard keyexpr"),
            b"{}".as_slice(),
        )
        .attachment(b"proof".as_slice())
        .into();
        admit_filtered_sample(&shared, second_wildcard, expected_key, &limits);
        let second_delete =
            SampleBuilder::delete(KeyExpr::try_from(expected_key).expect("valid concrete keyexpr"))
                .attachment(b"proof".as_slice())
                .into();
        admit_filtered_sample(&shared, second_delete, expected_key, &limits);
        assert_eq!(shared.current_terminal(), None);
        assert_eq!(shared.permits.available_permits(), 1);
    }
}
