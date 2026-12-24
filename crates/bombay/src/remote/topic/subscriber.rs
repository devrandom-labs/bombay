//! Authorized, actor-scoped Zenoh topic subscriber with single-queue bounded
//! overflow handling, provenance tracking, and optional durable checkpoints
//! (`TOPIC-01..05`).

mod open;

use core::convert::Infallible;
use core::error::Error;
use core::fmt;
use core::future::{Future, IntoFuture as _, ready};
use core::marker::PhantomData;
use core::num::NonZeroU64;
use core::time::Duration;
use std::sync::Arc;

use serde::de::DeserializeOwned;
use zenoh::sample::Sample;

use super::super::ingress::Charged;
use super::super::mesh::RemoteCallError;
use super::super::mesh::{Mesh, MeshCloseError, MeshIdentity};
use super::admission::TopicSubscriptionAdmission;
use super::subscriber_ingress::{TopicIngressShared, ingress_state_to_end};
use super::{build_topic_authority_request, join_topic_entry};
use crate::address::MailAddr;
use crate::domain::wire::json;
use crate::domain::wire::topic as wire_topic;
use crate::observe::Observation;
use crate::ports::identity::{
    NodeAid, PrincipalAid, ProofEvidence, VerificationContext, VerificationInput,
};
use crate::ports::topic::{
    AuthorizationRefusal, PublisherKey, ScopedActorId, SequenceExhausted, SubscriberOverflowNotice,
    TopicCheckpoint, TopicCheckpointAdvance, TopicCheckpointError, TopicCheckpointExpectation,
    TopicCheckpointKey, TopicCheckpointPort, TopicCheckpointRevisionState, TopicContract,
    TopicIngressState, TopicName, TopicOperation, TopicProvenanceTracker, TopicPublicationBinding,
    TopicSequenceProvenance, TopicSubscriptionEnd,
};
use crate::termination::Termination;

pub(crate) use open::TopicSubscriberOpenRequest;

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

/// Failure returned by [`TopicSubscriber::request_replay`].
///
/// Preserves the exact local [`TopicSubscriptionEnd`] if this subscriber handle was
/// revoked, retired, or closed locally, and [`Self::PublisherRevoked`] if the target
/// publisher was locally evicted, without erasing either into a remote call error.
#[derive(Debug, thiserror::Error)]
pub enum TopicReplayError<ProviderError: Error + 'static> {
    /// Local subscription authority ended before or while fetching replay frames.
    #[error("local topic subscription ended before replay could be delivered: {0:?}")]
    Ended(TopicSubscriptionEnd),
    /// The target publisher was locally evicted (`evict_principal` / `evict_principal_permanently`).
    #[error("target topic publisher was locally evicted")]
    PublisherRevoked,
    /// Remote admission/replay RPC failed, was denied, or ended uncertain.
    #[error(transparent)]
    Remote(#[from] RemoteCallError<ProviderError>),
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

    /// Query `publisher`'s signed topic admission and replay gate (`B6`) for this
    /// subscriber's topic without requiring a [`RunningApp`](crate::RunningApp) handle.
    ///
    /// Verifies both live local subscribe authority and that `publisher` has not been
    /// locally evicted (via `evict_principal` or `evict_principal_permanently`) before
    /// sending the request and before returning replayed frames.
    ///
    /// # Errors
    /// Returns [`TopicReplayError::Ended`] if local authority ended or the owner retired,
    /// [`TopicReplayError::PublisherRevoked`] if `publisher` was locally evicted, or
    /// [`TopicReplayError::Remote`] if the publisher is unreachable, denies admission,
    /// or times out.
    pub async fn request_replay(
        &self,
        publisher: &NodeAid,
        after_sequence: Option<u64>,
        timeout: Duration,
    ) -> Result<TopicSubscriptionAdmission, TopicReplayError<Id::Error>> {
        self.recheck_authority_now()
            .map_err(TopicReplayError::Ended)?;
        let publisher_principal = PrincipalAid::from(publisher.clone());
        if self.mesh.is_principal_evicted(&publisher_principal) {
            return Err(TopicReplayError::PublisherRevoked);
        }
        let admission = Arc::clone(&self.mesh)
            .request_topic_subscription_admission(publisher, &self.topic, after_sequence, timeout)
            .await
            .map_err(TopicReplayError::Remote)?;
        self.recheck_authority_now()
            .map_err(TopicReplayError::Ended)?;
        if self.mesh.is_principal_evicted(&publisher_principal) {
            return Err(TopicReplayError::PublisherRevoked);
        }
        Ok(admission)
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
        if self
            .mesh
            .identity_ref()
            .authorize_topic_subscribe(self.mesh.caller_ref(), &self.topic)
            .is_err()
        {
            return Err(self
                .shared
                .latch_terminal(TopicIngressState::Revoked(AuthorizationRefusal::Hosting)));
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
        if self
            .mesh
            .check_topic_publication_revision(&decoded.binding)
            .is_err()
        {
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
