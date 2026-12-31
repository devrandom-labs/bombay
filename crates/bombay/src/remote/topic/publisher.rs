//! Authorized, actor-scoped Zenoh topic publisher (`TOPIC-01`, `TOPIC-02`, `TOPIC-04`).

mod open;
pub(super) mod replay;

pub(crate) use open::DeferredTopicGate;

use core::error::Error;
use core::fmt;
use core::future::IntoFuture as _;
use core::marker::PhantomData;
use core::num::NonZeroU64;
use core::time::Duration;
use std::sync::Arc;

use serde::Serialize;
use tokio::sync::{RwLock, watch};
use tokio::time::timeout;
use zenoh::pubsub::Publisher;

use self::replay::{IssuedSequence, ReplayRing};
use super::super::mesh::{Mesh, MeshCloseError, MeshIdentity};
use super::{
    TopicSequenceTurn, TopicTurnPermit, bounded_deadline, build_topic_authority_request,
    join_topic_entry,
};
use crate::address::MailAddr;
use crate::domain::wire::json;
use crate::domain::wire::topic as wire_topic;
use crate::observe::Observation;
use crate::ports::identity::{ProofSubject, ProtectionInput};
use crate::ports::topic::{
    AuthorizationRefusal, ScopedActorId, SequenceExhausted, TopicContract, TopicName,
    TopicOperation, TopicPublicationBinding, TopicPublishReceipt, TopicPublishUncertainty,
    TopicPublisherId,
};
use crate::termination::Termination;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TopicPublisherLifecycle {
    Active,
    Closed,
    AssuranceLost,
    OwnerRetired,
    Revoked(AuthorizationRefusal),
}

enum TopicPublisherState {
    Active(Publisher<'static>),
    Closed {
        /// Why the transport publisher was not undeclared cleanly, until a
        /// caller that reports it takes it.
        undeclared: Option<MeshCloseError>,
    },
}

/// The sequence one publication goes out under, and the replay slot its frame
/// is due in.
enum PublicationSequence {
    Replayable(IssuedSequence),
    Unbuffered(u64),
}

impl PublicationSequence {
    const fn get(&self) -> u64 {
        match self {
            Self::Replayable(issued) => issued.sequence(),
            Self::Unbuffered(sequence) => *sequence,
        }
    }
}

enum MatchingAcquisition {
    Matched,
    Waiting(
        zenoh::matching::MatchingListener<
            zenoh::handlers::FifoChannelHandler<zenoh::matching::MatchingStatus>,
        >,
    ),
}

/// Result of waiting for at least one matching subscriber on a topic.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TopicSubscriberMatch {
    /// At least one matching subscriber is currently declared on the route.
    Matched,
    /// The wait deadline elapsed before a matching subscriber appeared.
    TimedOut,
}

/// Why waiting for a matching topic subscriber stopped early.
#[must_use]
#[derive(Debug, thiserror::Error)]
pub enum TopicMatchError {
    /// The publisher or mesh closed while waiting.
    #[error("topic publisher closed while waiting for subscribers")]
    Closed,
    /// The owning actor retired while waiting.
    #[error("owning actor retired while waiting for subscribers")]
    OwnerRetired,
    /// Local publish authority was revoked while waiting.
    #[error("topic publish authority was revoked: {0:?}")]
    Revoked(AuthorizationRefusal),
    /// Transport refused matching-listener or status queries.
    #[error("transport refused matching subscriber wait")]
    Transport(#[source] Box<dyn Error + Send + Sync>),
}

/// Why opening or publishing through a [`TopicPublisher`] did not complete.
#[must_use]
#[derive(Debug, thiserror::Error)]
pub enum TopicPublishError<ProviderError: Error + 'static> {
    /// Local publish authority refused or revoked the handle.
    #[error("topic publish authority refused: {0:?}")]
    Revoked(AuthorizationRefusal),
    /// Owning actor retired before or during publication.
    #[error("owning actor retired")]
    OwnerRetired,
    /// Publisher handle or mesh is already closed.
    #[error("topic publisher or mesh is closed")]
    MeshClosed,
    /// Identity provider assurance changed since startup.
    #[error("identity provider assurance changed")]
    Assurance,
    /// Topic key failed single-segment concrete key construction.
    #[error("topic route key was refused")]
    InvalidKey(#[source] wire_topic::TopicKeyError),
    /// The application is still starting, so a verified admission gate cannot answer peers
    /// yet. Open it with `OpenApp::topic_publisher`, or once the application runs.
    #[error("the application is not ready to open a verified topic publisher")]
    NotReady,
    /// The owning actor was not started by this application.
    #[error("actor `{actor}` owns no topic handle: this application did not start it")]
    UnknownOwner {
        /// The actor's type name.
        actor: &'static str,
    },
    /// Resolved actor name failed identity-name validation.
    #[error("topic publisher actor name is invalid: {0:?}")]
    InvalidActorName(crate::ports::identity::IdentityNameError),
    /// Payload or envelope JSON encoding failed.
    #[error("topic publication could not be encoded")]
    Encode(#[source] serde_json::Error),
    /// Encoded envelope or proof exceeded configured wire limits.
    #[error("topic publication exceeded wire limits")]
    WireLimits(#[source] json::Error),
    /// Publisher exhausted its `u64` sequence space.
    #[error("topic publisher sequence space exhausted")]
    SequenceExhausted,
    /// Identity provider refused to sign the publication envelope.
    #[error("identity provider did not protect topic publication")]
    Protection(#[source] ProviderError),
    /// Transport refused to declare the Zenoh publisher.
    #[error("transport refused topic publisher declaration")]
    Declaration(#[source] Box<dyn Error + Send + Sync>),
    /// Transport `put` failed or was still pending at its bound after sequence
    /// allocation; remote delivery is uncertain (Law 2).
    #[error("topic publication transport submission outcome is uncertain")]
    Uncertain(#[source] TopicPublishUncertainty),
}

pub(super) struct TopicPublisherInner {
    topic: TopicName,
    contract: TopicContract,
    schema_version: NonZeroU64,
    actor: ScopedActorId,
    owner_termination: Observation<Termination<MailAddr>>,
    lifecycle_tx: watch::Sender<TopicPublisherLifecycle>,
    state: RwLock<TopicPublisherState>,
    put_within: Duration,
    replay: Option<ReplayRing>,
}

/// The sequence slot of the session metadata an admission reply carries: a
/// reply describes the session, and each replayed frame names its own
/// sequence.
const SESSION_SEQUENCE: u64 = 0;

impl TopicPublisherInner {
    pub(super) const fn actor(&self) -> &ScopedActorId {
        &self.actor
    }

    pub(super) const fn replay(&self) -> Option<&ReplayRing> {
        self.replay.as_ref()
    }

    /// Whether this publisher is open on `topic` and keeps a replay history.
    pub(super) fn replays(&self, topic: &TopicName) -> bool {
        self.replay.is_some()
            && self.topic == *topic
            && self.lifecycle() == TopicPublisherLifecycle::Active
    }

    /// The signed metadata of the session this publisher emits on `mesh`.
    pub(super) fn session<Id: MeshIdentity>(&self, mesh: &Mesh<Id>) -> TopicPublicationBinding {
        self.binding(mesh, SESSION_SEQUENCE)
    }

    /// The signed metadata of what this publisher emits on `mesh` as `sequence`.
    pub(super) fn binding<Id: MeshIdentity>(
        &self,
        mesh: &Mesh<Id>,
        sequence: u64,
    ) -> TopicPublicationBinding {
        let identity = mesh.identity_ref();
        TopicPublicationBinding {
            deployment: identity.deployment().clone(),
            tenant: identity.tenant().clone(),
            topic: self.topic.clone(),
            contract: self.contract,
            schema_version: self.schema_version,
            publisher: TopicPublisherId {
                node: identity.node_aid().clone(),
                principal: identity.principal(),
                runtime: mesh.runtime_ref().clone(),
                actor: self.actor.clone(),
            },
            epoch: identity.topic_publication_epoch(),
            sequence,
            grant_issuer: identity.topic_grant_issuer(&self.topic),
            authority_revision: identity.topic_authority_revision(&self.topic),
            expires_at: identity.topic_publication_expires_at(&self.topic),
        }
    }

    fn lifecycle(&self) -> TopicPublisherLifecycle {
        *self.lifecycle_tx.borrow()
    }

    pub(super) fn revoke_stale(&self) {
        let _latched = self.latch_lifecycle(TopicPublisherLifecycle::Revoked(
            AuthorizationRefusal::Stale,
        ));
    }

    fn latch_lifecycle(&self, reason: TopicPublisherLifecycle) -> TopicPublisherLifecycle {
        self.lifecycle_tx.send_if_modified(|current| {
            if *current == TopicPublisherLifecycle::Active {
                *current = reason;
                true
            } else {
                false
            }
        });
        *self.lifecycle_tx.borrow()
    }

    async fn take_teardown_error(&self) -> Option<MeshCloseError> {
        let mut state = self.state.write().await;
        match &mut *state {
            TopicPublisherState::Active(_) => None,
            TopicPublisherState::Closed { undeclared } => undeclared.take(),
        }
    }

    /// Deterministically latch the first terminal lifecycle reason, drain any
    /// in-flight `put()`, and hold the write lock across `undeclare().await` so
    /// concurrent callers (`run_publisher_monitor`, `close()`, `Mesh::close()`,
    /// `recheck_authority()`) always observe completed undeclaration and any
    /// recorded `MeshCloseError::Withdraw`.
    async fn perform_teardown(&self, reason: TopicPublisherLifecycle) {
        let _latched = self.latch_lifecycle(reason);
        let mut guard = self.state.write().await;
        if matches!(*guard, TopicPublisherState::Closed { .. }) {
            return;
        }
        let closed = TopicPublisherState::Closed { undeclared: None };
        if let TopicPublisherState::Active(publisher) = core::mem::replace(&mut *guard, closed)
            && let Err(cause) = publisher.undeclare().await
        {
            *guard = TopicPublisherState::Closed {
                undeclared: Some(MeshCloseError::Withdraw(cause)),
            };
        }
    }

    async fn teardown_with(&self, reason: TopicPublisherLifecycle) -> Result<(), MeshCloseError> {
        self.perform_teardown(reason).await;
        self.take_teardown_error().await.map_or(Ok(()), Err)
    }

    /// Synchronous teardown helper called from `publish()` / `recheck_authority()`,
    /// preserving any `undeclare()` error in the closed state for the monitor or
    /// `close()` to surface.
    async fn teardown_preserving_error(&self, reason: TopicPublisherLifecycle) {
        self.perform_teardown(reason).await;
    }
}

/// Live, permission-gated, actor-scoped Zenoh topic publisher (`TOPIC-01`, `TOPIC-02`, `TOPIC-04`).
pub struct TopicPublisher<Payload, Id: MeshIdentity> {
    mesh: Arc<Mesh<Id>>,
    registration_id: Option<u64>,
    inner: Arc<TopicPublisherInner>,
    _payload: PhantomData<fn(&Payload)>,
}

impl<Payload, Id: MeshIdentity> fmt::Debug for TopicPublisher<Payload, Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TopicPublisher")
            .field("topic", &self.inner.topic)
            .field("contract", &self.inner.contract)
            .field("actor", &self.inner.actor)
            .finish_non_exhaustive()
    }
}

impl<Payload, Id: MeshIdentity> TopicPublisher<Payload, Id> {
    /// Borrow the topic name this publisher emits on.
    #[must_use]
    pub fn topic(&self) -> &TopicName {
        &self.inner.topic
    }

    /// Read the declared [`TopicContract`].
    #[must_use]
    pub fn contract(&self) -> TopicContract {
        self.inner.contract
    }

    /// Read the declared payload schema version.
    #[must_use]
    pub fn schema_version(&self) -> NonZeroU64 {
        self.inner.schema_version
    }

    /// Borrow the owning actor's scoped identity.
    #[must_use]
    pub fn actor(&self) -> &ScopedActorId {
        &self.inner.actor
    }

    /// Whether this publisher handle is still active and has not latched a
    /// terminal lifecycle state.
    pub(super) fn is_active(&self) -> bool {
        self.inner.lifecycle() == TopicPublisherLifecycle::Active
            && self.inner.owner_termination.try_get().is_none()
            && !self.mesh.is_topics_closed()
            && self.mesh.assurance_matches()
    }

    /// Re-verify live local publish authority immediately; revocation tears down
    /// the underlying Zenoh publisher before returning.
    ///
    /// # Errors
    /// Returns the exact lifecycle or authorization refusal.
    pub async fn recheck_authority(&self) -> Result<(), TopicPublishError<Id::Error>> {
        self.check_live_authority().await
    }

    /// Wait up to `timeout` for at least one matching subscriber on this route.
    ///
    /// Declares the matching listener before reading `matching_status()` and
    /// drops the publisher read lock before awaiting so teardown and revocation
    /// cannot deadlock against waiting callers.
    ///
    /// # Errors
    /// Returns [`TopicMatchError`] if the publisher closes, the owning actor
    /// retires, authority is revoked, or Zenoh reports a transport error.
    pub async fn wait_for_subscribers(
        &self,
        timeout: Duration,
    ) -> Result<TopicSubscriberMatch, TopicMatchError> {
        self.check_match_preconditions()?;
        let mut lifecycle_rx = self.inner.lifecycle_tx.subscribe();
        let acquired = self.acquire_matching_listener().await?;
        let listener = match acquired {
            MatchingAcquisition::Matched => return Ok(TopicSubscriberMatch::Matched),
            MatchingAcquisition::Waiting(listener) => listener,
        };
        let outcome = self
            .await_matching_event(&listener, &mut lifecycle_rx, timeout)
            .await;
        drop(listener.undeclare().await);
        outcome
    }

    async fn acquire_matching_listener(&self) -> Result<MatchingAcquisition, TopicMatchError> {
        let guard = self.inner.state.read().await;
        let TopicPublisherState::Active(publisher) = &*guard else {
            return Err(self.closed_match_error());
        };
        let listener = publisher
            .matching_listener()
            .await
            .map_err(TopicMatchError::Transport)?;
        let status = match publisher.matching_status().await {
            Ok(status) => status,
            Err(cause) => {
                drop(listener.undeclare().await);
                return Err(TopicMatchError::Transport(cause));
            }
        };
        if status.matching() {
            drop(listener.undeclare().await);
            return Ok(MatchingAcquisition::Matched);
        }
        Ok(MatchingAcquisition::Waiting(listener))
    }

    async fn await_matching_event(
        &self,
        listener: &zenoh::matching::MatchingListener<
            zenoh::handlers::FifoChannelHandler<zenoh::matching::MatchingStatus>,
        >,
        lifecycle_rx: &mut watch::Receiver<TopicPublisherLifecycle>,
        timeout: Duration,
    ) -> Result<TopicSubscriberMatch, TopicMatchError> {
        let deadline = tokio::time::sleep_until(bounded_deadline(timeout));
        tokio::pin!(deadline);
        let owner_retired = self.inner.owner_termination.clone().into_future();
        tokio::pin!(owner_retired);
        loop {
            self.check_match_preconditions()?;
            tokio::select! {
                biased;
                _terminated = &mut owner_retired => return Err(TopicMatchError::OwnerRetired),
                changed = lifecycle_rx.changed() => {
                    drop(changed);
                    return Err(self.closed_match_error());
                }
                () = &mut deadline => return Ok(TopicSubscriberMatch::TimedOut),
                event = listener.recv_async() => match event {
                    Ok(status) if status.matching() => return Ok(TopicSubscriberMatch::Matched),
                    Ok(_) => {}
                    Err(cause) => {
                        self.check_match_preconditions()?;
                        return Err(TopicMatchError::Transport(cause));
                    }
                }
            }
        }
    }

    /// Deterministically stop the authority monitor and `undeclare()` the
    /// underlying Zenoh publisher, conserving any teardown failure.
    ///
    /// Idempotent with `Mesh::close()`.
    ///
    /// # Errors
    /// Returns [`MeshCloseError`] if undeclaration or monitor join failed.
    pub async fn close(mut self) -> Result<(), MeshCloseError> {
        let mut failure = None;
        if let Some(id) = self.registration_id.take()
            && let Some(entry) = self.mesh.take_topic_task(id)
        {
            if let Err(error) = join_topic_entry(entry).await {
                MeshCloseError::combine(&mut failure, error);
            }
        } else if let Err(error) = self
            .inner
            .teardown_with(TopicPublisherLifecycle::Closed)
            .await
        {
            MeshCloseError::combine(&mut failure, error);
        }
        if let Some(error) = self.inner.take_teardown_error().await {
            MeshCloseError::combine(&mut failure, error);
        }
        failure.map_or(Ok(()), Err)
    }

    fn check_match_preconditions(&self) -> Result<(), TopicMatchError> {
        if self.inner.owner_termination.try_get().is_some() {
            return Err(TopicMatchError::OwnerRetired);
        }
        match self.inner.lifecycle() {
            TopicPublisherLifecycle::Active => {
                if self.mesh.is_topics_closed() {
                    Err(TopicMatchError::Closed)
                } else {
                    Ok(())
                }
            }
            TopicPublisherLifecycle::OwnerRetired => Err(TopicMatchError::OwnerRetired),
            TopicPublisherLifecycle::Revoked(refusal) => Err(TopicMatchError::Revoked(refusal)),
            TopicPublisherLifecycle::AssuranceLost => {
                Err(TopicMatchError::Revoked(AuthorizationRefusal::Assurance))
            }
            TopicPublisherLifecycle::Closed => Err(TopicMatchError::Closed),
        }
    }

    fn closed_match_error(&self) -> TopicMatchError {
        if self.inner.owner_termination.try_get().is_some() {
            return TopicMatchError::OwnerRetired;
        }
        match self.inner.lifecycle() {
            TopicPublisherLifecycle::OwnerRetired => TopicMatchError::OwnerRetired,
            TopicPublisherLifecycle::Revoked(refusal) => TopicMatchError::Revoked(refusal),
            TopicPublisherLifecycle::AssuranceLost => {
                TopicMatchError::Revoked(AuthorizationRefusal::Assurance)
            }
            TopicPublisherLifecycle::Active | TopicPublisherLifecycle::Closed => {
                TopicMatchError::Closed
            }
        }
    }

    fn lifecycle_publish_error(&self) -> TopicPublishError<Id::Error> {
        match self.inner.lifecycle() {
            TopicPublisherLifecycle::OwnerRetired => TopicPublishError::OwnerRetired,
            TopicPublisherLifecycle::Revoked(refusal) => TopicPublishError::Revoked(refusal),
            TopicPublisherLifecycle::AssuranceLost => TopicPublishError::Assurance,
            TopicPublisherLifecycle::Active | TopicPublisherLifecycle::Closed => {
                if self.inner.owner_termination.try_get().is_some() {
                    TopicPublishError::OwnerRetired
                } else {
                    TopicPublishError::MeshClosed
                }
            }
        }
    }

    /// Issue the sequence of `turn`, reserving its place in the replay history
    /// when there is one while returning `turn`'s serialization permit to hold
    /// across transport handoff.
    fn issue_sequence(
        &self,
        turn: TopicSequenceTurn,
    ) -> Result<(PublicationSequence, TopicTurnPermit), SequenceExhausted> {
        let (claim, permit) = turn.into_claim_and_permit();
        let issue = || self.mesh.topic_sequences_ref().issue(claim);
        let issued = match &self.inner.replay {
            Some(ring) => ring.issue(issue).map(PublicationSequence::Replayable)?,
            None => issue().map(PublicationSequence::Unbuffered)?,
        };
        Ok((issued, permit))
    }

    async fn check_live_authority(&self) -> Result<(), TopicPublishError<Id::Error>> {
        match self.inner.lifecycle() {
            TopicPublisherLifecycle::Active => {}
            TopicPublisherLifecycle::OwnerRetired => {
                self.inner
                    .teardown_preserving_error(TopicPublisherLifecycle::OwnerRetired)
                    .await;
                return Err(TopicPublishError::OwnerRetired);
            }
            TopicPublisherLifecycle::Revoked(refusal) => {
                self.inner
                    .teardown_preserving_error(TopicPublisherLifecycle::Revoked(refusal))
                    .await;
                return Err(TopicPublishError::Revoked(refusal));
            }
            TopicPublisherLifecycle::AssuranceLost => {
                self.inner
                    .teardown_preserving_error(TopicPublisherLifecycle::AssuranceLost)
                    .await;
                return Err(TopicPublishError::Assurance);
            }
            TopicPublisherLifecycle::Closed => return Err(TopicPublishError::MeshClosed),
        }
        if self.inner.owner_termination.try_get().is_some() {
            self.inner
                .teardown_preserving_error(TopicPublisherLifecycle::OwnerRetired)
                .await;
            return Err(TopicPublishError::OwnerRetired);
        }
        if self.mesh.is_topics_closed() {
            self.inner
                .teardown_preserving_error(TopicPublisherLifecycle::Closed)
                .await;
            return Err(TopicPublishError::MeshClosed);
        }
        if !self.mesh.assurance_matches() {
            self.inner
                .teardown_preserving_error(TopicPublisherLifecycle::AssuranceLost)
                .await;
            return Err(TopicPublishError::Assurance);
        }
        let request = build_topic_authority_request(
            &self.mesh,
            &self.inner.topic,
            self.inner.contract,
            TopicOperation::Publish,
            &self.inner.actor,
        );
        if let Err(refusal) = self.mesh.identity_ref().authorize_topic(&request) {
            self.inner
                .teardown_preserving_error(TopicPublisherLifecycle::Revoked(refusal))
                .await;
            return Err(TopicPublishError::Revoked(refusal));
        }
        Ok(())
    }
}

impl<Payload: Serialize, Id: MeshIdentity> TopicPublisher<Payload, Id> {
    /// Sign and publish one verified topic message with monotonic sequence
    /// allocation and live authority enforcement (`TOPIC-02`, `TOPIC-04`).
    ///
    /// # Errors
    /// Returns a definitive pre-submission refusal (`Revoked`, `OwnerRetired`,
    /// `MeshClosed`, `Assurance`, `Encode`, `WireLimits`, `SequenceExhausted`,
    /// `Protection`) or [`TopicPublishError::Uncertain`] if transport `put()`
    /// failed, or was still pending at the configured bound, after sequence
    /// allocation. A publication refused before submission consumes no sequence:
    /// the next one goes out under it, so subscribers see no gap.
    ///
    /// Publications of one `(topic, actor)` serialize signing, replay
    /// buffering, and transport handoff (`put_within`) under one per-topic
    /// turn so wire submission preserves issued sequence order. Waiting for an
    /// earlier in-flight publication's turn is unbounded unless the caller
    /// bounds `publish` externally; cancelling while waiting consumes no
    /// sequence.
    pub async fn publish(
        &self,
        payload: &Payload,
    ) -> Result<TopicPublishReceipt, TopicPublishError<Id::Error>> {
        self.check_live_authority().await?;
        let payload_json = serde_json::to_string(payload).map_err(TopicPublishError::Encode)?;
        let turn = self
            .mesh
            .topic_sequences_ref()
            .turn(&self.inner.topic, &self.inner.actor)
            .await
            .map_err(|SequenceExhausted| TopicPublishError::SequenceExhausted)?;
        let identity = self.mesh.identity_ref();
        let binding = self.inner.binding(&self.mesh, turn.next());
        let epoch = binding.epoch;
        let protected = wire_topic::frame_topic_publication(&binding, &payload_json)
            .map_err(TopicPublishError::Encode)?;
        let limits = self.mesh.limits_ref();
        if protected.len() > limits.input_bytes.get() {
            return Err(TopicPublishError::WireLimits(json::Error::InputBytes));
        }
        let proof = identity
            .protect(ProtectionInput {
                protected: &protected,
                subject: ProofSubject::TopicPublication(&binding),
            })
            .await
            .map_err(TopicPublishError::Protection)?;
        json::check(&protected, &proof, limits).map_err(TopicPublishError::WireLimits)?;

        // Re-check authority and lifecycle right before transport handoff so
        // revocation or actor retirement occurring during `protect().await`
        // cannot emit a post-revocation publication.
        self.check_live_authority().await?;
        let guard = self.inner.state.read().await;
        let TopicPublisherState::Active(publisher) = &*guard else {
            drop(guard);
            return Err(self.lifecycle_publish_error());
        };
        let (issued, turn_permit) = self
            .issue_sequence(turn)
            .map_err(|SequenceExhausted| TopicPublishError::SequenceExhausted)?;
        let sequence = issued.get();
        // Buffered before it is sent: a replay page answered once this
        // publication went out and those before it settled holds it. One whose
        // transport handoff then fails stays buffered, as uncertain as its
        // error says.
        if let PublicationSequence::Replayable(slot) = issued {
            slot.store(payload_json.into_boxed_str());
        }
        hand_over(
            publisher
                .put(protected)
                .attachment(proof.into_vec())
                .into_future(),
            self.inner.put_within,
            turn_permit,
        )
        .await
        .map_err(TopicPublishError::Uncertain)?;
        Ok(TopicPublishReceipt {
            topic: self.inner.topic.clone(),
            epoch,
            sequence,
        })
    }
}

/// Wait at most `within` for the transport to take one publication while
/// retaining `turn_permit` so no later sequence can overtake `put` on the wire.
async fn hand_over<Put>(
    put: Put,
    within: Duration,
    turn_permit: TopicTurnPermit,
) -> Result<(), TopicPublishUncertainty>
where
    Put: Future<Output = Result<(), Box<dyn Error + Send + Sync>>>,
{
    let outcome = match timeout(within, put).await {
        Ok(taken) => taken.map_err(TopicPublishUncertainty::Transport),
        Err(_elapsed) => Err(TopicPublishUncertainty::PutTimedOut { within }),
    };
    drop(turn_permit);
    outcome
}

impl<Payload, Id: MeshIdentity> Drop for TopicPublisher<Payload, Id> {
    fn drop(&mut self) {
        if let Some(id) = self.registration_id.take() {
            self.mesh.retire_topic_task_nonblocking(id);
        }
    }
}

#[cfg(test)]
mod tests {
    use core::future::{pending, poll_fn, ready};
    use core::pin::pin;
    use core::task::Poll;

    use tokio::sync::oneshot;

    use super::super::TopicSequences;
    use super::super::tests::session;
    use super::*;

    const WITHIN: Duration = Duration::from_millis(10);

    async fn test_turn_permit(table: &TopicSequences) -> TopicTurnPermit {
        let binding = session();
        let turn = table
            .turn(&binding.topic, &binding.publisher.actor)
            .await
            .expect("turn acquired");
        let (claim, permit) = turn.into_claim_and_permit();
        let _issued = table.issue(claim).expect("sequence issued");
        permit
    }

    #[tokio::test]
    async fn a_transport_that_never_takes_a_publication_leaves_it_uncertain_at_the_bound() {
        let table = TopicSequences::default();
        let permit = test_turn_permit(&table).await;
        let outcome = hand_over(pending(), WITHIN, permit).await;
        assert!(matches!(
            outcome,
            Err(TopicPublishUncertainty::PutTimedOut { within }) if within == WITHIN
        ));
    }

    #[tokio::test]
    async fn a_transport_answer_within_the_bound_is_kept() {
        let table = TopicSequences::default();
        let ok = hand_over(ready(Ok(())), WITHIN, test_turn_permit(&table).await).await;
        assert!(matches!(ok, Ok(())));
        let err = hand_over(
            ready(Err(Box::from("refused"))),
            WITHIN,
            test_turn_permit(&table).await,
        )
        .await;
        assert!(matches!(
            err,
            Err(TopicPublishUncertainty::Transport(cause)) if cause.to_string() == "refused"
        ));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn hand_over_holds_turn_permit_until_pending_put_resolves() {
        let table = TopicSequences::default();
        let binding = session();
        let permit = test_turn_permit(&table).await;
        let (release_tx, release_rx) = oneshot::channel::<()>();

        let mut in_flight_put = pin!(hand_over(
            async move {
                let _released = release_rx.await;
                Ok(())
            },
            Duration::from_secs(5),
            permit,
        ));
        let put_polled = poll_fn(|cx| Poll::Ready(in_flight_put.as_mut().poll(cx))).await;
        assert!(put_polled.is_pending());

        let mut second_turn = pin!(table.turn(&binding.topic, &binding.publisher.actor));
        let second_polled = poll_fn(|cx| Poll::Ready(second_turn.as_mut().poll(cx))).await;
        assert!(
            second_polled.is_pending(),
            "second turn must stay blocked while hand_over awaits put()"
        );

        let _sent = release_tx.send(());
        let put_done = in_flight_put.await;
        assert!(matches!(put_done, Ok(())));

        let unblocked = second_turn.await.expect("second turn unblocks after put");
        assert_eq!(unblocked.next(), 1);
    }
}
