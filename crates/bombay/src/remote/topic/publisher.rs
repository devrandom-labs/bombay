//! Authorized, actor-scoped Zenoh topic publisher (`TOPIC-01`, `TOPIC-02`, `TOPIC-04`).

use core::error::Error;
use core::fmt;
use core::future::IntoFuture as _;
use core::marker::PhantomData;
use core::num::NonZeroU64;
use core::time::Duration;
use std::collections::VecDeque;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use serde::Serialize;
use tokio::sync::{RwLock, mpsc, oneshot, watch};
use tokio::time::MissedTickBehavior;
use zenoh::pubsub::Publisher;
use zenoh::qos::CongestionControl;

use super::super::ingress::Charged;
use super::super::mesh::{
    Mesh, MeshCloseError, MeshIdentity, MeshStartupError, Retaining, RouteCompleteness, retaining,
};
use super::admission::{
    TopicReplayedFrame, answer_topic_admission_query, topic_admission_key, topic_admission_protocol,
};
use super::{
    RejectedTopicTask, TopicRegistrationError, TopicRevocationTarget, TopicTaskOwner,
    bounded_deadline, build_topic_authority_request, join_topic_entry,
};
use crate::address::MailAddr;
use crate::domain::wire::json;
use crate::domain::wire::topic as wire_topic;
use crate::observe::Observation;
use crate::ports::identity::{ProofSubject, ProtectionInput, ProtocolName};
use crate::ports::topic::{
    AuthorizationRefusal, ScopedActorId, SequenceExhausted, TopicContract, TopicName,
    TopicOperation, TopicPublicationBinding, TopicPublishReceipt, TopicPublishUncertainty,
    TopicPublisherConfig, TopicPublisherId, TopicSubscriberGate,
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
    Closed,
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
    /// Transport `put` failed after sequence allocation; remote delivery is uncertain (Law 2).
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
    teardown_error: Mutex<Option<MeshCloseError>>,
}

impl TopicPublisherInner {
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

    fn record_teardown_error(&self, error: MeshCloseError) {
        let mut slot = self.teardown_error.lock();
        MeshCloseError::combine(&mut slot, error);
    }

    fn take_teardown_error(&self) -> Option<MeshCloseError> {
        let mut slot = self.teardown_error.lock();
        slot.take()
    }

    /// Deterministically latch the first terminal lifecycle reason, drain any
    /// in-flight `put()`, and hold the write lock across `undeclare().await` so
    /// concurrent callers (`run_publisher_monitor`, `close()`, `Mesh::close()`,
    /// `recheck_authority()`) always observe completed undeclaration and any
    /// recorded `MeshCloseError::Withdraw`.
    async fn perform_teardown(&self, reason: TopicPublisherLifecycle) {
        let _latched = self.latch_lifecycle(reason);
        let mut guard = self.state.write().await;
        let previous = core::mem::replace(&mut *guard, TopicPublisherState::Closed);
        if let TopicPublisherState::Active(publisher) = previous
            && let Err(cause) = publisher.undeclare().await
        {
            self.record_teardown_error(MeshCloseError::Withdraw(cause));
        }
    }

    async fn teardown_with(&self, reason: TopicPublisherLifecycle) -> Result<(), MeshCloseError> {
        self.perform_teardown(reason).await;
        self.take_teardown_error().map_or(Ok(()), Err)
    }

    /// Synchronous teardown helper called from `publish()` / `recheck_authority()`,
    /// preserving any `undeclare()` error inside `teardown_error` for the monitor
    /// or `close()` to surface.
    async fn teardown_preserving_error(&self, reason: TopicPublisherLifecycle) {
        self.perform_teardown(reason).await;
    }
}

/// Live, permission-gated, actor-scoped Zenoh topic publisher (`TOPIC-01`, `TOPIC-02`, `TOPIC-04`).
pub struct TopicPublisher<Payload, Id: MeshIdentity> {
    mesh: Arc<Mesh<Id>>,
    registration_id: Option<u64>,
    inner: Arc<TopicPublisherInner>,
    replay_tx: Option<mpsc::Sender<TopicReplayedFrame>>,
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
        if let Some(error) = self.inner.take_teardown_error() {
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
    /// failed after sequence allocation.
    pub async fn publish(
        &self,
        payload: &Payload,
    ) -> Result<TopicPublishReceipt, TopicPublishError<Id::Error>> {
        self.check_live_authority().await?;
        let sequence = self
            .mesh
            .issue_topic_sequence(&self.inner.topic, &self.inner.actor)
            .map_err(|SequenceExhausted| TopicPublishError::SequenceExhausted)?;
        let identity = self.mesh.identity_ref();
        let epoch = identity.topic_publication_epoch();
        let binding = TopicPublicationBinding {
            deployment: identity.deployment().clone(),
            tenant: identity.tenant().clone(),
            topic: self.inner.topic.clone(),
            contract: self.inner.contract,
            schema_version: self.inner.schema_version,
            publisher: TopicPublisherId {
                node: identity.node_aid().clone(),
                principal: identity.principal(),
                runtime: self.mesh.runtime_ref().clone(),
                actor: self.inner.actor.clone(),
            },
            epoch,
            sequence,
            grant_issuer: identity.topic_grant_issuer(&self.inner.topic),
            authority_revision: identity.topic_authority_revision(&self.inner.topic),
            expires_at: identity.topic_publication_expires_at(&self.inner.topic),
        };
        let protected = wire_topic::encode_topic_publication(&binding, payload)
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
        publisher
            .put(protected)
            .attachment(proof.into_vec())
            .await
            .map_err(|cause| {
                TopicPublishError::Uncertain(TopicPublishUncertainty::Transport(cause))
            })?;
        if let Some(replay_tx) = &self.replay_tx
            && let Ok(payload_json) = serde_json::to_string(payload)
        {
            let _buffered = replay_tx.try_send(TopicReplayedFrame {
                sequence,
                payload_json: payload_json.into_boxed_str(),
            });
        }
        Ok(TopicPublishReceipt {
            topic: self.inner.topic.clone(),
            epoch,
            sequence,
        })
    }
}

impl<Payload, Id: MeshIdentity> Drop for TopicPublisher<Payload, Id> {
    fn drop(&mut self) {
        if let Some(id) = self.registration_id.take() {
            self.mesh.retire_topic_task_nonblocking(id);
        }
    }
}

async fn next_publisher_recheck(ticker: &mut Option<tokio::time::Interval>) {
    match ticker {
        Some(interval) => {
            let _tick = interval.tick().await;
        }
        None => core::future::pending::<()>().await,
    }
}

struct PublisherAdmissionGate {
    retaining: Retaining,
    gate_protocol: ProtocolName,
    replay_rx: Option<mpsc::Receiver<TopicReplayedFrame>>,
    replay_capacity: usize,
    replay_buffer: VecDeque<TopicReplayedFrame>,
}

struct OpenedPublisherGate {
    gate: Option<PublisherAdmissionGate>,
    replay_tx: Option<mpsc::Sender<TopicReplayedFrame>>,
}

enum PublisherGateEvent {
    Replay(TopicReplayedFrame),
    Query(Charged<zenoh::query::Query>),
}

async fn recv_optional_replay(
    rx: &mut Option<mpsc::Receiver<TopicReplayedFrame>>,
) -> Option<TopicReplayedFrame> {
    match rx.as_mut() {
        Some(receiver) => receiver.recv().await,
        None => core::future::pending().await,
    }
}

async fn next_publisher_gate_event(
    gate: &mut Option<PublisherAdmissionGate>,
) -> Option<PublisherGateEvent> {
    let Some(active) = gate.as_mut() else {
        return core::future::pending().await;
    };
    tokio::select! {
        Some(frame) = recv_optional_replay(&mut active.replay_rx) => Some(PublisherGateEvent::Replay(frame)),
        Some(retained) = active.retaining.queue.recv() => Some(PublisherGateEvent::Query(retained)),
        else => None,
    }
}

fn push_replay_frame(
    replay_buffer: &mut VecDeque<TopicReplayedFrame>,
    replay_capacity: usize,
    frame: TopicReplayedFrame,
) {
    if replay_capacity > 0 {
        if replay_buffer.len() >= replay_capacity {
            let _evicted = replay_buffer.pop_front();
        }
        replay_buffer.push_back(frame);
    }
}

fn check_publisher_authority<Id: MeshIdentity>(
    mesh: &Weak<Mesh<Id>>,
    inner: &TopicPublisherInner,
) -> Option<TopicPublisherLifecycle> {
    let Some(mesh) = mesh.upgrade() else {
        return Some(TopicPublisherLifecycle::Closed);
    };
    if !mesh.assurance_matches() {
        return Some(TopicPublisherLifecycle::AssuranceLost);
    }
    let request = build_topic_authority_request(
        &mesh,
        &inner.topic,
        inner.contract,
        TopicOperation::Publish,
        &inner.actor,
    );
    mesh.identity_ref()
        .authorize_topic(&request)
        .err()
        .map(TopicPublisherLifecycle::Revoked)
}

async fn handle_publisher_gate_event<Id: MeshIdentity>(
    mesh: &Weak<Mesh<Id>>,
    topic: &TopicName,
    gate: &mut Option<PublisherAdmissionGate>,
    event: PublisherGateEvent,
) {
    let Some(active) = gate.as_mut() else {
        return;
    };
    match event {
        PublisherGateEvent::Replay(frame) => {
            push_replay_frame(&mut active.replay_buffer, active.replay_capacity, frame);
        }
        PublisherGateEvent::Query(retained) => {
            if let Some(rx) = active.replay_rx.as_mut() {
                while let Ok(frame) = rx.try_recv() {
                    push_replay_frame(&mut active.replay_buffer, active.replay_capacity, frame);
                }
            }
            if let Some(live_mesh) = mesh.upgrade() {
                answer_topic_admission_query(
                    &live_mesh,
                    topic,
                    &active.gate_protocol,
                    &active.replay_buffer,
                    retained,
                )
                .await;
            }
        }
    }
}

async fn finish_publisher_monitor(
    inner: &TopicPublisherInner,
    gate: Option<PublisherAdmissionGate>,
    reason: TopicPublisherLifecycle,
) -> Result<(), MeshCloseError> {
    let mut failure = None;
    if let Some(active_gate) = gate
        && let Err(cause) = active_gate.retaining.queryable.undeclare().await
    {
        MeshCloseError::combine(&mut failure, MeshCloseError::Withdraw(cause));
    }
    if let Err(cause) = inner.teardown_with(reason).await {
        MeshCloseError::combine(&mut failure, cause);
    }
    failure.map_or(Ok(()), Err)
}

async fn run_publisher_monitor<Id: MeshIdentity>(
    mesh: Weak<Mesh<Id>>,
    inner: Arc<TopicPublisherInner>,
    mut stop: oneshot::Receiver<()>,
    recheck_interval: Option<Duration>,
    mut gate: Option<PublisherAdmissionGate>,
) -> Result<(), MeshCloseError> {
    let owner_retired = inner.owner_termination.clone().into_future();
    tokio::pin!(owner_retired);
    let mut lifecycle_rx = inner.lifecycle_tx.subscribe();
    let mut ticker = recheck_interval.map(|duration| {
        let mut interval = tokio::time::interval_at(bounded_deadline(duration), duration);
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        interval
    });
    let reason = loop {
        if inner.owner_termination.try_get().is_some() {
            break TopicPublisherLifecycle::OwnerRetired;
        }
        let current_lifecycle = *lifecycle_rx.borrow();
        if current_lifecycle != TopicPublisherLifecycle::Active {
            break current_lifecycle;
        }
        tokio::select! {
            _stopped = &mut stop => break TopicPublisherLifecycle::Closed,
            _retired = &mut owner_retired => break TopicPublisherLifecycle::OwnerRetired,
            changed = lifecycle_rx.changed() => {
                drop(changed);
                let updated = *lifecycle_rx.borrow();
                if updated != TopicPublisherLifecycle::Active {
                    break updated;
                }
            }
            Some(event) = next_publisher_gate_event(&mut gate) => {
                handle_publisher_gate_event(&mesh, &inner.topic, &mut gate, event).await;
            }
            () = next_publisher_recheck(&mut ticker) => {
                if let Some(terminal) = check_publisher_authority(&mesh, &inner) {
                    break terminal;
                }
            }
        }
    };
    finish_publisher_monitor(&inner, gate, reason).await
}

impl<Id: MeshIdentity> Mesh<Id> {
    async fn open_publisher_admission_gate(
        &self,
        topic: &TopicName,
        gate: TopicSubscriberGate,
    ) -> Result<OpenedPublisherGate, TopicPublishError<Id::Error>> {
        let TopicSubscriberGate::Verified { replay_capacity } = gate else {
            return Ok(OpenedPublisherGate {
                gate: None,
                replay_tx: None,
            });
        };
        let identity = self.identity_ref();
        let gate_protocol =
            topic_admission_protocol(topic).map_err(TopicPublishError::InvalidActorName)?;
        let Ok(gate_key) = topic_admission_key(identity.deployment(), identity.node_aid(), topic)
        else {
            return Err(TopicPublishError::Declaration(Box::new(
                std::io::Error::other("invalid topic admission gate route key"),
            )));
        };
        let retained = retaining(self.session_ref(), gate_key, RouteCompleteness::Incomplete)
            .await
            .map_err(|err| match err {
                MeshStartupError::Declaration(cause) => TopicPublishError::Declaration(cause),
                other => TopicPublishError::Declaration(Box::new(other)),
            })?;
        if let Err(cause) = self.ensure_discovery_published().await {
            drop(retained.queryable.undeclare().await);
            return Err(TopicPublishError::Declaration(Box::new(cause)));
        }
        let max_frames = replay_capacity.map_or(0, crate::ports::topic::TopicReplayCapacity::get);
        let (replay_tx, replay_rx) = if max_frames > 0 {
            let (tx, rx) = mpsc::channel(max_frames.clamp(16, 1024));
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        Ok(OpenedPublisherGate {
            gate: Some(PublisherAdmissionGate {
                retaining: retained,
                gate_protocol,
                replay_rx,
                replay_capacity: max_frames,
                replay_buffer: VecDeque::with_capacity(max_frames.min(256)),
            }),
            replay_tx,
        })
    }

    /// Open one authorized, actor-scoped [`TopicPublisher`] on this mesh.
    pub(crate) async fn open_topic_publisher<Payload>(
        self: &Arc<Self>,
        topic: TopicName,
        config: TopicPublisherConfig,
        actor: ScopedActorId,
        owner_termination: Observation<Termination<MailAddr>>,
    ) -> Result<TopicPublisher<Payload, Id>, TopicPublishError<Id::Error>> {
        if owner_termination.try_get().is_some() {
            return Err(TopicPublishError::OwnerRetired);
        }
        if self.is_topics_closed() {
            return Err(TopicPublishError::MeshClosed);
        }
        if !self.assurance_matches() {
            return Err(TopicPublishError::Assurance);
        }
        let identity = self.identity_ref();
        let route_key = wire_topic::topic_key(identity.deployment(), identity.tenant(), &topic)
            .map_err(TopicPublishError::InvalidKey)?;
        let request = build_topic_authority_request(
            self,
            &topic,
            config.contract(),
            TopicOperation::Publish,
            &actor,
        );
        identity
            .authorize_topic(&request)
            .map_err(TopicPublishError::Revoked)?;

        let OpenedPublisherGate { gate, replay_tx } = self
            .open_publisher_admission_gate(&topic, config.subscriber_gate())
            .await?;

        let publisher = match self
            .session_ref()
            .native()
            .declare_publisher(String::from(route_key))
            .congestion_control(CongestionControl::Drop)
            .await
        {
            Ok(publisher) => publisher,
            Err(cause) => {
                if let Some(active_gate) = gate {
                    drop(active_gate.retaining.queryable.undeclare().await);
                }
                return Err(TopicPublishError::Declaration(cause));
            }
        };

        let (lifecycle_tx, _lifecycle_rx) = watch::channel(TopicPublisherLifecycle::Active);
        let controller = actor.controller.clone();
        let inner = Arc::new(TopicPublisherInner {
            topic,
            contract: config.contract(),
            schema_version: config.schema_version(),
            actor,
            owner_termination: owner_termination.clone(),
            lifecycle_tx,
            state: RwLock::new(TopicPublisherState::Active(publisher)),
            teardown_error: Mutex::new(None),
        });
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(run_publisher_monitor(
            Arc::downgrade(self),
            Arc::clone(&inner),
            stopped,
            config.authority_recheck_interval(),
            gate,
        ));
        let grant_issuer = self.identity_ref().topic_grant_issuer(&inner.topic);
        let owner = TopicTaskOwner {
            principal: request.principal,
            controller,
            grant_issuer,
            authority_revision: request.authority_revision,
            target: TopicRevocationTarget::Publisher(Arc::clone(&inner)),
        };
        let registration_id = match self.register_topic_task(&owner_termination, owner, stop, task)
        {
            Ok(id) => id,
            Err(RejectedTopicTask { reason, entry }) => {
                drop(join_topic_entry(*entry).await);
                return Err(match reason {
                    TopicRegistrationError::MeshClosed => TopicPublishError::MeshClosed,
                    TopicRegistrationError::OwnerRetired => TopicPublishError::OwnerRetired,
                });
            }
        };
        Ok(TopicPublisher {
            mesh: Arc::clone(self),
            registration_id: Some(registration_id),
            inner,
            replay_tx,
            _payload: PhantomData,
        })
    }
}
