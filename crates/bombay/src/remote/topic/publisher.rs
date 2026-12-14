//! Authorized, actor-scoped Zenoh topic publisher (`TOPIC-01`, `TOPIC-02`, `TOPIC-04`).

use core::error::Error;
use core::fmt;
use core::future::IntoFuture as _;
use core::marker::PhantomData;
use core::num::NonZeroU64;
use core::time::Duration;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use serde::Serialize;
use tokio::sync::{RwLock, oneshot, watch};
use tokio::time::{Instant, MissedTickBehavior};
use zenoh::pubsub::Publisher;
use zenoh::qos::CongestionControl;

use super::super::mesh::{Mesh, MeshCloseError, MeshIdentity};
use super::{TopicRegistrationError, build_topic_authority_request, join_topic_entry};
use crate::address::MailAddr;
use crate::domain::wire::json;
use crate::domain::wire::topic as wire_topic;
use crate::observe::Observation;
use crate::ports::identity::{ProofSubject, ProtectionInput};
use crate::ports::topic::{
    AuthorizationRefusal, ScopedActorId, SequenceExhausted, TopicContract, TopicName,
    TopicOperation, TopicPublicationBinding, TopicPublishReceipt, TopicPublishUncertainty,
    TopicPublisherConfig, TopicPublisherId,
};
use crate::termination::Termination;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TopicPublisherLifecycle {
    Active,
    Closing,
}

enum TopicPublisherState {
    Active(Publisher<'static>),
    Closed,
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

struct TopicPublisherInner {
    topic: TopicName,
    contract: TopicContract,
    schema_version: NonZeroU64,
    actor: ScopedActorId,
    owner_termination: Observation<Termination<MailAddr>>,
    lifecycle_tx: watch::Sender<TopicPublisherLifecycle>,
    state: RwLock<TopicPublisherState>,
    revocation: Mutex<Option<AuthorizationRefusal>>,
}

impl TopicPublisherInner {
    fn record_revocation(&self, refusal: AuthorizationRefusal) {
        let mut slot = self.revocation.lock();
        if slot.is_none() {
            *slot = Some(refusal);
        }
    }

    fn current_revocation(&self) -> Option<AuthorizationRefusal> {
        let slot = self.revocation.lock();
        *slot
    }

    /// Deterministically mark closing, drain any in-flight `put()`, and
    /// `undeclare().await` the owned Zenoh `Publisher<'static>`.
    async fn teardown(&self) -> Result<(), MeshCloseError> {
        self.lifecycle_tx
            .send_replace(TopicPublisherLifecycle::Closing);
        let publisher = {
            let mut guard = self.state.write().await;
            let previous = core::mem::replace(&mut *guard, TopicPublisherState::Closed);
            match previous {
                TopicPublisherState::Active(publisher) => Some(publisher),
                TopicPublisherState::Closed => None,
            }
        };
        if let Some(publisher) = publisher {
            publisher
                .undeclare()
                .await
                .map_err(MeshCloseError::Withdraw)?;
        }
        Ok(())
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
        let (listener, already_matching) = self.acquire_matching_listener().await?;
        if already_matching {
            drop(listener.undeclare().await);
            return Ok(TopicSubscriberMatch::Matched);
        }
        let outcome = self
            .await_matching_event(&listener, &mut lifecycle_rx, timeout)
            .await;
        drop(listener.undeclare().await);
        outcome
    }

    async fn acquire_matching_listener(
        &self,
    ) -> Result<
        (
            zenoh::matching::MatchingListener<
                zenoh::handlers::FifoChannelHandler<zenoh::matching::MatchingStatus>,
            >,
            bool,
        ),
        TopicMatchError,
    > {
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
        Ok((listener, status.matching()))
    }

    async fn await_matching_event(
        &self,
        listener: &zenoh::matching::MatchingListener<
            zenoh::handlers::FifoChannelHandler<zenoh::matching::MatchingStatus>,
        >,
        lifecycle_rx: &mut watch::Receiver<TopicPublisherLifecycle>,
        timeout: Duration,
    ) -> Result<TopicSubscriberMatch, TopicMatchError> {
        let deadline = tokio::time::sleep_until(Instant::now() + timeout);
        tokio::pin!(deadline);
        let owner_retired = self.inner.owner_termination.clone().into_future();
        tokio::pin!(owner_retired);
        loop {
            self.check_match_preconditions()?;
            tokio::select! {
                () = &mut deadline => return Ok(TopicSubscriberMatch::TimedOut),
                _terminated = &mut owner_retired => return Err(TopicMatchError::OwnerRetired),
                changed = lifecycle_rx.changed() => {
                    drop(changed);
                    return Err(self.closed_match_error());
                }
                event = listener.recv_async() => match event {
                    Ok(status) if status.matching() => return Ok(TopicSubscriberMatch::Matched),
                    Ok(_) => {}
                    Err(cause) => return Err(TopicMatchError::Transport(cause)),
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
        if let Some(id) = self.registration_id.take()
            && let Some(entry) = self.mesh.take_topic_task(id)
        {
            return join_topic_entry(entry).await;
        }
        self.inner.teardown().await
    }

    fn check_match_preconditions(&self) -> Result<(), TopicMatchError> {
        if self.inner.owner_termination.try_get().is_some() {
            return Err(TopicMatchError::OwnerRetired);
        }
        if let Some(refusal) = self.inner.current_revocation() {
            return Err(TopicMatchError::Revoked(refusal));
        }
        if *self.inner.lifecycle_tx.borrow() == TopicPublisherLifecycle::Closing
            || self.mesh.is_topics_closed()
        {
            return Err(TopicMatchError::Closed);
        }
        Ok(())
    }

    fn closed_match_error(&self) -> TopicMatchError {
        if self.inner.owner_termination.try_get().is_some() {
            TopicMatchError::OwnerRetired
        } else if let Some(refusal) = self.inner.current_revocation() {
            TopicMatchError::Revoked(refusal)
        } else {
            TopicMatchError::Closed
        }
    }

    async fn check_live_authority(&self) -> Result<(), TopicPublishError<Id::Error>> {
        if self.inner.owner_termination.try_get().is_some() {
            drop(self.inner.teardown().await);
            return Err(TopicPublishError::OwnerRetired);
        }
        if let Some(refusal) = self.inner.current_revocation() {
            drop(self.inner.teardown().await);
            return Err(TopicPublishError::Revoked(refusal));
        }
        if *self.inner.lifecycle_tx.borrow() == TopicPublisherLifecycle::Closing
            || self.mesh.is_topics_closed()
        {
            return Err(TopicPublishError::MeshClosed);
        }
        if !self.mesh.assurance_matches() {
            drop(self.inner.teardown().await);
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
            self.inner.record_revocation(refusal);
            drop(self.inner.teardown().await);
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
        let epoch = identity.discovery_epoch();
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
            if let Some(refusal) = self.inner.current_revocation() {
                return Err(TopicPublishError::Revoked(refusal));
            }
            if self.inner.owner_termination.try_get().is_some() {
                return Err(TopicPublishError::OwnerRetired);
            }
            return Err(TopicPublishError::MeshClosed);
        };
        publisher
            .put(protected)
            .attachment(proof.into_vec())
            .await
            .map_err(|cause| {
                TopicPublishError::Uncertain(TopicPublishUncertainty::Transport(cause))
            })?;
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

async fn run_publisher_monitor<Id: MeshIdentity>(
    mesh: Weak<Mesh<Id>>,
    inner: Arc<TopicPublisherInner>,
    mut stop: oneshot::Receiver<()>,
    recheck_interval: Option<Duration>,
) -> Result<(), MeshCloseError> {
    let owner_retired = inner.owner_termination.clone().into_future();
    tokio::pin!(owner_retired);
    let mut ticker = recheck_interval.map(|duration| {
        let mut interval = tokio::time::interval_at(Instant::now() + duration, duration);
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        interval
    });
    loop {
        if inner.owner_termination.try_get().is_some() {
            break;
        }
        match &mut ticker {
            Some(interval) => {
                tokio::select! {
                    _stopped = &mut stop => break,
                    _retired = &mut owner_retired => break,
                    _tick = interval.tick() => {
                        let Some(mesh) = mesh.upgrade() else {
                            break;
                        };
                        if !mesh.assurance_matches() {
                            break;
                        }
                        let request = build_topic_authority_request(
                            &mesh,
                            &inner.topic,
                            inner.contract,
                            TopicOperation::Publish,
                            &inner.actor,
                        );
                        if let Err(refusal) = mesh.identity_ref().authorize_topic(&request) {
                            inner.record_revocation(refusal);
                            break;
                        }
                    }
                }
            }
            None => {
                tokio::select! {
                    _stopped = &mut stop => break,
                    _retired = &mut owner_retired => break,
                }
            }
        }
    }
    inner.teardown().await
}

impl<Id: MeshIdentity> Mesh<Id> {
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

        let publisher = self
            .session_ref()
            .native()
            .declare_publisher(String::from(route_key))
            .congestion_control(CongestionControl::Drop)
            .await
            .map_err(TopicPublishError::Declaration)?;

        let (lifecycle_tx, _lifecycle_rx) = watch::channel(TopicPublisherLifecycle::Active);
        let inner = Arc::new(TopicPublisherInner {
            topic,
            contract: config.contract(),
            schema_version: config.schema_version(),
            actor,
            owner_termination: owner_termination.clone(),
            lifecycle_tx,
            state: RwLock::new(TopicPublisherState::Active(publisher)),
            revocation: Mutex::new(None),
        });
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(run_publisher_monitor(
            Arc::downgrade(self),
            Arc::clone(&inner),
            stopped,
            config.authority_recheck_interval(),
        ));
        let registration_id = match self.register_topic_task(&owner_termination, stop, task) {
            Ok(id) => id,
            Err((reason, entry)) => {
                drop(join_topic_entry(entry).await);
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
            _payload: PhantomData,
        })
    }
}
