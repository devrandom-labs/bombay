//! Layer 3 wired [`Service`] implementation bridging pure `Behavior`
//! [`PublishTopicEffect`], [`SubscribeTopicEffect`], and
//! [`UnsubscribeTopicEffect`] requests onto the live Zenoh topic adapter
//! (`TOPIC-05`).

use core::convert::Infallible;
use core::error::Error;
use core::fmt;
use core::future::{Future, IntoFuture as _};
use core::num::NonZeroU64;
use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use behavior::{EstablishedRecipient, Protocol};
use parking_lot::Mutex as SyncMutex;
use serde_json::Value;
use tokio::sync::{Mutex as AsyncMutex, oneshot};
use tokio::task::JoinHandle;

use super::super::mesh::{Mesh, MeshCloseError, MeshIdentity};
use super::publisher::{TopicPublishError, TopicPublisher};
use super::subscriber::{
    NoCheckpoint, TopicRecv, TopicSubscribeError, TopicSubscriber, TopicSubscriberOpenRequest,
};
use crate::actors::external::{Outcome, Service};
use crate::address::MailAddr;
use crate::domain::wire::json;
use crate::interface::ExternalTarget as _;
use crate::observe::Observation;
use crate::ports::topic::{
    PublishTopicEffect, ScopedActorId, SubscribeTopicEffect, TopicCheckpointError,
    TopicCheckpointPort, TopicContract, TopicEffectDelivery, TopicEffectEvent, TopicName,
    TopicPublishRefusal, TopicPublishUncertainty, TopicPublisherConfig, TopicSubscribeRefusal,
    TopicSubscribeUncertainty, TopicSubscriptionId, TopicSubscriptionReceipt,
    TopicUnsubscribeReceipt, TopicUnsubscribeRefusal, TopicUnsubscribeUncertainty,
    UnsubscribeTopicEffect,
};
use crate::termination::Termination;

const MAX_CACHED_PUBLISHERS: usize = 64;

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct TopicPublisherCacheKey {
    topic: TopicName,
    contract: TopicContract,
    schema_version: NonZeroU64,
    authority_recheck_interval: Option<Duration>,
}

impl TopicPublisherCacheKey {
    fn from_operation(topic: &TopicName, config: &TopicPublisherConfig) -> Self {
        Self {
            topic: topic.clone(),
            contract: config.contract(),
            schema_version: config.schema_version(),
            authority_recheck_interval: config.authority_recheck_interval(),
        }
    }
}

struct ActiveTopicSubscription {
    stop: oneshot::Sender<()>,
    forwarder: JoinHandle<Result<(), MeshCloseError>>,
}

struct TopicCapabilityInner<Id: MeshIdentity, P: Protocol<Addr = MailAddr> + 'static, Checkpoints> {
    mesh: Arc<Mesh<Id>>,
    actor: ScopedActorId,
    owner_termination: Observation<Termination<MailAddr>>,
    origin: MailAddr,
    recipient: EstablishedRecipient<P>,
    checkpoints: Option<Arc<Checkpoints>>,
    next_subscription_id: AtomicU64,
    publishers: AsyncMutex<BTreeMap<TopicPublisherCacheKey, Arc<TopicPublisher<Value, Id>>>>,
    subscriptions: SyncMutex<BTreeMap<TopicSubscriptionId, ActiveTopicSubscription>>,
}

/// Cloneable Layer 3 [`Service`] executing pure `Behavior` topic capability
/// effects (`PublishTopicEffect`, `SubscribeTopicEffect`,
/// `UnsubscribeTopicEffect`) over the mTLS Zenoh mesh (`TOPIC-05`).
pub struct TopicCapabilityService<
    Id: MeshIdentity,
    P: Protocol<Addr = MailAddr> + 'static,
    Checkpoints = NoCheckpoint,
> {
    inner: Arc<TopicCapabilityInner<Id, P, Checkpoints>>,
}

impl<Id: MeshIdentity, P: Protocol<Addr = MailAddr> + 'static, Checkpoints> Clone
    for TopicCapabilityService<Id, P, Checkpoints>
{
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<Id: MeshIdentity, P: Protocol<Addr = MailAddr> + 'static, Checkpoints> fmt::Debug
    for TopicCapabilityService<Id, P, Checkpoints>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TopicCapabilityService")
            .field("actor", &self.inner.actor)
            .finish_non_exhaustive()
    }
}

impl<Id: MeshIdentity, P: Protocol<Addr = MailAddr> + 'static>
    TopicCapabilityService<Id, P, NoCheckpoint>
{
    pub(crate) fn new_ephemeral(
        mesh: Arc<Mesh<Id>>,
        actor: ScopedActorId,
        owner_termination: Observation<Termination<MailAddr>>,
        origin: MailAddr,
        recipient: EstablishedRecipient<P>,
    ) -> Self {
        Self {
            inner: Arc::new(TopicCapabilityInner {
                mesh,
                actor,
                owner_termination,
                origin,
                recipient,
                checkpoints: None,
                next_subscription_id: AtomicU64::new(1),
                publishers: AsyncMutex::new(BTreeMap::new()),
                subscriptions: SyncMutex::new(BTreeMap::new()),
            }),
        }
    }
}

impl<Id: MeshIdentity, P: Protocol<Addr = MailAddr> + 'static, C: TopicCheckpointPort>
    TopicCapabilityService<Id, P, C>
{
    pub(crate) fn new_replayable(
        mesh: Arc<Mesh<Id>>,
        actor: ScopedActorId,
        owner_termination: Observation<Termination<MailAddr>>,
        origin: MailAddr,
        recipient: EstablishedRecipient<P>,
        checkpoints: Arc<C>,
    ) -> Self {
        Self {
            inner: Arc::new(TopicCapabilityInner {
                mesh,
                actor,
                owner_termination,
                origin,
                recipient,
                checkpoints: Some(checkpoints),
                next_subscription_id: AtomicU64::new(1),
                publishers: AsyncMutex::new(BTreeMap::new()),
                subscriptions: SyncMutex::new(BTreeMap::new()),
            }),
        }
    }
}

impl<Id: MeshIdentity, P: Protocol<Addr = MailAddr> + 'static, Checkpoints>
    TopicCapabilityInner<Id, P, Checkpoints>
{
    fn allocate_subscription_id(&self) -> Option<TopicSubscriptionId> {
        let mut current = self.next_subscription_id.load(Ordering::Relaxed);
        loop {
            let next = current.checked_add(1)?;
            match self.next_subscription_id.compare_exchange_weak(
                current,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return NonZeroU64::new(current).map(TopicSubscriptionId::new),
                Err(observed) => current = observed,
            }
        }
    }

    async fn get_or_open_publisher(
        &self,
        key: &TopicPublisherCacheKey,
        config: &TopicPublisherConfig,
    ) -> Result<Arc<TopicPublisher<Value, Id>>, TopicPublishError<Id::Error>> {
        let mut stale_evicted = None;
        {
            let mut cache = self.publishers.lock().await;
            if let Some(existing) = cache.get(key) {
                if existing.is_active() {
                    return Ok(Arc::clone(existing));
                }
                stale_evicted = cache.remove(key);
            }
        }
        drop(stale_evicted);
        let opened = self
            .mesh
            .open_topic_publisher::<Value>(
                key.topic.clone(),
                config.clone(),
                self.actor.clone(),
                self.owner_termination.clone(),
            )
            .await?;
        let mut evicted_on_cap = None;
        let handle = {
            let mut cache = self.publishers.lock().await;
            if let Some(existing) = cache.get(key)
                && existing.is_active()
            {
                let existing = Arc::clone(existing);
                drop(cache);
                drop(opened.close().await);
                return Ok(existing);
            }
            cache.retain(|_, candidate| candidate.is_active());
            if cache.len() >= MAX_CACHED_PUBLISHERS {
                evicted_on_cap = cache.pop_first();
            }
            let handle = Arc::new(opened);
            cache.insert(key.clone(), Arc::clone(&handle));
            handle
        };
        drop(evicted_on_cap);
        Ok(handle)
    }

    async fn evict_publisher(
        &self,
        key: &TopicPublisherCacheKey,
        stale: &Arc<TopicPublisher<Value, Id>>,
    ) {
        let mut cache = self.publishers.lock().await;
        if cache
            .get(key)
            .is_some_and(|current| Arc::ptr_eq(current, stale))
        {
            cache.remove(key);
        }
    }
}

fn map_publish_error<ProviderError: Error + 'static>(
    error: TopicPublishError<ProviderError>,
    operation: PublishTopicEffect,
) -> Outcome<PublishTopicEffect, TopicPublishUncertainty> {
    match error {
        TopicPublishError::Revoked(refusal) => Outcome::Rejected {
            operation,
            reason: TopicPublishRefusal::Revoked(refusal),
        },
        TopicPublishError::NotReady => Outcome::Rejected {
            operation,
            reason: TopicPublishRefusal::NotReady,
        },
        TopicPublishError::UnknownOwner { .. } => Outcome::Rejected {
            operation,
            reason: TopicPublishRefusal::UnknownOwner,
        },
        TopicPublishError::OwnerRetired => Outcome::Rejected {
            operation,
            reason: TopicPublishRefusal::OwnerRetired,
        },
        TopicPublishError::MeshClosed | TopicPublishError::Declaration(_) => Outcome::Rejected {
            operation,
            reason: TopicPublishRefusal::MeshClosed,
        },
        TopicPublishError::Assurance => Outcome::Rejected {
            operation,
            reason: TopicPublishRefusal::Assurance,
        },
        TopicPublishError::InvalidKey(_) | TopicPublishError::InvalidActorName(_) => {
            Outcome::Rejected {
                operation,
                reason: TopicPublishRefusal::InvalidKey,
            }
        }
        TopicPublishError::Encode(_) => Outcome::Rejected {
            operation,
            reason: TopicPublishRefusal::InvalidPayload,
        },
        TopicPublishError::WireLimits(_) => Outcome::Rejected {
            operation,
            reason: TopicPublishRefusal::WireLimits,
        },
        TopicPublishError::SequenceExhausted => Outcome::Rejected {
            operation,
            reason: TopicPublishRefusal::SequenceExhausted,
        },
        TopicPublishError::Protection(_) => Outcome::Rejected {
            operation,
            reason: TopicPublishRefusal::ProtectionFailed,
        },
        TopicPublishError::Uncertain(reason) => Outcome::Uncertain { operation, reason },
    }
}

fn map_subscribe_error<ProviderError, CheckpointError>(
    error: TopicSubscribeError<ProviderError, CheckpointError>,
    operation: SubscribeTopicEffect,
) -> Outcome<SubscribeTopicEffect, TopicSubscribeUncertainty>
where
    ProviderError: Error + Send + Sync + 'static,
    CheckpointError: Error + Send + Sync + 'static,
{
    match error {
        TopicSubscribeError::Revoked(refusal) => Outcome::Rejected {
            operation,
            reason: TopicSubscribeRefusal::Revoked(refusal),
        },
        TopicSubscribeError::UnknownOwner { .. } => Outcome::Rejected {
            operation,
            reason: TopicSubscribeRefusal::UnknownOwner,
        },
        TopicSubscribeError::OwnerRetired => Outcome::Rejected {
            operation,
            reason: TopicSubscribeRefusal::OwnerRetired,
        },
        TopicSubscribeError::MeshClosed => Outcome::Rejected {
            operation,
            reason: TopicSubscribeRefusal::MeshClosed,
        },
        TopicSubscribeError::Assurance => Outcome::Rejected {
            operation,
            reason: TopicSubscribeRefusal::Assurance,
        },
        TopicSubscribeError::InvalidKey(_) | TopicSubscribeError::InvalidActorName(_) => {
            Outcome::Rejected {
                operation,
                reason: TopicSubscribeRefusal::InvalidKey,
            }
        }
        TopicSubscribeError::CheckpointLoad(TopicCheckpointError::Uncertain(cause)) => {
            Outcome::Uncertain {
                operation,
                reason: TopicSubscribeUncertainty::Checkpoint(Box::new(cause)),
            }
        }
        TopicSubscribeError::CheckpointLoad(silent @ TopicCheckpointError::TimedOut { .. }) => {
            Outcome::Uncertain {
                operation,
                reason: TopicSubscribeUncertainty::Checkpoint(Box::new(silent)),
            }
        }
        TopicSubscribeError::CheckpointLoad(cause) => Outcome::Rejected {
            operation,
            reason: TopicSubscribeRefusal::CheckpointLoadFailed(Arc::new(cause)),
        },
        TopicSubscribeError::Provider(cause) => Outcome::Rejected {
            operation,
            reason: TopicSubscribeRefusal::Provider(Arc::new(cause)),
        },
        TopicSubscribeError::Declaration(_) => Outcome::Rejected {
            operation,
            reason: TopicSubscribeRefusal::TransportUnavailable,
        },
    }
}

impl<Id, P, Checkpoints> Service<PublishTopicEffect, TopicPublishUncertainty>
    for TopicCapabilityService<Id, P, Checkpoints>
where
    Id: MeshIdentity,
    P: Protocol<Addr = MailAddr> + 'static,
    P::Msg: Send + 'static,
    Checkpoints: Send + Sync + 'static,
{
    type Runner = Self;

    fn prepare(&mut self) -> Self::Runner {
        self.clone()
    }

    async fn run(
        runner: Self::Runner,
        operation: PublishTopicEffect,
    ) -> Outcome<PublishTopicEffect, TopicPublishUncertainty> {
        if runner.inner.owner_termination.try_get().is_some() {
            return Outcome::Rejected {
                operation,
                reason: TopicPublishRefusal::OwnerRetired,
            };
        }
        if runner.inner.mesh.is_topics_closed() {
            return Outcome::Rejected {
                operation,
                reason: TopicPublishRefusal::MeshClosed,
            };
        }
        if let Err(error) =
            json::check_value(&operation.payload_json, runner.inner.mesh.limits_ref())
        {
            let reason = match error {
                json::Error::InputBytes
                | json::Error::ProofBytes
                | json::Error::TokenBytes
                | json::Error::Nesting => TopicPublishRefusal::WireLimits,
                json::Error::Syntax(_) | json::Error::OuterObject | json::Error::MetadataObject => {
                    TopicPublishRefusal::InvalidPayload
                }
            };
            return Outcome::Rejected { operation, reason };
        }
        let Ok(value) = serde_json::from_slice::<Value>(&operation.payload_json) else {
            return Outcome::Rejected {
                operation,
                reason: TopicPublishRefusal::InvalidPayload,
            };
        };
        let key = TopicPublisherCacheKey::from_operation(&operation.topic, &operation.config);
        let publisher = match runner
            .inner
            .get_or_open_publisher(&key, &operation.config)
            .await
        {
            Ok(publisher) => publisher,
            Err(error) => return map_publish_error(error, operation),
        };
        match publisher.publish(&value).await {
            Ok(receipt) => Outcome::Completed(receipt),
            Err(error) => {
                if matches!(
                    error,
                    TopicPublishError::Revoked(_)
                        | TopicPublishError::OwnerRetired
                        | TopicPublishError::MeshClosed
                        | TopicPublishError::Assurance
                ) {
                    runner.inner.evict_publisher(&key, &publisher).await;
                }
                map_publish_error(error, operation)
            }
        }
    }
}

trait TopicSubscriberStream {
    type CheckpointError: Error + Send + Sync + 'static;

    fn recv_event(
        &mut self,
    ) -> impl Future<Output = TopicRecv<Value, Self::CheckpointError>> + Send;

    fn close_stream(self) -> impl Future<Output = Result<(), MeshCloseError>> + Send;
}

impl<Id: MeshIdentity> TopicSubscriberStream for TopicSubscriber<Value, Id, NoCheckpoint> {
    type CheckpointError = Infallible;

    fn recv_event(&mut self) -> impl Future<Output = TopicRecv<Value>> + Send {
        self.recv()
    }

    fn close_stream(self) -> impl Future<Output = Result<(), MeshCloseError>> + Send {
        self.close()
    }
}

enum ForwardedSubscriber<Id: MeshIdentity, C> {
    Ephemeral(TopicSubscriber<Value, Id, NoCheckpoint>),
    Replayable(TopicSubscriber<Value, Id, C>),
}

impl<Id: MeshIdentity, C: TopicCheckpointPort> TopicSubscriberStream
    for ForwardedSubscriber<Id, C>
{
    type CheckpointError = C::Error;

    async fn recv_event(&mut self) -> TopicRecv<Value, C::Error> {
        match self {
            Self::Ephemeral(sub) => match sub.recv().await {
                TopicRecv::Delivered(delivery) => TopicRecv::Delivered(delivery),
                TopicRecv::RejectedProvenance {
                    binding,
                    provenance,
                } => TopicRecv::RejectedProvenance {
                    binding,
                    provenance,
                },
                TopicRecv::CheckpointLoadFailed { publisher, error } => {
                    TopicRecv::CheckpointLoadFailed {
                        publisher,
                        error: widen_infallible_checkpoint_error(&error),
                    }
                }
                TopicRecv::Ended(reason) => TopicRecv::Ended(reason),
            },
            Self::Replayable(sub) => sub.recv().await,
        }
    }

    async fn close_stream(self) -> Result<(), MeshCloseError> {
        match self {
            Self::Ephemeral(sub) => sub.close().await,
            Self::Replayable(sub) => sub.close().await,
        }
    }
}

async fn forward_subscription<Id, P, Checkpoints, Stream>(
    inner: Arc<TopicCapabilityInner<Id, P, Checkpoints>>,
    subscription_id: TopicSubscriptionId,
    mut subscriber: Stream,
    mut stop: oneshot::Receiver<()>,
) -> Result<(), MeshCloseError>
where
    Id: MeshIdentity,
    P: Protocol<Addr = MailAddr> + 'static,
    Stream: TopicSubscriberStream + Send + 'static,
    P::Msg: From<TopicEffectEvent<Stream::CheckpointError>> + Send + 'static,
{
    let owner_retired = inner.owner_termination.clone().into_future();
    tokio::pin!(owner_retired);
    loop {
        let received = tokio::select! {
            _stopped = &mut stop => break,
            _retired = &mut owner_retired => break,
            event = subscriber.recv_event() => event,
        };
        let is_ended = matches!(received, TopicRecv::Ended(_));
        let Some(effect_event) = map_recv_to_event(subscription_id, received) else {
            continue;
        };
        let send = inner
            .recipient
            .send_from(inner.origin, P::Msg::from(effect_event));
        tokio::pin!(send);
        let delivered = tokio::select! {
            _stopped = &mut stop => false,
            _retired = &mut owner_retired => false,
            result = &mut send => result.is_ok(),
        };
        if !delivered || is_ended {
            break;
        }
    }
    let _removed = {
        let mut subscriptions = inner.subscriptions.lock();
        subscriptions.remove(&subscription_id)
    };
    subscriber.close_stream().await
}

fn widen_infallible_checkpoint_error<Cause: Error + Send + Sync + 'static>(
    error: &TopicCheckpointError<Infallible>,
) -> TopicCheckpointError<Cause> {
    match error {
        TopicCheckpointError::Conflict { expected, stored } => TopicCheckpointError::Conflict {
            expected: *expected,
            stored: *stored,
        },
        TopicCheckpointError::Regression => TopicCheckpointError::Regression,
        TopicCheckpointError::RevisionExhausted => TopicCheckpointError::RevisionExhausted,
        TopicCheckpointError::CapacityExhausted => TopicCheckpointError::CapacityExhausted,
        TopicCheckpointError::TimedOut { within } => {
            TopicCheckpointError::TimedOut { within: *within }
        }
        TopicCheckpointError::Unavailable(infallible)
        | TopicCheckpointError::Uncertain(infallible) => match *infallible {},
    }
}

fn map_recv_to_event<CheckpointError: Error + Send + Sync + 'static>(
    subscription_id: TopicSubscriptionId,
    received: TopicRecv<Value, CheckpointError>,
) -> Option<TopicEffectEvent<CheckpointError>> {
    match received {
        TopicRecv::Delivered(delivery) => {
            let payload_json = serde_json::to_vec(delivery.payload()).ok()?;
            Some(TopicEffectEvent::Delivered(TopicEffectDelivery {
                subscription_id,
                binding: delivery.binding().clone(),
                provenance: delivery.provenance().clone(),
                overflow: delivery.overflow(),
                payload_json: Arc::from(payload_json),
            }))
        }
        TopicRecv::RejectedProvenance {
            binding,
            provenance,
        } => Some(TopicEffectEvent::RejectedProvenance {
            subscription_id,
            binding,
            provenance,
        }),
        TopicRecv::CheckpointLoadFailed { publisher, error } => {
            Some(TopicEffectEvent::CheckpointLoadFailed {
                subscription_id,
                publisher,
                error,
            })
        }
        TopicRecv::Ended(reason) => Some(TopicEffectEvent::Ended {
            subscription_id,
            reason,
        }),
    }
}

impl<Id, P> Service<SubscribeTopicEffect, TopicSubscribeUncertainty>
    for TopicCapabilityService<Id, P, NoCheckpoint>
where
    Id: MeshIdentity,
    P: Protocol<Addr = MailAddr> + 'static,
    P::Msg: From<TopicEffectEvent> + Send + 'static,
{
    type Runner = Self;

    fn prepare(&mut self) -> Self::Runner {
        self.clone()
    }

    async fn run(
        runner: Self::Runner,
        operation: SubscribeTopicEffect,
    ) -> Outcome<SubscribeTopicEffect, TopicSubscribeUncertainty> {
        if operation.contract == TopicContract::ReplayableHistory {
            return Outcome::Rejected {
                operation,
                reason: TopicSubscribeRefusal::CheckpointsRequired,
            };
        }
        let open_request = TopicSubscriberOpenRequest {
            topic: operation.topic.clone(),
            config: operation.config.clone(),
            actor: runner.inner.actor.clone(),
            owner_termination: runner.inner.owner_termination.clone(),
        };
        let subscriber = match runner
            .inner
            .mesh
            .open_ephemeral_topic_subscriber::<Value>(open_request)
            .await
        {
            Ok(subscriber) => subscriber,
            Err(error) => return map_subscribe_error(error, operation),
        };
        let Some(subscription_id) = runner.inner.allocate_subscription_id() else {
            drop(subscriber.close().await);
            return Outcome::Rejected {
                operation,
                reason: TopicSubscribeRefusal::TransportUnavailable,
            };
        };
        let (stop, stopped) = oneshot::channel();
        {
            let mut subscriptions = runner.inner.subscriptions.lock();
            let forwarder = tokio::spawn(forward_subscription(
                Arc::clone(&runner.inner),
                subscription_id,
                subscriber,
                stopped,
            ));
            subscriptions.insert(subscription_id, ActiveTopicSubscription { stop, forwarder });
        }
        Outcome::Completed(TopicSubscriptionReceipt {
            subscription_id,
            contract: TopicContract::Ephemeral,
        })
    }
}

impl<Id, P, C> Service<SubscribeTopicEffect, TopicSubscribeUncertainty>
    for TopicCapabilityService<Id, P, C>
where
    Id: MeshIdentity,
    P: Protocol<Addr = MailAddr> + 'static,
    P::Msg: From<TopicEffectEvent<C::Error>> + Send + 'static,
    C: TopicCheckpointPort,
{
    type Runner = Self;

    fn prepare(&mut self) -> Self::Runner {
        self.clone()
    }

    async fn run(
        runner: Self::Runner,
        operation: SubscribeTopicEffect,
    ) -> Outcome<SubscribeTopicEffect, TopicSubscribeUncertainty> {
        let open_request = TopicSubscriberOpenRequest {
            topic: operation.topic.clone(),
            config: operation.config.clone(),
            actor: runner.inner.actor.clone(),
            owner_termination: runner.inner.owner_termination.clone(),
        };
        let subscriber = match operation.contract {
            TopicContract::Ephemeral => match runner
                .inner
                .mesh
                .open_ephemeral_topic_subscriber::<Value>(open_request)
                .await
            {
                Ok(sub) => ForwardedSubscriber::Ephemeral(sub),
                Err(error) => return map_subscribe_error(error, operation),
            },
            TopicContract::ReplayableHistory => {
                let Some(checkpoints) = runner.inner.checkpoints.as_ref().map(Arc::clone) else {
                    return Outcome::Rejected {
                        operation,
                        reason: TopicSubscribeRefusal::CheckpointsRequired,
                    };
                };
                match runner
                    .inner
                    .mesh
                    .open_replayable_topic_subscriber::<Value, C>(open_request, checkpoints)
                    .await
                {
                    Ok(sub) => ForwardedSubscriber::Replayable(sub),
                    Err(error) => return map_subscribe_error(error, operation),
                }
            }
        };
        let Some(subscription_id) = runner.inner.allocate_subscription_id() else {
            drop(subscriber.close_stream().await);
            return Outcome::Rejected {
                operation,
                reason: TopicSubscribeRefusal::TransportUnavailable,
            };
        };
        let (stop, stopped) = oneshot::channel();
        let contract = operation.contract;
        {
            let mut subscriptions = runner.inner.subscriptions.lock();
            let forwarder = tokio::spawn(forward_subscription(
                Arc::clone(&runner.inner),
                subscription_id,
                subscriber,
                stopped,
            ));
            subscriptions.insert(subscription_id, ActiveTopicSubscription { stop, forwarder });
        }
        Outcome::Completed(TopicSubscriptionReceipt {
            subscription_id,
            contract,
        })
    }
}

impl<Id, P, Checkpoints> Service<UnsubscribeTopicEffect, TopicUnsubscribeUncertainty>
    for TopicCapabilityService<Id, P, Checkpoints>
where
    Id: MeshIdentity,
    P: Protocol<Addr = MailAddr> + 'static,
    P::Msg: Send + 'static,
    Checkpoints: Send + Sync + 'static,
{
    type Runner = Self;

    fn prepare(&mut self) -> Self::Runner {
        self.clone()
    }

    async fn run(
        runner: Self::Runner,
        operation: UnsubscribeTopicEffect,
    ) -> Outcome<UnsubscribeTopicEffect, TopicUnsubscribeUncertainty> {
        let entry = {
            let mut subscriptions = runner.inner.subscriptions.lock();
            subscriptions.remove(&operation.subscription_id)
        };
        let Some(ActiveTopicSubscription { stop, forwarder }) = entry else {
            let reason = if runner.inner.owner_termination.try_get().is_some() {
                TopicUnsubscribeRefusal::OwnerRetired
            } else if runner.inner.mesh.is_topics_closed() {
                TopicUnsubscribeRefusal::MeshClosed
            } else {
                TopicUnsubscribeRefusal::UnknownSubscription
            };
            return Outcome::Rejected { operation, reason };
        };
        let _already_stopped: Result<(), ()> = stop.send(());
        match forwarder.await {
            Ok(Ok(())) => Outcome::Completed(TopicUnsubscribeReceipt {
                subscription_id: operation.subscription_id,
            }),
            Ok(Err(error)) => Outcome::Uncertain {
                operation,
                reason: TopicUnsubscribeUncertainty::Teardown(Box::new(error)),
            },
            Err(error) => Outcome::Uncertain {
                operation,
                reason: TopicUnsubscribeUncertainty::Teardown(Box::new(error)),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use core::error::Error;
    use std::io;

    use super::{
        Outcome, SubscribeTopicEffect, TopicSubscribeError, TopicSubscribeRefusal,
        map_subscribe_error,
    };
    use crate::ports::topic::{
        TopicCheckpointError, TopicContract, TopicName, TopicSubscriberConfig,
    };

    fn refusal(error: TopicSubscribeError<io::Error, io::Error>) -> TopicSubscribeRefusal {
        let operation = SubscribeTopicEffect {
            topic: TopicName::try_from(Box::<str>::from("orders")).expect("a topic name"),
            contract: TopicContract::Ephemeral,
            config: TopicSubscriberConfig::standard(),
        };
        match map_subscribe_error(error, operation) {
            Outcome::Rejected { reason, .. } => reason,
            Outcome::Completed(_) | Outcome::Uncertain { .. } => {
                panic!("the subscription is refused")
            }
        }
    }

    #[test]
    fn a_refused_subscription_keeps_what_the_provider_or_the_store_said() {
        let TopicSubscribeRefusal::Provider(provider) =
            refusal(TopicSubscribeError::Provider(io::Error::other("no quorum")))
        else {
            panic!("the provider failed");
        };
        assert_eq!(provider.to_string(), "no quorum");

        let TopicSubscribeRefusal::CheckpointLoadFailed(store) =
            refusal(TopicSubscribeError::CheckpointLoad(
                TopicCheckpointError::Unavailable(io::Error::other("disk full")),
            ))
        else {
            panic!("the store failed");
        };
        assert_eq!(
            store.source().map(ToString::to_string).as_deref(),
            Some("disk full")
        );
    }
}
