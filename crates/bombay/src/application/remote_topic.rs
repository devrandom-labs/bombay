//! Distributed topic publishers, subscribers,capability services, and outbox
//! mesh exposure on [`RunningApp`] and [`StartupContext`] (`feature = "remote"`).

use core::time::Duration;
use std::sync::Arc;

use behavior::{EstablishedRecipient, Protocol};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::actor::RegisteredActor;
use super::identity::AppIdentity;
use super::registration::{HasActor, StartRegistrations};
use super::remote::{Meshed, resolve_topic_actor};
use super::{RunningApp, StartupContext};
use crate::address::MailAddr;
use crate::ports::identity::{ActorName, IdentityNameError, NodeAid};
use crate::ports::topic::{
    TopicCheckpointPort, TopicEffectEvent, TopicName, TopicPublisherConfig, TopicSubscriberConfig,
};
use crate::remote_adapter::{
    MeshIdentity, MeshStartupError, OutboxExposure, OutboxPeerResolver, OutboxResponder,
    RemoteCallError, TopicCapabilityService, TopicPublishError, TopicPublisher,
    TopicSubscribeError, TopicSubscriber, TopicSubscriberOpenRequest, TopicSubscriptionAdmission,
    ZenohOutboxTransport,
};

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors: StartRegistrations, Store, Identity: AppIdentity> RunningApp<Actors, Store, Identity> {
    /// Open an authorized, actor-scoped distributed [`TopicPublisher`] bound to
    /// registered actor `A`'s lifecycle (`TOPIC-01`, `TOPIC-02`, `TOPIC-04`).
    ///
    /// # Errors
    ///
    /// Returns [`TopicPublishError`] if actor naming, authorization, or mesh declaration fails.
    pub async fn topic_publisher<A, Payload, Index>(
        &self,
        topic: TopicName,
        config: TopicPublisherConfig,
    ) -> Result<
        TopicPublisher<Payload, <Identity as Meshed>::Id>,
        TopicPublishError<<<Identity as Meshed>::Id as MeshIdentity>::Error>,
    >
    where
        A: RegisteredActor,
        Actors: HasActor<A, Index>,
        Identity: Meshed,
        Payload: Serialize + Send + Sync + 'static,
    {
        let mesh = Arc::clone(Identity::mesh(&self.mesh));
        let actor = resolve_topic_actor::<A, _>(&mesh, config.actor_name().cloned())
            .map_err(TopicPublishError::InvalidActorName)?;
        let termination = Actors::started(&self.actors).termination.clone();
        mesh.open_topic_publisher(topic, config, actor, termination)
            .await
    }

    /// Open an authorized, actor-scoped ephemeral [`TopicSubscriber`] bound to
    /// registered actor `A`'s lifecycle (`TOPIC-01..04`).
    ///
    /// # Errors
    ///
    /// Returns [`TopicSubscribeError`] if actor naming, authorization, or mesh declaration fails.
    pub async fn topic_subscriber<A, Payload, Index>(
        &self,
        topic: TopicName,
        config: TopicSubscriberConfig,
    ) -> Result<
        TopicSubscriber<Payload, <Identity as Meshed>::Id>,
        TopicSubscribeError<<<Identity as Meshed>::Id as MeshIdentity>::Error>,
    >
    where
        A: RegisteredActor,
        Actors: HasActor<A, Index>,
        Identity: Meshed,
        Payload: DeserializeOwned + Send + 'static,
    {
        let mesh = Arc::clone(Identity::mesh(&self.mesh));
        let actor = resolve_topic_actor::<A, _>(&mesh, config.actor_name().cloned())
            .map_err(TopicSubscribeError::InvalidActorName)?;
        let termination = Actors::started(&self.actors).termination.clone();
        mesh.open_ephemeral_topic_subscriber(TopicSubscriberOpenRequest {
            topic,
            config,
            actor,
            owner_termination: termination,
        })
        .await
    }

    /// Open an authorized, actor-scoped replayable [`TopicSubscriber`] seeded
    /// from `checkpoints` before Zenoh declaration (`TOPIC-01..05`).
    ///
    /// # Errors
    ///
    /// Returns [`TopicSubscribeError`] if checkpoint loading, authorization, or mesh declaration fails.
    pub async fn replayable_topic_subscriber<A, Payload, Index, Checkpoints>(
        &self,
        topic: TopicName,
        config: TopicSubscriberConfig,
        checkpoints: Arc<Checkpoints>,
    ) -> Result<
        TopicSubscriber<Payload, <Identity as Meshed>::Id, Checkpoints>,
        TopicSubscribeError<<<Identity as Meshed>::Id as MeshIdentity>::Error, Checkpoints::Error>,
    >
    where
        A: RegisteredActor,
        Actors: HasActor<A, Index>,
        Identity: Meshed,
        Payload: DeserializeOwned + Send + 'static,
        Checkpoints: TopicCheckpointPort,
    {
        let mesh = Arc::clone(Identity::mesh(&self.mesh));
        let actor = resolve_topic_actor::<A, _>(&mesh, config.actor_name().cloned())
            .map_err(TopicSubscribeError::InvalidActorName)?;
        let termination = Actors::started(&self.actors).termination.clone();
        mesh.open_replayable_topic_subscriber(
            TopicSubscriberOpenRequest {
                topic,
                config,
                actor,
                owner_termination: termination,
            },
            checkpoints,
        )
        .await
    }

    /// Query a publisher node's signed topic subscriber admission & replay gate
    /// (`B6`), evaluated on the publisher boundary via
    /// [`MeshIdentity::authorize_topic_subscribe`].
    ///
    /// # Errors
    ///
    /// Returns [`RemoteCallError`] if the peer is unreachable, denies admission, or times out.
    pub async fn request_topic_subscription_admission(
        &self,
        publisher: &NodeAid,
        topic: &TopicName,
        after_sequence: Option<u64>,
        timeout: Duration,
    ) -> Result<
        TopicSubscriptionAdmission,
        RemoteCallError<<<Identity as Meshed>::Id as MeshIdentity>::Error>,
    >
    where
        Identity: Meshed,
    {
        Arc::clone(Identity::mesh(&self.mesh))
            .request_topic_subscription_admission(publisher, topic, after_sequence, timeout)
            .await
    }

    /// Construct a wired Layer 3 [`TopicCapabilityService`] bound to registered
    /// actor `A` and delivery recipient `recipient` (`TOPIC-05`).
    ///
    /// # Errors
    ///
    /// Returns [`IdentityNameError`] if `actor_name` is invalid.
    pub fn topic_capability_service<A, P, Index>(
        &self,
        recipient: EstablishedRecipient<P>,
        actor_name: Option<ActorName>,
    ) -> Result<TopicCapabilityService<<Identity as Meshed>::Id, P>, IdentityNameError>
    where
        A: RegisteredActor,
        Actors: HasActor<A, Index>,
        Identity: Meshed,
        P: Protocol<Addr = MailAddr> + 'static,
        P::Msg: From<TopicEffectEvent> + Send + 'static,
    {
        let mesh = Arc::clone(Identity::mesh(&self.mesh));
        let actor = resolve_topic_actor::<A, _>(&mesh, actor_name)?;
        let termination = Actors::started(&self.actors).termination.clone();
        Ok(TopicCapabilityService::new_ephemeral(
            mesh,
            actor,
            termination,
            MailAddr::APPLICATION_ROOT,
            recipient,
        ))
    }

    /// Construct a wired Layer 3 replayable [`TopicCapabilityService`] backed
    /// by `checkpoints` and bound to registered actor `A` and `recipient`
    /// (`TOPIC-05`).
    ///
    /// # Errors
    ///
    /// Returns [`IdentityNameError`] if `actor_name` is invalid.
    pub fn replayable_topic_capability_service<A, P, Index, Checkpoints>(
        &self,
        recipient: EstablishedRecipient<P>,
        actor_name: Option<ActorName>,
        checkpoints: Arc<Checkpoints>,
    ) -> Result<TopicCapabilityService<<Identity as Meshed>::Id, P, Checkpoints>, IdentityNameError>
    where
        A: RegisteredActor,
        Actors: HasActor<A, Index>,
        Identity: Meshed,
        P: Protocol<Addr = MailAddr> + 'static,
        P::Msg: From<TopicEffectEvent<Checkpoints::Error>> + Send + 'static,
        Checkpoints: TopicCheckpointPort,
    {
        let mesh = Arc::clone(Identity::mesh(&self.mesh));
        let actor = resolve_topic_actor::<A, _>(&mesh, actor_name)?;
        let termination = Actors::started(&self.actors).termination.clone();
        Ok(TopicCapabilityService::new_replayable(
            mesh,
            actor,
            termination,
            MailAddr::APPLICATION_ROOT,
            recipient,
            checkpoints,
        ))
    }

    /// Build a Layer 3 [`ZenohOutboxTransport`] backed by this application's live mTLS mesh.
    #[must_use]
    pub fn outbox_transport<Resolver: OutboxPeerResolver>(
        &self,
        resolver: Resolver,
    ) -> ZenohOutboxTransport<<Identity as Meshed>::Id, Resolver>
    where
        Identity: Meshed,
    {
        ZenohOutboxTransport::new(Arc::clone(Identity::mesh(&self.mesh)), resolver)
    }

    /// Expose an inbound outbox delivery route on this application's live mTLS mesh.
    ///
    /// # Errors
    ///
    /// Returns [`MeshStartupError`] if the route key or Zenoh queryable declaration fails.
    pub async fn expose_outbox<R: OutboxResponder>(
        &self,
        family: &str,
        responder: R,
    ) -> Result<OutboxExposure<<Identity as Meshed>::Id>, MeshStartupError>
    where
        Identity: Meshed,
    {
        Identity::mesh(&self.mesh)
            .expose_outbox(family, responder)
            .await
    }

    /// Re-filter declared exposed protocols and republish the signed discovery advertisement.
    ///
    /// # Errors
    ///
    /// Returns [`MeshStartupError`] if signing or publishing the discovery advertisement fails.
    pub async fn republish_discovery(&self) -> Result<(), MeshStartupError>
    where
        Identity: Meshed,
    {
        Identity::mesh(&self.mesh).republish_discovery().await
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors: StartRegistrations, Store, Identity: AppIdentity>
    StartupContext<'_, Actors, Store, Identity>
{
    /// Construct a wired Layer 3 [`TopicCapabilityService`] bound to earlier
    /// registered actor `A` and delivery recipient `recipient` (`B1`, `TOPIC-05`).
    ///
    /// # Errors
    ///
    /// Returns [`IdentityNameError`] if `actor_name` is invalid.
    pub fn topic_capability_service<A, P, Index>(
        &self,
        recipient: EstablishedRecipient<P>,
        actor_name: Option<ActorName>,
    ) -> Result<TopicCapabilityService<<Identity as Meshed>::Id, P>, IdentityNameError>
    where
        A: RegisteredActor,
        Actors: HasActor<A, Index>,
        Identity: Meshed,
        P: Protocol<Addr = MailAddr> + 'static,
        P::Msg: From<TopicEffectEvent> + Send + 'static,
    {
        let mesh = Arc::clone(Identity::mesh(self.mesh));
        let actor = resolve_topic_actor::<A, _>(&mesh, actor_name)?;
        let termination = Actors::started(self.actors).termination.clone();
        Ok(TopicCapabilityService::new_ephemeral(
            mesh,
            actor,
            termination,
            MailAddr::APPLICATION_ROOT,
            recipient,
        ))
    }

    /// Build a Layer 3 [`ZenohOutboxTransport`] backed by this application's live mTLS mesh (`B1`).
    #[must_use]
    pub fn outbox_transport<Resolver: OutboxPeerResolver>(
        &self,
        resolver: Resolver,
    ) -> ZenohOutboxTransport<<Identity as Meshed>::Id, Resolver>
    where
        Identity: Meshed,
    {
        ZenohOutboxTransport::new(Arc::clone(Identity::mesh(self.mesh)), resolver)
    }
}
