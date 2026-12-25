//! Distributed topic publishers, subscribers, capability services, and outbox
//! mesh exposure on [`App`], [`RunningApp`], and [`StartupContext`] (`feature = "remote"`).

use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;
use std::sync::Arc;

use behavior::{EstablishedRecipient, Here, Inside, Protocol};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::actor::RegisteredActor;
use super::identity::AppIdentity;
use super::registration::{
    HasActor, RegistrationSlot, Registrations, StartFor, StartRegistrations, StartupRefusal,
};
use super::remote::{Meshed, resolve_topic_actor};
use super::{App, Custody, RunningApp, StartupContext};
use crate::address::MailAddr;
#[cfg(feature = "durable")]
use crate::durable::mnesis_port::StreamScope;
use crate::observe;
use crate::ports::identity::{ActorName, IdentityNameError, NodeAid, ScopedActorId};
use crate::ports::topic::{
    TopicCheckpointPort, TopicEffectEvent, TopicName, TopicPublisherConfig, TopicSubscriberConfig,
};
use crate::remote_adapter::{
    DeferredTopicGate, Exposure, Mesh, MeshIdentity, MeshStartupError, OutboxExposure,
    OutboxPeerResolver, OutboxResponder, RemoteCallError, TopicCapabilityService,
    TopicPublishError, TopicPublisher, TopicSubscribeError, TopicSubscriber,
    TopicSubscriberOpenRequest, TopicSubscriptionAdmission, ZenohOutboxTransport,
};
use crate::termination::Termination;

/// Startup deduplication key for a declaratively registered [`TopicPublisher`]
/// carrying `Payload` (enforced before startup begins).
pub struct TopicPublisherKey<Payload>(PhantomData<fn() -> Payload>);

/// Declarative distributed topic-publisher registration added via
/// [`App::topic_publisher`].
///
/// Opened during application startup (after the mesh opens and before
/// downstream `App::actor_with` registrations activate and before remote routes
/// are exposed), making `Arc<TopicPublisher<Payload, Id>>` available in
/// [`StartupContext::topic_publisher`] and [`RunningApp::registered_topic_publisher`].
pub struct TopicPublisherRegistration<Payload, Id: MeshIdentity> {
    topic: TopicName,
    config: TopicPublisherConfig,
    marker: PhantomData<fn() -> (Payload, Id)>,
}

impl<Payload, Id: MeshIdentity> fmt::Debug for TopicPublisherRegistration<Payload, Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TopicPublisherRegistration")
            .field("topic", &self.topic)
            .field("payload", &core::any::type_name::<Payload>())
            .finish_non_exhaustive()
    }
}

pub(crate) struct StartedTopicPublisher<Payload, Id: MeshIdentity> {
    pub(crate) publisher: Arc<TopicPublisher<Payload, Id>>,
    /// Deferred `TopicSubscriberGate::Verified` admission gate activated during
    /// [`PreparedApp::expose_mesh`](super::PreparedApp::expose_mesh).
    pub(crate) deferred_gate: Option<DeferredTopicGate>,
}

impl<Payload, Id> RegistrationSlot for TopicPublisherRegistration<Payload, Id>
where
    Payload: Serialize + Send + Sync + 'static,
    Id: MeshIdentity,
{
    type Key = TopicPublisherKey<Payload>;
    type Started = StartedTopicPublisher<Payload, Id>;

    fn has_deferred_topic_gate(started: &Self::Started) -> bool {
        started.deferred_gate.is_some()
    }

    async fn expose<ExposeId: MeshIdentity>(
        started: &Self::Started,
        mesh: &Arc<Mesh<ExposeId>>,
    ) -> Result<Option<Exposure>, MeshStartupError> {
        if let Some(gate) = &started.deferred_gate {
            gate.activate(mesh).await?;
        }
        Ok(None)
    }
}

impl<Payload, Older, Identity> StartFor<Identity>
    for (
        TopicPublisherRegistration<Payload, <Identity as Meshed>::Id>,
        Older,
    )
where
    Payload: Serialize + Send + Sync + 'static,
    Older: Registrations<Identity>,
    Identity: Meshed,
{
    fn check_entries(&self) -> Result<(), StartupRefusal> {
        let (_newest, older) = self;
        older.check_entries()?;
        Self::check_slot_static()
    }

    #[cfg(feature = "durable")]
    fn conflicting_eager_stream_scope(&self, scope: &StreamScope) -> Option<&'static str> {
        let (_newest, older) = self;
        older.conflicting_eager_stream_scope(scope)
    }

    #[cfg(feature = "durable")]
    fn needs_fault_withdrawal(&self) -> bool {
        let (_newest, older) = self;
        older.needs_fault_withdrawal()
    }

    async fn start_with_identity(
        self,
        custody: &mut Custody,
        mesh: &Identity::Running,
    ) -> Result<Self::Running, StartupRefusal> {
        let (newest, older) = self;
        let older_running = Box::pin(older.start_with_identity(custody, mesh)).await?;
        let live_mesh = Arc::clone(Identity::mesh(mesh));
        let actor_name = match newest.config.actor_name().cloned() {
            Some(name) => name,
            None => ActorName::try_from(Box::<str>::from(core::any::type_name::<Payload>()))
                .map_err(|cause| StartupRefusal::TopicPublisher {
                    topic: newest.topic.clone(),
                    error: Box::new(TopicPublishError::<
                        <<Identity as Meshed>::Id as MeshIdentity>::Error,
                    >::InvalidActorName(cause)),
                })?,
        };
        let scoped_actor = ScopedActorId {
            controller: live_mesh.controller_ref().clone(),
            name: actor_name,
        };
        let (_never_published, termination) = observe::pair::<Termination<MailAddr>>();
        let opened = live_mesh
            .open_topic_publisher_deferred::<Payload>(
                newest.topic.clone(),
                newest.config,
                scoped_actor,
                termination,
            )
            .await
            .map_err(|error| StartupRefusal::TopicPublisher {
                topic: newest.topic,
                error: Box::new(error),
            })?;
        Ok((
            StartedTopicPublisher {
                publisher: Arc::new(opened.publisher),
                deferred_gate: opened.gate,
            },
            older_running,
        ))
    }
}

/// Compile-time proof that an [`App`] declaratively registered a
/// [`TopicPublisher`] for `Payload` at position `Index`.
#[diagnostic::on_unimplemented(
    message = "topic publisher for `{Payload}` was not registered on this `App`",
    label = "`{Payload}` has no declarative `App::topic_publisher` registration",
    note = "register it with `.topic_publisher::<{Payload}>(topic, config)` before `actor_with` or `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads a started topic publisher out of the registration list"
)]
pub trait HasTopicPublisher<Payload, Id: MeshIdentity, Index>:
    SelectTopicPublisher<Payload, Id, Index>
{
}

impl<Payload, Id, Index, Actors> HasTopicPublisher<Payload, Id, Index> for Actors
where
    Payload: Serialize + Send + Sync + 'static,
    Id: MeshIdentity,
    Actors: SelectTopicPublisher<Payload, Id, Index>,
{
}

pub(crate) trait SelectTopicPublisher<Payload, Id: MeshIdentity, Index>:
    StartRegistrations
{
    fn started(running: &Self::Running) -> &StartedTopicPublisher<Payload, Id>;
}

impl<Payload, Id, Slot, Older> SelectTopicPublisher<Payload, Id, Here> for (Slot, Older)
where
    Payload: Serialize + Send + Sync + 'static,
    Id: MeshIdentity,
    Slot: RegistrationSlot<
            Key = TopicPublisherKey<Payload>,
            Started = StartedTopicPublisher<Payload, Id>,
        >,
    Older: StartRegistrations,
{
    fn started(running: &Self::Running) -> &StartedTopicPublisher<Payload, Id> {
        &running.0
    }
}

impl<Payload, Id, Index, Slot, Older> SelectTopicPublisher<Payload, Id, Inside<Index>>
    for (Slot, Older)
where
    Payload: Serialize + Send + Sync + 'static,
    Id: MeshIdentity,
    Slot: RegistrationSlot,
    Older: SelectTopicPublisher<Payload, Id, Index>,
{
    fn started(running: &Self::Running) -> &StartedTopicPublisher<Payload, Id> {
        Older::started(&running.1)
    }
}

/// Application builder extended with one declarative [`App::topic_publisher`].
pub type TopicPublisherApp<Payload, Actors, Store, Identity> = App<
    (
        TopicPublisherRegistration<Payload, <Identity as Meshed>::Id>,
        Actors,
    ),
    Store,
    Identity,
>;

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors, Store, Identity> App<Actors, Store, Identity>
where
    Actors: Registrations<Identity>,
    Identity: Meshed,
{
    /// Declaratively open an authorized distributed [`TopicPublisher`] during
    /// application startup — before later [`App::actor_with`] registrations
    /// activate and before any `.expose()` remote mesh route accepts traffic.
    ///
    /// Downstream actors retrieve the shared handle via
    /// [`StartupContext::topic_publisher`] and callers retrieve it via
    /// [`RunningApp::registered_topic_publisher`] or
    /// [`PreparedApp::registered_topic_publisher`](super::PreparedApp::registered_topic_publisher).
    pub fn topic_publisher<Payload>(
        self,
        topic: TopicName,
        config: TopicPublisherConfig,
    ) -> TopicPublisherApp<Payload, Actors, Store, Identity>
    where
        Payload: Serialize + Send + Sync + 'static,
    {
        App {
            actors: (
                TopicPublisherRegistration {
                    topic,
                    config,
                    marker: PhantomData,
                },
                self.actors,
            ),
            store: self.store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
        }
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors: StartRegistrations, Store, Identity: AppIdentity> RunningApp<Actors, Store, Identity> {
    /// Obtain a declaratively registered [`TopicPublisher`] opened during startup
    /// via [`App::topic_publisher`].
    #[must_use]
    pub fn registered_topic_publisher<Payload, Index>(
        &self,
    ) -> Arc<TopicPublisher<Payload, <Identity as Meshed>::Id>>
    where
        Identity: Meshed,
        Payload: Serialize + Send + Sync + 'static,
        Actors: HasTopicPublisher<Payload, <Identity as Meshed>::Id, Index>,
    {
        Arc::clone(
            &<Actors as SelectTopicPublisher<Payload, <Identity as Meshed>::Id, Index>>::started(
                &self.actors,
            )
            .publisher,
        )
    }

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
    /// Obtain a declaratively registered [`TopicPublisher`] opened before this
    /// actor started via [`App::topic_publisher`].
    #[must_use]
    pub fn topic_publisher<Payload, Index>(
        &self,
    ) -> Arc<TopicPublisher<Payload, <Identity as Meshed>::Id>>
    where
        Identity: Meshed,
        Payload: Serialize + Send + Sync + 'static,
        Actors: HasTopicPublisher<Payload, <Identity as Meshed>::Id, Index>,
    {
        Arc::clone(
            &<Actors as SelectTopicPublisher<Payload, <Identity as Meshed>::Id, Index>>::started(
                self.actors,
            )
            .publisher,
        )
    }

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

    /// Construct a wired Layer 3 replayable [`TopicCapabilityService`] backed by
    /// `checkpoints` and bound to earlier registered actor `A` and `recipient`
    /// (`B1`, `TOPIC-05`).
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
        let mesh = Arc::clone(Identity::mesh(self.mesh));
        let actor = resolve_topic_actor::<A, _>(&mesh, actor_name)?;
        let termination = Actors::started(self.actors).termination.clone();
        Ok(TopicCapabilityService::new_replayable(
            mesh,
            actor,
            termination,
            MailAddr::APPLICATION_ROOT,
            recipient,
            checkpoints,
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
