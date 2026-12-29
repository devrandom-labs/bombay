//! Distributed topic publishers, subscribers and capability services of an application
//! (`feature = "remote"`).

use core::any::TypeId;
use core::fmt;
use core::marker::PhantomData;
use std::sync::Arc;

use behavior::{EstablishedRecipient, Protocol};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::watch;

use super::actor::{ActorRef, RegisteredActor};
use super::custody::ActorTerminations;
use super::mesh_identity::{HasIdentity, OpenedMesh};
use super::registration::{EntryKey, Registration, StartEntry, StartupError, StartupRefusal};
use super::remote::resolve_topic_actor;
use super::store_state::ApplicationStore;
use super::{Custody, OpenApp, actor_name};
use crate::address::MailAddr;
use crate::observe::{self, Observation};
use crate::ports::identity::{ActorName, IdentityNameError, ScopedActorId};
use crate::ports::topic::{
    TopicCheckpointPort, TopicEffectEvent, TopicName, TopicPublisherConfig, TopicSubscriberConfig,
};
use crate::remote_adapter::{
    Mesh, MeshIdentity, TopicCapabilityService, TopicPublishError, TopicPublisher,
    TopicSubscribeError, TopicSubscriber, TopicSubscriberOpenRequest,
};
use crate::termination::Termination;

/// What an application deduplicates by: one publisher for each `Payload`.
pub(crate) struct TopicPublisherKey<Payload>(PhantomData<fn() -> Payload>);

/// A publisher that lives as long as the application, see [`OpenApp::topic_publisher`].
pub(super) struct ApplicationPublisher<Payload> {
    topic: TopicName,
    config: TopicPublisherConfig,
    payload: PhantomData<fn() -> Payload>,
}

impl<Payload> ApplicationPublisher<Payload> {
    pub(super) const fn new(topic: TopicName, config: TopicPublisherConfig) -> Self {
        Self {
            topic,
            config,
            payload: PhantomData,
        }
    }
}

impl<Payload, Id> Registration<HasIdentity<Id>> for ApplicationPublisher<Payload>
where
    Payload: Serialize + Send + Sync + 'static,
    Id: MeshIdentity,
{
    type Started = Arc<TopicPublisher<Payload, Id>>;
}

impl<Payload, Id> StartEntry<HasIdentity<Id>> for ApplicationPublisher<Payload>
where
    Payload: Serialize + Send + Sync + 'static,
    Id: MeshIdentity,
{
    fn keys() -> Vec<EntryKey> {
        vec![EntryKey::of::<TopicPublisherKey<Payload>>()]
    }

    async fn start(
        self,
        _custody: &mut Custody,
        opened: &mut OpenedMesh<Id>,
    ) -> Result<Self::Started, StartupRefusal> {
        let mesh = Arc::clone(opened.mesh());
        let actor_name = match self.config.actor_name().cloned() {
            Some(name) => name,
            None => ActorName::try_from(Box::<str>::from(core::any::type_name::<Payload>()))
                .map_err(|cause| StartupRefusal::TopicPublisher {
                    topic: self.topic.clone(),
                    error: Box::new(TopicPublishError::<Id::Error>::InvalidActorName(cause)),
                })?,
        };
        let scoped_actor = ScopedActorId {
            controller: mesh.controller_ref().clone(),
            name: actor_name,
        };
        let (_never_published, termination) = observe::pair::<Termination<MailAddr>>();
        let published = mesh
            .open_topic_publisher_deferred::<Payload>(
                self.topic.clone(),
                self.config,
                scoped_actor,
                termination,
            )
            .await
            .map_err(|error| StartupRefusal::TopicPublisher {
                topic: self.topic,
                error: Box::new(error),
            })?;
        if let Some(gate) = published.gate {
            opened.open_gate_when_ready(gate);
        }
        Ok(Arc::new(published.publisher))
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's store"
)]
impl<StoreState: ApplicationStore, Id: MeshIdentity> OpenApp<StoreState, HasIdentity<Id>> {
    /// Open an authorized publisher that lives as long as the application, to hand to the
    /// actors that publish through it.
    ///
    /// A verified topic opens its admission gate with the exposed routes, in
    /// [`Self::ready`]. An application opens one such publisher for each `Payload`.
    ///
    /// # Errors
    /// As [`Self::actor`], and [`StartupError::TopicPublisher`] when naming, authorization or
    /// the declaration of the publisher fails.
    pub async fn topic_publisher<Payload>(
        &mut self,
        topic: TopicName,
        config: TopicPublisherConfig,
    ) -> Result<Arc<TopicPublisher<Payload, Id>>, StartupError>
    where
        Payload: Serialize + Send + Sync + 'static,
    {
        self.start(ApplicationPublisher::new(topic, config)).await
    }

    /// The topic handles that end with one of this application's actors.
    ///
    /// Take it before [`Self::ready`]: a [`RunningApp`](super::RunningApp) does not name its
    /// identity provider. It stays valid while the application runs, and also covers actors
    /// started after it was taken.
    #[must_use]
    pub fn topics(&self) -> MeshTopics<Id> {
        MeshTopics {
            mesh: Arc::clone(self.opened.mesh()),
            owners: self.started().map_or_else(
                || watch::channel(ActorTerminations::new()).1,
                |started| started.custody.actor_terminations(),
            ),
        }
    }
}

/// Opens topic publishers and subscribers that end with the actor owning them; see
/// [`OpenApp::topics`].
pub struct MeshTopics<Id: MeshIdentity> {
    mesh: Arc<Mesh<Id>>,
    owners: watch::Receiver<ActorTerminations>,
}

impl<Id: MeshIdentity> Clone for MeshTopics<Id> {
    fn clone(&self) -> Self {
        Self {
            mesh: Arc::clone(&self.mesh),
            owners: self.owners.clone(),
        }
    }
}

impl<Id: MeshIdentity> fmt::Debug for MeshTopics<Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MeshTopics")
            .field("node", self.mesh.identity().node_aid())
            .finish_non_exhaustive()
    }
}

/// Why a [`TopicCapabilityService`] was not built.
#[derive(Debug, thiserror::Error)]
pub enum TopicServiceError {
    /// The owning actor was not started by this application.
    #[error("actor `{actor}` owns no topic handle: this application did not start it")]
    UnknownOwner {
        /// The actor's type name.
        actor: &'static str,
    },
    /// The actor's name in the mesh is invalid.
    #[error("topic capability service actor name is invalid: {0:?}")]
    InvalidActorName(IdentityNameError),
}

impl<Id: MeshIdentity> MeshTopics<Id> {
    fn termination_of<A: RegisteredActor>(&self) -> Option<Observation<Termination<MailAddr>>> {
        self.owners.borrow().get(&TypeId::of::<A>()).cloned()
    }

    /// Open an authorized distributed [`TopicPublisher`] that ends with `owner`
    /// (`TOPIC-01`, `TOPIC-02`, `TOPIC-04`).
    ///
    /// # Errors
    /// Returns [`TopicPublishError`] if actor naming, authorization, or mesh declaration
    /// fails, or if this application did not start `owner`.
    pub async fn publisher<A, Payload>(
        &self,
        _owner: &ActorRef<A>,
        topic: TopicName,
        config: TopicPublisherConfig,
    ) -> Result<TopicPublisher<Payload, Id>, TopicPublishError<Id::Error>>
    where
        A: RegisteredActor,
        Payload: Serialize + Send + Sync + 'static,
    {
        let actor = resolve_topic_actor::<A, _>(&self.mesh, config.actor_name().cloned())
            .map_err(TopicPublishError::InvalidActorName)?;
        let termination =
            self.termination_of::<A>()
                .ok_or_else(|| TopicPublishError::UnknownOwner {
                    actor: actor_name::<A>(),
                })?;
        Arc::clone(&self.mesh)
            .open_topic_publisher(topic, config, actor, termination)
            .await
    }

    /// Open an authorized ephemeral [`TopicSubscriber`] that ends with `owner`
    /// (`TOPIC-01..04`).
    ///
    /// # Errors
    /// Returns [`TopicSubscribeError`] if actor naming, authorization, or mesh declaration
    /// fails, or if this application did not start `owner`.
    pub async fn subscriber<A, Payload>(
        &self,
        _owner: &ActorRef<A>,
        topic: TopicName,
        config: TopicSubscriberConfig,
    ) -> Result<TopicSubscriber<Payload, Id>, TopicSubscribeError<Id::Error>>
    where
        A: RegisteredActor,
        Payload: DeserializeOwned + Send + 'static,
    {
        let actor = resolve_topic_actor::<A, _>(&self.mesh, config.actor_name().cloned())
            .map_err(TopicSubscribeError::InvalidActorName)?;
        let owner_termination =
            self.termination_of::<A>()
                .ok_or_else(|| TopicSubscribeError::UnknownOwner {
                    actor: actor_name::<A>(),
                })?;
        Arc::clone(&self.mesh)
            .open_ephemeral_topic_subscriber(TopicSubscriberOpenRequest {
                topic,
                config,
                actor,
                owner_termination,
            })
            .await
    }

    /// Open an authorized replayable [`TopicSubscriber`] that ends with `owner`, seeded from
    /// `checkpoints` before Zenoh declaration (`TOPIC-01..05`).
    ///
    /// # Errors
    /// Returns [`TopicSubscribeError`] if checkpoint loading, authorization, or mesh
    /// declaration fails, or if this application did not start `owner`.
    pub async fn replayable_subscriber<A, Payload, Checkpoints>(
        &self,
        _owner: &ActorRef<A>,
        topic: TopicName,
        config: TopicSubscriberConfig,
        checkpoints: Arc<Checkpoints>,
    ) -> Result<
        TopicSubscriber<Payload, Id, Checkpoints>,
        TopicSubscribeError<Id::Error, Checkpoints::Error>,
    >
    where
        A: RegisteredActor,
        Payload: DeserializeOwned + Send + 'static,
        Checkpoints: TopicCheckpointPort,
    {
        let actor = resolve_topic_actor::<A, _>(&self.mesh, config.actor_name().cloned())
            .map_err(TopicSubscribeError::InvalidActorName)?;
        let owner_termination =
            self.termination_of::<A>()
                .ok_or_else(|| TopicSubscribeError::UnknownOwner {
                    actor: actor_name::<A>(),
                })?;
        Arc::clone(&self.mesh)
            .open_replayable_topic_subscriber(
                TopicSubscriberOpenRequest {
                    topic,
                    config,
                    actor,
                    owner_termination,
                },
                checkpoints,
            )
            .await
    }

    fn service_owner<A: RegisteredActor>(
        &self,
        name: Option<ActorName>,
    ) -> Result<ServiceOwner, TopicServiceError> {
        Ok(ServiceOwner {
            actor: resolve_topic_actor::<A, _>(&self.mesh, name)
                .map_err(TopicServiceError::InvalidActorName)?,
            termination: self.termination_of::<A>().ok_or_else(|| {
                TopicServiceError::UnknownOwner {
                    actor: actor_name::<A>(),
                }
            })?,
        })
    }

    /// Construct a Layer 3 [`TopicCapabilityService`] that ends with `owner` and delivers to
    /// `recipient` (`B1`, `TOPIC-05`).
    ///
    /// # Errors
    /// Returns [`TopicServiceError`].
    pub fn capability_service<A, P>(
        &self,
        _owner: &ActorRef<A>,
        recipient: EstablishedRecipient<P>,
        name: Option<ActorName>,
    ) -> Result<TopicCapabilityService<Id, P>, TopicServiceError>
    where
        A: RegisteredActor,
        P: Protocol<Addr = MailAddr> + 'static,
        P::Msg: From<TopicEffectEvent> + Send + 'static,
    {
        let ServiceOwner { actor, termination } = self.service_owner::<A>(name)?;
        Ok(TopicCapabilityService::new_ephemeral(
            Arc::clone(&self.mesh),
            actor,
            termination,
            MailAddr::APPLICATION_ROOT,
            recipient,
        ))
    }

    /// Construct a Layer 3 replayable [`TopicCapabilityService`] backed by `checkpoints`
    /// that ends with `owner` and delivers to `recipient` (`B1`, `TOPIC-05`).
    ///
    /// # Errors
    /// Returns [`TopicServiceError`].
    pub fn replayable_capability_service<A, P, Checkpoints>(
        &self,
        _owner: &ActorRef<A>,
        recipient: EstablishedRecipient<P>,
        name: Option<ActorName>,
        checkpoints: Arc<Checkpoints>,
    ) -> Result<TopicCapabilityService<Id, P, Checkpoints>, TopicServiceError>
    where
        A: RegisteredActor,
        P: Protocol<Addr = MailAddr> + 'static,
        P::Msg: From<TopicEffectEvent<Checkpoints::Error>> + Send + 'static,
        Checkpoints: TopicCheckpointPort,
    {
        let ServiceOwner { actor, termination } = self.service_owner::<A>(name)?;
        Ok(TopicCapabilityService::new_replayable(
            Arc::clone(&self.mesh),
            actor,
            termination,
            MailAddr::APPLICATION_ROOT,
            recipient,
            checkpoints,
        ))
    }
}

struct ServiceOwner {
    actor: ScopedActorId,
    termination: Observation<Termination<MailAddr>>,
}
