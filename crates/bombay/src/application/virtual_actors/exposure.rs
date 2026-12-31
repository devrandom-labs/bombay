//! Key-routed mesh exposure of virtual actor families (`B4`, `B15`).

use core::hash::Hash;

use behavior::Protocol;

use super::{
    DefaultVirtualFactory, VirtualActorFactory, VirtualActors, VirtualActorsKey, VirtualActorsSpec,
    VirtualEntityBehavior,
};
use crate::address::MailAddr;
use crate::application::actor::{ActorRef, BehaviorOf, ProtocolOf, RegisteredActor};
use crate::application::mesh_identity::{HasIdentity, OpenedMesh};
use crate::application::registration::{EntryKey, Registration, StartEntry, StartupRefusal};
use crate::application::remote::{KeyedActorTarget, KeyedRemoteActor};
use crate::application::{Custody, actor_name};
use crate::remote_adapter::{ExposedProtocol, ExposureReach, MeshIdentity};

impl<Actor, Key, Factory> KeyedActorTarget<Actor, Key> for VirtualActors<Actor, Key, Factory>
where
    Factory: VirtualActorFactory<Actor, Key>,
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    BehaviorOf<Actor>: VirtualEntityBehavior,
{
    fn for_key(&self, key: Key) -> ActorRef<Actor> {
        Self::for_key(self, &key)
    }
}

/// Key-routed remote exposure for a [`VirtualActorsSpec`] virtual actor family (`B4`, `B15`).
#[derive(Debug)]
pub struct ExposedVirtualActors<Actor, Key, Factory = DefaultVirtualFactory<Actor>> {
    registration: VirtualActorsSpec<Actor, Key, Factory>,
    reach: ExposureReach,
}

impl<Actor, Key, Factory> VirtualActorsSpec<Actor, Key, Factory> {
    /// Expose this virtual keyed actor family on the mesh, routing each verified
    /// remote call by its `#[bombay(route_key)]` parameter to an isolated per-key
    /// actor activation (`B4`, `B15`).
    pub fn expose_keyed(self) -> ExposedVirtualActors<Actor, Key, Factory>
    where
        Actor: KeyedRemoteActor<RouteKey = Key>,
        Key: Ord + Hash + Clone + Send + Sync + 'static,
    {
        ExposedVirtualActors {
            registration: self,
            reach: ExposureReach::Cluster,
        }
    }

    /// [`expose_keyed`](Self::expose_keyed), and also let nodes of other meshes that
    /// [`dial`](crate::RunningApp::dial) this one call it.
    pub fn expose_keyed_federated(self) -> ExposedVirtualActors<Actor, Key, Factory>
    where
        Actor: KeyedRemoteActor<RouteKey = Key>,
        Key: Ord + Hash + Clone + Send + Sync + 'static,
    {
        ExposedVirtualActors {
            registration: self,
            reach: ExposureReach::Federated,
        }
    }
}

impl<Actor, Key, Factory, Id> Registration<HasIdentity<Id>>
    for ExposedVirtualActors<Actor, Key, Factory>
where
    Id: MeshIdentity,
    Actor: KeyedRemoteActor<RouteKey = Key>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    Factory: VirtualActorFactory<Actor, Key>,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg = Actor::Call>,
    BehaviorOf<Actor>: VirtualEntityBehavior,
    VirtualActorsSpec<Actor, Key, Factory>:
        StartEntry<HasIdentity<Id>, Started = VirtualActors<Actor, Key, Factory>>,
{
    type Started = VirtualActors<Actor, Key, Factory>;
}

impl<Actor, Key, Factory, Id> StartEntry<HasIdentity<Id>>
    for ExposedVirtualActors<Actor, Key, Factory>
where
    Id: MeshIdentity,
    Actor: KeyedRemoteActor<RouteKey = Key>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    Factory: VirtualActorFactory<Actor, Key>,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg = Actor::Call>,
    BehaviorOf<Actor>: VirtualEntityBehavior,
    VirtualActorsSpec<Actor, Key, Factory>:
        StartEntry<HasIdentity<Id>, Started = VirtualActors<Actor, Key, Factory>>,
{
    fn keys() -> Vec<EntryKey> {
        vec![EntryKey::of::<VirtualActorsKey<Actor, Key>>()]
    }

    fn check(&self) -> Result<(), StartupRefusal> {
        self.registration.check()
    }

    async fn start(
        self,
        custody: &mut Custody,
        opened: &mut OpenedMesh<Id>,
    ) -> Result<Self::Started, StartupRefusal> {
        opened.claim_protocol(Actor::PROTOCOL, actor_name::<Actor>())?;
        let family = self.registration.start(custody, opened).await?;
        let exposed = ExposedProtocol {
            name: Actor::PROTOCOL,
            schema_version: Actor::SCHEMA_VERSION,
            reach: self.reach,
        };
        opened.expose_when_ready(exposed, family.clone())?;
        Ok(family)
    }
}
