//! Key-routed mesh exposure of virtual actor families (`B4`, `B15`).

use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;
use core::num::NonZeroU64;
use std::sync::Arc;

use behavior::Protocol;
use behavior_actors::StopOnShutdown;

use super::{
    DefaultVirtualFactory, StartedVirtualActors, VirtualActors, VirtualActorsKey,
    VirtualActorsSpec, VirtualEntityBehavior,
};
use crate::address::MailAddr;
use crate::application::Custody;
use crate::application::actor::{ActorRef, BehaviorOf, ProtocolOf, RegisteredActor};
use crate::application::registration::{Registration, StartEntry, StartupRefusal};
use crate::application::remote::{
    ExposedRegistration, KeyedActorTarget, KeyedDispatcher, KeyedRemoteActor, Meshed,
};
use crate::application::remote_refs::RemoteProtocol;
use crate::remote_adapter::{Exposure, Mesh, MeshIdentity, MeshStartupError};

impl<Actor, Key> KeyedActorTarget<Actor, Key> for VirtualActors<Actor, Key>
where
    Actor: RegisteredActor,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    StopOnShutdown<BehaviorOf<Actor>>: VirtualEntityBehavior<ProtocolOf<Actor>>,
{
    fn for_key(&self, key: Key) -> ActorRef<Actor> {
        Self::for_key(self, &key)
    }
}

/// Key-routed remote exposure for a [`VirtualActorsSpec`] virtual actor family (`B4`, `B15`).
#[derive(Debug)]
pub struct ExposedVirtualActors<Actor, Key, Factory = DefaultVirtualFactory<Actor>> {
    registration: VirtualActorsSpec<Actor, Key, Factory>,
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
        ExposedVirtualActors { registration: self }
    }
}

impl<Actor, Key, Factory, Store, Identity> Registration<Store, Identity, ExposedRegistration>
    for ExposedVirtualActors<Actor, Key, Factory>
where
    Actor: KeyedRemoteActor<RouteKey = Key>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg = Actor::Call>,
    StopOnShutdown<BehaviorOf<Actor>>: VirtualEntityBehavior<ProtocolOf<Actor>>,
    VirtualActorsSpec<Actor, Key, Factory>:
        StartEntry<Key = VirtualActorsKey<Actor, Key>, Started = StartedVirtualActors<Actor, Key>>,
    Identity: Meshed,
{
    type Entry = Self;

    fn entry(self, _store: &Store) -> Self {
        self
    }
}

impl<Actor, Key, Factory> StartEntry for ExposedVirtualActors<Actor, Key, Factory>
where
    Actor: KeyedRemoteActor<RouteKey = Key>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg = Actor::Call>,
    StopOnShutdown<BehaviorOf<Actor>>: VirtualEntityBehavior<ProtocolOf<Actor>>,
    VirtualActorsSpec<Actor, Key, Factory>:
        StartEntry<Key = VirtualActorsKey<Actor, Key>, Started = StartedVirtualActors<Actor, Key>>,
{
    type Key = VirtualActorsKey<Actor, Key>;
    type Started = StartedVirtualActors<Actor, Key>;

    fn check(&self) -> Result<(), StartupRefusal> {
        StartEntry::check(&self.registration)
    }

    fn exposed_protocol() -> Option<&'static str> {
        Some(<Actor as RemoteProtocol>::PROTOCOL)
    }

    fn exposed_schema_version() -> NonZeroU64 {
        <Actor as RemoteProtocol>::SCHEMA_VERSION
    }

    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<StartedVirtualActors<Actor, Key>, StartupRefusal>> + Send + '_
    {
        StartEntry::start(self.registration, custody)
    }

    async fn expose<Id: MeshIdentity>(
        started: &StartedVirtualActors<Actor, Key>,
        mesh: &Arc<Mesh<Id>>,
    ) -> Result<Option<Exposure>, MeshStartupError> {
        let responder = KeyedDispatcher::<Actor, _> {
            target: VirtualActors::from_started(started),
            actor: PhantomData,
        };
        mesh.expose(<Actor as RemoteProtocol>::PROTOCOL, responder)
            .await
            .map(Some)
    }
}
