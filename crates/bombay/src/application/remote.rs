//! Exposed actors and typed references to actors on peer nodes, with `remote`.

use core::future::Future;
use core::hash::Hash;

use behavior::Protocol;

use super::actor::{
    ActorRef, BehaviorOf, LocalCallError, LocalClient, MethodCalls, ProtocolOf, RegisteredActor,
};
use super::batch_pool::BatchPooled;
use super::keyed_pool::{KeyedPoolRef, KeyedPooled};
use super::mesh_identity::{HasIdentity, OpenedMesh};
use super::pool::FairPooled;
use super::rate_limited::RateLimited;
use super::registration::{
    ActorRegistration, EntryKey, Registration, StartEntry, StartRegistration, StartupRefusal,
};
use super::remote_refs::{RemoteFanOutProtocol, RemoteProtocol};
use super::remote_topic_actor::TopicActor;
use super::virtual_actors::{VirtualActorFactory, VirtualActors, VirtualEntityBehavior};
use super::{Custody, PeriodicActor, Pooled, Supervised, actor_name};
use crate::address::MailAddr;
use crate::ports::identity::{ActorName, IdentityNameError, OperationPermission, ScopedActorId};
use crate::ports::topic::TopicCheckpointPort;
use crate::remote_adapter::{
    CallOutput, ExposedProtocol, ExposureReach, InboundCall, Mesh, MeshIdentity,
    OperationMutability, Responder, ResponderFailure,
};

/// Why an exposed actor did not answer a verified call; the caller sees uncertainty.
#[derive(Debug, thiserror::Error)]
pub enum DispatchError {
    /// The actor has no remote method of this name.
    #[error("the actor has no remote method `{0}`")]
    UnknownMethod(Box<str>),
    /// The arguments do not decode as the method's JSON arguments.
    #[error("the call arguments did not decode")]
    Arguments(#[source] serde_json::Error),
    /// The arguments do not decode as the method's binary arguments (`B12`).
    #[error("the binary call arguments did not decode")]
    BinaryArguments(#[source] crate::remote_adapter::BinaryWireError),
    /// The method's JSON output did not encode.
    #[error("the method output did not encode")]
    Output(#[source] serde_json::Error),
    /// The method's binary output did not encode (`B12`).
    #[error("the binary method output did not encode")]
    BinaryOutput(#[source] crate::remote_adapter::BinaryWireError),
    /// The local actor did not answer the call.
    #[error("the local actor did not answer the call")]
    Local(#[from] LocalCallError),
}

impl DispatchError {
    /// Only a pool that shed the call proves the method never ran here.
    const fn failure(&self) -> ResponderFailure {
        match self {
            Self::Local(local) if local.is_overloaded() => ResponderFailure::Overloaded,
            Self::UnknownMethod(_)
            | Self::Arguments(_)
            | Self::BinaryArguments(_)
            | Self::Output(_)
            | Self::BinaryOutput(_)
            | Self::Local(_) => ResponderFailure::Unproven,
        }
    }
}

/// An actor whose methods peers on the mesh can call.
///
/// `#[bombay::actor(remote)]` implements this trait: arguments and outputs
/// travel as JSON, so each must implement `serde::Serialize` and
/// `serde::Deserialize`. Register the actor with `app.actor(actor.expose())`
/// on an application with an identity; peers reach it with
/// [`RunningApp::remote`](super::RunningApp::remote).
///
/// Every `&self` / `&mut self` method of the `#[bombay::actor(remote)]` impl
/// is callable by every verified peer, whatever its Rust visibility; keep
/// private helpers in a separate `impl` block. Two exposed actors of one
/// application cannot share a [`PROTOCOL`](RemoteProtocol::PROTOCOL).
pub trait RemoteActor: RemoteProtocol + RegisteredActor {
    /// Run one verified call on the local actor and encode its output.
    fn dispatch(
        actor: &ActorRef<Self>,
        call: InboundCall,
    ) -> impl Future<Output = Result<CallOutput, DispatchError>> + Send + '_;

    /// Make this actor callable by peers once registered.
    fn expose(self) -> Exposed<Self> {
        Exposed::to(self, ExposureReach::Cluster)
    }

    /// [`expose`](Self::expose) it, and also let nodes of other meshes that
    /// [`dial`](super::RunningApp::dial) this one call it.
    fn expose_federated(self) -> Exposed<Self> {
        Exposed::to(self, ExposureReach::Federated)
    }
}

/// A [`RemoteActor`] projecting a compile-time read-only fan-out client (`QUERY-01`).
///
/// Implemented automatically by `#[bombay::actor(remote)]`.
pub trait RemoteFanOutActor: RemoteActor + RemoteFanOutProtocol {}

/// A registration whose actor peers can call; see [`RemoteActor::expose`].
#[derive(Debug)]
pub struct Exposed<R> {
    registration: R,
    reach: ExposureReach,
}

impl<R> Exposed<R> {
    const fn to(registration: R, reach: ExposureReach) -> Self {
        Self {
            registration,
            reach,
        }
    }
}

/// How peers name actor `A`.
const fn exposed_protocol<A: RemoteProtocol>(reach: ExposureReach) -> ExposedProtocol {
    ExposedProtocol {
        name: A::PROTOCOL,
        schema_version: A::SCHEMA_VERSION,
        reach,
    }
}

impl<A> Pooled<A> {
    /// Make this worker pool callable by peers once registered; each call
    /// reaches one worker.
    pub fn expose(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed::to(self, ExposureReach::Cluster)
    }

    /// [`expose`](Self::expose) it, and also let nodes of other meshes that
    /// [`dial`](super::RunningApp::dial) this one call it.
    pub fn expose_federated(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed::to(self, ExposureReach::Federated)
    }
}

impl<A, Select> FairPooled<A, Select> {
    /// Make this fair worker pool callable by peers once registered.
    pub fn expose(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed::to(self, ExposureReach::Cluster)
    }

    /// [`expose`](Self::expose) it, and also let nodes of other meshes that
    /// [`dial`](super::RunningApp::dial) this one call it.
    pub fn expose_federated(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed::to(self, ExposureReach::Federated)
    }
}

impl<A> BatchPooled<A> {
    /// Make this batching worker pool callable by peers once registered.
    pub fn expose(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed::to(self, ExposureReach::Cluster)
    }

    /// [`expose`](Self::expose) it, and also let nodes of other meshes that
    /// [`dial`](super::RunningApp::dial) this one call it.
    pub fn expose_federated(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed::to(self, ExposureReach::Federated)
    }
}

impl<Target, Select> RateLimited<Target, Select> {
    /// Make this rate-limited actor callable by peers once registered. A
    /// throttled peer receives the authenticated `RemoteCallError::Overloaded`.
    #[allow(
        private_bounds,
        reason = "only the runtime starts registrations; applications choose among the provided registration kinds"
    )]
    pub fn expose(self) -> Exposed<Self>
    where
        Target: StartRegistration<Actor: RemoteActor>,
    {
        Exposed::to(self, ExposureReach::Cluster)
    }

    /// [`expose`](Self::expose) it, and also let nodes of other meshes that
    /// [`dial`](super::RunningApp::dial) this one call it.
    #[allow(
        private_bounds,
        reason = "only the runtime starts registrations; applications choose among the provided registration kinds"
    )]
    pub fn expose_federated(self) -> Exposed<Self>
    where
        Target: StartRegistration<Actor: RemoteActor>,
    {
        Exposed::to(self, ExposureReach::Federated)
    }
}

impl<A> Supervised<A> {
    /// Make this supervised actor callable by peers once registered.
    pub fn expose(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed::to(self, ExposureReach::Cluster)
    }

    /// [`expose`](Self::expose) it, and also let nodes of other meshes that
    /// [`dial`](super::RunningApp::dial) this one call it.
    pub fn expose_federated(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed::to(self, ExposureReach::Federated)
    }
}

impl<A, Tick> PeriodicActor<A, Tick> {
    /// Make this periodic actor callable by peers once registered.
    pub fn expose(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed::to(self, ExposureReach::Cluster)
    }

    /// [`expose`](Self::expose) it, and also let nodes of other meshes that
    /// [`dial`](super::RunningApp::dial) this one call it.
    pub fn expose_federated(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed::to(self, ExposureReach::Federated)
    }
}

impl<A, Payload, OnMessage, Checkpoints: TopicCheckpointPort, OnNotice>
    TopicActor<A, Payload, OnMessage, Checkpoints, OnNotice>
{
    /// Make this topic actor callable by peers once registered.
    pub fn expose(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed::to(self, ExposureReach::Cluster)
    }

    /// [`expose`](Self::expose) it, and also let nodes of other meshes that
    /// [`dial`](super::RunningApp::dial) this one call it.
    pub fn expose_federated(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed::to(self, ExposureReach::Federated)
    }
}

/// Key-routed local actor family (`KeyedPoolRef` or `VirtualActors`) capable of
/// projecting an [`ActorRef<Actor>`] for a decoded [`KeyedRemoteActor::RouteKey`] (`B4`, `B15`).
pub trait KeyedActorTarget<Actor: RegisteredActor, Key>: Send + Sync {
    /// Project an [`ActorRef<Actor>`] targeting `key`.
    fn for_key(&self, key: Key) -> ActorRef<Actor>;
}

impl<Actor, Key> KeyedActorTarget<Actor, Key> for KeyedPoolRef<Actor, Key>
where
    Actor: MethodCalls + RegisteredActor,
    ProtocolOf<Actor>: Protocol<Msg = Actor::Call>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
{
    fn for_key(&self, key: Key) -> ActorRef<Actor> {
        Self::for_key(self, key)
    }
}

/// A [`RemoteActor`] whose methods each declare `#[bombay(route_key)]` so inbound
/// remote calls route directly into a [`KeyedPooled`] shard or [`VirtualActors`](super::VirtualActors) (`B4`, `B15`).
pub trait KeyedRemoteActor: RemoteActor + MethodCalls {
    /// Concrete partition key extracted from inbound method arguments.
    type RouteKey: Ord + Hash + Clone + Send + Sync + 'static;

    /// Decode an authenticated inbound call, extract [`Self::RouteKey`], and
    /// dispatch onto `target.for_key(key)`.
    fn dispatch_keyed<Target>(
        target: &Target,
        call: InboundCall,
    ) -> impl Future<Output = Result<CallOutput, DispatchError>> + Send + '_
    where
        Target: KeyedActorTarget<Self, Self::RouteKey>;
}

/// Key-routed remote exposure for a [`KeyedPooled`] actor (`B4`).
#[derive(Debug)]
pub struct ExposedKeyed<Actor, Key> {
    registration: KeyedPooled<Actor, Key>,
    reach: ExposureReach,
}

impl<Actor, Key> KeyedPooled<Actor, Key> {
    /// Expose this keyed worker pool on the mesh, routing each verified call
    /// by its `#[bombay(route_key)]` parameter (`B4`).
    pub fn expose_keyed(self) -> ExposedKeyed<Actor, Key>
    where
        Actor: KeyedRemoteActor<RouteKey = Key>,
        Key: Ord + Hash + Clone + Send + Sync + 'static,
    {
        ExposedKeyed {
            registration: self,
            reach: ExposureReach::Cluster,
        }
    }

    /// [`expose_keyed`](Self::expose_keyed), and also let nodes of other meshes that
    /// [`dial`](super::RunningApp::dial) this one call it.
    pub fn expose_keyed_federated(self) -> ExposedKeyed<Actor, Key>
    where
        Actor: KeyedRemoteActor<RouteKey = Key>,
        Key: Ord + Hash + Clone + Send + Sync + 'static,
    {
        ExposedKeyed {
            registration: self,
            reach: ExposureReach::Federated,
        }
    }
}

impl<Actor, Key> Responder for KeyedPoolRef<Actor, Key>
where
    Actor: KeyedRemoteActor<RouteKey = Key>,
    ProtocolOf<Actor>: Protocol<Msg = Actor::Call>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
{
    type Error = DispatchError;

    fn failure(&self, error: &DispatchError) -> ResponderFailure {
        error.failure()
    }

    fn required_permission(&self, method: &str) -> Option<OperationPermission> {
        Actor::operation_permission(method)
    }

    fn mutability(&self, method: &str) -> Option<OperationMutability> {
        Actor::operation_mutability(method)
    }

    fn respond(
        &self,
        call: InboundCall,
    ) -> impl Future<Output = Result<CallOutput, DispatchError>> + Send + '_ {
        Actor::dispatch_keyed(self, call)
    }
}

impl<Actor, Key, Factory> Responder for VirtualActors<Actor, Key, Factory>
where
    Factory: VirtualActorFactory<Actor, Key>,
    Actor: KeyedRemoteActor<RouteKey = Key>,
    ProtocolOf<Actor>: Protocol<Addr = MailAddr, Msg = Actor::Call>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    BehaviorOf<Actor>: VirtualEntityBehavior,
{
    type Error = DispatchError;

    fn failure(&self, error: &DispatchError) -> ResponderFailure {
        error.failure()
    }

    fn required_permission(&self, method: &str) -> Option<OperationPermission> {
        Actor::operation_permission(method)
    }

    fn mutability(&self, method: &str) -> Option<OperationMutability> {
        Actor::operation_mutability(method)
    }

    fn respond(
        &self,
        call: InboundCall,
    ) -> impl Future<Output = Result<CallOutput, DispatchError>> + Send + '_ {
        Actor::dispatch_keyed(self, call)
    }
}

impl<Actor, Key, Id> Registration<HasIdentity<Id>> for ExposedKeyed<Actor, Key>
where
    Id: MeshIdentity,
    Actor: KeyedRemoteActor<RouteKey = Key>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    KeyedPooled<Actor, Key>: StartEntry<HasIdentity<Id>, Started = KeyedPoolRef<Actor, Key>>,
    ProtocolOf<Actor>: Protocol<Msg = Actor::Call>,
{
    type Started = KeyedPoolRef<Actor, Key>;
}

impl<Actor, Key, Id> StartEntry<HasIdentity<Id>> for ExposedKeyed<Actor, Key>
where
    Id: MeshIdentity,
    Actor: KeyedRemoteActor<RouteKey = Key>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    KeyedPooled<Actor, Key>: StartEntry<HasIdentity<Id>, Started = KeyedPoolRef<Actor, Key>>,
    ProtocolOf<Actor>: Protocol<Msg = Actor::Call>,
{
    fn keys() -> Vec<EntryKey> {
        vec![EntryKey::of::<Actor>()]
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
        let pool = self.registration.start(custody, opened).await?;
        opened.expose_when_ready(exposed_protocol::<Actor>(self.reach), pool.clone())?;
        Ok(pool)
    }
}

impl<R, A, Id> Registration<HasIdentity<Id>> for Exposed<R>
where
    Id: MeshIdentity,
    A: RemoteActor,
    R: ActorRegistration<Actor = A> + StartEntry<HasIdentity<Id>, Started = ActorRef<A>>,
{
    type Started = ActorRef<A>;
}

impl<R, A, Id> StartEntry<HasIdentity<Id>> for Exposed<R>
where
    Id: MeshIdentity,
    A: RemoteActor,
    R: ActorRegistration<Actor = A> + StartEntry<HasIdentity<Id>, Started = ActorRef<A>>,
{
    fn keys() -> Vec<EntryKey> {
        vec![EntryKey::of::<A>()]
    }

    fn check(&self) -> Result<(), StartupRefusal> {
        self.registration.check()
    }

    async fn start(
        self,
        custody: &mut Custody,
        opened: &mut OpenedMesh<Id>,
    ) -> Result<ActorRef<A>, StartupRefusal> {
        opened.claim_protocol(A::PROTOCOL, actor_name::<A>())?;
        let actor = self.registration.start(custody, opened).await?;
        let responder: &LocalClient<A> = actor.as_ref();
        opened.expose_when_ready(exposed_protocol::<A>(self.reach), responder.clone())?;
        Ok(actor)
    }
}

impl<A: RemoteActor> Responder for LocalClient<A> {
    type Error = DispatchError;

    fn failure(&self, error: &DispatchError) -> ResponderFailure {
        error.failure()
    }

    fn required_permission(&self, method: &str) -> Option<OperationPermission> {
        A::operation_permission(method)
    }

    fn mutability(&self, method: &str) -> Option<OperationMutability> {
        A::operation_mutability(method)
    }

    fn respond(
        &self,
        call: InboundCall,
    ) -> impl Future<Output = Result<CallOutput, DispatchError>> + Send + '_ {
        let actor = ActorRef::<A>::from(self.clone());
        async move { A::dispatch(&actor, call).await }
    }
}

pub(crate) fn resolve_topic_actor<A: RegisteredActor, Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    explicit_name: Option<ActorName>,
) -> Result<ScopedActorId, IdentityNameError> {
    let name = match explicit_name {
        Some(name) => name,
        None => ActorName::try_from(Box::<str>::from(core::any::type_name::<A>()))?,
    };
    Ok(ScopedActorId {
        controller: mesh.controller_ref().clone(),
        name,
    })
}
