//! Exposed actors and typed references to actors on peer nodes, with `remote`.

use core::future::Future;
use core::hash::Hash;
use core::num::NonZeroU64;
use std::sync::Arc;

use behavior::Protocol;
#[cfg(feature = "durable")]
use tokio::sync::mpsc;

use super::actor::{
    ActorRef, BehaviorOf, LocalCallError, LocalClient, MethodCalls, ProtocolOf, RegisteredActor,
};
use super::batch_pool::BatchPooled;
use super::identity::{AppIdentity, CloseFailure, ExposeFailure};
use super::keyed_pool::{KeyedPoolRef, KeyedPooled, StartedKeyedPool};
use super::pool::FairPooled;
use super::rate_limited::RateLimited;
use super::registration::{
    Registration, RegistrationSlot, Standalone, StartEntry, StartRegistration, StartRegistrations,
    Started, StartupError, StartupRefusal,
};
use super::remote_refs::{
    RemoteFanOutProtocol, RemoteFanOutRef, RemoteProtocol, RemoteRef, actor_operation_policy,
};
use super::remote_topic_actor::TopicActor;
use super::virtual_actors::{VirtualActorFactory, VirtualActors, VirtualEntityBehavior};
use super::{App, Custody, PeriodicActor, Pooled, RunningApp, Supervised};
use crate::address::MailAddr;
#[cfg(feature = "durable")]
use crate::domain::placement::Holder;
#[cfg(feature = "durable")]
use crate::entity::HostIdentity;
#[cfg(test)]
use crate::ports::identity::RuntimeSessionId;
use crate::ports::identity::{
    ActorName, AdvertisedProtocol, DeploymentMode, ForwardingSupport, IdentityNameError, NodeAid,
    OperationPermission, ScopedActorId,
};
use crate::ports::topic::TopicCheckpointPort;
use crate::remote_adapter::{
    CallOutput, Exposure, FanOutCaller, ForwardingConfig, ForwardingMode, InboundCall, Mesh,
    MeshCloseError, MeshControl, MeshIdentity, MeshStartupError, OperationMutability,
    PlacedSessionEnd, RemoteCaller, RemoteRefusal, Responder, ResponderFailure, actor_key,
};
use crate::terminal::ShutdownReport;

/// A mesh identity an [`App`] was configured with, and the deployment mode
/// the application selected for it; the mesh opens at start.
pub struct ConfiguredIdentity<Id> {
    identity: Id,
    mode: DeploymentMode,
    forwarding: ForwardingMode,
}

/// The mesh of a started application and the routes its exposed actors declared.
pub(crate) struct MeshNode<Id: MeshIdentity> {
    mesh: Arc<Mesh<Id>>,
    exposures: Vec<Exposure>,
    forwarding: ForwardingMode,
    /// A teardown failure from a failed startup's early withdrawal, reported by `close`.
    withdraw_failure: Option<MeshCloseError>,
}

/// Ends the placement session `Closed` as soon as a running application is dropped without
/// `shutdown`, while serve tasks and remote references still hold the mesh.
impl<Id: MeshIdentity> Drop for MeshNode<Id> {
    fn drop(&mut self) {
        self.mesh.end_placed_session(PlacedSessionEnd::Closed);
    }
}

impl<Actors, Store> App<Actors, Store, ()> {
    /// Join this application to its deployment's mTLS mesh as `identity`.
    ///
    /// At start the mesh session opens before any actor, every
    /// [`expose`](RemoteActor::expose)d actor becomes callable by this node's
    /// AID, and [`RunningApp::remote`] reaches actors on peer nodes.
    ///
    /// The deployment is [`DeploymentMode::Production`]: an identity whose
    /// proofs are only simulated does not start. Tests and examples opt in to
    /// simulated proofs with [`test_identity`](Self::test_identity).
    pub fn identity<Id: MeshIdentity>(
        self,
        identity: Id,
    ) -> App<Actors, Store, ConfiguredIdentity<Id>> {
        self.mesh_identity(identity, DeploymentMode::Production)
    }

    /// Join the mesh like [`identity`](Self::identity), explicitly allowing
    /// simulated proofs ([`DeploymentMode::ExplicitTest`]) for tests and
    /// examples.
    pub fn test_identity<Id: MeshIdentity>(
        self,
        identity: Id,
    ) -> App<Actors, Store, ConfiguredIdentity<Id>> {
        self.mesh_identity(identity, DeploymentMode::ExplicitTest)
    }

    fn mesh_identity<Id: MeshIdentity>(
        self,
        identity: Id,
        mode: DeploymentMode,
    ) -> App<Actors, Store, ConfiguredIdentity<Id>> {
        App {
            actors: self.actors,
            store: self.store,
            identity: ConfiguredIdentity {
                identity,
                mode,
                forwarding: ForwardingMode::Disabled,
            },
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
            shutdown_budget: self.shutdown_budget,
        }
    }
}

impl<Actors, Store, Id: MeshIdentity> App<Actors, Store, ConfiguredIdentity<Id>> {
    /// Enable two-hop authenticated gateway forwarding with [`ForwardingConfig::standard`].
    ///
    /// Forwarding is disabled by default; enabling it exposes this node's
    /// gateway discovery and forwarding routes so callers can reach targets via
    /// [`RemoteCallOptions::via`](super::remote_refs::RemoteCallOptions::via).
    pub const fn enable_forwarding(self) -> Self {
        self.with_forwarding(ForwardingConfig::standard())
    }

    /// Enable two-hop authenticated gateway forwarding with explicit timeouts.
    pub const fn with_forwarding(mut self, config: ForwardingConfig) -> Self {
        self.identity.forwarding = ForwardingMode::Enabled(config);
        self
    }
}

impl<Id: MeshIdentity> MeshNode<Id> {
    /// Declare discovery, then authorize and sign it, declare every route, and publish it.
    async fn publish<Actors: StartRegistrations>(
        &mut self,
        actors: &Actors::Running,
        advertised_protocols: Vec<AdvertisedProtocol>,
        forwarding_support: ForwardingSupport,
    ) -> Result<(), ExposeFailure> {
        let has_deferred_gate = Actors::has_deferred_topic_gate(actors);
        if has_deferred_gate
            && self.mesh.identity().network().layout.kind()
                == crate::remote::NetworkLayoutKind::Client
        {
            return Err(MeshStartupError::Declaration(Box::new(
                std::io::Error::other(
                    "verified topic admission gate requires Peer or Router mesh layout",
                ),
            )));
        }
        if advertised_protocols.is_empty()
            && matches!(self.forwarding, ForwardingMode::Disabled)
            && !has_deferred_gate
        {
            return Ok(());
        }
        let advertised_protocols = self
            .mesh
            .declare_discovery(advertised_protocols, forwarding_support);
        // Phase A: authorize and sign the advertisement before any Zenoh route is declared.
        let prepared = self
            .mesh
            .prepare_advertisement(advertised_protocols.clone(), forwarding_support)
            .await?;
        // Phase B: declare all actor routes, deferred topic admission gates, and gateway routes.
        Actors::expose(actors, &self.mesh, &mut self.exposures).await?;
        if let ForwardingMode::Enabled(config) = self.forwarding {
            let gateway_exposures = self.mesh.expose_gateway(config).await?;
            self.exposures.extend(gateway_exposures);
        }
        // Phase C: publish pull + push discovery monotonically under the update lock.
        self.mesh
            .publish_initial_discovery(advertised_protocols, forwarding_support, prepared)
            .await
    }

    /// Withdraw discovery, then every declared route newest first, each draining its
    /// in-flight calls before it returns.
    async fn withdraw(&mut self) -> Result<(), MeshCloseError> {
        let mut failure = None;
        if let Err(error) = self.mesh.withdraw_discovery().await {
            MeshCloseError::combine(&mut failure, error);
        }
        for exposure in self.exposures.drain(..).rev() {
            if let Err(error) = exposure.withdraw().await {
                MeshCloseError::combine(&mut failure, error);
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

impl<Id: MeshIdentity> AppIdentity for ConfiguredIdentity<Id> {
    type Running = MeshNode<Id>;

    async fn open(self) -> Result<MeshNode<Id>, StartupError> {
        let mesh = match Mesh::open(self.identity, self.mode).await {
            Ok(mesh) => Arc::new(mesh),
            Err(error) => {
                return Err(StartupError::Mesh {
                    error,
                    started: ShutdownReport::new(Vec::new()),
                });
            }
        };
        Ok(MeshNode {
            mesh,
            exposures: Vec::new(),
            forwarding: self.forwarding,
            withdraw_failure: None,
        })
    }

    #[cfg(feature = "durable")]
    fn host_identity(running: &MeshNode<Id>) -> Option<Arc<HostIdentity>> {
        let identity = running.mesh.identity();
        Some(Arc::new(HostIdentity {
            deployment: identity.deployment().clone(),
            holder: Holder {
                node: identity.node_aid().clone(),
                runtime: running.mesh.runtime().clone(),
            },
        }))
    }

    #[cfg(feature = "durable")]
    fn fault_withdraw_hook(
        running: &MeshNode<Id>,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Option<mpsc::Sender<()>>, StartupRefusal>> + Send {
        super::remote_fault::start_fault_withdrawal(Arc::clone(&running.mesh), custody)
    }

    fn set_exposure_deferred(running: &MeshNode<Id>, deferred: bool) {
        running.mesh.set_exposure_deferred(deferred);
    }

    async fn expose<'a, Actors: StartRegistrations>(
        running: &'a mut MeshNode<Id>,
        actors: &'a Actors::Running,
    ) -> Result<(), ExposeFailure> {
        running.mesh.set_exposure_deferred(false);
        let mut advertised_protocols = Vec::new();
        Actors::advertised_protocols(&mut advertised_protocols)?;
        let forwarding_support = match running.forwarding {
            ForwardingMode::Disabled => ForwardingSupport::Disabled,
            ForwardingMode::Enabled(_) => ForwardingSupport::Enabled,
        };
        // Validate every actor protocol (including single-segment `/` disjointness from
        // `job/<queue>`) before placement or Phase A discovery signing (`DISC-02`).
        for entry in &advertised_protocols {
            let _validated_key = actor_key(
                running.mesh.identity().deployment(),
                running.mesh.identity().node_aid(),
                entry.protocol.as_str(),
            )
            .map_err(MeshStartupError::Key)?;
        }
        // Caller-only nodes bind their placement session too (`PLACE-05`).
        running
            .mesh
            .prepare_placed_session(&advertised_protocols)
            .await?;
        let published = running
            .publish::<Actors>(actors, advertised_protocols, forwarding_support)
            .await;
        if published.is_err() {
            // Fence new acquisitions before the unbounded route drain below; installed grants
            // stay live while routes drain under them.
            running.mesh.end_placed_session(PlacedSessionEnd::Abandoned);
            // Every route and any activated deferred topic admission gate stops serving and
            // drains before the grants are released, so no call admitted under them runs once
            // a peer can acquire the scope; withdrawing waits on each serving task even when
            // undeclaring fails.
            let mut failure = running.withdraw().await.err();
            if let Err(error) = running.mesh.close_topics().await {
                MeshCloseError::combine(&mut failure, error);
            }
            running.withdraw_failure = failure;
            running.mesh.abandon_placed_session().await;
        }
        published
    }

    async fn withdraw(running: &mut MeshNode<Id>) {
        // Fence new acquisitions before the unbounded discovery withdrawal and route drain.
        running.mesh.end_placed_session(PlacedSessionEnd::Closed);
        let mut failure = running.withdraw_failure.take();
        if let Err(error) = running.withdraw().await {
            MeshCloseError::combine(&mut failure, error);
        }
        if let Err(error) = running.mesh.close_job_exposures().await {
            MeshCloseError::combine(&mut failure, error);
        }
        running.withdraw_failure = failure;
    }

    async fn close(mut running: MeshNode<Id>) -> Result<(), CloseFailure> {
        Self::withdraw(&mut running).await;
        let mut failure = running.withdraw_failure.take();
        if let Err(error) = running.mesh.close().await {
            MeshCloseError::combine(&mut failure, error);
        }
        failure.map_or(Ok(()), Err)
    }
}

/// An application identity that joins a mesh: one configured with `.identity(...)`.
#[diagnostic::on_unimplemented(
    message = "this `App` has no mesh identity",
    label = "configure the mesh with `App::new().identity(identity)`",
    note = "an exposed remote actor requires `.identity(...)` on `App` before `.actor(actor.expose())`",
    note = "`app.remote::<A>(peer)` requires `.identity(...)` on `App`"
)]
#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
pub trait Meshed: AppIdentity {
    /// The configured mesh identity.
    type Id: MeshIdentity;

    /// Inspect the configured mesh [`NetworkLayoutKind`](crate::remote::NetworkLayoutKind) before startup.
    #[doc(hidden)]
    fn configured_layout_kind(&self) -> crate::remote::NetworkLayoutKind;

    /// The running mesh.
    #[allow(
        private_interfaces,
        reason = "the runtime alone reaches the running mesh"
    )]
    fn mesh(running: &Self::Running) -> &Arc<Mesh<Self::Id>>;
}

impl<Id: MeshIdentity> Meshed for ConfiguredIdentity<Id> {
    type Id = Id;

    fn configured_layout_kind(&self) -> crate::remote::NetworkLayoutKind {
        self.identity.network().layout.kind()
    }

    #[allow(
        private_interfaces,
        reason = "the runtime alone reaches the running mesh"
    )]
    fn mesh(running: &MeshNode<Id>) -> &Arc<Mesh<Id>> {
        &running.mesh
    }
}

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
/// `serde::Deserialize`. Register the actor with `.actor(actor.expose())` on
/// an [`App`] with an identity; peers reach it with [`RunningApp::remote`].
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
        Exposed { registration: self }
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
}

impl<A> Pooled<A> {
    /// Make this worker pool callable by peers once registered; each call
    /// reaches one worker.
    pub fn expose(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed { registration: self }
    }
}

impl<A, Select> FairPooled<A, Select> {
    /// Make this fair worker pool callable by peers once registered.
    pub fn expose(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed { registration: self }
    }
}

impl<A> BatchPooled<A> {
    /// Make this batching worker pool callable by peers once registered.
    pub fn expose(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed { registration: self }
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
        Exposed { registration: self }
    }
}

impl<A> Supervised<A> {
    /// Make this supervised actor callable by peers once registered.
    pub fn expose(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed { registration: self }
    }
}

impl<A, Tick> PeriodicActor<A, Tick> {
    /// Make this periodic actor callable by peers once registered.
    pub fn expose(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed { registration: self }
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
        Exposed { registration: self }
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
}

impl<Actor, Key> KeyedPooled<Actor, Key> {
    /// Expose this keyed worker pool on the mesh, routing each verified call
    /// by its `#[bombay(route_key)]` parameter (`B4`).
    pub fn expose_keyed(self) -> ExposedKeyed<Actor, Key>
    where
        Actor: KeyedRemoteActor<RouteKey = Key>,
        Key: Ord + Hash + Clone + Send + Sync + 'static,
    {
        ExposedKeyed { registration: self }
    }
}

impl<Actor, Key, Store, Identity> Registration<Store, Identity, ExposedRegistration>
    for ExposedKeyed<Actor, Key>
where
    Actor: KeyedRemoteActor<RouteKey = Key>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    KeyedPooled<Actor, Key>: StartEntry<Identity>
        + RegistrationSlot<Key = Actor, Started = StartedKeyedPool<Actor, Key>>,
    ProtocolOf<Actor>: Protocol<Msg = Actor::Call>,
    Identity: Meshed,
{
    type Entry = Self;

    fn entry(self, _store: &Store) -> Self {
        self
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

impl<Actor, Key, Identity> StartEntry<Identity> for ExposedKeyed<Actor, Key>
where
    Actor: KeyedRemoteActor<RouteKey = Key>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    KeyedPooled<Actor, Key>: StartEntry<Identity>
        + RegistrationSlot<Key = Actor, Started = StartedKeyedPool<Actor, Key>>,
    ProtocolOf<Actor>: Protocol<Msg = Actor::Call>,
    Identity: AppIdentity,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        StartEntry::<Identity>::check(&self.registration)
    }

    fn start<'a>(
        self,
        custody: &'a mut Custody,
        identity: &'a Identity::Running,
    ) -> impl Future<Output = Result<StartedKeyedPool<Actor, Key>, StartupRefusal>> + Send + 'a
    {
        StartEntry::<Identity>::start(self.registration, custody, identity)
    }
}

impl<Actor, Key> RegistrationSlot for ExposedKeyed<Actor, Key>
where
    Actor: KeyedRemoteActor<RouteKey = Key>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    ProtocolOf<Actor>: Protocol<Msg = Actor::Call>,
{
    type Key = Actor;
    type Started = StartedKeyedPool<Actor, Key>;
    type Start = Standalone;

    fn exposed_protocol() -> Option<&'static str> {
        Some(<Actor as RemoteProtocol>::PROTOCOL)
    }

    fn exposed_schema_version() -> NonZeroU64 {
        <Actor as RemoteProtocol>::SCHEMA_VERSION
    }

    async fn expose<Id: MeshIdentity>(
        started: &StartedKeyedPool<Actor, Key>,
        mesh: &Arc<Mesh<Id>>,
    ) -> Result<Option<Exposure>, MeshStartupError> {
        let responder = KeyedPoolRef::from_started(started, started.allocations().clone());
        mesh.expose(<Actor as RemoteProtocol>::PROTOCOL, responder)
            .await
            .map(Some)
    }
}

/// [`Registration`] kind of an exposed actor.
pub enum ExposedRegistration {}

impl<R, Store, Identity> Registration<Store, Identity, ExposedRegistration> for Exposed<R>
where
    R: StartEntry<Identity> + RegistrationSlot<Started = Started<<R as RegistrationSlot>::Key>>,
    R::Key: RemoteActor,
    Identity: Meshed,
{
    type Entry = Self;

    fn entry(self, _store: &Store) -> Self {
        self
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

impl<R, Identity> StartEntry<Identity> for Exposed<R>
where
    R: StartEntry<Identity> + RegistrationSlot<Started = Started<<R as RegistrationSlot>::Key>>,
    R::Key: RemoteActor,
    Identity: AppIdentity,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        StartEntry::<Identity>::check(&self.registration)
    }

    fn start<'a>(
        self,
        custody: &'a mut Custody,
        identity: &'a Identity::Running,
    ) -> impl Future<Output = Result<Started<R::Key>, StartupRefusal>> + Send + 'a {
        StartEntry::<Identity>::start(self.registration, custody, identity)
    }
}

impl<R> RegistrationSlot for Exposed<R>
where
    R: RegistrationSlot<Started = Started<<R as RegistrationSlot>::Key>>,
    R::Key: RemoteActor,
{
    type Key = R::Key;
    type Started = Started<R::Key>;
    type Start = Standalone;

    fn exposed_protocol() -> Option<&'static str> {
        Some(<R::Key as RemoteProtocol>::PROTOCOL)
    }

    fn exposed_schema_version() -> NonZeroU64 {
        <R::Key as RemoteProtocol>::SCHEMA_VERSION
    }

    async fn expose<Id: MeshIdentity>(
        started: &Started<R::Key>,
        mesh: &Arc<Mesh<Id>>,
    ) -> Result<Option<Exposure>, MeshStartupError> {
        let responder: &LocalClient<R::Key> = started.client.as_ref();
        mesh.expose(<R::Key as RemoteProtocol>::PROTOCOL, responder.clone())
            .await
            .map(Some)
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

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors: StartRegistrations, Store, Identity: AppIdentity> RunningApp<Actors, Store, Identity> {
    /// The mesh session's runtime id, which the `#486` live campaign peers report so the
    /// orchestrator can render per-`ZenohId` router ACLs after every restart.
    #[cfg(test)]
    pub(crate) fn remote_runtime_id(&self) -> &RuntimeSessionId
    where
        Identity: Meshed,
    {
        Identity::mesh(&self.mesh).runtime()
    }

    /// Obtain a cloneable runtime [`MeshControl`] handle for roaming LAN fail-back,
    /// dynamic connect-endpoint updates, and immediate principal revocation eviction (`B11`).
    #[must_use]
    pub fn mesh_control(&self) -> MeshControl<<Identity as Meshed>::Id>
    where
        Identity: Meshed,
    {
        MeshControl::new(Arc::clone(Identity::mesh(&self.mesh)))
    }

    /// The typed reference of actor `A` exposed on the peer node `peer`.
    ///
    /// Nothing is sent until a method is called. Calling this on an `App`
    /// without an identity does not compile.
    #[must_use]
    pub fn remote<A: RemoteProtocol>(&self, peer: NodeAid) -> RemoteRef<A, <Identity as Meshed>::Id>
    where
        Identity: Meshed,
    {
        RemoteCaller::new(Arc::clone(Identity::mesh(&self.mesh)), peer, A::PROTOCOL)
            .with_schema_version(A::SCHEMA_VERSION)
            .into()
    }

    /// Build a bounded, compile-time read-only fan-out reference across `peers` (`QUERY-01..04`).
    ///
    /// # Errors
    /// Returns [`RemoteRefusal::Query`] if `peers` is empty, contains duplicates, or exceeds
    /// the local mesh's configured `QueryLimits::max_fan_out_responders`.
    pub fn remote_fan_out<A: RemoteFanOutProtocol>(
        &self,
        peers: Vec<NodeAid>,
    ) -> Result<RemoteFanOutRef<A, <Identity as Meshed>::Id>, RemoteRefusal>
    where
        Identity: Meshed,
    {
        let caller = FanOutCaller::new(
            Arc::clone(Identity::mesh(&self.mesh)),
            peers,
            A::PROTOCOL,
            A::SCHEMA_VERSION,
            actor_operation_policy::<A>,
        )?;
        Ok(caller.into())
    }
}

#[cfg(all(test, feature = "durable", not(bombay_layer_check)))]
#[path = "../../tests/application_remote_whitebox/mod.rs"]
mod tests;

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/application_remote_whitebox/close_conservation.rs"]
mod close_conservation_tests;

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/application_remote_whitebox/abandon_order.rs"]
mod abandon_order_tests;
