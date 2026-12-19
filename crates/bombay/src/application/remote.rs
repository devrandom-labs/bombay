//! Exposed actors and typed references to actors on peer nodes, with `remote`.

use core::fmt;
use core::future::Future;
use core::num::NonZeroU64;
use core::ops::Deref;
use core::time::Duration;
use std::sync::Arc;

use behavior::{EstablishedRecipient, Protocol};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::actor::{ActorRef, LocalCallError, RegisteredActor};
use super::identity::{AppIdentity, CloseFailure, ExposeFailure};
use super::registration::{
    HasActor, Registration, StartEntry, StartRegistration, StartRegistrations, Started,
    StartupError, StartupRefusal,
};
use super::{App, Custody, Pooled, Registrations, RunningApp, Supervised};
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
use crate::ports::topic::{
    TopicCheckpointPort, TopicEffectEvent, TopicName, TopicPublisherConfig, TopicSubscriberConfig,
};
use crate::remote_adapter::{
    CallOutput, DuplicateResponderPolicy, ExpectedEpoch, Exposure, FanOutCaller, FanOutReadOptions,
    ForwardingConfig, ForwardingMode, InboundCall, Mesh, MeshCloseError, MeshIdentity,
    MeshStartupError, MilestoneMode, OperationMutability, OperationPolicy, OutboxExposure,
    OutboxPeerResolver, OutboxResponder, PlacedSessionEnd, ReadConsolidation, RemoteCaller,
    RemoteRefusal, Responder, TopicCapabilityService, TopicPublishError, TopicPublisher,
    TopicSubscribeError, TopicSubscriber, TopicSubscriberOpenRequest, ZenohOutboxTransport,
    actor_key,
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
        }
    }
}

impl<Actors, Store, Id: MeshIdentity> App<Actors, Store, ConfiguredIdentity<Id>> {
    /// Enable two-hop authenticated gateway forwarding with [`ForwardingConfig::standard`].
    ///
    /// Forwarding is disabled by default; enabling it exposes this node's
    /// gateway discovery and forwarding routes so callers can reach targets via
    /// [`RemoteRef::via`].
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
        if advertised_protocols.is_empty() && matches!(self.forwarding, ForwardingMode::Disabled) {
            return Ok(());
        }
        let advertised_protocols = self
            .mesh
            .declare_discovery(advertised_protocols, forwarding_support);
        // Phase A: authorize and sign the advertisement before any Zenoh route is declared.
        let prepared = self
            .mesh
            .prepare_advertisement(advertised_protocols, forwarding_support)
            .await?;
        // Phase B: declare all actor routes and any configured gateway routes.
        Actors::expose(actors, &self.mesh, &mut self.exposures).await?;
        if let ForwardingMode::Enabled(config) = self.forwarding {
            let gateway_exposures = self.mesh.expose_gateway(config).await?;
            self.exposures.extend(gateway_exposures);
        }
        // Phase C: publish pull + push discovery only after every route is ready.
        self.mesh.publish_discovery(prepared).await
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

    async fn expose<'a, Actors: StartRegistrations>(
        running: &'a mut MeshNode<Id>,
        actors: &'a Actors::Running,
    ) -> Result<(), ExposeFailure> {
        let mut advertised_protocols = Vec::new();
        Actors::advertised_protocols(&mut advertised_protocols)?;
        let forwarding_support = match running.forwarding {
            ForwardingMode::Disabled => ForwardingSupport::Disabled,
            ForwardingMode::Enabled(_) => ForwardingSupport::Enabled,
        };
        // Validate every actor protocol (including single-segment `/` disjointness from
        // `outbox/<family>`) before placement or Phase A discovery signing (`DISC-02`).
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
            // Every route stops serving and drains before the grants are released, so no
            // call admitted under them runs once a peer can acquire the scope; withdrawing
            // waits on each serving task even when undeclaring fails.
            running.withdraw_failure = running.withdraw().await.err();
            running.mesh.abandon_placed_session().await;
        }
        published
    }

    async fn close(mut running: MeshNode<Id>) -> Result<(), CloseFailure> {
        // Fence new acquisitions before the unbounded discovery withdrawal and route drain.
        running.mesh.end_placed_session(PlacedSessionEnd::Closed);
        let mut failure = running.withdraw_failure.take();
        if let Err(error) = running.withdraw().await {
            MeshCloseError::combine(&mut failure, error);
        }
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

    /// The running mesh.
    #[allow(
        private_interfaces,
        reason = "the runtime alone reaches the running mesh"
    )]
    fn mesh(running: &Self::Running) -> &Arc<Mesh<Self::Id>>;
}

impl<Id: MeshIdentity> Meshed for ConfiguredIdentity<Id> {
    type Id = Id;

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
    /// The arguments do not decode as the method's arguments.
    #[error("the call arguments did not decode")]
    Arguments(#[source] serde_json::Error),
    /// The method's output did not encode.
    #[error("the method output did not encode")]
    Output(#[source] serde_json::Error),
    /// The local actor did not answer the call.
    #[error("the local actor did not answer the call")]
    Local(#[from] LocalCallError),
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
/// application cannot share a [`PROTOCOL`](Self::PROTOCOL).
pub trait RemoteActor: RegisteredActor {
    /// The protocol name peers address this actor by on a node.
    const PROTOCOL: &'static str;

    /// The non-zero wire schema version advertised for this actor protocol (`DISC-03`).
    const SCHEMA_VERSION: NonZeroU64 = NonZeroU64::MIN;

    /// The typed client projected by [`RemoteRef`].
    type RemoteClient<Id: MeshIdentity>: From<RemoteCaller<Id>> + Clone + Send + Sync + 'static;

    /// The native operation permission required by `method`, or `None` when
    /// `method` is not exposed by this actor.
    fn operation_permission(method: &str) -> Option<OperationPermission>;

    /// Whether `method` is strictly read-only or mutating (`QUERY-01`).
    ///
    /// Defaults fail-closed to [`OperationMutability::Mutating`] for every declared
    /// operation so manual [`RemoteActor`] implementations never accidentally expose
    /// mutating operations as read-only.
    #[must_use]
    fn operation_mutability(method: &str) -> Option<OperationMutability> {
        Self::operation_permission(method).map(|_permission| OperationMutability::Mutating)
    }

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
pub trait RemoteFanOutActor: RemoteActor {
    /// Typed fan-out client containing only `ReadOnly` (`&self` + `Send`) methods.
    type RemoteFanOutClient<Id: MeshIdentity>: From<FanOutCaller<Id>>
        + Clone
        + Send
        + Sync
        + 'static;
}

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

impl<A> Supervised<A> {
    /// Make this supervised actor callable by peers once registered.
    pub fn expose(self) -> Exposed<Self>
    where
        A: RemoteActor,
    {
        Exposed { registration: self }
    }
}

/// [`Registration`] kind of an exposed actor.
pub enum ExposedRegistration {}

impl<R, Store, Identity> Registration<Store, Identity, ExposedRegistration> for Exposed<R>
where
    R: StartRegistration,
    R::Actor: RemoteActor,
    Identity: Meshed,
{
    type Entry = Self;

    fn entry(self, _store: &Store) -> Self {
        self
    }
}

struct Dispatcher<A: RegisteredActor> {
    actor: ActorRef<A>,
}

impl<A: RemoteActor> Responder for Dispatcher<A> {
    type Error = DispatchError;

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
        A::dispatch(&self.actor, call)
    }
}

impl<R> StartEntry for Exposed<R>
where
    R: StartRegistration,
    R::Actor: RemoteActor,
{
    type Key = R::Actor;
    type Started = Started<R::Actor>;

    fn check(&self) -> Result<(), StartupRefusal> {
        StartRegistration::check(&self.registration)
    }

    fn exposed_protocol() -> Option<&'static str> {
        Some(<R::Actor as RemoteActor>::PROTOCOL)
    }

    fn exposed_schema_version() -> NonZeroU64 {
        <R::Actor as RemoteActor>::SCHEMA_VERSION
    }

    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Started<R::Actor>, StartupRefusal>> + Send + '_ {
        StartRegistration::start(self.registration, custody)
    }

    async fn expose<Id: MeshIdentity>(
        started: &Started<R::Actor>,
        mesh: &Arc<Mesh<Id>>,
    ) -> Result<Option<Exposure>, MeshStartupError> {
        let responder = Dispatcher {
            actor: ActorRef::<R::Actor>::new(started.client.clone()),
        };
        mesh.expose(<R::Actor as RemoteActor>::PROTOCOL, responder)
            .await
            .map(Some)
    }
}

/// Live typed authority over one actor protocol on one peer node.
///
/// Dereferences to the actor's generated remote client, whose methods mirror
/// the actor's own and return `Result<Output, RemoteCallError<_>>`. Clones
/// share the node's mesh and the target's discovered runtime.
pub struct RemoteRef<A: RemoteActor, Id: MeshIdentity> {
    caller: RemoteCaller<Id>,
    client: A::RemoteClient<Id>,
}

impl<A: RemoteActor, Id: MeshIdentity> RemoteRef<A, Id> {
    fn new(caller: RemoteCaller<Id>) -> Self {
        Self {
            client: caller.clone().into(),
            caller,
        }
    }

    /// This reference with every call waiting at most `timeout` for its reply.
    ///
    /// An expired wait leaves the call uncertain, never refused.
    #[must_use]
    pub fn with_timeout(self, timeout: Duration) -> Self {
        Self::new(self.caller.with_timeout(timeout))
    }

    /// Require `schema_version` when validating the peer's discovery advertisement (`DISC-03`).
    #[must_use]
    pub fn with_schema_version(self, schema_version: NonZeroU64) -> Self {
        Self::new(self.caller.with_schema_version(schema_version))
    }

    /// Route every call on this reference through the authenticated forwarding
    /// gateway `gateway` (`C -> G -> T`).
    #[must_use]
    pub fn via(self, gateway: NodeAid) -> Self {
        Self::new(self.caller.via(gateway))
    }

    /// Require the responder's authoritative ownership epoch to satisfy `epoch` (`QUERY-06`).
    #[must_use]
    pub fn with_expected_epoch(self, epoch: ExpectedEpoch) -> Self {
        Self::new(self.caller.with_expected_epoch(epoch))
    }

    /// Configure duplicate responder handling for single-target commands (`QUERY-02`).
    #[must_use]
    pub fn with_duplicate_responder_policy(self, policy: DuplicateResponderPolicy) -> Self {
        Self::new(self.caller.with_duplicate_responder_policy(policy))
    }

    /// Configure `Accepted -> Committed` milestone streaming for single-target commands (`QUERY-03`).
    #[must_use]
    pub fn with_milestones(self, mode: MilestoneMode) -> Self {
        Self::new(self.caller.with_milestones(mode))
    }

    /// Configure Bombay-owned post-verification consolidation for `&self` reads (`QUERY-03`).
    #[must_use]
    pub fn with_read_consolidation(self, consolidation: ReadConsolidation) -> Self {
        Self::new(self.caller.with_read_consolidation(consolidation))
    }

    /// Borrow the underlying [`RemoteCaller`] for explicit milestone commands
    /// (`call_command_with_milestones`) or full read collection (`query_read`).
    #[must_use]
    pub const fn remote_caller(&self) -> &RemoteCaller<Id> {
        &self.caller
    }
}

impl<A: RemoteActor, Id: MeshIdentity> Deref for RemoteRef<A, Id> {
    type Target = A::RemoteClient<Id>;

    fn deref(&self) -> &Self::Target {
        &self.client
    }
}

impl<A: RemoteActor, Id: MeshIdentity> Clone for RemoteRef<A, Id> {
    fn clone(&self) -> Self {
        Self {
            caller: self.caller.clone(),
            client: self.client.clone(),
        }
    }
}

impl<A: RemoteActor, Id: MeshIdentity> fmt::Debug for RemoteRef<A, Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RemoteRef")
            .field("actor", &core::any::type_name::<A>())
            .field("caller", &self.caller)
            .finish_non_exhaustive()
    }
}

/// Live typed fan-out read handle across a validated bounded set of peer nodes (`QUERY-01..04`).
///
/// Dereferences to `A::RemoteFanOutClient<Id>`, which projects only `ReadOnly`
/// (`&self` with `OperationPermission::Send`) methods. Mutating (`&mut self`) and
/// lifecycle (`stop` / `administer`) methods do not exist on the fan-out client:
///
/// ```compile_fail,E0599
/// use bombay::prelude::*;
/// use bombay::remote::{NodeAid, RemoteFanOutRef};
///
/// #[derive(Default)]
/// struct Counter { value: u64 }
///
/// #[bombay::actor(remote)]
/// impl Counter {
///     fn increment(&mut self, by: u64) -> u64 {
///         self.value += by;
///         self.value
///     }
///     const fn value(&self) -> u64 { self.value }
/// }
///
/// async fn cannot_fan_out_mutating<Id: MeshIdentity>(fan_out: RemoteFanOutRef<Counter, Id>) {
///     let _ = fan_out.increment(1).await;
/// }
/// ```
///
/// ```compile_fail,E0599
/// use bombay::prelude::*;
/// use bombay::remote::RemoteFanOutRef;
///
/// #[derive(Default)]
/// struct Guarded { value: u64 }
///
/// #[bombay::actor(remote)]
/// impl Guarded {
///     #[bombay(permission = "stop")]
///     const fn halt(&self) -> u64 { self.value }
///     const fn value(&self) -> u64 { self.value }
/// }
///
/// async fn cannot_fan_out_stop<Id: MeshIdentity>(fan_out: RemoteFanOutRef<Guarded, Id>) {
///     let _ = fan_out.halt().await;
/// }
/// ```
///
/// ```compile_fail,E0599
/// use bombay::prelude::*;
/// use bombay::remote::RemoteFanOutRef;
///
/// #[derive(Default)]
/// struct Admin { value: u64 }
///
/// #[bombay::actor(remote)]
/// impl Admin {
///     #[bombay(permission = "administer")]
///     const fn inspect_admin(&self) -> u64 { self.value }
///     const fn value(&self) -> u64 { self.value }
/// }
///
/// async fn cannot_fan_out_administer<Id: MeshIdentity>(fan_out: RemoteFanOutRef<Admin, Id>) {
///     let _ = fan_out.inspect_admin().await;
/// }
/// ```
pub struct RemoteFanOutRef<A: RemoteFanOutActor, Id: MeshIdentity> {
    caller: FanOutCaller<Id>,
    client: A::RemoteFanOutClient<Id>,
}

impl<A: RemoteFanOutActor, Id: MeshIdentity> RemoteFanOutRef<A, Id> {
    fn new(caller: FanOutCaller<Id>) -> Self {
        Self {
            client: caller.clone().into(),
            caller,
        }
    }

    /// Apply explicit fan-out target, consolidation, responder bound, epoch, and timeout options.
    #[must_use]
    pub fn with_options(self, options: FanOutReadOptions) -> Self {
        Self::new(self.caller.with_options(options))
    }
}

impl<A: RemoteFanOutActor, Id: MeshIdentity> Deref for RemoteFanOutRef<A, Id> {
    type Target = A::RemoteFanOutClient<Id>;

    fn deref(&self) -> &Self::Target {
        &self.client
    }
}

impl<A: RemoteFanOutActor, Id: MeshIdentity> Clone for RemoteFanOutRef<A, Id> {
    fn clone(&self) -> Self {
        Self {
            caller: self.caller.clone(),
            client: self.client.clone(),
        }
    }
}

impl<A: RemoteFanOutActor, Id: MeshIdentity> fmt::Debug for RemoteFanOutRef<A, Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RemoteFanOutRef")
            .field("actor", &core::any::type_name::<A>())
            .field("caller", &self.caller)
            .finish_non_exhaustive()
    }
}

fn actor_operation_policy<A: RemoteActor>(method: &str) -> Option<OperationPolicy> {
    Some(OperationPolicy {
        permission: A::operation_permission(method)?,
        mutability: A::operation_mutability(method)?,
    })
}

fn resolve_topic_actor<A: RegisteredActor, Id: MeshIdentity>(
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
impl<Actors: Registrations, Store, Identity: AppIdentity> RunningApp<Actors, Store, Identity> {
    /// The mesh session's runtime id, which the `#486` live campaign peers report so the
    /// orchestrator can render per-`ZenohId` router ACLs after every restart.
    #[cfg(test)]
    pub(crate) fn remote_runtime_id(&self) -> &RuntimeSessionId
    where
        Identity: Meshed,
    {
        Identity::mesh(&self.mesh).runtime()
    }

    /// The typed reference of actor `A` exposed on the peer node `peer`.
    ///
    /// Nothing is sent until a method is called. Calling this on an `App`
    /// without an identity does not compile.
    #[must_use]
    pub fn remote<A: RemoteActor>(&self, peer: NodeAid) -> RemoteRef<A, <Identity as Meshed>::Id>
    where
        Identity: Meshed,
    {
        RemoteRef::new(
            RemoteCaller::new(Arc::clone(Identity::mesh(&self.mesh)), peer, A::PROTOCOL)
                .with_schema_version(A::SCHEMA_VERSION),
        )
    }

    /// Build a bounded, compile-time read-only fan-out reference across `peers` (`QUERY-01..04`).
    ///
    /// # Errors
    /// Returns [`RemoteRefusal::Query`] if `peers` is empty, contains duplicates, or exceeds
    /// the local mesh's configured `QueryLimits::max_fan_out_responders`.
    pub fn remote_fan_out<A: RemoteFanOutActor>(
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
        Ok(RemoteFanOutRef::new(caller))
    }

    /// Open an authorized, actor-scoped distributed [`TopicPublisher`] bound to
    /// registered actor `A`'s lifecycle (`TOPIC-01`, `TOPIC-02`, `TOPIC-04`).
    ///
    /// # Errors
    /// Returns [`TopicPublishError`] if actor-name resolution fails, local
    /// publish authority is refused, `A` has retired, the mesh is closed, or
    /// Zenoh rejects declaration.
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

    /// Open an authorized, actor-scoped
    /// [`TopicContract::Ephemeral`](crate::ports::topic::TopicContract::Ephemeral)
    /// [`TopicSubscriber`] bound to registered actor `A`'s lifecycle
    /// (`TOPIC-01..04`).
    ///
    /// # Errors
    /// Returns [`TopicSubscribeError`] if actor-name resolution fails, local
    /// subscribe authority is refused, `A` has retired, the mesh is closed, or
    /// Zenoh rejects declaration.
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

    /// Open an authorized, actor-scoped
    /// [`TopicContract::ReplayableHistory`](crate::ports::topic::TopicContract::ReplayableHistory)
    /// [`TopicSubscriber`] seeded from `checkpoints` before Zenoh declaration
    /// (`TOPIC-01..05`).
    ///
    /// # Errors
    /// Returns [`TopicSubscribeError`] if actor-name resolution fails, local
    /// subscribe authority is refused, initial checkpoint loading fails, `A`
    /// has retired, the mesh is closed, or Zenoh rejects declaration.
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

    /// Construct a wired Layer 3 [`TopicCapabilityService`] bound to registered
    /// actor `A` and delivery recipient `recipient` (`TOPIC-05`).
    ///
    /// # Errors
    /// Returns [`IdentityNameError`] when `actor_name` is `None` and
    /// `core::any::type_name::<A>()` fails identity-name validation.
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
    /// Returns [`IdentityNameError`] when `actor_name` is `None` and
    /// `core::any::type_name::<A>()` fails identity-name validation.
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

    /// Expose an inbound outbox delivery route (`bombay/v1/<deployment>/<node>/outbox/<family>`)
    /// on this application's live mTLS mesh and advertise it in this node's signed discovery
    /// advertisement (`DISC-02`, `DISC-03`).
    ///
    /// An outbox route needs no placement grant. On a placed node the republished advertisement
    /// drops any actor protocol whose grant is no longer live; [`Self::republish_discovery`]
    /// lists it again once its grant is live.
    ///
    /// # Errors
    /// Returns [`MeshStartupError`] if `family` is invalid, already exposed, discovery has been
    /// withdrawn, the node's discovery epoch is behind its published one
    /// (`AdvertisementDenied(Stale)`), or route declaration / discovery publication fails.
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

    /// Re-filter this node's declared exposed protocols through its identity and republish its
    /// signed discovery advertisement at the next strictly monotonic version, after a placement
    /// grant is acquired, superseded, or lost. A node that declared nothing does nothing.
    ///
    /// # Errors
    /// Returns [`MeshStartupError`] if the version would regress or exhaust, discovery has been
    /// withdrawn, or the advertisement is refused, unprotected, or unpublished.
    pub async fn republish_discovery(&self) -> Result<(), MeshStartupError>
    where
        Identity: Meshed,
    {
        Identity::mesh(&self.mesh).republish_discovery().await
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
