//! Exposed actors and typed references to actors on peer nodes, with `remote`.

use core::fmt;
use core::future::Future;
use core::num::NonZeroU64;
use core::ops::Deref;
use core::time::Duration;
use std::sync::Arc;

use super::actor::{ActorRef, LocalCallError, RegisteredActor};
use super::identity::{AppIdentity, CloseFailure, ExposeFailure};
use super::registration::{
    Registration, StartEntry, StartRegistration, StartRegistrations, Started, StartupError,
    StartupRefusal,
};
use super::{App, Custody, Pooled, Registrations, RunningApp, Supervised};
#[cfg(feature = "durable")]
use crate::domain::placement::Holder;
#[cfg(feature = "durable")]
use crate::entity::HostIdentity;
use crate::ports::identity::{DeploymentMode, ForwardingSupport, NodeAid, OperationPermission};
use crate::remote_adapter::{
    CallOutput, Exposure, ForwardingConfig, ForwardingMode, InboundCall, Mesh, MeshCloseError,
    MeshIdentity, MeshStartupError, RemoteCaller, Responder,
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
        if advertised_protocols.is_empty() && matches!(running.forwarding, ForwardingMode::Disabled)
        {
            return Ok(());
        }
        // Phase A: authorize and sign the advertisement before any Zenoh route is declared.
        let prepared = running
            .mesh
            .prepare_advertisement(advertised_protocols, forwarding_support)
            .await?;
        let signed_gateway = prepared.signed.clone();
        // Phase B: declare all actor routes and any configured gateway routes.
        Actors::expose(actors, &running.mesh, &mut running.exposures).await?;
        if let ForwardingMode::Enabled(config) = running.forwarding {
            let gateway_exposures = running.mesh.expose_gateway(config, signed_gateway).await?;
            running.exposures.extend(gateway_exposures);
        }
        // Phase C: publish pull + push discovery only after every route is ready.
        running.mesh.publish_discovery(prepared).await
    }

    async fn close(running: MeshNode<Id>) -> Result<(), CloseFailure> {
        let mut failure = None;
        if let Err(error) = running.mesh.withdraw_discovery().await {
            MeshCloseError::combine(&mut failure, error);
        }
        for exposure in running.exposures.into_iter().rev() {
            if let Err(error) = exposure.withdraw().await {
                MeshCloseError::combine(&mut failure, error);
            }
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

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors: Registrations, Store, Identity: AppIdentity> RunningApp<Actors, Store, Identity> {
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
}

#[cfg(all(test, feature = "durable", not(bombay_layer_check)))]
#[path = "../../tests/application_remote_whitebox/mod.rs"]
mod tests;

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/application_remote_whitebox/close_conservation.rs"]
mod close_conservation_tests;
