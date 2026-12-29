//! The mesh identity of an application: configuring it, opening its session, and publishing its
//! routes once everything behind them runs.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::identity::{AppIdentity, ExposeFailure};
use super::mesh_pool::{HeldRoutes, MeshLease};
use super::registration::{StartupError, StartupRefusal};
use super::remote_refs::{
    RemoteFanOutProtocol, RemoteFanOutRef, RemoteProtocol, RemoteRef, actor_operation_policy,
};
#[cfg(feature = "durable")]
use super::shard_transport::{MeshedGroups, ShardResponder};
use super::store_state::ApplicationStore;
use super::{App, Custody, NoIdentity, OpenApp, RunningApp};
#[cfg(feature = "durable")]
use crate::domain::placement::Holder;
#[cfg(feature = "durable")]
use crate::durable::sharding::{MemberAddress, ShardGroups};
#[cfg(feature = "durable")]
use crate::entity::HostIdentity;
use crate::ports::identity::{AdvertisedProtocol, DeploymentMode, ForwardingSupport, NodeAid};
use crate::remote_adapter::{
    CarrierRotationError, DeferredTopicGate, DialError, ExposedProtocol, FanOutCaller,
    ForwardingConfig, ForwardingMode, Mesh, MeshControl, MeshIdentity, MeshStartupError,
    NetworkLayoutKind, OutboundMesh, OutboundMeshPool, PendingExposure, PlacedSessionEnd,
    RemoteCaller, RemoteRefusal, Responder,
};
use crate::terminal::ShutdownReport;

/// The mesh identity of an [`App`], set by [`App::identity`], and the deployment mode the
/// application selected for it.
pub struct HasIdentity<Id> {
    identity: Id,
    mode: DeploymentMode,
    forwarding: ForwardingMode,
}

/// A cloneable outbound mesh handle for dialing federated exposures and building remote actor
/// references without borrowing [`OpenApp`] or [`RunningApp`].
///
/// Obtain one from [`OpenApp::dialer`] or [`RunningApp::dialer`] and clone it into actors or
/// background coordinators before `RunningApp::run_until_shutdown_signal` consumes the
/// application.
#[derive(Clone, Debug)]
pub struct MeshDialer {
    outbound: OutboundMesh,
}

impl MeshDialer {
    const fn new(outbound: OutboundMesh) -> Self {
        Self { outbound }
    }

    /// Link with the node `expected_aid` of another mesh at `locator` (`host:port`, with or
    /// without `tls/`), and return the reference of its actor `A`.
    ///
    /// # Errors
    /// Returns [`DialError`].
    pub async fn dial<A: RemoteProtocol>(
        &self,
        locator: &str,
        expected_aid: NodeAid,
    ) -> Result<RemoteRef<A>, DialError> {
        dial_ref::<A>(self.outbound.clone(), locator, expected_aid).await
    }

    /// The typed reference of actor `A` exposed on the peer node `peer`.
    #[must_use]
    pub fn remote<A: RemoteProtocol>(&self, peer: NodeAid) -> RemoteRef<A> {
        remote_ref::<A>(self.outbound.clone(), peer)
    }

    /// Build a bounded, compile-time read-only fan-out reference across `peers`
    /// (`QUERY-01..04`).
    ///
    /// # Errors
    /// As [`RunningApp::remote_fan_out`].
    pub fn remote_fan_out<A: RemoteFanOutProtocol>(
        &self,
        peers: Vec<NodeAid>,
    ) -> Result<RemoteFanOutRef<A>, RemoteRefusal> {
        fan_out_ref::<A>(self.outbound.clone(), peers)
    }
}

/// A route that [`OpenApp::ready`] declares.
enum PendingRoute {
    Actor(PendingExposure),
    TopicGate(DeferredTopicGate),
}

/// An open mesh session, and the routes that wait for the application to be ready.
pub(crate) struct OpenedMesh<Id: MeshIdentity> {
    mesh: Arc<Mesh<Id>>,
    outbound: OutboundMesh,
    /// Taken by the custodian that runs it.
    pool: Option<OutboundMeshPool<Id>>,
    forwarding: ForwardingMode,
    /// The actor that each exposed protocol names.
    protocols: BTreeMap<&'static str, &'static str>,
    /// Oldest first.
    pending: Vec<PendingRoute>,
}

impl<StoreState> App<StoreState, NoIdentity> {
    /// Join this application to its deployment's mesh as `identity`.
    ///
    /// [`App::open`] opens the mesh session. Every
    /// [`expose`](super::RemoteActor::expose)d actor becomes callable by this node's AID
    /// once [`OpenApp::ready`] returns, and [`RunningApp::remote`] reaches actors on peer
    /// nodes.
    ///
    /// The deployment is [`DeploymentMode::Production`]: an identity whose
    /// proofs are only simulated does not open. Tests and examples opt in to
    /// simulated proofs with [`test_identity`](Self::test_identity).
    pub fn identity<Id: MeshIdentity>(self, identity: Id) -> App<StoreState, HasIdentity<Id>> {
        self.with_mode(identity, DeploymentMode::Production)
    }

    /// Join the mesh like [`identity`](Self::identity), explicitly allowing
    /// simulated proofs ([`DeploymentMode::ExplicitTest`]) for tests and
    /// examples.
    pub fn test_identity<Id: MeshIdentity>(self, identity: Id) -> App<StoreState, HasIdentity<Id>> {
        self.with_mode(identity, DeploymentMode::ExplicitTest)
    }

    fn with_mode<Id: MeshIdentity>(
        self,
        identity: Id,
        mode: DeploymentMode,
    ) -> App<StoreState, HasIdentity<Id>> {
        self.with_identity(HasIdentity {
            identity,
            mode,
            forwarding: ForwardingMode::Disabled,
        })
    }
}

impl<StoreState, Id: MeshIdentity> App<StoreState, HasIdentity<Id>> {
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

impl<Id: MeshIdentity> OpenedMesh<Id> {
    pub(super) const fn mesh(&self) -> &Arc<Mesh<Id>> {
        &self.mesh
    }

    /// Claim `protocol` for `actor` before it starts.
    pub(super) fn claim_protocol(
        &mut self,
        protocol: &'static str,
        actor: &'static str,
    ) -> Result<(), StartupRefusal> {
        match self.protocols.insert(protocol, actor) {
            None => Ok(()),
            Some(first) => Err(StartupRefusal::DuplicateProtocol {
                protocol,
                first,
                second: actor,
            }),
        }
    }

    /// Answer peers' calls of `exposed` with `responder` once the application is ready.
    pub(super) fn expose_when_ready<R: Responder>(
        &mut self,
        exposed: ExposedProtocol,
        responder: R,
    ) -> Result<(), StartupRefusal> {
        let pending = self
            .mesh
            .serve(exposed, responder)
            .map_err(StartupRefusal::Mesh)?;
        self.pending.push(PendingRoute::Actor(pending));
        Ok(())
    }

    pub(super) fn open_gate_when_ready(&mut self, gate: DeferredTopicGate) {
        self.pending.push(PendingRoute::TopicGate(gate));
    }

    /// Publish, and on a refusal withdraw what was declared into `routes`.
    async fn publish_or_abandon(
        &mut self,
        advertised: Vec<AdvertisedProtocol>,
        routes: &mut HeldRoutes,
    ) -> Result<(), ExposeFailure> {
        let published = self.publish(advertised, routes).await;
        if published.is_err() {
            abandon(&self.mesh, routes).await;
        }
        published
    }

    /// Declare discovery, then authorize and sign it, declare every route, and publish it.
    async fn publish(
        &mut self,
        advertised: Vec<AdvertisedProtocol>,
        routes: &mut HeldRoutes,
    ) -> Result<(), ExposeFailure> {
        let opens_gate = self
            .pending
            .iter()
            .any(|route| matches!(route, PendingRoute::TopicGate(_)));
        if opens_gate && self.mesh.identity().network().layout.kind() == NetworkLayoutKind::Client {
            return Err(MeshStartupError::Declaration(Box::new(
                std::io::Error::other(
                    "verified topic admission gate requires Peer or Router mesh layout",
                ),
            )));
        }
        let forwarding_support = match self.forwarding {
            ForwardingMode::Disabled => ForwardingSupport::Disabled,
            ForwardingMode::Enabled(_) => ForwardingSupport::Enabled,
        };
        if self.pending.is_empty() && matches!(self.forwarding, ForwardingMode::Disabled) {
            return Ok(());
        }
        let advertised = self.mesh.declare_discovery(advertised, forwarding_support);
        // Phase A: authorize and sign the advertisement before any Zenoh route is declared.
        let prepared = self
            .mesh
            .prepare_advertisement(advertised.clone(), forwarding_support)
            .await?;
        // Phase B: declare all actor routes, deferred topic admission gates, and gateway routes.
        for route in self.pending.drain(..) {
            match route {
                PendingRoute::Actor(pending) => {
                    routes.exposures.push(self.mesh.declare(pending).await?);
                }
                PendingRoute::TopicGate(gate) => gate.activate(&self.mesh).await?,
            }
        }
        if let ForwardingMode::Enabled(config) = self.forwarding {
            routes
                .exposures
                .extend(self.mesh.expose_gateway(config).await?);
        }
        // Phase C: publish pull + push discovery monotonically under the update lock.
        self.mesh
            .publish_initial_discovery(advertised, forwarding_support, prepared)
            .await
    }
}

impl<Id: MeshIdentity> AppIdentity for HasIdentity<Id> {
    type Opened = OpenedMesh<Id>;

    async fn open(self) -> Result<OpenedMesh<Id>, StartupError> {
        let mesh = Mesh::open(self.identity, self.mode)
            .await
            .map_err(|error| StartupError::Mesh {
                error,
                started: ShutdownReport::new(Vec::new()),
            })?;
        mesh.boot().close();
        let mesh = Arc::new(mesh);
        let (outbound, pool) = OutboundMeshPool::over(Arc::clone(&mesh));
        Ok(OpenedMesh {
            mesh,
            outbound,
            pool: Some(pool),
            forwarding: self.forwarding,
            protocols: BTreeMap::new(),
            pending: Vec::new(),
        })
    }

    #[cfg(feature = "durable")]
    fn host_identity(opened: &OpenedMesh<Id>) -> Option<Arc<HostIdentity>> {
        let identity = opened.mesh.identity();
        Some(Arc::new(HostIdentity {
            deployment: identity.deployment().clone(),
            holder: Holder {
                node: identity.node_aid().clone(),
                runtime: opened.mesh.runtime().clone(),
            },
        }))
    }

    async fn host<'a>(
        opened: &'a mut OpenedMesh<Id>,
        custody: &'a mut Custody,
    ) -> Result<Option<MeshLease>, StartupRefusal> {
        let Some(pool) = opened.pool.take() else {
            return Ok(None);
        };
        let hosted = MeshLease::start(
            Arc::clone(&opened.mesh),
            opened.outbound.clone(),
            pool,
            custody,
        )
        .await;
        #[cfg(feature = "durable")]
        {
            let identity = opened.mesh.identity();
            let address = MemberAddress {
                endpoint: identity.node_aid().to_qb64().into(),
                sender: identity.principal().to_qb64().into(),
            };
            let MeshedGroups { groups, transport } =
                MeshedGroups::of(address, opened.outbound.clone());
            custody.shard_groups = groups;
            custody.shard_transport = Some(transport);
        }
        if hosted.is_err() {
            // The refusal says why the application did not open; nothing had been declared.
            let _closed = opened.mesh.close().await;
        }
        hosted.map(Some)
    }

    #[cfg(feature = "durable")]
    fn expose_shards(
        opened: &mut OpenedMesh<Id>,
        groups: &ShardGroups,
    ) -> Result<(), StartupRefusal> {
        if groups.is_empty() {
            return Ok(());
        }
        let protocol = ShardResponder::protocol();
        opened.claim_protocol(protocol.name, ShardResponder::ACTOR)?;
        opened.expose_when_ready(protocol, ShardResponder::new(groups))
    }

    async fn expose<'a>(
        opened: &'a mut OpenedMesh<Id>,
        mesh: Option<&'a mut MeshLease>,
    ) -> Result<(), ExposeFailure> {
        // `host` gave out a lease, so it is missing only when `host` was never called.
        let lease = mesh.ok_or(MeshStartupError::NotReady)?;
        let advertised: Vec<_> = opened
            .pending
            .iter()
            .filter_map(|route| match route {
                PendingRoute::Actor(pending) => Some(pending.advertised()),
                PendingRoute::TopicGate(_) => None,
            })
            .collect();
        // Caller-only nodes bind their placement session too (`PLACE-05`).
        opened.mesh.prepare_placed_session(&advertised).await?;
        let mut routes = HeldRoutes::default();
        let published = opened.publish_or_abandon(advertised, &mut routes).await;
        if let Err(mut unheld) = lease.hold(routes).await {
            abandon(&opened.mesh, &mut unheld).await;
            published?;
            return Err(MeshStartupError::Declaration(Box::new(
                std::io::Error::other("the task that owns the mesh has ended"),
            )));
        }
        published?;
        opened.mesh.boot().release();
        Ok(())
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's store"
)]
impl<StoreState: ApplicationStore, Id: MeshIdentity> OpenApp<StoreState, HasIdentity<Id>> {
    /// A cloneable runtime [`MeshControl`] handle for roaming LAN fail-back, dynamic
    /// connect-endpoint updates, job routes, and immediate principal revocation (`B11`).
    ///
    /// Take it before [`Self::ready`]: a [`RunningApp`] does not name its identity provider.
    #[must_use]
    pub fn mesh_control(&self) -> MeshControl<Id> {
        MeshControl::new(Arc::clone(self.opened.mesh()))
    }

    /// A cloneable [`MeshDialer`] that dials federated nodes and builds remote references
    /// after [`Self::ready`] consumes this application.
    #[must_use]
    pub fn dialer(&self) -> MeshDialer {
        MeshDialer::new(self.opened.outbound.clone())
    }

    /// The addresses this node listens on, each with the port the system assigned.
    ///
    /// Peers can link with them already, but reach no actor before [`Self::ready`].
    #[must_use]
    pub fn bound_locators(&self) -> Vec<String> {
        self.opened.mesh.bound_locators()
    }

    /// The typed reference of actor `A` exposed on the peer node `peer`, to hand to an actor
    /// of this application.
    ///
    /// Nothing is sent until a method is called. A call works as soon as this application
    /// opened; one to this node itself works once it is [`ready`](Self::ready).
    #[must_use]
    pub fn remote<A: RemoteProtocol>(&self, peer: NodeAid) -> RemoteRef<A> {
        remote_ref::<A>(self.opened.outbound.clone(), peer)
    }

    /// Build a bounded, compile-time read-only fan-out reference across `peers`
    /// (`QUERY-01..04`).
    ///
    /// # Errors
    /// As [`RunningApp::remote_fan_out`].
    pub fn remote_fan_out<A: RemoteFanOutProtocol>(
        &self,
        peers: Vec<NodeAid>,
    ) -> Result<RemoteFanOutRef<A>, RemoteRefusal> {
        fan_out_ref::<A>(self.opened.outbound.clone(), peers)
    }
}

impl RunningApp {
    fn outbound(&self) -> OutboundMesh {
        self.started
            .mesh
            .as_ref()
            .map_or(OutboundMesh::NoIdentity, |mesh| mesh.outbound().clone())
    }

    /// A cloneable [`MeshDialer`] that dials federated nodes and builds remote references
    /// while `RunningApp::run_until_shutdown_signal` or `RunningApp::serve` owns this
    /// application.
    ///
    /// In an application without an identity, calls on the returned dialer refuse with
    /// [`DialError::NoIdentity`] or [`RemoteRefusal::NoIdentity`].
    #[must_use]
    pub fn dialer(&self) -> MeshDialer {
        MeshDialer::new(self.outbound())
    }

    /// The typed reference of actor `A` exposed on the peer node `peer`.
    ///
    /// Nothing is sent until a method is called. In an application without an identity
    /// every call is refused with [`RemoteRefusal::NoIdentity`]; [`Self::try_remote`]
    /// reports that at once.
    ///
    /// When `peer` is this node and it exposes `A` itself, a call leaves the transport out.
    /// It is sealed and admitted like any other: revocation, operation permission and
    /// [`MeshIdentity::authorize_inbound`] all apply.
    #[must_use]
    pub fn remote<A: RemoteProtocol>(&self, peer: NodeAid) -> RemoteRef<A> {
        remote_ref::<A>(self.outbound(), peer)
    }

    /// [`Self::remote`], refused at once in an application that joined no mesh.
    ///
    /// # Errors
    /// Returns [`RemoteRefusal::NoIdentity`].
    pub fn try_remote<A: RemoteProtocol>(
        &self,
        peer: NodeAid,
    ) -> Result<RemoteRef<A>, RemoteRefusal> {
        let outbound = self.outbound();
        outbound.pooled()?;
        Ok(remote_ref::<A>(outbound, peer))
    }

    /// Build a bounded, compile-time read-only fan-out reference across `peers`
    /// (`QUERY-01..04`).
    ///
    /// # Errors
    /// Returns [`RemoteRefusal::NoIdentity`] in an application that joined no mesh, or
    /// [`RemoteRefusal::Query`] if `peers` is empty, contains duplicates, or exceeds
    /// the local mesh's configured `QueryLimits::max_fan_out_responders`.
    pub fn remote_fan_out<A: RemoteFanOutProtocol>(
        &self,
        peers: Vec<NodeAid>,
    ) -> Result<RemoteFanOutRef<A>, RemoteRefusal> {
        fan_out_ref::<A>(self.outbound(), peers)
    }

    /// Link with the node `expected_aid` of another mesh at `locator` (`host:port`, with or
    /// without `tls/`), and return the reference of its actor `A`.
    ///
    /// The TLS handshake succeeds only with the holder of `expected_aid`, and only an actor
    /// that node exposes with
    /// [`expose_federated`](super::RemoteActor::expose_federated) can be called. Dialing the
    /// same node at the same address again reuses the open link. The application keeps a
    /// bounded number of links and closes the least recently used one to make room, once the
    /// calls running over it have ended; a reference over a closed link is refused, so dial
    /// again.
    ///
    /// # Errors
    /// Returns [`DialError`].
    pub async fn dial<A: RemoteProtocol>(
        &self,
        locator: &str,
        expected_aid: NodeAid,
    ) -> Result<RemoteRef<A>, DialError> {
        dial_ref::<A>(self.outbound(), locator, expected_aid).await
    }

    /// Replace the TLS key and certificate that the next handshakes present, without closing
    /// an open link.
    ///
    /// # Errors
    /// Returns [`CarrierRotationError`]; the former key and certificate stay in use then.
    pub async fn rotate_tls_carrier(&self) -> Result<(), CarrierRotationError> {
        self.outbound().rotate_tls_carrier().await
    }

    /// The addresses this node listens on for mesh links, each with the port the system
    /// assigned; empty without a mesh identity.
    #[must_use]
    pub fn bound_locators(&self) -> Vec<String> {
        self.started
            .mesh
            .as_ref()
            .map_or_else(Vec::new, |mesh| mesh.locators().to_vec())
    }
}

async fn dial_ref<A: RemoteProtocol>(
    outbound: OutboundMesh,
    locator: &str,
    expected_aid: NodeAid,
) -> Result<RemoteRef<A>, DialError> {
    let dialed = outbound.dial(locator, expected_aid).await?;
    Ok(RemoteCaller::dialed(outbound, dialed, A::PROTOCOL)
        .with_schema_version(A::SCHEMA_VERSION)
        .into())
}

fn remote_ref<A: RemoteProtocol>(outbound: OutboundMesh, peer: NodeAid) -> RemoteRef<A> {
    RemoteCaller::new(outbound, peer, A::PROTOCOL)
        .with_schema_version(A::SCHEMA_VERSION)
        .into()
}

fn fan_out_ref<A: RemoteFanOutProtocol>(
    outbound: OutboundMesh,
    peers: Vec<NodeAid>,
) -> Result<RemoteFanOutRef<A>, RemoteRefusal> {
    let caller = FanOutCaller::new(
        outbound,
        peers,
        A::PROTOCOL,
        A::SCHEMA_VERSION,
        actor_operation_policy::<A>,
    )?;
    Ok(caller.into())
}

/// Take back everything a refused publication had declared.
async fn abandon<Id: MeshIdentity>(mesh: &Mesh<Id>, routes: &mut HeldRoutes) {
    // Fence new acquisitions before the unbounded route drain below; installed grants
    // stay live while routes drain under them.
    mesh.end_placed_session(PlacedSessionEnd::Abandoned);
    // Every route and any activated deferred topic admission gate stops serving and
    // drains before the grants are released, so no call admitted under them runs once
    // a peer can acquire the scope; withdrawing waits on each serving task even when
    // undeclaring fails.
    routes.withdraw(mesh).await;
    routes.record(mesh.close_topics().await);
    mesh.abandon_placed_session().await;
}

#[cfg(all(test, feature = "durable", not(bombay_layer_check)))]
#[path = "../../tests/application_remote_whitebox/mod.rs"]
mod tests;

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/application_remote_whitebox/abandon_order.rs"]
mod abandon_order_tests;

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/application_remote_whitebox/own_node.rs"]
mod own_node_tests;
