//! Exposed actors and typed references to actors on peer nodes, with `remote`.

use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::num::NonZeroU64;
use core::ops::Deref;
use core::time::Duration;
use std::sync::Arc;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EventLayer, InitializationTurn,
    InterpreterRequests, MessageProtocol, Never, NoBirths, Protocol, User,
};
use behavior_actors::ShutdownRequested;
use communication::ControlSender;
use tokio::sync::{mpsc, watch};

use super::actor::{ActorRef, LocalCallError, MethodCalls, ProtocolOf, RegisteredActor};
use super::identity::{AppIdentity, CloseFailure, ExposeFailure};
use super::keyed_pool::{KeyedPoolRef, KeyedPooled, StartedKeyedPool};
use super::registration::{
    Registration, StartEntry, StartRegistration, StartRegistrations, Started, StartupError,
    StartupRefusal, start_root,
};
use super::{App, Custody, Pooled, RunningApp, Supervised};
use crate::address::MailAddr;
use crate::capabilities::interpreters::{CustodyRunnable, CustodyTask};
#[cfg(feature = "durable")]
use crate::domain::placement::Holder;
#[cfg(feature = "durable")]
use crate::entity::HostIdentity;
use crate::launch::keep_unread;
#[cfg(test)]
use crate::ports::identity::RuntimeSessionId;
use crate::ports::identity::{
    ActorName, AdvertisedProtocol, DeploymentMode, ForwardingSupport, IdentityNameError, NodeAid,
    OperationPermission, ScopedActorId,
};
use crate::remote_adapter::{
    CallOutput, DuplicateResponderPolicy, ExpectedEpoch, Exposure, FanOutCaller, FanOutReadOptions,
    ForwardingConfig, ForwardingMode, InboundCall, Mesh, MeshCloseError, MeshIdentity,
    MeshStartupError, MilestoneMode, OperationMutability, OperationPolicy, PlacedSessionEnd,
    ReadConsolidation, RemoteCaller, RemoteRefusal, Responder, actor_key,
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

type WithdrawEvent = EventLayer<ShutdownRequested, User<MailAddr, Never>>;

struct MeshFaultWithdrawJob<Id: MeshIdentity> {
    mesh: Arc<Mesh<Id>>,
    withdraw_rx: mpsc::UnboundedReceiver<()>,
    stop_rx: watch::Receiver<bool>,
}

impl<Id: MeshIdentity> CustodyRunnable<WithdrawEvent> for MeshFaultWithdrawJob<Id> {
    async fn run(mut self, _control: ControlSender<WithdrawEvent>) {
        let mut stop_rx = self.stop_rx;
        tokio::select! {
            biased;
            () = async {
                while !*stop_rx.borrow_and_update() {
                    if stop_rx.changed().await.is_err() {
                        break;
                    }
                }
            } => {}
            triggered = self.withdraw_rx.recv() => {
                if triggered.is_some() {
                    let _withdrawn = self.mesh.withdraw_discovery().await;
                }
            }
        }
    }
}

struct MeshFaultWithdrawCustodian<Id: MeshIdentity> {
    job: Option<MeshFaultWithdrawJob<Id>>,
    stop_tx: watch::Sender<bool>,
}

impl<Id: MeshIdentity> Drop for MeshFaultWithdrawCustodian<Id> {
    fn drop(&mut self) {
        self.stop_tx.send_replace(true);
    }
}

impl<Id: MeshIdentity> BehaviorBase for MeshFaultWithdrawCustodian<Id> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Id: MeshIdentity> Behavior for MeshFaultWithdrawCustodian<Id> {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = WithdrawEvent;
    type Sends = InterpreterRequests<CustodyTask<MeshFaultWithdrawJob<Id>>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(match self.job.take() {
            Some(job) => Actions::send(InterpreterRequests::one(CustodyTask::new(job))),
            None => Actions::cont(),
        })
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Owned(ShutdownRequested) => {
                self.stop_tx.send_replace(true);
                Ok(Actions::stop())
            }
            EventLayer::Inner(user) => match user.message {},
        }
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

    #[cfg(feature = "durable")]
    fn fault_withdraw_hook(
        running: &MeshNode<Id>,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Option<mpsc::UnboundedSender<()>>, StartupRefusal>> + Send
    {
        let mesh = Arc::clone(&running.mesh);
        async move {
            let (withdraw_tx, withdraw_rx) = mpsc::unbounded_channel();
            let (stop_tx, stop_rx) = watch::channel(false);
            let custodian = MeshFaultWithdrawCustodian {
                job: Some(MeshFaultWithdrawJob {
                    mesh,
                    withdraw_rx,
                    stop_rx,
                }),
                stop_tx,
            };
            let label = "MeshFaultWithdrawCustodian";
            let root = start_root(label, custodian, Box::new(keep_unread), custody)
                .await
                .map_err(|err| err.of(label))?;
            custody.track_internal_post_family(root.running);
            Ok(Some(withdraw_tx))
        }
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

/// A [`RemoteActor`] whose methods each declare `#[bombay(route_key)]` so inbound
/// remote calls route directly into a [`KeyedPooled`] shard (`B4`).
pub trait KeyedRemoteActor: RemoteActor + MethodCalls {
    /// Concrete partition key extracted from inbound method arguments.
    type RouteKey: Ord + Hash + Clone + Send + Sync + 'static;

    /// Decode an authenticated inbound call, extract [`Self::RouteKey`], and
    /// dispatch onto `pool.for_key(key)`.
    fn dispatch_keyed(
        pool: &KeyedPoolRef<Self, Self::RouteKey>,
        call: InboundCall,
    ) -> impl Future<Output = Result<CallOutput, DispatchError>> + Send + '_;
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
    KeyedPooled<Actor, Key>: StartEntry<Key = Actor, Started = StartedKeyedPool<Actor, Key>>,
    ProtocolOf<Actor>: Protocol<Msg = Actor::Call>,
    Identity: Meshed,
{
    type Entry = Self;

    fn entry(self, _store: &Store) -> Self {
        self
    }
}

struct KeyedDispatcher<Actor: KeyedRemoteActor> {
    pool: KeyedPoolRef<Actor, Actor::RouteKey>,
}

impl<Actor> Responder for KeyedDispatcher<Actor>
where
    Actor: KeyedRemoteActor,
    ProtocolOf<Actor>: Protocol<Msg = Actor::Call>,
{
    type Error = DispatchError;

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
        Actor::dispatch_keyed(&self.pool, call)
    }
}

impl<Actor, Key> StartEntry for ExposedKeyed<Actor, Key>
where
    Actor: KeyedRemoteActor<RouteKey = Key>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    KeyedPooled<Actor, Key>: StartEntry<Key = Actor, Started = StartedKeyedPool<Actor, Key>>,
    ProtocolOf<Actor>: Protocol<Msg = Actor::Call>,
{
    type Key = Actor;
    type Started = StartedKeyedPool<Actor, Key>;

    fn check(&self) -> Result<(), StartupRefusal> {
        StartEntry::check(&self.registration)
    }

    fn exposed_protocol() -> Option<&'static str> {
        Some(<Actor as RemoteActor>::PROTOCOL)
    }

    fn exposed_schema_version() -> NonZeroU64 {
        <Actor as RemoteActor>::SCHEMA_VERSION
    }

    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<StartedKeyedPool<Actor, Key>, StartupRefusal>> + Send + '_
    {
        StartEntry::start(self.registration, custody)
    }

    async fn expose<Id: MeshIdentity>(
        started: &StartedKeyedPool<Actor, Key>,
        mesh: &Arc<Mesh<Id>>,
    ) -> Result<Option<Exposure>, MeshStartupError> {
        let responder = KeyedDispatcher {
            pool: KeyedPoolRef::from_started(started, started.allocations().clone()),
        };
        mesh.expose(<Actor as RemoteActor>::PROTOCOL, responder)
            .await
            .map(Some)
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

    pub(crate) fn from_caller(caller: RemoteCaller<Id>) -> Self {
        Self::new(caller)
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

    pub(crate) fn from_caller(caller: FanOutCaller<Id>) -> Self {
        Self::new(caller)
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

pub(crate) fn actor_operation_policy<A: RemoteActor>(method: &str) -> Option<OperationPolicy> {
    Some(OperationPolicy {
        permission: A::operation_permission(method)?,
        mutability: A::operation_mutability(method)?,
    })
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
