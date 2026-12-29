//! Inbound actor route exposures and query answering on a running [`Mesh`].

use core::fmt;
use core::num::NonZeroU64;
use std::collections::BTreeMap;
use std::sync::Arc;

use arc_swap::ArcSwap;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::task::JoinSet;
use zenoh::query::{Query, Queryable};

use super::binary_envelope;
use super::envelope;
use super::ingress::{Charged, IngressError, try_retain_charged};
use super::json;
use super::key::QueryKey;
use super::keys::{actor_complete_key, actor_key, federated_actor_key, federated_discovery_key};
use super::mesh::{
    Admission, CallOutput, EncodedOutput, Mesh, MeshCloseError, MeshIdentity, MeshStartupError,
    RemoteRefusal, Responder, ResponderFailure, Sealed,
};
use super::session::TransportSession;
use crate::domain::wire::query::{
    CommittedFraming, ExpectedEpoch, MilestoneMode, OwnershipEpoch, QueryWireDirective,
    ResponderIdentity,
};
use crate::ports::identity::{AdvertisedProtocol, ProofSubject, ProtocolName, RequestBinding};

/// Queries one exposed route retains, queued or being answered.
pub(super) const IN_FLIGHT: usize = 64;

/// Replies one in-process request receives: an accepted milestone and the final one.
const LOCAL_REPLIES: usize = 2;

/// Who may reach an exposed actor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ExposureReach {
    /// The nodes of this mesh.
    Cluster,
    /// The nodes of this mesh, and any node that dials this one.
    Federated,
}

/// Whether a declared Zenoh queryable advertises itself as complete for `QueryTarget::AllComplete` (`QUERY-02`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RouteCompleteness {
    Complete,
    Incomplete,
}

/// A declared route and the bounded queue of the queries it retains.
pub(crate) struct Retaining {
    pub(crate) queryable: Queryable<()>,
    pub(super) queue: mpsc::Receiver<Charged<Query>>,
}

async fn declare_retained_queryable(
    session: &TransportSession,
    route: QueryKey,
    completeness: RouteCompleteness,
    ingress: mpsc::Sender<Charged<Query>>,
    capacity: Arc<Semaphore>,
) -> Result<Queryable<()>, MeshStartupError> {
    session
        .native()
        .declare_queryable(String::from(route))
        .complete(matches!(completeness, RouteCompleteness::Complete))
        .callback(move |query| {
            // shortcut: a query beyond the in-flight bound is dropped
            // unanswered and its caller observes uncertainty.
            drop(try_retain_charged(&ingress, &capacity, query));
        })
        .await
        .map_err(MeshStartupError::Declaration)
}

/// Declare `route`, retaining at most [`IN_FLIGHT`] queries without
/// blocking the transport's receive path.
pub(crate) async fn retaining(
    session: &TransportSession,
    route: QueryKey,
    completeness: RouteCompleteness,
) -> Result<Retaining, MeshStartupError> {
    let capacity = Arc::new(Semaphore::new(IN_FLIGHT));
    let (ingress, queue) = mpsc::channel(IN_FLIGHT);
    let queryable =
        declare_retained_queryable(session, route, completeness, ingress, capacity).await?;
    Ok(Retaining { queryable, queue })
}

/// The actor that one set of routes calls.
struct Route<R> {
    protocol: ProtocolName,
    responder: Arc<R>,
    /// The federated route on which this node advertises the actor, if it has one.
    advertised_on: Option<Arc<str>>,
}

impl<R> Clone for Route<R> {
    fn clone(&self) -> Self {
        Self {
            protocol: self.protocol.clone(),
            responder: Arc::clone(&self.responder),
            advertised_on: self.advertised_on.clone(),
        }
    }
}

struct DeclaredRoute {
    key: QueryKey,
    completeness: RouteCompleteness,
}

struct Serving {
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

/// A loop that answers calls of one actor, and the bounded queue that feeds it.
struct ServingLoop {
    ingress: mpsc::Sender<Charged<Query>>,
    capacity: Arc<Semaphore>,
    local: mpsc::Sender<Charged<LocalRequest>>,
    serving: Serving,
}

/// One exposed actor whose loops run and whose routes are not declared yet.
///
/// Dropping it ends the loops, which have nothing to answer.
pub(crate) struct PendingExposure {
    protocol: ProtocolName,
    schema_version: NonZeroU64,
    cluster: ServingLoop,
    federated: Option<ServingLoop>,
}

impl PendingExposure {
    /// What discovery tells peers about this actor.
    pub(crate) fn advertised(&self) -> AdvertisedProtocol {
        AdvertisedProtocol {
            protocol: self.protocol.clone(),
            schema_version: self.schema_version,
        }
    }
}

/// One exposed actor's routes on the mesh.
pub(crate) struct Exposure {
    queryables: Vec<Queryable<()>>,
    serving: Vec<Serving>,
    /// The actor's entry among the routes that calls from this node take.
    local: Option<LocalRegistration>,
}

/// Ends the in-process route of one protocol when dropped.
struct LocalRegistration {
    routes: LocalRoutes,
    protocol: ProtocolName,
}

impl Drop for LocalRegistration {
    fn drop(&mut self) {
        self.routes.remove(&self.protocol);
    }
}

impl Exposure {
    pub(crate) fn new(
        queryable: Queryable<()>,
        stop: oneshot::Sender<()>,
        serving: JoinHandle<()>,
    ) -> Self {
        Self {
            queryables: vec![queryable],
            serving: vec![Serving {
                stop,
                task: serving,
            }],
            local: None,
        }
    }

    fn join(mut self, other: Self) -> Self {
        self.queryables.extend(other.queryables);
        self.serving.extend(other.serving);
        self
    }

    /// Stop admitting queries, then answer every query already retained.
    pub(crate) async fn withdraw(self) -> Result<(), MeshCloseError> {
        drop(self.local);
        let mut failure = None;
        // The complete route is declared last and must stop attracting fan-outs first.
        for queryable in self.queryables.into_iter().rev() {
            if let Err(error) = queryable.undeclare().await {
                MeshCloseError::combine(&mut failure, MeshCloseError::Withdraw(error));
            }
        }
        for serving in self.serving {
            if let Err(error) = serving.end().await {
                MeshCloseError::combine(&mut failure, error);
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

impl Serving {
    async fn end(self) -> Result<(), MeshCloseError> {
        // The serving task may already have ended; it then needs no signal.
        let _already_ended: Result<(), ()> = self.stop.send(());
        self.task.await.map_err(MeshCloseError::Serving)
    }
}

/// A sealed request from this node, and where its sealed replies go.
struct LocalRequest {
    request: Sealed,
    replies: mpsc::Sender<Sealed>,
}

/// The way to an actor this node exposes that leaves the transport out.
#[derive(Clone, Debug)]
pub(crate) struct LocalRoute {
    schema_version: NonZeroU64,
    requests: mpsc::Sender<Charged<LocalRequest>>,
    /// The bound that this node's calls share with the queries of cluster peers.
    capacity: Arc<Semaphore>,
}

impl fmt::Debug for LocalRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("LocalRequest")
    }
}

impl LocalRoute {
    /// Hand `request` to the loop that answers peers.
    pub(super) fn submit(&self, request: Sealed) -> Result<mpsc::Receiver<Sealed>, RemoteRefusal> {
        let (replies, answered) = mpsc::channel(LOCAL_REPLIES);
        try_retain_charged(
            &self.requests,
            &self.capacity,
            LocalRequest { request, replies },
        )
        .map(|()| answered)
        .map_err(|refused| match refused {
            IngressError::Queue {
                cause: mpsc::error::TrySendError::Closed(_),
            } => RemoteRefusal::Unreachable,
            IngressError::Capacity { .. }
            | IngressError::Queue {
                cause: mpsc::error::TrySendError::Full(_),
            } => RemoteRefusal::QueryCapacity,
        })
    }
}

/// The actors whose routes are declared, by protocol.
#[derive(Clone, Default)]
pub(super) struct LocalRoutes(Arc<ArcSwap<BTreeMap<ProtocolName, LocalRoute>>>);

impl LocalRoutes {
    pub(super) fn find(
        &self,
        protocol: &ProtocolName,
        schema_version: NonZeroU64,
    ) -> Option<LocalRoute> {
        self.0
            .load()
            .get(protocol)
            .filter(|route| route.schema_version == schema_version)
            .cloned()
    }

    fn insert(&self, protocol: &ProtocolName, route: &LocalRoute) -> LocalRegistration {
        self.0.rcu(|known| {
            let mut known = BTreeMap::clone(known);
            known.insert(protocol.clone(), route.clone());
            known
        });
        LocalRegistration {
            routes: self.clone(),
            protocol: protocol.clone(),
        }
    }

    fn remove(&self, protocol: &ProtocolName) {
        self.0.rcu(|known| {
            let mut known = BTreeMap::clone(known);
            known.remove(protocol);
            known
        });
    }
}

/// What one exposed actor is reached as.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ExposedProtocol {
    pub(crate) name: &'static str,
    pub(crate) schema_version: NonZeroU64,
    pub(crate) reach: ExposureReach,
}

impl<Id: MeshIdentity> Mesh<Id> {
    /// Run the loops that will answer verified calls for `exposed` with `responder`. No peer
    /// reaches them before [`Self::declare`].
    pub(crate) fn serve<R: Responder>(
        self: &Arc<Self>,
        exposed: ExposedProtocol,
        responder: R,
    ) -> Result<PendingExposure, MeshStartupError> {
        let ExposedProtocol {
            name,
            schema_version,
            reach,
        } = exposed;
        let protocol =
            ProtocolName::try_from(Box::from(name)).map_err(|cause| MeshStartupError::Name {
                field: "protocol",
                cause,
            })?;
        let node = self.identity_ref().node_aid();
        // A protocol that is no single route segment is refused before anything runs
        // (`DISC-02`).
        let _validated_key = actor_key(node, name).map_err(MeshStartupError::Key)?;
        let responder = Arc::new(responder);
        // Federated peers get their own queue, so that a flood from another domain never
        // takes a slot from a cluster peer.
        let federated = match reach {
            ExposureReach::Cluster => None,
            ExposureReach::Federated => {
                let discovery =
                    federated_discovery_key(node, name).map_err(MeshStartupError::Key)?;
                Some(self.start_loop(Route {
                    protocol: protocol.clone(),
                    responder: Arc::clone(&responder),
                    advertised_on: Some(Arc::from(discovery.as_str())),
                }))
            }
        };
        let cluster = self.start_loop(Route {
            protocol: protocol.clone(),
            responder,
            advertised_on: None,
        });
        Ok(PendingExposure {
            protocol,
            schema_version,
            cluster,
            federated,
        })
    }

    fn start_loop<R: Responder>(self: &Arc<Self>, route: Route<R>) -> ServingLoop {
        let (ingress, queue) = mpsc::channel(IN_FLIGHT);
        let (local, local_queue) = mpsc::channel(IN_FLIGHT);
        let (stop, stopped) = oneshot::channel();
        let requests = Requests {
            peers: queue,
            local: local_queue,
        };
        let task = tokio::spawn(serve(Arc::clone(self), route, requests, stopped));
        ServingLoop {
            ingress,
            capacity: Arc::new(Semaphore::new(IN_FLIGHT)),
            local,
            serving: Serving { stop, task },
        }
    }

    /// Declare the routes of `pending`: peers reach its actor from now on.
    pub(crate) async fn declare(
        &self,
        pending: PendingExposure,
    ) -> Result<Exposure, MeshStartupError> {
        let PendingExposure {
            protocol,
            schema_version,
            cluster,
            federated,
        } = pending;
        let node = self.identity_ref().node_aid();
        let name = protocol.as_str();
        let local = LocalRoute {
            schema_version,
            requests: cluster.local.clone(),
            capacity: Arc::clone(&cluster.capacity),
        };
        let routes = [
            DeclaredRoute {
                key: actor_key(node, name).map_err(MeshStartupError::Key)?,
                completeness: RouteCompleteness::Incomplete,
            },
            DeclaredRoute {
                key: actor_complete_key(node, name, self.runtime_ref())
                    .map_err(MeshStartupError::Key)?,
                completeness: RouteCompleteness::Complete,
            },
        ];
        let mut exposure = self.declare_routes(cluster, routes).await?;
        if let Some(federated) = federated {
            match self.declare_federated(&protocol, federated).await {
                Ok(federated) => exposure = exposure.join(federated),
                Err(error) => {
                    let _rolled_back = exposure.withdraw().await;
                    return Err(error);
                }
            }
        }
        exposure.local = Some(self.local_routes_ref().insert(&protocol, &local));
        Ok(exposure)
    }

    async fn declare_federated(
        &self,
        protocol: &ProtocolName,
        serving: ServingLoop,
    ) -> Result<Exposure, MeshStartupError> {
        let node = self.identity_ref().node_aid();
        let calls = federated_actor_key(node, protocol.as_str()).map_err(MeshStartupError::Key)?;
        let discovery =
            federated_discovery_key(node, protocol.as_str()).map_err(MeshStartupError::Key)?;
        let routes = [calls, discovery].map(|key| DeclaredRoute {
            key,
            completeness: RouteCompleteness::Incomplete,
        });
        let exposure = self.declare_routes(serving, routes).await?;
        self.links_ref().accept_federated();
        Ok(exposure)
    }

    /// Declare `declared` over the one bounded queue of `serving`.
    async fn declare_routes(
        &self,
        serving: ServingLoop,
        declared: [DeclaredRoute; 2],
    ) -> Result<Exposure, MeshStartupError> {
        let ServingLoop {
            ingress,
            capacity,
            local: _,
            serving,
        } = serving;
        let mut queryables = Vec::with_capacity(declared.len());
        for DeclaredRoute { key, completeness } in declared {
            let outcome = declare_retained_queryable(
                self.session_ref(),
                key,
                completeness,
                ingress.clone(),
                Arc::clone(&capacity),
            )
            .await;
            match outcome {
                Ok(queryable) => queryables.push(queryable),
                Err(error) => {
                    for queryable in queryables {
                        drop(queryable.undeclare().await);
                    }
                    let _rolled_back = serving.end().await;
                    return Err(error);
                }
            }
        }
        Ok(Exposure {
            queryables,
            serving: vec![serving],
            local: None,
        })
    }

    /// Expose an actor whose routes need no boot order.
    #[cfg(all(test, not(bombay_layer_check)))]
    pub(crate) async fn expose<R: Responder>(
        self: &Arc<Self>,
        protocol: &'static str,
        reach: ExposureReach,
        responder: R,
    ) -> Result<Exposure, MeshStartupError> {
        let pending = self.serve(
            ExposedProtocol {
                name: protocol,
                schema_version: NonZeroU64::MIN,
                reach,
            },
            responder,
        )?;
        self.declare(pending).await
    }
}

/// The calls one loop answers.
struct Requests {
    peers: mpsc::Receiver<Charged<Query>>,
    local: mpsc::Receiver<Charged<LocalRequest>>,
}

async fn serve<Id: MeshIdentity, R: Responder>(
    mesh: Arc<Mesh<Id>>,
    route: Route<R>,
    requests: Requests,
    mut stopped: oneshot::Receiver<()>,
) {
    let Requests {
        mut peers,
        mut local,
    } = requests;
    let mut answering = JoinSet::new();
    loop {
        let inbound = tokio::select! {
            // What was accepted before the withdrawal is still answered below.
            _withdrawn = &mut stopped, if !stopped.is_terminated() => {
                peers.close();
                local.close();
                continue;
            }
            Some(retained) = peers.recv() => Inbound::Peer(retained),
            Some(request) = local.recv() => Inbound::Local(request),
            // An unwound answer leaves only its own caller uncertain.
            Some(_answered) = answering.join_next(), if !answering.is_empty() => continue,
            else => break,
        };
        answering.spawn(answer(Arc::clone(&mesh), route.clone(), inbound));
    }
}

/// One sealed request, from a peer or from this node.
enum Inbound {
    Peer(Charged<Query>),
    Local(Charged<LocalRequest>),
}

/// Where the replies to one request go.
#[derive(Clone, Copy)]
enum ReplyPath<'a> {
    Peer(&'a Query),
    Local(&'a mpsc::Sender<Sealed>),
}

impl ReplyPath<'_> {
    /// A lost reply leaves the caller uncertain, whether the transport drops it or the
    /// caller stopped waiting.
    async fn send(self, sealed: Sealed) {
        match self {
            Self::Peer(query) => drop(
                query
                    .reply(query.key_expr().clone(), sealed.protected)
                    .attachment(sealed.proof.into_vec())
                    .await,
            ),
            Self::Local(replies) => drop(replies.send(sealed).await),
        }
    }
}

async fn send_accepted_milestone<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    replies: ReplyPath<'_>,
    binding: &RequestBinding,
    responder: &ResponderIdentity,
) -> Option<()> {
    let accepted = envelope::encode_accepted_reply(binding, responder).ok()?;
    if accepted.len() > mesh.limits_ref().input_bytes.get() {
        return None;
    }
    let sealed = mesh
        .seal(accepted, ProofSubject::Reply(binding))
        .await
        .ok()?;
    json::check(&sealed.protected, &sealed.proof, mesh.limits_ref()).ok()?;
    replies.send(sealed).await;
    Some(())
}

/// Check that this node still hosts `binding` under the epoch it admitted.
///
/// A node that lost the actor while the call ran or waited proves nothing
/// about the call, so it answers nothing.
fn recheck_hosting<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    binding: &RequestBinding,
    directive: QueryWireDirective,
    hosting_epoch: Option<OwnershipEpoch>,
) -> Option<()> {
    let post_expected = hosting_epoch.map_or(directive.expected_epoch(), ExpectedEpoch::Exact);
    matches!(
        mesh.identity_ref().authorize_hosting(binding, post_expected),
        Ok(current) if current == hosting_epoch
    )
    .then_some(())
}

/// Seal the proof that this node shed `binding` before any method ran.
///
/// Unlike a committed reply, an oversized overload reply is dropped here: it
/// carries no output the caller could be owed an exact wire-limit refusal for.
async fn seal_overloaded_reply<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    binding: &RequestBinding,
    directive: QueryWireDirective,
    hosting_epoch: Option<OwnershipEpoch>,
    responder: &ResponderIdentity,
) -> Option<Sealed> {
    recheck_hosting(mesh, binding, directive, hosting_epoch)?;
    let overloaded = envelope::encode_overloaded_reply(binding, responder).ok()?;
    if overloaded.len() > mesh.limits_ref().input_bytes.get() {
        return None;
    }
    let sealed = mesh
        .seal(overloaded, ProofSubject::Reply(binding))
        .await
        .ok()?;
    json::check(&sealed.protected, &sealed.proof, mesh.limits_ref()).ok()?;
    Some(sealed)
}

async fn seal_committed_reply<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    binding: &RequestBinding,
    directive: QueryWireDirective,
    hosting_epoch: Option<OwnershipEpoch>,
    responder: &ResponderIdentity,
    output: &CallOutput,
) -> Option<Sealed> {
    recheck_hosting(mesh, binding, directive, hosting_epoch)?;
    let framing = if matches!(
        directive,
        QueryWireDirective::Command {
            milestones: MilestoneMode::FinalOnly,
            ..
        }
    ) && hosting_epoch.is_none()
    {
        CommittedFraming::Legacy
    } else {
        CommittedFraming::Explicit
    };
    let reply = match output.encoded_ref() {
        EncodedOutput::Json(value) => {
            envelope::encode_committed_reply(binding, responder, framing, value).ok()?
        }
        EncodedOutput::Binary(bytes) => {
            binary_envelope::encode_binary_committed_reply(binding, responder, framing, bytes)
                .ok()?
        }
    };
    // Outbound `CommittedReply` intentionally skips local `input_bytes`/`json::check` drops so
    // the caller's ingress `verify_reply_sample` surfaces exact `Uncertain(WireLimits(InputBytes |
    // ProofBytes))` instead of opaque `NoReply` (preserving pre-#476
    // `remote_edge_cases::wire_limits_exact_and_plus_one_request_reply_and_proof`).
    mesh.seal(reply, ProofSubject::Reply(binding)).await.ok()
}

async fn answer<Id: MeshIdentity, R: Responder>(
    mesh: Arc<Mesh<Id>>,
    route: Route<R>,
    inbound: Inbound,
) {
    // `inbound` disposes its request before releasing that request's in-flight charge.
    match &inbound {
        Inbound::Peer(retained) => {
            let query = &retained.original;
            let asks_discovery = route
                .advertised_on
                .as_deref()
                .is_some_and(|key| key == query.key_expr().as_str());
            if asks_discovery {
                mesh.answer_federated_discovery(&route.protocol, query)
                    .await;
                return;
            }
            let (Some(payload), Some(proof)) = (query.payload(), query.attachment()) else {
                return;
            };
            let limits = mesh.limits_ref();
            if payload.len() > limits.input_bytes.get() || proof.len() > limits.proof_bytes.get() {
                return;
            }
            let request = SealedCall {
                protected: &payload.to_bytes(),
                proof: &proof.to_bytes(),
                replies: ReplyPath::Peer(query),
            };
            answer_call(&mesh, &route, request).await;
        }
        Inbound::Local(retained) => {
            let LocalRequest { request, replies } = &retained.original;
            let request = SealedCall {
                protected: &request.protected,
                proof: &request.proof,
                replies: ReplyPath::Local(replies),
            };
            answer_call(&mesh, &route, request).await;
        }
    }
}

struct SealedCall<'a> {
    protected: &'a [u8],
    proof: &'a [u8],
    replies: ReplyPath<'a>,
}

async fn answer_call<Id: MeshIdentity, R: Responder>(
    mesh: &Mesh<Id>,
    route: &Route<R>,
    request: SealedCall<'_>,
) {
    let SealedCall {
        protected,
        proof,
        replies,
    } = request;
    let limits = mesh.limits_ref();
    // A refused request is dropped unanswered: its caller cannot tell it from a lost one.
    let Ok(admission) = mesh
        .admit_with_mutability(
            protected,
            proof,
            &route.protocol,
            |method| route.responder.required_permission(method),
            |method| route.responder.mutability(method),
        )
        .await
    else {
        return;
    };
    let sealed = match admission {
        Admission::Denied { binding, denial } => {
            let Ok(sealed) = mesh
                .seal(
                    denial.protected_bytes().to_vec(),
                    ProofSubject::Denial(&binding),
                )
                .await
            else {
                return;
            };
            if json::check(&sealed.protected, &sealed.proof, limits).is_err() {
                return;
            }
            sealed
        }
        Admission::Call {
            binding,
            directive,
            hosting_epoch,
            call,
        } => {
            let responder = ResponderIdentity {
                host: binding.target.clone(),
                epoch: hosting_epoch,
            };
            if matches!(
                directive,
                QueryWireDirective::Command {
                    milestones: MilestoneMode::AcceptedAndCommitted,
                    ..
                }
            ) && send_accepted_milestone(mesh, replies, &binding, &responder)
                .await
                .is_none()
            {
                return;
            }
            let sealed = match route.responder.respond(call).await {
                Ok(output) => {
                    seal_committed_reply(
                        mesh,
                        &binding,
                        directive,
                        hosting_epoch,
                        &responder,
                        &output,
                    )
                    .await
                }
                Err(error) => match route.responder.failure(&error) {
                    ResponderFailure::Overloaded => {
                        seal_overloaded_reply(mesh, &binding, directive, hosting_epoch, &responder)
                            .await
                    }
                    // An unanswered call leaves its caller uncertain.
                    ResponderFailure::Unproven => None,
                },
            };
            let Some(sealed) = sealed else {
                return;
            };
            sealed
        }
    };
    replies.send(sealed).await;
}
