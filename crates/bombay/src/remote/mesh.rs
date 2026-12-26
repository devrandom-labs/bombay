//! One node of the automatic mTLS mesh: its identity, session, calls and exposures.
//!
//! A call is addressed by the target node's AID and the actor's protocol on
//! `bombay/v1/<deployment>/<node>/<protocol>`. The identity provider protects
//! every request, reply, denial, discovery advertisement, and withdrawal; the
//! receiving node checks the verified route and scope, its replay window and
//! the provider's inbound authorization before any actor runs.
//!
//! Discovery advertisements are authenticated by the publishing node's identity
//! and cached in a bounded non-authoritative [`RouteCache`]: foreign nodes
//! cannot overwrite or withdraw another node's routes, and discovery never
//! substitutes for target admission or hosting authority.

mod control;
mod errors;
mod identity;

pub use control::{
    EndpointSelectionReport, EvictionReport, MeshControl, MeshControlError,
    TopicSubscriberEvictionReport,
};
pub(crate) use control::{check_request_authority_revision, check_request_floors};
pub use errors::{
    MeshCloseError, MeshStartupError, RemoteCallError, RemoteRefusal, RemoteUncertainty,
};
pub use identity::{
    CallOutput, DEFAULT_CALL_TIMEOUT, DEFAULT_MESH_WIRE_LIMITS, HIGH_ASSURANCE_MESH_WIRE_LIMITS,
    InboundCall, MeshIdentity, MeshWireLimits,
};
pub(crate) use identity::{EncodedOutput, Responder, ResponderFailure};

use core::fmt;
use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicBool, Ordering};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Instant;

use tokio::sync::{Mutex as AsyncMutex, Semaphore, mpsc, oneshot};
use zenoh::query::{Query, Queryable, Reply};

use super::binary_envelope::check_wire_envelope;
#[cfg(all(test, not(bombay_layer_check)))]
use super::discovery;
use super::envelope::{self, DecodedRequest, EnvelopeError, ForwardedProofs};
pub(crate) use super::exposure::Exposure;
use super::exposure::{Route, serve};
use super::ingress::{Charged, try_retain_charged};
use super::key::{self, QueryKey};
use super::outbox::OutboxExposures;
use super::peer_discovery::{DiscoveryPublication, PeerSubscriptions};
use super::placement::{DeclaredDiscovery, PlacedSessionEnd};
#[cfg(all(test, not(bombay_layer_check)))]
use super::query_execution::RemoteCaller;
use super::query_execution::WrongHostRechecks;
use super::topic::{TopicLifecycleRegistry, TopicSequenceKey};
use super::{TransportSession, TransportStartupError, json};
use crate::domain::auth::{ReplayRefusal, ReplayWindow, RequestSequence, SequenceExhausted};
use crate::domain::wire::query::{
    OperationMutability, OwnershipEpoch, QueryRefusal, QueryWireDirective, ResponderGrantRefusal,
};
use crate::local::identity::check_assurance;
use crate::ports::identity::{
    AuthorityRevision, AuthorizationDenial, CallerSession, DeploymentId, DeploymentMode,
    EvidenceClaims, ForwardingRefusal, IdentityAssurance, NodeAid, OperationPermission,
    PrincipalAid, ProofEvidence, ProofSubject, ProtectionInput, ProtocolName, RequestBinding,
    RouteCache, RuntimeSessionId, VerificationContext, VerificationFailure, VerificationInput,
};

const KEY_PREFIX: &str = "bombay/v1";
/// Caller runtime sessions one node tracks for replay over its lifetime.
///
/// Only an authorized caller's admitted request claims a session.
const REPLAY_SESSIONS: NonZeroUsize = NonZeroUsize::new(4_096).unwrap();
/// Queries one exposed actor, or runtime discovery, retains, queued or being answered.
pub(super) const IN_FLIGHT: usize = 64;

/// Why an inbound query was dropped unanswered.
#[derive(Debug)]
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "a dropped query keeps its exact cause for whitebox inspection; the peer learns nothing"
    )
)]
pub(crate) enum InboundRefusal<ProviderError> {
    Assurance,
    WireLimits(json::Error),
    Envelope(EnvelopeError),
    Misrouted,
    QueryKindMismatch(QueryRefusal),
    HostingEpoch(ResponderGrantRefusal),
    Forwarding(ForwardingRefusal),
    Unverified(VerificationFailure<ProviderError>),
    Claims,
    Replay(ReplayRefusal),
    TopicsClosed,
}

/// What an admitted request may do.
#[derive(Debug)]
pub(crate) enum Admission {
    Call {
        binding: RequestBinding,
        directive: QueryWireDirective,
        hosting_epoch: Option<OwnershipEpoch>,
        call: InboundCall,
    },
    Denied {
        binding: RequestBinding,
        denial: AuthorizationDenial,
    },
}

pub(super) struct Sealed {
    pub(super) protected: Vec<u8>,
    pub(super) proof: Box<[u8]>,
}

/// Whether a declared Zenoh queryable advertises itself as complete for `QueryTarget::AllComplete` (`QUERY-02`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RouteCompleteness {
    Complete,
    Incomplete,
}

/// One running mesh node.
pub(crate) struct Mesh<Id: MeshIdentity> {
    identity: Id,
    mode: DeploymentMode,
    pub(crate) session: TransportSession,
    runtime: RuntimeSessionId,
    assurance: IdentityAssurance,
    caller: CallerSession,
    // The controller every actor exposed on this node is scoped to.
    controller: PrincipalAid,
    // One sequence per receiving runtime, so traffic to one peer never ages
    // this caller's requests in another peer's replay window.
    sequences: Mutex<BTreeMap<RuntimeSessionId, RequestSequence>>,
    replay: Mutex<ReplayWindow>,
    limits: json::Limits,
    outbound_queries: Arc<Semaphore>,
    started_at: Instant,
    route_cache: Mutex<RouteCache>,
    // Direct routes already re-pulled for the grant that refused them (`PLACE-11`, #905).
    wrong_host_rechecks: Mutex<WrongHostRechecks>,
    peer_subscriptions: Mutex<PeerSubscriptions>,
    // Strictly monotonic publication sequences per `(topic, actor)` across handle close+reopen.
    topic_sequences: Mutex<BTreeMap<TopicSequenceKey, RequestSequence>>,
    // Active and retiring topic publisher/subscriber monitor/watchdog tasks.
    topics: Mutex<TopicLifecycleRegistry>,
    // Answers peers that pull this node's signed advertisement; published post-activation and withdrawn at close.
    pub(crate) discovery: Mutex<DiscoveryPublication>,
    // Serializes discovery publication, dynamic outbox exposure/withdrawal, and shutdown withdrawal.
    discovery_update: AsyncMutex<()>,
    // Active and retiring dynamic inbound outbox exposures owned by this live mesh.
    outbox_exposures: Mutex<OutboxExposures>,
    // Unfiltered exposed protocols and forwarding declared once at startup, re-filtered on republish.
    declared_discovery: OnceLock<DeclaredDiscovery>,
    // True while `PreparedApp` is running before `expose_mesh()`, preventing dynamic
    // verified topic publishers from publishing discovery prematurely.
    exposure_deferred: AtomicBool,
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

pub(super) fn node_key(deployment: &DeploymentId, node: &NodeAid) -> Result<QueryKey, key::Error> {
    QueryKey::try_from(format!(
        "{KEY_PREFIX}/{}/{}",
        deployment.as_str(),
        node.to_qb64()
    ))
}

pub(crate) fn actor_key(
    deployment: &DeploymentId,
    node: &NodeAid,
    protocol: &str,
) -> Result<QueryKey, key::Error> {
    let key = QueryKey::try_from(format!(
        "{KEY_PREFIX}/{}/{}/{protocol}",
        deployment.as_str(),
        node.to_qb64()
    ))?;
    if protocol.contains('/') {
        return Err(key::Error::ReservedCharacter);
    }
    Ok(key)
}

/// Runtime-scoped complete actor route for [`QueryTarget::AllComplete`] fan-out reads (`QUERY-02`).
///
/// Scoping the `.complete(true)` queryable by concrete [`RuntimeSessionId`] ensures two hosts
/// sharing a `NodeAid` during failover or collision never collide under Zenoh's `BestMatching`
/// single-complete-queryable selection (and avoids `bombay-zenoh 1.11.0` broker `Noop` stale-route
/// retention on undeclare), while keeping `QueryTarget::AllComplete` routed exclusively to live
/// `.complete(true)` actors.
pub(crate) fn actor_complete_key(
    deployment: &DeploymentId,
    node: &NodeAid,
    protocol: &str,
    runtime: &RuntimeSessionId,
) -> Result<QueryKey, key::Error> {
    let key = QueryKey::try_from(format!(
        "{KEY_PREFIX}/{}/{}/{protocol}/{}",
        deployment.as_str(),
        node.to_qb64(),
        runtime.as_str()
    ))?;
    if protocol.contains('/') {
        return Err(key::Error::ReservedCharacter);
    }
    Ok(key)
}

/// Declare `route` (`.complete(false)`) and `complete_route` (`.complete(true)`) sharing one
/// bounded [`IN_FLIGHT`] admission queue and semaphore.
async fn retaining_actor_routes(
    session: &TransportSession,
    route: QueryKey,
    complete_route: QueryKey,
) -> Result<RetainingPair, MeshStartupError> {
    let capacity = Arc::new(Semaphore::new(IN_FLIGHT));
    let (ingress, queue) = mpsc::channel(IN_FLIGHT);
    let queryable = declare_retained_queryable(
        session,
        route,
        RouteCompleteness::Incomplete,
        ingress.clone(),
        Arc::clone(&capacity),
    )
    .await?;
    let complete_queryable = match declare_retained_queryable(
        session,
        complete_route,
        RouteCompleteness::Complete,
        ingress,
        capacity,
    )
    .await
    {
        Ok(complete_queryable) => complete_queryable,
        Err(error) => {
            drop(queryable.undeclare().await);
            return Err(error);
        }
    };
    Ok(RetainingPair {
        queryable,
        complete_queryable,
        queue,
    })
}

struct RetainingPair {
    queryable: Queryable<()>,
    complete_queryable: Queryable<()>,
    queue: mpsc::Receiver<Charged<Query>>,
}

struct InboundAdmissionPolicy<Perm, Mutab, HostAuth, DomainAuth> {
    required_permission: Perm,
    required_mutability: Mutab,
    authorize_hosting: HostAuth,
    authorize_domain: DomainAuth,
}

impl<Id: MeshIdentity> Mesh<Id> {
    /// Check the identity against the independently selected `mode` and open
    /// the mTLS session without publishing discovery yet (`DISC-02`).
    pub(crate) async fn open(identity: Id, mode: DeploymentMode) -> Result<Self, MeshStartupError> {
        let assurance = identity.assurance();
        check_assurance(mode, assurance).map_err(MeshStartupError::Identity)?;
        let _validated_node_key =
            node_key(identity.deployment(), identity.node_aid()).map_err(MeshStartupError::Key)?;
        let limits = identity.wire_limits();
        let limit_bytes = limits
            .input_bytes
            .get()
            .saturating_add(limits.proof_bytes.get());
        let deliverable_bytes = identity.network().max_deliverable_message_bytes();
        if limit_bytes > deliverable_bytes {
            return Err(MeshStartupError::Transport(
                TransportStartupError::WireLimitsExceedTransport {
                    limit_bytes,
                    deliverable_bytes,
                },
            ));
        }
        let session = TransportSession::open(identity.network())
            .await
            .map_err(MeshStartupError::Transport)?;
        let runtime = match RuntimeSessionId::try_from(Box::<str>::from(session.runtime().as_str()))
        {
            Ok(runtime) => runtime,
            Err(cause) => {
                let _closed = session.close().await;
                return Err(MeshStartupError::Name {
                    field: "runtime",
                    cause,
                });
            }
        };
        let route_cache = RouteCache::new(
            identity.deployment().clone(),
            identity.tenant().clone(),
            identity.route_cache_config(),
        );
        let outbound_queries = Arc::new(Semaphore::new(
            identity.query_limits().max_concurrent_queries.get(),
        ));
        Ok(Self {
            caller: CallerSession {
                principal: identity.principal(),
                runtime: runtime.clone(),
            },
            controller: PrincipalAid::from(identity.node_aid().clone()),
            limits,
            outbound_queries,
            started_at: Instant::now(),
            route_cache: Mutex::new(route_cache),
            wrong_host_rechecks: Mutex::new(WrongHostRechecks::new(
                identity.route_cache_config().max_nodes,
            )),
            peer_subscriptions: Mutex::new(PeerSubscriptions::open()),
            topic_sequences: Mutex::default(),
            topics: Mutex::new(TopicLifecycleRegistry::open()),
            discovery: Mutex::new(DiscoveryPublication::Unpublished),
            discovery_update: AsyncMutex::new(()),
            outbox_exposures: Mutex::new(OutboxExposures::open()),
            declared_discovery: OnceLock::new(),
            exposure_deferred: AtomicBool::new(false),
            identity,
            mode,
            session,
            runtime,
            assurance,
            sequences: Mutex::default(),
            replay: Mutex::new(ReplayWindow::new(REPLAY_SESSIONS)),
        })
    }

    pub(crate) const fn identity(&self) -> &Id {
        &self.identity
    }

    pub(crate) fn set_exposure_deferred(&self, deferred: bool) {
        self.exposure_deferred.store(deferred, Ordering::Release);
    }

    pub(crate) fn is_exposure_deferred(&self) -> bool {
        self.exposure_deferred.load(Ordering::Acquire)
    }

    pub(crate) fn is_principal_evicted(&self, principal: &PrincipalAid) -> bool {
        self.replay
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_principal_evicted(principal)
    }

    #[cfg(any(test, feature = "durable"))]
    pub(crate) const fn runtime(&self) -> &RuntimeSessionId {
        &self.runtime
    }

    pub(super) const fn mode(&self) -> DeploymentMode {
        self.mode
    }

    pub(super) const fn outbound_queries_ref(&self) -> &Arc<Semaphore> {
        &self.outbound_queries
    }

    pub(super) const fn caller_ref(&self) -> &CallerSession {
        &self.caller
    }

    pub(super) const fn identity_ref(&self) -> &Id {
        &self.identity
    }

    pub(super) const fn session_ref(&self) -> &TransportSession {
        &self.session
    }

    pub(super) const fn runtime_ref(&self) -> &RuntimeSessionId {
        &self.runtime
    }

    pub(super) const fn limits_ref(&self) -> &json::Limits {
        &self.limits
    }

    pub(super) const fn started_at_ref(&self) -> &Instant {
        &self.started_at
    }

    pub(super) const fn route_cache_ref(&self) -> &Mutex<RouteCache> {
        &self.route_cache
    }

    pub(super) const fn wrong_host_rechecks_ref(&self) -> &Mutex<WrongHostRechecks> {
        &self.wrong_host_rechecks
    }

    pub(super) const fn peer_subscriptions_ref(&self) -> &Mutex<PeerSubscriptions> {
        &self.peer_subscriptions
    }

    pub(super) const fn topic_sequences_ref(
        &self,
    ) -> &Mutex<BTreeMap<TopicSequenceKey, RequestSequence>> {
        &self.topic_sequences
    }

    pub(super) const fn topics_ref(&self) -> &Mutex<TopicLifecycleRegistry> {
        &self.topics
    }

    pub(crate) const fn controller_ref(&self) -> &PrincipalAid {
        &self.controller
    }

    pub(super) const fn discovery_ref(&self) -> &Mutex<DiscoveryPublication> {
        &self.discovery
    }

    pub(super) const fn discovery_update_ref(&self) -> &AsyncMutex<()> {
        &self.discovery_update
    }

    pub(super) const fn outbox_exposures_ref(&self) -> &Mutex<OutboxExposures> {
        &self.outbox_exposures
    }

    pub(super) const fn replay_ref(&self) -> &Mutex<ReplayWindow> {
        &self.replay
    }

    pub(super) const fn declared_discovery_ref(&self) -> &OnceLock<DeclaredDiscovery> {
        &self.declared_discovery
    }

    pub(super) fn assurance_matches(&self) -> bool {
        self.identity.assurance() == self.assurance
    }

    /// Withdraw discovery (idempotently), drain all exposed outbox routes, close all peer
    /// subscriptions and topic handles, and close the session.
    pub(crate) async fn close(&self) -> Result<(), MeshCloseError> {
        self.end_placed_session(PlacedSessionEnd::Closed);
        let mut failure = None;
        {
            let guard = self.discovery_update_ref().lock().await;
            if let Err(error) = self.withdraw_discovery_locked(&guard).await {
                MeshCloseError::combine(&mut failure, error);
            }
            if let Err(error) = self.close_outbox_exposures_locked(&guard).await {
                MeshCloseError::combine(&mut failure, error);
            }
        }
        if let Err(error) = self.close_peer_subscriptions().await {
            MeshCloseError::combine(&mut failure, error);
        }
        if let Err(error) = self.close_topics().await {
            MeshCloseError::combine(&mut failure, error);
        }
        if let Err(error) = self.session.close().await {
            MeshCloseError::combine(&mut failure, MeshCloseError::Close(error));
        }
        failure.map_or(Ok(()), Err)
    }

    /// Route verified calls for `protocol` on this node to `responder`.
    pub(crate) async fn expose<R: Responder>(
        self: &Arc<Self>,
        protocol: &'static str,
        responder: R,
    ) -> Result<Exposure, MeshStartupError> {
        let name = ProtocolName::try_from(Box::from(protocol)).map_err(|cause| {
            MeshStartupError::Name {
                field: "protocol",
                cause,
            }
        })?;
        let route = actor_key(
            self.identity.deployment(),
            self.identity.node_aid(),
            protocol,
        )
        .map_err(MeshStartupError::Key)?;
        let complete_route = actor_complete_key(
            self.identity.deployment(),
            self.identity.node_aid(),
            protocol,
            &self.runtime,
        )
        .map_err(MeshStartupError::Key)?;
        let RetainingPair {
            queryable,
            complete_queryable,
            queue,
        } = retaining_actor_routes(&self.session, route, complete_route).await?;
        let (stop, stopped) = oneshot::channel();
        let serving = tokio::spawn(serve(
            Arc::clone(self),
            Route {
                protocol: name,
                responder: Arc::new(responder),
            },
            queue,
            stopped,
        ));
        Ok(Exposure::with_complete(
            queryable,
            complete_queryable,
            stop,
            serving,
        ))
    }

    /// Check one inbound request in full before any actor runs (defaults mutability to `Mutating`).
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "retained for whitebox admission callers testing default mutability"
        )
    )]
    pub(crate) async fn admit(
        &self,
        protected: &[u8],
        proof: &[u8],
        protocol: &ProtocolName,
        required_permission: impl FnOnce(&str) -> Option<OperationPermission>,
    ) -> Result<Admission, InboundRefusal<Id::Error>> {
        self.admit_with_mutability(protected, proof, protocol, required_permission, |_method| {
            Some(OperationMutability::Mutating)
        })
        .await
    }

    /// Check one inbound request across all 10 admission steps including query mutability
    /// (`QUERY-01`) and actor-scoped hosting authority (`QUERY-06`).
    pub(crate) async fn admit_with_mutability(
        &self,
        protected: &[u8],
        proof: &[u8],
        protocol: &ProtocolName,
        required_permission: impl FnOnce(&str) -> Option<OperationPermission>,
        required_mutability: impl FnOnce(&str) -> Option<OperationMutability>,
    ) -> Result<Admission, InboundRefusal<Id::Error>> {
        self.verify_and_admit_request(
            protected,
            proof,
            protocol,
            InboundAdmissionPolicy {
                required_permission,
                required_mutability,
                authorize_hosting: |binding: &RequestBinding, expected_epoch| {
                    self.identity.authorize_hosting(binding, expected_epoch)
                },
                authorize_domain: |_binding: &RequestBinding, _claims: &Arc<EvidenceClaims>| Ok(()),
            },
        )
        .await
    }

    /// Check one publisher-boundary signed topic subscription / replay request (`B6`)
    /// through the canonical inbound proof, replay, and ACL pipeline, then against
    /// the per-topic subscriber floors (`B18`).
    pub(crate) async fn admit_topic_subscription(
        &self,
        protected: &[u8],
        proof: &[u8],
        gate_protocol: &ProtocolName,
        topic: &crate::ports::topic::TopicName,
    ) -> Result<Admission, InboundRefusal<Id::Error>> {
        let mut verified = None;
        let mut admission = self
            .verify_and_admit_request(
                protected,
                proof,
                gate_protocol,
                InboundAdmissionPolicy {
                    required_permission: |method: &str| {
                        (method == "subscribe").then_some(OperationPermission::Send)
                    },
                    required_mutability: |_method: &str| Some(OperationMutability::Mutating),
                    authorize_hosting: |_binding: &RequestBinding, _expected_epoch| Ok(None),
                    authorize_domain: |binding: &RequestBinding, claims: &Arc<EvidenceClaims>| {
                        self.identity
                            .authorize_topic_subscribe(&binding.caller, topic)?;
                        self.check_remote_topic_subscriber(topic, claims)?;
                        verified = Some(Arc::clone(claims));
                        Ok(())
                    },
                },
            )
            .await?;
        // Only now has the request reserved its sequence, so a replay adds no session.
        let refused = match (&admission, &verified) {
            (Admission::Call { binding, .. }, Some(claims)) => self
                .remember_remote_topic_subscriber(topic, claims)
                .err()
                .map(|denial| Admission::Denied {
                    binding: binding.clone(),
                    denial,
                }),
            _ => None,
        };
        if let Some(denied) = refused {
            admission = denied;
        }
        // Closing discards the floors, so nothing can be admitted, but a peer whose
        // authority still holds must see uncertainty and not a signed denial.
        if matches!(admission, Admission::Denied { .. }) && self.is_topics_closed() {
            return Err(InboundRefusal::TopicsClosed);
        }
        Ok(admission)
    }

    async fn verify_and_admit_request<Perm, Mutab, HostAuth, DomainAuth>(
        &self,
        protected: &[u8],
        proof: &[u8],
        protocol: &ProtocolName,
        policy: InboundAdmissionPolicy<Perm, Mutab, HostAuth, DomainAuth>,
    ) -> Result<Admission, InboundRefusal<Id::Error>>
    where
        Perm: FnOnce(&str) -> Option<OperationPermission>,
        Mutab: FnOnce(&str) -> Option<OperationMutability>,
        HostAuth: FnOnce(
            &RequestBinding,
            crate::domain::wire::query::ExpectedEpoch,
        ) -> Result<
            Option<crate::domain::wire::query::OwnershipEpoch>,
            crate::domain::wire::query::ResponderGrantRefusal,
        >,
        DomainAuth:
            FnOnce(&RequestBinding, &Arc<EvidenceClaims>) -> Result<(), AuthorizationDenial>,
    {
        let InboundAdmissionPolicy {
            required_permission,
            required_mutability,
            authorize_hosting,
            authorize_domain,
        } = policy;
        if !self.assurance_matches() {
            return Err(InboundRefusal::Assurance);
        }
        check_wire_envelope(protected, proof, &self.limits).map_err(InboundRefusal::WireLimits)?;
        let DecodedRequest {
            binding,
            directive,
            arguments,
        } = envelope::decode_request(protected).map_err(InboundRefusal::Envelope)?;
        let expected_permission = required_permission(binding.scope.operation.name.as_str());
        if !self.routes_here(&binding, protocol, expected_permission) {
            return Err(InboundRefusal::Misrouted);
        }
        let expected_mutability = required_mutability(binding.scope.operation.name.as_str())
            .unwrap_or(OperationMutability::Mutating);
        directive
            .kind()
            .check_operation(expected_mutability, binding.scope.operation.permission)
            .map_err(InboundRefusal::QueryKindMismatch)?;
        let claims = self
            .verify_inbound_proofs(&binding, protected, proof)
            .await?;
        let hosting_epoch = authorize_hosting(&binding, directive.expected_epoch())
            .map_err(InboundRefusal::HostingEpoch)?;
        let (fresh, revision_ok) = {
            let replay = self.replay.lock().unwrap_or_else(PoisonError::into_inner);
            (
                replay.inspect(&binding.caller, binding.sequence),
                check_request_authority_revision(&replay, &binding, &claims),
            )
        };
        fresh.map_err(InboundRefusal::Replay)?;
        if revision_ok.is_err() {
            return Ok(Admission::Denied {
                binding,
                denial: AuthorizationDenial::Forbidden,
            });
        }
        // A denied caller claims no replay session, so no unauthorized peer
        // can exhaust the window; its replayed request is only denied again.
        if let Err(denial) = self.identity.authorize_inbound(&claims, &binding) {
            return Ok(Admission::Denied { binding, denial });
        }
        if let Err(denial) = authorize_domain(&binding, &claims) {
            return Ok(Admission::Denied { binding, denial });
        }
        // Reserving re-checks under the lock: of two identical concurrent
        // requests, exactly one is admitted.
        let reserved = {
            let mut replay = self.replay.lock().unwrap_or_else(PoisonError::into_inner);
            if check_request_authority_revision(&replay, &binding, &claims).is_err() {
                return Ok(Admission::Denied {
                    binding,
                    denial: AuthorizationDenial::Forbidden,
                });
            }
            let caller_revision = if binding.caller.principal == binding.grant_issuer {
                AuthorityRevision::new(binding.authority_revision)
            } else {
                AuthorityRevision::ZERO
            };
            replay.reserve_at_revision(&binding.caller, binding.sequence, caller_revision)
        };
        reserved.map_err(InboundRefusal::Replay)?;
        Ok(Admission::Call {
            call: InboundCall {
                method: binding.scope.operation.name.as_str().into(),
                arguments,
                caller: binding.caller.clone(),
                forwarding: binding.forwarding.clone(),
            },
            binding,
            directive,
            hosting_epoch,
        })
    }

    pub(super) async fn verify_inbound_proofs(
        &self,
        binding: &RequestBinding,
        protected: &[u8],
        attachment: &[u8],
    ) -> Result<Arc<EvidenceClaims>, InboundRefusal<Id::Error>> {
        let origin_proof = match &binding.forwarding {
            None => attachment,
            Some(provenance) => {
                let _gateway_hop = provenance
                    .validate_two_hop_target(binding)
                    .map_err(InboundRefusal::Forwarding)?;
                let ForwardedProofs { origin, gateway } =
                    envelope::decode_forwarded_proofs(attachment)
                        .map_err(InboundRefusal::Envelope)?;
                self.verify_gateway_attestation(binding, protected, origin, gateway)
                    .await?;
                origin
            }
        };
        let claims = self
            .identity
            .verify(VerificationInput {
                protected,
                proof: origin_proof,
                context: VerificationContext::InboundRequest {
                    deployment: &binding.deployment,
                },
            })
            .await
            .map_err(InboundRefusal::Unverified)?;
        if !matches!(&claims.proof, ProofEvidence::Request { binding: claimed, .. } if claimed == binding)
        {
            return Err(InboundRefusal::Claims);
        }
        Ok(claims)
    }

    /// Whether `binding` is a request to this node and runtime for `protocol`,
    /// scoped to this node's actor of that name, this tenant, and the declared
    /// operation permission.
    fn routes_here(
        &self,
        binding: &RequestBinding,
        protocol: &ProtocolName,
        required_permission: Option<OperationPermission>,
    ) -> bool {
        let scope = &binding.scope;
        &binding.deployment == self.identity.deployment()
            && &binding.target.node == self.identity.node_aid()
            && binding.target.runtime == self.runtime
            && binding.target.generation == 0
            && &scope.tenant == self.identity.tenant()
            && scope.actor.controller == self.controller
            && scope.actor.name.as_str() == protocol.as_str()
            && &scope.protocol == protocol
            && required_permission == Some(scope.operation.permission)
    }

    /// Verify one reply or denial sample against `binding` without decoding the reply payload.
    pub(super) async fn verify_reply_sample(
        &self,
        binding: &RequestBinding,
        reply: &Reply,
    ) -> Result<VerifiedReply, RemoteUncertainty<Id::Error>> {
        let sample = reply
            .result()
            .map_err(|_failed| RemoteUncertainty::Transport)?;
        let proof = sample.attachment().ok_or(RemoteUncertainty::MissingProof)?;
        if sample.payload().len() > self.limits.input_bytes.get() {
            return Err(RemoteUncertainty::WireLimits(json::Error::InputBytes));
        }
        if proof.len() > self.limits.proof_bytes.get() {
            return Err(RemoteUncertainty::WireLimits(json::Error::ProofBytes));
        }
        let (protected, proof) = (sample.payload().to_bytes(), proof.to_bytes());
        check_wire_envelope(&protected, &proof, &self.limits)
            .map_err(RemoteUncertainty::WireLimits)?;
        let denial = AuthorizationDenial::Forbidden;
        let expected_subject = if *protected == *denial.protected_bytes() {
            ProofSubject::Denial(binding)
        } else {
            ProofSubject::Reply(binding)
        };
        let claims = self
            .identity
            .verify(VerificationInput {
                protected: &protected,
                proof: &proof,
                context: VerificationContext::Expected(expected_subject),
            })
            .await
            .map_err(RemoteUncertainty::Unverified)?;
        let kind = match (&claims.proof, expected_subject) {
            (ProofEvidence::Denial(claimed), ProofSubject::Denial(_)) if claimed == binding => {
                VerifiedReplyKind::Denial(denial)
            }
            (ProofEvidence::Reply(claimed), ProofSubject::Reply(_)) if claimed == binding => {
                VerifiedReplyKind::Reply
            }
            _ => return Err(RemoteUncertainty::Claims),
        };
        Ok(VerifiedReply {
            kind,
            claims,
            protected: protected.into_owned(),
            proof: proof.into_owned().into_boxed_slice(),
        })
    }

    /// The next request sequence this node's caller session sends to `host`.
    pub(super) fn issue(&self, host: &RuntimeSessionId) -> Result<u64, SequenceExhausted> {
        let mut sequences = self
            .sequences
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(sequence) = sequences.get_mut(host) {
            return sequence.issue();
        }
        let mut sequence = RequestSequence::default();
        let issued = sequence.issue();
        sequences.insert(host.clone(), sequence);
        issued
    }

    pub(super) async fn seal(
        &self,
        protected: Vec<u8>,
        subject: ProofSubject<'_>,
    ) -> Result<Sealed, Id::Error> {
        let proof = self
            .identity
            .protect(ProtectionInput {
                protected: &protected,
                subject,
            })
            .await?;
        Ok(Sealed { protected, proof })
    }
}

impl<Id: MeshIdentity> fmt::Debug for Mesh<Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Mesh")
            .field("node", self.identity.node_aid())
            .field("runtime", &self.runtime)
            .finish_non_exhaustive()
    }
}

/// Classification of a verified target reply sample.
pub(super) enum VerifiedReplyKind {
    Reply,
    Denial(AuthorizationDenial),
}

/// Verified reply or denial wire bytes and verified evidence claims bound to a single request.
pub(super) struct VerifiedReply {
    pub(super) kind: VerifiedReplyKind,
    pub(super) claims: Arc<EvidenceClaims>,
    pub(super) protected: Vec<u8>,
    pub(super) proof: Box<[u8]>,
}

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/remote_mesh_whitebox/mod.rs"]
mod tests;
