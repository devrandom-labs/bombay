//! Layer 3 distributed query execution, responder-grant & epoch verification,
//! bounded concurrency permits, and barrier-free cross-peer fan-out (`QUERY-01..06`).

mod authority;
mod caller;
mod fan_out;
mod recheck;

use core::time::Duration;
use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, SemaphorePermit, mpsc};
use tokio::time::{Instant, timeout, timeout_at};
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, QueryTarget, Reply};

pub use caller::RemoteCaller;
pub(crate) use caller::{CallRoute, CallTerms, CommandOperation, ReadOperation};
pub(crate) use fan_out::FanOutOperation;
pub use fan_out::{
    FanOutCaller, FanOutOptionsError, FanOutReadOptions, FanOutReadOutcome, PeerReadFailure,
};
pub(super) use recheck::WrongHostRechecks;

use super::binary_envelope::check_wire_envelope;
use super::dial::{DialedRequirement, DialedSession};
use super::envelope::{EncodedArguments, EncodedReply, EnvelopeError};
use super::exposure::LocalRoute;
use super::forwarding::gateway_forward_key;
use super::key::QueryKey;
use super::keys::{actor_key, federated_actor_key};
use super::mesh::{Mesh, MeshIdentity, RemoteCallError, RemoteRefusal, RemoteUncertainty, Sealed};
use super::peer_discovery::ResolvedRedirectHop;
use super::{discovery, json};
use crate::domain::wire::query::{
    CollectedCommand, CollectedQuery, CollectedRead, CollectorDecision, ExpectedEpoch,
    OperationMutability, QueryFinishError, QueryTargetPolicy, QueryWireDirective, ReplyCollector,
    ReplyObservation, ResponderGrantRefusal, StreamTermination,
};
#[cfg(all(test, not(bombay_layer_check)))]
use crate::ports::identity::ActorHost;
use crate::ports::identity::{
    CallerSession, CompatibilityRequirement, DeploymentId, DiscoveryEpoch, ForwardingProvenance,
    ForwardingRefusal, NodeAid, OperationPermission, PrincipalAid, ProofSubject, ProtectionInput,
    ProtocolName, RequestBinding, RuntimeSessionId, TenantId,
};
use crate::shared_error::SharedError;
#[cfg(test)]
use authority::synthetic_test_authority;
use authority::{
    build_preliminary_binding, check_cached_route, classify_verified_reply, settle_refreshed_route,
    validate_pre_send_authority,
};
use recheck::CachedRouteCheck;

/// Operation permission and mutability policy resolved statically for a `RemoteFanOutActor`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct OperationPolicy {
    pub(crate) permission: OperationPermission,
    pub(crate) mutability: OperationMutability,
}

/// Whose names a request is bound to.
#[derive(Debug)]
pub(super) enum RouteDomain {
    /// This node's own deployment, tenant and session.
    Mesh,
    /// Those that a dialed node stated, and the session that dialed it.
    Dialed {
        caller: CallerSession,
        deployment: DeploymentId,
        tenant: TenantId,
    },
}

/// What carries a request to its responder.
#[derive(Debug)]
pub(super) enum Delivery {
    /// The session of this node's mesh.
    Mesh,
    /// A session of its own to a node of another mesh.
    Dialed(Arc<DialedSession>),
    /// The responder runs on this node: no transport is involved.
    InProcess(LocalRoute),
}

/// Whether a route may stay on this node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LocalDelivery {
    Preferred,
    /// The grant names another host, so only discovery tells where the actor is.
    Excluded,
}

#[derive(Debug)]
pub(crate) struct ResolvedRoute {
    pub(super) domain: RouteDomain,
    pub(super) delivery: Delivery,
    pub(super) target_node: NodeAid,
    pub(super) host_runtime: RuntimeSessionId,
    pub(super) target_epoch: DiscoveryEpoch,
    pub(super) forwarding: Option<ForwardingProvenance>,
    pub(super) send_key: QueryKey,
    pub(super) redirect_hops: Vec<ResolvedRedirectHop>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PreSendAuthoritySource {
    ProviderGrant,
    ExplicitTestVolatile,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum QueryOperationKind {
    Command,
    Read,
    FanOutRead,
}

struct PreSendAuthority {
    source: PreSendAuthoritySource,
    effective_expected: ExpectedEpoch,
}

struct PreparedPreSend {
    binding: RequestBinding,
    delivery: Delivery,
    send_key: QueryKey,
    authority_source: PreSendAuthoritySource,
    effective_expected: ExpectedEpoch,
}

/// One authorized single-responder query, ready to protect and send.
struct SingleQuery<'a> {
    prepared: PreparedPreSend,
    directive: QueryWireDirective,
    arguments: &'a EncodedArguments,
    collector: ReplyCollector<EncodedReply, RemoteUncertainty>,
    turn: QueryTurn,
}

/// The right to run one of the queries a node sends at once.
struct QueryTurn {
    permit: OwnedSemaphorePermit,
    /// What waiting for the turn left of the call's timeout.
    within: Duration,
}

struct ReplyCollectionContext<'a, Id: MeshIdentity> {
    mesh: &'a Mesh<Id>,
    binding: &'a RequestBinding,
    authority_source: PreSendAuthoritySource,
    effective_expected: ExpectedEpoch,
    deadline: Instant,
}

const MAX_DEADLINE_HORIZON: Duration = Duration::from_hours(87_600);

fn bounded_deadline(timeout: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(timeout)
        .unwrap_or_else(|| now + MAX_DEADLINE_HORIZON)
}

const fn map_target_policy(policy: QueryTargetPolicy) -> QueryTarget {
    match policy {
        QueryTargetPolicy::SingleBestMatching => QueryTarget::BestMatching,
        QueryTargetPolicy::AllMatching => QueryTarget::All,
        QueryTargetPolicy::AllComplete => QueryTarget::AllComplete,
    }
}

/// Where the replies to one request arrive.
enum ReplyStream {
    Transport(zenoh::handlers::FifoChannelHandler<Reply>),
    InProcess(mpsc::Receiver<Sealed>),
}

impl ReplyStream {
    /// The next reply, checked against `context`; `None` once no reply can follow.
    async fn next<Id: MeshIdentity>(
        &mut self,
        context: &ReplyCollectionContext<'_, Id>,
    ) -> Option<ReplyObservation<EncodedReply, RemoteUncertainty>> {
        let verified = match self {
            Self::Transport(replies) => {
                // The channel closes once the transport has delivered every reply.
                let reply = replies.recv_async().await.ok()?;
                context
                    .mesh
                    .verify_reply_sample(context.binding, &reply)
                    .await
            }
            Self::InProcess(replies) => {
                let Sealed { protected, proof } = replies.recv().await?;
                context
                    .mesh
                    .verify_reply(context.binding, &protected, &proof)
                    .await
            }
        };
        Some(match verified {
            Ok(verified) => classify_verified_reply(context, &verified),
            Err(uncertainty) => ReplyObservation::Refused(uncertainty),
        })
    }
}

async fn collect_replies<Id: MeshIdentity>(
    context: &ReplyCollectionContext<'_, Id>,
    mut replies: ReplyStream,
    mut collector: ReplyCollector<EncodedReply, RemoteUncertainty>,
) -> Result<CollectedQuery<EncodedReply>, QueryFinishError<RemoteUncertainty>> {
    let mut termination = StreamTermination::Closed;
    loop {
        let observation = match timeout_at(context.deadline, replies.next(context)).await {
            Ok(Some(observation)) => observation,
            Ok(None) => break,
            Err(_elapsed) => {
                termination = StreamTermination::DeadlineExpired;
                break;
            }
        };
        match collector.observe(observation) {
            CollectorDecision::Continue => {}
            CollectorDecision::SettleNow | CollectorDecision::Abort(_) => break,
        }
    }
    drop(replies);
    collector.finish(termination)
}

fn finish_error_to_call_error<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    binding: &RequestBinding,
    error: QueryFinishError<RemoteUncertainty>,
) -> RemoteCallError {
    mesh.invalidate_route(
        &binding.target.node,
        &binding.target.runtime,
        binding.forwarding.as_ref(),
    );
    match error {
        QueryFinishError::IncompleteStream {
            accepted,
            termination,
        } => RemoteCallError::Uncertain(RemoteUncertainty::IncompleteStream {
            accepted,
            termination,
        }),
        QueryFinishError::Conflict(cause) => {
            RemoteCallError::Uncertain(RemoteUncertainty::QueryProtocol(cause))
        }
        QueryFinishError::NoVerifiedReply { first_refusal, .. } => {
            RemoteCallError::Uncertain(first_refusal.unwrap_or(RemoteUncertainty::NoReply))
        }
    }
}

/// One call the pool runs over its mesh.
pub(crate) struct MeshCall<'a, Id: MeshIdentity> {
    pub(crate) mesh: &'a Arc<Mesh<Id>>,
    pub(crate) terms: &'a CallTerms,
}

impl<Id: MeshIdentity> MeshCall<'_, Id> {
    /// Wait for one of [`QueryLimits::max_concurrent_queries`], for at most half of the
    /// call's timeout: a call that got one later could hardly be answered in time, and
    /// refusing it proves that nothing was sent.
    async fn take_turn(&self) -> Result<QueryTurn, RemoteCallError> {
        let patience = self.terms.timeout.checked_div(2).unwrap_or_default();
        let queued = Instant::now();
        let slots = Arc::clone(self.mesh.outbound_queries_ref());
        match timeout(patience, slots.acquire_owned()).await {
            Ok(Ok(permit)) => Ok(QueryTurn {
                permit,
                within: self.terms.timeout.saturating_sub(queued.elapsed()),
            }),
            Ok(Err(_)) | Err(_) => Err(RemoteCallError::Refused(RemoteRefusal::QueryCapacity)),
        }
    }

    /// Keep the dialed session this call uses, if any, open until the call ends.
    fn call_dialed(&self) -> Option<SemaphorePermit<'_>> {
        match &self.terms.route {
            CallRoute::Dialed(dialed) => self.mesh.dialed_ref().call(dialed),
            CallRoute::Direct | CallRoute::Forwarded { .. } => None,
        }
    }

    pub(super) async fn read(
        &self,
        operation: &ReadOperation,
    ) -> Result<CollectedRead<EncodedReply>, RemoteCallError> {
        if !self.mesh.assurance_matches() {
            return Err(RemoteCallError::Refused(RemoteRefusal::Assurance));
        }
        let _calling = self.call_dialed();
        let turn = self.take_turn().await?;
        let prepared = Box::pin(self.prepare_pre_send(
            operation.method,
            OperationPermission::Send,
            QueryOperationKind::Read,
        ))
        .await?;
        let query = SingleQuery {
            directive: QueryWireDirective::Read {
                expected_epoch: prepared.effective_expected,
            },
            prepared,
            arguments: &operation.arguments,
            collector: ReplyCollector::read(
                operation.consolidation,
                self.mesh.identity_ref().query_limits(),
            ),
            turn,
        };
        match self.dispatch_single_query(query).await? {
            CollectedQuery::Read(read) => Ok(read),
            CollectedQuery::Denied { denial, .. } => Err(RemoteCallError::Denied(denial)),
            CollectedQuery::Overloaded { .. } => Err(RemoteCallError::Overloaded),
            CollectedQuery::Command(_) => {
                Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
            }
        }
    }

    pub(super) async fn command(
        &self,
        operation: &CommandOperation,
    ) -> Result<CollectedCommand<EncodedReply>, RemoteCallError> {
        let CommandOperation {
            method,
            permission,
            milestones,
            ref arguments,
        } = *operation;
        if !self.mesh.assurance_matches() {
            return Err(RemoteCallError::Refused(RemoteRefusal::Assurance));
        }
        if matches!(
            permission,
            OperationPermission::Publish | OperationPermission::Subscribe
        ) {
            return Err(RemoteCallError::Refused(RemoteRefusal::Envelope(
                EnvelopeError::UnsupportedPermission,
            )));
        }
        // Fail-fast pre-permit: commands forbid fuzzy `AtLeast` epoch constraints (`QUERY-06`).
        let _command_epoch = self
            .terms
            .expected_epoch
            .into_command_epoch()
            .map_err(|refusal| RemoteCallError::Refused(RemoteRefusal::Query(refusal)))?;
        let _calling = self.call_dialed();
        let turn = self.take_turn().await?;
        let prepared =
            Box::pin(self.prepare_pre_send(method, permission, QueryOperationKind::Command))
                .await?;
        let expected_epoch = prepared
            .effective_expected
            .into_command_epoch()
            .map_err(|refusal| RemoteCallError::Refused(RemoteRefusal::Query(refusal)))?;
        let duplicates = self.terms.duplicates;
        let query = SingleQuery {
            prepared,
            directive: QueryWireDirective::Command {
                milestones,
                duplicates,
                expected_epoch,
            },
            arguments,
            collector: ReplyCollector::command(
                milestones,
                duplicates,
                self.mesh.identity_ref().query_limits(),
            ),
            turn,
        };
        match self.dispatch_single_query(query).await? {
            CollectedQuery::Command(command) => Ok(command),
            CollectedQuery::Denied { denial, .. } => Err(RemoteCallError::Denied(denial)),
            CollectedQuery::Overloaded { .. } => Err(RemoteCallError::Overloaded),
            CollectedQuery::Read(_) => Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply)),
        }
    }

    async fn dispatch_single_query(
        &self,
        query: SingleQuery<'_>,
    ) -> Result<CollectedQuery<EncodedReply>, RemoteCallError> {
        let SingleQuery {
            prepared,
            directive,
            arguments,
            collector,
            turn: QueryTurn { permit, within },
        } = query;
        let protected = arguments
            .request(&prepared.binding, directive)
            .map_err(|cause| RemoteCallError::Refused(map_envelope_encode_error(cause)))?;
        if protected.len() > self.mesh.limits_ref().input_bytes.get() {
            return Err(RemoteCallError::Refused(RemoteRefusal::WireLimits(
                json::Error::InputBytes,
            )));
        }
        let proof = self
            .mesh
            .identity_ref()
            .protect(ProtectionInput {
                protected: &protected,
                subject: ProofSubject::Request(&prepared.binding),
            })
            .await
            .map_err(|cause| RemoteCallError::Protection(SharedError::new(cause)))?;
        check_wire_envelope(&protected, &proof, self.mesh.limits_ref())
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::WireLimits(cause)))?;

        let deadline = bounded_deadline(within);
        let session = match &prepared.delivery {
            Delivery::Mesh => Ok(self.mesh.session_ref().native()),
            Delivery::Dialed(dialed) => Ok(dialed.native()),
            Delivery::InProcess(local) => Err(local),
        };
        let replies = match session {
            Err(local) => ReplyStream::InProcess(
                local
                    .submit(Sealed { protected, proof })
                    .map_err(RemoteCallError::Refused)?,
            ),
            Ok(session) => ReplyStream::Transport(
                session
                    .get(String::from(prepared.send_key))
                    .payload(protected)
                    .attachment(proof.into_vec())
                    .target(map_target_policy(QueryTargetPolicy::SingleBestMatching))
                    .consolidation(ConsolidationMode::None)
                    .congestion_control(CongestionControl::Drop)
                    .timeout(within.saturating_add(Duration::from_secs(1)))
                    .await
                    .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Transport(cause)))?,
            ),
        };

        // `collect_replies` drops `replies` strictly before `permit` is released.
        let context = ReplyCollectionContext {
            mesh: self.mesh,
            binding: &prepared.binding,
            authority_source: prepared.authority_source,
            effective_expected: prepared.effective_expected,
            deadline,
        };
        let collected = collect_replies(&context, replies, collector).await;
        drop(permit);
        collected.map_err(|error| {
            self.forget_dialed(&prepared.binding.scope.protocol);
            finish_error_to_call_error(self.mesh, &prepared.binding, error)
        })
    }

    fn forget_dialed(&self, protocol: &ProtocolName) {
        if let CallRoute::Dialed(dialed) = &self.terms.route {
            dialed.forget(protocol);
        }
    }

    async fn prepare_pre_send(
        &self,
        method: &'static str,
        permission: OperationPermission,
        kind: QueryOperationKind,
    ) -> Result<PreparedPreSend, RemoteCallError> {
        let mut resolved = self.resolve_route(LocalDelivery::Preferred).await?;
        let mut preliminary = build_preliminary_binding(
            self.mesh,
            self.terms.protocol,
            method,
            permission,
            &resolved,
        )?;
        let mut auth = self.mesh.identity_ref().responder_authority(&preliminary);

        if let Some(ref current_auth) = auth
            && check_cached_route(self.mesh, &resolved, &preliminary, current_auth)
                == CachedRouteCheck::Refresh
        {
            self.mesh.invalidate_route(
                &preliminary.target.node,
                &preliminary.target.runtime,
                preliminary.forwarding.as_ref(),
            );
            self.forget_dialed(&preliminary.scope.protocol);
            self.mesh.invalidate_redirect_hops(&resolved.redirect_hops);
            resolved = self.resolve_route(LocalDelivery::Excluded).await?;
            preliminary = build_preliminary_binding(
                self.mesh,
                self.terms.protocol,
                method,
                permission,
                &resolved,
            )?;
            auth = self.mesh.identity_ref().responder_authority(&preliminary);
            settle_refreshed_route(self.mesh, &resolved, &preliminary, auth.as_ref())?;
        }

        let validated = validate_pre_send_authority(
            self.mesh,
            &preliminary,
            auth,
            self.terms.expected_epoch,
            kind,
        )?;
        preliminary.sequence = self
            .mesh
            .issue(&preliminary.target.runtime)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Sequence(cause)))?;
        Ok(PreparedPreSend {
            binding: preliminary,
            delivery: resolved.delivery,
            send_key: resolved.send_key,
            authority_source: validated.source,
            effective_expected: validated.effective_expected,
        })
    }

    pub(crate) async fn resolve_route(
        &self,
        local: LocalDelivery,
    ) -> Result<ResolvedRoute, RemoteCallError> {
        let protocol = ProtocolName::try_from(Box::from(self.terms.protocol)).map_err(|cause| {
            RemoteCallError::Refused(RemoteRefusal::Name {
                field: "protocol",
                cause,
            })
        })?;
        match &self.terms.route {
            CallRoute::Direct => {
                if local == LocalDelivery::Preferred
                    && let Some(resolved) = self.resolve_local(&protocol)?
                {
                    return Ok(resolved);
                }
                self.resolve_direct(&protocol).await
            }
            CallRoute::Forwarded { gateway } => self.resolve_forwarded(gateway, &protocol).await,
            CallRoute::Dialed(dialed) => self.resolve_dialed(dialed, &protocol).await,
        }
    }

    fn requirement<'a>(&'a self, protocol: &'a ProtocolName) -> CompatibilityRequirement<'a> {
        CompatibilityRequirement {
            deployment: self.mesh.identity_ref().deployment(),
            tenant: self.mesh.identity_ref().tenant(),
            wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
            protocol,
            schema_version: self.terms.schema_version,
        }
    }

    /// The route to an actor this node exposes itself, or `None` when it exposes none of
    /// this protocol and schema.
    ///
    /// The request is still sealed, and its receiver checks it like one from a peer: only
    /// the transport is left out.
    fn resolve_local(
        &self,
        protocol: &ProtocolName,
    ) -> Result<Option<ResolvedRoute>, RemoteCallError> {
        let node = self.mesh.identity_ref().node_aid();
        if self.terms.target != *node {
            return Ok(None);
        }
        let Some(route) = self.mesh.local_route(protocol, self.terms.schema_version) else {
            return Ok(None);
        };
        let revoked = self
            .mesh
            .revocations()
            .reader
            .with(|view| view.is_revoked(&PrincipalAid::from(node.clone())));
        if revoked {
            return Err(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
                ResponderGrantRefusal::UnauthorizedHost,
            )));
        }
        Ok(Some(ResolvedRoute {
            domain: RouteDomain::Mesh,
            delivery: Delivery::InProcess(route),
            target_node: node.clone(),
            host_runtime: self.mesh.runtime_ref().clone(),
            target_epoch: self.mesh.identity_ref().discovery_epoch(),
            forwarding: None,
            send_key: self.actor_key(node)?,
            redirect_hops: Vec::new(),
        }))
    }

    async fn resolve_direct(
        &self,
        protocol: &ProtocolName,
    ) -> Result<ResolvedRoute, RemoteCallError> {
        let resolved = self
            .mesh
            .resolve_direct_target(
                &self.terms.target,
                &self.requirement(protocol),
                self.terms.timeout,
            )
            .await?;
        Ok(ResolvedRoute {
            domain: RouteDomain::Mesh,
            delivery: Delivery::Mesh,
            send_key: self.actor_key(&resolved.node)?,
            target_node: resolved.node,
            host_runtime: resolved.runtime,
            target_epoch: resolved.target_epoch,
            forwarding: None,
            redirect_hops: resolved.redirect_hops,
        })
    }

    async fn resolve_forwarded(
        &self,
        gateway: &NodeAid,
        protocol: &ProtocolName,
    ) -> Result<ResolvedRoute, RemoteCallError> {
        self.check_gateway_distinct(gateway)?;
        let _validated_actor_key = self.actor_key(&self.terms.target)?;
        let discovered = self
            .mesh
            .resolve_forwarded_target(
                gateway,
                &self.terms.target,
                &self.requirement(protocol),
                self.terms.timeout,
            )
            .await?;
        let send_key = gateway_forward_key(gateway)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Key(cause)))?;
        Ok(ResolvedRoute {
            domain: RouteDomain::Mesh,
            delivery: Delivery::Mesh,
            target_node: self.terms.target.clone(),
            host_runtime: discovered.target_runtime,
            target_epoch: discovered.target_epoch,
            forwarding: Some(ForwardingProvenance::single_hop(
                gateway.clone(),
                discovered.gateway_runtime,
            )),
            send_key,
            redirect_hops: Vec::new(),
        })
    }

    async fn resolve_dialed(
        &self,
        dialed: &Arc<DialedSession>,
        protocol: &ProtocolName,
    ) -> Result<ResolvedRoute, RemoteCallError> {
        let target = self
            .mesh
            .resolve_dialed_target(
                dialed,
                DialedRequirement {
                    protocol,
                    schema_version: self.terms.schema_version,
                },
                self.terms.timeout,
            )
            .await?;
        let advertisement = &target.advertisement;
        Ok(ResolvedRoute {
            domain: RouteDomain::Dialed {
                caller: dialed.caller().clone(),
                deployment: advertisement.deployment().clone(),
                tenant: advertisement.tenant().clone(),
            },
            delivery: Delivery::Dialed(Arc::clone(dialed)),
            target_node: self.terms.target.clone(),
            host_runtime: advertisement.runtime().clone(),
            target_epoch: advertisement.version().epoch,
            forwarding: None,
            send_key: federated_actor_key(&self.terms.target, self.terms.protocol)
                .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Key(cause)))?,
            redirect_hops: Vec::new(),
        })
    }

    fn actor_key(&self, node: &NodeAid) -> Result<QueryKey, RemoteCallError> {
        actor_key(node, self.terms.protocol)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Key(cause)))
    }

    #[cfg(all(test, not(bombay_layer_check)))]
    pub(crate) fn binding(
        &self,
        method: &'static str,
        permission: OperationPermission,
        target: ActorHost,
        forwarding: Option<ForwardingProvenance>,
    ) -> Result<RequestBinding, RemoteCallError> {
        let resolved = ResolvedRoute {
            domain: RouteDomain::Mesh,
            delivery: Delivery::Mesh,
            send_key: self.actor_key(&target.node)?,
            target_node: target.node,
            host_runtime: target.runtime,
            target_epoch: DiscoveryEpoch::Volatile,
            forwarding,
            redirect_hops: Vec::new(),
        };
        let mut binding = build_preliminary_binding(
            self.mesh,
            self.terms.protocol,
            method,
            permission,
            &resolved,
        )?;
        binding.sequence = self
            .mesh
            .issue(&binding.target.runtime)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Sequence(cause)))?;
        Ok(binding)
    }

    fn check_gateway_distinct(&self, gateway: &NodeAid) -> Result<(), RemoteCallError> {
        if gateway == self.mesh.identity_ref().node_aid()
            || gateway.as_ref() == self.mesh.caller_ref().principal.as_ref()
        {
            return Err(RemoteCallError::Refused(RemoteRefusal::Forwarding(
                ForwardingRefusal::CallerAsGateway,
            )));
        }
        if gateway == &self.terms.target {
            return Err(RemoteCallError::Refused(RemoteRefusal::Forwarding(
                ForwardingRefusal::TargetAsGateway,
            )));
        }
        Ok(())
    }
}

pub(super) fn map_envelope_encode_error(cause: EnvelopeError) -> RemoteRefusal {
    match cause {
        EnvelopeError::Malformed(error) => RemoteRefusal::Encode(error),
        other => RemoteRefusal::Envelope(other),
    }
}
