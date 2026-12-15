//! Layer 3 distributed query execution, responder-grant & epoch verification,
//! bounded concurrency permits, and barrier-free cross-peer fan-out (`QUERY-01..06`).

mod fan_out;
mod recheck;

use core::fmt;
use core::num::NonZeroU64;
use core::time::Duration;
use std::sync::{Arc, PoisonError};

use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::OwnedSemaphorePermit;
use tokio::time::{Instant, timeout_at};
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, QueryTarget, Reply};

pub use fan_out::{
    FanOutCaller, FanOutOptionsError, FanOutReadOptions, FanOutReadOutcome, PeerReadFailure,
};
pub(super) use recheck::WrongHostRechecks;

use super::envelope::{self, DecodedReply, EnvelopeError};
use super::forwarding::gateway_forward_key;
use super::key::QueryKey;
use super::mesh::{
    DEFAULT_CALL_TIMEOUT, Mesh, MeshIdentity, RemoteCallError, RemoteRefusal, RemoteUncertainty,
    VerifiedReply, VerifiedReplyKind, actor_key,
};
use super::peer_discovery::ResolvedRedirectHop;
use super::{discovery, json};
use crate::domain::wire::query::{
    CollectedCommand, CollectedQuery, CollectedRead, CollectorDecision, DuplicateResponderPolicy,
    ExpectedEpoch, MilestoneMode, OperationMutability, OwnedResponderAuthority, OwnershipEpoch,
    QueryFinishError, QueryTargetPolicy, QueryWireDirective, ReadConsolidation, ReplyCollector,
    ReplyObservation, ResponderGrantAuthority, ResponderGrantRefusal, ResponderIdentity,
    StreamTermination, VerifiedReplyFrame, verify_denial_responder_grant, verify_responder_grant,
};
use crate::ports::identity::{
    ActorHost, ActorName, AuthorityTime, AuthorizationRefusal, CompatibilityRequirement,
    DeploymentMode, DiscoveryEpoch, ForwardingLimits, ForwardingProvenance, ForwardingRefusal,
    HostedActor, HostingGrant, IssuerAuthority, NodeAid, Operation, OperationName,
    OperationPermission, PrincipalAid, ProofSubject, ProtectionInput, ProtocolName, RequestBinding,
    RequestScope, RuntimeSessionId, ScopedActorId,
};
use recheck::CachedRouteCheck;

/// Operation permission and mutability policy resolved statically for a `RemoteFanOutActor`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct OperationPolicy {
    pub(crate) permission: OperationPermission,
    pub(crate) mutability: OperationMutability,
}

/// Whether a [`RemoteCaller`] reaches its target directly or through a two-hop gateway.
#[derive(Clone)]
enum CallRoute {
    Direct,
    Forwarded { gateway: NodeAid },
}

#[derive(Debug)]
pub(super) struct ResolvedRoute {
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
    send_key: QueryKey,
    authority_source: PreSendAuthoritySource,
    effective_expected: ExpectedEpoch,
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

const fn map_hosting_refusal(refusal: AuthorizationRefusal) -> ResponderGrantRefusal {
    match refusal {
        AuthorizationRefusal::Expired => ResponderGrantRefusal::GrantExpired,
        AuthorizationRefusal::Stale => ResponderGrantRefusal::StaleControllerRevision,
        AuthorizationRefusal::Hosting
        | AuthorizationRefusal::Binding
        | AuthorizationRefusal::Origin(_)
        | AuthorizationRefusal::Purpose
        | AuthorizationRefusal::Assurance
        | AuthorizationRefusal::Session
        | AuthorizationRefusal::Unavailable(_)
        | AuthorizationRefusal::Delegation(_)
        | AuthorizationRefusal::Replay(_)
        | AuthorizationRefusal::Forwarding(_) => ResponderGrantRefusal::UnauthorizedHost,
    }
}

fn synthetic_test_authority(binding: &RequestBinding) -> OwnedResponderAuthority {
    OwnedResponderAuthority {
        hosting: HostingGrant {
            deployment: binding.deployment.clone(),
            target: HostedActor {
                actor: binding.scope.actor.clone(),
                placement: binding.target.clone(),
            },
            controller_revision: 0,
            expires_at: AuthorityTime(u64::MAX),
        },
        controller: IssuerAuthority::Active { revision: 0 },
        authoritative_epoch: None,
    }
}

fn check_cached_route<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    resolved: &ResolvedRoute,
    binding: &RequestBinding,
    auth: &OwnedResponderAuthority,
) -> CachedRouteCheck {
    let mut rechecks = mesh
        .wrong_host_rechecks_ref()
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    rechecks.check(resolved, binding, auth)
}

/// Remember a re-resolved direct route that still misses the grant, and refuse a re-resolved
/// route whose fenced epoch is still behind the grant's (`PLACE-11`).
fn settle_refreshed_route<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    resolved: &ResolvedRoute,
    binding: &RequestBinding,
    auth: Option<&OwnedResponderAuthority>,
) -> Result<(), RemoteCallError<Id::Error>> {
    let Some(auth) = auth else {
        return Ok(());
    };
    let mut rechecks = mesh
        .wrong_host_rechecks_ref()
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    rechecks.record_refreshed(resolved, binding, auth);
    drop(rechecks);
    match (resolved.target_epoch, auth.authoritative_epoch) {
        (DiscoveryEpoch::Fenced(value), Some(auth_epoch)) if value < auth_epoch.get() => {
            Err(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
                ResponderGrantRefusal::EpochMismatch {
                    expected: ExpectedEpoch::AtLeast(auth_epoch),
                    offered: OwnershipEpoch::new(value),
                },
            )))
        }
        _ => Ok(()),
    }
}

fn validate_pre_send_authority<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    preliminary: &RequestBinding,
    auth: Option<OwnedResponderAuthority>,
    expected_epoch: ExpectedEpoch,
    kind: QueryOperationKind,
) -> Result<PreSendAuthority, RemoteCallError<Id::Error>> {
    match auth {
        None => {
            if mesh.mode() == DeploymentMode::Production || expected_epoch != ExpectedEpoch::Any {
                return Err(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
                    ResponderGrantRefusal::UnauthorizedHost,
                )));
            }
            Ok(PreSendAuthority {
                source: PreSendAuthoritySource::ExplicitTestVolatile,
                effective_expected: ExpectedEpoch::Any,
            })
        }
        Some(authority) => {
            authority
                .hosting
                .authorize(
                    preliminary,
                    &authority.controller,
                    mesh.identity_ref().authority_time(),
                )
                .map_err(|refusal| {
                    RemoteCallError::Refused(RemoteRefusal::ResponderGrant(map_hosting_refusal(
                        refusal,
                    )))
                })?;
            let effective_expected = match (expected_epoch, authority.authoritative_epoch, kind) {
                (ExpectedEpoch::Any, Some(epoch), QueryOperationKind::Command) => {
                    ExpectedEpoch::Exact(epoch)
                }
                (
                    ExpectedEpoch::Any,
                    Some(epoch),
                    QueryOperationKind::Read | QueryOperationKind::FanOutRead,
                ) => ExpectedEpoch::AtLeast(epoch),
                (explicit, _, _) => explicit,
            };
            if effective_expected != ExpectedEpoch::Any {
                let auth_epoch = authority
                    .authoritative_epoch
                    .ok_or(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
                        ResponderGrantRefusal::MissingEpoch,
                    )))?;
                if !effective_expected.matches(auth_epoch) {
                    return Err(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
                        ResponderGrantRefusal::EpochMismatch {
                            expected: effective_expected,
                            offered: auth_epoch,
                        },
                    )));
                }
            }
            Ok(PreSendAuthority {
                source: PreSendAuthoritySource::ProviderGrant,
                effective_expected,
            })
        }
    }
}

fn resolve_reply_authority<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    binding: &RequestBinding,
    authority_source: PreSendAuthoritySource,
    effective_expected: ExpectedEpoch,
) -> Result<OwnedResponderAuthority, ResponderGrantRefusal> {
    if let Some(authority) = mesh.identity_ref().responder_authority(binding) {
        return Ok(authority);
    }
    if authority_source == PreSendAuthoritySource::ProviderGrant
        || mesh.mode() == DeploymentMode::Production
        || effective_expected != ExpectedEpoch::Any
    {
        return Err(ResponderGrantRefusal::UnauthorizedHost);
    }
    Ok(synthetic_test_authority(binding))
}

fn is_conflicting_responder_refusal(
    refusal: ResponderGrantRefusal,
    responder: &ResponderIdentity,
    effective_expected: ExpectedEpoch,
    authoritative_epoch: Option<OwnershipEpoch>,
) -> bool {
    match refusal {
        ResponderGrantRefusal::WrongResponder | ResponderGrantRefusal::EpochMismatch { .. } => true,
        ResponderGrantRefusal::MissingEpoch => {
            responder.epoch.is_none()
                && (effective_expected != ExpectedEpoch::Any || authoritative_epoch.is_some())
        }
        ResponderGrantRefusal::UnauthorizedHost
        | ResponderGrantRefusal::GrantExpired
        | ResponderGrantRefusal::EvidenceExpired
        | ResponderGrantRefusal::StaleControllerRevision => false,
    }
}

fn build_preliminary_binding<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    protocol_str: &'static str,
    method: &'static str,
    permission: OperationPermission,
    resolved: &ResolvedRoute,
) -> Result<RequestBinding, RemoteCallError<Id::Error>> {
    let named = |field, cause| RemoteCallError::Refused(RemoteRefusal::Name { field, cause });
    let operation =
        OperationName::try_from(Box::from(method)).map_err(|cause| named("method", cause))?;
    let actor =
        ActorName::try_from(Box::from(protocol_str)).map_err(|cause| named("actor", cause))?;
    let protocol = ProtocolName::try_from(Box::from(protocol_str))
        .map_err(|cause| named("protocol", cause))?;
    let identity = mesh.identity_ref();
    let grant_issuer = identity.grant_issuer(&resolved.target_node);
    let authority_revision = identity.authority_revision(&resolved.target_node);
    let binding = RequestBinding {
        caller: mesh.caller_ref().clone(),
        deployment: identity.deployment().clone(),
        scope: RequestScope {
            tenant: identity.tenant().clone(),
            actor: ScopedActorId {
                controller: PrincipalAid::from(resolved.target_node.clone()),
                name: actor,
            },
            protocol,
            operation: Operation {
                name: operation,
                permission,
            },
        },
        target: ActorHost {
            node: resolved.target_node.clone(),
            runtime: resolved.host_runtime.clone(),
            generation: 0,
        },
        sequence: 0,
        grant_issuer,
        authority_revision,
        forwarding: resolved.forwarding.clone(),
    };
    if let Some(ref provenance) = binding.forwarding
        && let Err(cause) = provenance.validate_for_request(&binding, ForwardingLimits::two_hop())
    {
        mesh.invalidate_route(
            &binding.target.node,
            &binding.target.runtime,
            binding.forwarding.as_ref(),
        );
        return Err(RemoteCallError::Refused(RemoteRefusal::Forwarding(cause)));
    }
    Ok(binding)
}

fn classify_verified_reply<Id: MeshIdentity, Output: DeserializeOwned>(
    context: &ReplyCollectionContext<'_, Id>,
    verified: &VerifiedReply,
) -> ReplyObservation<Output, RemoteUncertainty<Id::Error>> {
    let authority = match resolve_reply_authority(
        context.mesh,
        context.binding,
        context.authority_source,
        context.effective_expected,
    ) {
        Ok(authority) => authority,
        Err(refusal) => {
            return ReplyObservation::Refused(RemoteUncertainty::ResponderGrant(refusal));
        }
    };
    let grant_authority = ResponderGrantAuthority {
        hosting: &authority.hosting,
        controller: authority.controller,
        now: context.mesh.identity_ref().authority_time(),
        evidence_expires_at: verified.claims.expires_at,
        authoritative_epoch: authority.authoritative_epoch,
        expected_epoch: context.effective_expected,
    };
    match verified.kind {
        VerifiedReplyKind::Denial(denial) => {
            if let Err(refusal) = verify_denial_responder_grant(context.binding, &grant_authority) {
                return ReplyObservation::Refused(RemoteUncertainty::ResponderGrant(refusal));
            }
            ReplyObservation::Verified(VerifiedReplyFrame::Denied {
                responder: ResponderIdentity {
                    host: context.binding.target.clone(),
                    epoch: authority.authoritative_epoch,
                },
                denial,
            })
        }
        VerifiedReplyKind::Reply => {
            let decoded = match envelope::decode_reply_frame::<Output>(
                &verified.protected,
                context.binding,
            ) {
                Ok(decoded) => decoded,
                Err(cause) => {
                    return ReplyObservation::Refused(RemoteUncertainty::Envelope(cause));
                }
            };
            let responder = match &decoded {
                DecodedReply::Accepted { responder }
                | DecodedReply::Committed { responder, .. } => responder,
            };
            if let Err(refusal) =
                verify_responder_grant(context.binding, responder, &grant_authority)
            {
                let conflicting = is_conflicting_responder_refusal(
                    refusal,
                    responder,
                    context.effective_expected,
                    authority.authoritative_epoch,
                );
                let responder_owned = match decoded {
                    DecodedReply::Accepted { responder }
                    | DecodedReply::Committed { responder, .. } => responder,
                };
                if conflicting {
                    return ReplyObservation::ConflictingVerifiedResponder {
                        responder: responder_owned,
                        cause: RemoteUncertainty::ResponderGrant(refusal),
                    };
                }
                return ReplyObservation::Refused(RemoteUncertainty::ResponderGrant(refusal));
            }
            match decoded {
                DecodedReply::Accepted { responder } => {
                    ReplyObservation::Verified(VerifiedReplyFrame::Accepted { responder })
                }
                DecodedReply::Committed { responder, output } => {
                    ReplyObservation::Verified(VerifiedReplyFrame::Committed { responder, output })
                }
            }
        }
    }
}

async fn collect_replies<Id: MeshIdentity, Output: DeserializeOwned>(
    context: &ReplyCollectionContext<'_, Id>,
    replies: zenoh::handlers::FifoChannelHandler<Reply>,
    mut collector: ReplyCollector<Output, RemoteUncertainty<Id::Error>>,
) -> Result<CollectedQuery<Output>, QueryFinishError<RemoteUncertainty<Id::Error>>> {
    let mut termination = StreamTermination::Closed;
    loop {
        let next = match timeout_at(context.deadline, replies.recv_async()).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(_closed)) => break,
            Err(_elapsed) => {
                termination = StreamTermination::DeadlineExpired;
                break;
            }
        };
        let observation = match context
            .mesh
            .verify_reply_sample(context.binding, &next)
            .await
        {
            Ok(verified) => classify_verified_reply(context, &verified),
            Err(uncertainty) => ReplyObservation::Refused(uncertainty),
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
    error: QueryFinishError<RemoteUncertainty<Id::Error>>,
) -> RemoteCallError<Id::Error> {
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

/// Typed calls from this node to one actor protocol on one peer node.
pub struct RemoteCaller<Id: MeshIdentity> {
    mesh: Arc<Mesh<Id>>,
    target: NodeAid,
    protocol: &'static str,
    schema_version: NonZeroU64,
    timeout: Duration,
    route: CallRoute,
    expected_epoch: ExpectedEpoch,
    duplicates: DuplicateResponderPolicy,
    milestones: MilestoneMode,
    read_consolidation: ReadConsolidation,
}

impl<Id: MeshIdentity> RemoteCaller<Id> {
    pub(crate) fn new(mesh: Arc<Mesh<Id>>, target: NodeAid, protocol: &'static str) -> Self {
        Self {
            mesh,
            target,
            protocol,
            schema_version: discovery::DEFAULT_RPC_WIRE_VERSION,
            timeout: DEFAULT_CALL_TIMEOUT,
            route: CallRoute::Direct,
            expected_epoch: ExpectedEpoch::Any,
            duplicates: DuplicateResponderPolicy::FirstAuthoritative,
            milestones: MilestoneMode::FinalOnly,
            read_consolidation: ReadConsolidation::LatestByResponder,
        }
    }

    pub(crate) const fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Set the protocol wire schema version required from the target node's
    /// discovery advertisement (`DISC-03`).
    #[must_use]
    pub const fn with_schema_version(mut self, schema_version: NonZeroU64) -> Self {
        self.schema_version = schema_version;
        self
    }

    /// Route calls through the authenticated forwarding gateway `gateway` (`C -> G -> T`).
    #[must_use]
    pub fn via(mut self, gateway: NodeAid) -> Self {
        self.route = CallRoute::Forwarded { gateway };
        self
    }

    /// Require the responder's authoritative ownership epoch to satisfy `epoch` (`QUERY-06`).
    #[must_use]
    pub const fn with_expected_epoch(mut self, epoch: ExpectedEpoch) -> Self {
        self.expected_epoch = epoch;
        self
    }

    /// Configure duplicate responder handling for single-target commands (`QUERY-02`).
    #[must_use]
    pub const fn with_duplicate_responder_policy(
        mut self,
        policy: DuplicateResponderPolicy,
    ) -> Self {
        self.duplicates = policy;
        self
    }

    /// Configure `Accepted -> Committed` milestone streaming for single-target commands (`QUERY-03`).
    #[must_use]
    pub const fn with_milestones(mut self, mode: MilestoneMode) -> Self {
        self.milestones = mode;
        self
    }

    /// Configure Bombay-owned post-verification consolidation for read queries (`QUERY-03`).
    #[must_use]
    pub const fn with_read_consolidation(mut self, consolidation: ReadConsolidation) -> Self {
        self.read_consolidation = consolidation;
        self
    }

    /// Call `method` on the target actor with `OperationPermission::Send` and wait for its verified reply.
    ///
    /// # Errors
    /// Returns [`RemoteCallError`]; only its `Uncertain` variant leaves
    /// execution unknown.
    pub async fn call<Arguments, Output>(
        &self,
        method: &'static str,
        arguments: Arguments,
    ) -> Result<Output, RemoteCallError<Id::Error>>
    where
        Arguments: Serialize + Send,
        Output: DeserializeOwned,
    {
        self.call_with_permission(method, OperationPermission::Send, arguments)
            .await
    }

    /// Call `method` on the target actor with the declared [`OperationPermission`]
    /// and wait for its verified reply.
    ///
    /// # Errors
    /// Returns [`RemoteCallError`]; only its `Uncertain` variant leaves
    /// execution unknown.
    pub async fn call_with_permission<Arguments, Output>(
        &self,
        method: &'static str,
        permission: OperationPermission,
        arguments: Arguments,
    ) -> Result<Output, RemoteCallError<Id::Error>>
    where
        Arguments: Serialize + Send,
        Output: DeserializeOwned,
    {
        let collected = self
            .execute_command(method, permission, self.milestones, arguments)
            .await?;
        Ok(collected.output)
    }

    /// Execute a single-target command with explicit `Accepted -> Committed` milestone streaming (`QUERY-03`).
    ///
    /// Always requests [`MilestoneMode::AcceptedAndCommitted`] regardless of prior
    /// [`Self::with_milestones`] configuration.
    ///
    /// # Errors
    /// Returns [`RemoteCallError`], preserving any verified `Accepted` milestone inside
    /// [`RemoteUncertainty::IncompleteStream`] if the stream closes or times out before `Committed`.
    pub async fn call_command_with_milestones<Arguments, Output>(
        &self,
        method: &'static str,
        arguments: Arguments,
    ) -> Result<CollectedCommand<Output>, RemoteCallError<Id::Error>>
    where
        Arguments: Serialize + Send,
        Output: DeserializeOwned,
    {
        self.execute_command(
            method,
            OperationPermission::Send,
            MilestoneMode::AcceptedAndCommitted,
            arguments,
        )
        .await
    }

    /// Execute a single-target idempotent read query and return the primary consolidated output (`QUERY-01`, `QUERY-03`).
    ///
    /// # Errors
    /// Returns [`RemoteCallError`]; only `Uncertain` leaves execution unknown.
    pub async fn call_read<Arguments, Output>(
        &self,
        method: &'static str,
        arguments: Arguments,
    ) -> Result<Output, RemoteCallError<Id::Error>>
    where
        Arguments: Serialize + Send,
        Output: DeserializeOwned,
    {
        let mut collected = self
            .query_read(method, arguments, self.read_consolidation)
            .await?;
        collected
            .replies
            .pop()
            .map(|reply| reply.output)
            .ok_or(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
    }

    /// Execute a single-target idempotent read query returning all consolidated replies and completeness (`QUERY-01`, `QUERY-03`).
    ///
    /// # Errors
    /// Returns [`RemoteCallError`]; only `Uncertain` leaves execution unknown.
    pub async fn query_read<Arguments, Output>(
        &self,
        method: &'static str,
        arguments: Arguments,
        consolidation: ReadConsolidation,
    ) -> Result<CollectedRead<Output>, RemoteCallError<Id::Error>>
    where
        Arguments: Serialize + Send,
        Output: DeserializeOwned,
    {
        if !self.mesh.assurance_matches() {
            return Err(RemoteCallError::Refused(RemoteRefusal::Assurance));
        }
        let permit = Arc::clone(self.mesh.outbound_queries_ref())
            .try_acquire_owned()
            .map_err(|_exhausted| RemoteCallError::Refused(RemoteRefusal::QueryCapacity))?;
        let prepared = Box::pin(self.prepare_pre_send(
            method,
            OperationPermission::Send,
            QueryOperationKind::Read,
        ))
        .await?;
        let directive = QueryWireDirective::Read {
            expected_epoch: prepared.effective_expected,
        };
        let collector =
            ReplyCollector::read(consolidation, self.mesh.identity_ref().query_limits());
        let outcome = self
            .dispatch_single_query(
                prepared,
                directive,
                QueryTargetPolicy::SingleBestMatching,
                &arguments,
                collector,
                permit,
            )
            .await?;
        match outcome {
            CollectedQuery::Read(read) => Ok(read),
            CollectedQuery::Denied { denial, .. } => Err(RemoteCallError::Denied(denial)),
            CollectedQuery::Command(_) => {
                Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
            }
        }
    }

    async fn execute_command<Arguments, Output>(
        &self,
        method: &'static str,
        permission: OperationPermission,
        milestones: MilestoneMode,
        arguments: Arguments,
    ) -> Result<CollectedCommand<Output>, RemoteCallError<Id::Error>>
    where
        Arguments: Serialize + Send,
        Output: DeserializeOwned,
    {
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
            .expected_epoch
            .into_command_epoch()
            .map_err(|refusal| RemoteCallError::Refused(RemoteRefusal::Query(refusal)))?;
        let permit = Arc::clone(self.mesh.outbound_queries_ref())
            .try_acquire_owned()
            .map_err(|_exhausted| RemoteCallError::Refused(RemoteRefusal::QueryCapacity))?;
        let prepared =
            Box::pin(self.prepare_pre_send(method, permission, QueryOperationKind::Command))
                .await?;
        let expected_epoch = prepared
            .effective_expected
            .into_command_epoch()
            .map_err(|refusal| RemoteCallError::Refused(RemoteRefusal::Query(refusal)))?;
        let directive = QueryWireDirective::Command {
            milestones,
            duplicates: self.duplicates,
            expected_epoch,
        };
        let collector = ReplyCollector::command(
            milestones,
            self.duplicates,
            self.mesh.identity_ref().query_limits(),
        );
        let outcome = self
            .dispatch_single_query(
                prepared,
                directive,
                QueryTargetPolicy::SingleBestMatching,
                &arguments,
                collector,
                permit,
            )
            .await?;
        match outcome {
            CollectedQuery::Command(command) => Ok(command),
            CollectedQuery::Denied { denial, .. } => Err(RemoteCallError::Denied(denial)),
            CollectedQuery::Read(_) => Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply)),
        }
    }

    async fn dispatch_single_query<Arguments, Output>(
        &self,
        prepared: PreparedPreSend,
        directive: QueryWireDirective,
        target_policy: QueryTargetPolicy,
        arguments: &Arguments,
        collector: ReplyCollector<Output, RemoteUncertainty<Id::Error>>,
        permit: OwnedSemaphorePermit,
    ) -> Result<CollectedQuery<Output>, RemoteCallError<Id::Error>>
    where
        Arguments: Serialize + Send,
        Output: DeserializeOwned,
    {
        let protected =
            envelope::encode_request_with_directive(&prepared.binding, directive, arguments)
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
            .map_err(RemoteCallError::Protection)?;
        json::check(&protected, &proof, self.mesh.limits_ref())
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::WireLimits(cause)))?;

        let deadline = bounded_deadline(self.timeout);
        let zenoh_timeout = self.timeout.saturating_add(Duration::from_secs(1));
        let replies = self
            .mesh
            .session_ref()
            .native()
            .get(String::from(prepared.send_key))
            .payload(protected)
            .attachment(proof.into_vec())
            .target(map_target_policy(target_policy))
            .consolidation(ConsolidationMode::None)
            .congestion_control(CongestionControl::Drop)
            .timeout(zenoh_timeout)
            .await
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Transport(cause)))?;

        // `collect_replies` drops `replies` strictly before `permit` is released.
        let context = ReplyCollectionContext {
            mesh: &self.mesh,
            binding: &prepared.binding,
            authority_source: prepared.authority_source,
            effective_expected: prepared.effective_expected,
            deadline,
        };
        let collected = collect_replies(&context, replies, collector).await;
        drop(permit);
        collected.map_err(|error| finish_error_to_call_error(&self.mesh, &prepared.binding, error))
    }

    async fn prepare_pre_send(
        &self,
        method: &'static str,
        permission: OperationPermission,
        kind: QueryOperationKind,
    ) -> Result<PreparedPreSend, RemoteCallError<Id::Error>> {
        let mut resolved = self.resolve_route().await?;
        let mut preliminary =
            build_preliminary_binding(&self.mesh, self.protocol, method, permission, &resolved)?;
        let mut auth = self.mesh.identity_ref().responder_authority(&preliminary);

        if let Some(ref current_auth) = auth
            && check_cached_route(&self.mesh, &resolved, &preliminary, current_auth)
                == CachedRouteCheck::Refresh
        {
            self.mesh.invalidate_route(
                &preliminary.target.node,
                &preliminary.target.runtime,
                preliminary.forwarding.as_ref(),
            );
            self.mesh.invalidate_redirect_hops(&resolved.redirect_hops);
            resolved = self.resolve_route().await?;
            preliminary = build_preliminary_binding(
                &self.mesh,
                self.protocol,
                method,
                permission,
                &resolved,
            )?;
            auth = self.mesh.identity_ref().responder_authority(&preliminary);
            settle_refreshed_route(&self.mesh, &resolved, &preliminary, auth.as_ref())?;
        }

        let validated =
            validate_pre_send_authority(&self.mesh, &preliminary, auth, self.expected_epoch, kind)?;
        preliminary.sequence = self
            .mesh
            .issue(&preliminary.target.runtime)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Sequence(cause)))?;
        Ok(PreparedPreSend {
            binding: preliminary,
            send_key: resolved.send_key,
            authority_source: validated.source,
            effective_expected: validated.effective_expected,
        })
    }

    pub(super) async fn resolve_route(&self) -> Result<ResolvedRoute, RemoteCallError<Id::Error>> {
        let protocol = ProtocolName::try_from(Box::from(self.protocol)).map_err(|cause| {
            RemoteCallError::Refused(RemoteRefusal::Name {
                field: "protocol",
                cause,
            })
        })?;
        let requirement = CompatibilityRequirement {
            deployment: self.mesh.identity_ref().deployment(),
            tenant: self.mesh.identity_ref().tenant(),
            wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
            protocol: &protocol,
            schema_version: self.schema_version,
        };
        match &self.route {
            CallRoute::Direct => {
                let resolved = self
                    .mesh
                    .resolve_direct_target(&self.target, &requirement, self.timeout)
                    .await?;
                let send_key = actor_key(
                    self.mesh.identity_ref().deployment(),
                    &resolved.node,
                    self.protocol,
                )
                .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Key(cause)))?;
                Ok(ResolvedRoute {
                    target_node: resolved.node,
                    host_runtime: resolved.runtime,
                    target_epoch: resolved.target_epoch,
                    forwarding: None,
                    send_key,
                    redirect_hops: resolved.redirect_hops,
                })
            }
            CallRoute::Forwarded { gateway } => {
                self.check_gateway_distinct(gateway)?;
                let _validated_actor_key = actor_key(
                    self.mesh.identity_ref().deployment(),
                    &self.target,
                    self.protocol,
                )
                .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Key(cause)))?;
                let discovered = self
                    .mesh
                    .resolve_forwarded_target(gateway, &self.target, &requirement, self.timeout)
                    .await?;
                let send_key = gateway_forward_key(self.mesh.identity_ref().deployment(), gateway)
                    .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Key(cause)))?;
                Ok(ResolvedRoute {
                    target_node: self.target.clone(),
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
        }
    }

    #[cfg(all(test, not(bombay_layer_check)))]
    pub(super) fn binding(
        &self,
        method: &'static str,
        permission: OperationPermission,
        target_node: NodeAid,
        host_runtime: RuntimeSessionId,
        forwarding: Option<ForwardingProvenance>,
    ) -> Result<RequestBinding, RemoteCallError<Id::Error>> {
        let send_key = actor_key(
            self.mesh.identity_ref().deployment(),
            &target_node,
            self.protocol,
        )
        .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Key(cause)))?;
        let resolved = ResolvedRoute {
            target_node,
            host_runtime,
            target_epoch: DiscoveryEpoch::Volatile,
            forwarding,
            send_key,
            redirect_hops: Vec::new(),
        };
        let mut binding =
            build_preliminary_binding(&self.mesh, self.protocol, method, permission, &resolved)?;
        binding.sequence = self
            .mesh
            .issue(&binding.target.runtime)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Sequence(cause)))?;
        Ok(binding)
    }

    fn check_gateway_distinct(&self, gateway: &NodeAid) -> Result<(), RemoteCallError<Id::Error>> {
        if gateway == self.mesh.identity_ref().node_aid()
            || gateway.as_ref() == self.mesh.caller_ref().principal.as_ref()
        {
            return Err(RemoteCallError::Refused(RemoteRefusal::Forwarding(
                ForwardingRefusal::CallerAsGateway,
            )));
        }
        if gateway == &self.target {
            return Err(RemoteCallError::Refused(RemoteRefusal::Forwarding(
                ForwardingRefusal::TargetAsGateway,
            )));
        }
        Ok(())
    }
}

impl<Id: MeshIdentity> Clone for RemoteCaller<Id> {
    fn clone(&self) -> Self {
        Self {
            mesh: Arc::clone(&self.mesh),
            target: self.target.clone(),
            protocol: self.protocol,
            schema_version: self.schema_version,
            timeout: self.timeout,
            route: self.route.clone(),
            expected_epoch: self.expected_epoch,
            duplicates: self.duplicates,
            milestones: self.milestones,
            read_consolidation: self.read_consolidation,
        }
    }
}

impl<Id: MeshIdentity> fmt::Debug for RemoteCaller<Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("RemoteCaller");
        debug
            .field("target", &self.target)
            .field("protocol", &self.protocol)
            .field("schema_version", &self.schema_version)
            .field("timeout", &self.timeout)
            .field("expected_epoch", &self.expected_epoch)
            .field("duplicates", &self.duplicates)
            .field("milestones", &self.milestones)
            .field("read_consolidation", &self.read_consolidation);
        if let CallRoute::Forwarded { gateway } = &self.route {
            debug.field("gateway", gateway);
        }
        debug.finish_non_exhaustive()
    }
}

pub(super) fn map_envelope_encode_error(cause: EnvelopeError) -> RemoteRefusal {
    match cause {
        EnvelopeError::Malformed(error) => RemoteRefusal::Encode(error),
        other => RemoteRefusal::Envelope(other),
    }
}
