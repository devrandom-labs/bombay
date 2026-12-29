//! Layer 3 Zenoh [`JobWorker`] and inbound [`Mesh`] job responder
//! (`ADP-08`, `C-05`, `OUT-02`, `OUT-04`, `OUT-05`).
//!
//! Job routes live under the mechanically disjoint `bombay/v1/mesh/node/<node>/job/<queue>`
//! key namespace and advertise protocol `job/<queue>` with operation `deliver`
//! (`OperationPermission::Send`). Actor routes enforce single-segment protocol names without `/`,
//! preventing cross-protocol or gateway collisions by construction.

mod exposure;
mod wire;

use core::fmt;
use core::future::Future;
use core::num::NonZeroU64;
use core::time::Duration;
use std::error::Error;
use std::sync::Arc;

use tokio::time::{Instant, timeout_at};
use zenoh::handlers::FifoChannelHandler;
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, QueryTarget, Reply};

use super::envelope::{self, EnvelopeError};
use super::mesh::{
    DEFAULT_CALL_TIMEOUT, Mesh, MeshIdentity, RemoteCallError, RemoteRefusal, RemoteUncertainty,
    VerifiedReplyKind,
};
use super::{discovery, json};
use crate::ports::identity::{
    ActorHost, ActorName, CompatibilityRequirement, NodeAid, Operation, OperationName,
    OperationPermission, PrincipalAid, ProofSubject, ProtectionInput, ProtocolName, RequestBinding,
    RequestScope, VerificationFailure,
};
use crate::ports::job::{JobAttempt, JobOutcome, JobQueueSchema, JobWorker, PriorAttempt};
use crate::shared_error::SharedError;

#[cfg(test)]
use exposure::JobAdmission;
pub(crate) use exposure::JobExposures;
pub use exposure::{InboundJobDelivery, JobDeliveryOutcome, JobExposure, JobResponder};
pub(crate) use wire::is_job_protocol;
pub(super) use wire::{
    JOB_DELIVER_OPERATION, WireJobReply, WireJobReplyOutcome, WireJobRequest, WireJobRun,
};
pub use wire::{JOB_WIRE_SCHEMA_VERSION, JobRouteError, job_key, job_protocol_name};

/// Validated target mesh node resolved for one job.
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedJobPeer {
    node: NodeAid,
}

impl ResolvedJobPeer {
    /// Construct a resolved target peer node for job delivery.
    pub const fn new(node: NodeAid) -> Self {
        Self { node }
    }

    /// Borrow the resolved target node's KERI AID.
    #[must_use]
    pub const fn node(&self) -> &NodeAid {
        &self.node
    }
}

/// Narrow Layer 3 peer-resolution seam mapping one job of queue `Q` to its target
/// [`ResolvedJobPeer`].
///
/// The payload names the job's recipient, so the resolver reads it there.
///
/// # Contract (`PLACE-11`)
///
/// The resolver is the only node authority a job send has. [`ZenohJobTransport`] sends
/// to the node it returns, or to a redirect hop the identity allows from that node, and uses
/// discovery only to find that node's runtime and check compatibility. It never checks
/// placement or [`MeshIdentity::responder_authority`]. `job/<queue>` routes need no
/// placement grant, so an evicted host keeps serving its job route.
///
/// On a placed mesh, read the recipient entity's row through
/// [`PlacementAuthorityPort::observe`] on its [`PlacementScope`] (for a durable entity,
/// `Namespace::placement`). For a live held lease, return its holder. For an unassigned or
/// vacant row or an expired lease, return a placed candidate the authority's
/// [`MembershipPolicy`] accepts: its fenced writer claims the row or refuses. Never return a node learned from
/// discovery alone, because discovery is never authority. Report an unreadable row as `Err`
/// so the queue retries.
///
/// The recipient entity's writer fence is its placement-assigned durable writer or
/// `GrantGatedEntityRuntime::deliver` (`PLACE-06`), so a placed node's [`JobResponder`] must
/// deliver through that fenced writer. An evicted host then refuses the delivery and records no
/// receipt. A resolver that breaks this contract costs delivery attempts bounded by the queue's
/// retry policy, not single-writer safety: only a commit the recipient reports finishes a job.
///
/// [`PlacementAuthorityPort::observe`]: crate::ports::placement::PlacementAuthorityPort::observe
/// [`PlacementScope`]: crate::ports::placement::PlacementScope
/// [`MembershipPolicy`]: crate::ports::placement::MembershipPolicy
pub trait JobPeerResolver<Q: JobQueueSchema>: Send + Sync + 'static {
    /// Resolver error conserved when peer resolution is transiently unavailable.
    type Error: Error + Send + Sync + 'static;

    /// Resolve the target mesh node for the job `attempt` runs.
    fn resolve(
        &self,
        attempt: &JobAttempt<Q::Payload>,
    ) -> impl Future<Output = Result<ResolvedJobPeer, Self::Error>> + Send;
}

/// Why a [`ZenohJobTransport`] configuration parameter was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum JobTransportConfigError {
    /// The per-attempt call timeout must be greater than zero.
    #[error("job transport timeout must be greater than zero")]
    ZeroTimeout,
}

/// Conserved failure of one [`ZenohJobTransport`] attempt (Law 2).
///
/// The job runner records it and retries the job.
#[derive(Debug, thiserror::Error)]
pub enum ZenohJobError<ResolverError: Error + 'static> {
    /// Peer resolution failed transiently before sending.
    #[error("job peer resolver failed")]
    Resolver(#[source] ResolverError),
    /// The identity provider failed to protect the outbound request before sending.
    #[error("identity provider failed to protect job request")]
    Protection(#[source] SharedError),
    /// The mesh session failed to dispatch the job query.
    #[error("job mesh session refused the query")]
    Transport(#[source] Box<dyn Error + Send + Sync>),
    /// The job request was sent and its outcome is unknown.
    #[error("job delivery outcome is uncertain")]
    Uncertain(#[source] RemoteUncertainty),
}

/// Layer 3 Zenoh [`JobWorker`] running a queue's jobs on the peer nodes `Resolver` names,
/// over the authenticated mTLS mesh.
///
/// A job is done once its recipient reports a durable commit. A recipient that only accepted
/// the frame, refused it or cannot tell leaves the job to the queue's retry policy. Unless the
/// recipient refused it, the next attempt reads [`PriorAttempt::Unresolved`].
///
/// # Operational Ceilings
/// - Binary `payload` travels as a JSON byte array under [`MeshIdentity::wire_limits`]
///   (default `input_bytes = 8_192`, up to ~4x JSON expansion -> ~1.8 KiB default raw payload;
///   workloads carrying larger payloads should override `MeshIdentity::wire_limits()`).
/// - Because the target node's shared `ReplayWindow` tracks 64 sequences per `(caller, runtime)`
///   and ingress retains at most `64` queries per exposed route, run at most 64 jobs of a queue
///   at once per target node.
pub struct ZenohJobTransport<Id: MeshIdentity, Resolver> {
    mesh: Arc<Mesh<Id>>,
    resolver: Resolver,
    schema_version: NonZeroU64,
    timeout: Duration,
}

impl<Id: MeshIdentity, Resolver> ZenohJobTransport<Id, Resolver> {
    pub(crate) const fn new(mesh: Arc<Mesh<Id>>, resolver: Resolver) -> Self {
        Self {
            mesh,
            resolver,
            schema_version: JOB_WIRE_SCHEMA_VERSION,
            timeout: DEFAULT_CALL_TIMEOUT,
        }
    }

    /// Override the per-attempt timeout (defaults to [`DEFAULT_CALL_TIMEOUT`]).
    ///
    /// # Errors
    /// Returns [`JobTransportConfigError::ZeroTimeout`] when `timeout.is_zero()`.
    pub fn with_timeout(mut self, timeout: Duration) -> Result<Self, JobTransportConfigError> {
        if timeout.is_zero() {
            return Err(JobTransportConfigError::ZeroTimeout);
        }
        self.timeout = timeout;
        Ok(self)
    }

    /// Override the required job wire schema version (defaults to [`JOB_WIRE_SCHEMA_VERSION`]).
    #[must_use]
    pub const fn with_schema_version(mut self, schema_version: NonZeroU64) -> Self {
        self.schema_version = schema_version;
        self
    }

    fn build_request_binding(
        &self,
        target_node: &NodeAid,
        target_runtime: crate::ports::identity::RuntimeSessionId,
        protocol: ProtocolName,
        sequence: u64,
    ) -> Option<RequestBinding> {
        let actor_name = ActorName::try_from(Box::<str>::from(protocol.as_str())).ok()?;
        let operation_name = OperationName::try_from(Box::from(JOB_DELIVER_OPERATION)).ok()?;
        let identity = self.mesh.identity_ref();
        let grant_issuer = identity.grant_issuer(target_node, &protocol);
        let authority_revision = identity.authority_revision(target_node, &protocol);
        Some(RequestBinding {
            caller: self.mesh.caller_ref().clone(),
            deployment: identity.deployment().clone(),
            scope: RequestScope {
                tenant: identity.tenant().clone(),
                actor: crate::ports::identity::ScopedActorId {
                    controller: PrincipalAid::from(target_node.clone()),
                    name: actor_name,
                },
                protocol,
                operation: Operation {
                    name: operation_name,
                    permission: OperationPermission::Send,
                },
            },
            target: ActorHost {
                node: target_node.clone(),
                runtime: target_runtime,
                generation: 0,
            },
            sequence,
            grant_issuer,
            authority_revision,
            forwarding: None,
        })
    }
}

impl<Id: MeshIdentity, Resolver: Clone> Clone for ZenohJobTransport<Id, Resolver> {
    fn clone(&self) -> Self {
        Self {
            mesh: Arc::clone(&self.mesh),
            resolver: self.resolver.clone(),
            schema_version: self.schema_version,
            timeout: self.timeout,
        }
    }
}

impl<Id: MeshIdentity, Resolver> fmt::Debug for ZenohJobTransport<Id, Resolver> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ZenohJobTransport")
            .field("mesh", &self.mesh)
            .field("schema_version", &self.schema_version)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

struct PreparedJobSend {
    send_key: super::key::QueryKey,
    binding: RequestBinding,
    protected: Vec<u8>,
    proof: Box<[u8]>,
}

enum JobPreparation {
    Ready(Box<PreparedJobSend>),
    /// The job cannot be sent now. Nothing left this node.
    Unsendable,
}

impl<Id: MeshIdentity, Resolver> ZenohJobTransport<Id, Resolver> {
    async fn prepare_send<Q>(
        &self,
        attempt: &JobAttempt<Q::Payload>,
    ) -> Result<JobPreparation, ZenohJobError<Resolver::Error>>
    where
        Q: JobQueueSchema,
        Resolver: JobPeerResolver<Q>,
    {
        let identity = self.mesh.identity_ref();
        let delivery = attempt.delivery();
        let queue = delivery.queue();
        let Ok(protocol) = job_protocol_name(queue) else {
            return Ok(JobPreparation::Unsendable);
        };
        let limits = self.mesh.limits_ref();
        if !self.mesh.assurance_matches() || delivery.payload().len() > limits.input_bytes.get() {
            return Ok(JobPreparation::Unsendable);
        }
        let peer = self
            .resolver
            .resolve(attempt)
            .await
            .map_err(ZenohJobError::Resolver)?;
        let requirement = CompatibilityRequirement {
            deployment: identity.deployment(),
            tenant: identity.tenant(),
            wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
            protocol: &protocol,
            schema_version: self.schema_version,
        };
        let resolved = match self
            .mesh
            .resolve_direct_target(peer.node(), &requirement, self.timeout)
            .await
        {
            Ok(target) => target,
            Err(RemoteCallError::Refused(RemoteRefusal::Transport(cause))) => {
                return Err(ZenohJobError::Transport(cause));
            }
            Err(RemoteCallError::Protection(cause)) => {
                return Err(ZenohJobError::Protection(cause));
            }
            Err(RemoteCallError::Uncertain(cause)) => {
                return Err(ZenohJobError::Uncertain(cause));
            }
            Err(
                RemoteCallError::Refused(_)
                | RemoteCallError::Denied(_)
                | RemoteCallError::Overloaded,
            ) => return Ok(JobPreparation::Unsendable),
        };
        let Ok(send_key) = job_key(&resolved.node, queue) else {
            return Ok(JobPreparation::Unsendable);
        };
        let wire_request = WireJobRequest::from_attempt(attempt);
        let Some(preliminary_binding) = self.build_request_binding(
            &resolved.node,
            resolved.runtime.clone(),
            protocol.clone(),
            u64::MAX,
        ) else {
            return Ok(JobPreparation::Unsendable);
        };
        let Ok(preliminary_protected) =
            envelope::encode_request(&preliminary_binding, &wire_request)
        else {
            return Ok(JobPreparation::Unsendable);
        };
        if json::check(&preliminary_protected, &[], limits).is_err() {
            return Ok(JobPreparation::Unsendable);
        }
        let Ok(sequence) = self.mesh.issue(&resolved.runtime) else {
            return Ok(JobPreparation::Unsendable);
        };
        let Some(binding) =
            self.build_request_binding(&resolved.node, resolved.runtime, protocol, sequence)
        else {
            return Ok(JobPreparation::Unsendable);
        };
        let Ok(protected) = envelope::encode_request(&binding, &wire_request) else {
            return Ok(JobPreparation::Unsendable);
        };
        if json::check(&protected, &[], limits).is_err() {
            return Ok(JobPreparation::Unsendable);
        }
        let proof = identity
            .protect(ProtectionInput {
                protected: &protected,
                subject: ProofSubject::Request(&binding),
            })
            .await
            .map_err(|cause| ZenohJobError::Protection(SharedError::new(cause)))?;
        if proof.len() > limits.proof_bytes.get() {
            return Ok(JobPreparation::Unsendable);
        }
        Ok(JobPreparation::Ready(Box::new(PreparedJobSend {
            send_key,
            binding,
            protected,
            proof,
        })))
    }

    async fn settle_replies<ResolverError: Error + 'static>(
        &self,
        run: &WireJobRun,
        binding: &RequestBinding,
        replies: FifoChannelHandler<Reply>,
        deadline: Instant,
    ) -> Result<WireJobReplyOutcome, ZenohJobError<ResolverError>> {
        let identity = self.mesh.identity_ref();
        let mut first_uncertainty = None;
        let mut outcome = None;
        for _ in 0..identity.query_limits().max_replies_per_query.get() {
            let Ok(Ok(reply)) = timeout_at(deadline, replies.recv_async()).await else {
                break;
            };
            let verified =
                match timeout_at(deadline, self.mesh.verify_reply_sample(binding, &reply)).await {
                    Ok(Ok(verified)) => verified,
                    Ok(Err(uncertainty)) => {
                        first_uncertainty.get_or_insert(uncertainty);
                        continue;
                    }
                    Err(_elapsed) => break,
                };
            if identity.authority_time() >= verified.claims.expires_at {
                first_uncertainty.get_or_insert(RemoteUncertainty::Unverified(
                    VerificationFailure::Stale(None),
                ));
                continue;
            }
            match verified.kind {
                VerifiedReplyKind::Denial(_) => {
                    outcome = Some(WireJobReplyOutcome::Rejected);
                    break;
                }
                VerifiedReplyKind::Reply => {
                    let decoded = match envelope::decode_reply::<WireJobReply>(
                        &verified.protected,
                        binding,
                    ) {
                        Ok(reply_body) => reply_body,
                        Err(cause) => {
                            first_uncertainty.get_or_insert(RemoteUncertainty::Envelope(cause));
                            continue;
                        }
                    };
                    if !decoded.answers(run) {
                        first_uncertainty
                            .get_or_insert(RemoteUncertainty::Envelope(EnvelopeError::Binding));
                        continue;
                    }
                    outcome = Some(decoded.outcome);
                    break;
                }
            }
        }
        // Drop the Zenoh reply handler strictly before route invalidation and permit release.
        drop(replies);
        if let Some(settled) = outcome {
            return Ok(settled);
        }
        self.mesh
            .invalidate_route(&binding.target.node, &binding.target.runtime, None);
        Err(ZenohJobError::Uncertain(
            first_uncertainty.unwrap_or(RemoteUncertainty::NoReply),
        ))
    }
}

/// How long a job waits when this node had no free slot to send it.
const SEND_SLOT_WAIT: Duration = Duration::from_secs(1);

fn bounded_job_deadline(timeout: Duration) -> Instant {
    const MAX_CALLER_WAIT: Duration = Duration::from_hours(720);
    let now = Instant::now();
    now.checked_add(timeout)
        .unwrap_or_else(|| now + MAX_CALLER_WAIT)
}

impl<Id, Resolver, Q> JobWorker<Q> for ZenohJobTransport<Id, Resolver>
where
    Id: MeshIdentity,
    Q: JobQueueSchema,
    Resolver: JobPeerResolver<Q>,
{
    type Error = ZenohJobError<Resolver::Error>;

    async fn run(&self, attempt: JobAttempt<Q::Payload>) -> Result<JobOutcome, Self::Error> {
        let Ok(permit) = Arc::clone(self.mesh.outbound_queries_ref()).try_acquire_owned() else {
            return Ok(JobOutcome::Later(SEND_SLOT_WAIT));
        };
        let prepared = match self.prepare_send::<Q>(&attempt).await? {
            JobPreparation::Ready(prepared) => prepared,
            JobPreparation::Unsendable => return Ok(JobOutcome::Retry),
        };
        let deadline = bounded_job_deadline(self.timeout);
        let zenoh_timeout = self.timeout.saturating_add(Duration::from_secs(1));
        let replies = self
            .mesh
            .session_ref()
            .native()
            .get(String::from(prepared.send_key))
            .payload(prepared.protected)
            .attachment(prepared.proof.into_vec())
            .target(QueryTarget::BestMatching)
            .consolidation(ConsolidationMode::None)
            .congestion_control(CongestionControl::Drop)
            .timeout(zenoh_timeout)
            .await
            .map_err(ZenohJobError::Transport)?;
        // `settle_replies` drops `replies` strictly before `permit` is released.
        let settled = self
            .settle_replies(
                &WireJobRun::of(&attempt),
                &prepared.binding,
                replies,
                deadline,
            )
            .await;
        drop(permit);
        let outcome = settled?;
        // `JobOutcome` cannot say that the recipient may have run the job, so the attempt
        // does. An error needs no mark: the runner keeps every failed attempt unresolved.
        if outcome.resolution() == PriorAttempt::Unresolved {
            attempt.mark_unresolved();
        }
        Ok(JobOutcome::from(outcome))
    }
}

#[cfg(test)]
#[path = "../../tests/remote_job_whitebox/unit.rs"]
mod tests;

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/remote_job_whitebox/mod.rs"]
mod whitebox_tests;
