//! Bounded, barrier-free cross-peer fan-out read execution (`QUERY-01..06`).

use core::fmt;
use core::num::{NonZeroU64, NonZeroUsize};
use core::time::Duration;
use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures_util::future::FutureExt as _;
use futures_util::stream::{FuturesUnordered, StreamExt as _};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::OwnedSemaphorePermit;
use tokio::time::{Instant, timeout_at};
use zenoh::qos::CongestionControl;
use zenoh::query::ConsolidationMode;

use super::super::binary_envelope::{WireEncoding, check_wire_envelope};
use super::super::envelope::{EncodedArguments, EncodedReply};
use super::super::key::QueryKey;
use super::super::keys::{actor_complete_key, actor_key};
use super::super::mesh::{
    DEFAULT_CALL_TIMEOUT, Mesh, MeshIdentity, RemoteCallError, RemoteRefusal, RemoteUncertainty,
};
use super::super::outbound::OutboundMesh;
use super::super::{discovery, json};
use super::recheck::CachedRouteCheck;
use super::{
    Delivery, OperationPolicy, PreSendAuthority, QueryOperationKind, ReplyCollectionContext,
    ReplyStream, ResolvedRoute, RouteDomain, bounded_deadline, build_preliminary_binding,
    check_cached_route, collect_replies, finish_error_to_call_error, map_envelope_encode_error,
    map_target_policy, settle_refreshed_route, validate_pre_send_authority,
};
use crate::domain::wire::query::{
    CollectedQuery, CollectionCompleteness, ExpectedEpoch, FanOutCollector, FanOutDecision,
    FanOutTargetPolicy, OwnedResponderAuthority, PeerFanOutOutcome, QueryFinishError, QueryLimits,
    QueryRefusal, QueryWireDirective, QueryWireKind, ReadConsolidation, ReplyCollector,
    ResponderDenial, ResponderReply, StreamTermination,
};
use crate::ports::identity::{
    CompatibilityRequirement, NodeAid, OperationPermission, ProofSubject, ProtectionInput,
    ProtocolName, RequestBinding,
};
use crate::shared_error::SharedError;

/// Why a [`FanOutReadOptions`] builder step was rejected (`QUERY-04`).
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum FanOutOptionsError {
    /// Fan-out read timeout must be greater than zero.
    #[error("fan-out read timeout must be greater than zero")]
    ZeroTimeout,
}

/// Validated configuration for an explicit bounded fan-out read (`QUERY-01..04`).
///
/// Private fields enforce non-zero timeout; construct via [`Self::standard`] or [`Default`]
/// and refine with builders. `max_responders: None` defaults to the local mesh's configured
/// [`QueryLimits::max_fan_out_responders`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FanOutReadOptions {
    target: FanOutTargetPolicy,
    consolidation: ReadConsolidation,
    max_responders: Option<NonZeroUsize>,
    expected_epoch: ExpectedEpoch,
    timeout: Duration,
}

impl FanOutReadOptions {
    /// Standard fan-out read options (`AllMatching`, `LatestByResponder`, mesh responder cap,
    /// `ExpectedEpoch::Any`, [`DEFAULT_CALL_TIMEOUT`]).
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            target: FanOutTargetPolicy::AllMatching,
            consolidation: ReadConsolidation::LatestByResponder,
            max_responders: None,
            expected_epoch: ExpectedEpoch::Any,
            timeout: DEFAULT_CALL_TIMEOUT,
        }
    }

    /// Select the Zenoh query target policy for each peer query.
    #[must_use]
    pub const fn with_target(mut self, target: FanOutTargetPolicy) -> Self {
        self.target = target;
        self
    }

    /// Select Bombay-owned post-verification read consolidation.
    #[must_use]
    pub const fn with_consolidation(mut self, consolidation: ReadConsolidation) -> Self {
        self.consolidation = consolidation;
        self
    }

    /// Bound the distinct responders retained by this fan-out read.
    #[must_use]
    pub const fn with_max_responders(mut self, max: NonZeroUsize) -> Self {
        self.max_responders = Some(max);
        self
    }

    /// Require each responder's authoritative ownership epoch to satisfy `epoch`.
    #[must_use]
    pub const fn with_expected_epoch(mut self, epoch: ExpectedEpoch) -> Self {
        self.expected_epoch = epoch;
        self
    }

    /// Set the caller wait deadline for the fan-out read.
    ///
    /// # Errors
    /// Returns [`FanOutOptionsError::ZeroTimeout`] when `timeout` is zero.
    pub fn with_timeout(mut self, timeout: Duration) -> Result<Self, FanOutOptionsError> {
        if timeout.is_zero() {
            return Err(FanOutOptionsError::ZeroTimeout);
        }
        self.timeout = timeout;
        Ok(self)
    }

    /// Configured fan-out target policy.
    pub const fn target(&self) -> FanOutTargetPolicy {
        self.target
    }

    /// Configured post-verification read consolidation policy.
    pub const fn consolidation(&self) -> ReadConsolidation {
        self.consolidation
    }

    /// Configured explicit responder cap, or `None` to inherit the local mesh limit.
    #[must_use]
    pub const fn max_responders(&self) -> Option<NonZeroUsize> {
        self.max_responders
    }

    /// Configured expected ownership epoch constraint.
    pub const fn expected_epoch(&self) -> ExpectedEpoch {
        self.expected_epoch
    }

    /// Configured caller wait deadline.
    #[must_use]
    pub const fn timeout(&self) -> Duration {
        self.timeout
    }
}

impl Default for FanOutReadOptions {
    fn default() -> Self {
        Self::standard()
    }
}

/// Per-peer failure retained alongside healthy fan-out replies (Law 2 conservation).
#[derive(Debug)]
pub struct PeerReadFailure {
    /// Peer node addressed by this fan-out branch.
    pub peer: NodeAid,
    /// Preserved refusal, protection failure, or uncertainty observed for `peer`.
    pub error: RemoteCallError,
}

/// Aggregated bounded fan-out read result across targeted peers (`QUERY-01..06`).
#[derive(Debug)]
pub struct FanOutReadOutcome<Output> {
    /// Verified, grant-authorized read replies collected across peers.
    pub replies: Vec<ResponderReply<Output>>,
    /// Verified, grant-authorized denials collected across peers.
    pub denials: Vec<ResponderDenial>,
    /// Isolated per-peer failures conserved alongside healthy replies.
    pub failures: Vec<PeerReadFailure>,
    /// Whether all targeted peers settled, a responder bound was reached, or the deadline expired.
    pub completeness: CollectionCompleteness,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FanOutTiming {
    WithinDeadline,
    AnyPeerTimedOut,
}

struct PeerResolveFailure {
    error: RemoteCallError,
    timing: FanOutTiming,
}

enum PeerTaskResult {
    Outcome {
        peer: NodeAid,
        outcome: PeerFanOutOutcome<EncodedReply>,
        timing: FanOutTiming,
    },
    Failed {
        peer: NodeAid,
        error: RemoteCallError,
        timing: FanOutTiming,
    },
}

/// Reads from every listed peer of one protocol, without a barrier between them.
#[derive(Clone)]
pub struct FanOutCaller {
    mesh: OutboundMesh,
    peers: Box<[NodeAid]>,
    protocol: &'static str,
    schema_version: NonZeroU64,
    operation_policy: fn(&str) -> Option<OperationPolicy>,
    options: FanOutReadOptions,
    wire_encoding: WireEncoding,
}

impl FanOutCaller {
    pub(crate) fn new(
        mesh: OutboundMesh,
        peers: Vec<NodeAid>,
        protocol: &'static str,
        schema_version: NonZeroU64,
        operation_policy: fn(&str) -> Option<OperationPolicy>,
    ) -> Result<Self, RemoteRefusal> {
        if peers.is_empty() {
            return Err(RemoteRefusal::Query(QueryRefusal::EmptyFanOutTargets));
        }
        let limits = mesh.pooled()?.limits();
        if peers.len() > limits.max_fan_out_responders.get() {
            return Err(RemoteRefusal::Query(QueryRefusal::TooManyFanOutTargets));
        }
        let mut seen = BTreeSet::new();
        if !peers.iter().all(|peer| seen.insert(peer)) {
            return Err(RemoteRefusal::Query(QueryRefusal::DuplicateFanOutTarget));
        }
        Ok(Self {
            mesh,
            peers: peers.into_boxed_slice(),
            protocol,
            schema_version,
            operation_policy,
            options: FanOutReadOptions::standard(),
            wire_encoding: WireEncoding::Json,
        })
    }

    pub(crate) const fn with_options(mut self, options: FanOutReadOptions) -> Self {
        self.options = options;
        self
    }

    /// Select the wire framing (`wire = "json" | "binary"`, `B12`).
    #[must_use]
    pub const fn with_wire_encoding(mut self, wire_encoding: WireEncoding) -> Self {
        self.wire_encoding = wire_encoding;
        self
    }

    /// Execute an idempotent fan-out read across the configured peers.
    ///
    /// # Errors
    /// Returns [`RemoteRefusal`] when local policy, limits, or operation
    /// mutability refuses the query before sending.
    pub async fn read_fan_out<Arguments, Output>(
        &self,
        method: &'static str,
        arguments: Arguments,
    ) -> Result<FanOutReadOutcome<Output>, RemoteRefusal>
    where
        Arguments: Serialize + Send,
        Output: DeserializeOwned,
    {
        let limits = self.mesh.pooled()?.limits();
        let max_responders = self
            .options
            .max_responders()
            .unwrap_or(limits.max_fan_out_responders);
        if max_responders > limits.max_fan_out_responders {
            return Err(RemoteRefusal::Query(QueryRefusal::TooManyFanOutTargets));
        }
        let policy = (self.operation_policy)(method)
            .ok_or(RemoteRefusal::Query(QueryRefusal::UnknownOperation))?;
        QueryWireKind::FanOutRead
            .check_operation(policy.mutability, policy.permission)
            .map_err(RemoteRefusal::Query)?;
        let arguments = EncodedArguments::encode(&arguments, self.wire_encoding)
            .map_err(map_envelope_encode_error)?;
        self.mesh
            .fan_out(FanOutOperation {
                peers: self.peers.clone(),
                protocol: self.protocol,
                schema_version: self.schema_version,
                method,
                arguments,
                options: self.options,
                max_responders,
            })
            .await
            .map(FanOutReadOutcome::decode)
    }
}

impl FanOutReadOutcome<EncodedReply> {
    /// The outcome of a read whose pool stopped before any peer was heard.
    pub(crate) fn unanswered(peers: &[NodeAid]) -> Self {
        Self {
            replies: Vec::new(),
            denials: Vec::new(),
            failures: peers
                .iter()
                .map(|peer| PeerReadFailure {
                    peer: peer.clone(),
                    error: RemoteCallError::Uncertain(RemoteUncertainty::PoolStopped),
                })
                .collect(),
            completeness: CollectionCompleteness::Complete,
        }
    }

    /// Decode every reply; one that does not decode becomes a failure of its peer alone.
    fn decode<Output: DeserializeOwned>(self) -> FanOutReadOutcome<Output> {
        let mut failures = self.failures;
        let replies = self
            .replies
            .into_iter()
            .filter_map(
                |ResponderReply { responder, output }| match output.decode() {
                    Ok(output) => Some(ResponderReply { responder, output }),
                    Err(cause) => {
                        failures.push(PeerReadFailure {
                            peer: responder.host.node,
                            error: RemoteCallError::Uncertain(RemoteUncertainty::Envelope(cause)),
                        });
                        None
                    }
                },
            )
            .collect();
        FanOutReadOutcome {
            replies,
            denials: self.denials,
            failures,
            completeness: self.completeness,
        }
    }
}

/// One fan-out read, with its arguments already encoded.
#[derive(Debug)]
pub(crate) struct FanOutOperation {
    pub(crate) peers: Box<[NodeAid]>,
    protocol: &'static str,
    schema_version: NonZeroU64,
    method: &'static str,
    arguments: EncodedArguments,
    options: FanOutReadOptions,
    max_responders: NonZeroUsize,
}

impl FanOutOperation {
    pub(crate) async fn run<Id: MeshIdentity>(
        self,
        mesh: &Arc<Mesh<Id>>,
    ) -> Result<FanOutReadOutcome<EncodedReply>, RemoteRefusal> {
        let Self {
            peers,
            protocol,
            schema_version,
            method,
            arguments,
            options,
            max_responders,
        } = self;
        if !mesh.assurance_matches() {
            return Err(RemoteRefusal::Assurance);
        }
        let mesh_limits = mesh.identity_ref().query_limits();
        let peer_count = u32::try_from(peers.len())
            .map_err(|_overflow| RemoteRefusal::Query(QueryRefusal::TooManyFanOutTargets))?;
        let mut permits = Arc::clone(mesh.outbound_queries_ref())
            .try_acquire_many_owned(peer_count)
            .map_err(|_exhausted| RemoteRefusal::QueryCapacity)?;
        let arguments = Arc::new(arguments);
        let deadline = bounded_deadline(options.timeout());
        let explicit_peers: Arc<BTreeSet<NodeAid>> = Arc::new(peers.iter().cloned().collect());
        let stages = peers
            .into_iter()
            .map(|peer| {
                let permit = permits.split(1).ok_or(RemoteRefusal::QueryCapacity)?;
                Ok(PeerStage::Resolve(Box::new(UnresolvedPeer {
                    context: PeerFanOutContext {
                        mesh: Arc::clone(mesh),
                        peer,
                        protocol,
                        schema_version,
                        method,
                        arguments: Arc::clone(&arguments),
                        options,
                        mesh_limits,
                        deadline,
                        explicit_peers: Arc::clone(&explicit_peers),
                    },
                    permit,
                })))
            })
            .collect::<Result<Vec<_>, RemoteRefusal>>()?;
        let collector = FanOutCollector::new(options.consolidation(), max_responders, mesh_limits);
        let targets = FanOutTargets {
            in_flight: explicit_peers.as_ref().clone(),
            explicit: explicit_peers,
            claimed: BTreeSet::new(),
        };
        Ok(collect_fan_out(stages, targets, collector).await)
    }
}

/// The nodes one fan-out read addresses, owned by the loop that joins its peers.
struct FanOutTargets {
    /// Requested peers that have not settled.
    in_flight: BTreeSet<NodeAid>,
    explicit: Arc<BTreeSet<NodeAid>>,
    /// Redirect targets that a requested peer already answers through.
    claimed: BTreeSet<NodeAid>,
}

impl FanOutTargets {
    /// Let `peer` answer through `target`, unless another peer does.
    fn claim(&mut self, peer: &NodeAid, target: &NodeAid) -> Result<(), QueryRefusal> {
        if target == peer {
            return Ok(());
        }
        if self.explicit.contains(target) || !self.claimed.insert(target.clone()) {
            return Err(QueryRefusal::DuplicateFanOutTarget);
        }
        Ok(())
    }
}

async fn collect_fan_out<Id: MeshIdentity>(
    stages: Vec<PeerStage<Id>>,
    mut targets: FanOutTargets,
    mut collector: FanOutCollector<EncodedReply>,
) -> FanOutReadOutcome<EncodedReply> {
    // One peer's panicking provider call fails that peer alone.
    let advance = |stage: PeerStage<Id>| AssertUnwindSafe(stage.advance()).catch_unwind();
    let mut running: FuturesUnordered<_> = stages.into_iter().map(advance).collect();
    let mut failures = Vec::new();
    let mut timing = FanOutTiming::WithinDeadline;
    let mut settled_early = FanOutDecision::Continue;

    while let Some(advanced) = running.next().await {
        let settled = match advanced {
            Ok(PeerProgress::Resolved(resolved)) => {
                match targets.claim(&resolved.context.peer, &resolved.route.resolved.target_node) {
                    Ok(()) => {
                        running.push(advance(PeerStage::Query(resolved)));
                        continue;
                    }
                    Err(refusal) => PeerTaskResult::Failed {
                        peer: resolved.context.peer,
                        error: RemoteCallError::Refused(RemoteRefusal::Query(refusal)),
                        timing: FanOutTiming::WithinDeadline,
                    },
                }
            }
            Ok(PeerProgress::Settled(settled)) => settled,
            Err(_panic) => continue,
        };
        match settled {
            PeerTaskResult::Outcome {
                peer,
                outcome,
                timing: peer_timing,
            } => {
                targets.in_flight.remove(&peer);
                if peer_timing == FanOutTiming::AnyPeerTimedOut {
                    timing = FanOutTiming::AnyPeerTimedOut;
                }
                if collector.ingest(outcome, running.len()) == FanOutDecision::SettleNow {
                    settled_early = FanOutDecision::SettleNow;
                    break;
                }
            }
            PeerTaskResult::Failed {
                peer,
                error,
                timing: peer_timing,
            } => {
                targets.in_flight.remove(&peer);
                if peer_timing == FanOutTiming::AnyPeerTimedOut {
                    timing = FanOutTiming::AnyPeerTimedOut;
                }
                failures.push(PeerReadFailure { peer, error });
            }
        }
    }
    if settled_early == FanOutDecision::Continue {
        for peer in targets.in_flight {
            failures.push(PeerReadFailure {
                peer,
                error: RemoteCallError::Uncertain(RemoteUncertainty::NoReply),
            });
        }
    }

    let termination = match timing {
        FanOutTiming::WithinDeadline => StreamTermination::Closed,
        FanOutTiming::AnyPeerTimedOut => StreamTermination::DeadlineExpired,
    };
    let collected = collector.finish(termination);
    FanOutReadOutcome {
        replies: collected.replies,
        denials: collected.denials,
        failures,
        completeness: collected.completeness,
    }
}

struct PeerFanOutContext<Id: MeshIdentity> {
    mesh: Arc<Mesh<Id>>,
    peer: NodeAid,
    protocol: &'static str,
    schema_version: NonZeroU64,
    method: &'static str,
    arguments: Arc<EncodedArguments>,
    options: FanOutReadOptions,
    mesh_limits: QueryLimits,
    deadline: Instant,
    explicit_peers: Arc<BTreeSet<NodeAid>>,
}

impl<Id: MeshIdentity> PeerFanOutContext<Id> {
    async fn resolve_direct_route(&self) -> Result<ResolvedRoute, PeerResolveFailure> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(PeerResolveFailure {
                error: RemoteCallError::Refused(RemoteRefusal::Unreachable),
                timing: FanOutTiming::AnyPeerTimedOut,
            });
        }
        let protocol = ProtocolName::try_from(Box::from(self.protocol)).map_err(|cause| {
            PeerResolveFailure {
                error: RemoteCallError::Refused(RemoteRefusal::Name {
                    field: "protocol",
                    cause,
                }),
                timing: FanOutTiming::WithinDeadline,
            }
        })?;
        let requirement = CompatibilityRequirement {
            deployment: self.mesh.identity_ref().deployment(),
            tenant: self.mesh.identity_ref().tenant(),
            wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
            protocol: &protocol,
            schema_version: self.schema_version,
        };
        let zenoh_timeout = remaining.saturating_add(Duration::from_secs(1));
        let resolved = match timeout_at(
            self.deadline,
            self.mesh
                .resolve_direct_target(&self.peer, &requirement, zenoh_timeout),
        )
        .await
        {
            Ok(Ok(resolved)) => resolved,
            Ok(Err(error)) => {
                return Err(PeerResolveFailure {
                    error,
                    timing: FanOutTiming::WithinDeadline,
                });
            }
            Err(_elapsed) => {
                return Err(PeerResolveFailure {
                    error: RemoteCallError::Refused(RemoteRefusal::Unreachable),
                    timing: FanOutTiming::AnyPeerTimedOut,
                });
            }
        };
        let send_key = match self.options.target() {
            FanOutTargetPolicy::AllMatching => actor_key(&resolved.node, self.protocol),
            FanOutTargetPolicy::AllComplete => {
                actor_complete_key(&resolved.node, self.protocol, &resolved.runtime)
            }
        }
        .map_err(|cause| PeerResolveFailure {
            error: RemoteCallError::Refused(RemoteRefusal::Key(cause)),
            timing: FanOutTiming::WithinDeadline,
        })?;
        Ok(ResolvedRoute {
            domain: RouteDomain::Mesh,
            delivery: Delivery::Mesh,
            target_node: resolved.node,
            host_runtime: resolved.runtime,
            target_epoch: resolved.target_epoch,
            forwarding: None,
            send_key,
            redirect_hops: resolved.redirect_hops,
        })
    }
}

struct PreparedPeerFanOut {
    send_key: QueryKey,
    binding: RequestBinding,
    validated: PreSendAuthority,
    protected: Vec<u8>,
    proof: Box<[u8]>,
}

const fn within_deadline_err(error: RemoteCallError) -> PeerResolveFailure {
    PeerResolveFailure {
        error,
        timing: FanOutTiming::WithinDeadline,
    }
}

/// Where one peer's query goes, and by what authority.
struct PeerRoute {
    resolved: ResolvedRoute,
    binding: RequestBinding,
    authority: Option<OwnedResponderAuthority>,
}

async fn authorize_peer_route<Id: MeshIdentity>(
    context: &PeerFanOutContext<Id>,
) -> Result<PeerRoute, PeerResolveFailure> {
    let mut resolved = context.resolve_direct_route().await?;
    if resolved.target_node != context.peer
        && context.explicit_peers.contains(&resolved.target_node)
    {
        return Err(within_deadline_err(RemoteCallError::Refused(
            RemoteRefusal::Query(QueryRefusal::DuplicateFanOutTarget),
        )));
    }

    let mut binding = build_preliminary_binding(
        &context.mesh,
        context.protocol,
        context.method,
        OperationPermission::Send,
        &resolved,
    )
    .map_err(within_deadline_err)?;
    let mut auth = context.mesh.identity_ref().responder_authority(&binding);
    if let Some(ref current_auth) = auth
        && check_cached_route(&context.mesh, &resolved, &binding, current_auth)
            == CachedRouteCheck::Refresh
    {
        context
            .mesh
            .invalidate_route(&binding.target.node, &binding.target.runtime, None);
        context
            .mesh
            .invalidate_redirect_hops(&resolved.redirect_hops);
        resolved = context.resolve_direct_route().await?;
        binding = build_preliminary_binding(
            &context.mesh,
            context.protocol,
            context.method,
            OperationPermission::Send,
            &resolved,
        )
        .map_err(within_deadline_err)?;
        auth = context.mesh.identity_ref().responder_authority(&binding);
        settle_refreshed_route(&context.mesh, &resolved, &binding, auth.as_ref())
            .map_err(within_deadline_err)?;
    }

    Ok(PeerRoute {
        resolved,
        binding,
        authority: auth,
    })
}

async fn prepare_peer_query<Id: MeshIdentity>(
    context: &PeerFanOutContext<Id>,
    peer_route: PeerRoute,
) -> Result<PreparedPeerFanOut, PeerResolveFailure> {
    let PeerRoute {
        resolved,
        mut binding,
        authority,
    } = peer_route;
    let validated = validate_pre_send_authority(
        &context.mesh,
        &binding,
        authority,
        context.options.expected_epoch(),
        QueryOperationKind::FanOutRead,
    )
    .map_err(within_deadline_err)?;

    binding.sequence = context
        .mesh
        .issue(&binding.target.runtime)
        .map_err(|cause| {
            within_deadline_err(RemoteCallError::Refused(RemoteRefusal::Sequence(cause)))
        })?;
    let directive = QueryWireDirective::FanOutRead {
        expected_epoch: validated.effective_expected,
    };
    let protected = context
        .arguments
        .request(&binding, directive)
        .map_err(|cause| {
            within_deadline_err(RemoteCallError::Refused(map_envelope_encode_error(cause)))
        })?;
    if protected.len() > context.mesh.limits_ref().input_bytes.get() {
        return Err(within_deadline_err(RemoteCallError::Refused(
            RemoteRefusal::WireLimits(json::Error::InputBytes),
        )));
    }
    let proof = context
        .mesh
        .identity_ref()
        .protect(ProtectionInput {
            protected: &protected,
            subject: ProofSubject::Request(&binding),
        })
        .await
        .map_err(|cause| {
            within_deadline_err(RemoteCallError::Protection(SharedError::new(cause)))
        })?;
    if let Err(cause) = check_wire_envelope(&protected, &proof, context.mesh.limits_ref()) {
        return Err(within_deadline_err(RemoteCallError::Refused(
            RemoteRefusal::WireLimits(cause),
        )));
    }

    Ok(PreparedPeerFanOut {
        send_key: resolved.send_key,
        binding,
        validated,
        protected,
        proof,
    })
}

fn map_peer_collection_result<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    peer: NodeAid,
    binding: &RequestBinding,
    collected: Result<CollectedQuery<EncodedReply>, QueryFinishError<RemoteUncertainty>>,
) -> PeerTaskResult {
    match collected {
        Ok(CollectedQuery::Read(read)) => PeerTaskResult::Outcome {
            peer,
            timing: if read.completeness == CollectionCompleteness::DeadlineExpired {
                FanOutTiming::AnyPeerTimedOut
            } else {
                FanOutTiming::WithinDeadline
            },
            outcome: PeerFanOutOutcome::Replied(read.replies),
        },
        Ok(CollectedQuery::Denied { responder, denial }) => PeerTaskResult::Outcome {
            peer,
            timing: FanOutTiming::WithinDeadline,
            outcome: PeerFanOutOutcome::Denied(ResponderDenial { responder, denial }),
        },
        // An overloaded peer answered: it fails alone, holds no responder slot and keeps its
        // cached route.
        Ok(CollectedQuery::Overloaded { .. }) => PeerTaskResult::Failed {
            peer,
            error: RemoteCallError::Overloaded,
            timing: FanOutTiming::WithinDeadline,
        },
        Ok(CollectedQuery::Command(_)) => PeerTaskResult::Failed {
            peer,
            error: RemoteCallError::Uncertain(RemoteUncertainty::NoReply),
            timing: FanOutTiming::WithinDeadline,
        },
        Err(error) => {
            let timing = if matches!(
                error,
                QueryFinishError::NoVerifiedReply {
                    termination: StreamTermination::DeadlineExpired,
                    ..
                } | QueryFinishError::IncompleteStream {
                    termination: StreamTermination::DeadlineExpired,
                    ..
                }
            ) {
                FanOutTiming::AnyPeerTimedOut
            } else {
                FanOutTiming::WithinDeadline
            };
            PeerTaskResult::Failed {
                peer,
                error: finish_error_to_call_error(mesh, binding, error),
                timing,
            }
        }
    }
}

/// One peer whose route resolved; the query waits until its target is claimed.
struct ResolvedPeer<Id: MeshIdentity> {
    context: PeerFanOutContext<Id>,
    route: PeerRoute,
    permit: OwnedSemaphorePermit,
}

/// One peer whose route is still to be resolved.
struct UnresolvedPeer<Id: MeshIdentity> {
    context: PeerFanOutContext<Id>,
    permit: OwnedSemaphorePermit,
}

/// What one peer's read does next.
enum PeerStage<Id: MeshIdentity> {
    Resolve(Box<UnresolvedPeer<Id>>),
    Query(Box<ResolvedPeer<Id>>),
}

/// How far one stage took its peer.
enum PeerProgress<Id: MeshIdentity> {
    Resolved(Box<ResolvedPeer<Id>>),
    Settled(PeerTaskResult),
}

impl<Id: MeshIdentity> PeerStage<Id> {
    async fn advance(self) -> PeerProgress<Id> {
        match self {
            Self::Resolve(unresolved) => {
                let UnresolvedPeer { context, permit } = *unresolved;
                match authorize_peer_route(&context).await {
                    Ok(route) => PeerProgress::Resolved(Box::new(ResolvedPeer {
                        context,
                        route,
                        permit,
                    })),
                    Err(failure) => PeerProgress::Settled(PeerTaskResult::Failed {
                        peer: context.peer,
                        error: failure.error,
                        timing: failure.timing,
                    }),
                }
            }
            Self::Query(resolved) => PeerProgress::Settled(run_peer_query(*resolved).await),
        }
    }
}

async fn run_peer_query<Id: MeshIdentity>(resolved: ResolvedPeer<Id>) -> PeerTaskResult {
    let ResolvedPeer {
        context,
        route,
        permit,
    } = resolved;
    let prepared = match prepare_peer_query(&context, route).await {
        Ok(prepared) => prepared,
        Err(failure) => {
            drop(permit);
            return PeerTaskResult::Failed {
                peer: context.peer,
                error: failure.error,
                timing: failure.timing,
            };
        }
    };
    let remaining = context.deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        drop(permit);
        return PeerTaskResult::Failed {
            peer: context.peer,
            error: RemoteCallError::Refused(RemoteRefusal::Unreachable),
            timing: FanOutTiming::AnyPeerTimedOut,
        };
    }
    let zenoh_timeout = remaining.saturating_add(Duration::from_secs(1));
    let replies = match context
        .mesh
        .session_ref()
        .native()
        .get(String::from(prepared.send_key))
        .payload(prepared.protected)
        .attachment(prepared.proof.into_vec())
        .target(map_target_policy(
            context.options.target().into_target_policy(),
        ))
        .consolidation(ConsolidationMode::None)
        .congestion_control(CongestionControl::Drop)
        .timeout(zenoh_timeout)
        .await
    {
        Ok(replies) => replies,
        Err(cause) => {
            drop(permit);
            return PeerTaskResult::Failed {
                peer: context.peer,
                error: RemoteCallError::Refused(RemoteRefusal::Transport(cause)),
                timing: FanOutTiming::WithinDeadline,
            };
        }
    };

    let collector = ReplyCollector::read(context.options.consolidation(), context.mesh_limits);
    let reply_context = ReplyCollectionContext {
        mesh: &context.mesh,
        binding: &prepared.binding,
        authority_source: prepared.validated.source,
        effective_expected: prepared.validated.effective_expected,
        deadline: context.deadline,
    };
    let collected =
        collect_replies(&reply_context, ReplyStream::Transport(replies), collector).await;
    drop(permit);
    map_peer_collection_result(&context.mesh, context.peer, &prepared.binding, collected)
}

impl fmt::Debug for FanOutCaller {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FanOutCaller")
            .field("peers", &self.peers)
            .field("protocol", &self.protocol)
            .field("schema_version", &self.schema_version)
            .field("options", &self.options)
            .field("wire_encoding", &self.wire_encoding)
            .finish_non_exhaustive()
    }
}
