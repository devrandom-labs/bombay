//! Pure `sans-IO` distributed query modes, reply-stream consolidation, bounds,
//! responder-grant verification, and wire directive codecs (`QUERY-01..06`).
//!
//! Callers at untrusted ingress boundaries must validate raw buffers with
//! [`super::json::check`] before calling any Serde-backed decoder in this
//! module so input byte length, token length, parser states, and nesting depth
//! are bounded prior to deserialization.

mod codec;
mod collector;
mod fan_out_collector;

use core::fmt;
use core::num::NonZeroUsize;

use serde::{Deserialize, Serialize};

use crate::domain::auth::{
    ActorHost, AuthorityTime, AuthorizationRefusal, HostingGrant, IssuerAuthority, NodeAid,
    OperationPermission, RequestBinding, RuntimeSessionId,
};
pub use crate::domain::durable::HostingEpoch as OwnershipEpoch;

pub use codec::{
    AcceptedReplyFrame, CommittedFraming, CommittedReplyFrame, DecodedReplyFrame,
    OverloadedReplyFrame, QueryCodecError, QueryWireDirective, ReplyMilestoneKind,
    WireExpectedEpoch, WireQueryDirective, WireResponderGrant, decode_query_directive,
    decode_reply_frame, decode_responder_grant, encode_query_directive, encode_responder_grant,
};
pub use collector::{
    AcceptedMilestone, CollectedCommand, CollectedQuery, CollectedRead, CollectionCompleteness,
    CollectorDecision, QueryCollectionError, QueryFinishError, ReplyCollector, ReplyObservation,
    ResponderDenial, ResponderReply, StreamTermination, VerifiedReplyFrame,
};
pub use fan_out_collector::{CollectedFanOut, FanOutCollector, FanOutDecision, PeerFanOutOutcome};

/// Whether an actor operation may mutate state or is strictly read-only (`QUERY-01`).
#[must_use]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum OperationMutability {
    /// Pure read-only observation (`&self` with `OperationPermission::Send`).
    ReadOnly,
    /// Mutating or lifecycle command (`&mut self`, `Stop`, or `Administer`). Fail-closed default.
    #[default]
    Mutating,
}

/// Transport-agnostic query target selection mapped 1:1 to Zenoh `QueryTarget` in Layer 3 (`QUERY-02`).
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueryTargetPolicy {
    /// Single concrete best-matching target (`QueryTarget::BestMatching`).
    SingleBestMatching,
    /// Explicit fan-out across all matching read responders (`QueryTarget::All`).
    AllMatching,
    /// Explicit fan-out across all matching complete read responders (`QueryTarget::AllComplete`).
    AllComplete,
}

/// Target selection valid exclusively for explicit fan-out read queries (`QUERY-01`, `QUERY-02`).
///
/// Mutating commands cannot hold or construct this type.
#[must_use]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum FanOutTargetPolicy {
    #[default]
    AllMatching,
    AllComplete,
}

impl FanOutTargetPolicy {
    /// Lift this fan-out target into the general transport target policy.
    pub const fn into_target_policy(self) -> QueryTargetPolicy {
        match self {
            Self::AllMatching => QueryTargetPolicy::AllMatching,
            Self::AllComplete => QueryTargetPolicy::AllComplete,
        }
    }
}

/// Whether a single-target command streams an `Accepted` milestone before `Committed` (`QUERY-03`).
#[must_use]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MilestoneMode {
    /// Emit only the terminal `Committed` (or `Denied`) reply.
    #[default]
    FinalOnly,
    /// Emit an authenticated `Accepted` milestone upon admission, followed by `Committed`.
    AcceptedAndCommitted,
}

/// Bombay-owned post-verification consolidation policy for idempotent read queries (`QUERY-03`).
///
/// Transport-layer consolidation is always `ConsolidationMode::None` on the wire so milestones
/// cannot overwrite one another and unverified spoofed samples cannot eclipse signed replies.
#[must_use]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ReadConsolidation {
    /// Preserve every verified read reply up to configured bounds without collapsing.
    None,
    /// Keep the latest verified reply per distinct responder `(NodeAid, RuntimeSessionId, generation)`
    /// replacing when `responder.epoch >= existing.epoch` (`None < Some(1) < Some(2)`,
    /// last-observed-wins within the same epoch). Never collapses distinct responders.
    #[default]
    LatestByResponder,
    /// Settle immediately on the first verified, grant-authorized read reply.
    FirstVerified,
}

/// Complete reply consolidation policy derived from [`QueryKind`] (`QUERY-03`).
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplyConsolidationPolicy {
    /// Commands never drop milestones: `Accepted` and `Committed` are both preserved.
    PreserveMilestones,
    /// Idempotent reads apply Bombay-owned consolidation after proof and grant verification.
    Read(ReadConsolidation),
}

/// Duplicate or overlapping responder policy for single-target commands (`QUERY-02`).
#[must_use]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DuplicateResponderPolicy {
    /// Settle upon the first verified, grant-authorized terminal reply while still aborting
    /// on any duplicate/conflicting responder observed during milestone streaming before
    /// terminal settlement. Immune to rogue hold-open stalls.
    #[default]
    FirstAuthoritative,
    /// Drain remaining replies until stream close (bounded by [`QueryLimits::max_replies_per_query`])
    /// and abort with [`QueryCollectionError::DuplicateResponder`] or
    /// [`QueryCollectionError::DuplicateTerminalReply`] if overlapping owners answer.
    RefuseConflict,
}

/// Wire discriminator for query kind (`QUERY-01`).
#[must_use]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryWireKind {
    #[default]
    Command,
    Read,
    FanOutRead,
}

/// Closed classification of distributed query modes (`QUERY-01`, `QUERY-02`, `QUERY-03`).
///
/// Mutating commands are structurally restricted to [`QueryKind::Command`]
/// ([`QueryTargetPolicy::SingleBestMatching`], [`ReplyConsolidationPolicy::PreserveMilestones`]).
/// Fan-out is representable only via [`QueryKind::FanOutRead`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueryKind {
    Command {
        milestones: MilestoneMode,
        duplicates: DuplicateResponderPolicy,
    },
    Read {
        consolidation: ReadConsolidation,
    },
    FanOutRead {
        target: FanOutTargetPolicy,
        consolidation: ReadConsolidation,
        max_responders: NonZeroUsize,
    },
}

impl QueryKind {
    /// Standard single-target command (`FinalOnly`, `FirstAuthoritative`).
    pub const fn command() -> Self {
        Self::Command {
            milestones: MilestoneMode::FinalOnly,
            duplicates: DuplicateResponderPolicy::FirstAuthoritative,
        }
    }

    /// Single-target command with `Accepted -> Committed` milestone streaming.
    pub const fn command_with_milestones(duplicates: DuplicateResponderPolicy) -> Self {
        Self::Command {
            milestones: MilestoneMode::AcceptedAndCommitted,
            duplicates,
        }
    }

    /// Single-target idempotent read query.
    pub const fn read(consolidation: ReadConsolidation) -> Self {
        Self::Read { consolidation }
    }

    /// Explicit bounded fan-out read query.
    pub const fn fan_out_read(
        target: FanOutTargetPolicy,
        consolidation: ReadConsolidation,
        max_responders: NonZeroUsize,
    ) -> Self {
        Self::FanOutRead {
            target,
            consolidation,
            max_responders,
        }
    }

    /// Transport-agnostic query target selection derived from this mode.
    pub const fn target_policy(self) -> QueryTargetPolicy {
        match self {
            Self::Command { .. } | Self::Read { .. } => QueryTargetPolicy::SingleBestMatching,
            Self::FanOutRead { target, .. } => target.into_target_policy(),
        }
    }

    /// Reply consolidation policy derived from this mode.
    pub const fn consolidation_policy(self) -> ReplyConsolidationPolicy {
        match self {
            Self::Command { .. } => ReplyConsolidationPolicy::PreserveMilestones,
            Self::Read { consolidation } | Self::FanOutRead { consolidation, .. } => {
                ReplyConsolidationPolicy::Read(consolidation)
            }
        }
    }

    /// Wire discriminator corresponding to this mode.
    pub const fn wire_kind(self) -> QueryWireKind {
        match self {
            Self::Command { .. } => QueryWireKind::Command,
            Self::Read { .. } => QueryWireKind::Read,
            Self::FanOutRead { .. } => QueryWireKind::FanOutRead,
        }
    }

    /// Enforce `QUERY-01` operation compatibility (fail-closed: `Stop`,
    /// `Administer`, `Publish`, and `Subscribe` are always treated as
    /// [`OperationMutability::Mutating`] regardless of declared receiver;
    /// topic permissions `Publish` and `Subscribe` are additionally rejected
    /// fail-closed at the Layer 3 RPC envelope and `RemoteCaller` boundaries).
    ///
    /// # Errors
    /// Returns [`QueryRefusal::MutatingReadForbidden`] or
    /// [`QueryRefusal::MutatingFanOutForbidden`] when a mutating or lifecycle operation
    /// is attempted under a read or fan-out query mode.
    pub const fn check_operation(
        self,
        mutability: OperationMutability,
        permission: OperationPermission,
    ) -> Result<(), QueryRefusal> {
        self.wire_kind().check_operation(mutability, permission)
    }
}

impl QueryWireKind {
    /// Enforce `QUERY-01` operation compatibility for this wire query kind.
    ///
    /// # Errors
    /// Returns [`QueryRefusal::MutatingReadForbidden`] or
    /// [`QueryRefusal::MutatingFanOutForbidden`] when a mutating or lifecycle operation
    /// is attempted under a read or fan-out query kind.
    pub const fn check_operation(
        self,
        mutability: OperationMutability,
        permission: OperationPermission,
    ) -> Result<(), QueryRefusal> {
        let effective = match (mutability, permission) {
            (OperationMutability::ReadOnly, OperationPermission::Send) => {
                OperationMutability::ReadOnly
            }
            _ => OperationMutability::Mutating,
        };
        match (self, effective) {
            (Self::Command, _) | (Self::Read | Self::FanOutRead, OperationMutability::ReadOnly) => {
                Ok(())
            }
            (Self::Read, OperationMutability::Mutating) => Err(QueryRefusal::MutatingReadForbidden),
            (Self::FanOutRead, OperationMutability::Mutating) => {
                Err(QueryRefusal::MutatingFanOutForbidden)
            }
        }
    }
}

/// Validated bounds on concurrent outbound queries, inspected replies per query,
/// and distinct fan-out responders (`QUERY-04`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct QueryLimits {
    /// Maximum concurrent outbound queries active on one mesh node.
    pub max_concurrent_queries: NonZeroUsize,
    /// Maximum raw replies inspected (verified or invalid) per query before aborting.
    pub max_replies_per_query: NonZeroUsize,
    /// Maximum distinct responders targeted or retained for one explicit fan-out read query.
    pub max_fan_out_responders: NonZeroUsize,
}

impl QueryLimits {
    /// Standard caller query bounds: 64 concurrent queries, 64 inspected replies per query,
    /// and 32 fan-out responders.
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            max_concurrent_queries: const { NonZeroUsize::new(64).expect("positive") },
            max_replies_per_query: const { NonZeroUsize::new(64).expect("positive") },
            max_fan_out_responders: const { NonZeroUsize::new(32).expect("positive") },
        }
    }
}

impl Default for QueryLimits {
    fn default() -> Self {
        Self::standard()
    }
}

/// Expected ownership epoch constraint for single-target commands (`QUERY-06`).
///
/// Commands never permit fuzzy lower-bound epochs (`AtLeast` is unrepresentable here).
#[must_use]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum CommandExpectedEpoch {
    #[default]
    Any,
    Exact(OwnershipEpoch),
}

/// Expected ownership epoch constraint for reads and generic callers (`QUERY-06`).
#[must_use]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ExpectedEpoch {
    #[default]
    Any,
    Exact(OwnershipEpoch),
    AtLeast(OwnershipEpoch),
}

impl ExpectedEpoch {
    /// Check whether `offered` satisfies this epoch constraint.
    #[must_use]
    pub const fn matches(self, offered: OwnershipEpoch) -> bool {
        match self {
            Self::Any => true,
            Self::Exact(expected) => offered.get().get() == expected.get().get(),
            Self::AtLeast(min) => offered.get().get() >= min.get().get(),
        }
    }

    /// Check an optional offered epoch (`Any` accepts `None`; `Exact` and `AtLeast` reject `None`).
    #[must_use]
    pub const fn matches_option(self, offered: Option<OwnershipEpoch>) -> bool {
        match (self, offered) {
            (Self::Any, _) => true,
            (Self::Exact(_) | Self::AtLeast(_), None) => false,
            (expected, Some(epoch)) => expected.matches(epoch),
        }
    }

    /// Narrow to a command-safe epoch constraint (rejecting `AtLeast` pre-send).
    ///
    /// # Errors
    /// Returns [`QueryRefusal::CommandRequiresExactEpoch`] for [`ExpectedEpoch::AtLeast`].
    pub const fn into_command_epoch(self) -> Result<CommandExpectedEpoch, QueryRefusal> {
        match self {
            Self::Any => Ok(CommandExpectedEpoch::Any),
            Self::Exact(epoch) => Ok(CommandExpectedEpoch::Exact(epoch)),
            Self::AtLeast(_) => Err(QueryRefusal::CommandRequiresExactEpoch),
        }
    }
}

impl From<CommandExpectedEpoch> for ExpectedEpoch {
    fn from(epoch: CommandExpectedEpoch) -> Self {
        match epoch {
            CommandExpectedEpoch::Any => Self::Any,
            CommandExpectedEpoch::Exact(value) => Self::Exact(value),
        }
    }
}

/// Ordered key identifying one concrete actor host responder for bounded consolidation maps.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct ResponderKey {
    pub node: NodeAid,
    pub runtime: RuntimeSessionId,
    pub generation: u64,
}

impl From<&ActorHost> for ResponderKey {
    fn from(host: &ActorHost) -> Self {
        Self {
            node: host.node.clone(),
            runtime: host.runtime.clone(),
            generation: host.generation,
        }
    }
}

/// Responder identity and optional ownership epoch bound to a signed reply (`QUERY-06`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResponderIdentity {
    pub host: ActorHost,
    pub epoch: Option<OwnershipEpoch>,
}

impl ResponderIdentity {
    /// Extract the ordered host key for this responder.
    #[must_use]
    pub fn key(&self) -> ResponderKey {
        ResponderKey::from(&self.host)
    }
}

/// Owned authority snapshot returned by a caller's identity authority lookup (`QUERY-06`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OwnedResponderAuthority {
    pub hosting: HostingGrant,
    pub controller: IssuerAuthority,
    /// Authoritative ownership epoch known to local placement/identity authority, if fenced.
    /// Prevents compromised responders from self-asserting a forged epoch on the wire.
    pub authoritative_epoch: Option<OwnershipEpoch>,
}

/// Borrowed local authority view supplied to [`verify_responder_grant`] and
/// [`verify_denial_responder_grant`].
#[derive(Clone, Debug)]
pub struct ResponderGrantAuthority<'a> {
    pub hosting: &'a HostingGrant,
    pub controller: IssuerAuthority,
    pub now: AuthorityTime,
    /// Expiry bound from the verified reply/denial `EvidenceClaims::expires_at`.
    pub evidence_expires_at: AuthorityTime,
    /// Authoritative ownership epoch known to local placement/identity authority, if fenced.
    pub authoritative_epoch: Option<OwnershipEpoch>,
    pub expected_epoch: ExpectedEpoch,
}

/// Why a cryptographically verified reply's responder was not authorized (`QUERY-06`).
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResponderGrantRefusal {
    /// Reply's responder `(node, runtime, generation)` does not match the request's bound target.
    WrongResponder,
    /// Local `HostingGrant` does not authorize the deployment, actor, or host, controller is revoked,
    /// or no provider authority was configured in `DeploymentMode::Production`.
    UnauthorizedHost,
    /// Local `HostingGrant` has expired (`now >= hosting.expires_at`).
    GrantExpired,
    /// Verified reply/denial `EvidenceClaims` has expired (`now >= evidence_expires_at`).
    EvidenceExpired,
    /// Controller authority revision rotated past `hosting.controller_revision`.
    StaleControllerRevision,
    /// Expected or authoritative fenced epoch was required, but the reply or local authority carried no epoch.
    MissingEpoch,
    /// Responder's claimed epoch or authoritative epoch failed the epoch constraint.
    EpochMismatch {
        expected: ExpectedEpoch,
        offered: OwnershipEpoch,
    },
}

impl fmt::Display for ResponderGrantRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongResponder => {
                formatter.write_str("reply responder does not match request target")
            }
            Self::UnauthorizedHost => {
                formatter.write_str("responder host is not authorized for this actor")
            }
            Self::GrantExpired => formatter.write_str("responder hosting grant has expired"),
            Self::EvidenceExpired => formatter.write_str("responder reply evidence has expired"),
            Self::StaleControllerRevision => {
                formatter.write_str("responder hosting grant has a stale controller revision")
            }
            Self::MissingEpoch => {
                formatter.write_str("fenced reply or local authority is missing an ownership epoch")
            }
            Self::EpochMismatch { .. } => {
                formatter.write_str("responder ownership epoch does not match authority constraint")
            }
        }
    }
}

impl std::error::Error for ResponderGrantRefusal {}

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

/// Verify that a cryptographically verified `AuthorizationDenial` reply comes from a
/// responder authorized for the exact actor and epoch (`QUERY-06`).
///
/// # Errors
/// Returns [`ResponderGrantRefusal`] in symmetric precedence order:
/// 1. `authority.now >= authority.evidence_expires_at` (`EvidenceExpired`),
/// 2. `authority.hosting.authorize(...)` (`UnauthorizedHost` / `GrantExpired` / `StaleControllerRevision`),
/// 3. Non-`Any` `expected_epoch` requiring a matching `authoritative_epoch` (`MissingEpoch` / `EpochMismatch`).
#[must_use = "handle the denial responder grant verification decision"]
pub fn verify_denial_responder_grant(
    request: &RequestBinding,
    authority: &ResponderGrantAuthority<'_>,
) -> Result<(), ResponderGrantRefusal> {
    if authority.now >= authority.evidence_expires_at {
        return Err(ResponderGrantRefusal::EvidenceExpired);
    }
    authority
        .hosting
        .authorize(request, &authority.controller, authority.now)
        .map_err(map_hosting_refusal)?;
    if authority.expected_epoch != ExpectedEpoch::Any {
        let auth_epoch = authority
            .authoritative_epoch
            .ok_or(ResponderGrantRefusal::MissingEpoch)?;
        if !authority.expected_epoch.matches(auth_epoch) {
            return Err(ResponderGrantRefusal::EpochMismatch {
                expected: authority.expected_epoch,
                offered: auth_epoch,
            });
        }
    }
    Ok(())
}

/// Verify that a cryptographically verified `Accepted` or `Committed` reply comes from a
/// responder holding valid [`HostingGrant`], fresh `EvidenceClaims`, and authoritative
/// [`OwnershipEpoch`] (`QUERY-06`).
///
/// # Errors
/// Returns [`ResponderGrantRefusal`] in exact symmetric precedence order:
/// 1. `responder.host != request.target` (`WrongResponder`),
/// 2. `authority.now >= authority.evidence_expires_at` (`EvidenceExpired`),
/// 3. `authority.hosting.authorize(...)` (`UnauthorizedHost` / `GrantExpired` / `StaleControllerRevision`),
/// 4. Authoritative epoch fencing: whenever `expected_epoch != Any`, `authoritative_epoch` must be
///    `Some(auth_epoch)` satisfying `expected_epoch`; whenever `authoritative_epoch` is `Some(auth_epoch)`,
///    `responder.epoch` must equal `Some(auth_epoch)`.
#[must_use = "handle the responder grant verification decision"]
pub fn verify_responder_grant(
    request: &RequestBinding,
    responder: &ResponderIdentity,
    authority: &ResponderGrantAuthority<'_>,
) -> Result<(), ResponderGrantRefusal> {
    if responder.host != request.target {
        return Err(ResponderGrantRefusal::WrongResponder);
    }
    verify_denial_responder_grant(request, authority)?;
    if let Some(auth_epoch) = authority.authoritative_epoch {
        let offered = responder.epoch.ok_or(ResponderGrantRefusal::MissingEpoch)?;
        if offered != auth_epoch {
            return Err(ResponderGrantRefusal::EpochMismatch {
                expected: ExpectedEpoch::Exact(auth_epoch),
                offered,
            });
        }
    }
    Ok(())
}

/// Why a query could not be configured or started pre-send (`QUERY-01`, `QUERY-04`).
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueryRefusal {
    UnknownOperation,
    MutatingReadForbidden,
    MutatingFanOutForbidden,
    CommandRequiresExactEpoch,
    EmptyFanOutTargets,
    TooManyFanOutTargets,
    DuplicateFanOutTarget,
}

impl fmt::Display for QueryRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownOperation => formatter.write_str("operation is not declared on actor"),
            Self::MutatingReadForbidden => {
                formatter.write_str("mutating or lifecycle operation cannot use read query mode")
            }
            Self::MutatingFanOutForbidden => {
                formatter.write_str("mutating or lifecycle operation cannot use fan-out query mode")
            }
            Self::CommandRequiresExactEpoch => {
                formatter.write_str("single-target command requires Any or Exact expected epoch")
            }
            Self::EmptyFanOutTargets => {
                formatter.write_str("fan-out read requires at least one target peer")
            }
            Self::TooManyFanOutTargets => {
                formatter.write_str("fan-out targets exceed configured responder limit")
            }
            Self::DuplicateFanOutTarget => {
                formatter.write_str("fan-out targets contain duplicate peer nodes")
            }
        }
    }
}

impl std::error::Error for QueryRefusal {}
