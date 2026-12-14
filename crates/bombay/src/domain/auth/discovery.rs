//! Pure `sans-IO` AID-anchored discovery advertisements, compatibility policy,
//! and bounded [`RouteCache`] state machine (`DISC-01, 03..06, 08`).

use core::cmp::Ordering;
use core::fmt;
use core::num::{NonZeroU64, NonZeroUsize};
use std::collections::{BTreeMap, VecDeque};

use super::{AuthorityTime, DeploymentId, NodeAid, ProtocolName, RuntimeSessionId, TenantId};

/// Maximum UTF-8 byte length of one concrete advertisement endpoint string.
///
/// Holds concrete slash-separated mesh route keys (e.g.
/// `bombay/v1/<deployment>/<node>`, `<= 523` bytes) or concrete slash-separated
/// locators without `//`, `?`, `#`, or `*`.
pub const MAX_ADVERTISEMENT_ENDPOINT_BYTES: usize = 1_024;

/// Maximum retired runtimes retained per node slot (bounded FIFO).
pub const MAX_RETIRED_RUNTIMES_PER_NODE: usize = 16;

/// Why a concrete slash-separated segment string (query key or advertisement
/// endpoint) was refused.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConcreteSegmentError {
    /// The string exceeds its UTF-8 byte limit.
    TooLong,
    /// The string is empty or contains an empty segment.
    EmptySegment,
    /// A segment is `.` or `..`.
    TraversalSegment,
    /// A segment contains `*`.
    Wildcard,
    /// A segment starts with `@` or contains `$`, `?`, `#`, or a control character.
    ReservedCharacter,
}

impl fmt::Display for ConcreteSegmentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::TooLong => "concrete segment path exceeds its byte limit",
            Self::EmptySegment => "concrete segment path contains an empty segment",
            Self::TraversalSegment => "concrete segment path contains a traversal segment",
            Self::Wildcard => "concrete segment path contains a wildcard",
            Self::ReservedCharacter => "concrete segment path contains a reserved character",
        })
    }
}

impl std::error::Error for ConcreteSegmentError {}

/// Validate a non-empty slash-separated concrete segment string against
/// `max_bytes`, traversal segments, wildcards, and reserved transport characters.
///
/// Shared by both [`AdvertisementEndpoint`] and `domain::wire::key::QueryKey`.
///
/// # Errors
/// Checks `max_bytes` first, then reports the first invalid segment.
pub fn validate_concrete_segments(
    text: &str,
    max_bytes: usize,
) -> Result<(), ConcreteSegmentError> {
    if text.len() > max_bytes {
        return Err(ConcreteSegmentError::TooLong);
    }
    for segment in text.split('/') {
        if segment.is_empty() {
            return Err(ConcreteSegmentError::EmptySegment);
        }
        if matches!(segment, "." | "..") {
            return Err(ConcreteSegmentError::TraversalSegment);
        }
        if segment.contains('*') {
            return Err(ConcreteSegmentError::Wildcard);
        }
        if segment.starts_with('@')
            || segment.contains(['$', '?', '#'])
            || segment.chars().any(char::is_control)
        {
            return Err(ConcreteSegmentError::ReservedCharacter);
        }
    }
    Ok(())
}

/// Monotonic epoch discipline for one node's discovery advertisements and withdrawals.
///
/// Ordered so `Volatile < Fenced(1) < Fenced(2) < ...`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd)]
pub enum DiscoveryEpoch {
    /// Volatile node without persistent cross-restart epoch storage.
    #[default]
    Volatile,
    /// Monotonically advancing hosting/ownership epoch across restarts.
    Fenced(NonZeroU64),
}

/// Monotonic freshness coordinate for advertisements and withdrawals of one node.
///
/// Ordered lexicographically by `(epoch, sequence)`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct AdvertisementVersion {
    pub epoch: DiscoveryEpoch,
    pub sequence: u64,
}

impl AdvertisementVersion {
    /// Advance `sequence` by one within the same epoch, returning `None` at `u64::MAX`.
    #[must_use]
    pub const fn next_sequence(self) -> Option<Self> {
        match self.sequence.checked_add(1) {
            Some(sequence) => Some(Self {
                epoch: self.epoch,
                sequence,
            }),
            None => None,
        }
    }
}

/// Validated non-empty concrete route-key / locator endpoint in a [`NodeAdvertisement`].
///
/// Endpoints are non-authoritative metadata; callers derive send keys from
/// `(deployment, node, protocol)` and verify that `node_key(deployment, node)`
/// is present in `endpoints`.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct AdvertisementEndpoint(Box<str>);

impl AdvertisementEndpoint {
    /// Borrow the validated endpoint text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<&str> for AdvertisementEndpoint {
    type Error = ConcreteSegmentError;

    fn try_from(text: &str) -> Result<Self, Self::Error> {
        validate_concrete_segments(text, MAX_ADVERTISEMENT_ENDPOINT_BYTES)?;
        Ok(Self(text.into()))
    }
}

impl TryFrom<Box<str>> for AdvertisementEndpoint {
    type Error = ConcreteSegmentError;

    fn try_from(text: Box<str>) -> Result<Self, Self::Error> {
        validate_concrete_segments(&text, MAX_ADVERTISEMENT_ENDPOINT_BYTES)?;
        Ok(Self(text))
    }
}

impl fmt::Display for AdvertisementEndpoint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Whether a direct node advertises two-hop gateway forwarding capability (`DISC-03`).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ForwardingSupport {
    #[default]
    Disabled,
    Enabled,
}

/// One exposed actor protocol and its non-zero wire schema version advertised by a node.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct AdvertisedProtocol {
    pub protocol: ProtocolName,
    pub schema_version: NonZeroU64,
}

/// Validated bounds enforced when constructing or decoding a [`NodeAdvertisement`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AdvertisementLimits {
    pub max_protocols: NonZeroUsize,
    pub max_endpoints: NonZeroUsize,
}

impl AdvertisementLimits {
    /// Standard advertisement bounds: at most 64 protocols and 16 endpoints.
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            max_protocols: const { NonZeroUsize::new(64).expect("positive protocol limit") },
            max_endpoints: const { NonZeroUsize::new(16).expect("positive endpoint limit") },
        }
    }
}

impl Default for AdvertisementLimits {
    fn default() -> Self {
        Self::standard()
    }
}

/// Why a [`NodeAdvertisement`] could not be constructed.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdvertisementError {
    /// A direct advertisement must include at least one concrete endpoint.
    EmptyEndpoints,
    /// Endpoint count exceeds `AdvertisementLimits::max_endpoints`.
    TooManyEndpoints,
    /// Two identical endpoints were supplied.
    DuplicateEndpoint,
    /// Protocol count exceeds `AdvertisementLimits::max_protocols`.
    TooManyProtocols,
    /// Two entries declared the same [`ProtocolName`].
    DuplicateProtocol,
    /// A redirect advertisement cannot redirect a node to itself.
    SelfRedirect,
}

impl fmt::Display for AdvertisementError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::EmptyEndpoints => "direct advertisement requires at least one endpoint",
            Self::TooManyEndpoints => "advertisement exceeds endpoint limit",
            Self::DuplicateEndpoint => "advertisement contains duplicate endpoint",
            Self::TooManyProtocols => "advertisement exceeds protocol limit",
            Self::DuplicateProtocol => "advertisement contains duplicate protocol name",
            Self::SelfRedirect => "redirect advertisement cannot target its own node",
        })
    }
}

impl std::error::Error for AdvertisementError {}

/// Unvalidated route input supplied to [`NodeAdvertisement::new`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AdvertisementRouteInput {
    Direct {
        endpoints: Vec<AdvertisementEndpoint>,
        protocols: Vec<AdvertisedProtocol>,
        forwarding: ForwardingSupport,
    },
    Redirect {
        target: NodeAid,
    },
}

/// Validated direct hosting endpoints, protocols (unique by `ProtocolName`,
/// sorted), and forwarding capability.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirectRoute {
    endpoints: Box<[AdvertisementEndpoint]>,
    protocols: Box<[AdvertisedProtocol]>,
    forwarding: ForwardingSupport,
}

impl DirectRoute {
    /// Borrow the sorted, unique concrete endpoints.
    #[must_use]
    pub fn endpoints(&self) -> &[AdvertisementEndpoint] {
        &self.endpoints
    }

    /// Borrow the sorted, unique advertised protocols.
    #[must_use]
    pub fn protocols(&self) -> &[AdvertisedProtocol] {
        &self.protocols
    }

    /// Whether this node advertises gateway forwarding capability.
    #[must_use]
    pub const fn forwarding(&self) -> ForwardingSupport {
        self.forwarding
    }
}

/// Validated route carried by a [`NodeAdvertisement`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AdvertisementRoute {
    Direct(DirectRoute),
    /// Non-authoritative hint redirecting callers to another node AID
    /// (guaranteed `target != node`).
    Redirect {
        target: NodeAid,
    },
}

/// Unvalidated constructor input for [`NodeAdvertisement::new`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NodeAdvertisementInput {
    pub deployment: DeploymentId,
    pub tenant: TenantId,
    pub node: NodeAid,
    pub runtime: RuntimeSessionId,
    pub version: AdvertisementVersion,
    /// Advertised RPC call wire version (distinct from the discovery envelope codec version).
    pub wire_version: NonZeroU64,
    pub route: AdvertisementRouteInput,
    pub ttl_millis: NonZeroU64,
    pub expires_at: AuthorityTime,
}

/// Validated, immutable, AID-anchored discovery advertisement (`DISC-01`, `DISC-03`, `DISC-04`).
///
/// Private fields enforce all invariants at construction. Strictly a
/// non-authoritative routing hint.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NodeAdvertisement {
    deployment: DeploymentId,
    tenant: TenantId,
    node: NodeAid,
    runtime: RuntimeSessionId,
    version: AdvertisementVersion,
    wire_version: NonZeroU64,
    route: AdvertisementRoute,
    ttl_millis: NonZeroU64,
    expires_at: AuthorityTime,
}

impl NodeAdvertisement {
    /// Validate bounds, deduplication (endpoints exact; protocols unique by
    /// `ProtocolName`), canonical sorting, and non-self-redirect.
    ///
    /// # Errors
    /// Returns the exact [`AdvertisementError`] when any bound or uniqueness invariant fails.
    pub fn new(
        input: NodeAdvertisementInput,
        limits: AdvertisementLimits,
    ) -> Result<Self, AdvertisementError> {
        let route = match input.route {
            AdvertisementRouteInput::Direct {
                mut endpoints,
                mut protocols,
                forwarding,
            } => {
                if endpoints.is_empty() {
                    return Err(AdvertisementError::EmptyEndpoints);
                }
                if endpoints.len() > limits.max_endpoints.get() {
                    return Err(AdvertisementError::TooManyEndpoints);
                }
                endpoints.sort();
                if endpoints.windows(2).any(|pair| pair[0] == pair[1]) {
                    return Err(AdvertisementError::DuplicateEndpoint);
                }
                if protocols.len() > limits.max_protocols.get() {
                    return Err(AdvertisementError::TooManyProtocols);
                }
                protocols.sort();
                if protocols
                    .windows(2)
                    .any(|pair| pair[0].protocol == pair[1].protocol)
                {
                    return Err(AdvertisementError::DuplicateProtocol);
                }
                AdvertisementRoute::Direct(DirectRoute {
                    endpoints: endpoints.into_boxed_slice(),
                    protocols: protocols.into_boxed_slice(),
                    forwarding,
                })
            }
            AdvertisementRouteInput::Redirect { target } => {
                if target == input.node {
                    return Err(AdvertisementError::SelfRedirect);
                }
                AdvertisementRoute::Redirect { target }
            }
        };
        Ok(Self {
            deployment: input.deployment,
            tenant: input.tenant,
            node: input.node,
            runtime: input.runtime,
            version: input.version,
            wire_version: input.wire_version,
            route,
            ttl_millis: input.ttl_millis,
            expires_at: input.expires_at,
        })
    }

    #[must_use]
    pub fn deployment(&self) -> &DeploymentId {
        &self.deployment
    }

    #[must_use]
    pub fn tenant(&self) -> &TenantId {
        &self.tenant
    }

    #[must_use]
    pub fn node(&self) -> &NodeAid {
        &self.node
    }

    #[must_use]
    pub fn runtime(&self) -> &RuntimeSessionId {
        &self.runtime
    }

    #[must_use]
    pub const fn version(&self) -> AdvertisementVersion {
        self.version
    }

    #[must_use]
    pub const fn wire_version(&self) -> NonZeroU64 {
        self.wire_version
    }

    #[must_use]
    pub fn route(&self) -> &AdvertisementRoute {
        &self.route
    }

    #[must_use]
    pub const fn ttl_millis(&self) -> NonZeroU64 {
        self.ttl_millis
    }

    #[must_use]
    pub const fn expires_at(&self) -> AuthorityTime {
        self.expires_at
    }
}

/// Validated, AID-anchored withdrawal of a node's active discovery advertisement
/// (`DISC-02`, `DISC-07`).
///
/// Carries `expires_at: AuthorityTime` so captured withdrawals cannot be replayed
/// indefinitely.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AdvertisementWithdrawal {
    pub deployment: DeploymentId,
    pub tenant: TenantId,
    pub node: NodeAid,
    pub runtime: RuntimeSessionId,
    pub version: AdvertisementVersion,
    pub expires_at: AuthorityTime,
}

/// Caller-side compatibility requirements checked before sending (`DISC-03`, `DISC-04`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CompatibilityRequirement<'a> {
    pub deployment: &'a DeploymentId,
    pub tenant: &'a TenantId,
    pub wire_version: NonZeroU64,
    pub protocol: &'a ProtocolName,
    pub schema_version: NonZeroU64,
}

/// Why an advertisement is incompatible with caller requirements.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CompatibilityRefusal {
    DeploymentMismatch,
    TenantMismatch,
    WireVersionMismatch {
        expected: NonZeroU64,
        advertised: NonZeroU64,
    },
    NotDirect,
    ProtocolNotAdvertised,
    SchemaVersionMismatch {
        expected: NonZeroU64,
        advertised: NonZeroU64,
    },
    ForwardingNotAdvertised,
}

impl fmt::Display for CompatibilityRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DeploymentMismatch => formatter.write_str("advertisement deployment mismatch"),
            Self::TenantMismatch => formatter.write_str("advertisement tenant mismatch"),
            Self::WireVersionMismatch {
                expected,
                advertised,
            } => write!(
                formatter,
                "advertisement wire version {advertised} does not match expected {expected}"
            ),
            Self::NotDirect => formatter.write_str("advertisement is not a direct route"),
            Self::ProtocolNotAdvertised => {
                formatter.write_str("required protocol is not advertised")
            }
            Self::SchemaVersionMismatch {
                expected,
                advertised,
            } => write!(
                formatter,
                "advertised schema version {advertised} does not match expected {expected}"
            ),
            Self::ForwardingNotAdvertised => {
                formatter.write_str("gateway node does not advertise forwarding capability")
            }
        }
    }
}

impl std::error::Error for CompatibilityRefusal {}

fn check_header_compatibility(
    advertisement: &NodeAdvertisement,
    deployment: &DeploymentId,
    tenant: &TenantId,
    wire_version: NonZeroU64,
) -> Result<(), CompatibilityRefusal> {
    if advertisement.deployment() != deployment {
        return Err(CompatibilityRefusal::DeploymentMismatch);
    }
    if advertisement.tenant() != tenant {
        return Err(CompatibilityRefusal::TenantMismatch);
    }
    if advertisement.wire_version() != wire_version {
        return Err(CompatibilityRefusal::WireVersionMismatch {
            expected: wire_version,
            advertised: advertisement.wire_version(),
        });
    }
    Ok(())
}

/// Pure pre-send check of a direct advertisement against caller requirements.
///
/// # Errors
/// Returns [`CompatibilityRefusal::NotDirect`] if called on an
/// [`AdvertisementRoute::Redirect`], or the first namespace/version/protocol refusal.
#[must_use = "handle the compatibility decision"]
pub fn check_compatibility(
    advertisement: &NodeAdvertisement,
    requirement: &CompatibilityRequirement<'_>,
) -> Result<(), CompatibilityRefusal> {
    check_header_compatibility(
        advertisement,
        requirement.deployment,
        requirement.tenant,
        requirement.wire_version,
    )?;
    let AdvertisementRoute::Direct(direct) = advertisement.route() else {
        return Err(CompatibilityRefusal::NotDirect);
    };
    let index = direct
        .protocols()
        .binary_search_by(|entry| entry.protocol.cmp(requirement.protocol))
        .map_err(|_absent| CompatibilityRefusal::ProtocolNotAdvertised)?;
    let advertised = &direct.protocols()[index];
    if advertised.schema_version != requirement.schema_version {
        return Err(CompatibilityRefusal::SchemaVersionMismatch {
            expected: requirement.schema_version,
            advertised: advertised.schema_version,
        });
    }
    Ok(())
}

/// Pure pre-send check of a gateway advertisement: requires namespace and
/// `wire_version` match, [`AdvertisementRoute::Direct`], and
/// [`ForwardingSupport::Enabled`].
///
/// # Errors
/// Returns the first namespace, wire-version, route-kind, or forwarding refusal.
#[must_use = "handle the gateway compatibility decision"]
pub fn check_gateway_compatibility(
    advertisement: &NodeAdvertisement,
    deployment: &DeploymentId,
    tenant: &TenantId,
    wire_version: NonZeroU64,
) -> Result<(), CompatibilityRefusal> {
    check_header_compatibility(advertisement, deployment, tenant, wire_version)?;
    let AdvertisementRoute::Direct(direct) = advertisement.route() else {
        return Err(CompatibilityRefusal::NotDirect);
    };
    if direct.forwarding() != ForwardingSupport::Enabled {
        return Err(CompatibilityRefusal::ForwardingNotAdvertised);
    }
    Ok(())
}

/// Validated bounds for a [`RouteCache`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RouteCacheConfig {
    /// Maximum distinct peer nodes retained (active routes + version/tombstone watermarks).
    pub max_nodes: NonZeroUsize,
    /// Maximum local hint cache lifetime in milliseconds (clamps publisher `ttl_millis`).
    pub max_ttl_millis: NonZeroU64,
    /// Maximum redirect hops followed during a single resolution.
    pub max_redirects: NonZeroUsize,
}

impl RouteCacheConfig {
    /// Standard bounded route cache: 1,024 nodes, 30 s max hint TTL, at most 3 redirect hops.
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            max_nodes: const { NonZeroUsize::new(1_024).expect("positive max_nodes") },
            max_ttl_millis: const { NonZeroU64::new(30_000).expect("positive max_ttl_millis") },
            max_redirects: const { NonZeroUsize::new(3).expect("positive max_redirects") },
        }
    }
}

impl Default for RouteCacheConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Dual-clock observation supplied to pure [`RouteCache`] operations so local
/// monotonic TTL ticks are never conflated with [`AuthorityTime`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RouteTime {
    pub monotonic_millis: u64,
    pub authority: AuthorityTime,
}

/// Why an advertisement or withdrawal was rejected by [`RouteCache`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RouteRejectReason {
    DeploymentMismatch,
    TenantMismatch,
    Expired,
    StaleVersion,
    RetiredRuntime,
    ConflictingRecord,
}

/// Outcome of applying one verified [`NodeAdvertisement`] to [`RouteCache`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RouteUpdateOutcome {
    /// Inserted a new route or superseded an older route/tombstone.
    Accepted,
    /// Identical unexpired advertisement refreshed its local hint TTL or
    /// re-activated an invalidated slot.
    Refreshed,
    /// Rejected without mutating the active entry.
    Rejected(RouteRejectReason),
}

/// Named return struct for [`RouteCache::apply_advertisement`].
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RouteUpdate {
    pub outcome: RouteUpdateOutcome,
    pub evicted: Option<NodeAid>,
}

/// Outcome of applying one verified [`AdvertisementWithdrawal`] to [`RouteCache`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WithdrawalOutcome {
    /// Recorded withdrawal tombstone and evicted the matching active route.
    Withdrawn,
    /// Already withdrawn, or delayed `Volatile` withdrawal tombstoned an
    /// inactive runtime without mutating current slot state.
    Unchanged,
    /// Rejected (wrong namespace, expired withdrawal, or stale version).
    Rejected(RouteRejectReason),
}

/// Named return struct for [`RouteCache::apply_withdrawal`].
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WithdrawalUpdate {
    pub outcome: WithdrawalOutcome,
    pub evicted: Option<NodeAid>,
}

/// Non-authoritative route resolution outcome (`DISC-05`, `DISC-06`).
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RouteResolution<'a> {
    /// Compatible direct route hint ready for a call (never confers ownership authority).
    ///
    /// `redirect_path` lists every redirected hop in traversal order (empty, zero
    /// allocation on 0-hop direct calls) so callers enforce per-hop redirect
    /// authorization before sending.
    Ready {
        advertisement: &'a NodeAdvertisement,
        redirect_path: Box<[NodeAid]>,
    },
    /// Next redirect target is absent or withdrawn in cache; caller must authorize
    /// edge `(from, target)` (and `(addressed, target)`) before pulling or
    /// subscribing to `target`.
    Redirect {
        from: &'a NodeAid,
        target: &'a NodeAid,
        redirect_path: Box<[NodeAid]>,
    },
    /// No active route known for the addressed node (never seen or withdrawn).
    Unavailable,
    /// Cached route at `node` expired on local/authority clock or was invalidated
    /// after an `Uncertain` call.
    StaleRoute {
        node: &'a NodeAid,
        redirect_path: Box<[NodeAid]>,
    },
    /// Cached route (direct or intermediate redirect hop) failed pre-send compatibility checks.
    Incompatible(CompatibilityRefusal),
    /// Redirect chain revisited an already-visited `NodeAid`.
    RedirectLoop { repeated: &'a NodeAid },
    /// Redirect chain exceeded `config.max_redirects`.
    RedirectLimitExceeded { hops: usize },
}

#[derive(Debug)]
enum NodeSlotState {
    Active {
        advertisement: NodeAdvertisement,
        local_expires_millis: u64,
        authority_expires_at: AuthorityTime,
    },
    Invalidated {
        advertisement: NodeAdvertisement,
    },
    Withdrawn {
        runtime: RuntimeSessionId,
    },
}

#[derive(Debug)]
struct NodeSlot {
    high_water: AdvertisementVersion,
    retired_runtimes: VecDeque<RuntimeSessionId>,
    state: NodeSlotState,
}

impl NodeSlot {
    fn current_runtime(&self) -> &RuntimeSessionId {
        match &self.state {
            NodeSlotState::Active { advertisement, .. }
            | NodeSlotState::Invalidated { advertisement } => advertisement.runtime(),
            NodeSlotState::Withdrawn { runtime } => runtime,
        }
    }

    fn is_expired_active(&self, time: RouteTime) -> bool {
        match &self.state {
            NodeSlotState::Active {
                local_expires_millis,
                authority_expires_at,
                ..
            } => is_expired(*local_expires_millis, *authority_expires_at, time),
            NodeSlotState::Invalidated { .. } | NodeSlotState::Withdrawn { .. } => false,
        }
    }

    fn is_live_active(&self, time: RouteTime) -> bool {
        match &self.state {
            NodeSlotState::Active {
                local_expires_millis,
                authority_expires_at,
                ..
            } => !is_expired(*local_expires_millis, *authority_expires_at, time),
            NodeSlotState::Invalidated { .. } | NodeSlotState::Withdrawn { .. } => false,
        }
    }

    fn retire_runtime(&mut self, runtime: RuntimeSessionId) {
        if self.retired_runtimes.contains(&runtime) {
            return;
        }
        if self.retired_runtimes.len() == MAX_RETIRED_RUNTIMES_PER_NODE {
            drop(self.retired_runtimes.pop_front());
        }
        self.retired_runtimes.push_back(runtime);
    }

    fn active_or_invalidated_advertisement(&self) -> Option<&NodeAdvertisement> {
        match &self.state {
            NodeSlotState::Active { advertisement, .. }
            | NodeSlotState::Invalidated { advertisement } => Some(advertisement),
            NodeSlotState::Withdrawn { .. } => None,
        }
    }
}

const fn is_expired(
    local_expires_millis: u64,
    authority_expires_at: AuthorityTime,
    time: RouteTime,
) -> bool {
    time.monotonic_millis >= local_expires_millis || time.authority.0 >= authority_expires_at.0
}

/// Pure, bounded, non-authoritative discovery route cache (`DISC-05`, `DISC-06`, `DISC-08`).
#[derive(Debug)]
pub struct RouteCache {
    deployment: DeploymentId,
    tenant: TenantId,
    config: RouteCacheConfig,
    slots: BTreeMap<NodeAid, NodeSlot>,
    /// Strict 1:1 LRU queue of keys present in `slots` (zero duplicates).
    order: VecDeque<NodeAid>,
}

impl RouteCache {
    /// Construct an empty bounded route cache for one `(deployment, tenant)` namespace.
    #[must_use]
    pub fn new(deployment: DeploymentId, tenant: TenantId, config: RouteCacheConfig) -> Self {
        Self {
            deployment,
            tenant,
            config,
            slots: BTreeMap::new(),
            order: VecDeque::new(),
        }
    }

    /// Apply a verified [`NodeAdvertisement`] and return its update outcome plus
    /// any peer evicted to keep `slots.len() <= config.max_nodes`.
    pub fn apply_advertisement(
        &mut self,
        advertisement: NodeAdvertisement,
        proof_expires_at: AuthorityTime,
        time: RouteTime,
    ) -> RouteUpdate {
        if let Err(reason) = self.check_namespace_and_expiry(
            advertisement.deployment(),
            advertisement.tenant(),
            advertisement.expires_at().min(proof_expires_at),
            time,
        ) {
            return RouteUpdate {
                outcome: RouteUpdateOutcome::Rejected(reason),
                evicted: None,
            };
        }
        let authority_expires_at = advertisement.expires_at().min(proof_expires_at);
        let ttl = advertisement
            .ttl_millis()
            .get()
            .min(self.config.max_ttl_millis.get());
        let local_expires_millis = time.monotonic_millis.saturating_add(ttl);
        let node = advertisement.node().clone();

        if let Some(slot) = self.slots.get_mut(&node) {
            let outcome = apply_advertisement_to_slot(
                slot,
                advertisement,
                local_expires_millis,
                authority_expires_at,
                time,
            );
            if matches!(
                outcome,
                RouteUpdateOutcome::Accepted | RouteUpdateOutcome::Refreshed
            ) {
                self.touch_node(&node);
            }
            return RouteUpdate {
                outcome,
                evicted: None,
            };
        }

        let evicted = self.evict_if_full(time);
        let slot = NodeSlot {
            high_water: advertisement.version(),
            retired_runtimes: VecDeque::new(),
            state: NodeSlotState::Active {
                advertisement,
                local_expires_millis,
                authority_expires_at,
            },
        };
        self.slots.insert(node.clone(), slot);
        self.order.push_back(node);
        RouteUpdate {
            outcome: RouteUpdateOutcome::Accepted,
            evicted,
        }
    }

    /// Apply a verified [`AdvertisementWithdrawal`] and return its outcome plus
    /// any peer evicted to keep `slots.len() <= config.max_nodes`.
    pub fn apply_withdrawal(
        &mut self,
        withdrawal: AdvertisementWithdrawal,
        proof_expires_at: AuthorityTime,
        time: RouteTime,
    ) -> WithdrawalUpdate {
        if let Err(reason) = self.check_namespace_and_expiry(
            &withdrawal.deployment,
            &withdrawal.tenant,
            withdrawal.expires_at.min(proof_expires_at),
            time,
        ) {
            return WithdrawalUpdate {
                outcome: WithdrawalOutcome::Rejected(reason),
                evicted: None,
            };
        }
        let node = withdrawal.node.clone();
        if let Some(slot) = self.slots.get_mut(&node) {
            let outcome = apply_withdrawal_to_slot(slot, withdrawal);
            if outcome == WithdrawalOutcome::Withdrawn {
                self.touch_node(&node);
            }
            return WithdrawalUpdate {
                outcome,
                evicted: None,
            };
        }

        let evicted = self.evict_if_full(time);
        let mut retired_runtimes = VecDeque::with_capacity(1);
        retired_runtimes.push_back(withdrawal.runtime.clone());
        let slot = NodeSlot {
            high_water: withdrawal.version,
            retired_runtimes,
            state: NodeSlotState::Withdrawn {
                runtime: withdrawal.runtime,
            },
        };
        self.slots.insert(node.clone(), slot);
        self.order.push_back(node);
        WithdrawalUpdate {
            outcome: WithdrawalOutcome::Withdrawn,
            evicted,
        }
    }

    /// Mark an active cached route for `(node, stale_runtime)` as invalidated
    /// after an `Uncertain` call outcome.
    ///
    /// Does not add `stale_runtime` to `retired_runtimes` and does not lower
    /// `high_water`, so an identical healthy advertisement can refresh the slot
    /// while conflicting same-version records are still rejected.
    pub fn invalidate(&mut self, node: &NodeAid, stale_runtime: &RuntimeSessionId) {
        let Some(slot) = self.slots.get_mut(node) else {
            return;
        };
        let matches_active = matches!(
            &slot.state,
            NodeSlotState::Active { advertisement, .. }
                if advertisement.runtime() == stale_runtime
        );
        if !matches_active {
            return;
        }
        let previous = core::mem::replace(
            &mut slot.state,
            NodeSlotState::Withdrawn {
                runtime: stale_runtime.clone(),
            },
        );
        if let NodeSlotState::Active { advertisement, .. } = previous {
            slot.state = NodeSlotState::Invalidated { advertisement };
        }
    }

    /// Whether `node` currently holds any slot (active, invalidated, or withdrawn).
    #[must_use]
    pub fn contains_node(&self, node: &NodeAid) -> bool {
        self.slots.contains_key(node)
    }

    /// Return the currently active runtime session cached for `node`, if the
    /// slot is in the `Active` state (returning `None` for absent, invalidated,
    /// or withdrawn slots).
    #[must_use]
    pub fn active_runtime(&self, node: &NodeAid) -> Option<&RuntimeSessionId> {
        let slot = self.slots.get(node)?;
        match &slot.state {
            NodeSlotState::Active { advertisement, .. } => Some(advertisement.runtime()),
            NodeSlotState::Invalidated { .. } | NodeSlotState::Withdrawn { .. } => None,
        }
    }

    /// Resolve a target node, following cached `Redirect` hints up to
    /// `config.max_redirects` hops while checking header compatibility on every
    /// hop and full compatibility on the direct target.
    pub fn resolve<'a>(
        &'a self,
        target: &'a NodeAid,
        requirement: &CompatibilityRequirement<'_>,
        time: RouteTime,
    ) -> RouteResolution<'a> {
        let mut current = target;
        let mut previous: Option<&'a NodeAid> = None;
        let mut redirect_path: Vec<NodeAid> = Vec::new();

        loop {
            let Some(slot) = self.slots.get(current) else {
                return match previous {
                    None => RouteResolution::Unavailable,
                    Some(from) => RouteResolution::Redirect {
                        from,
                        target: current,
                        redirect_path: redirect_path.into_boxed_slice(),
                    },
                };
            };
            match &slot.state {
                NodeSlotState::Withdrawn { .. } => {
                    return match previous {
                        None => RouteResolution::Unavailable,
                        Some(from) => RouteResolution::Redirect {
                            from,
                            target: current,
                            redirect_path: redirect_path.into_boxed_slice(),
                        },
                    };
                }
                NodeSlotState::Invalidated { .. } => {
                    return RouteResolution::StaleRoute {
                        node: current,
                        redirect_path: redirect_path.into_boxed_slice(),
                    };
                }
                NodeSlotState::Active {
                    advertisement,
                    local_expires_millis,
                    authority_expires_at,
                } => {
                    if is_expired(*local_expires_millis, *authority_expires_at, time) {
                        return RouteResolution::StaleRoute {
                            node: current,
                            redirect_path: redirect_path.into_boxed_slice(),
                        };
                    }
                    match advertisement.route() {
                        AdvertisementRoute::Direct(_) => {
                            return match check_compatibility(advertisement, requirement) {
                                Ok(()) => RouteResolution::Ready {
                                    advertisement,
                                    redirect_path: redirect_path.into_boxed_slice(),
                                },
                                Err(refusal) => RouteResolution::Incompatible(refusal),
                            };
                        }
                        AdvertisementRoute::Redirect { target: next } => {
                            if let Err(refusal) = check_header_compatibility(
                                advertisement,
                                requirement.deployment,
                                requirement.tenant,
                                requirement.wire_version,
                            ) {
                                return RouteResolution::Incompatible(refusal);
                            }
                            if next == target || redirect_path.iter().any(|seen| seen == next) {
                                return RouteResolution::RedirectLoop { repeated: next };
                            }
                            if redirect_path.len() >= self.config.max_redirects.get() {
                                return RouteResolution::RedirectLimitExceeded {
                                    hops: redirect_path.len().saturating_add(1),
                                };
                            }
                            redirect_path.push(next.clone());
                            previous = Some(current);
                            current = next;
                        }
                    }
                }
            }
        }
    }

    /// Non-redirecting 0-hop direct target lookup (returns
    /// `Incompatible(NotDirect)` immediately on `Redirect`).
    pub fn resolve_direct<'a>(
        &'a self,
        target: &'a NodeAid,
        requirement: &CompatibilityRequirement<'_>,
        time: RouteTime,
    ) -> RouteResolution<'a> {
        let Some(advertisement) = self.resolve_active_slot(target, time) else {
            return self.absent_or_stale_zero_hop(target);
        };
        match check_compatibility(advertisement, requirement) {
            Ok(()) => RouteResolution::Ready {
                advertisement,
                redirect_path: Box::default(),
            },
            Err(refusal) => RouteResolution::Incompatible(refusal),
        }
    }

    /// Non-redirecting gateway lookup enforcing [`check_gateway_compatibility`]
    /// (`Direct` + [`ForwardingSupport::Enabled`]).
    pub fn resolve_gateway<'a>(
        &'a self,
        gateway: &'a NodeAid,
        wire_version: NonZeroU64,
        time: RouteTime,
    ) -> RouteResolution<'a> {
        let Some(advertisement) = self.resolve_active_slot(gateway, time) else {
            return self.absent_or_stale_zero_hop(gateway);
        };
        match check_gateway_compatibility(
            advertisement,
            &self.deployment,
            &self.tenant,
            wire_version,
        ) {
            Ok(()) => RouteResolution::Ready {
                advertisement,
                redirect_path: Box::default(),
            },
            Err(refusal) => RouteResolution::Incompatible(refusal),
        }
    }

    /// Number of retained peer slots (active, invalidated, and withdrawn).
    #[must_use]
    pub fn len(&self) -> usize {
        self.slots.len()
    }

    /// Whether the cache retains zero peer slots.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    fn check_namespace_and_expiry(
        &self,
        deployment: &DeploymentId,
        tenant: &TenantId,
        effective_expires_at: AuthorityTime,
        time: RouteTime,
    ) -> Result<(), RouteRejectReason> {
        if deployment != &self.deployment {
            return Err(RouteRejectReason::DeploymentMismatch);
        }
        if tenant != &self.tenant {
            return Err(RouteRejectReason::TenantMismatch);
        }
        if time.authority >= effective_expires_at {
            return Err(RouteRejectReason::Expired);
        }
        Ok(())
    }

    fn resolve_active_slot<'a>(
        &'a self,
        node: &NodeAid,
        time: RouteTime,
    ) -> Option<&'a NodeAdvertisement> {
        let slot = self.slots.get(node)?;
        match &slot.state {
            NodeSlotState::Active {
                advertisement,
                local_expires_millis,
                authority_expires_at,
            } if !is_expired(*local_expires_millis, *authority_expires_at, time) => {
                Some(advertisement)
            }
            NodeSlotState::Active { .. }
            | NodeSlotState::Invalidated { .. }
            | NodeSlotState::Withdrawn { .. } => None,
        }
    }

    fn absent_or_stale_zero_hop<'a>(&'a self, node: &'a NodeAid) -> RouteResolution<'a> {
        match self.slots.get(node) {
            None
            | Some(NodeSlot {
                state: NodeSlotState::Withdrawn { .. },
                ..
            }) => RouteResolution::Unavailable,
            Some(NodeSlot {
                state: NodeSlotState::Active { .. } | NodeSlotState::Invalidated { .. },
                ..
            }) => RouteResolution::StaleRoute {
                node,
                redirect_path: Box::default(),
            },
        }
    }

    fn touch_node(&mut self, node: &NodeAid) {
        if let Some(index) = self.order.iter().position(|queued| queued == node) {
            drop(self.order.remove(index));
        }
        self.order.push_back(node.clone());
    }

    fn evict_if_full(&mut self, time: RouteTime) -> Option<NodeAid> {
        if self.slots.len() < self.config.max_nodes.get() {
            return None;
        }
        let expired_index = self.order.iter().position(|node| {
            self.slots
                .get(node)
                .is_some_and(|slot| slot.is_expired_active(time))
        });
        let evicted = match expired_index {
            Some(index) => self.order.remove(index),
            None => self.order.pop_front(),
        }?;
        self.slots.remove(&evicted);
        Some(evicted)
    }
}

fn apply_advertisement_to_slot(
    slot: &mut NodeSlot,
    advertisement: NodeAdvertisement,
    local_expires_millis: u64,
    authority_expires_at: AuthorityTime,
    time: RouteTime,
) -> RouteUpdateOutcome {
    let version = advertisement.version();
    match (slot.high_water.epoch, version.epoch) {
        (DiscoveryEpoch::Fenced(_), DiscoveryEpoch::Volatile) => {
            RouteUpdateOutcome::Rejected(RouteRejectReason::StaleVersion)
        }
        (_, DiscoveryEpoch::Fenced(_)) => apply_fenced_advertisement(
            slot,
            advertisement,
            local_expires_millis,
            authority_expires_at,
        ),
        (DiscoveryEpoch::Volatile, DiscoveryEpoch::Volatile) => apply_volatile_advertisement(
            slot,
            advertisement,
            local_expires_millis,
            authority_expires_at,
            time,
        ),
    }
}

fn apply_fenced_advertisement(
    slot: &mut NodeSlot,
    advertisement: NodeAdvertisement,
    local_expires_millis: u64,
    authority_expires_at: AuthorityTime,
) -> RouteUpdateOutcome {
    let version = advertisement.version();
    match version.cmp(&slot.high_water) {
        Ordering::Less => RouteUpdateOutcome::Rejected(RouteRejectReason::StaleVersion),
        Ordering::Greater => {
            if version.epoch == slot.high_water.epoch
                && slot.retired_runtimes.contains(advertisement.runtime())
            {
                return RouteUpdateOutcome::Rejected(RouteRejectReason::RetiredRuntime);
            }
            if version.epoch > slot.high_water.epoch {
                slot.retired_runtimes.clear();
            } else if slot.current_runtime() != advertisement.runtime() {
                slot.retire_runtime(slot.current_runtime().clone());
            }
            slot.high_water = version;
            slot.state = NodeSlotState::Active {
                advertisement,
                local_expires_millis,
                authority_expires_at,
            };
            RouteUpdateOutcome::Accepted
        }
        Ordering::Equal => {
            let Some(current) = slot.active_or_invalidated_advertisement() else {
                return RouteUpdateOutcome::Rejected(RouteRejectReason::StaleVersion);
            };
            if current == &advertisement && !slot.retired_runtimes.contains(advertisement.runtime())
            {
                slot.state = NodeSlotState::Active {
                    advertisement,
                    local_expires_millis,
                    authority_expires_at,
                };
                RouteUpdateOutcome::Refreshed
            } else {
                RouteUpdateOutcome::Rejected(RouteRejectReason::ConflictingRecord)
            }
        }
    }
}

fn apply_volatile_advertisement(
    slot: &mut NodeSlot,
    advertisement: NodeAdvertisement,
    local_expires_millis: u64,
    authority_expires_at: AuthorityTime,
    time: RouteTime,
) -> RouteUpdateOutcome {
    if slot.retired_runtimes.contains(advertisement.runtime()) {
        return RouteUpdateOutcome::Rejected(RouteRejectReason::RetiredRuntime);
    }
    let version = advertisement.version();
    if advertisement.runtime() == slot.current_runtime() {
        let Some(current) = slot.active_or_invalidated_advertisement() else {
            return RouteUpdateOutcome::Rejected(RouteRejectReason::RetiredRuntime);
        };
        return match version.sequence.cmp(&slot.high_water.sequence) {
            Ordering::Less => RouteUpdateOutcome::Rejected(RouteRejectReason::StaleVersion),
            Ordering::Greater => {
                slot.high_water = version;
                slot.state = NodeSlotState::Active {
                    advertisement,
                    local_expires_millis,
                    authority_expires_at,
                };
                RouteUpdateOutcome::Accepted
            }
            Ordering::Equal => {
                if current == &advertisement {
                    slot.state = NodeSlotState::Active {
                        advertisement,
                        local_expires_millis,
                        authority_expires_at,
                    };
                    RouteUpdateOutcome::Refreshed
                } else {
                    RouteUpdateOutcome::Rejected(RouteRejectReason::ConflictingRecord)
                }
            }
        };
    }

    if slot.is_live_active(time) {
        return RouteUpdateOutcome::Rejected(RouteRejectReason::ConflictingRecord);
    }
    slot.retire_runtime(slot.current_runtime().clone());
    slot.high_water = version;
    slot.state = NodeSlotState::Active {
        advertisement,
        local_expires_millis,
        authority_expires_at,
    };
    RouteUpdateOutcome::Accepted
}

fn apply_withdrawal_to_slot(
    slot: &mut NodeSlot,
    withdrawal: AdvertisementWithdrawal,
) -> WithdrawalOutcome {
    match (slot.high_water.epoch, withdrawal.version.epoch) {
        (DiscoveryEpoch::Fenced(_), DiscoveryEpoch::Volatile) => {
            WithdrawalOutcome::Rejected(RouteRejectReason::StaleVersion)
        }
        (_, DiscoveryEpoch::Fenced(_)) => apply_fenced_withdrawal(slot, withdrawal),
        (DiscoveryEpoch::Volatile, DiscoveryEpoch::Volatile) => {
            apply_volatile_withdrawal(slot, withdrawal)
        }
    }
}

fn apply_fenced_withdrawal(
    slot: &mut NodeSlot,
    withdrawal: AdvertisementWithdrawal,
) -> WithdrawalOutcome {
    match withdrawal.version.cmp(&slot.high_water) {
        Ordering::Less => WithdrawalOutcome::Rejected(RouteRejectReason::StaleVersion),
        Ordering::Equal => match &slot.state {
            NodeSlotState::Withdrawn { runtime } if runtime == &withdrawal.runtime => {
                WithdrawalOutcome::Unchanged
            }
            NodeSlotState::Active { .. } | NodeSlotState::Invalidated { .. }
                if slot.current_runtime() == &withdrawal.runtime =>
            {
                WithdrawalOutcome::Rejected(RouteRejectReason::StaleVersion)
            }
            NodeSlotState::Active { .. }
            | NodeSlotState::Invalidated { .. }
            | NodeSlotState::Withdrawn { .. } => {
                WithdrawalOutcome::Rejected(RouteRejectReason::ConflictingRecord)
            }
        },
        Ordering::Greater => {
            if withdrawal.version.epoch == slot.high_water.epoch {
                if slot.retired_runtimes.contains(&withdrawal.runtime) {
                    return WithdrawalOutcome::Rejected(RouteRejectReason::RetiredRuntime);
                }
                if slot.current_runtime() != &withdrawal.runtime {
                    slot.retire_runtime(slot.current_runtime().clone());
                }
            } else {
                slot.retired_runtimes.clear();
            }
            slot.high_water = withdrawal.version;
            slot.retire_runtime(withdrawal.runtime.clone());
            slot.state = NodeSlotState::Withdrawn {
                runtime: withdrawal.runtime,
            };
            WithdrawalOutcome::Withdrawn
        }
    }
}

fn apply_volatile_withdrawal(
    slot: &mut NodeSlot,
    withdrawal: AdvertisementWithdrawal,
) -> WithdrawalOutcome {
    if slot.current_runtime() != &withdrawal.runtime
        || slot.retired_runtimes.contains(&withdrawal.runtime)
    {
        slot.retire_runtime(withdrawal.runtime);
        return WithdrawalOutcome::Unchanged;
    }
    if matches!(slot.state, NodeSlotState::Withdrawn { .. }) {
        return WithdrawalOutcome::Unchanged;
    }
    if withdrawal.version.sequence <= slot.high_water.sequence {
        return WithdrawalOutcome::Rejected(RouteRejectReason::StaleVersion);
    }
    slot.retire_runtime(withdrawal.runtime.clone());
    slot.high_water = withdrawal.version;
    slot.state = NodeSlotState::Withdrawn {
        runtime: withdrawal.runtime,
    };
    WithdrawalOutcome::Withdrawn
}
