//! Pure `sans-IO` AID-anchored discovery advertisements, compatibility policy,
//! and bounded [`RouteCache`] state machine (`DISC-01, 03..06, 08`).

mod route_cache;

use core::fmt;
use core::num::{NonZeroU64, NonZeroUsize};

use super::{
    AuthorityTime, DeploymentId, NodeAid, PrincipalAid, ProtocolName, RuntimeSessionId, TenantId,
};

pub use route_cache::{
    RouteCache, RouteCacheConfig, RouteRejectReason, RouteResolution, RouteTime, RouteUpdate,
    RouteUpdateOutcome, WithdrawalOutcome, WithdrawalUpdate,
};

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

pub(super) fn check_header_compatibility(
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
