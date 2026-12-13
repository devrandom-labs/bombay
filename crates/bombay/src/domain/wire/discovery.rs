//! Pinned bounded JSON wire codec for [`NodeAdvertisement`] and
//! [`AdvertisementWithdrawal`] (`DISC-01`, `DISC-03`, `DISC-04`, `DISC-07`).
//!
//! Callers at untrusted ingress boundaries must validate raw buffers with
//! [`super::json::check`] before calling any Serde-backed decoder in this
//! module so input byte length, token length, parser states, and nesting depth
//! are bounded prior to Serde deserialization.

use core::fmt;
use core::num::NonZeroU64;
use core::str::FromStr;

use serde::{Deserialize, Serialize};

pub use crate::domain::auth::{
    AdvertisedProtocol, AdvertisementEndpoint, AdvertisementError, AdvertisementLimits,
    AdvertisementRoute, AdvertisementRouteInput, AdvertisementVersion, AdvertisementWithdrawal,
    CompatibilityRefusal, CompatibilityRequirement, ConcreteSegmentError, DirectRoute,
    DiscoveryEpoch, ForwardingSupport, MAX_ADVERTISEMENT_ENDPOINT_BYTES,
    MAX_RETIRED_RUNTIMES_PER_NODE, NodeAdvertisement, NodeAdvertisementInput, RouteCache,
    RouteCacheConfig, RouteRejectReason, RouteResolution, RouteTime, RouteUpdate,
    RouteUpdateOutcome, WithdrawalOutcome, WithdrawalUpdate, check_compatibility,
    check_gateway_compatibility, validate_concrete_segments,
};
use crate::domain::auth::{
    AuthorityTime, DeploymentId, IdentifierError, IdentityNameError, NodeAid, ProtocolName,
    RuntimeSessionId, TenantId,
};

/// Discovery envelope JSON schema version encoded and accepted by this build.
pub const DISCOVERY_ENVELOPE_VERSION: u64 = 1;

/// Default RPC call wire version carried inside [`NodeAdvertisement::wire_version`].
pub const DEFAULT_RPC_WIRE_VERSION: NonZeroU64 = NonZeroU64::MIN;

const KIND_ADVERTISEMENT: &str = "node_advertisement";
const KIND_WITHDRAWAL: &str = "advertisement_withdrawal";

/// Decoded discovery wire payload (either an advertisement or a withdrawal).
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DiscoveryMessage {
    Advertisement(NodeAdvertisement),
    Withdrawal(AdvertisementWithdrawal),
}

/// Why a discovery wire payload could not be decoded into a validated domain value.
#[must_use]
#[derive(Debug)]
pub enum DiscoveryCodecError {
    /// Bytes were not valid JSON for the pinned discovery schema.
    Malformed(serde_json::Error),
    /// The `bombay.kind` discriminator did not match the expected discovery message kind.
    UnsupportedKind,
    /// The `bombay.version` envelope format version is not [`DISCOVERY_ENVELOPE_VERSION`].
    Version { found: u64 },
    /// `wire_version` was zero.
    ZeroWireVersion,
    /// An advertised protocol `schema_version` was zero.
    ZeroSchemaVersion,
    /// A fenced discovery epoch value was zero.
    ZeroEpoch,
    /// `ttl_millis` was zero.
    ZeroTtl,
    /// A KERI identifier field was not one canonical CESR frame.
    Identifier {
        field: &'static str,
        cause: IdentifierError,
    },
    /// An identity name field failed validation.
    Name {
        field: &'static str,
        cause: IdentityNameError,
    },
    /// An advertised endpoint failed concrete-segment validation.
    Endpoint(ConcreteSegmentError),
    /// Constructed advertisement violated bounds or uniqueness invariants.
    Advertisement(AdvertisementError),
}

impl fmt::Display for DiscoveryCodecError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed(_) => {
                formatter.write_str("discovery payload is not valid JSON for its schema")
            }
            Self::UnsupportedKind => formatter.write_str("discovery payload has unsupported kind"),
            Self::Version { found } => {
                write!(
                    formatter,
                    "discovery payload declares unsupported envelope version {found}"
                )
            }
            Self::ZeroWireVersion => formatter.write_str("discovery wire_version must be non-zero"),
            Self::ZeroSchemaVersion => {
                formatter.write_str("discovery protocol schema_version must be non-zero")
            }
            Self::ZeroEpoch => formatter.write_str("fenced discovery epoch must be non-zero"),
            Self::ZeroTtl => formatter.write_str("discovery ttl_millis must be non-zero"),
            Self::Identifier { field, .. } => {
                write!(
                    formatter,
                    "discovery field `{field}` is not a canonical identifier"
                )
            }
            Self::Name { field, .. } => {
                write!(formatter, "discovery field `{field}` is not a valid name")
            }
            Self::Endpoint(cause) => write!(formatter, "discovery endpoint invalid: {cause}"),
            Self::Advertisement(cause) => {
                write!(formatter, "discovery advertisement invalid: {cause}")
            }
        }
    }
}

impl std::error::Error for DiscoveryCodecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Malformed(cause) => Some(cause),
            Self::Identifier { cause, .. } => Some(cause),
            Self::Endpoint(cause) => Some(cause),
            Self::Advertisement(cause) => Some(cause),
            Self::UnsupportedKind
            | Self::Version { .. }
            | Self::ZeroWireVersion
            | Self::ZeroSchemaVersion
            | Self::ZeroEpoch
            | Self::ZeroTtl
            | Self::Name { .. } => None,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireEnvelope<Body> {
    bombay: Body,
}

#[derive(Serialize)]
struct WireEnvelopeRef<'a, Body> {
    bombay: &'a Body,
}

#[derive(Deserialize)]
struct WireKindPeek {
    kind: Box<str>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum WireEpoch {
    Volatile {},
    Fenced { value: u64 },
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum WireForwardingSupport {
    Disabled,
    Enabled,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct WireProtocol {
    protocol: Box<str>,
    schema_version: u64,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum WireRoute {
    Direct {
        endpoints: Vec<Box<str>>,
        protocols: Vec<WireProtocol>,
        forwarding: WireForwardingSupport,
    },
    Redirect {
        target: Box<str>,
    },
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct WireAdvertisement {
    version: u64,
    kind: Box<str>,
    wire_version: u64,
    deployment: Box<str>,
    tenant: Box<str>,
    node: Box<str>,
    runtime: Box<str>,
    epoch: WireEpoch,
    sequence: u64,
    route: WireRoute,
    ttl_millis: u64,
    expires_at: u64,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct WireWithdrawal {
    version: u64,
    kind: Box<str>,
    deployment: Box<str>,
    tenant: Box<str>,
    node: Box<str>,
    runtime: Box<str>,
    epoch: WireEpoch,
    sequence: u64,
    expires_at: u64,
}

impl From<DiscoveryEpoch> for WireEpoch {
    fn from(epoch: DiscoveryEpoch) -> Self {
        match epoch {
            DiscoveryEpoch::Volatile => Self::Volatile {},
            DiscoveryEpoch::Fenced(value) => Self::Fenced { value: value.get() },
        }
    }
}

impl TryFrom<WireEpoch> for DiscoveryEpoch {
    type Error = DiscoveryCodecError;

    fn try_from(epoch: WireEpoch) -> Result<Self, Self::Error> {
        match epoch {
            WireEpoch::Volatile {} => Ok(Self::Volatile),
            WireEpoch::Fenced { value } => NonZeroU64::new(value)
                .map(Self::Fenced)
                .ok_or(DiscoveryCodecError::ZeroEpoch),
        }
    }
}

impl From<&NodeAdvertisement> for WireAdvertisement {
    fn from(advertisement: &NodeAdvertisement) -> Self {
        let route = match advertisement.route() {
            AdvertisementRoute::Direct(direct) => WireRoute::Direct {
                endpoints: direct
                    .endpoints()
                    .iter()
                    .map(|endpoint| endpoint.as_str().into())
                    .collect(),
                protocols: direct
                    .protocols()
                    .iter()
                    .map(|entry| WireProtocol {
                        protocol: entry.protocol.as_str().into(),
                        schema_version: entry.schema_version.get(),
                    })
                    .collect(),
                forwarding: match direct.forwarding() {
                    ForwardingSupport::Disabled => WireForwardingSupport::Disabled,
                    ForwardingSupport::Enabled => WireForwardingSupport::Enabled,
                },
            },
            AdvertisementRoute::Redirect { target } => WireRoute::Redirect {
                target: target.to_qb64().into(),
            },
        };
        Self {
            version: DISCOVERY_ENVELOPE_VERSION,
            kind: KIND_ADVERTISEMENT.into(),
            wire_version: advertisement.wire_version().get(),
            deployment: advertisement.deployment().as_str().into(),
            tenant: advertisement.tenant().as_str().into(),
            node: advertisement.node().to_qb64().into(),
            runtime: advertisement.runtime().as_str().into(),
            epoch: WireEpoch::from(advertisement.version().epoch),
            sequence: advertisement.version().sequence,
            route,
            ttl_millis: advertisement.ttl_millis().get(),
            expires_at: advertisement.expires_at().0,
        }
    }
}

impl From<&AdvertisementWithdrawal> for WireWithdrawal {
    fn from(withdrawal: &AdvertisementWithdrawal) -> Self {
        Self {
            version: DISCOVERY_ENVELOPE_VERSION,
            kind: KIND_WITHDRAWAL.into(),
            deployment: withdrawal.deployment.as_str().into(),
            tenant: withdrawal.tenant.as_str().into(),
            node: withdrawal.node.to_qb64().into(),
            runtime: withdrawal.runtime.as_str().into(),
            epoch: WireEpoch::from(withdrawal.version.epoch),
            sequence: withdrawal.version.sequence,
            expires_at: withdrawal.expires_at.0,
        }
    }
}

fn decode_name<Name>(field: &'static str, text: Box<str>) -> Result<Name, DiscoveryCodecError>
where
    Name: TryFrom<Box<str>, Error = IdentityNameError>,
{
    Name::try_from(text).map_err(|cause| DiscoveryCodecError::Name { field, cause })
}

fn decode_identifier<Aid>(field: &'static str, text: &str) -> Result<Aid, DiscoveryCodecError>
where
    Aid: FromStr<Err = IdentifierError>,
{
    text.parse()
        .map_err(|cause| DiscoveryCodecError::Identifier { field, cause })
}

fn decode_wire_advertisement(
    wire: WireAdvertisement,
    limits: AdvertisementLimits,
) -> Result<NodeAdvertisement, DiscoveryCodecError> {
    if wire.version != DISCOVERY_ENVELOPE_VERSION {
        return Err(DiscoveryCodecError::Version {
            found: wire.version,
        });
    }
    let wire_version =
        NonZeroU64::new(wire.wire_version).ok_or(DiscoveryCodecError::ZeroWireVersion)?;
    let ttl_millis = NonZeroU64::new(wire.ttl_millis).ok_or(DiscoveryCodecError::ZeroTtl)?;
    let epoch = DiscoveryEpoch::try_from(wire.epoch)?;
    let deployment = decode_name::<DeploymentId>("deployment", wire.deployment)?;
    let tenant = decode_name::<TenantId>("tenant", wire.tenant)?;
    let node = decode_identifier::<NodeAid>("node", &wire.node)?;
    let runtime = decode_name::<RuntimeSessionId>("runtime", wire.runtime)?;
    let route = decode_wire_route(wire.route, limits)?;
    NodeAdvertisement::new(
        NodeAdvertisementInput {
            deployment,
            tenant,
            node,
            runtime,
            version: AdvertisementVersion {
                epoch,
                sequence: wire.sequence,
            },
            wire_version,
            route,
            ttl_millis,
            expires_at: AuthorityTime(wire.expires_at),
        },
        limits,
    )
    .map_err(DiscoveryCodecError::Advertisement)
}

fn decode_wire_route(
    route: WireRoute,
    limits: AdvertisementLimits,
) -> Result<AdvertisementRouteInput, DiscoveryCodecError> {
    match route {
        WireRoute::Direct {
            endpoints: raw_endpoints,
            protocols: raw_protocols,
            forwarding,
        } => {
            if raw_endpoints.is_empty() {
                return Err(DiscoveryCodecError::Advertisement(
                    AdvertisementError::EmptyEndpoints,
                ));
            }
            if raw_endpoints.len() > limits.max_endpoints.get() {
                return Err(DiscoveryCodecError::Advertisement(
                    AdvertisementError::TooManyEndpoints,
                ));
            }
            if raw_protocols.len() > limits.max_protocols.get() {
                return Err(DiscoveryCodecError::Advertisement(
                    AdvertisementError::TooManyProtocols,
                ));
            }
            let mut endpoints = Vec::with_capacity(raw_endpoints.len());
            for raw in raw_endpoints {
                endpoints.push(
                    AdvertisementEndpoint::try_from(raw).map_err(DiscoveryCodecError::Endpoint)?,
                );
            }
            let mut protocols = Vec::with_capacity(raw_protocols.len());
            for entry in raw_protocols {
                let schema_version = NonZeroU64::new(entry.schema_version)
                    .ok_or(DiscoveryCodecError::ZeroSchemaVersion)?;
                protocols.push(AdvertisedProtocol {
                    protocol: decode_name::<ProtocolName>(
                        "route.protocols.protocol",
                        entry.protocol,
                    )?,
                    schema_version,
                });
            }
            Ok(AdvertisementRouteInput::Direct {
                endpoints,
                protocols,
                forwarding: match forwarding {
                    WireForwardingSupport::Disabled => ForwardingSupport::Disabled,
                    WireForwardingSupport::Enabled => ForwardingSupport::Enabled,
                },
            })
        }
        WireRoute::Redirect { target } => Ok(AdvertisementRouteInput::Redirect {
            target: decode_identifier::<NodeAid>("route.target", &target)?,
        }),
    }
}

fn decode_wire_withdrawal(
    wire: WireWithdrawal,
) -> Result<AdvertisementWithdrawal, DiscoveryCodecError> {
    if wire.version != DISCOVERY_ENVELOPE_VERSION {
        return Err(DiscoveryCodecError::Version {
            found: wire.version,
        });
    }
    let epoch = DiscoveryEpoch::try_from(wire.epoch)?;
    Ok(AdvertisementWithdrawal {
        deployment: decode_name::<DeploymentId>("deployment", wire.deployment)?,
        tenant: decode_name::<TenantId>("tenant", wire.tenant)?,
        node: decode_identifier::<NodeAid>("node", &wire.node)?,
        runtime: decode_name::<RuntimeSessionId>("runtime", wire.runtime)?,
        version: AdvertisementVersion {
            epoch,
            sequence: wire.sequence,
        },
        expires_at: AuthorityTime(wire.expires_at),
    })
}

fn peek_kind(protected: &[u8]) -> Result<Box<str>, DiscoveryCodecError> {
    let envelope: WireEnvelope<WireKindPeek> =
        serde_json::from_slice(protected).map_err(DiscoveryCodecError::Malformed)?;
    Ok(envelope.bombay.kind)
}

/// Encode a validated [`NodeAdvertisement`] into the pinned JSON bytes a provider protects.
///
/// # Errors
/// Returns any underlying JSON serialization error.
pub fn encode_advertisement(
    advertisement: &NodeAdvertisement,
) -> Result<Vec<u8>, serde_json::Error> {
    let body = WireAdvertisement::from(advertisement);
    serde_json::to_vec(&WireEnvelopeRef { bombay: &body })
}

/// Decode a pinned JSON [`NodeAdvertisement`] and validate all bounds and identifiers.
///
/// Callers receiving untrusted wire bytes must run [`super::json::check`] first so
/// raw buffer size, token lengths, and nesting are bounded before Serde runs.
///
/// # Errors
/// Returns [`DiscoveryCodecError::UnsupportedKind`] if `bombay.kind` is not
/// `"node_advertisement"`, or the first schema/version/identifier/limit refusal.
pub fn decode_advertisement(
    protected: &[u8],
    limits: AdvertisementLimits,
) -> Result<NodeAdvertisement, DiscoveryCodecError> {
    let kind = peek_kind(protected)?;
    if kind.as_ref() != KIND_ADVERTISEMENT {
        return Err(DiscoveryCodecError::UnsupportedKind);
    }
    let envelope: WireEnvelope<WireAdvertisement> =
        serde_json::from_slice(protected).map_err(DiscoveryCodecError::Malformed)?;
    decode_wire_advertisement(envelope.bombay, limits)
}

/// Encode a validated [`AdvertisementWithdrawal`] into the pinned JSON bytes a provider protects.
///
/// # Errors
/// Returns any underlying JSON serialization error.
pub fn encode_withdrawal(
    withdrawal: &AdvertisementWithdrawal,
) -> Result<Vec<u8>, serde_json::Error> {
    let body = WireWithdrawal::from(withdrawal);
    serde_json::to_vec(&WireEnvelopeRef { bombay: &body })
}

/// Decode a pinned JSON [`AdvertisementWithdrawal`] and validate all identifiers and fields.
///
/// Callers receiving untrusted wire bytes must run [`super::json::check`] first so
/// raw buffer size, token lengths, and nesting are bounded before Serde runs.
///
/// # Errors
/// Returns [`DiscoveryCodecError::UnsupportedKind`] if `bombay.kind` is not
/// `"advertisement_withdrawal"`, or the first schema/version/identifier refusal.
pub fn decode_withdrawal(protected: &[u8]) -> Result<AdvertisementWithdrawal, DiscoveryCodecError> {
    let kind = peek_kind(protected)?;
    if kind.as_ref() != KIND_WITHDRAWAL {
        return Err(DiscoveryCodecError::UnsupportedKind);
    }
    let envelope: WireEnvelope<WireWithdrawal> =
        serde_json::from_slice(protected).map_err(DiscoveryCodecError::Malformed)?;
    decode_wire_withdrawal(envelope.bombay)
}

/// Decode either a [`NodeAdvertisement`] or [`AdvertisementWithdrawal`] by inspecting
/// `bombay.kind` before strictly validating the full pinned schema.
///
/// Callers receiving untrusted wire bytes must run [`super::json::check`] first so
/// raw buffer size, token lengths, and nesting are bounded before Serde runs.
///
/// # Errors
/// Returns [`DiscoveryCodecError::UnsupportedKind`] for any unknown kind, or
/// the first schema/version/identifier/limit refusal.
pub fn decode_discovery_message(
    protected: &[u8],
    limits: AdvertisementLimits,
) -> Result<DiscoveryMessage, DiscoveryCodecError> {
    let kind = peek_kind(protected)?;
    match kind.as_ref() {
        KIND_ADVERTISEMENT => {
            let envelope: WireEnvelope<WireAdvertisement> =
                serde_json::from_slice(protected).map_err(DiscoveryCodecError::Malformed)?;
            decode_wire_advertisement(envelope.bombay, limits).map(DiscoveryMessage::Advertisement)
        }
        KIND_WITHDRAWAL => {
            let envelope: WireEnvelope<WireWithdrawal> =
                serde_json::from_slice(protected).map_err(DiscoveryCodecError::Malformed)?;
            decode_wire_withdrawal(envelope.bombay).map(DiscoveryMessage::Withdrawal)
        }
        _ => Err(DiscoveryCodecError::UnsupportedKind),
    }
}
