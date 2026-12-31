//! Pinned bounded JSON wire codec and bijective concrete route key builder for
//! distributed topic publications (`TOPIC-01`, `TOPIC-02`, `TOPIC-04`).
//!
//! Callers at untrusted ingress boundaries MUST run [`super::json::check`]
//! BEFORE calling [`decode_topic_publication`] so raw buffer size, proof size,
//! decoded token bytes, nesting depth, and parser states are bounded prior to
//! Serde deserialization.

use core::fmt;
use core::num::NonZeroU64;
use core::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::domain::auth::{
    ActorName, AuthorityTime, ConcreteSegmentError, DeploymentId, DiscoveryEpoch, IdentifierError,
    IdentityNameError, NodeAid, PrincipalAid, RuntimeSessionId, ScopedActorId, TenantId,
    TopicContract, TopicName, TopicPublicationBinding, TopicPublisherId,
    validate_concrete_segments,
};

use super::key::{self, QueryKey};

/// Topic publication envelope JSON schema version encoded and accepted by this
/// build.
pub const TOPIC_ENVELOPE_VERSION: u64 = 1;

/// Canonical Zenoh key prefix for Bombay distributed topics.
pub const TOPIC_ROUTE_PREFIX: &str = "bombay/v1-topic";

const KIND_TOPIC_PUBLICATION: &str = "topic_publication";

/// Why a canonical topic Zenoh key could not be built.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TopicKeyError {
    /// `deployment` or `tenant` contained `'/'`, which would alias across
    /// key segments.
    SegmentSeparator { field: &'static str },
    /// `deployment` or `tenant` failed concrete single-segment validation.
    InvalidSegment {
        field: &'static str,
        cause: ConcreteSegmentError,
    },
    /// The composed topic route key failed [`QueryKey`] validation.
    Key(key::Error),
}

impl fmt::Display for TopicKeyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SegmentSeparator { field } => {
                write!(formatter, "topic key field `{field}` must not contain '/'")
            }
            Self::InvalidSegment { field, cause } => {
                write!(formatter, "topic key field `{field}` is invalid: {cause}")
            }
            Self::Key(cause) => write!(formatter, "topic key is invalid: {cause}"),
        }
    }
}

impl std::error::Error for TopicKeyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::SegmentSeparator { .. } => None,
            Self::InvalidSegment { cause, .. } => Some(cause),
            Self::Key(cause) => Some(cause),
        }
    }
}

fn validate_single_segment(field: &'static str, value: &str) -> Result<(), TopicKeyError> {
    if value.contains('/') {
        return Err(TopicKeyError::SegmentSeparator { field });
    }
    validate_concrete_segments(value, key::MAX_BYTES)
        .map_err(|cause| TopicKeyError::InvalidSegment { field, cause })
}

/// Build the canonical concrete Zenoh key
/// `bombay/v1-topic/<deployment>/<tenant>/<topic>`.
///
/// Explicitly rejects `'/'` inside `deployment` and `tenant` (in addition to
/// `validate_concrete_segments`), preventing cross-tenant key aliasing (e.g.
/// tenant `"a/b"` + topic `"c"` vs tenant `"a"` + topic `"b/c"`), then
/// validates the full key as a [`QueryKey`].
///
/// # Errors
/// Returns [`TopicKeyError`] if `deployment` or `tenant` is not a valid single
/// concrete segment or the composed key violates [`QueryKey`] bounds.
pub fn topic_key(
    deployment: &DeploymentId,
    tenant: &TenantId,
    topic: &TopicName,
) -> Result<QueryKey, TopicKeyError> {
    validate_single_segment("deployment", deployment.as_str())?;
    validate_single_segment("tenant", tenant.as_str())?;
    let composed = format!(
        "{TOPIC_ROUTE_PREFIX}/{}/{}/{}",
        deployment.as_str(),
        tenant.as_str(),
        topic.as_str()
    );
    QueryKey::try_from(composed).map_err(TopicKeyError::Key)
}

/// Decoded topic publication envelope with validated binding and still-untyped
/// JSON payload.
#[derive(Debug, Eq, PartialEq)]
pub struct DecodedTopicPublication {
    pub binding: TopicPublicationBinding,
    pub payload: serde_json::Value,
}

/// Why a topic publication wire payload could not be decoded into a validated
/// [`DecodedTopicPublication`].
#[must_use]
#[derive(Debug)]
pub enum TopicCodecError {
    /// Bytes were not valid JSON for the pinned topic publication schema.
    Malformed(serde_json::Error),
    /// The `bombay.kind` discriminator was not `"topic_publication"`.
    UnsupportedKind,
    /// The `bombay.version` envelope format version is not
    /// [`TOPIC_ENVELOPE_VERSION`].
    Version { found: u64 },
    /// `schema_version` was zero.
    ZeroSchemaVersion,
    /// A fenced epoch value was zero.
    ZeroEpoch,
    /// `sequence` was `u64::MAX`.
    ExhaustedSequence,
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
    /// The topic name failed concrete-segment validation.
    Topic(ConcreteSegmentError),
}

impl fmt::Display for TopicCodecError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed(_) => {
                formatter.write_str("topic publication payload is not valid JSON for its schema")
            }
            Self::UnsupportedKind => {
                formatter.write_str("topic publication payload has unsupported kind")
            }
            Self::Version { found } => {
                write!(
                    formatter,
                    "topic publication payload declares unsupported envelope version {found}"
                )
            }
            Self::ZeroSchemaVersion => {
                formatter.write_str("topic publication schema_version must be non-zero")
            }
            Self::ZeroEpoch => formatter.write_str("fenced topic epoch must be non-zero"),
            Self::ExhaustedSequence => {
                formatter.write_str("topic publication sequence u64::MAX is exhausted")
            }
            Self::Identifier { field, .. } => {
                write!(
                    formatter,
                    "topic publication field `{field}` is not a canonical identifier"
                )
            }
            Self::Name { field, .. } => {
                write!(
                    formatter,
                    "topic publication field `{field}` is not a valid name"
                )
            }
            Self::Topic(cause) => write!(formatter, "topic name invalid: {cause}"),
        }
    }
}

impl std::error::Error for TopicCodecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Malformed(cause) => Some(cause),
            Self::Identifier { cause, .. } => Some(cause),
            Self::Topic(cause) => Some(cause),
            Self::UnsupportedKind
            | Self::Version { .. }
            | Self::ZeroSchemaVersion
            | Self::ZeroEpoch
            | Self::ExhaustedSequence
            | Self::Name { .. } => None,
        }
    }
}

#[derive(Deserialize)]
struct WireEnvelopePeek {
    bombay: WireKindPeek,
}

#[derive(Deserialize)]
struct WireKindPeek {
    kind: Box<str>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum WireEpoch {
    Volatile {},
    Fenced { value: u64 },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum WireTopicContract {
    Ephemeral,
    ReplayableHistory,
}

/// The pinned JSON form of a [`TopicPublicationBinding`], without a payload.
///
/// A publication envelope carries one beside its payload. A reply that
/// describes a publishing session rather than one publication carries one by
/// itself; [`Self::into_binding`] validates it like an envelope's.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WireTopicPublication {
    kind: Box<str>,
    version: u64,
    deployment: Box<str>,
    tenant: Box<str>,
    topic: Box<str>,
    contract: WireTopicContract,
    schema_version: u64,
    publisher_node: Box<str>,
    publisher_principal: Box<str>,
    publisher_runtime: Box<str>,
    publisher_controller: Box<str>,
    publisher_actor: Box<str>,
    epoch: WireEpoch,
    sequence: u64,
    grant_issuer: Box<str>,
    authority_revision: u64,
    expires_at: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireTopicEnvelope<Payload> {
    bombay: WireTopicPublication,
    payload: Payload,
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
    type Error = TopicCodecError;

    fn try_from(epoch: WireEpoch) -> Result<Self, Self::Error> {
        match epoch {
            WireEpoch::Volatile {} => Ok(Self::Volatile),
            WireEpoch::Fenced { value } => NonZeroU64::new(value)
                .map(Self::Fenced)
                .ok_or(TopicCodecError::ZeroEpoch),
        }
    }
}

impl From<TopicContract> for WireTopicContract {
    fn from(contract: TopicContract) -> Self {
        match contract {
            TopicContract::Ephemeral => Self::Ephemeral,
            TopicContract::ReplayableHistory => Self::ReplayableHistory,
        }
    }
}

impl From<WireTopicContract> for TopicContract {
    fn from(contract: WireTopicContract) -> Self {
        match contract {
            WireTopicContract::Ephemeral => Self::Ephemeral,
            WireTopicContract::ReplayableHistory => Self::ReplayableHistory,
        }
    }
}

impl From<&TopicPublicationBinding> for WireTopicPublication {
    fn from(binding: &TopicPublicationBinding) -> Self {
        Self {
            kind: KIND_TOPIC_PUBLICATION.into(),
            version: TOPIC_ENVELOPE_VERSION,
            deployment: binding.deployment.as_str().into(),
            tenant: binding.tenant.as_str().into(),
            topic: binding.topic.as_str().into(),
            contract: WireTopicContract::from(binding.contract),
            schema_version: binding.schema_version.get(),
            publisher_node: binding.publisher.node.to_qb64().into(),
            publisher_principal: binding.publisher.principal.to_qb64().into(),
            publisher_runtime: binding.publisher.runtime.as_str().into(),
            publisher_controller: binding.publisher.actor.controller.to_qb64().into(),
            publisher_actor: binding.publisher.actor.name.as_str().into(),
            epoch: WireEpoch::from(binding.epoch),
            sequence: binding.sequence,
            grant_issuer: binding.grant_issuer.to_qb64().into(),
            authority_revision: binding.authority_revision,
            expires_at: binding.expires_at.0,
        }
    }
}

fn decode_name<Name>(field: &'static str, text: Box<str>) -> Result<Name, TopicCodecError>
where
    Name: TryFrom<Box<str>, Error = IdentityNameError>,
{
    Name::try_from(text).map_err(|cause| TopicCodecError::Name { field, cause })
}

fn decode_identifier<Aid>(field: &'static str, text: &str) -> Result<Aid, TopicCodecError>
where
    Aid: FromStr<Err = IdentifierError>,
{
    text.parse()
        .map_err(|cause| TopicCodecError::Identifier { field, cause })
}

impl WireTopicPublication {
    /// The topic name as it travels, before validation.
    #[must_use]
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// Validate every metadata field, identifier and bound.
    ///
    /// # Errors
    /// Returns the first schema, version, identifier, name or sequence refusal.
    pub fn into_binding(self) -> Result<TopicPublicationBinding, TopicCodecError> {
        decode_wire_binding(self)
    }
}

fn decode_wire_binding(
    wire: WireTopicPublication,
) -> Result<TopicPublicationBinding, TopicCodecError> {
    if wire.version != TOPIC_ENVELOPE_VERSION {
        return Err(TopicCodecError::Version {
            found: wire.version,
        });
    }
    let schema_version =
        NonZeroU64::new(wire.schema_version).ok_or(TopicCodecError::ZeroSchemaVersion)?;
    let epoch = DiscoveryEpoch::try_from(wire.epoch)?;
    if wire.sequence == u64::MAX {
        return Err(TopicCodecError::ExhaustedSequence);
    }
    let deployment = decode_name::<DeploymentId>("deployment", wire.deployment)?;
    let tenant = decode_name::<TenantId>("tenant", wire.tenant)?;
    let topic = TopicName::try_from(wire.topic).map_err(TopicCodecError::Topic)?;
    let publisher = TopicPublisherId {
        node: decode_identifier::<NodeAid>("publisher_node", &wire.publisher_node)?,
        principal: decode_identifier::<PrincipalAid>(
            "publisher_principal",
            &wire.publisher_principal,
        )?,
        runtime: decode_name::<RuntimeSessionId>("publisher_runtime", wire.publisher_runtime)?,
        actor: ScopedActorId {
            controller: decode_identifier::<PrincipalAid>(
                "publisher_controller",
                &wire.publisher_controller,
            )?,
            name: decode_name::<ActorName>("publisher_actor", wire.publisher_actor)?,
        },
    };
    let grant_issuer = decode_identifier::<PrincipalAid>("grant_issuer", &wire.grant_issuer)?;
    Ok(TopicPublicationBinding {
        deployment,
        tenant,
        topic,
        contract: TopicContract::from(wire.contract),
        schema_version,
        publisher,
        epoch,
        sequence: wire.sequence,
        grant_issuer,
        authority_revision: wire.authority_revision,
        expires_at: AuthorityTime(wire.expires_at),
    })
}

/// Encode a validated [`TopicPublicationBinding`] and typed payload into the
/// pinned JSON bytes a provider protects.
///
/// # Errors
/// Returns any underlying JSON serialization error.
pub fn encode_topic_publication<Payload: Serialize>(
    binding: &TopicPublicationBinding,
    payload: &Payload,
) -> Result<Vec<u8>, serde_json::Error> {
    frame_topic_publication(binding, &serde_json::to_string(payload)?)
}

/// Frame `payload_json`, one already serialized JSON value, exactly as
/// [`encode_topic_publication`] encodes the value it came from.
///
/// # Errors
/// Returns any underlying JSON serialization error of the metadata.
pub(crate) fn frame_topic_publication(
    binding: &TopicPublicationBinding,
    payload_json: &str,
) -> Result<Vec<u8>, serde_json::Error> {
    let bombay = serde_json::to_vec(&WireTopicPublication::from(binding))?;
    let framed: [&[u8]; 5] = [
        br#"{"bombay":"#,
        &bombay,
        br#","payload":"#,
        payload_json.as_bytes(),
        b"}",
    ];
    Ok(framed.concat())
}

/// Decode a pinned JSON topic publication envelope and validate all metadata
/// fields, identifiers, and bounds.
///
/// Callers receiving untrusted wire bytes MUST run [`super::json::check`]
/// first so raw buffer size, proof size, token lengths, nesting, and parser
/// states are bounded before Serde runs.
///
/// # Errors
/// Returns [`TopicCodecError::UnsupportedKind`] if `bombay.kind` is not
/// `"topic_publication"`, or the first schema/version/identifier/name/sequence
/// refusal.
pub fn decode_topic_publication(
    protected: &[u8],
) -> Result<DecodedTopicPublication, TopicCodecError> {
    let peek: WireEnvelopePeek =
        serde_json::from_slice(protected).map_err(TopicCodecError::Malformed)?;
    if peek.bombay.kind.as_ref() != KIND_TOPIC_PUBLICATION {
        return Err(TopicCodecError::UnsupportedKind);
    }
    let envelope: WireTopicEnvelope<serde_json::Value> =
        serde_json::from_slice(protected).map_err(TopicCodecError::Malformed)?;
    let binding = decode_wire_binding(envelope.bombay)?;
    Ok(DecodedTopicPublication {
        binding,
        payload: envelope.payload,
    })
}
