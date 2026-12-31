//! The protected JSON envelope of one remote method call and its reply.
//!
//! The complete [`RequestBinding`] travels under the `bombay` key, so the
//! bounded [`json::check`](super::json::check) profile applies to it before
//! Serde decodes anything. The identity provider authenticates the exact
//! encoded bytes; this module never re-encodes received text.

use core::str::FromStr;
use std::sync::Arc;

use bytes::Bytes;
use serde::de::{DeserializeOwned, IgnoredAny};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

use super::binary_envelope::{
    self, BinaryWireError, DecodedBinaryRequest, WireEncoding, decode_cbor_value,
    encode_binary_request_preencoded, encode_cbor_value, is_binary_frame,
};

use crate::domain::wire::json;
use crate::domain::wire::query::{
    AcceptedReplyFrame, CommittedFraming, CommittedReplyFrame, DecodedReplyFrame,
    OverloadedReplyFrame, QueryCodecError, QueryWireDirective, ReplyMilestoneKind,
    ResponderIdentity, WireQueryDirective, decode_reply_frame as decode_domain_reply_frame,
};
use crate::ports::identity::{
    ActorHost, ActorName, AuthorityRevision, CallerSession, DeploymentId, DiscoveryEpoch,
    ForwardingHop, ForwardingLimits, ForwardingProvenance, ForwardingRefusal, IdentifierError,
    IdentityNameError, NodeAid, Operation, OperationName, OperationPermission, PrincipalAid,
    ProtocolName, RequestBinding, RequestScope, RuntimeSessionId, ScopedActorId, TenantId,
};

/// The only envelope version this build encodes and accepts.
const WIRE_VERSION: u64 = 1;
/// Domain separation tag for two-hop gateway forwarding attestations.
const FORWARD_ATTESTATION_DOMAIN: &[u8] = b"bombay/forward/v1\0";
/// Wire version byte for the Hop 2 `(origin_proof, gateway_proof)` attachment frame.
const FORWARDED_PROOFS_VERSION: u8 = 1;
/// Wire version byte for the 4-slice authenticated gateway discovery bundle.
const GATEWAY_DISCOVERY_BUNDLE_VERSION: u8 = 1;

/// Why protected bytes are not a well-formed Bombay call envelope.
#[derive(Debug, thiserror::Error)]
pub enum EnvelopeError {
    /// The bytes are not the expected JSON object.
    #[error("the protected envelope is not valid JSON for its shape")]
    Malformed(#[from] serde_json::Error),
    /// The envelope declares a version this build does not accept.
    #[error("the protected envelope declares unsupported version {found}")]
    Version {
        /// The declared version.
        found: u64,
    },
    /// A field does not hold one canonical KERI identifier.
    #[error("envelope field `{field}` is not a canonical identifier")]
    Identifier {
        /// The envelope field.
        field: &'static str,
        /// The identifier parser's refusal.
        #[source]
        cause: IdentifierError,
    },
    /// A field does not hold a valid identity name.
    #[error("envelope field `{field}` is not a valid name: {cause:?}")]
    Name {
        /// The envelope field.
        field: &'static str,
        /// The name validator's refusal.
        cause: IdentityNameError,
    },
    /// A reply names a different request than the one it answers.
    #[error("the reply is bound to a different request")]
    Binding,
    /// The envelope's forwarding provenance was refused.
    #[error("the envelope forwarding provenance was refused")]
    Forwarding(#[source] ForwardingRefusal),
    /// The forwarded proof frame is malformed.
    #[error("the forwarded proof frame is malformed")]
    ProofFrame,
    /// The envelope's query directive or reply framing failed validation.
    #[error("the envelope query framing was refused")]
    Query(#[source] QueryCodecError),
    /// The operation permission is not valid for RPC call envelopes (e.g. topic pub/sub).
    #[error("the operation permission is not supported for RPC call envelopes")]
    UnsupportedPermission,
    /// Binary CBOR wire framing or payload serialization failed (`B12`).
    #[error("the binary wire envelope is malformed")]
    Binary(#[source] BinaryWireError),
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Permission {
    Send,
    Stop,
    Administer,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct WireForwardingHop {
    gateway: Box<str>,
    runtime: Box<str>,
}

// Transparent: a revision is a bare integer on the wire. The impls live here and
// not on the type because the sans-IO auth domain compiles without Serde.
impl Serialize for AuthorityRevision {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.get().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for AuthorityRevision {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        u64::deserialize(deserializer).map(Self::new)
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WireBinding {
    version: u64,
    deployment: Box<str>,
    caller: Box<str>,
    caller_runtime: Box<str>,
    tenant: Box<str>,
    controller: Box<str>,
    actor: Box<str>,
    protocol: Box<str>,
    operation: Box<str>,
    permission: Permission,
    host: Box<str>,
    host_runtime: Box<str>,
    actor_generation: u64,
    sequence: u64,
    grant_issuer: Box<str>,
    authority_revision: AuthorityRevision,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    forwarding: Option<Vec<WireForwardingHop>>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CallRequest<Arguments> {
    bombay: WireBinding,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    query: Option<WireQueryDirective>,
    arguments: Arguments,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TypedCallRequest<Arguments> {
    bombay: WireBinding,
    arguments: Arguments,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CallRequestHead {
    bombay: WireBinding,
    #[serde(default)]
    query: Option<WireQueryDirective>,
    #[serde(rename = "arguments")]
    _arguments: IgnoredAny,
}

/// Untyped inbound request arguments preserved in their native wire encoding (`B12`).
#[derive(Debug)]
pub(crate) enum InboundPayload {
    Json(Value),
    Binary(Bytes),
}

#[cfg(test)]
impl InboundPayload {
    pub(crate) const fn as_json(&self) -> Option<&Value> {
        match self {
            Self::Json(value) => Some(value),
            Self::Binary(_) => None,
        }
    }

    pub(crate) fn into_json(self) -> Option<Value> {
        match self {
            Self::Json(value) => Some(value),
            Self::Binary(_) => None,
        }
    }
}

/// One decoded call: its claimed binding, validated query directive, and still-untyped arguments.
pub(crate) struct DecodedRequest {
    pub(crate) binding: RequestBinding,
    pub(crate) directive: QueryWireDirective,
    pub(crate) arguments: InboundPayload,
}

/// One decoded call with strongly typed arguments and zero intermediate `serde_json::Value`.
pub(crate) struct DecodedTypedRequest<Arguments> {
    pub(crate) binding: RequestBinding,
    pub(crate) arguments: Arguments,
}

/// Header-only decoded call metadata without allocating a `serde_json::Value` for `arguments`.
pub(crate) struct RequestHead {
    pub(crate) binding: RequestBinding,
    pub(crate) directive: QueryWireDirective,
}

/// Two-step decoded reply frame bound to the expected [`RequestBinding`].
pub(crate) enum DecodedReply<Output> {
    Accepted {
        responder: ResponderIdentity,
    },
    Committed {
        responder: ResponderIdentity,
        output: Output,
    },
    /// The responder shed the call before any method ran.
    Overloaded {
        responder: ResponderIdentity,
    },
}

impl<Output> DecodedReply<Output> {
    pub(crate) const fn responder(&self) -> &ResponderIdentity {
        match self {
            Self::Accepted { responder }
            | Self::Committed { responder, .. }
            | Self::Overloaded { responder } => responder,
        }
    }

    pub(crate) fn into_responder(self) -> ResponderIdentity {
        match self {
            Self::Accepted { responder }
            | Self::Committed { responder, .. }
            | Self::Overloaded { responder } => responder,
        }
    }
}

/// Header-only decoded reply metadata without allocating a `serde_json::Value` for `output`.
pub(crate) struct ReplyHead {
    pub(crate) milestone: ReplyMilestoneKind,
    pub(crate) responder: ResponderIdentity,
}

impl TryFrom<&RequestBinding> for WireBinding {
    type Error = EnvelopeError;

    fn try_from(binding: &RequestBinding) -> Result<Self, Self::Error> {
        let permission = match binding.scope.operation.permission {
            OperationPermission::Send => Permission::Send,
            OperationPermission::Stop => Permission::Stop,
            OperationPermission::Administer => Permission::Administer,
            OperationPermission::Publish | OperationPermission::Subscribe => {
                return Err(EnvelopeError::UnsupportedPermission);
            }
        };
        Ok(Self {
            version: WIRE_VERSION,
            deployment: binding.deployment.as_str().into(),
            caller: binding.caller.principal.to_qb64().into(),
            caller_runtime: binding.caller.runtime.as_str().into(),
            tenant: binding.scope.tenant.as_str().into(),
            controller: binding.scope.actor.controller.to_qb64().into(),
            actor: binding.scope.actor.name.as_str().into(),
            protocol: binding.scope.protocol.as_str().into(),
            operation: binding.scope.operation.name.as_str().into(),
            permission,
            host: binding.target.node.to_qb64().into(),
            host_runtime: binding.target.runtime.as_str().into(),
            actor_generation: binding.target.generation,
            sequence: binding.sequence,
            grant_issuer: binding.grant_issuer.to_qb64().into(),
            authority_revision: AuthorityRevision::new(binding.authority_revision),
            forwarding: binding.forwarding.as_ref().map(|provenance| {
                provenance
                    .hops()
                    .iter()
                    .map(|hop| WireForwardingHop {
                        gateway: hop.gateway.to_qb64().into(),
                        runtime: hop.runtime.as_str().into(),
                    })
                    .collect()
            }),
        })
    }
}

fn name<Name>(field: &'static str, text: Box<str>) -> Result<Name, EnvelopeError>
where
    Name: TryFrom<Box<str>, Error = IdentityNameError>,
{
    Name::try_from(text).map_err(|cause| EnvelopeError::Name { field, cause })
}

fn identifier<Aid>(field: &'static str, text: &str) -> Result<Aid, EnvelopeError>
where
    Aid: FromStr<Err = IdentifierError>,
{
    text.parse()
        .map_err(|cause| EnvelopeError::Identifier { field, cause })
}

impl TryFrom<WireBinding> for RequestBinding {
    type Error = EnvelopeError;

    fn try_from(wire: WireBinding) -> Result<Self, Self::Error> {
        if wire.version != WIRE_VERSION {
            return Err(EnvelopeError::Version {
                found: wire.version,
            });
        }
        let forwarding = match wire.forwarding {
            None => None,
            Some(raw_hops) => {
                let limits = ForwardingLimits::two_hop();
                if raw_hops.is_empty() {
                    return Err(EnvelopeError::Forwarding(ForwardingRefusal::Empty));
                }
                if raw_hops.len() > limits.max_hops.get() {
                    return Err(EnvelopeError::Forwarding(ForwardingRefusal::TooDeep));
                }
                let mut hops = Vec::with_capacity(raw_hops.len());
                for hop in raw_hops {
                    hops.push(ForwardingHop {
                        gateway: identifier::<NodeAid>("forwarding.gateway", &hop.gateway)?,
                        runtime: name::<RuntimeSessionId>("forwarding.runtime", hop.runtime)?,
                    });
                }
                Some(ForwardingProvenance::new(hops, limits).map_err(EnvelopeError::Forwarding)?)
            }
        };
        Ok(Self {
            caller: CallerSession {
                principal: identifier::<PrincipalAid>("caller", &wire.caller)?,
                runtime: name::<RuntimeSessionId>("caller_runtime", wire.caller_runtime)?,
            },
            deployment: name::<DeploymentId>("deployment", wire.deployment)?,
            scope: RequestScope {
                tenant: name::<TenantId>("tenant", wire.tenant)?,
                actor: ScopedActorId {
                    controller: identifier::<PrincipalAid>("controller", &wire.controller)?,
                    name: name::<ActorName>("actor", wire.actor)?,
                },
                protocol: name::<ProtocolName>("protocol", wire.protocol)?,
                operation: Operation {
                    name: name::<OperationName>("operation", wire.operation)?,
                    permission: match wire.permission {
                        Permission::Send => OperationPermission::Send,
                        Permission::Stop => OperationPermission::Stop,
                        Permission::Administer => OperationPermission::Administer,
                    },
                },
            },
            target: ActorHost {
                node: identifier::<NodeAid>("host", &wire.host)?,
                runtime: name::<RuntimeSessionId>("host_runtime", wire.host_runtime)?,
                generation: wire.actor_generation,
            },
            sequence: wire.sequence,
            grant_issuer: identifier::<PrincipalAid>("grant_issuer", &wire.grant_issuer)?,
            authority_revision: wire.authority_revision.get(),
            forwarding,
        })
    }
}

fn map_query_codec_error(cause: QueryCodecError) -> EnvelopeError {
    match cause {
        QueryCodecError::Malformed(serde_error) => EnvelopeError::Malformed(serde_error),
        other => EnvelopeError::Query(other),
    }
}

pub(crate) fn decode_directive(
    raw: Option<WireQueryDirective>,
) -> Result<QueryWireDirective, EnvelopeError> {
    match raw {
        None => Ok(QueryWireDirective::default_command()),
        Some(wire) => QueryWireDirective::try_from(wire).map_err(map_query_codec_error),
    }
}

/// Encode one call's binding, optional query directive, and arguments as the bytes a provider protects.
///
/// Omits `"query"` when `directive == QueryWireDirective::default_command()` so the default
/// command wire vector remains bit-for-bit identical.
pub(crate) fn encode_request_with_directive(
    binding: &RequestBinding,
    directive: QueryWireDirective,
    arguments: &impl Serialize,
) -> Result<Vec<u8>, EnvelopeError> {
    let query = (directive != QueryWireDirective::default_command())
        .then(|| WireQueryDirective::from(directive));
    Ok(serde_json::to_vec(&CallRequest {
        bombay: WireBinding::try_from(binding)?,
        query,
        arguments,
    })?)
}

/// Encode one call's binding and arguments with the default command directive.
pub(crate) fn encode_request(
    binding: &RequestBinding,
    arguments: &impl Serialize,
) -> Result<Vec<u8>, EnvelopeError> {
    encode_request_with_directive(binding, QueryWireDirective::default_command(), arguments)
}

pub(crate) fn decode_request(protected: &[u8]) -> Result<DecodedRequest, EnvelopeError> {
    if is_binary_frame(protected) {
        let DecodedBinaryRequest {
            binding,
            directive,
            payload,
        } = binary_envelope::decode_binary_request(protected)?;
        return Ok(DecodedRequest {
            binding,
            directive,
            arguments: InboundPayload::Binary(payload),
        });
    }
    let request: CallRequest<Value> = serde_json::from_slice(protected)?;
    let binding = RequestBinding::try_from(request.bombay)?;
    let directive = decode_directive(request.query)?;
    Ok(DecodedRequest {
        binding,
        directive,
        arguments: InboundPayload::Json(request.arguments),
    })
}

/// Decode one call's binding and strongly typed `arguments` directly from the JSON byte stream
/// without allocating an intermediate `serde_json::Value`.
pub(crate) fn decode_request_as<Arguments: DeserializeOwned>(
    protected: &[u8],
) -> Result<DecodedTypedRequest<Arguments>, EnvelopeError> {
    let request: TypedCallRequest<Arguments> = serde_json::from_slice(protected)?;
    let binding = RequestBinding::try_from(request.bombay)?;
    Ok(DecodedTypedRequest {
        binding,
        arguments: request.arguments,
    })
}

/// Decode one call's binding and query directive without allocating a `serde_json::Value`
/// for `arguments`, while still validating UTF-8 across the full buffer and enforcing
/// `deny_unknown_fields` and required `arguments`.
pub(crate) fn decode_request_head(protected: &[u8]) -> Result<RequestHead, EnvelopeError> {
    if is_binary_frame(protected) {
        return binary_envelope::decode_binary_request_head(protected);
    }
    let Ok(text) = core::str::from_utf8(protected) else {
        let decoded = decode_request(protected)?;
        return Ok(RequestHead {
            binding: decoded.binding,
            directive: decoded.directive,
        });
    };
    let request: CallRequestHead = serde_json::from_str(text)?;
    let binding = RequestBinding::try_from(request.bombay)?;
    let directive = decode_directive(request.query)?;
    Ok(RequestHead { binding, directive })
}

/// The binding a protected call envelope claims, for a provider to verify.
///
/// The claim is not evidence: the provider checks its proof, and the
/// receiving node checks the provider's verified claims against it.
///
/// # Errors
/// Returns the JSON, version, identifier, query directive, or name refusal.
pub fn request_binding(protected: &[u8]) -> Result<RequestBinding, EnvelopeError> {
    decode_request_head(protected).map(|head| head.binding)
}

/// Encode an authenticated `Accepted` milestone reply frame (carrying no `output` field).
pub(crate) fn encode_accepted_reply(
    binding: &RequestBinding,
    responder: &ResponderIdentity,
) -> Result<Vec<u8>, EnvelopeError> {
    Ok(serde_json::to_vec(&AcceptedReplyFrame::new(
        WireBinding::try_from(binding)?,
        responder,
    ))?)
}

/// Encode an authenticated `Overloaded` terminal reply frame (carrying no `output` field).
pub(crate) fn encode_overloaded_reply(
    binding: &RequestBinding,
    responder: &ResponderIdentity,
) -> Result<Vec<u8>, EnvelopeError> {
    Ok(serde_json::to_vec(&OverloadedReplyFrame::new(
        WireBinding::try_from(binding)?,
        responder,
    ))?)
}

/// Encode a `Committed` (or unframed legacy) terminal reply bound to `responder`.
pub(crate) fn encode_committed_reply(
    binding: &RequestBinding,
    responder: &ResponderIdentity,
    framing: CommittedFraming,
    output: &Value,
) -> Result<Vec<u8>, EnvelopeError> {
    let wire_binding = WireBinding::try_from(binding)?;
    let frame = match framing {
        CommittedFraming::Legacy => CommittedReplyFrame::legacy(wire_binding, output),
        CommittedFraming::Explicit => CommittedReplyFrame::framed(wire_binding, responder, output),
    };
    Ok(serde_json::to_vec(&frame)?)
}

/// Encode one method or job reply output as an unframed legacy reply.
pub(crate) fn encode_reply<Output: Serialize + ?Sized>(
    binding: &RequestBinding,
    output: &Output,
) -> Result<Vec<u8>, EnvelopeError> {
    Ok(serde_json::to_vec(&CommittedReplyFrame::legacy(
        WireBinding::try_from(binding)?,
        output,
    ))?)
}

/// Decode a verified `Accepted`, `Committed` or `Overloaded` reply frame bound to `expected`.
pub(crate) fn decode_reply_frame<Output: DeserializeOwned>(
    protected: &[u8],
    expected: &RequestBinding,
) -> Result<DecodedReply<Output>, EnvelopeError> {
    if is_binary_frame(protected) {
        return binary_envelope::decode_binary_committed_reply(protected, expected);
    }
    let decoded = decode_domain_reply_frame::<WireBinding, Output>(protected)
        .map_err(map_query_codec_error)?;
    match decoded {
        DecodedReplyFrame::Accepted { bombay, responder } => {
            if &RequestBinding::try_from(bombay)? != expected {
                return Err(EnvelopeError::Binding);
            }
            Ok(DecodedReply::Accepted { responder })
        }
        DecodedReplyFrame::Overloaded { bombay, responder } => {
            if &RequestBinding::try_from(bombay)? != expected {
                return Err(EnvelopeError::Binding);
            }
            Ok(DecodedReply::Overloaded { responder })
        }
        DecodedReplyFrame::Committed {
            bombay,
            responder,
            output,
            ..
        } => {
            if &RequestBinding::try_from(bombay)? != expected {
                return Err(EnvelopeError::Binding);
            }
            let responder = responder.unwrap_or_else(|| ResponderIdentity {
                host: expected.target.clone(),
                epoch: None,
            });
            Ok(DecodedReply::Committed { responder, output })
        }
    }
}

/// One verified method output still in its wire encoding.
///
/// The task that verified the reply does not know the output type; the caller decodes it.
#[derive(Debug)]
pub(crate) enum EncodedReply {
    Json(Value),
    Binary(Bytes),
}

impl EncodedReply {
    pub(crate) fn decode<Output: DeserializeOwned>(self) -> Result<Output, EnvelopeError> {
        match self {
            Self::Json(output) => Ok(serde_json::from_value(output)?),
            Self::Binary(output) => decode_cbor_value(&output).map_err(EnvelopeError::Binary),
        }
    }
}

/// Decode a verified reply frame bound to `expected`, leaving its output encoded.
pub(crate) fn decode_reply_encoded(
    protected: &[u8],
    expected: &RequestBinding,
) -> Result<DecodedReply<EncodedReply>, EnvelopeError> {
    if is_binary_frame(protected) {
        return binary_envelope::decode_binary_reply_encoded(protected, expected);
    }
    Ok(match decode_reply_frame::<Value>(protected, expected)? {
        DecodedReply::Accepted { responder } => DecodedReply::Accepted { responder },
        DecodedReply::Overloaded { responder } => DecodedReply::Overloaded { responder },
        DecodedReply::Committed { responder, output } => DecodedReply::Committed {
            responder,
            output: EncodedReply::Json(output),
        },
    })
}

/// The arguments of one call in their wire encoding.
///
/// The caller encodes them, so that the task that sends the call needs no argument type.
#[derive(Debug)]
pub(crate) enum EncodedArguments {
    Json(Value),
    Binary(Bytes),
}

impl EncodedArguments {
    pub(crate) fn encode(
        arguments: &impl Serialize,
        encoding: WireEncoding,
    ) -> Result<Self, EnvelopeError> {
        match encoding {
            WireEncoding::Json => Ok(Self::Json(serde_json::to_value(arguments)?)),
            WireEncoding::Binary => encode_cbor_value(arguments)
                .map(Self::Binary)
                .map_err(EnvelopeError::Binary),
        }
    }

    /// The bytes a provider protects for this call.
    pub(crate) fn request(
        &self,
        binding: &RequestBinding,
        directive: QueryWireDirective,
    ) -> Result<Vec<u8>, EnvelopeError> {
        match self {
            Self::Json(arguments) => encode_request_with_directive(binding, directive, arguments),
            Self::Binary(arguments) => {
                encode_binary_request_preencoded(binding, directive, arguments)
            }
        }
    }
}

/// Decode a verified reply's milestone and responder identity without allocating a
/// `serde_json::Value` for `output`.
pub(crate) fn peek_reply_head(
    protected: &[u8],
    expected: &RequestBinding,
) -> Result<ReplyHead, EnvelopeError> {
    if is_binary_frame(protected) {
        let responder = binary_envelope::peek_binary_reply_head(protected, expected)?;
        return Ok(ReplyHead {
            milestone: ReplyMilestoneKind::Committed,
            responder,
        });
    }
    match decode_reply_frame::<IgnoredAny>(protected, expected)? {
        DecodedReply::Accepted { responder } => Ok(ReplyHead {
            milestone: ReplyMilestoneKind::Accepted,
            responder,
        }),
        DecodedReply::Committed { responder, .. } => Ok(ReplyHead {
            milestone: ReplyMilestoneKind::Committed,
            responder,
        }),
        DecodedReply::Overloaded { responder } => Ok(ReplyHead {
            milestone: ReplyMilestoneKind::Overloaded,
            responder,
        }),
    }
}

/// Decode a verified terminal reply to exactly `expected`.
pub(crate) fn decode_reply<Output: DeserializeOwned>(
    protected: &[u8],
    expected: &RequestBinding,
) -> Result<Output, EnvelopeError> {
    match decode_reply_frame::<Output>(protected, expected)? {
        DecodedReply::Committed { output, .. } => Ok(output),
        DecodedReply::Accepted { .. } | DecodedReply::Overloaded { .. } => {
            Err(EnvelopeError::Binding)
        }
    }
}

/// Borrowed `(origin, gateway)` proofs decoded from a Hop 2 query attachment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ForwardedProofs<'a> {
    pub(crate) origin: &'a [u8],
    pub(crate) gateway: &'a [u8],
}

pub(super) fn frame_length(slice: &[u8]) -> Result<u32, EnvelopeError> {
    if slice.is_empty() {
        return Err(EnvelopeError::ProofFrame);
    }
    u32::try_from(slice.len()).map_err(|_overflow| EnvelopeError::ProofFrame)
}

/// Canonical domain-separated bytes protected by `ProofPurpose::Forward`:
/// `b"bombay/forward/v1\0" || u32_be(origin_protected.len()) || origin_protected || u32_be(origin_proof.len()) || origin_proof`.
pub(crate) fn encode_forward_attestation(
    origin_protected: &[u8],
    origin_proof: &[u8],
) -> Result<Vec<u8>, EnvelopeError> {
    let protected_len = frame_length(origin_protected)?;
    let proof_len = frame_length(origin_proof)?;
    let capacity = FORWARD_ATTESTATION_DOMAIN
        .len()
        .checked_add(4)
        .and_then(|total| total.checked_add(origin_protected.len()))
        .and_then(|total| total.checked_add(4))
        .and_then(|total| total.checked_add(origin_proof.len()))
        .ok_or(EnvelopeError::ProofFrame)?;
    let mut encoded = Vec::with_capacity(capacity);
    encoded.extend_from_slice(FORWARD_ATTESTATION_DOMAIN);
    encoded.extend_from_slice(&protected_len.to_be_bytes());
    encoded.extend_from_slice(origin_protected);
    encoded.extend_from_slice(&proof_len.to_be_bytes());
    encoded.extend_from_slice(origin_proof);
    Ok(encoded)
}

/// Frame `(origin_proof, gateway_proof)` for a Hop 2 query attachment:
/// `[1u8, u32_be(origin.len()), origin.., u32_be(gateway.len()), gateway..]`.
pub(crate) fn encode_forwarded_proofs(
    origin_proof: &[u8],
    gateway_proof: &[u8],
) -> Result<Vec<u8>, EnvelopeError> {
    let origin_len = frame_length(origin_proof)?;
    let gateway_len = frame_length(gateway_proof)?;
    let capacity = 1_usize
        .checked_add(4)
        .and_then(|total| total.checked_add(origin_proof.len()))
        .and_then(|total| total.checked_add(4))
        .and_then(|total| total.checked_add(gateway_proof.len()))
        .ok_or(EnvelopeError::ProofFrame)?;
    let mut encoded = Vec::with_capacity(capacity);
    encoded.push(FORWARDED_PROOFS_VERSION);
    encoded.extend_from_slice(&origin_len.to_be_bytes());
    encoded.extend_from_slice(origin_proof);
    encoded.extend_from_slice(&gateway_len.to_be_bytes());
    encoded.extend_from_slice(gateway_proof);
    Ok(encoded)
}

pub(super) fn take_framed_slice<'a>(cursor: &mut &'a [u8]) -> Result<&'a [u8], EnvelopeError> {
    let (len_bytes, rest) = cursor
        .split_at_checked(4)
        .ok_or(EnvelopeError::ProofFrame)?;
    let len_array: [u8; 4] = len_bytes
        .try_into()
        .map_err(|_slice| EnvelopeError::ProofFrame)?;
    let len = usize::try_from(u32::from_be_bytes(len_array))
        .map_err(|_overflow| EnvelopeError::ProofFrame)?;
    if len == 0 {
        return Err(EnvelopeError::ProofFrame);
    }
    let (slice, tail) = rest
        .split_at_checked(len)
        .ok_or(EnvelopeError::ProofFrame)?;
    *cursor = tail;
    Ok(slice)
}

/// Borrow `(origin, gateway)` from a Hop 2 query attachment without copying.
pub(crate) fn decode_forwarded_proofs(
    attachment: &[u8],
) -> Result<ForwardedProofs<'_>, EnvelopeError> {
    let (version, mut cursor) = attachment
        .split_at_checked(1)
        .ok_or(EnvelopeError::ProofFrame)?;
    if version != [FORWARDED_PROOFS_VERSION] {
        return Err(EnvelopeError::ProofFrame);
    }
    let origin = take_framed_slice(&mut cursor)?;
    let gateway = take_framed_slice(&mut cursor)?;
    if !cursor.is_empty() {
        return Err(EnvelopeError::ProofFrame);
    }
    Ok(ForwardedProofs { origin, gateway })
}

/// Atomic discovery reply returning gateway runtime, target runtime, and target epoch in one round trip.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DiscoveredForwardRoute {
    pub(crate) gateway_runtime: RuntimeSessionId,
    pub(crate) target_runtime: RuntimeSessionId,
    pub(crate) target_epoch: DiscoveryEpoch,
}

/// Signed discovery payload and proof pair shared across pull replies, push
/// publications, and gateway discovery bundles.
#[derive(Clone, Debug)]
pub(crate) struct SignedDiscovery {
    pub(crate) protected: Arc<[u8]>,
    pub(crate) proof: Arc<[u8]>,
}

/// Borrowed 4-slice authenticated gateway discovery bundle:
/// `[1u8, u32_be(gw_adv.len), gw_adv, u32_be(gw_proof.len), gw_proof, u32_be(tgt_adv.len), tgt_adv, u32_be(tgt_proof.len), tgt_proof]`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct GatewayDiscoveryBundle<'a> {
    pub(crate) gateway_protected: &'a [u8],
    pub(crate) gateway_proof: &'a [u8],
    pub(crate) target_protected: &'a [u8],
    pub(crate) target_proof: &'a [u8],
}

/// Pre-copy byte bound for one 4-slice framed [`GatewayDiscoveryBundle`].
#[must_use]
pub(crate) const fn max_gateway_discovery_bundle_bytes(limits: &json::Limits) -> usize {
    17_usize.saturating_add(
        2_usize.saturating_mul(
            limits
                .input_bytes
                .get()
                .saturating_add(limits.proof_bytes.get()),
        ),
    )
}

/// Encode two signed advertisements (`gateway`, `target`) into one framed bundle.
pub(crate) fn encode_gateway_discovery_bundle(
    gateway: &SignedDiscovery,
    target: &SignedDiscovery,
) -> Result<Vec<u8>, EnvelopeError> {
    let gw_adv_len = frame_length(&gateway.protected)?;
    let gw_proof_len = frame_length(&gateway.proof)?;
    let tgt_adv_len = frame_length(&target.protected)?;
    let tgt_proof_len = frame_length(&target.proof)?;
    let capacity = 17_usize
        .checked_add(gateway.protected.len())
        .and_then(|total| total.checked_add(gateway.proof.len()))
        .and_then(|total| total.checked_add(target.protected.len()))
        .and_then(|total| total.checked_add(target.proof.len()))
        .ok_or(EnvelopeError::ProofFrame)?;
    let mut out = Vec::with_capacity(capacity);
    out.push(GATEWAY_DISCOVERY_BUNDLE_VERSION);
    out.extend_from_slice(&gw_adv_len.to_be_bytes());
    out.extend_from_slice(&gateway.protected);
    out.extend_from_slice(&gw_proof_len.to_be_bytes());
    out.extend_from_slice(&gateway.proof);
    out.extend_from_slice(&tgt_adv_len.to_be_bytes());
    out.extend_from_slice(&target.protected);
    out.extend_from_slice(&tgt_proof_len.to_be_bytes());
    out.extend_from_slice(&target.proof);
    Ok(out)
}

/// Decode a framed [`GatewayDiscoveryBundle`] without copying its four slices.
pub(crate) fn decode_gateway_discovery_bundle(
    bytes: &[u8],
) -> Result<GatewayDiscoveryBundle<'_>, EnvelopeError> {
    let (version, mut cursor) = bytes.split_at_checked(1).ok_or(EnvelopeError::ProofFrame)?;
    if version != [GATEWAY_DISCOVERY_BUNDLE_VERSION] {
        return Err(EnvelopeError::ProofFrame);
    }
    let gateway_protected = take_framed_slice(&mut cursor)?;
    let gateway_proof = take_framed_slice(&mut cursor)?;
    let target_protected = take_framed_slice(&mut cursor)?;
    let target_proof = take_framed_slice(&mut cursor)?;
    if !cursor.is_empty() {
        return Err(EnvelopeError::ProofFrame);
    }
    Ok(GatewayDiscoveryBundle {
        gateway_protected,
        gateway_proof,
        target_protected,
        target_proof,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const CALLER_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const HOST_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    fn sample_binding(permission: OperationPermission) -> RequestBinding {
        let host: NodeAid = HOST_AID.parse().expect("valid host AID");
        RequestBinding {
            caller: CallerSession {
                principal: CALLER_AID.parse().expect("valid caller AID"),
                runtime: RuntimeSessionId::try_from(Box::from("caller-rt")).expect("valid"),
            },
            deployment: DeploymentId::try_from(Box::from("prod")).expect("valid"),
            scope: RequestScope {
                tenant: TenantId::default(),
                actor: ScopedActorId {
                    controller: PrincipalAid::from(host.clone()),
                    name: ActorName::try_from(Box::from("Counter")).expect("valid"),
                },
                protocol: ProtocolName::try_from(Box::from("Counter")).expect("valid"),
                operation: Operation {
                    name: OperationName::try_from(Box::from("op")).expect("valid"),
                    permission,
                },
            },
            target: ActorHost {
                node: host,
                runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid"),
                generation: 1,
            },
            sequence: 1,
            grant_issuer: CALLER_AID.parse().expect("valid issuer AID"),
            authority_revision: 1,
            forwarding: None,
        }
    }

    #[test]
    fn an_authority_revision_is_a_bare_integer_on_the_wire() {
        let revision = AuthorityRevision::new(u64::MAX);
        let encoded = serde_json::to_string(&revision).expect("encodes");
        assert_eq!(encoded, "18446744073709551615");
        let decoded: AuthorityRevision = serde_json::from_str(&encoded).expect("decodes");
        assert_eq!(decoded, revision);
    }

    #[test]
    fn rpc_envelope_rejects_topic_permissions_fail_closed() {
        let responder = ResponderIdentity {
            host: sample_binding(OperationPermission::Send).target,
            epoch: None,
        };
        for permission in [OperationPermission::Publish, OperationPermission::Subscribe] {
            let binding = sample_binding(permission);
            assert!(matches!(
                encode_request(&binding, &Value::Null),
                Err(EnvelopeError::UnsupportedPermission)
            ));
            assert!(matches!(
                encode_reply(&binding, &Value::Null),
                Err(EnvelopeError::UnsupportedPermission)
            ));
            assert!(matches!(
                encode_accepted_reply(&binding, &responder),
                Err(EnvelopeError::UnsupportedPermission)
            ));
            assert!(matches!(
                encode_committed_reply(
                    &binding,
                    &responder,
                    CommittedFraming::Legacy,
                    &Value::Null
                ),
                Err(EnvelopeError::UnsupportedPermission)
            ));
            assert!(matches!(
                encode_committed_reply(
                    &binding,
                    &responder,
                    CommittedFraming::Explicit,
                    &Value::Null
                ),
                Err(EnvelopeError::UnsupportedPermission)
            ));
        }

        // Wire JSON attempting to decode topic permissions into RPC envelopes fails closed.
        let valid = sample_binding(OperationPermission::Send);
        let encoded = encode_request(&valid, &Value::Null).expect("valid send encodes");
        let base: Value = serde_json::from_slice(&encoded).expect("valid json");
        for wire_permission in ["publish", "subscribe"] {
            let mut tampered = base.clone();
            tampered["bombay"]["permission"] = Value::String(wire_permission.to_owned());
            let bytes = serde_json::to_vec(&tampered).expect("serialize tampered");
            assert!(matches!(
                decode_request(&bytes),
                Err(EnvelopeError::Malformed(_))
            ));
        }
    }
}
