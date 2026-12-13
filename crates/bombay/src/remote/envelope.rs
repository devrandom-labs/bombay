//! The protected JSON envelope of one remote method call and its reply.
//!
//! The complete [`RequestBinding`] travels under the `bombay` key, so the
//! bounded [`json::check`](super::json::check) profile applies to it before
//! Serde decodes anything. The identity provider authenticates the exact
//! encoded bytes; this module never re-encodes received text.

use core::str::FromStr;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::ports::identity::{
    ActorHost, ActorName, CallerSession, DeploymentId, ForwardingHop, ForwardingLimits,
    ForwardingProvenance, ForwardingRefusal, IdentifierError, IdentityNameError, NodeAid,
    Operation, OperationName, OperationPermission, PrincipalAid, ProtocolName, RequestBinding,
    RequestScope, RuntimeSessionId, ScopedActorId, TenantId,
};

/// The only envelope version this build encodes and accepts.
const WIRE_VERSION: u64 = 1;
/// Domain separation tag for two-hop gateway forwarding attestations.
const FORWARD_ATTESTATION_DOMAIN: &[u8] = b"bombay/forward/v1\0";
/// Wire version byte for the Hop 2 `(origin_proof, gateway_proof)` attachment frame.
const FORWARDED_PROOFS_VERSION: u8 = 1;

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

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct WireBinding {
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
    authority_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    forwarding: Option<Vec<WireForwardingHop>>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CallRequest<Arguments> {
    bombay: WireBinding,
    arguments: Arguments,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Reply<Output> {
    bombay: WireBinding,
    output: Output,
}

/// One decoded call: its claimed binding and its still-untyped arguments.
pub(crate) struct DecodedRequest {
    pub(crate) binding: RequestBinding,
    pub(crate) arguments: Value,
}

impl From<&RequestBinding> for WireBinding {
    fn from(binding: &RequestBinding) -> Self {
        Self {
            version: WIRE_VERSION,
            deployment: binding.deployment.as_str().into(),
            caller: binding.caller.principal.to_qb64().into(),
            caller_runtime: binding.caller.runtime.as_str().into(),
            tenant: binding.scope.tenant.as_str().into(),
            controller: binding.scope.actor.controller.to_qb64().into(),
            actor: binding.scope.actor.name.as_str().into(),
            protocol: binding.scope.protocol.as_str().into(),
            operation: binding.scope.operation.name.as_str().into(),
            permission: match binding.scope.operation.permission {
                OperationPermission::Send => Permission::Send,
                OperationPermission::Stop => Permission::Stop,
                OperationPermission::Administer => Permission::Administer,
            },
            host: binding.target.node.to_qb64().into(),
            host_runtime: binding.target.runtime.as_str().into(),
            actor_generation: binding.target.generation,
            sequence: binding.sequence,
            grant_issuer: binding.grant_issuer.to_qb64().into(),
            authority_revision: binding.authority_revision,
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
        }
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
            authority_revision: wire.authority_revision,
            forwarding,
        })
    }
}

/// Encode one call's binding and arguments as the bytes a provider protects.
pub(crate) fn encode_request(
    binding: &RequestBinding,
    arguments: &impl Serialize,
) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(&CallRequest {
        bombay: WireBinding::from(binding),
        arguments,
    })
}

pub(crate) fn decode_request(protected: &[u8]) -> Result<DecodedRequest, EnvelopeError> {
    let request: CallRequest<Value> = serde_json::from_slice(protected)?;
    Ok(DecodedRequest {
        binding: request.bombay.try_into()?,
        arguments: request.arguments,
    })
}

/// The binding a protected call envelope claims, for a provider to verify.
///
/// The claim is not evidence: the provider checks its proof, and the
/// receiving node checks the provider's verified claims against it.
///
/// # Errors
/// Returns the JSON, version, identifier or name refusal.
pub fn request_binding(protected: &[u8]) -> Result<RequestBinding, EnvelopeError> {
    decode_request(protected).map(|request| request.binding)
}

/// Encode one method's output as the reply bytes a provider protects.
pub(crate) fn encode_reply(
    binding: &RequestBinding,
    output: &Value,
) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(&Reply {
        bombay: WireBinding::from(binding),
        output,
    })
}

/// Decode a verified reply to exactly `expected`.
pub(crate) fn decode_reply<Output: DeserializeOwned>(
    protected: &[u8],
    expected: &RequestBinding,
) -> Result<Output, EnvelopeError> {
    let reply: Reply<Output> = serde_json::from_slice(protected)?;
    if &RequestBinding::try_from(reply.bombay)? != expected {
        return Err(EnvelopeError::Binding);
    }
    Ok(reply.output)
}

/// Borrowed `(origin, gateway)` proofs decoded from a Hop 2 query attachment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ForwardedProofs<'a> {
    pub(crate) origin: &'a [u8],
    pub(crate) gateway: &'a [u8],
}

fn frame_length(slice: &[u8]) -> Result<u32, EnvelopeError> {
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

fn take_framed_slice<'a>(cursor: &mut &'a [u8]) -> Result<&'a [u8], EnvelopeError> {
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

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct WireGatewayDiscovery {
    gateway_runtime: Box<str>,
    target_runtime: Box<str>,
}

/// Atomic discovery reply returning both gateway and target runtimes in one round trip.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DiscoveredForwardRoute {
    pub(crate) gateway_runtime: RuntimeSessionId,
    pub(crate) target_runtime: RuntimeSessionId,
}

/// Encode a gateway's atomic discovery response for a target node's runtime.
pub(crate) fn encode_gateway_discovery(
    gateway_runtime: &RuntimeSessionId,
    target_runtime: &RuntimeSessionId,
) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(&WireGatewayDiscovery {
        gateway_runtime: gateway_runtime.as_str().into(),
        target_runtime: target_runtime.as_str().into(),
    })
}

/// Decode a gateway's atomic discovery response into validated runtime session identifiers.
pub(crate) fn decode_gateway_discovery(
    bytes: &[u8],
) -> Result<DiscoveredForwardRoute, EnvelopeError> {
    let wire: WireGatewayDiscovery = serde_json::from_slice(bytes)?;
    Ok(DiscoveredForwardRoute {
        gateway_runtime: name::<RuntimeSessionId>("gateway_runtime", wire.gateway_runtime)?,
        target_runtime: name::<RuntimeSessionId>("target_runtime", wire.target_runtime)?,
    })
}
