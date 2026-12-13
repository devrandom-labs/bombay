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
    ActorHost, ActorName, CallerSession, DeploymentId, IdentifierError, IdentityNameError, NodeAid,
    Operation, OperationName, OperationPermission, PrincipalAid, ProtocolName, RequestBinding,
    RequestScope, RuntimeSessionId, ScopedActorId, TenantId,
};

/// The only envelope version this build encodes and accepts.
const WIRE_VERSION: u64 = 1;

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
            forwarding: None,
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
