//! The proof that binds one ephemeral TLS 1.3 key to a KERI node identifier.
//!
//! A node presents a self-signed carrier certificate whose critical extension holds a
//! [`TransportBindingProof`]. Everything here is a pure decision over that proof: the
//! caller supplies the peer's key, the clock reading and the revocations.

use core::error::Error;
use core::fmt;

use bytes::Bytes;
use ciborium::de::from_reader;
use ciborium::ser::into_writer;
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;

use super::{
    DeploymentId, IdentifierError, IdentityNameError, NodeAid, PrincipalAid, RevocationView,
    RuntimeSessionId,
};

/// The critical X.509v3 extension that carries the CBOR of a [`TransportBindingProof`].
pub const BOMBAY_TLS_BINDING_OID: &[u64] = &[1, 3, 6, 1, 4, 1, 99999, 28, 1];

/// Largest encoded binding or admission grant that is decoded at all.
pub const MAX_TRANSPORT_BINDING_BYTES: usize = 65_536;

/// How far a peer's clock may run ahead of this node's.
pub const MAX_CLOCK_LEAD_MILLIS: u64 = 300_000;

const SPKI_CONTEXT: &str = "bombay.tls.spki.v1";
const BINDING_DOMAIN: &[u8] = b"bombay.tls.binding.v1\0";
const GRANT_DOMAIN: &[u8] = b"bombay.mesh.admission.v1\0";

/// What a link may be used for once its peer is verified.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum BindingScope {
    /// A node of the mesh that speaks for its own identifier only.
    ClusterMember,
    /// A node of the mesh that also relays the routes of other nodes.
    ClusterRouter,
    /// A node outside the mesh that dialed one node's federated exposures.
    FederatedPointToPoint,
}

/// A node's signed statement that one TLS key speaks for it.
///
/// `key_events` and `admission_grant` are covered by the signature.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransportBindingProof {
    pub node_aid: NodeAid,
    pub deployment: DeploymentId,
    pub runtime_id: RuntimeSessionId,
    /// [`tls_spki_digest`] of the carrier's public key.
    pub tls_spki_blake3: [u8; 32],
    pub issued_at_ms: u64,
    pub expires_at_ms: u64,
    pub scope: BindingScope,
    /// The key event log of `node_aid`, from which a verifier derives its current keys.
    pub key_events: Option<Bytes>,
    /// An encoded [`MeshAdmissionGrant`] naming `node_aid` as its holder.
    pub admission_grant: Option<Bytes>,
    /// The provider's signature over [`Self::signed_bytes`].
    pub signature: Bytes,
}

/// An issuer's signed permission for one node to join a mesh.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MeshAdmissionGrant {
    pub issuer: PrincipalAid,
    pub holder: NodeAid,
    pub deployment: DeploymentId,
    /// The widest scope granted: [`BindingScope::ClusterRouter`] includes membership.
    pub scope: BindingScope,
    pub expires_at_ms: u64,
    /// The key event log of `issuer`, from which a verifier derives its current keys.
    pub key_events: Option<Bytes>,
    /// The issuer's signature over [`Self::signed_bytes`].
    pub signature: Bytes,
}

/// Why the bytes of a binding or admission grant were not read.
#[derive(Debug, thiserror::Error)]
pub enum TransportBindingCodecError {
    #[error("the encoding has {actual} bytes; at most {MAX_TRANSPORT_BINDING_BYTES} are read")]
    TooLarge { actual: usize },
    #[error("the encoding is not the expected CBOR value")]
    Malformed(#[source] ciborium::de::Error<std::io::Error>),
    #[error("the value could not be encoded")]
    Encode(#[source] ciborium::ser::Error<std::io::Error>),
    #[error("the bytes are not the one canonical encoding of their value")]
    NotCanonical,
    #[error("the identifier `{field}` is not a KERI identifier")]
    Identifier {
        field: &'static str,
        #[source]
        cause: IdentifierError,
    },
    #[error("the name `{field}` is invalid: {cause:?}")]
    Name {
        field: &'static str,
        cause: IdentityNameError,
    },
}

/// Why a peer's binding does not authorize its link.
#[derive(Debug, thiserror::Error)]
pub enum TransportBindingRefusal {
    #[error("the binding could not be read")]
    Codec(#[from] TransportBindingCodecError),
    #[error("the binding names another TLS key")]
    KeyMismatch,
    #[error("the binding is not valid yet")]
    NotYetValid,
    #[error("the binding has expired")]
    Expired,
    #[error("the binding belongs to deployment `{}`", .found.as_str())]
    Deployment { found: DeploymentId },
    #[error("the link leads to node {found}")]
    UnexpectedNode { found: NodeAid },
    #[error("a {found} link is not accepted here")]
    Scope { found: BindingScope },
    #[error("the authority of node {node} is revoked")]
    Revoked { node: NodeAid },
    #[error("the mesh requires an admission grant and the binding has none")]
    MissingAdmission,
    #[error("the admission grant was issued by {found}")]
    AdmissionIssuer { found: PrincipalAid },
    #[error("the authority of the admission issuer is revoked")]
    AdmissionIssuerRevoked,
    #[error("the admission grant does not cover this node, deployment and scope")]
    AdmissionBinding,
    #[error("the admission grant has expired")]
    AdmissionExpired,
    #[error("the signature by {signer} was refused")]
    Signature {
        signer: PrincipalAid,
        #[source]
        cause: AidSignatureRefusal,
    },
}

/// Why an identifier's signature was not accepted or not made.
#[derive(Debug, thiserror::Error)]
pub enum AidSignatureRefusal {
    #[error("the signature does not match")]
    Mismatch,
    /// The identifier may have rotated its keys, and no key events came with the signature.
    #[error("the current keys of this identifier are not known to the identity provider")]
    KeyStateUnresolved,
    /// The key events that came with the signature do not establish the identifier's keys.
    #[error("the key events do not establish the keys of this identifier")]
    KeyEvents(#[source] Box<dyn Error + Send + Sync>),
    #[error("the identifier uses a signature algorithm the identity provider does not verify")]
    UnsupportedAlgorithm,
    #[error("the signed statement could not be encoded")]
    Unencodable(#[source] Box<TransportBindingCodecError>),
    /// The provider offers no synchronous signing hook.
    #[error("the identity provider does not sign transport bindings")]
    NoSigner,
}

/// One signature that claims to come from the holder of a KERI identifier.
#[derive(Clone, Copy, Debug)]
pub struct AidSignature<'a> {
    pub signer: &'a PrincipalAid,
    /// The key event log the claimant sent along.
    pub key_events: Option<&'a Bytes>,
    pub message: &'a [u8],
    pub signature: &'a [u8],
}

impl fmt::Display for BindingScope {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::ClusterMember => "cluster member",
            Self::ClusterRouter => "cluster router",
            Self::FederatedPointToPoint => "federated",
        })
    }
}

/// Which peers one end of a link accepts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LinkExpectation<'a> {
    /// A member or router of `deployment`.
    Cluster { deployment: &'a DeploymentId },
    /// A member or router of `deployment`, or any node that asks for a federated link.
    ClusterOrFederated { deployment: &'a DeploymentId },
    /// The one node this link was dialed to, in whatever deployment it serves.
    Pinned { node: &'a NodeAid },
}

/// The local readings a binding is checked against.
#[derive(Clone, Copy, Debug)]
pub struct LinkObservation<'a> {
    /// DER of the `SubjectPublicKeyInfo` whose private key the peer proved to hold.
    pub spki_der: &'a [u8],
    pub now_ms: u64,
    pub revocations: &'a RevocationView,
}

/// The digest of a DER-encoded `SubjectPublicKeyInfo` that a binding names.
#[must_use]
pub fn tls_spki_digest(spki_der: &[u8]) -> [u8; 32] {
    blake3::derive_key(SPKI_CONTEXT, spki_der)
}

impl TransportBindingProof {
    /// The bytes that [`Self::signature`] covers: every other field, under its own domain.
    ///
    /// # Errors
    /// Returns [`TransportBindingCodecError::Encode`] when encoding fails.
    pub fn signed_bytes(&self) -> Result<Vec<u8>, TransportBindingCodecError> {
        signed(BINDING_DOMAIN, &self.wire(None))
    }

    /// Encode for the certificate extension.
    ///
    /// # Errors
    /// Refuses a proof larger than [`MAX_TRANSPORT_BINDING_BYTES`].
    pub fn encode(&self) -> Result<Vec<u8>, TransportBindingCodecError> {
        encode(&self.wire(Some(&self.signature)))
    }

    /// Decode a peer's proof. The size is checked before any byte is read.
    ///
    /// # Errors
    /// Refuses oversize, malformed or non-canonical bytes and invalid names.
    pub fn decode(encoded: &[u8]) -> Result<Self, TransportBindingCodecError> {
        let wire: OwnedBinding = decode(encoded)?;
        let proof = Self {
            node_aid: node_aid("node_aid", &wire.node_aid)?,
            deployment: deployment(wire.deployment)?,
            runtime_id: RuntimeSessionId::try_from(wire.runtime_id).map_err(|cause| {
                TransportBindingCodecError::Name {
                    field: "runtime_id",
                    cause,
                }
            })?,
            tls_spki_blake3: wire.tls_spki_blake3,
            issued_at_ms: wire.issued_at_ms,
            expires_at_ms: wire.expires_at_ms,
            scope: wire.scope,
            key_events: wire.key_events,
            admission_grant: wire.admission_grant,
            signature: wire.signature.unwrap_or_default(),
        };
        canonical(encoded, &proof.encode()?)?;
        Ok(proof)
    }

    /// Check everything a proof states except its signature, which only the identity
    /// provider can judge.
    ///
    /// # Errors
    /// Returns the first statement that does not hold for this link.
    pub fn check(
        &self,
        expected: LinkExpectation<'_>,
        observed: LinkObservation<'_>,
    ) -> Result<(), TransportBindingRefusal> {
        let presented = tls_spki_digest(observed.spki_der);
        if !bool::from(presented.ct_eq(&self.tls_spki_blake3)) {
            return Err(TransportBindingRefusal::KeyMismatch);
        }
        if self.issued_at_ms > observed.now_ms
            && self.issued_at_ms.abs_diff(observed.now_ms) > MAX_CLOCK_LEAD_MILLIS
        {
            return Err(TransportBindingRefusal::NotYetValid);
        }
        if self.expires_at_ms <= observed.now_ms {
            return Err(TransportBindingRefusal::Expired);
        }
        self.check_peer(expected)?;
        if observed
            .revocations
            .is_revoked(&PrincipalAid::from(self.node_aid.clone()))
        {
            return Err(TransportBindingRefusal::Revoked {
                node: self.node_aid.clone(),
            });
        }
        Ok(())
    }

    fn check_peer(&self, expected: LinkExpectation<'_>) -> Result<(), TransportBindingRefusal> {
        let deployment = match expected {
            LinkExpectation::Pinned { node } if *node == self.node_aid => return Ok(()),
            LinkExpectation::Pinned { .. } => {
                return Err(TransportBindingRefusal::UnexpectedNode {
                    found: self.node_aid.clone(),
                });
            }
            LinkExpectation::ClusterOrFederated { .. }
                if self.scope == BindingScope::FederatedPointToPoint =>
            {
                return Ok(());
            }
            LinkExpectation::Cluster { deployment }
            | LinkExpectation::ClusterOrFederated { deployment } => deployment,
        };
        if self.scope == BindingScope::FederatedPointToPoint {
            return Err(TransportBindingRefusal::Scope { found: self.scope });
        }
        if self.deployment != *deployment {
            return Err(TransportBindingRefusal::Deployment {
                found: self.deployment.clone(),
            });
        }
        Ok(())
    }

    /// Decode the admission grant and check that `issuer` gave it to this node for this
    /// deployment and scope. The caller verifies the issuer's signature.
    ///
    /// # Errors
    /// Refuses a missing, unreadable, expired or foreign grant.
    pub fn admission(
        &self,
        issuer: &PrincipalAid,
        now_ms: u64,
    ) -> Result<MeshAdmissionGrant, TransportBindingRefusal> {
        let encoded = self
            .admission_grant
            .as_ref()
            .ok_or(TransportBindingRefusal::MissingAdmission)?;
        let grant = MeshAdmissionGrant::decode(encoded)?;
        if grant.issuer != *issuer {
            return Err(TransportBindingRefusal::AdmissionIssuer {
                found: grant.issuer,
            });
        }
        if grant.holder != self.node_aid
            || grant.deployment != self.deployment
            || !grant.covers(self.scope)
        {
            return Err(TransportBindingRefusal::AdmissionBinding);
        }
        if grant.expires_at_ms <= now_ms {
            return Err(TransportBindingRefusal::AdmissionExpired);
        }
        Ok(grant)
    }

    fn wire<'a>(&'a self, signature: Option<&'a Bytes>) -> BorrowedBinding<'a> {
        BorrowedBinding {
            node_aid: self.node_aid.to_qb64(),
            deployment: self.deployment.as_str(),
            runtime_id: self.runtime_id.as_str(),
            tls_spki_blake3: &self.tls_spki_blake3,
            issued_at_ms: self.issued_at_ms,
            expires_at_ms: self.expires_at_ms,
            scope: self.scope,
            key_events: self.key_events.as_ref(),
            admission_grant: self.admission_grant.as_ref(),
            signature,
        }
    }
}

impl MeshAdmissionGrant {
    /// The bytes that [`Self::signature`] covers: every other field, under its own domain.
    ///
    /// # Errors
    /// Returns [`TransportBindingCodecError::Encode`] when encoding fails.
    pub fn signed_bytes(&self) -> Result<Vec<u8>, TransportBindingCodecError> {
        signed(GRANT_DOMAIN, &self.wire(None))
    }

    /// Encode for [`TransportBindingProof::admission_grant`].
    ///
    /// # Errors
    /// Refuses a grant larger than [`MAX_TRANSPORT_BINDING_BYTES`].
    pub fn encode(&self) -> Result<Vec<u8>, TransportBindingCodecError> {
        encode(&self.wire(Some(&self.signature)))
    }

    /// Decode a grant. The size is checked before any byte is read.
    ///
    /// # Errors
    /// Refuses oversize, malformed or non-canonical bytes and invalid names.
    pub fn decode(encoded: &[u8]) -> Result<Self, TransportBindingCodecError> {
        let wire: OwnedGrant = decode(encoded)?;
        let grant = Self {
            issuer: wire.issuer.parse().map_err(|cause| {
                TransportBindingCodecError::Identifier {
                    field: "issuer",
                    cause,
                }
            })?,
            holder: node_aid("holder", &wire.holder)?,
            deployment: deployment(wire.deployment)?,
            scope: wire.scope,
            expires_at_ms: wire.expires_at_ms,
            key_events: wire.key_events,
            signature: wire.signature.unwrap_or_default(),
        };
        canonical(encoded, &grant.encode()?)?;
        Ok(grant)
    }

    pub(crate) fn covers(&self, claimed: BindingScope) -> bool {
        self.scope == claimed
            || (self.scope == BindingScope::ClusterRouter && claimed == BindingScope::ClusterMember)
    }

    fn wire<'a>(&'a self, signature: Option<&'a Bytes>) -> BorrowedGrant<'a> {
        BorrowedGrant {
            issuer: self.issuer.to_qb64(),
            holder: self.holder.to_qb64(),
            deployment: self.deployment.as_str(),
            scope: self.scope,
            expires_at_ms: self.expires_at_ms,
            key_events: self.key_events.as_ref(),
            signature,
        }
    }
}

#[derive(Serialize)]
struct BorrowedBinding<'a> {
    node_aid: String,
    deployment: &'a str,
    runtime_id: &'a str,
    tls_spki_blake3: &'a [u8; 32],
    issued_at_ms: u64,
    expires_at_ms: u64,
    scope: BindingScope,
    key_events: Option<&'a Bytes>,
    admission_grant: Option<&'a Bytes>,
    signature: Option<&'a Bytes>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OwnedBinding {
    node_aid: Box<str>,
    deployment: Box<str>,
    runtime_id: Box<str>,
    tls_spki_blake3: [u8; 32],
    issued_at_ms: u64,
    expires_at_ms: u64,
    scope: BindingScope,
    key_events: Option<Bytes>,
    admission_grant: Option<Bytes>,
    signature: Option<Bytes>,
}

#[derive(Serialize)]
struct BorrowedGrant<'a> {
    issuer: String,
    holder: String,
    deployment: &'a str,
    scope: BindingScope,
    expires_at_ms: u64,
    key_events: Option<&'a Bytes>,
    signature: Option<&'a Bytes>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OwnedGrant {
    issuer: Box<str>,
    holder: Box<str>,
    deployment: Box<str>,
    scope: BindingScope,
    expires_at_ms: u64,
    key_events: Option<Bytes>,
    signature: Option<Bytes>,
}

fn node_aid(field: &'static str, text: &str) -> Result<NodeAid, TransportBindingCodecError> {
    text.parse()
        .map_err(|cause| TransportBindingCodecError::Identifier { field, cause })
}

fn deployment(name: Box<str>) -> Result<DeploymentId, TransportBindingCodecError> {
    DeploymentId::try_from(name).map_err(|cause| TransportBindingCodecError::Name {
        field: "deployment",
        cause,
    })
}

fn signed(domain: &[u8], value: &impl Serialize) -> Result<Vec<u8>, TransportBindingCodecError> {
    let mut message = domain.to_vec();
    into_writer(value, &mut message).map_err(TransportBindingCodecError::Encode)?;
    Ok(message)
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, TransportBindingCodecError> {
    let mut encoded = Vec::new();
    into_writer(value, &mut encoded).map_err(TransportBindingCodecError::Encode)?;
    check_size(&encoded)?;
    Ok(encoded)
}

fn decode<Value: for<'de> Deserialize<'de>>(
    encoded: &[u8],
) -> Result<Value, TransportBindingCodecError> {
    check_size(encoded)?;
    from_reader(encoded).map_err(TransportBindingCodecError::Malformed)
}

const fn check_size(encoded: &[u8]) -> Result<(), TransportBindingCodecError> {
    if encoded.len() > MAX_TRANSPORT_BINDING_BYTES {
        return Err(TransportBindingCodecError::TooLarge {
            actual: encoded.len(),
        });
    }
    Ok(())
}

/// Two encodings of one value would let a relay alter signed bytes without breaking them.
fn canonical(received: &[u8], encoded: &[u8]) -> Result<(), TransportBindingCodecError> {
    if received == encoded {
        Ok(())
    } else {
        Err(TransportBindingCodecError::NotCanonical)
    }
}
