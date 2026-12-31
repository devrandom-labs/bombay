//! The node's own carrier: an in-memory TLS key and the certificate that binds it.

use core::fmt;
use core::time::Duration;
use std::sync::Arc;
use std::time::{Instant, SystemTime, SystemTimeError, UNIX_EPOCH};

use arc_swap::ArcSwap;
use bytes::Bytes;
use rcgen::{CertificateParams, CustomExtension, IsCa, KeyPair, PKCS_ED25519, PublicKeyData};
use rustls::client::ResolvesClientCert;
use rustls::crypto::aws_lc_rs::sign::any_eddsa_type;
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use rustls::{Error as TlsError, SignatureScheme};
use rustls_pki_types::PrivatePkcs8KeyDer;
use time::OffsetDateTime;
use zeroize::Zeroizing;

use super::super::mesh::MeshIdentity;
use super::policy::{CarrierRefusal, LinkPolicy};
use crate::domain::auth::{
    AidSignatureRefusal, BOMBAY_TLS_BINDING_OID, BindingScope, RuntimeSessionId,
    TransportBindingCodecError, TransportBindingProof, tls_spki_digest,
};

/// How long a peer accepts one carrier.
const CARRIER_LIFETIME: Duration = Duration::from_hours(24);
/// The age at which a handshake issues the next carrier, so that a failed attempt can be
/// repeated long before the current one expires.
const CARRIER_RENEWAL: Duration = Duration::from_hours(12);

/// Why no TLS carrier could be issued for this node.
#[derive(Debug, thiserror::Error)]
pub enum CarrierError {
    #[error("no carrier key could be generated")]
    Key(#[source] rcgen::Error),
    #[error("the carrier certificate could not be made")]
    Certificate(#[source] rcgen::Error),
    #[error("the TLS provider refused the carrier")]
    Tls(#[source] TlsError),
    #[error("the system clock is unusable")]
    Clock(#[source] SystemTimeError),
    #[error("the system clock is outside the range a carrier can state")]
    ClockRange,
    #[error("the transport binding could not be encoded")]
    Encode(#[from] TransportBindingCodecError),
    #[error("the identity provider did not sign the transport binding")]
    Signature(#[source] AidSignatureRefusal),
    /// This node's own binding does not meet the policy it applies to its peers.
    #[error("this node's own transport binding was refused")]
    Refused(#[source] Arc<CarrierRefusal>),
}

/// One issued key and certificate. The private key exists only inside the signer.
struct CertifiedCarrier {
    certified: Arc<CertifiedKey>,
    issued_at: SystemTime,
    issued: Instant,
}

impl CertifiedCarrier {
    /// Whether the next handshake should present a new carrier. Either clock can show it: the
    /// monotonic one may stop while the machine sleeps, and the wall clock may be set.
    fn is_due(&self) -> bool {
        self.issued.elapsed() >= CARRIER_RENEWAL
            // An error means that the clock was set back, before this carrier became valid.
            || self
                .issued_at
                .elapsed()
                .map_or(true, |age| age >= CARRIER_RENEWAL)
    }
}

/// Issues the carriers of one session and holds the current one.
///
/// Rotation replaces the carrier that the next handshakes use. Open links keep running.
pub(super) struct CarrierSource<Id> {
    /// The policy this node applies to its peers; its own carriers must meet it as well.
    policy: LinkPolicy<Id>,
    runtime: RuntimeSessionId,
    scope: BindingScope,
    current: ArcSwap<CertifiedCarrier>,
}

impl<Id: MeshIdentity> CarrierSource<Id> {
    pub(super) fn issue(
        policy: LinkPolicy<Id>,
        runtime: RuntimeSessionId,
        scope: BindingScope,
    ) -> Result<Self, CarrierError> {
        let first = certify(&policy, &runtime, scope)?;
        Ok(Self {
            policy,
            runtime,
            scope,
            current: ArcSwap::from_pointee(first),
        })
    }

    /// Replace the carrier for every later handshake.
    pub(super) fn rotate(&self) -> Result<(), CarrierError> {
        let next = certify(&self.policy, &self.runtime, self.scope)?;
        self.current.store(Arc::new(next));
        Ok(())
    }

    fn certified(&self) -> Arc<CertifiedKey> {
        let current = self.current.load_full();
        if current.is_due() && self.rotate().is_ok() {
            return Arc::clone(&self.current.load().certified);
        }
        Arc::clone(&current.certified)
    }
}

impl<Id> fmt::Debug for CarrierSource<Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CarrierSource")
            .field("runtime", &self.runtime)
            .field("scope", &self.scope)
            .finish_non_exhaustive()
    }
}

impl<Id: MeshIdentity> ResolvesServerCert for CarrierSource<Id> {
    fn resolve(&self, _client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.certified())
    }
}

impl<Id: MeshIdentity> ResolvesClientCert for CarrierSource<Id> {
    fn resolve(
        &self,
        _root_hint_subjects: &[&[u8]],
        _schemes: &[SignatureScheme],
    ) -> Option<Arc<CertifiedKey>> {
        Some(self.certified())
    }

    fn has_certs(&self) -> bool {
        true
    }
}

fn certify<Id: MeshIdentity>(
    policy: &LinkPolicy<Id>,
    runtime: &RuntimeSessionId,
    scope: BindingScope,
) -> Result<CertifiedCarrier, CarrierError> {
    let refused = |refusal| CarrierError::Refused(Arc::new(refusal));
    let identity = policy.identity().map_err(refused)?;
    // rcgen wipes the only copy of the encoded private key when this is dropped.
    let key = Zeroizing::new(KeyPair::generate_for(&PKCS_ED25519).map_err(CarrierError::Key)?);
    let now_ms = (policy.clock)().ok_or(CarrierError::ClockRange)?;
    let issued_at = UNIX_EPOCH
        .checked_add(Duration::from_millis(now_ms))
        .ok_or(CarrierError::ClockRange)?;
    let issued = Instant::now();
    let expires_at = issued_at
        .checked_add(CARRIER_LIFETIME)
        .ok_or(CarrierError::ClockRange)?;
    let mut proof = TransportBindingProof {
        node_aid: identity.node_aid().clone(),
        deployment: identity.deployment().clone(),
        runtime_id: runtime.clone(),
        tls_spki_blake3: tls_spki_digest(&key.subject_public_key_info()),
        issued_at_ms: now_ms,
        expires_at_ms: unix_millis(expires_at)?,
        scope,
        key_events: identity.key_events(),
        admission_grant: match scope {
            BindingScope::ClusterMember | BindingScope::ClusterRouter => identity.admission_grant(),
            // The other domain has no use for a permission to join this mesh.
            BindingScope::FederatedPointToPoint => None,
        },
        signature: Bytes::new(),
    };
    proof.signature = identity
        .sign_transport_binding(&proof.signed_bytes()?)
        .map_err(CarrierError::Signature)?;

    let mut binding = CustomExtension::from_oid_content(BOMBAY_TLS_BINDING_OID, proof.encode()?);
    binding.set_criticality(true);
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::NoCa;
    params.not_before = OffsetDateTime::from(issued_at);
    params.not_after = OffsetDateTime::from(expires_at);
    params.custom_extensions.push(binding);
    let certificate = params
        .self_signed(&*key)
        .map_err(CarrierError::Certificate)?;
    policy.verify(certificate.der()).map_err(refused)?;
    let signer = any_eddsa_type(&PrivatePkcs8KeyDer::from(key.serialized_der()))
        .map_err(CarrierError::Tls)?;
    Ok(CertifiedCarrier {
        certified: Arc::new(CertifiedKey::new(vec![certificate.der().clone()], signer)),
        issued_at,
        issued,
    })
}

fn since_epoch(at: SystemTime) -> Result<Duration, CarrierError> {
    at.duration_since(UNIX_EPOCH).map_err(CarrierError::Clock)
}

fn unix_millis(at: SystemTime) -> Result<u64, CarrierError> {
    u64::try_from(since_epoch(at)?.as_millis()).map_err(|_too_late| CarrierError::ClockRange)
}
