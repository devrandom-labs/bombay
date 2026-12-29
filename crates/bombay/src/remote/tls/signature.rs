//! The signatures that Bombay itself can judge without asking for a KERI key state.

use bytes::Bytes;
use cesr::core::matter::code::VerKeyCode;
use keri_events::Identifier;
use rustls::SignatureScheme;
use subtle::ConstantTimeEq;
use zenoh::link::default_pq_tls13_provider;

use super::key_events::verify_established;
use crate::domain::auth::{AidSignature, AidSignatureRefusal};

const SIMULATED_CONTEXT: &str = "bombay.simulated.binding.v1";

/// A public digest in the place of a signature: anyone can compute it.
pub(crate) fn sign_simulated(message: &[u8]) -> Bytes {
    Bytes::copy_from_slice(&blake3::derive_key(SIMULATED_CONTEXT, message))
}

pub(crate) fn verify_simulated(
    message: &[u8],
    signature: &[u8],
) -> Result<(), AidSignatureRefusal> {
    if bool::from(blake3::derive_key(SIMULATED_CONTEXT, message).ct_eq(signature)) {
        Ok(())
    } else {
        Err(AidSignatureRefusal::Mismatch)
    }
}

/// Verify a signature by the keys that its claim establishes: a non-transferable basic
/// identifier is its own permanent public key, and any other one needs its key events.
pub(crate) fn verify_claimed(claimed: AidSignature<'_>) -> Result<(), AidSignatureRefusal> {
    let key = match claimed.signer.as_ref() {
        Identifier::Basic(key) if !claimed.signer.as_ref().is_transferable() => key,
        // Such an identifier does not state its current keys.
        Identifier::Basic(_) | Identifier::SelfAddressing(_) => {
            let events = claimed
                .key_events
                .ok_or(AidSignatureRefusal::KeyStateUnresolved)?;
            return verify_established(claimed, events);
        }
    };
    if *key.code() != VerKeyCode::Ed25519N {
        return Err(AidSignatureRefusal::UnsupportedAlgorithm);
    }
    let provider = default_pq_tls13_provider();
    let algorithm = provider
        .signature_verification_algorithms
        .mapping
        .iter()
        .find(|(scheme, _)| *scheme == SignatureScheme::ED25519)
        .and_then(|(_, algorithms)| algorithms.first())
        .ok_or(AidSignatureRefusal::UnsupportedAlgorithm)?;
    algorithm
        .verify_signature(key.raw(), claimed.message, claimed.signature)
        .map_err(|_invalid| AidSignatureRefusal::Mismatch)
}
