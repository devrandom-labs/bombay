//! The ephemeral TLS 1.3 key of each session, and who may link with it.
//!
//! No certificate authority is involved. A node presents a self-signed carrier
//! certificate whose critical extension binds its key to the node's KERI identifier
//! ([`TransportBindingProof`](crate::domain::auth::TransportBindingProof)). The other end
//! checks that proof inside the handshake, and drops the frames that the identifier it
//! proved may not send.

mod carrier;
mod key_events;
mod link_acl;
mod policy;
mod signature;
mod standing;
mod verifier;

pub use carrier::CarrierError;
pub use policy::CarrierRefusal;
pub(super) use policy::{LinkCredentials, MeshLinks, PinnedPeer};
pub(super) use signature::{sign_simulated, verify_claimed, verify_simulated};

#[cfg(test)]
#[path = "../../../tests/remote_tls_whitebox/credentials.rs"]
pub(crate) mod test_credentials;

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../../tests/remote_tls_whitebox/mod.rs"]
mod tests;
