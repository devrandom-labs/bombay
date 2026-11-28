//! Explicit TLS inputs; no networking implementation or discovery fallback.
use super::deployment::Role;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use bombay::remote::{ConnectionEndpoints, CredentialSource, Network, NetworkLayout};
use std::fs::File;
use std::io::{self, Read};
use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};
use std::path::Path;
use thiserror::Error;

const CREDENTIAL_BYTES: u64 = 64 * 1024;

#[derive(Debug, Error)]
pub(crate) enum Refusal {
    #[error("counter TLS credential could not be read")]
    Read(#[from] io::Error),
    #[error("counter TLS credential exceeds {CREDENTIAL_BYTES} bytes")]
    CredentialSize,
}

fn credential(path: &Path) -> Result<CredentialSource, Refusal> {
    let mut pem = Vec::new();
    let received = File::open(path)?
        .take(CREDENTIAL_BYTES + 1)
        .read_to_end(&mut pem)?;
    if received as u64 > CREDENTIAL_BYTES {
        return Err(Refusal::CredentialSize);
    }
    Ok(CredentialSource::Base64(STANDARD.encode(pem).into()))
}

pub(crate) fn configuration(
    address: String,
    certificates: &Path,
    role: Role,
) -> Result<Network, Refusal> {
    let (certificate, private_key) = match role {
        Role::Serve => ("recipient-certificate.pem", "recipient-private-key.pem"),
        Role::Call => ("caller-certificate.pem", "caller-private-key.pem"),
    };
    let endpoints = ConnectionEndpoints {
        addresses: vec![address],
        certificate: credential(&certificates.join(certificate))?,
        private_key: credential(&certificates.join(private_key))?,
    };
    let layout = match role {
        Role::Serve => NetworkLayout::Peer {
            connect: None,
            listen: Some(endpoints),
        },
        Role::Call => NetworkLayout::Peer {
            connect: Some(endpoints),
            listen: None,
        },
    };
    Ok(Network {
        layout,
        deployment_roots: credential(&certificates.join("root-ca.pem"))?,
        max_retained_queries: NonZeroUsize::new(3).expect("three finite native operations"),
        max_sessions: NonZeroUsize::new(2).expect("two registered transports"),
        max_pending_links: NonZeroUsize::new(2).expect("two pending links per native stage"),
        max_tls_connections: NonZeroUsize::new(2).expect("two TLS connections"),
        batch_bytes: NonZeroU16::new(4_096).expect("a four KiB batch offer"),
        receive_buffer_bytes: NonZeroU32::new(256 * 1_024).expect("a 256 KiB receive buffer limit"),
        reassembly_bytes: NonZeroUsize::new(32_768).expect("a 32 KiB reassembly limit"),
    })
}
