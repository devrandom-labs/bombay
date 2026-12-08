//! Single owner of the checked-in `transport-custody` PEM directory.
use bombay::remote::{ConnectionEndpoints, CredentialSource};
use std::path::PathBuf;

pub(crate) enum Holder {
    Caller,
    Recipient,
    Router,
}

impl Holder {
    const fn stem(&self) -> &'static str {
        match self {
            Self::Caller => "caller",
            Self::Recipient => "recipient",
            Self::Router => "router",
        }
    }
}

/// Resolved from the compile root: the production crate, the layer check, or `transport-custody` itself.
pub(crate) fn directory() -> PathBuf {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    [
        manifest.join("certificates"),
        manifest.join("../../tests/transport-custody/certificates"),
        manifest.join("../../transport-custody/certificates"),
    ]
    .into_iter()
    .find(|candidate| candidate.join("root-ca.pem").is_file())
    .expect("a compile root with the transport-custody certificates")
}

pub(crate) fn deployment_roots() -> CredentialSource {
    CredentialSource::File(directory().join("root-ca.pem"))
}

pub(crate) fn endpoints(holder: &Holder, addresses: Vec<String>) -> ConnectionEndpoints {
    let directory = directory();
    let stem = holder.stem();
    ConnectionEndpoints {
        addresses,
        certificate: CredentialSource::File(directory.join(format!("{stem}-certificate.pem"))),
        private_key: CredentialSource::File(directory.join(format!("{stem}-private-key.pem"))),
    }
}
