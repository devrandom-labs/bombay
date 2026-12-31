//! Real link credentials for whitebox tests that open a native session without a mesh.

use core::convert::Infallible;
use core::future::{Future, pending, ready};
use core::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use zenoh::link::ProgrammaticTlsConfig;

use super::super::Network;
use super::super::session::SessionName;
use super::{LinkCredentials, MeshLinks};
use crate::domain::auth::{
    DeploymentId, EvidenceClaims, IdentityAssurance, NodeAid, TenantId, VerificationFailure,
    VerificationInput,
};
use crate::ports::identity::ProtectionInput;
use crate::remote::MeshIdentity;

static NEXT_NODE: AtomicU64 = AtomicU64::new(0);

/// Opens links with simulated bindings, and makes and accepts no call.
struct LinkOnly {
    node: NodeAid,
    deployment: DeploymentId,
    tenant: TenantId,
    network: Network,
}

impl MeshIdentity for LinkOnly {
    type Error = Infallible;

    fn node_aid(&self) -> &NodeAid {
        &self.node
    }

    fn deployment(&self) -> &DeploymentId {
        &self.deployment
    }

    fn tenant(&self) -> &TenantId {
        &self.tenant
    }

    fn network(&self) -> &Network {
        &self.network
    }

    fn assurance(&self) -> IdentityAssurance {
        IdentityAssurance::SimulatedTestOnly
    }

    fn protect<'a>(
        &'a self,
        _input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Infallible>> + Send + 'a {
        pending()
    }

    fn verify<'a>(
        &'a self,
        _input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<Infallible>>> + Send + 'a
    {
        ready(Err(VerificationFailure::Unavailable(None)))
    }
}

/// Credentials of a new node of the test deployment that opens one session with `network`.
pub(crate) fn credentials(network: &Network) -> LinkCredentials {
    let deployment = "transport-tests"
        .to_owned()
        .into_boxed_str()
        .try_into()
        .expect("a deployment name");
    credentials_in(deployment, network)
}

pub(crate) fn credentials_in(deployment: DeploymentId, network: &Network) -> LinkCredentials {
    let number = NEXT_NODE.fetch_add(1, Ordering::AcqRel);
    let node = format!("E{number:A>43}")
        .parse()
        .expect("a well-formed node AID");
    let identity = Arc::new(LinkOnly {
        node,
        deployment,
        tenant: TenantId::default(),
        network: network.clone(),
    });
    let session = SessionName::generate().expect("a session name");
    let credentials = MeshLinks::issue(&identity, &session)
        .expect("the node issues its own carrier")
        .mesh_credentials(&identity, &session)
        .expect("the node builds its TLS configuration");
    let extract = credentials.tls.extract_peer_identity;
    LinkCredentials {
        tls: ProgrammaticTlsConfig {
            // The policies hold their identity weakly, and no mesh owns this one: this
            // closure keeps it for as long as the session.
            extract_peer_identity: Arc::new(move |carriers, direction| {
                extract(carriers, direction).inspect(|peer| {
                    assert_ne!(*peer.node_aid, *identity.node_aid().to_qb64());
                })
            }),
            ..credentials.tls
        },
        ..credentials
    }
}
