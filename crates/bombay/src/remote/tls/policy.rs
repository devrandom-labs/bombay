//! Which carriers each side of a link accepts, and the credentials of one session.

use std::sync::{Arc, OnceLock, Weak};

use arc_swap::ArcSwapOption;
use rustls::client::Resumption;
use rustls::crypto::CryptoProvider;
use rustls::version::TLS13;
use rustls::{ClientConfig, ServerConfig};
use rustls_pki_types::CertificateDer;
use x509_parser::error::X509Error;
use x509_parser::prelude::{FromDer, X509Certificate};
use zenoh::config::ZenohId;
use zenoh::link::{
    ProgrammaticTlsConfig, VerifiedLinkIdentity, VerifiedLinkScope, VerifiedPeerDirection,
    default_pq_tls13_provider,
};

use super::super::mesh::MeshIdentity;
use super::super::network::{MeshAdmission, NetworkLayoutKind};
use super::super::session::SessionName;
use super::carrier::{CarrierError, CarrierSource};
use super::link_acl::MeshLinkAuthorizer;
use super::standing::{LinkStanding, MillisClock, PresentedLog, Regard, issuer_in_good_standing};
use super::verifier::{CarrierCheck, KeriClientCertVerifier, KeriServerCertVerifier};
use crate::domain::auth::{
    AidSignature, AuthorizationRefusal, BindingScope, DeploymentId, LinkExpectation,
    LinkObservation, MeshAdmissionGrant, NodeAid, PrincipalAid, RevocationView,
    TransportBindingCodecError, TransportBindingProof, TransportBindingRefusal,
};
use crate::local::snapshot::{Snapshot, SnapshotReader};

const BINDING_OID_TEXT: &str = "1.3.6.1.4.1.99999.28.1";

/// Why the carrier certificate of a peer, or of this node, was refused.
#[derive(Debug, thiserror::Error)]
pub enum CarrierRefusal {
    #[error("the carrier is not an X.509 certificate")]
    Certificate(#[source] x509_parser::nom::Err<X509Error>),
    #[error("the carrier has no transport binding")]
    MissingBinding,
    #[error("the carrier has more than one transport binding")]
    RepeatedBinding,
    /// A verifier that does not know the extension would have accepted the certificate.
    #[error("the carrier does not mark its transport binding as critical")]
    BindingNotCritical,
    #[error("the carrier has an unknown critical extension {oid}")]
    UnknownCriticalExtension { oid: String },
    #[error("the transport binding was refused")]
    Binding(#[from] TransportBindingRefusal),
    #[error("node {node} may not act as a router of this mesh: {cause:?}")]
    Router {
        node: NodeAid,
        cause: AuthorizationRefusal,
    },
    #[error("the dialed node moved from deployment `{}` to `{}`", .previous.as_str(), .found.as_str())]
    DeploymentChanged {
        previous: DeploymentId,
        found: DeploymentId,
    },
    #[error("the mesh of this carrier has closed")]
    Closed,
}

impl From<TransportBindingCodecError> for CarrierRefusal {
    fn from(cause: TransportBindingCodecError) -> Self {
        Self::Binding(TransportBindingRefusal::Codec(cause))
    }
}

/// The node one dialed session leads to, and the deployment it proved to serve.
#[derive(Debug)]
pub(crate) struct PinnedPeer {
    node: NodeAid,
    deployment: OnceLock<DeploymentId>,
    /// Why the last handshake failed here. The transport reports only that it did.
    refusal: ArcSwapOption<CarrierRefusal>,
}

impl PinnedPeer {
    pub(crate) fn new(node: NodeAid) -> Self {
        Self {
            node,
            deployment: OnceLock::new(),
            refusal: ArcSwapOption::empty(),
        }
    }

    pub(crate) const fn node(&self) -> &NodeAid {
        &self.node
    }

    pub(crate) fn refusal(&self) -> Option<Arc<CarrierRefusal>> {
        self.refusal.load_full()
    }

    /// The peer's deployment, known once a handshake with it completed.
    pub(crate) fn deployment(&self) -> Option<&DeploymentId> {
        self.deployment.get()
    }

    /// Requests are bound to the first deployment, so a reconnect must reach the same one.
    fn learn(&self, found: DeploymentId) -> Result<(), CarrierRefusal> {
        let known = self.deployment.get_or_init(|| found.clone());
        if *known == found {
            Ok(())
        } else {
            Err(CarrierRefusal::DeploymentChanged {
                previous: known.clone(),
                found,
            })
        }
    }
}

/// Set once this node has a federated exposure, and never unset.
#[derive(Debug)]
struct Federated;

/// Which peers one side of a link accepts.
#[derive(Clone, Debug)]
enum Acceptance {
    /// A member or router of this mesh.
    Cluster,
    /// As [`Self::Cluster`], and federated peers once there is something to reach.
    Listener(Arc<OnceLock<Federated>>),
    Pinned(Arc<PinnedPeer>),
}

/// Judges the carriers presented to one side of this session's links.
pub(super) struct LinkPolicy<Id> {
    // The mesh owns the identity, whose drop must not wait for the transport's tasks.
    identity: Weak<Id>,
    admission: MeshAdmission,
    revocations: SnapshotReader<RevocationView>,
    standing: Arc<LinkStanding>,
    acceptance: Acceptance,
    /// The handshake's own clock counts whole seconds, which would extend every expiry.
    /// A carrier this node issues states its validity by the clock that judges its peers'.
    pub(super) clock: MillisClock,
}

impl<Id: MeshIdentity> LinkPolicy<Id> {
    pub(super) fn identity(&self) -> Result<Arc<Id>, CarrierRefusal> {
        self.identity.upgrade().ok_or(CarrierRefusal::Closed)
    }

    /// Check a carrier in full. The handshake separately proves that the peer holds the
    /// carrier's private key. Without a readable clock every carrier counts as expired.
    pub(super) fn verify(
        &self,
        carrier: &CertificateDer<'_>,
    ) -> Result<TransportBindingProof, CarrierRefusal> {
        let identity = self.identity()?;
        let certificate = parse(carrier)?;
        let proof = read_binding(&certificate)?;
        let revocations = self.revocations.load();
        let now_ms = (self.clock)().ok_or(TransportBindingRefusal::Expired)?;
        let deployment = identity.deployment();
        proof.check(
            match &self.acceptance {
                Acceptance::Listener(federated) if federated.get().is_some() => {
                    LinkExpectation::ClusterOrFederated { deployment }
                }
                Acceptance::Cluster | Acceptance::Listener(_) => {
                    LinkExpectation::Cluster { deployment }
                }
                Acceptance::Pinned(peer) => LinkExpectation::Pinned { node: &peer.node },
            },
            LinkObservation {
                spki_der: certificate.public_key().raw,
                now_ms,
                revocations: &revocations,
            },
        )?;
        let signer = PrincipalAid::from(proof.node_aid.clone());
        let refused = |cause| TransportBindingRefusal::Signature {
            signer: signer.clone(),
            cause,
        };
        identity.verify_transport_binding(&proof).map_err(refused)?;
        // A dialed node keeps its own mesh, and a federated peer never joins this one.
        let regard = match (&self.acceptance, proof.scope) {
            (Acceptance::Pinned(_), _) => Regard::Peer,
            (_, BindingScope::FederatedPointToPoint) => Regard::Federated,
            (_, BindingScope::ClusterMember | BindingScope::ClusterRouter) => {
                self.admit(&*identity, &proof, &revocations, now_ms)?
            }
        };
        self.standing
            .observe(PresentedLog {
                signer: &signer,
                key_events: proof.key_events.as_ref(),
                regard,
            })
            .map_err(refused)?;
        Ok(proof)
    }

    /// Remember why a dialed node was refused, for the caller that waits for the link.
    pub(super) fn note(&self, refusal: &Arc<CarrierRefusal>) {
        if let Acceptance::Pinned(peer) = &self.acceptance {
            peer.refusal.store(Some(Arc::clone(refusal)));
        }
    }

    /// Whether `proof` may join this mesh, and how the log of its node is regarded then.
    ///
    /// A listener also links with a member whose issuer has since rotated its keys or lost
    /// authority. The transport starts no client that every listener turns away, so such a
    /// member would otherwise not start at all. [`Self::identify`] leaves it unadmitted, and
    /// the frame check then refuses everything it sends.
    fn admit(
        &self,
        identity: &Id,
        proof: &TransportBindingProof,
        revocations: &RevocationView,
        now_ms: u64,
    ) -> Result<Regard, CarrierRefusal> {
        match &self.admission {
            MeshAdmission::SameDeployment if proof.scope == BindingScope::ClusterRouter => identity
                .authorize_router(&proof.node_aid)
                .map_err(|cause| CarrierRefusal::Router {
                    node: proof.node_aid.clone(),
                    cause,
                })
                .map(|()| Regard::Peer),
            MeshAdmission::SameDeployment => Ok(Regard::Peer),
            MeshAdmission::AcdcIssuedBy(issuer) => {
                let grant = proof.admission(issuer, now_ms)?;
                if revocations.is_revoked(issuer) {
                    return Err(TransportBindingRefusal::AdmissionIssuerRevoked.into());
                }
                let message = grant.signed_bytes()?;
                identity
                    .verify_aid_signature(AidSignature {
                        signer: issuer,
                        key_events: grant.key_events.as_ref(),
                        message: &message,
                        signature: &grant.signature,
                    })
                    .map_err(|cause| TransportBindingRefusal::Signature {
                        signer: issuer.clone(),
                        cause,
                    })?;
                match (
                    self.check_issuer(issuer, &grant, revocations),
                    &self.acceptance,
                ) {
                    (Ok(()), _) => Ok(Regard::Peer),
                    (Err(_), Acceptance::Listener(_))
                        if proof.scope == BindingScope::ClusterMember =>
                    {
                        Ok(Regard::Federated)
                    }
                    (Err(refusal), _) => Err(refusal.into()),
                }
            }
        }
    }

    /// Whether `issuer` still has the authority and the keys that `grant` was signed with. The
    /// caller has verified the signature.
    fn check_issuer(
        &self,
        issuer: &PrincipalAid,
        grant: &MeshAdmissionGrant,
        revocations: &RevocationView,
    ) -> Result<(), TransportBindingRefusal> {
        if !issuer_in_good_standing(issuer, revocations) {
            return Err(TransportBindingRefusal::AdmissionIssuerRevoked);
        }
        self.standing
            .observe(PresentedLog {
                signer: issuer,
                key_events: grant.key_events.as_ref(),
                regard: Regard::Issuer,
            })
            .map_err(|cause| TransportBindingRefusal::Signature {
                signer: issuer.clone(),
                cause,
            })
    }

    /// Name the peer of a completed handshake, whose carrier [`Self::verify`] accepted.
    fn identify(
        &self,
        carriers: &[CertificateDer<'_>],
    ) -> Result<VerifiedLinkIdentity, CarrierRefusal> {
        let carrier = carriers.first().ok_or(CarrierRefusal::MissingBinding)?;
        let proof = read_binding(&parse(carrier)?)?;
        if !matches!(self.acceptance, Acceptance::Pinned(_))
            && proof.scope != BindingScope::FederatedPointToPoint
            && let MeshAdmission::AcdcIssuedBy(issuer) = &self.admission
            && let Some(encoded) = &proof.admission_grant
        {
            let grant = MeshAdmissionGrant::decode(encoded)?;
            if grant.issuer == *issuer
                && grant.holder == proof.node_aid
                && grant.deployment == proof.deployment
                && grant.covers(proof.scope)
                && self
                    .check_issuer(issuer, &grant, &self.revocations.load())
                    .is_ok()
            {
                self.standing
                    .admit(&proof.node_aid, proof.scope, grant.expires_at_ms);
            }
        }
        let link_scope = match (&self.acceptance, proof.scope) {
            // Whatever the dialed node is in its own mesh, it is no member of this one.
            (Acceptance::Pinned(peer), _) => {
                peer.learn(proof.deployment)?;
                VerifiedLinkScope::FederatedPointToPoint
            }
            (_, BindingScope::ClusterMember) => VerifiedLinkScope::ClusterMember,
            (_, BindingScope::ClusterRouter) => VerifiedLinkScope::ClusterRouter,
            (_, BindingScope::FederatedPointToPoint) => VerifiedLinkScope::FederatedPointToPoint,
        };
        Ok(VerifiedLinkIdentity {
            node_aid: proof.node_aid.to_qb64().into(),
            runtime_id: proof.runtime_id.as_str().into(),
            link_scope,
        })
    }
}

fn parse<'a>(carrier: &'a CertificateDer<'_>) -> Result<X509Certificate<'a>, CarrierRefusal> {
    X509Certificate::from_der(carrier)
        .map(|(_rest, certificate)| certificate)
        .map_err(CarrierRefusal::Certificate)
}

fn read_binding(
    certificate: &X509Certificate<'_>,
) -> Result<TransportBindingProof, CarrierRefusal> {
    let mut binding = None;
    for extension in certificate.extensions() {
        let oid = extension.oid.to_id_string();
        if oid != BINDING_OID_TEXT {
            if extension.critical {
                return Err(CarrierRefusal::UnknownCriticalExtension { oid });
            }
        } else if !extension.critical {
            return Err(CarrierRefusal::BindingNotCritical);
        } else if binding.replace(extension.value).is_some() {
            return Err(CarrierRefusal::RepeatedBinding);
        }
    }
    let encoded = binding.ok_or(CarrierRefusal::MissingBinding)?;
    Ok(TransportBindingProof::decode(encoded)?)
}

/// Everything one native session needs to open its links.
pub(crate) struct LinkCredentials {
    /// The session's id, chosen before it opens because its carrier names it.
    pub(crate) node: ZenohId,
    pub(crate) tls: ProgrammaticTlsConfig,
    pub(crate) authorizer: Arc<MeshLinkAuthorizer>,
}

/// One mesh node's side of all its links.
pub(crate) struct MeshLinks<Id> {
    carrier: Arc<CarrierSource<Id>>,
    federated: Arc<OnceLock<Federated>>,
    revocations: Snapshot<RevocationView>,
    standing: Arc<LinkStanding>,
}

impl<Id: MeshIdentity> MeshLinks<Id> {
    /// Issue the first carrier of `session`, checked against the node's own policy.
    pub(crate) fn issue(identity: &Arc<Id>, session: &SessionName) -> Result<Self, CarrierError> {
        let scope = match identity.network().layout.kind() {
            NetworkLayoutKind::Router => BindingScope::ClusterRouter,
            NetworkLayoutKind::Client | NetworkLayoutKind::Peer => BindingScope::ClusterMember,
        };
        let revocations = Snapshot::new(RevocationView::default());
        let standing = Arc::new(LinkStanding::new(match &identity.network().admission {
            MeshAdmission::SameDeployment => None,
            MeshAdmission::AcdcIssuedBy(issuer) => Some(issuer.clone()),
        }));
        let policy = LinkPolicy {
            identity: Arc::downgrade(identity),
            admission: identity.network().admission.clone(),
            revocations: revocations.reader.clone(),
            standing: Arc::clone(&standing),
            acceptance: Acceptance::Cluster,
            clock: standing.clock(),
        };
        Ok(Self {
            carrier: Arc::new(CarrierSource::issue(
                policy,
                session.runtime.clone(),
                scope,
            )?),
            federated: Arc::new(OnceLock::new()),
            revocations,
            standing,
        })
    }

    pub(crate) const fn revocations(&self) -> &Snapshot<RevocationView> {
        &self.revocations
    }

    /// Whether the grant that let `node` link with this one still holds; also `true` for a
    /// node that no link of this one needed a grant for.
    pub(crate) fn is_admitted(&self, node: &PrincipalAid) -> bool {
        !self.standing.requires_admission()
            || self
                .revocations
                .reader
                .with(|view| {
                    self.standing.admission_holds(
                        &node.to_qb64(),
                        VerifiedLinkScope::ClusterMember,
                        view,
                    )
                })
                .unwrap_or(true)
    }

    /// The nodes that linked with this one under a grant of `issuer`.
    pub(crate) fn admitted_by(&self, issuer: &PrincipalAid) -> Vec<PrincipalAid> {
        self.standing.admitted_by(issuer)
    }

    fn policy(&self, identity: &Arc<Id>, acceptance: Acceptance) -> LinkPolicy<Id> {
        LinkPolicy {
            identity: Arc::downgrade(identity),
            admission: identity.network().admission.clone(),
            revocations: self.revocations.reader.clone(),
            standing: Arc::clone(&self.standing),
            acceptance,
            clock: self.standing.clock(),
        }
    }

    fn authorizer(&self) -> Arc<MeshLinkAuthorizer> {
        Arc::new(MeshLinkAuthorizer::new(
            self.revocations.reader.clone(),
            Arc::clone(&self.standing),
        ))
    }

    pub(crate) fn rotate(&self) -> Result<(), CarrierError> {
        self.carrier.rotate()
    }

    /// Accept federated peers on this node's listeners from now on.
    pub(crate) fn accept_federated(&self) {
        let _already_accepted = self.federated.set(Federated);
    }

    /// Credentials for `session`, the one this node joins its mesh with.
    pub(crate) fn mesh_credentials(
        &self,
        identity: &Arc<Id>,
        session: &SessionName,
    ) -> Result<LinkCredentials, CarrierError> {
        let provider = default_pq_tls13_provider();
        let listener =
            Arc::new(self.policy(identity, Acceptance::Listener(Arc::clone(&self.federated))));
        let dialer = Arc::new(self.policy(identity, Acceptance::Cluster));
        let server = server_config(&listener, &self.carrier, &provider)?;
        let client = client_config(&dialer, &self.carrier, &provider)?;
        Ok(LinkCredentials {
            node: session.node,
            tls: ProgrammaticTlsConfig {
                server_config: Some(Arc::new(move || Arc::clone(&server))),
                client_config: Arc::new(move |_endpoint| Ok(Arc::clone(&client))),
                extract_peer_identity: Arc::new(move |carriers, direction| {
                    let side = match direction {
                        VerifiedPeerDirection::InboundClient => &listener,
                        VerifiedPeerDirection::OutboundServer(_) => &dialer,
                    };
                    Ok(side.identify(carriers)?)
                }),
            },
            authorizer: self.authorizer(),
        })
    }

    /// Credentials for `session`, which only dials `peer`.
    pub(crate) fn dialed_credentials(
        &self,
        identity: &Arc<Id>,
        session: &SessionName,
        peer: &Arc<PinnedPeer>,
    ) -> Result<LinkCredentials, CarrierError> {
        let provider = default_pq_tls13_provider();
        let own = Arc::new(PinnedPeer::new(identity.node_aid().clone()));
        let carrier = Arc::new(CarrierSource::issue(
            self.policy(identity, Acceptance::Pinned(own)),
            session.runtime.clone(),
            BindingScope::FederatedPointToPoint,
        )?);
        let dialer = Arc::new(self.policy(identity, Acceptance::Pinned(Arc::clone(peer))));
        let client = client_config(&dialer, &carrier, &provider)?;
        Ok(LinkCredentials {
            node: session.node,
            tls: ProgrammaticTlsConfig {
                server_config: None,
                client_config: Arc::new(move |_endpoint| Ok(Arc::clone(&client))),
                extract_peer_identity: Arc::new(move |carriers, _direction| {
                    Ok(dialer.identify(carriers)?)
                }),
            },
            authorizer: self.authorizer(),
        })
    }
}

fn server_config<Id: MeshIdentity>(
    policy: &Arc<LinkPolicy<Id>>,
    carrier: &Arc<CarrierSource<Id>>,
    provider: &Arc<CryptoProvider>,
) -> Result<Arc<ServerConfig>, CarrierError> {
    let check = CarrierCheck::new(Arc::clone(policy), Arc::clone(provider));
    let mut config = ServerConfig::builder_with_provider(Arc::clone(provider))
        .with_protocol_versions(&[&TLS13])
        .map_err(CarrierError::Tls)?
        .with_client_cert_verifier(Arc::new(KeriClientCertVerifier(check)))
        .with_cert_resolver(Arc::clone(carrier) as _);
    // A resumed handshake would skip the peer's carrier, and with it a revocation.
    config.send_tls13_tickets = 0;
    Ok(Arc::new(config))
}

fn client_config<Id: MeshIdentity>(
    policy: &Arc<LinkPolicy<Id>>,
    carrier: &Arc<CarrierSource<Id>>,
    provider: &Arc<CryptoProvider>,
) -> Result<Arc<ClientConfig>, CarrierError> {
    let check = CarrierCheck::new(Arc::clone(policy), Arc::clone(provider));
    let mut config = ClientConfig::builder_with_provider(Arc::clone(provider))
        .with_protocol_versions(&[&TLS13])
        .map_err(CarrierError::Tls)?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(KeriServerCertVerifier(check)))
        .with_client_cert_resolver(Arc::clone(carrier) as _);
    config.resumption = Resumption::disabled();
    Ok(Arc::new(config))
}
