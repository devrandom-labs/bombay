//! Which carriers a link accepts, decided in real TLS 1.3 handshakes without a network.

#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

use core::num::NonZeroUsize;
use core::time::Duration;
use std::sync::Arc;
use std::time::SystemTime;

use bytes::Bytes;
use cesr::core::matter::builder::MatterBuilder;
use cesr::core::matter::code::VerKeyCode;
use keri_events::{BasicPrefix, Identifier};
use rcgen::{CertificateParams, CustomExtension, KeyPair, PKCS_ED25519, PublicKeyData, SigningKey};
use rustls::crypto::aws_lc_rs::sign::any_eddsa_type;
use rustls::sign::{CertifiedKey, SingleCertAndKey};
use rustls::version::TLS13;
use rustls::{
    CertificateError, ClientConfig, ClientConnection, Error as TlsError, OtherError, ServerConfig,
    ServerConnection,
};
use rustls_pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use zenoh::config::EndPoint;
use zenoh::link::{
    LinkFrameAction, LinkFrameAuthorizer, VerifiedLinkIdentity, VerifiedLinkScope,
    VerifiedPeerDirection, default_pq_tls13_provider,
};

use super::super::network::{MeshAdmission, Network};
use super::super::session::SessionName;
use super::{CarrierError, CarrierRefusal, LinkCredentials, MeshLinks, PinnedPeer};
use crate::domain::auth::{
    AidSignatureRefusal, AuthorityFloor, AuthorizationRefusal, BOMBAY_TLS_BINDING_OID,
    BindingScope, DeploymentId, EvidenceClaims, IdentityAssurance, MeshAdmissionGrant, NodeAid,
    PrincipalAid, RevocationFloors, RevocationView, RuntimeSessionId, TenantId,
    TransportBindingProof, TransportBindingRefusal, VerificationFailure, VerificationInput,
    tls_spki_digest,
};
use crate::ports::identity::ProtectionInput;
use crate::remote::{ConnectionEndpoints, MeshIdentity};
use crate::testing::{SimulatedMeshIdentity, SimulatedProofError};

mod live;

fn deployment(name: &str) -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from(name)).unwrap()
}

fn member_network() -> Network {
    Network::peer(
        Some(ConnectionEndpoints::new(vec!["localhost:0".to_owned()])),
        None,
    )
}

/// An Ed25519 key whose public half is a permanent KERI identifier.
struct Signer(KeyPair);

impl Signer {
    fn generate() -> Self {
        Self(KeyPair::generate_for(&PKCS_ED25519).unwrap())
    }

    fn aid(&self) -> PrincipalAid {
        let matter = MatterBuilder::new()
            .with_code(VerKeyCode::Ed25519N)
            .with_raw(self.0.public_key_raw().to_vec())
            .unwrap()
            .build()
            .unwrap();
        PrincipalAid::from(
            NodeAid::try_from(Identifier::Basic(BasicPrefix::from_matter(matter))).unwrap(),
        )
    }

    fn node(&self) -> NodeAid {
        self.aid().to_qb64().parse().unwrap()
    }

    fn sign(&self, message: &[u8]) -> Bytes {
        self.0.sign(message).unwrap().into()
    }
}

/// Signs its transport bindings with a real key; its call proofs stay simulated.
struct Signing {
    signer: Signer,
    inner: SimulatedMeshIdentity,
    grant: Option<Bytes>,
}

impl MeshIdentity for Signing {
    type Error = SimulatedProofError;

    fn node_aid(&self) -> &NodeAid {
        self.inner.node_aid()
    }

    fn deployment(&self) -> &DeploymentId {
        self.inner.deployment()
    }

    fn tenant(&self) -> &TenantId {
        self.inner.tenant()
    }

    fn network(&self) -> &Network {
        self.inner.network()
    }

    fn assurance(&self) -> IdentityAssurance {
        IdentityAssurance::Cryptographic
    }

    async fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> Result<Box<[u8]>, SimulatedProofError> {
        self.inner.protect(input).await
    }

    async fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        self.inner.verify(input).await
    }

    fn sign_transport_binding(&self, message: &[u8]) -> Result<Bytes, AidSignatureRefusal> {
        Ok(self.signer.sign(message))
    }

    fn admission_grant(&self) -> Option<Bytes> {
        self.grant.clone()
    }
}

/// One node's TLS side, without a session.
struct Side<Id> {
    identity: Arc<Id>,
    links: MeshLinks<Id>,
    credentials: LinkCredentials,
}

impl<Id: MeshIdentity> Side<Id> {
    fn try_open(identity: Id) -> Result<Self, CarrierError> {
        let identity = Arc::new(identity);
        let session = SessionName::generate().unwrap();
        let links = MeshLinks::issue(&identity, &session)?;
        let credentials = links.mesh_credentials(&identity, &session)?;
        Ok(Self {
            identity,
            links,
            credentials,
        })
    }

    fn open(identity: Id) -> Self {
        Self::try_open(identity).unwrap()
    }

    fn server(&self) -> Arc<ServerConfig> {
        self.credentials.tls.server_config.as_ref().unwrap()()
    }

    fn client(&self) -> Arc<ClientConfig> {
        client_of(&self.credentials)
    }

    fn revoke(&self, revoked: PrincipalAid) {
        let mut floors = RevocationFloors::new(NonZeroUsize::MIN);
        let _raised = floors.raise(revoked, AuthorityFloor::Revoked);
        self.links.revocations().writer.publish(floors.view());
    }
}

fn client_of(credentials: &LinkCredentials) -> Arc<ClientConfig> {
    let endpoint: EndPoint = "tls/localhost:7447".parse().unwrap();
    (credentials.tls.client_config)(&endpoint).unwrap()
}

fn signing_in(name: &str, network: Network) -> Signing {
    let signer = Signer::generate();
    Signing {
        inner: SimulatedMeshIdentity::new(signer.node(), deployment(name), network, 7),
        signer,
        grant: None,
    }
}

/// A member whose mesh admits by `issuer`, holding the grant that `grant` makes for it.
fn admitted(
    issuer: PrincipalAid,
    grant: impl FnOnce(&Signing) -> Option<MeshAdmissionGrant>,
) -> Signing {
    let network = member_network().with_admission(MeshAdmission::AcdcIssuedBy(issuer));
    let mut identity = signing_in("orders", network);
    identity.grant = grant(&identity).map(|grant| grant.encode().unwrap().into());
    identity
}

fn grant_by(issuer: &Signer, signed_by: &Signer, holder: &Signing) -> MeshAdmissionGrant {
    let mut grant = MeshAdmissionGrant {
        issuer: issuer.aid(),
        holder: holder.node_aid().clone(),
        deployment: holder.deployment().clone(),
        scope: BindingScope::ClusterMember,
        expires_at_ms: u64::MAX,
        key_events: None,
        signature: Bytes::new(),
    };
    grant.signature = signed_by.sign(&grant.signed_bytes().unwrap());
    grant
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum End {
    Client,
    Server,
}

/// The end that refused the other's carrier, and its error.
#[derive(Debug)]
struct Refused {
    by: End,
    error: TlsError,
}

impl Refused {
    fn cause(&self) -> &CarrierRefusal {
        let TlsError::InvalidCertificate(CertificateError::Other(OtherError(cause))) = &self.error
        else {
            panic!("the handshake failed for another reason: {self:?}");
        };
        cause.downcast_ref().expect("a carrier refusal")
    }
}

/// The carriers that both ends accepted.
#[derive(Debug, Eq, PartialEq)]
struct Linked {
    client: CertificateDer<'static>,
    server: CertificateDer<'static>,
}

/// Run one whole handshake in memory.
fn exchange(client: &mut ClientConnection, server: &mut ServerConnection) -> Result<(), Refused> {
    while client.is_handshaking() || server.is_handshaking() {
        let mut sent = Vec::new();
        client.write_tls(&mut sent).unwrap();
        let mut unread = &sent[..];
        while !unread.is_empty() {
            server.read_tls(&mut unread).unwrap();
            server.process_new_packets().map_err(|error| Refused {
                by: End::Server,
                error,
            })?;
        }
        let mut sent = Vec::new();
        server.write_tls(&mut sent).unwrap();
        let mut unread = &sent[..];
        while !unread.is_empty() {
            client.read_tls(&mut unread).unwrap();
            client.process_new_packets().map_err(|error| Refused {
                by: End::Client,
                error,
            })?;
        }
    }
    Ok(())
}

fn handshake(client: Arc<ClientConfig>, server: Arc<ServerConfig>) -> Result<Linked, Refused> {
    let mut client = ClientConnection::new(client, "localhost".try_into().unwrap()).unwrap();
    let mut server = ServerConnection::new(server).unwrap();
    exchange(&mut client, &mut server)?;
    let presented = |carriers: Option<&[CertificateDer<'static>]>| carriers.unwrap()[0].clone();
    Ok(Linked {
        client: presented(server.peer_certificates()),
        server: presented(client.peer_certificates()),
    })
}

#[test]
fn members_of_one_deployment_link_by_their_signatures_alone() {
    let host = Side::open(signing_in("orders", member_network()));
    let caller = Side::open(signing_in("orders", member_network()));
    let linked = handshake(caller.client(), host.server()).unwrap();
    let extract = &host.credentials.tls.extract_peer_identity;
    assert_eq!(
        extract(&[linked.client], VerifiedPeerDirection::InboundClient).unwrap(),
        VerifiedLinkIdentity {
            node_aid: caller.identity.node_aid().to_qb64().into(),
            runtime_id: caller.credentials.node.to_string().into(),
            link_scope: VerifiedLinkScope::ClusterMember,
        }
    );
}

#[test]
fn each_end_refuses_a_member_of_another_deployment() {
    let orders = Side::open(signing_in("orders", member_network()));
    let billing = Side::open(signing_in("billing", member_network()));
    let refused = handshake(billing.client(), orders.server()).unwrap_err();
    assert_eq!(refused.by, End::Client);
    assert!(
        matches!(
            refused.cause(),
            CarrierRefusal::Binding(TransportBindingRefusal::Deployment { found })
                    if *found == deployment("orders")
        ),
        "{refused:?}"
    );
}

/// What an attacker's certificate does with the binding of a node it may not own.
struct Forged {
    signer: Signer,
    key: KeyPair,
    proof: TransportBindingProof,
}

impl Forged {
    fn new() -> Self {
        let signer = Signer::generate();
        let key = KeyPair::generate_for(&PKCS_ED25519).unwrap();
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap();
        let millis = |at: Duration| u64::try_from(at.as_millis()).unwrap();
        let mut forged = Self {
            proof: TransportBindingProof {
                node_aid: signer.node(),
                deployment: deployment("orders"),
                runtime_id: RuntimeSessionId::try_from(Box::<str>::from("runtime")).unwrap(),
                tls_spki_blake3: tls_spki_digest(&key.subject_public_key_info()),
                issued_at_ms: millis(now),
                expires_at_ms: millis(now + Duration::from_mins(1)),
                scope: BindingScope::ClusterMember,
                key_events: None,
                admission_grant: None,
                signature: Bytes::new(),
            },
            signer,
            key,
        };
        forged.sign();
        forged
    }

    fn sign(&mut self) {
        self.proof.signature = self.signer.sign(&self.proof.signed_bytes().unwrap());
    }

    fn binding(&self) -> CustomExtension {
        let encoded = self.proof.encode().unwrap();
        let mut binding = CustomExtension::from_oid_content(BOMBAY_TLS_BINDING_OID, encoded);
        binding.set_criticality(true);
        binding
    }

    /// A server that presents a certificate with exactly `extensions`.
    fn server(&self, extensions: Vec<CustomExtension>) -> Arc<ServerConfig> {
        let mut params = CertificateParams::default();
        params.custom_extensions = extensions;
        let certificate = params.self_signed(&self.key).unwrap();
        let key = PrivatePkcs8KeyDer::from(self.key.serialize_der());
        let signer = any_eddsa_type(&key).unwrap();
        // The checked constructor refuses a certificate with a critical extension.
        let certified = CertifiedKey::new(vec![certificate.der().clone()], signer);
        Arc::new(
            ServerConfig::builder_with_provider(default_pq_tls13_provider())
                .with_protocol_versions(&[&TLS13])
                .unwrap()
                .with_no_client_auth()
                .with_cert_resolver(Arc::new(SingleCertAndKey::from(certified))),
        )
    }

    /// Why a member of `orders` refuses this server.
    fn refused(&self, extensions: Vec<CustomExtension>) -> Refused {
        let member = Side::open(signing_in("orders", member_network()));
        handshake(member.client(), self.server(extensions)).unwrap_err()
    }
}

#[test]
fn a_carrier_holds_exactly_one_critical_binding() {
    let forged = Forged::new();
    let member = Side::open(signing_in("orders", member_network()));
    let mut client =
        ClientConnection::new(member.client(), "localhost".try_into().unwrap()).unwrap();
    let mut server = ServerConnection::new(forged.server(vec![forged.binding()])).unwrap();
    exchange(&mut client, &mut server).unwrap();

    let missing = forged.refused(Vec::new());
    assert!(
        matches!(missing.cause(), CarrierRefusal::MissingBinding),
        "{missing:?}"
    );

    let mut optional = forged.binding();
    optional.set_criticality(false);
    let optional = forged.refused(vec![optional]);
    assert!(
        matches!(optional.cause(), CarrierRefusal::BindingNotCritical),
        "{optional:?}"
    );

    let mut unknown =
        CustomExtension::from_oid_content(&[1, 3, 6, 1, 4, 1, 99999, 28, 2], Vec::new());
    unknown.set_criticality(true);
    let unknown = forged.refused(vec![forged.binding(), unknown]);
    assert!(
        matches!(unknown.cause(),
            CarrierRefusal::UnknownCriticalExtension { oid } if oid == "1.3.6.1.4.1.99999.28.2"
        ),
        "{unknown:?}"
    );
}

#[test]
fn a_binding_must_match_the_tls_key_and_the_signer_it_names() {
    let mut stolen = Forged::new();
    // The binding of another node, copied from its public certificate.
    stolen.proof = Forged::new().proof;
    let refused = stolen.refused(vec![stolen.binding()]);
    assert!(
        matches!(
            refused.cause(),
            CarrierRefusal::Binding(TransportBindingRefusal::KeyMismatch)
        ),
        "{refused:?}"
    );

    let mut impostor = Forged::new();
    let claimed = Signer::generate();
    impostor.proof.node_aid = claimed.node();
    impostor.sign();
    let refused = impostor.refused(vec![impostor.binding()]);
    assert!(
        matches!(refused.cause(),
            CarrierRefusal::Binding(TransportBindingRefusal::Signature {
                signer,
                cause: AidSignatureRefusal::Mismatch,
            }) if *signer == claimed.aid()
        ),
        "{refused:?}"
    );

    let mut expired = Forged::new();
    // A handshake reads the clock in whole seconds.
    expired.proof.expires_at_ms = expired.proof.issued_at_ms - 1_000;
    expired.sign();
    let refused = expired.refused(vec![expired.binding()]);
    assert!(
        matches!(
            refused.cause(),
            CarrierRefusal::Binding(TransportBindingRefusal::Expired)
        ),
        "{refused:?}"
    );
}

#[test]
fn a_simulated_node_never_links_with_a_cryptographic_one() {
    let host = Side::open(signing_in("orders", member_network()));
    let simulated = Side::open(SimulatedMeshIdentity::new(
        Signer::generate().node(),
        deployment("orders"),
        member_network(),
        7,
    ));
    for refused in [
        handshake(simulated.client(), host.server()).unwrap_err(),
        handshake(host.client(), simulated.server()).unwrap_err(),
    ] {
        // The client is the first to see a carrier.
        assert_eq!(refused.by, End::Client);
        assert!(
            matches!(
                refused.cause(),
                CarrierRefusal::Binding(TransportBindingRefusal::Signature {
                    cause: AidSignatureRefusal::Mismatch,
                    ..
                })
            ),
            "{refused:?}"
        );
    }
}

#[test]
fn an_admitting_mesh_links_only_holders_of_a_signed_grant() {
    let issuer = Signer::generate();
    let member = || {
        Side::open(admitted(issuer.aid(), |holder| {
            Some(grant_by(&issuer, &issuer, holder))
        }))
    };
    let host = member();
    handshake(member().client(), host.server()).unwrap();

    // A node of the same deployment that applies no admission itself brings no grant.
    let outsider = Side::open(signing_in("orders", member_network()));
    let refused = handshake(outsider.client(), host.server()).unwrap_err();
    assert_eq!(refused.by, End::Server);
    assert!(
        matches!(
            refused.cause(),
            CarrierRefusal::Binding(TransportBindingRefusal::MissingAdmission)
        ),
        "{refused:?}"
    );

    let impostor = Signer::generate();
    let mut forged = signing_in("orders", member_network());
    forged.grant = Some(
        grant_by(&issuer, &impostor, &forged)
            .encode()
            .unwrap()
            .into(),
    );
    let refused = handshake(Side::open(forged).client(), host.server()).unwrap_err();
    assert_eq!(refused.by, End::Server);
    assert!(
        matches!(
            refused.cause(),
            CarrierRefusal::Binding(TransportBindingRefusal::Signature {
                    signer,
                    cause: AidSignatureRefusal::Mismatch,
                }) if *signer == issuer.aid()
        ),
        "{refused:?}"
    );

    host.revoke(issuer.aid());
    let refused = handshake(member().client(), host.server()).unwrap_err();
    assert_eq!(refused.by, End::Server);
    assert!(
        matches!(
            refused.cause(),
            CarrierRefusal::Binding(TransportBindingRefusal::AdmissionIssuerRevoked)
        ),
        "{refused:?}"
    );
}

/// A node that its own mesh would refuse fails at startup and not on its first link.
#[test]
fn a_node_that_its_own_policy_refuses_gets_no_carrier() {
    let issuer = Signer::generate();
    let own_refusal = |identity: Signing| match Side::try_open(identity).map(drop) {
        Err(CarrierError::Refused(cause)) => cause,
        other => panic!("the node must refuse its own carrier: {other:?}"),
    };
    let ungranted = own_refusal(admitted(issuer.aid(), |_| None));
    assert!(
        matches!(
            *ungranted,
            CarrierRefusal::Binding(TransportBindingRefusal::MissingAdmission)
        ),
        "{ungranted:?}"
    );
    let router = Network::router(ConnectionEndpoints::new(vec!["localhost:0".to_owned()]));
    let unnamed = own_refusal(signing_in("orders", router));
    assert!(
        matches!(
            *unnamed,
            CarrierRefusal::Router {
                cause: AuthorizationRefusal::Hosting,
                ..
            }
        ),
        "{unnamed:?}"
    );
}

#[test]
fn both_ends_refuse_a_revoked_node_at_the_next_handshake() {
    let host = Side::open(signing_in("orders", member_network()));
    let caller = Side::open(signing_in("orders", member_network()));
    handshake(caller.client(), host.server()).unwrap();

    host.revoke(caller.identity.node_aid().clone().into());
    for (refused, by) in [
        (handshake(caller.client(), host.server()), End::Server),
        (handshake(host.client(), caller.server()), End::Client),
    ] {
        let refused = refused.unwrap_err();
        assert_eq!(refused.by, by);
        assert!(
            matches!(
                refused.cause(),
                CarrierRefusal::Binding(TransportBindingRefusal::Revoked { node })
                    if node == caller.identity.node_aid()
            ),
            "{refused:?}"
        );
    }
}

#[test]
fn a_rotation_changes_the_carrier_of_later_handshakes_only() {
    let host = Side::open(signing_in("orders", member_network()));
    let caller = Side::open(signing_in("orders", member_network()));
    let link = || handshake(caller.client(), host.server()).unwrap();
    let first = link();
    assert_eq!(link(), first);
    host.links.rotate().unwrap();
    let second = link();
    assert_eq!(second.client, first.client);
    assert_ne!(second.server, first.server);
    caller.links.rotate().unwrap();
    let third = link();
    assert_ne!(third.client, second.client);
    assert_eq!(third.server, second.server);
}

#[test]
fn a_dialed_link_pins_its_node_and_needs_a_federated_listener() {
    let host = Side::open(signing_in("orders", member_network()));
    let dialer = Side::open(signing_in("billing", member_network()));
    let dial = |expected: &NodeAid| {
        let peer = Arc::new(PinnedPeer::new(expected.clone()));
        let session = SessionName::generate().unwrap();
        let credentials = dialer
            .links
            .dialed_credentials(&dialer.identity, &session, &peer)
            .unwrap();
        (peer, client_of(&credentials))
    };

    let (_, client) = dial(host.identity.node_aid());
    let refused = handshake(client, host.server()).unwrap_err();
    assert_eq!(refused.by, End::Server);
    assert!(
        matches!(
            refused.cause(),
            CarrierRefusal::Binding(TransportBindingRefusal::Scope {
                found: BindingScope::FederatedPointToPoint
            })
        ),
        "{refused:?}"
    );

    host.links.accept_federated();
    let (_, client) = dial(host.identity.node_aid());
    let linked = handshake(client, host.server()).unwrap();
    let extract = &host.credentials.tls.extract_peer_identity;
    assert_eq!(
        extract(&[linked.client], VerifiedPeerDirection::InboundClient)
            .unwrap()
            .link_scope,
        VerifiedLinkScope::FederatedPointToPoint
    );

    let elsewhere = Signer::generate().node();
    let (peer, client) = dial(&elsewhere);
    assert!(peer.refusal().is_none());
    let refused = handshake(client, host.server()).unwrap_err();
    assert_eq!(refused.by, End::Client);
    let noted = peer.refusal().unwrap();
    assert!(
        matches!(
            &*noted,
            CarrierRefusal::Binding(TransportBindingRefusal::UnexpectedNode { found })
                if found == host.identity.node_aid()
        ),
        "{noted:?}"
    );
}

#[test]
fn received_frames_are_judged_by_the_proven_peer() {
    let host = Side::open(signing_in("orders", member_network()));
    let node = Signer::generate().node();
    let other = Signer::generate().node();
    let peer = |link_scope| VerifiedLinkIdentity {
        node_aid: node.to_qb64().into(),
        runtime_id: "runtime".into(),
        link_scope,
    };
    let member = peer(VerifiedLinkScope::ClusterMember);
    let router = peer(VerifiedLinkScope::ClusterRouter);
    let federated = peer(VerifiedLinkScope::FederatedPointToPoint);
    let cluster_route = |node: &NodeAid| format!("bombay/v1/mesh/node/{}/Counter", node.to_qb64());
    let federated_route = format!("bombay/v1/federated/node/{}/Counter", other.to_qb64());
    // A tenant may be called `node`.
    let topic = "bombay/v1-topic/orders/node/created";
    let allows = |peer: &VerifiedLinkIdentity, action, key: &str| {
        host.credentials
            .authorizer
            .allow_inbound(Some(peer), action, key)
    };

    let declare = LinkFrameAction::DeclareQueryable;
    let query = LinkFrameAction::Query;
    for (peer, action, key, expected) in [
        (&member, declare, cluster_route(&node), true),
        (&member, declare, cluster_route(&other), false),
        (&router, declare, cluster_route(&other), true),
        (&member, query, cluster_route(&other), true),
        (&federated, query, cluster_route(&other), false),
        (&federated, query, federated_route.clone(), true),
        (&federated, declare, federated_route, false),
        (&member, LinkFrameAction::Put, topic.to_owned(), true),
        (&federated, LinkFrameAction::Put, topic.to_owned(), false),
    ] {
        assert_eq!(
            allows(peer, action, &key),
            expected,
            "{:?} {action:?} {key}",
            peer.link_scope
        );
    }

    // The revocation reaches links that are already open.
    host.revoke(node.clone().into());
    for peer in [&member, &router, &federated] {
        assert!(!allows(peer, query, "bombay/v1-ready/0"));
        assert!(!allows(peer, LinkFrameAction::Put, topic));
    }
    host.links
        .revocations()
        .writer
        .publish(RevocationView::default());
    assert!(allows(&member, query, "bombay/v1-ready/0"));
}
