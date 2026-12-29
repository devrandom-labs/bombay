//! Inbound admission, outbound refusal and reply settlement on open meshes:
//! each outcome keeps its exact cause.
#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

#[path = "../network_support/mod.rs"]
#[allow(
    clippy::duplicate_mod,
    reason = "every compile root mounts the same shared TLS fixture"
)]
mod network_support;

use core::convert::Infallible;
use core::future::Future;
use core::num::{NonZeroU64, NonZeroUsize};
use core::time::Duration;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{Barrier, Notify, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::timeout;

use super::super::discovery;
use super::super::envelope::{
    SignedDiscovery, decode_gateway_discovery_bundle, encode_gateway_discovery_bundle,
};
use super::super::forwarding::{
    DEFAULT_DISCOVERY_TIMEOUT, ForwardedKey, ForwardingConfig, ForwardingConfigError,
    GatewayReplayGuard, ReplayAdmission, gateway_discover_key, gateway_forward_key,
};
use super::super::key_cases::refused_keys;
use super::super::query_execution::OperationPolicy;
use super::{
    Admission, CallOutput, InboundCall, InboundRefusal, Mesh, MeshIdentity, REPLAY_SESSIONS,
    RemoteCallError, RemoteCaller, RemoteRefusal, RemoteUncertainty, Responder, Sealed, json,
};
use crate::application::{App, DispatchError, RemoteActor, RemoteProtocol};
use crate::domain::auth::{ReplayRefusal, ReplayWindow};
use crate::domain::wire::query::OperationMutability;
use crate::domain::wire::topic::topic_key;
use crate::ports::identity::ActorHost;
use crate::ports::identity::{
    ActorName, AdvertisedProtocol, AdvertisementEndpoint, AdvertisementLimits,
    AdvertisementRouteInput, AdvertisementVersion, AuthorityRevision, AuthorityTime,
    AuthorizationDenial, CallerSession, CompatibilityRequirement, DeploymentId, DeploymentMode,
    DiscoveryEpoch, EvidenceClaims, ForwardingProvenance, ForwardingRefusal, ForwardingSupport,
    IdentityAssurance, NodeAdvertisement, NodeAdvertisementInput, NodeAid, OperationPermission,
    PrincipalAid, ProofEvidence, ProofSubject, ProtectionInput, ProtocolName, RequestBinding,
    RouteResolution, RuntimeSessionId, TenantId, VerificationFailure, VerificationInput,
};
use crate::ports::topic::TopicName;
use crate::remote::ConnectionEndpoints;
use crate::remote::{DEFAULT_CALL_TIMEOUT, DEFAULT_MESH_WIRE_LIMITS, Network, request_binding};
use crate::remote_adapter::ExposureReach;
use crate::remote_adapter::envelope::{self, EnvelopeError, ForwardedProofs};
use crate::remote_adapter::keys::{actor_key, node_key};
use crate::remote_adapter::query_execution::LocalDelivery;
use crate::remote_adapter::test_pool::{pooled, steps};
use crate::testing::{SimulatedMeshIdentity, SimulatedProofError};

const NODE: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CALLER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const OTHER: &str = "EG5vYm9keQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const GATEWAY: &str = "EGdhdGV3YXktMQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const OTHER_GATEWAY: &str = "EGdhdGV3YXktMgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ROOT_ISSUER: &str = "EHJvb3QtYXV0aG9yaXR5AAAAAAAAAAAAAAAAAAAAAAAA";
const PROTOCOL: &str = "Counter";
const BOUND: Duration = Duration::from_secs(30);

/// How a test identity departs from the simulated provider it wraps.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Conduct {
    Honest,
    RefuseProtection,
    ClaimDenial,
    ClaimForeignBinding,
}

/// The simulated identity with chosen wire limits and conduct.
#[derive(Debug)]
struct Double {
    inner: SimulatedMeshIdentity,
    limits: json::Limits,
    conduct: Conduct,
    principal_override: Option<PrincipalAid>,
    grant_issuer_override: Option<PrincipalAid>,
    authority_revision_override: u64,
}

impl Double {
    const fn limits(mut self, limits: json::Limits) -> Self {
        self.limits = limits;
        self
    }

    const fn conduct(mut self, conduct: Conduct) -> Self {
        self.conduct = conduct;
        self
    }

    fn principal_as(mut self, principal: PrincipalAid) -> Self {
        self.principal_override = Some(principal);
        self
    }

    fn issued_by(mut self, issuer: PrincipalAid, revision: u64) -> Self {
        self.grant_issuer_override = Some(issuer);
        self.authority_revision_override = revision;
        self
    }
}

impl MeshIdentity for Double {
    type Error = SimulatedProofError;

    fn node_aid(&self) -> &NodeAid {
        self.inner.node_aid()
    }

    fn principal(&self) -> PrincipalAid {
        self.principal_override
            .clone()
            .unwrap_or_else(|| self.inner.principal())
    }

    fn grant_issuer(&self, target: &NodeAid, protocol: &ProtocolName) -> PrincipalAid {
        self.grant_issuer_override
            .clone()
            .unwrap_or_else(|| self.inner.grant_issuer(target, protocol))
    }

    fn authority_revision(&self, _target: &NodeAid, _protocol: &ProtocolName) -> u64 {
        self.authority_revision_override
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
        self.inner.assurance()
    }

    fn wire_limits(&self) -> json::Limits {
        self.limits
    }

    async fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> Result<Box<[u8]>, SimulatedProofError> {
        if self.conduct == Conduct::RefuseProtection {
            return Err(SimulatedProofError::Mismatch);
        }
        self.inner.protect(input).await
    }

    async fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        let claims = self.inner.verify(input).await?;
        let Some(mut binding) = claims.request_binding().cloned() else {
            return Ok(claims);
        };
        let proof = match self.conduct {
            Conduct::ClaimDenial => ProofEvidence::Denial(binding),
            Conduct::ClaimForeignBinding => {
                binding.sequence = binding.sequence.checked_add(1).unwrap();
                ProofEvidence::Reply(binding)
            }
            Conduct::Honest | Conduct::RefuseProtection => return Ok(claims),
        };
        Ok(Arc::new(EvidenceClaims {
            epoch: claims.epoch,
            expires_at: claims.expires_at,
            proof,
        }))
    }

    fn authorize_inbound(
        &self,
        claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        self.inner.authorize_inbound(claims, request)
    }

    fn authorize_topic_subscribe(
        &self,
        subscriber: &crate::ports::identity::CallerSession,
        topic: &crate::ports::topic::TopicName,
    ) -> Result<(), AuthorizationDenial> {
        self.inner.authorize_topic_subscribe(subscriber, topic)
    }

    fn discovery_epoch(&self) -> DiscoveryEpoch {
        self.inner.discovery_epoch()
    }

    fn authority_time(&self) -> AuthorityTime {
        self.inner.authority_time()
    }

    fn advertisement_expires_at(&self) -> AuthorityTime {
        self.inner.advertisement_expires_at()
    }

    fn route_cache_config(&self) -> crate::ports::identity::RouteCacheConfig {
        self.inner.route_cache_config()
    }

    fn authorize_advertisement(
        &self,
        advertisement: &NodeAdvertisement,
    ) -> Result<(), crate::ports::identity::AuthorizationRefusal> {
        self.inner.authorize_advertisement(advertisement)
    }

    fn authorize_redirect(
        &self,
        from: &NodeAid,
        to: &NodeAid,
    ) -> Result<(), crate::ports::identity::AuthorizationRefusal> {
        self.inner.authorize_redirect(from, to)
    }

    fn query_limits(&self) -> crate::domain::wire::query::QueryLimits {
        self.inner.query_limits()
    }

    fn authorize_hosting(
        &self,
        binding: &RequestBinding,
        expected_epoch: crate::domain::wire::query::ExpectedEpoch,
    ) -> Result<
        Option<crate::domain::wire::query::OwnershipEpoch>,
        crate::domain::wire::query::ResponderGrantRefusal,
    > {
        self.inner.authorize_hosting(binding, expected_epoch)
    }

    fn responder_authority(
        &self,
        request: &RequestBinding,
    ) -> Option<crate::domain::wire::query::OwnedResponderAuthority> {
        self.inner.responder_authority(request)
    }
}

fn listening() -> Network {
    Network::peer(
        Some(ConnectionEndpoints::new(vec!["localhost:0".to_owned()])),
        None,
    )
}

async fn bound_locator<Id: MeshIdentity>(node: &Mesh<Id>) -> String {
    let [locator]: [_; 1] = node
        .session
        .native()
        .info()
        .locators()
        .await
        .try_into()
        .unwrap();
    locator.address().as_str().to_owned()
}

/// A host that may also declare the keys of other nodes, which only a router may.
fn listening_router() -> Network {
    Network::router(ConnectionEndpoints::new(vec!["localhost:0".to_owned()]))
}

fn connecting_to(address: String) -> Network {
    Network::peer(None, Some(ConnectionEndpoints::new(vec![address])))
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("whitebox")).unwrap()
}

type Node = Arc<Mesh<Double>>;

/// One mesh session for `node` on `network`.
async fn open(node: &str, network: Network, configure: impl FnOnce(Double) -> Double) -> Node {
    let identity = Double {
        inner: SimulatedMeshIdentity::new(node.parse().unwrap(), deployment(), network, 7),
        limits: DEFAULT_MESH_WIRE_LIMITS,
        conduct: Conduct::Honest,
        principal_override: None,
        grant_issuer_override: None,
        authority_revision_override: 0,
    };
    Arc::new(
        Mesh::open(configure(identity), DeploymentMode::ExplicitTest)
            .await
            .unwrap(),
    )
}

fn counter_permission(method: &str) -> Option<OperationPermission> {
    match method {
        "increment" | "value" => Some(OperationPermission::Send),
        "halt" => Some(OperationPermission::Stop),
        "reconfigure" => Some(OperationPermission::Administer),
        _ => None,
    }
}

fn counter_operation_policy(method: &str) -> Option<OperationPolicy> {
    let permission = counter_permission(method)?;
    let mutability = match method {
        "value" => OperationMutability::ReadOnly,
        "increment" | "halt" | "reconfigure" => OperationMutability::Mutating,
        _ => return None,
    };
    Some(OperationPolicy {
        permission,
        mutability,
    })
}

/// The host admitting and a distinct caller sealing, as a delegation requires.
struct Meshes {
    host: Node,
    caller: Node,
}

impl Meshes {
    /// Two unlinked sessions: enough to seal, admit and refuse before sending.
    async fn open(configure: impl FnOnce(SimulatedMeshIdentity) -> SimulatedMeshIdentity) -> Self {
        Self {
            host: open(NODE, listening(), |double| Double {
                inner: configure(double.inner),
                ..double
            })
            .await,
            caller: open(CALLER, listening(), |double| double).await,
        }
    }

    /// A caller linked to a listening host, so calls travel the mesh.
    async fn linked(
        host: impl FnOnce(Double) -> Double,
        caller: impl FnOnce(Double) -> Double,
    ) -> Self {
        let host = open(NODE, listening(), host).await;
        let caller = open(CALLER, connecting_to(bound_locator(&host).await), caller).await;
        Self { host, caller }
    }

    /// As [`Self::linked`], with a host that can answer in place of another node.
    async fn routed(caller: impl FnOnce(Double) -> Double) -> Self {
        let host = open(NODE, listening_router(), |double| double).await;
        let caller = open(CALLER, connecting_to(bound_locator(&host).await), caller).await;
        Self { host, caller }
    }

    fn binding(&self, target: &str, method: &'static str) -> RequestBinding {
        self.binding_for(target, method, OperationPermission::Send, None)
    }

    fn binding_for(
        &self,
        target: &str,
        method: &'static str,
        permission: OperationPermission,
        forwarding: Option<ForwardingProvenance>,
    ) -> RequestBinding {
        let target_aid: NodeAid = target.parse().unwrap();
        steps(
            &self.caller,
            &RemoteCaller::new(pooled(&self.caller), target_aid.clone(), PROTOCOL),
        )
        .binding(
            method,
            permission,
            ActorHost {
                node: target_aid,
                runtime: self.host.runtime.clone(),
                generation: 0,
            },
            forwarding,
        )
        .unwrap()
    }

    async fn sealed(&self, binding: &RequestBinding) -> Sealed {
        let protected = envelope::encode_request(binding, &(3_u64,)).unwrap();
        self.caller
            .seal(protected, ProofSubject::Request(binding))
            .await
            .unwrap()
    }

    async fn admitted(
        &self,
        request: &Sealed,
    ) -> Result<Admission, InboundRefusal<SimulatedProofError>> {
        self.host
            .admit(
                &request.protected,
                &request.proof,
                &protocol(),
                counter_permission,
            )
            .await
    }

    /// A reference to the host's `Counter` whose mesh `RouteCache` already knows its route.
    fn counter(&self) -> RemoteCaller {
        let target_aid: NodeAid = NODE.parse().unwrap();
        seed_direct_route(
            &self.caller,
            &target_aid,
            &self.host.runtime,
            ForwardingSupport::Disabled,
            AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 0,
            },
        );
        RemoteCaller::new(pooled(&self.caller), target_aid, PROTOCOL)
    }

    async fn close(&self) {
        self.caller.close().await.unwrap();
        self.host.close().await.unwrap();
    }
}

fn direct_advertisement(
    node: &NodeAid,
    runtime_id: &RuntimeSessionId,
    forwarding: ForwardingSupport,
    version: AdvertisementVersion,
) -> NodeAdvertisement {
    let endpoint =
        AdvertisementEndpoint::try_from(Box::<str>::from(String::from(node_key(node).unwrap())))
            .unwrap();
    NodeAdvertisement::new(
        NodeAdvertisementInput {
            deployment: deployment(),
            tenant: TenantId::default(),
            node: node.clone(),
            runtime: runtime_id.clone(),
            version,
            wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
            route: AdvertisementRouteInput::Direct {
                endpoints: vec![endpoint],
                protocols: vec![AdvertisedProtocol {
                    protocol: protocol(),
                    schema_version: NonZeroU64::MIN,
                }],
                forwarding,
            },
            ttl_millis: NonZeroU64::new(30_000).unwrap(),
            expires_at: AuthorityTime(u64::MAX),
        },
        AdvertisementLimits::standard(),
    )
    .unwrap()
}

fn seed_direct_route(
    caller: &Node,
    node: &NodeAid,
    runtime_id: &RuntimeSessionId,
    forwarding: ForwardingSupport,
    version: AdvertisementVersion,
) {
    let adv = direct_advertisement(node, runtime_id, forwarding, version);
    let now = caller.route_time();
    let mut cache = caller.route_cache.lock().unwrap();
    let update = cache.apply_advertisement(adv, AuthorityTime(u64::MAX), now);
    assert!(matches!(
        update.outcome,
        crate::ports::identity::RouteUpdateOutcome::Accepted
            | crate::ports::identity::RouteUpdateOutcome::Refreshed
    ));
}

async fn sign_advertisement_for(
    node: &NodeAid,
    runtime_id: &RuntimeSessionId,
    forwarding: ForwardingSupport,
    version: AdvertisementVersion,
) -> SignedDiscovery {
    let signer = SimulatedMeshIdentity::new(node.clone(), deployment(), listening(), 7);
    let adv = direct_advertisement(node, runtime_id, forwarding, version);
    let protected = discovery::encode_advertisement(&adv).unwrap();
    let proof = signer
        .protect(ProtectionInput {
            protected: &protected,
            subject: ProofSubject::NodeAdvertisement(&adv),
        })
        .await
        .unwrap();
    SignedDiscovery {
        protected: Arc::from(protected),
        proof: Arc::from(proof),
    }
}

async fn publish_protocols_discovery<Id: MeshIdentity>(
    node: &Mesh<Id>,
    protocols: &[&str],
    forwarding: ForwardingSupport,
) -> SignedDiscovery {
    let advertised = protocols
        .iter()
        .map(|name| AdvertisedProtocol {
            protocol: ProtocolName::try_from(Box::<str>::from(*name)).unwrap(),
            schema_version: NonZeroU64::MIN,
        })
        .collect();
    let prepared = node
        .prepare_advertisement(advertised, forwarding)
        .await
        .unwrap();
    let signed = prepared.signed.clone();
    node.publish_discovery(prepared).await.unwrap();
    signed
}

async fn publish_counter_discovery(node: &Node, forwarding: ForwardingSupport) -> SignedDiscovery {
    publish_protocols_discovery(node, &[PROTOCOL], forwarding).await
}

fn protocol() -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from(PROTOCOL)).unwrap()
}

fn runtime(name: &str) -> RuntimeSessionId {
    RuntimeSessionId::try_from(Box::<str>::from(name)).unwrap()
}

/// Wire limits of `input` protected bytes and `proof` proof bytes.
fn limited(input: usize, proof: usize) -> json::Limits {
    json::Limits {
        input_bytes: NonZeroUsize::new(input).unwrap(),
        proof_bytes: NonZeroUsize::new(proof).unwrap(),
        ..DEFAULT_MESH_WIRE_LIMITS
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_is_admitted_once_and_its_replay_is_refused() {
    let meshes = Meshes::open(|identity| identity).await;
    let expected = meshes.binding(NODE, "increment");
    let request = meshes.sealed(&expected).await;

    let admitted = meshes.admitted(&request).await;
    let Ok(Admission::Call { binding, call, .. }) = admitted else {
        panic!("the first request is admitted: {admitted:?}");
    };
    assert_eq!(binding, expected);
    assert_eq!(call.method(), "increment");
    assert_eq!(call.arguments::<(u64,)>().unwrap(), (3,));

    let replayed = meshes.admitted(&request).await;
    assert!(
        matches!(
            replayed,
            Err(InboundRefusal::Replay(ReplayRefusal::Replayed))
        ),
        "{replayed:?}"
    );
    meshes.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_for_another_node_or_protocol_is_misrouted() {
    let meshes = Meshes::open(|identity| identity).await;
    let foreign = meshes.binding(OTHER, "increment");
    let request = meshes.sealed(&foreign).await;
    let misrouted = meshes.admitted(&request).await;
    assert!(
        matches!(misrouted, Err(InboundRefusal::Misrouted)),
        "{misrouted:?}"
    );

    let local = meshes.binding(NODE, "increment");
    let request = meshes.sealed(&local).await;
    let other = ProtocolName::try_from(Box::<str>::from("Other")).unwrap();
    let misrouted = meshes
        .host
        .admit(
            &request.protected,
            &request.proof,
            &other,
            counter_permission,
        )
        .await;
    assert!(
        matches!(misrouted, Err(InboundRefusal::Misrouted)),
        "{misrouted:?}"
    );
    meshes.close().await;
}

/// One scope or target field changed away from what this node hosts.
type Rescope = fn(&mut RequestBinding);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_scoped_outside_this_node_is_misrouted_before_verification() {
    let meshes = Meshes::open(|identity| identity).await;
    let cases: [(&str, Rescope); 5] = [
        ("tenant", |binding| {
            binding.scope.tenant = TenantId::try_from(Box::<str>::from("other")).unwrap();
        }),
        ("controller", |binding| {
            binding.scope.actor.controller = PrincipalAid::from(OTHER.parse::<NodeAid>().unwrap());
        }),
        ("actor name", |binding| {
            binding.scope.actor.name = ActorName::try_from(Box::<str>::from("Other")).unwrap();
        }),
        ("permission", |binding| {
            binding.scope.operation.permission = OperationPermission::Stop;
        }),
        ("generation", |binding| binding.target.generation = 1),
    ];
    for (field, rescope) in cases {
        let mut binding = meshes.binding(NODE, "increment");
        rescope(&mut binding);
        let request = meshes.sealed(&binding).await;
        let misrouted = meshes.admitted(&request).await;
        assert!(
            matches!(misrouted, Err(InboundRefusal::Misrouted)),
            "{field}: {misrouted:?}"
        );
    }
    let admitted = meshes
        .admitted(&meshes.sealed(&meshes.binding(NODE, "increment")).await)
        .await;
    assert!(
        matches!(admitted, Ok(Admission::Call { .. })),
        "{admitted:?}"
    );
    meshes.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tampered_proof_is_unverified_and_reserves_nothing() {
    let meshes = Meshes::open(|identity| identity).await;
    let expected = meshes.binding(NODE, "increment");
    let request = meshes.sealed(&expected).await;
    let mut forged = request.proof.to_vec();
    let first = forged.first_mut().unwrap();
    *first = if *first == b'0' { b'1' } else { b'0' };

    let unverified = meshes
        .host
        .admit(&request.protected, &forged, &protocol(), counter_permission)
        .await;
    assert!(
        matches!(unverified, Err(InboundRefusal::Unverified(_))),
        "{unverified:?}"
    );
    let admitted = meshes.admitted(&request).await;
    assert!(
        matches!(admitted, Ok(Admission::Call { .. })),
        "{admitted:?}"
    );
    meshes.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_signed_as_the_target_node_is_unverified() {
    let meshes = Meshes::open(|identity| identity).await;
    let binding = meshes.binding(NODE, "increment");
    let protected = envelope::encode_request(&binding, &(3_u64,)).unwrap();
    // A reply proof names the target node as its signer, not the caller.
    let request = meshes
        .caller
        .seal(protected, ProofSubject::Reply(&binding))
        .await
        .unwrap();

    let unverified = meshes.admitted(&request).await;
    assert!(
        matches!(unverified, Err(InboundRefusal::Unverified(_))),
        "{unverified:?}"
    );
    meshes.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_denied_method_is_admitted_as_an_authenticated_denial() {
    let meshes = Meshes::open(|identity| identity.deny("increment")).await;
    let expected = meshes.binding(NODE, "increment");
    let request = meshes.sealed(&expected).await;

    let denied = meshes.admitted(&request).await;
    let Ok(Admission::Denied { binding, denial }) = denied else {
        panic!("the method is denied: {denied:?}");
    };
    assert_eq!(binding, expected);
    assert_eq!(denial, AuthorizationDenial::Forbidden);
    meshes.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn denied_callers_claim_no_replay_session_and_a_full_window_refuses_new_sessions() {
    let meshes = Meshes::open(|identity| identity.deny("increment")).await;
    for index in 0..5_000 {
        let mut binding = meshes.binding(NODE, "increment");
        binding.caller.runtime = runtime(&format!("denied-{index}"));
        let denied = meshes.admitted(&meshes.sealed(&binding).await).await;
        assert!(
            matches!(denied, Ok(Admission::Denied { .. })),
            "{index}: {denied:?}"
        );
    }
    for index in 0..REPLAY_SESSIONS.get() {
        let mut binding = meshes.binding(NODE, "value");
        binding.caller.runtime = runtime(&format!("allowed-{index}"));
        let admitted = meshes.admitted(&meshes.sealed(&binding).await).await;
        assert!(
            matches!(admitted, Ok(Admission::Call { .. })),
            "{index}: {admitted:?}"
        );
    }
    let mut binding = meshes.binding(NODE, "value");
    binding.caller.runtime = runtime("one-too-many");
    let admitted = meshes.admitted(&meshes.sealed(&binding).await).await;
    assert!(
        matches!(admitted, Ok(Admission::Call { .. })),
        "{admitted:?}"
    );
    meshes.close().await;
}

/// The racers pass every check together, but only one can reserve the only replay slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_an_admitted_subscription_is_counted_as_a_remote_session() {
    const ROUNDS: usize = 200;
    const RACERS: usize = 4;

    let meshes = Meshes::open(|identity| identity).await;
    for round in 0..ROUNDS {
        *meshes.host.replay.lock().unwrap() = ReplayWindow::new(NonZeroUsize::MIN);
        let topic = TopicName::try_from(format!("events/{round}").as_str()).unwrap();
        let start = Arc::new(Barrier::new(RACERS));
        let mut racers = JoinSet::new();
        for racer in 0..RACERS {
            let mut binding = meshes.binding(NODE, "subscribe");
            binding.caller.runtime = runtime(&format!("racer-{racer}"));
            let request = meshes.sealed(&binding).await;
            let (host, topic, start) =
                (Arc::clone(&meshes.host), topic.clone(), Arc::clone(&start));
            racers.spawn(async move {
                start.wait().await;
                host.admit_topic_subscription(
                    &request.protected,
                    &request.proof,
                    &protocol(),
                    &topic,
                )
                .await
            });
        }
        let outcomes = racers.join_all().await;
        let admitted = outcomes
            .iter()
            .filter(|outcome| matches!(outcome, Ok(Admission::Call { .. })))
            .count();
        let refused = outcomes
            .iter()
            .filter(|outcome| {
                matches!(
                    outcome,
                    Err(InboundRefusal::Replay(ReplayRefusal::SessionCapacity))
                )
            })
            .count();
        assert_eq!([admitted, refused], [1, RACERS - 1], "{outcomes:?}");
        let report = meshes
            .host
            .evict_topic_subscriber(
                &topic,
                &meshes.caller.identity.principal(),
                AuthorityRevision::new(1),
            )
            .await;
        assert_eq!(report.known_remote_sessions, 1, "round {round}");
    }
    meshes.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscription_evicted_during_its_admission_is_not_remembered() {
    let meshes = Meshes::open(|identity| identity).await;
    let topic = TopicName::try_from("events/orders").unwrap();
    let binding = meshes.binding(NODE, "subscribe");
    let request = meshes.sealed(&binding).await;
    let claims = meshes
        .host
        .verify_inbound_proofs(&binding, &request.protected, &request.proof)
        .await
        .unwrap();
    let evict = async || {
        meshes
            .host
            .evict_topic_subscriber(&topic, &binding.caller.principal, AuthorityRevision::new(1))
            .await
    };

    assert_eq!(evict().await.known_remote_sessions, 0);
    assert_eq!(
        meshes
            .host
            .remember_remote_topic_subscriber(&topic, &claims),
        Err(AuthorizationDenial::Forbidden)
    );
    assert_eq!(evict().await.known_remote_sessions, 0);
    meshes.close().await;
}

/// The claims passed every check before the eviction, which knew no session to cut.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_admission_overtaken_by_an_eviction_is_refused_and_cut() {
    let meshes = Meshes::open(|identity| identity).await;
    let binding = meshes.binding(NODE, "subscribe");
    let request = meshes.sealed(&binding).await;
    let claims = meshes
        .host
        .verify_inbound_proofs(&binding, &request.protected, &request.proof)
        .await
        .unwrap();
    let peer = binding.caller.runtime.as_str().parse().unwrap();
    let refused_and_cut = |topic: &TopicName| {
        let identity = meshes.host.identity_ref();
        let key = topic_key(identity.deployment(), identity.tenant(), topic).unwrap();
        let native = meshes.host.session_ref().native();
        assert!(
            !native
                .clear_peer_key_expr_revocation(peer, key.as_str())
                .unwrap()
        );
        assert_eq!(
            meshes.host.remember_remote_topic_subscriber(topic, &claims),
            Err(AuthorizationDenial::Forbidden)
        );
        assert!(
            native
                .clear_peer_key_expr_revocation(peer, key.as_str())
                .unwrap()
        );
    };
    let [one_topic, every_topic] =
        ["events/one", "events/every"].map(|name| TopicName::try_from(name).unwrap());
    let floor = AuthorityRevision::new(1);

    let _report = meshes
        .host
        .evict_topic_subscriber(&one_topic, &binding.caller.principal, floor)
        .await;
    refused_and_cut(&one_topic);
    let _report = meshes
        .host
        .evict_principal(&binding.caller.principal, floor)
        .await;
    refused_and_cut(&every_topic);
    meshes.close().await;
}

/// Whether the host withholds `topic` from the peer connected as `runtime`. Asking also
/// ends the cut.
fn was_cut(host: &Node, runtime: &RuntimeSessionId, topic: &TopicName) -> bool {
    let identity = host.identity_ref();
    let key = topic_key(identity.deployment(), identity.tenant(), topic).unwrap();
    host.session_ref()
        .native()
        .clear_peer_key_expr_revocation(runtime.as_str().parse().unwrap(), key.as_str())
        .unwrap()
}

/// A caller declares its own runtime, so a principal could name another peer's and then
/// get that peer cut through its own revocation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn evicting_a_caller_never_cuts_the_peer_whose_runtime_it_claims() {
    let meshes = Meshes::open(|identity| identity).await;
    let revoked = meshes.caller.identity.principal();
    let [discovered, calling] = [runtime("abc1"), runtime("abc2")];
    seed_direct_route(
        &meshes.host,
        &OTHER.parse().unwrap(),
        &discovered,
        ForwardingSupport::Disabled,
        AdvertisementVersion {
            epoch: DiscoveryEpoch::Volatile,
            sequence: 0,
        },
    );
    let victim = CallerSession {
        principal: OTHER.parse().unwrap(),
        runtime: calling.clone(),
    };
    meshes
        .host
        .replay
        .lock()
        .unwrap()
        .reserve(&victim, 0)
        .unwrap();
    let own = meshes.caller.runtime.clone();
    for claimed in [&discovered, &calling, &own] {
        let mut binding = meshes.binding(NODE, "value");
        binding.caller.runtime = claimed.clone();
        let admitted = meshes.admitted(&meshes.sealed(&binding).await).await;
        assert!(
            matches!(admitted, Ok(Admission::Call { .. })),
            "{admitted:?}"
        );
    }

    let topic = TopicName::try_from("events/orders").unwrap();
    let report = meshes
        .host
        .evict_topic_subscriber(&topic, &revoked, AuthorityRevision::new(1))
        .await;
    assert_eq!(report.known_remote_sessions, 1);
    assert_eq!(
        [&discovered, &calling, &own].map(|claimed| was_cut(&meshes.host, claimed, &topic)),
        [false, false, true]
    );

    // Nor does a refused admission that names the peer's runtime.
    let mut forged = meshes.binding(NODE, "subscribe");
    forged.caller.runtime = discovered.clone();
    let request = meshes.sealed(&forged).await;
    let claims = meshes
        .host
        .verify_inbound_proofs(&forged, &request.protected, &request.proof)
        .await
        .unwrap();
    assert_eq!(
        meshes
            .host
            .remember_remote_topic_subscriber(&topic, &claims),
        Err(AuthorizationDenial::Forbidden)
    );
    assert!(!was_cut(&meshes.host, &discovered, &topic));
    meshes.close().await;
}

/// The host both discovered this caller's node and served its calls.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_eviction_spares_a_session_that_already_called_at_its_floor() {
    let meshes = Meshes::open(|identity| identity).await;
    let own = meshes.caller.runtime.clone();
    seed_direct_route(
        &meshes.host,
        &CALLER.parse().unwrap(),
        &own,
        ForwardingSupport::Disabled,
        AdvertisementVersion {
            epoch: DiscoveryEpoch::Volatile,
            sequence: 0,
        },
    );
    let mut rotated = meshes.binding(NODE, "value");
    rotated.authority_revision = 5;
    let admitted = meshes.admitted(&meshes.sealed(&rotated).await).await;
    assert!(
        matches!(admitted, Ok(Admission::Call { .. })),
        "{admitted:?}"
    );

    let topic = TopicName::try_from("events/orders").unwrap();
    // The last request is lower than the floor that stays in force.
    for (requested, cut) in [(3, false), (5, false), (6, true), (2, true)] {
        let report = meshes
            .host
            .evict_topic_subscriber(
                &topic,
                &rotated.caller.principal,
                AuthorityRevision::new(requested),
            )
            .await;
        assert_eq!(
            report.known_remote_sessions,
            usize::from(cut),
            "{requested}"
        );
        assert_eq!(was_cut(&meshes.host, &own, &topic), cut, "{requested}");
    }
    meshes.close().await;
}

/// A delegated subscriber's session belongs to the subscriber, not to the revoked issuer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn evicting_a_grant_issuer_cuts_the_subscriber_it_delegated_to() {
    let meshes = Meshes::open(|identity| identity).await;
    let issuer: PrincipalAid = ROOT_ISSUER.parse().unwrap();
    let mut binding = meshes.binding(NODE, "subscribe");
    binding.grant_issuer = issuer.clone();
    let request = meshes.sealed(&binding).await;
    let topic = TopicName::try_from("events/orders").unwrap();
    let admitted = meshes
        .host
        .admit_topic_subscription(&request.protected, &request.proof, &protocol(), &topic)
        .await;
    assert!(
        matches!(admitted, Ok(Admission::Call { .. })),
        "{admitted:?}"
    );

    let report = meshes
        .host
        .evict_topic_subscriber(&topic, &issuer, AuthorityRevision::new(1))
        .await;
    assert_eq!(report.known_remote_sessions, 1);
    assert!(was_cut(&meshes.host, &binding.caller.runtime, &topic));
    meshes.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn requests_beyond_the_identity_s_wire_limits_are_refused_on_both_sides() {
    let meshes = Meshes::open(|identity| identity).await;
    let request = meshes.sealed(&meshes.binding(NODE, "increment")).await;
    let small = Meshes {
        host: open(NODE, listening(), |double| {
            double.limits(limited(request.protected.len().checked_sub(1).unwrap(), 64))
        })
        .await,
        caller: Arc::clone(&meshes.caller),
    };
    let inbound = small
        .host
        .admit(
            &request.protected,
            &request.proof,
            &protocol(),
            counter_permission,
        )
        .await;
    assert!(
        matches!(
            inbound,
            Err(InboundRefusal::WireLimits(json::Error::InputBytes))
        ),
        "{inbound:?}"
    );
    small.host.close().await.unwrap();

    let tight_input = Meshes {
        host: Arc::clone(&meshes.host),
        caller: open(CALLER, listening(), |double| double.limits(limited(64, 64))).await,
    };
    let outbound = tight_input
        .counter()
        .call::<_, u64>("increment", (3_u64,))
        .await;
    assert!(
        matches!(
            outbound,
            Err(RemoteCallError::Refused(RemoteRefusal::WireLimits(
                json::Error::InputBytes
            )))
        ),
        "{outbound:?}"
    );
    tight_input.caller.close().await.unwrap();

    let tight_proof = Meshes {
        host: Arc::clone(&meshes.host),
        caller: open(CALLER, listening(), |double| {
            double.limits(limited(8_192, 8))
        })
        .await,
    };
    let outbound = tight_proof
        .counter()
        .call::<_, u64>("increment", (3_u64,))
        .await;
    assert!(
        matches!(
            outbound,
            Err(RemoteCallError::Refused(RemoteRefusal::WireLimits(
                json::Error::ProofBytes
            )))
        ),
        "{outbound:?}"
    );
    tight_proof.caller.close().await.unwrap();
    meshes.close().await;
}

/// The host's own `Counter`: counts the calls that reached it and answers 5.
struct Counting {
    calls: Arc<Mutex<u64>>,
}

impl Responder for Counting {
    type Error = Infallible;

    fn required_permission(&self, method: &str) -> Option<OperationPermission> {
        counter_permission(method)
    }

    fn respond(
        &self,
        _call: InboundCall,
    ) -> impl Future<Output = Result<CallOutput, Infallible>> + Send + '_ {
        let mut calls = self.calls.lock().unwrap();
        *calls = calls.checked_add(1).unwrap();
        core::future::ready(Ok(CallOutput::encode(&5_u64).unwrap()))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_refused_before_sending_never_reaches_the_target() {
    timeout(BOUND, async {
        let calls = Arc::new(Mutex::new(0_u64));
        for (conduct, limits) in [
            (Conduct::RefuseProtection, DEFAULT_MESH_WIRE_LIMITS),
            (Conduct::Honest, limited(8_192, 8)),
            (Conduct::Honest, DEFAULT_MESH_WIRE_LIMITS),
        ] {
            let meshes = Meshes::linked(
                |double| double,
                |double| double.conduct(conduct).limits(limits),
            )
            .await;
            let counting = Counting {
                calls: Arc::clone(&calls),
            };
            let exposure = meshes
                .host
                .expose(PROTOCOL, ExposureReach::Cluster, counting)
                .await
                .unwrap();
            let _signed =
                publish_counter_discovery(&meshes.host, ForwardingSupport::Disabled).await;
            let node_disc = String::from(node_key(&NODE.parse().unwrap()).unwrap());
            let route_key = String::from(actor_key(&NODE.parse().unwrap(), PROTOCOL).unwrap());
            await_route_ready(meshes.caller.session.native(), &node_disc).await;
            await_route_ready(meshes.caller.session.native(), &route_key).await;
            let caller = if limits == DEFAULT_MESH_WIRE_LIMITS {
                RemoteCaller::new(pooled(&meshes.caller), NODE.parse().unwrap(), PROTOCOL)
            } else {
                meshes.counter()
            };
            let outcome = caller.call::<_, u64>("increment", (3_u64,)).await;
            let before = *calls.lock().unwrap();
            match (conduct, limits == DEFAULT_MESH_WIRE_LIMITS) {
                (Conduct::RefuseProtection, _) => assert!(
                    matches!(outcome, Err(RemoteCallError::Protection(_))),
                    "{outcome:?}"
                ),
                (_, false) => assert!(
                    matches!(
                        outcome,
                        Err(RemoteCallError::Refused(RemoteRefusal::WireLimits(_)))
                    ),
                    "{outcome:?}"
                ),
                (_, true) => assert_eq!(outcome.unwrap(), 5),
            }
            exposure.withdraw().await.unwrap();
            meshes.close().await;
            let expected =
                u64::from(conduct == Conduct::Honest && limits == DEFAULT_MESH_WIRE_LIMITS);
            assert_eq!(before, expected, "{conduct:?}");
        }
    })
    .await
    .unwrap();
}

/// What a host answering outside the mesh's own serving path replies.
#[derive(Clone, Copy, Debug)]
enum Answering {
    Oversized,
    Unproven,
    Forged,
    CallerSigned,
    Honest,
    Malformed,
    ForgedThenHonest,
}

/// One reply as a raw host sends it.
struct Raw {
    protected: Vec<u8>,
    proof: Option<Box<[u8]>>,
}

async fn sealed_reply(host: &Mesh<Double>, protected: Vec<u8>, binding: &RequestBinding) -> Raw {
    let Sealed { protected, proof } = host
        .seal(protected, ProofSubject::Reply(binding))
        .await
        .unwrap();
    Raw {
        protected,
        proof: Some(proof),
    }
}

async fn raw_replies(
    host: &Mesh<Double>,
    answering: Answering,
    binding: &RequestBinding,
) -> Vec<Raw> {
    let reply = envelope::encode_reply(binding, &Value::from(5_u64)).unwrap();
    let forged = Raw {
        protected: reply.clone(),
        proof: Some(Box::from(&b"forged"[..])),
    };
    match answering {
        Answering::Oversized => vec![Raw {
            protected: vec![
                b' ';
                DEFAULT_MESH_WIRE_LIMITS
                    .input_bytes
                    .get()
                    .checked_add(1)
                    .unwrap()
            ],
            proof: Some(Box::from(&b"proof"[..])),
        }],
        Answering::Unproven => vec![Raw {
            protected: reply,
            proof: None,
        }],
        Answering::Forged => vec![forged],
        Answering::CallerSigned => {
            // A request proof names the caller as its signer, not the target.
            let proof = host
                .identity
                .protect(ProtectionInput {
                    protected: &reply,
                    subject: ProofSubject::Request(binding),
                })
                .await
                .unwrap();
            vec![Raw {
                protected: reply,
                proof: Some(proof),
            }]
        }
        Answering::Honest => vec![sealed_reply(host, reply, binding).await],
        Answering::Malformed => vec![sealed_reply(host, br#"{"x":1}"#.to_vec(), binding).await],
        Answering::ForgedThenHonest => vec![forged, sealed_reply(host, reply, binding).await],
    }
}

/// Answer the next `Counter` query on the host with `answering`, bypassing its mesh.
async fn raw_host(host: &Node, answering: Answering) -> JoinHandle<()> {
    let route = actor_key(host.identity.node_aid(), PROTOCOL).unwrap();
    let queryable = host
        .session
        .native()
        .declare_queryable(String::from(route))
        .await
        .unwrap();
    let host = Arc::clone(host);
    tokio::spawn(async move {
        let query = queryable.recv_async().await.unwrap();
        let protected = query.payload().unwrap().to_bytes();
        let binding = request_binding(&protected).unwrap();
        for Raw { protected, proof } in raw_replies(&host, answering, &binding).await {
            let reply = query.reply(query.key_expr().clone(), protected);
            match proof {
                Some(proof) => reply.attachment(proof.into_vec()).await.unwrap(),
                None => reply.await.unwrap(),
            }
        }
    })
}

async fn call_raw_host(
    answering: Answering,
    caller: impl FnOnce(Double) -> Double,
) -> Result<u64, RemoteCallError> {
    let meshes = Meshes::linked(|double| double, caller).await;
    let answered = raw_host(&meshes.host, answering).await;
    let _signed = publish_counter_discovery(&meshes.host, ForwardingSupport::Disabled).await;
    let node_disc = String::from(node_key(&NODE.parse().unwrap()).unwrap());
    let route_key = String::from(actor_key(&NODE.parse().unwrap(), PROTOCOL).unwrap());
    await_route_ready(meshes.caller.session.native(), &node_disc).await;
    await_route_ready(meshes.caller.session.native(), &route_key).await;
    let outcome = RemoteCaller::new(pooled(&meshes.caller), NODE.parse().unwrap(), PROTOCOL)
        .call::<_, u64>("increment", (3_u64,))
        .await;
    answered.await.unwrap();
    meshes.close().await;
    outcome
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_reply_that_does_not_verify_as_this_request_s_is_uncertain() {
    timeout(BOUND, async {
        let honest = |double| double;
        let oversized = call_raw_host(Answering::Oversized, honest).await;
        assert!(
            matches!(
                oversized,
                Err(RemoteCallError::Uncertain(RemoteUncertainty::WireLimits(
                    json::Error::InputBytes
                )))
            ),
            "{oversized:?}"
        );
        let unproven = call_raw_host(Answering::Unproven, honest).await;
        assert!(
            matches!(
                unproven,
                Err(RemoteCallError::Uncertain(RemoteUncertainty::MissingProof))
            ),
            "{unproven:?}"
        );
        for answering in [Answering::Forged, Answering::CallerSigned] {
            let unverified = call_raw_host(answering, honest).await;
            assert!(
                matches!(
                    unverified,
                    Err(RemoteCallError::Uncertain(RemoteUncertainty::Unverified(_)))
                ),
                "{answering:?}: {unverified:?}"
            );
        }
        for conduct in [Conduct::ClaimDenial, Conduct::ClaimForeignBinding] {
            let claimed = call_raw_host(Answering::Honest, |double| double.conduct(conduct)).await;
            assert!(
                matches!(
                    claimed,
                    Err(RemoteCallError::Uncertain(RemoteUncertainty::Claims))
                ),
                "{conduct:?}: {claimed:?}"
            );
        }
        let malformed = call_raw_host(Answering::Malformed, honest).await;
        assert!(
            matches!(
                malformed,
                Err(RemoteCallError::Uncertain(RemoteUncertainty::Envelope(_)))
            ),
            "{malformed:?}"
        );
        assert_eq!(call_raw_host(Answering::Honest, honest).await.unwrap(), 5);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unverified_reply_does_not_eclipse_the_verified_one_after_it() {
    timeout(BOUND, async {
        let settled = call_raw_host(Answering::ForgedThenHonest, |double| double).await;
        assert_eq!(settled.unwrap(), 5);
    })
    .await
    .unwrap();
}

/// A responder that holds its one accepted call until released.
struct Gated {
    entered: Mutex<Option<oneshot::Sender<()>>>,
    release: Arc<Notify>,
}

impl Responder for Gated {
    type Error = Infallible;

    fn required_permission(&self, method: &str) -> Option<OperationPermission> {
        counter_permission(method)
    }

    fn respond(
        &self,
        _call: InboundCall,
    ) -> impl Future<Output = Result<CallOutput, Infallible>> + Send + '_ {
        let entered = self.entered.lock().unwrap().take();
        if let Some(entered) = entered {
            entered.send(()).unwrap();
        }
        async move {
            self.release.notified().await;
            Ok(CallOutput::encode(&5_u64).unwrap())
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn withdrawing_a_route_answers_the_call_it_already_accepted() {
    timeout(BOUND, async {
        let meshes = Meshes::linked(|double| double, |double| double).await;
        let (entered, accepted) = oneshot::channel();
        let release = Arc::new(Notify::new());
        let gated = Gated {
            entered: Mutex::new(Some(entered)),
            release: Arc::clone(&release),
        };
        let exposure = meshes
            .host
            .expose(PROTOCOL, ExposureReach::Cluster, gated)
            .await
            .unwrap();
        let _signed = publish_counter_discovery(&meshes.host, ForwardingSupport::Disabled).await;
        let node_disc = String::from(node_key(&NODE.parse().unwrap()).unwrap());
        let route_key = String::from(actor_key(&NODE.parse().unwrap(), PROTOCOL).unwrap());
        await_route_ready(meshes.caller.session.native(), &node_disc).await;
        await_route_ready(meshes.caller.session.native(), &route_key).await;
        let caller = RemoteCaller::new(pooled(&meshes.caller), NODE.parse().unwrap(), PROTOCOL);
        let call = tokio::spawn(async move { caller.call::<_, u64>("increment", (3_u64,)).await });
        accepted.await.unwrap();

        let mut withdrawing = tokio::spawn(exposure.withdraw());
        assert!(
            timeout(Duration::from_millis(300), &mut withdrawing)
                .await
                .is_err(),
            "withdrawal waits for the accepted call"
        );
        release.notify_one();
        withdrawing.await.unwrap().unwrap();
        assert_eq!(call.await.unwrap().unwrap(), 5);
        meshes.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_host_runtime_receives_its_own_gapless_sequence() {
    let meshes = Meshes::open(|identity| identity).await;
    let (first, second) = (runtime("first-host"), runtime("second-host"));
    let issued = [
        meshes.caller.issue(&first),
        meshes.caller.issue(&second),
        meshes.caller.issue(&second),
        meshes.caller.issue(&first),
    ];
    assert_eq!(issued, [Ok(0), Ok(0), Ok(1), Ok(1)]);
    meshes.close().await;
}

#[test]
fn a_protocol_that_cannot_form_a_route_key_is_refused_with_its_rule() {
    let node = NODE.parse::<NodeAid>().unwrap();
    for (protocol, expected) in refused_keys() {
        let refused = actor_key(&node, &protocol);
        assert_eq!(refused.err(), Some(expected), "{protocol:?}");
    }
}

#[test]
fn the_default_wire_limits_fit_a_proof_of_16_kib() {
    assert_eq!(DEFAULT_MESH_WIRE_LIMITS.proof_bytes.get(), 16_384);
    assert_eq!(
        DEFAULT_MESH_WIRE_LIMITS,
        json::Limits {
            proof_bytes: DEFAULT_MESH_WIRE_LIMITS.proof_bytes,
            ..json::Limits::standard()
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn envelope_forwarding_roundtrip_direct_wire_compatibility_and_malformed_frames() {
    let meshes = Meshes::open(|identity| identity).await;
    let direct = meshes.binding(NODE, "increment");
    let direct_bytes = envelope::encode_request(&direct, &(3_u64,)).unwrap();
    let direct_text = core::str::from_utf8(&direct_bytes).unwrap();
    assert!(!direct_text.contains("\"forwarding\""));
    assert_eq!(request_binding(&direct_bytes).unwrap(), direct);

    let provenance = ForwardingProvenance::single_hop(GATEWAY.parse().unwrap(), runtime("gw-rt"));
    let forwarded = meshes.binding_for(
        NODE,
        "increment",
        OperationPermission::Send,
        Some(provenance),
    );
    let forwarded_bytes = envelope::encode_request(&forwarded, &(3_u64,)).unwrap();
    assert_eq!(request_binding(&forwarded_bytes).unwrap(), forwarded);

    // Empty forwarding array and depth > 1 fail closed at decode.
    let mut empty_json: Value = serde_json::from_slice(&forwarded_bytes).unwrap();
    empty_json["bombay"]["forwarding"] = serde_json::json!([]);
    let empty_err = request_binding(&serde_json::to_vec(&empty_json).unwrap());
    assert!(
        matches!(
            empty_err,
            Err(EnvelopeError::Forwarding(ForwardingRefusal::Empty))
        ),
        "{empty_err:?}"
    );

    let mut deep_json: Value = serde_json::from_slice(&forwarded_bytes).unwrap();
    deep_json["bombay"]["forwarding"] = serde_json::json!([
        {"gateway": GATEWAY, "runtime": "gw-1"},
        {"gateway": OTHER_GATEWAY, "runtime": "gw-2"}
    ]);
    let deep_err = request_binding(&serde_json::to_vec(&deep_json).unwrap());
    assert!(
        matches!(
            deep_err,
            Err(EnvelopeError::Forwarding(ForwardingRefusal::TooDeep))
        ),
        "{deep_err:?}"
    );

    // Attestation & Hop 2 proof framing roundtrip + fail-closed checks.
    let attestation = envelope::encode_forward_attestation(b"req", b"sig").unwrap();
    assert!(attestation.starts_with(b"bombay/forward/v1\0"));
    assert!(matches!(
        envelope::encode_forward_attestation(b"", b"sig"),
        Err(EnvelopeError::ProofFrame)
    ));
    assert!(matches!(
        envelope::encode_forward_attestation(b"req", b""),
        Err(EnvelopeError::ProofFrame)
    ));

    let framed = envelope::encode_forwarded_proofs(b"origin-sig", b"gw-sig").unwrap();
    let decoded = envelope::decode_forwarded_proofs(&framed).unwrap();
    assert_eq!(
        decoded,
        ForwardedProofs {
            origin: b"origin-sig",
            gateway: b"gw-sig",
        }
    );
    assert!(matches!(
        envelope::encode_forwarded_proofs(b"", b"gw"),
        Err(EnvelopeError::ProofFrame)
    ));
    assert!(matches!(
        envelope::encode_forwarded_proofs(b"orig", b""),
        Err(EnvelopeError::ProofFrame)
    ));
    let mut bad_version = framed.clone();
    bad_version[0] = 2;
    assert!(matches!(
        envelope::decode_forwarded_proofs(&bad_version),
        Err(EnvelopeError::ProofFrame)
    ));
    assert!(matches!(
        envelope::decode_forwarded_proofs(&framed[..framed.len() - 1]),
        Err(EnvelopeError::ProofFrame)
    ));
    let mut trailing = framed.clone();
    trailing.push(0);
    assert!(matches!(
        envelope::decode_forwarded_proofs(&trailing),
        Err(EnvelopeError::ProofFrame)
    ));

    assert_gateway_discovery_bundle_framing();

    meshes.close().await;
}

fn assert_gateway_discovery_bundle_framing() {
    let gw_signed = SignedDiscovery {
        protected: Arc::from(&b"gw-adv-bytes"[..]),
        proof: Arc::from(&b"gw-proof-bytes"[..]),
    };
    let tgt_signed = SignedDiscovery {
        protected: Arc::from(&b"tgt-adv-bytes"[..]),
        proof: Arc::from(&b"tgt-proof-bytes"[..]),
    };
    let encoded_bundle = encode_gateway_discovery_bundle(&gw_signed, &tgt_signed).unwrap();
    let decoded_bundle = decode_gateway_discovery_bundle(&encoded_bundle).unwrap();
    assert_eq!(decoded_bundle.gateway_protected, b"gw-adv-bytes");
    assert_eq!(decoded_bundle.gateway_proof, b"gw-proof-bytes");
    assert_eq!(decoded_bundle.target_protected, b"tgt-adv-bytes");
    assert_eq!(decoded_bundle.target_proof, b"tgt-proof-bytes");
    let mut bad_bundle_version = encoded_bundle.clone();
    bad_bundle_version[0] = 2;
    assert!(matches!(
        decode_gateway_discovery_bundle(&bad_bundle_version),
        Err(EnvelopeError::ProofFrame)
    ));
    assert!(matches!(
        decode_gateway_discovery_bundle(&encoded_bundle[..encoded_bundle.len() - 1]),
        Err(EnvelopeError::ProofFrame)
    ));
    let mut trailing_bundle = encoded_bundle;
    trailing_bundle.push(0);
    assert!(matches!(
        decode_gateway_discovery_bundle(&trailing_bundle),
        Err(EnvelopeError::ProofFrame)
    ));
}

#[test]
fn forwarding_config_and_gateway_keys_invariants() {
    assert_eq!(
        ForwardingConfig::new(Duration::ZERO, DEFAULT_DISCOVERY_TIMEOUT),
        Err(ForwardingConfigError::ZeroForwardTimeout)
    );
    assert_eq!(
        ForwardingConfig::new(DEFAULT_CALL_TIMEOUT, Duration::ZERO),
        Err(ForwardingConfigError::ZeroDiscoveryTimeout)
    );
    let standard = ForwardingConfig::default();
    assert_eq!(standard, ForwardingConfig::standard());
    assert_eq!(standard.forward_timeout(), DEFAULT_CALL_TIMEOUT);
    assert_eq!(standard.discovery_timeout(), DEFAULT_DISCOVERY_TIMEOUT);

    let gw: NodeAid = GATEWAY.parse().unwrap();
    let discover_key = String::from(gateway_discover_key(&gw).unwrap());
    let forward_key = String::from(gateway_forward_key(&gw).unwrap());
    assert!(discover_key.starts_with("bombay/v1-gw/"));
    assert!(forward_key.starts_with("bombay/v1-gw/"));
    assert_ne!(
        discover_key,
        String::from(actor_key(&gw, "discover").unwrap())
    );
    assert_ne!(
        forward_key,
        String::from(actor_key(&gw, "forward").unwrap())
    );
}

#[test]
fn gateway_replay_guard_scopes_targets_and_evicts_fifo() {
    let mut guard = GatewayReplayGuard::new(NonZeroUsize::new(2).unwrap());
    let caller = CallerSession {
        principal: CALLER.parse().unwrap(),
        runtime: runtime("caller-rt"),
    };
    let k_t1 = ForwardedKey {
        caller: caller.clone(),
        target_runtime: runtime("target-1"),
        sequence: 0,
    };
    let k_t2 = ForwardedKey {
        caller: caller.clone(),
        target_runtime: runtime("target-2"),
        sequence: 0,
    };
    let k_t3 = ForwardedKey {
        caller,
        target_runtime: runtime("target-3"),
        sequence: 0,
    };
    assert!(!guard.contains(&k_t1));
    let first_t1 = guard.record(k_t1.clone());
    assert_eq!(first_t1, ReplayAdmission::Fresh);
    assert!(guard.contains(&k_t1));
    let dup_t1 = guard.record(k_t1.clone());
    assert_eq!(dup_t1, ReplayAdmission::Duplicate);
    // Distinct target_runtime with same (caller, seq=0) must not collide.
    let first_t2 = guard.record(k_t2.clone());
    assert_eq!(first_t2, ReplayAdmission::Fresh);
    // Recording a 3rd entry at capacity 2 evicts the oldest (k_t1) while retaining k_t2.
    let first_t3 = guard.record(k_t3.clone());
    assert_eq!(first_t3, ReplayAdmission::Fresh);
    assert!(!guard.contains(&k_t1));
    assert!(guard.contains(&k_t2));
    assert!(guard.contains(&k_t3));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn net13_per_operation_permissions_admit_matching_and_refuse_downgrades() {
    let meshes = Meshes::open(|identity| identity).await;

    let stop_binding = meshes.binding_for(NODE, "halt", OperationPermission::Stop, None);
    let stop_admitted = meshes.admitted(&meshes.sealed(&stop_binding).await).await;
    assert!(
        matches!(stop_admitted, Ok(Admission::Call { .. })),
        "{stop_admitted:?}"
    );

    let admin_binding =
        meshes.binding_for(NODE, "reconfigure", OperationPermission::Administer, None);
    let admin_admitted = meshes.admitted(&meshes.sealed(&admin_binding).await).await;
    assert!(
        matches!(admin_admitted, Ok(Admission::Call { .. })),
        "{admin_admitted:?}"
    );

    for (method, wrong_permission) in [
        ("halt", OperationPermission::Send),
        ("reconfigure", OperationPermission::Send),
        ("reconfigure", OperationPermission::Stop),
        ("unknown_method", OperationPermission::Send),
    ] {
        let downgraded = meshes.binding_for(NODE, method, wrong_permission, None);
        let refused = meshes.admitted(&meshes.sealed(&downgraded).await).await;
        assert!(
            matches!(refused, Err(InboundRefusal::Misrouted)),
            "{method}/{wrong_permission:?}: {refused:?}"
        );
    }

    meshes.close().await;
}

async fn seal_hop2_frame(
    gateway_node: &Node,
    binding: &RequestBinding,
    origin_protected: &[u8],
    origin_proof: &[u8],
) -> Vec<u8> {
    let forward_bytes =
        envelope::encode_forward_attestation(origin_protected, origin_proof).unwrap();
    let gw_proof = gateway_node
        .identity
        .protect(ProtectionInput {
            protected: &forward_bytes,
            subject: ProofSubject::Forward(binding),
        })
        .await
        .unwrap();
    envelope::encode_forwarded_proofs(origin_proof, &gw_proof).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_hop_admit_accepts_valid_forwarded_call_and_rejects_replay() {
    let meshes = Meshes::open(|identity| identity).await;
    let gateway_node = open(GATEWAY, listening(), |double| double).await;
    let provenance =
        ForwardingProvenance::single_hop(GATEWAY.parse().unwrap(), gateway_node.runtime.clone());
    let binding = meshes.binding_for(
        NODE,
        "halt",
        OperationPermission::Stop,
        Some(provenance.clone()),
    );
    let origin = meshes.sealed(&binding).await;
    let hop2_attachment =
        seal_hop2_frame(&gateway_node, &binding, &origin.protected, &origin.proof).await;

    let admitted = meshes
        .host
        .admit(
            &origin.protected,
            &hop2_attachment,
            &protocol(),
            counter_permission,
        )
        .await;
    let Ok(Admission::Call {
        binding: admitted_binding,
        call,
        ..
    }) = admitted
    else {
        panic!("valid two-hop request should admit: {admitted:?}");
    };
    assert_eq!(admitted_binding, binding);
    assert_eq!(call.caller(), &binding.caller);
    assert_eq!(call.forwarding(), Some(&provenance));
    assert_eq!(call.method(), "halt");

    let replayed = meshes
        .host
        .admit(
            &origin.protected,
            &hop2_attachment,
            &protocol(),
            counter_permission,
        )
        .await;
    assert!(
        matches!(
            replayed,
            Err(InboundRefusal::Replay(ReplayRefusal::Replayed))
        ),
        "{replayed:?}"
    );

    gateway_node.close().await.unwrap();
    meshes.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_hop_admit_rejects_bypass_forged_caller_and_invalid_hops() {
    let meshes = Meshes::open(|identity| identity).await;
    let gateway_node = open(GATEWAY, listening(), |double| double).await;
    let provenance =
        ForwardingProvenance::single_hop(GATEWAY.parse().unwrap(), gateway_node.runtime.clone());
    let binding = meshes.binding_for(NODE, "halt", OperationPermission::Stop, Some(provenance));
    let origin = meshes.sealed(&binding).await;
    let hop2_attachment =
        seal_hop2_frame(&gateway_node, &binding, &origin.protected, &origin.proof).await;

    // 1. Bypassed gateway (raw origin_proof without Hop 2 frame) fails closed.
    let raw_bypass = meshes
        .host
        .admit(
            &origin.protected,
            &origin.proof,
            &protocol(),
            counter_permission,
        )
        .await;
    assert!(
        matches!(
            raw_bypass,
            Err(InboundRefusal::Envelope(EnvelopeError::ProofFrame))
        ),
        "{raw_bypass:?}"
    );

    // 2. Bypassed gateway (Hop 2 frame with forged gateway_proof) fails closed.
    let forged_gw_frame = envelope::encode_forwarded_proofs(&origin.proof, b"forged-gw").unwrap();
    let forged_gw = meshes
        .host
        .admit(
            &origin.protected,
            &forged_gw_frame,
            &protocol(),
            counter_permission,
        )
        .await;
    assert!(
        matches!(forged_gw, Err(InboundRefusal::Unverified(_))),
        "{forged_gw:?}"
    );

    // 3. Compromised gateway forging caller=C (valid gateway proof, forged origin proof) fails closed.
    let forged_origin_frame =
        seal_hop2_frame(&gateway_node, &binding, &origin.protected, b"forged-origin").await;
    let forged_caller = meshes
        .host
        .admit(
            &origin.protected,
            &forged_origin_frame,
            &protocol(),
            counter_permission,
        )
        .await;
    assert!(
        matches!(forged_caller, Err(InboundRefusal::Unverified(_))),
        "{forged_caller:?}"
    );

    // 4. CallerAsGateway and TargetAsGateway bindings fail closed as InboundRefusal::Forwarding.
    for (bad_gw, expected_refusal) in [
        (CALLER, ForwardingRefusal::CallerAsGateway),
        (NODE, ForwardingRefusal::TargetAsGateway),
    ] {
        let mut bad_binding = binding.clone();
        bad_binding.forwarding = Some(ForwardingProvenance::single_hop(
            bad_gw.parse().unwrap(),
            runtime("bad-gw-rt"),
        ));
        let bad_bytes = envelope::encode_request(&bad_binding, &(3_u64,)).unwrap();
        let refused = meshes
            .host
            .admit(
                &bad_bytes,
                &hop2_attachment,
                &protocol(),
                counter_permission,
            )
            .await;
        assert!(
            matches!(refused, Err(InboundRefusal::Forwarding(cause)) if cause == expected_refusal),
            "{bad_gw}: {refused:?}"
        );
    }

    gateway_node.close().await.unwrap();
    meshes.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_hop_admit_rejects_payload_path_tampering_and_wrong_gateway_proof() {
    let meshes = Meshes::open(|identity| identity).await;
    let gateway_node = open(GATEWAY, listening(), |double| double).await;
    let provenance =
        ForwardingProvenance::single_hop(GATEWAY.parse().unwrap(), gateway_node.runtime.clone());
    let binding = meshes.binding_for(NODE, "halt", OperationPermission::Stop, Some(provenance));
    let origin = meshes.sealed(&binding).await;

    // 1. Compromised gateway tampering with payload arguments after caller signed fails closed.
    let tampered_protected = envelope::encode_request(&binding, &(999_u64,)).unwrap();
    let tampered_frame =
        seal_hop2_frame(&gateway_node, &binding, &tampered_protected, &origin.proof).await;
    let tampered = meshes
        .host
        .admit(
            &tampered_protected,
            &tampered_frame,
            &protocol(),
            counter_permission,
        )
        .await;
    assert!(
        matches!(tampered, Err(InboundRefusal::Unverified(_))),
        "{tampered:?}"
    );

    // 2. Forwarding-path rewrite (substituting OTHER_GATEWAY with original origin_proof) fails closed.
    let mut path_tampered_binding = binding.clone();
    path_tampered_binding.forwarding = Some(ForwardingProvenance::single_hop(
        OTHER_GATEWAY.parse().unwrap(),
        runtime("other-gw-rt"),
    ));
    let path_tampered_bytes = envelope::encode_request(&path_tampered_binding, &(3_u64,)).unwrap();
    let path_tampered_frame = seal_hop2_frame(
        &gateway_node,
        &path_tampered_binding,
        &path_tampered_bytes,
        &origin.proof,
    )
    .await;
    let path_tampered = meshes
        .host
        .admit(
            &path_tampered_bytes,
            &path_tampered_frame,
            &protocol(),
            counter_permission,
        )
        .await;
    assert!(
        matches!(path_tampered, Err(InboundRefusal::Unverified(_))),
        "forwarding-path rewrite must fail closed: {path_tampered:?}"
    );

    // 3. Wrong-gateway proof (signed for OTHER_GATEWAY binding, presented against GATEWAY binding) fails closed.
    let wrong_gw_frame = seal_hop2_frame(
        &gateway_node,
        &path_tampered_binding,
        &origin.protected,
        &origin.proof,
    )
    .await;
    let wrong_gw = meshes
        .host
        .admit(
            &origin.protected,
            &wrong_gw_frame,
            &protocol(),
            counter_permission,
        )
        .await;
    assert!(
        matches!(wrong_gw, Err(InboundRefusal::Unverified(_))),
        "wrong-gateway attestation must fail closed: {wrong_gw:?}"
    );

    gateway_node.close().await.unwrap();
    meshes.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_caller_via_checks_distinctness_fresh_cache_and_grant_issuer() {
    let distinct_principal: PrincipalAid = OTHER_GATEWAY.parse().unwrap();
    let root_issuer: PrincipalAid = ROOT_ISSUER.parse().unwrap();
    let caller_node = open(CALLER, listening(), |double| {
        double
            .principal_as(distinct_principal.clone())
            .issued_by(root_issuer.clone(), 42)
    })
    .await;

    let direct = RemoteCaller::new(pooled(&caller_node), NODE.parse().unwrap(), PROTOCOL);
    seed_direct_route(
        &caller_node,
        &NODE.parse().unwrap(),
        &runtime("stale-direct-rt"),
        ForwardingSupport::Disabled,
        AdvertisementVersion {
            epoch: DiscoveryEpoch::Volatile,
            sequence: 0,
        },
    );

    // Self-node as gateway fails pre-send before any discovery traffic.
    let self_node_err = direct
        .clone()
        .via(CALLER.parse().unwrap())
        .call::<_, u64>("value", ())
        .await;
    assert!(
        matches!(
            self_node_err,
            Err(RemoteCallError::Refused(RemoteRefusal::Forwarding(
                ForwardingRefusal::CallerAsGateway
            )))
        ),
        "{self_node_err:?}"
    );

    // Caller principal (distinct from node_aid) as gateway also fails pre-send.
    let self_principal_err = direct
        .clone()
        .via(OTHER_GATEWAY.parse().unwrap())
        .call::<_, u64>("value", ())
        .await;
    assert!(
        matches!(
            self_principal_err,
            Err(RemoteCallError::Refused(RemoteRefusal::Forwarding(
                ForwardingRefusal::CallerAsGateway
            )))
        ),
        "{self_principal_err:?}"
    );

    // Target as gateway fails pre-send.
    let target_gw_err = direct
        .clone()
        .via(NODE.parse().unwrap())
        .call::<_, u64>("value", ())
        .await;
    assert!(
        matches!(
            target_gw_err,
            Err(RemoteCallError::Refused(RemoteRefusal::Forwarding(
                ForwardingRefusal::TargetAsGateway
            )))
        ),
        "{target_gw_err:?}"
    );

    // Switching to .via() preserves schema_version and targets the chosen gateway.
    let forwarded_caller = direct.via(GATEWAY.parse().unwrap());
    let bound = steps(&caller_node, &forwarded_caller)
        .binding(
            "value",
            OperationPermission::Send,
            ActorHost {
                node: NODE.parse().unwrap(),
                runtime: runtime("target-rt"),
                generation: 0,
            },
            None,
        )
        .unwrap();
    assert_eq!(bound.grant_issuer, root_issuer);
    assert_eq!(bound.authority_revision, 42);

    caller_node.close().await.unwrap();
}

/// Whether a session's Zenoh routing table holds a queryable matching a key.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RouteMatch {
    Matched,
    Unmatched,
}

impl RouteMatch {
    const fn observed(matching: bool) -> Self {
        if matching {
            Self::Matched
        } else {
            Self::Unmatched
        }
    }
}

async fn await_route_match(session: &zenoh::Session, key: &str, wanted: RouteMatch) {
    let querier = session.declare_querier(key).await.unwrap();
    let matching = querier.matching_listener().await.unwrap();
    if RouteMatch::observed(querier.matching_status().await.unwrap().matching()) != wanted {
        while RouteMatch::observed(matching.recv_async().await.unwrap().matching()) != wanted {}
    }
    matching.undeclare().await.unwrap();
    querier.undeclare().await.unwrap();
}

/// Wait until `session`'s Zenoh routing table observes a matching queryable for `key`.
async fn await_route_ready(session: &zenoh::Session, key: &str) {
    await_route_match(session, key, RouteMatch::Matched).await;
}

/// Wait until `session`'s Zenoh routing table has dropped every queryable for `key`.
///
/// A withdraw is local to the host; until the undeclaration reaches `session`, the stale
/// route still satisfies [`await_route_ready`] for a re-exposure on the same key.
async fn await_route_withdrawn(session: &zenoh::Session, key: &str) {
    await_route_match(session, key, RouteMatch::Unmatched).await;
}

/// Wait until both hops (`caller -> gateway` and `gateway -> target`) have propagated their
/// discovery and serving queryables across Zenoh's routing tables.
async fn await_two_hop_routes_ready(caller: &Node, gateway: &Node, target: &Node) {
    let target_aid = target.identity.node_aid();
    let gateway_aid = gateway.identity.node_aid();
    let target_node_key = String::from(node_key(target_aid).unwrap());
    let target_actor_key = String::from(actor_key(target_aid, PROTOCOL).unwrap());
    let gw_discover_key = String::from(gateway_discover_key(gateway_aid).unwrap());
    let gw_forward_key = String::from(gateway_forward_key(gateway_aid).unwrap());
    await_route_ready(gateway.session.native(), &target_node_key).await;
    await_route_ready(gateway.session.native(), &target_actor_key).await;
    await_route_ready(caller.session.native(), &gw_discover_key).await;
    await_route_ready(caller.session.native(), &gw_forward_key).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn denial_replay_from_seq_zero_onto_seq_one_is_uncertain_unverified() {
    timeout(BOUND, async {
        // AUTH-07: replaying target-signed Denial from seq=0 onto seq=1 returns Uncertain(Unverified).
        let meshes = Meshes::linked(|double| double, |double| double).await;
        let route = String::from(actor_key(meshes.host.identity.node_aid(), PROTOCOL).unwrap());
        let queryable = meshes
            .host
            .session
            .native()
            .declare_queryable(route.clone())
            .await
            .unwrap();
        await_route_ready(meshes.caller.session.native(), &route).await;
        let host = Arc::clone(&meshes.host);
        let server = tokio::spawn(async move {
            let first = queryable.recv_async().await.unwrap();
            let first_binding = request_binding(&first.payload().unwrap().to_bytes()).unwrap();
            let Sealed { protected, proof } = host
                .seal(
                    AuthorizationDenial::Forbidden.protected_bytes().to_vec(),
                    ProofSubject::Denial(&first_binding),
                )
                .await
                .unwrap();
            first
                .reply(first.key_expr().clone(), protected.clone())
                .attachment(proof.to_vec())
                .await
                .unwrap();

            let second = queryable.recv_async().await.unwrap();
            second
                .reply(second.key_expr().clone(), protected)
                .attachment(proof.into_vec())
                .await
                .unwrap();
        });
        let caller = meshes.counter();
        let first_outcome = caller.call::<_, u64>("increment", (1_u64,)).await;
        assert!(
            matches!(
                first_outcome,
                Err(RemoteCallError::Denied(AuthorizationDenial::Forbidden))
            ),
            "{first_outcome:?}"
        );
        let replayed_denial = caller.call::<_, u64>("increment", (1_u64,)).await;
        assert!(
            matches!(
                replayed_denial,
                Err(RemoteCallError::Uncertain(RemoteUncertainty::Unverified(_)))
            ),
            "{replayed_denial:?}"
        );
        server.await.unwrap();
        meshes.close().await;
    })
    .await
    .unwrap();
}

/// Keep a target queryable serving every Hop 2 query until `stop` fires, sending a
/// forged reply followed by a genuine target-signed reply on each query and counting hits.
async fn spawn_eclipse_target(
    target: &Node,
    hop2_hits: Arc<Mutex<u64>>,
    mut stop: oneshot::Receiver<()>,
) -> JoinHandle<()> {
    let target_route = actor_key(target.identity.node_aid(), PROTOCOL).unwrap();
    let target_q = target
        .session
        .native()
        .declare_queryable(String::from(target_route))
        .await
        .unwrap();
    let target_clone = Arc::clone(target);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop => break,
                received = target_q.recv_async() => {
                    let Ok(query) = received else { break };
                    {
                        let mut hits = hop2_hits.lock().unwrap();
                        *hits = hits.checked_add(1).unwrap();
                    }
                    let binding = request_binding(&query.payload().unwrap().to_bytes()).unwrap();
                    let reply_bytes = envelope::encode_reply(&binding, &Value::from(77_u64)).unwrap();
                    drop(
                        query
                            .reply(query.key_expr().clone(), reply_bytes.clone())
                            .attachment(b"rogue-forged-proof".to_vec())
                            .await,
                    );
                    let genuine = target_clone
                        .seal(reply_bytes, ProofSubject::Reply(&binding))
                        .await
                        .unwrap();
                    drop(
                        query
                            .reply(query.key_expr().clone(), genuine.protected)
                            .attachment(genuine.proof.into_vec())
                            .await,
                    );
                }
            }
        }
    })
}

async fn send_raw_forward(
    caller_node: &Node,
    protected: Vec<u8>,
    proof: Vec<u8>,
) -> Result<(), ()> {
    let gw_fwd_key = gateway_forward_key(&GATEWAY.parse().unwrap()).unwrap();
    let replies = caller_node
        .session
        .native()
        .get(String::from(gw_fwd_key))
        .payload(protected)
        .attachment(proof)
        .target(zenoh::query::QueryTarget::BestMatching)
        .timeout(Duration::from_millis(200))
        .await
        .unwrap();
    if replies.recv_async().await.is_ok() {
        Ok(())
    } else {
        Err(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hop2_rogue_reply_does_not_eclipse_target_and_gateway_drops_replay_burst() {
    timeout(BOUND, async {
        let target = open(NODE, listening(), |d| d).await;
        let target_addr = bound_locator(&target).await;
        let hop2_hits = Arc::new(Mutex::new(0_u64));
        let (stop_tx, stop_rx) = oneshot::channel();
        // Declare target queryable BEFORE opening gateway so Hop 2 route is active immediately.
        let target_task = spawn_eclipse_target(&target, Arc::clone(&hop2_hits), stop_rx).await;
        let _target_signed = publish_counter_discovery(&target, ForwardingSupport::Disabled).await;
        let gateway = open(
            GATEWAY,
            Network::peer(
                Some(ConnectionEndpoints::new(vec!["localhost:0".to_owned()])),
                Some(ConnectionEndpoints::new(vec![target_addr])),
            ),
            |d| d,
        )
        .await;
        let gw_addr = bound_locator(&gateway).await;
        let _gw_signed = publish_counter_discovery(&gateway, ForwardingSupport::Enabled).await;
        let gw_exposures = gateway
            .expose_gateway(ForwardingConfig::standard())
            .await
            .unwrap();
        let caller_node = open(CALLER, connecting_to(gw_addr), |d| d).await;
        await_two_hop_routes_ready(&caller_node, &gateway, &target).await;

        let fwd_caller = RemoteCaller::new(pooled(&caller_node), NODE.parse().unwrap(), PROTOCOL)
            .via(GATEWAY.parse().unwrap());
        let first = fwd_caller.call::<_, u64>("value", ()).await;
        assert_eq!(first.unwrap(), 77);
        assert_eq!(*hop2_hits.lock().unwrap(), 1);

        // Replay exact seq=0 forwarded request 3 times while target_q is STILL LIVE:
        // GatewayReplayGuard drops every duplicate before touching Target (hop2_hits stays 1).
        let mut seq_zero = Meshes {
            host: Arc::clone(&target),
            caller: Arc::clone(&caller_node),
        }
        .binding_for(
            NODE,
            "value",
            OperationPermission::Send,
            Some(ForwardingProvenance::single_hop(
                GATEWAY.parse().unwrap(),
                gateway.runtime.clone(),
            )),
        );
        seq_zero.sequence = 0;
        let replay_protected = envelope::encode_request(&seq_zero, &()).unwrap();
        let replay_sealed = caller_node
            .seal(replay_protected, ProofSubject::Request(&seq_zero))
            .await
            .unwrap();
        for _ in 0..3 {
            let outcome = send_raw_forward(
                &caller_node,
                replay_sealed.protected.clone(),
                replay_sealed.proof.to_vec(),
            )
            .await;
            assert!(outcome.is_err(), "replayed seq=0 burst must be dropped");
        }
        assert_eq!(*hop2_hits.lock().unwrap(), 1);

        // Prove target remained reachable throughout the burst with a fresh forwarded seq=1 call.
        let second = fwd_caller.call::<_, u64>("value", ()).await;
        assert_eq!(second.unwrap(), 77);
        assert_eq!(*hop2_hits.lock().unwrap(), 2);

        stop_tx.send(()).unwrap();
        target_task.await.unwrap();
        for exposure in gw_exposures.into_iter().rev() {
            exposure.withdraw().await.unwrap();
        }
        caller_node.close().await.unwrap();
        gateway.close().await.unwrap();
        target.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gateway_forward_drops_invalid_hops_direct_envelope_and_forged_origin() {
    timeout(BOUND, async {
        let target = open(NODE, listening(), |d| d).await;
        let target_addr = bound_locator(&target).await;
        let hop2_hits = Arc::new(Mutex::new(0_u64));
        let (stop_tx, stop_rx) = oneshot::channel();
        let target_task = spawn_eclipse_target(&target, Arc::clone(&hop2_hits), stop_rx).await;
        let _target_signed = publish_counter_discovery(&target, ForwardingSupport::Disabled).await;
        let gateway = open(
            GATEWAY,
            Network::peer(
                Some(ConnectionEndpoints::new(vec!["localhost:0".to_owned()])),
                Some(ConnectionEndpoints::new(vec![target_addr])),
            ),
            |d| d,
        )
        .await;
        let gw_addr = bound_locator(&gateway).await;
        let _gw_signed = publish_counter_discovery(&gateway, ForwardingSupport::Enabled).await;
        let gw_exposures = gateway
            .expose_gateway(ForwardingConfig::standard())
            .await
            .unwrap();
        let caller_node = open(CALLER, connecting_to(gw_addr), |d| d).await;
        await_two_hop_routes_ready(&caller_node, &gateway, &target).await;
        let pair = Meshes {
            host: Arc::clone(&target),
            caller: Arc::clone(&caller_node),
        };

        // 1. Direct envelope (forwarding: None), 2. Wrong gateway AID, 3. Stale gateway runtime.
        let bad_cases = [
            None,
            Some(ForwardingProvenance::single_hop(
                OTHER_GATEWAY.parse().unwrap(),
                gateway.runtime.clone(),
            )),
            Some(ForwardingProvenance::single_hop(
                GATEWAY.parse().unwrap(),
                runtime("stale-gw-runtime"),
            )),
        ];
        for bad_forwarding in bad_cases {
            let binding =
                pair.binding_for(NODE, "value", OperationPermission::Send, bad_forwarding);
            let sealed = pair.sealed(&binding).await;
            let dropped =
                send_raw_forward(&caller_node, sealed.protected, sealed.proof.into_vec()).await;
            assert!(dropped.is_err(), "invalid hop must be dropped by gateway");
        }

        // 4. Valid gateway hop but forged origin_proof -> dropped before touching Target.
        let valid_binding = pair.binding_for(
            NODE,
            "value",
            OperationPermission::Send,
            Some(ForwardingProvenance::single_hop(
                GATEWAY.parse().unwrap(),
                gateway.runtime.clone(),
            )),
        );
        let valid_protected = envelope::encode_request(&valid_binding, &()).unwrap();
        let forged_dropped = send_raw_forward(
            &caller_node,
            valid_protected,
            b"forged-origin-proof".to_vec(),
        )
        .await;
        assert!(
            forged_dropped.is_err(),
            "forged origin proof must be dropped"
        );
        assert_eq!(*hop2_hits.lock().unwrap(), 0);

        // Positive control: genuine forwarded call reaches Target (proving gateway + target are live).
        let fwd_caller = RemoteCaller::new(pooled(&caller_node), NODE.parse().unwrap(), PROTOCOL)
            .via(GATEWAY.parse().unwrap());
        let ok = fwd_caller.call::<_, u64>("value", ()).await;
        assert_eq!(ok.unwrap(), 77);
        assert_eq!(*hop2_hits.lock().unwrap(), 1);

        stop_tx.send(()).unwrap();
        target_task.await.unwrap();
        for exposure in gw_exposures.into_iter().rev() {
            exposure.withdraw().await.unwrap();
        }
        caller_node.close().await.unwrap();
        gateway.close().await.unwrap();
        target.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compromised_gateway_swapping_denial_for_fake_ok_is_uncertain_unverified() {
    timeout(BOUND, async {
        let rogue_gateway = open(GATEWAY, listening(), |d| d).await;
        let gw_addr = bound_locator(&rogue_gateway).await;

        let discover_key = String::from(gateway_discover_key(&GATEWAY.parse().unwrap()).unwrap());
        let forward_key = String::from(gateway_forward_key(&GATEWAY.parse().unwrap()).unwrap());
        let discover_q = rogue_gateway
            .session
            .native()
            .declare_queryable(discover_key.clone())
            .await
            .unwrap();
        let forward_q = rogue_gateway
            .session
            .native()
            .declare_queryable(forward_key.clone())
            .await
            .unwrap();
        let caller_node = open(CALLER, connecting_to(gw_addr), |d| d).await;
        await_route_ready(caller_node.session.native(), &discover_key).await;
        await_route_ready(caller_node.session.native(), &forward_key).await;

        let gw_clone = Arc::clone(&rogue_gateway);
        let gw_task = tokio::spawn(async move {
            let disc = discover_q.recv_async().await.unwrap();
            let gw_signed = sign_advertisement_for(
                &GATEWAY.parse().unwrap(),
                &gw_clone.runtime,
                ForwardingSupport::Enabled,
                AdvertisementVersion {
                    epoch: DiscoveryEpoch::Volatile,
                    sequence: 0,
                },
            )
            .await;
            let tgt_signed = sign_advertisement_for(
                &NODE.parse().unwrap(),
                &runtime("target-rt"),
                ForwardingSupport::Disabled,
                AdvertisementVersion {
                    epoch: DiscoveryEpoch::Volatile,
                    sequence: 0,
                },
            )
            .await;
            let encoded = encode_gateway_discovery_bundle(&gw_signed, &tgt_signed).unwrap();
            disc.reply(disc.key_expr().clone(), encoded).await.unwrap();

            // Receive caller's forwarded request and answer with a forged Ok(999) signed with
            // the gateway's own proof (or wrong signer) instead of Target's authentic Denial.
            let fwd = forward_q.recv_async().await.unwrap();
            let binding = request_binding(&fwd.payload().unwrap().to_bytes()).unwrap();
            let fake_reply = envelope::encode_reply(&binding, &Value::from(999_u64)).unwrap();
            let wrong_purpose_proof = gw_clone
                .identity
                .protect(ProtectionInput {
                    protected: &fake_reply,
                    subject: ProofSubject::Forward(&binding),
                })
                .await
                .unwrap();
            fwd.reply(fwd.key_expr().clone(), fake_reply)
                .attachment(wrong_purpose_proof.into_vec())
                .await
                .unwrap();
        });

        let outcome = RemoteCaller::new(pooled(&caller_node), NODE.parse().unwrap(), PROTOCOL)
            .via(GATEWAY.parse().unwrap())
            .call::<_, u64>("value", ())
            .await;
        assert!(
            matches!(
                outcome,
                Err(RemoteCallError::Uncertain(RemoteUncertainty::Unverified(_)))
            ),
            "compromised gateway reply swap must be rejected as Uncertain(Unverified): {outcome:?}"
        );
        gw_task.await.unwrap();
        caller_node.close().await.unwrap();
        rogue_gateway.close().await.unwrap();
    })
    .await
    .unwrap();
}

enum DiscoveryReply {
    Error(&'static str),
    Payload {
        payload: Vec<u8>,
        proof: Option<Vec<u8>>,
    },
    Signed(SignedDiscovery),
}

async fn probe_discovery_replies(
    limits: json::Limits,
    script: Vec<DiscoveryReply>,
) -> Result<RuntimeSessionId, RemoteCallError> {
    let meshes = Meshes::routed(|double| double.limits(limits)).await;
    let other_aid: NodeAid = OTHER.parse().unwrap();
    let route = String::from(node_key(&other_aid).unwrap());
    let queryable = meshes
        .host
        .session
        .native()
        .declare_queryable(route.clone())
        .await
        .unwrap();
    await_route_ready(meshes.caller.session.native(), &route).await;

    let responder = tokio::spawn(async move {
        let query = queryable.recv_async().await.unwrap();
        for reply in script {
            match reply {
                DiscoveryReply::Error(message) => {
                    query.reply_err(message).await.unwrap();
                }
                DiscoveryReply::Payload { payload, proof } => {
                    let builder = query.reply(query.key_expr().clone(), payload);
                    if let Some(attachment) = proof {
                        builder.attachment(attachment).await.unwrap();
                    } else {
                        builder.await.unwrap();
                    }
                }
                DiscoveryReply::Signed(signed) => {
                    query
                        .reply(query.key_expr().clone(), signed.protected.as_ref())
                        .attachment(signed.proof.as_ref())
                        .await
                        .unwrap();
                }
            }
        }
    });

    let caller = RemoteCaller::new(pooled(&meshes.caller), other_aid, PROTOCOL)
        .with_timeout(Duration::from_millis(750));
    let outcome = steps(&meshes.caller, &caller)
        .resolve_route(LocalDelivery::Preferred)
        .await
        .map(|resolved| resolved.host_runtime);
    responder.await.unwrap();
    meshes.close().await;
    outcome
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalidate_route_marks_only_matching_cached_runtime_stale() {
    let meshes = Meshes::open(|identity| identity).await;
    let target_aid: NodeAid = NODE.parse().unwrap();
    let gateway_aid: NodeAid = GATEWAY.parse().unwrap();
    let (rt_v1, rt_v2) = (runtime("rt-v1"), runtime("rt-v2"));
    let (gw_v1, gw_v2) = (runtime("gw-v1"), runtime("gw-v2"));
    let proto = protocol();
    let req = CompatibilityRequirement {
        deployment: meshes.caller.identity.deployment(),
        tenant: meshes.caller.identity.tenant(),
        wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
        protocol: &proto,
        schema_version: NonZeroU64::MIN,
    };

    seed_direct_route(
        &meshes.caller,
        &target_aid,
        &rt_v2,
        ForwardingSupport::Disabled,
        AdvertisementVersion {
            epoch: DiscoveryEpoch::Volatile,
            sequence: 0,
        },
    );
    meshes.caller.invalidate_route(&target_aid, &rt_v1, None);
    {
        let cache = meshes.caller.route_cache.lock().unwrap();
        assert!(matches!(
            cache.resolve(&target_aid, &req, meshes.caller.route_time()),
            RouteResolution::Ready { advertisement, .. } if advertisement.runtime() == &rt_v2
        ));
    }

    meshes.caller.invalidate_route(&target_aid, &rt_v2, None);
    {
        let cache = meshes.caller.route_cache.lock().unwrap();
        assert!(matches!(
            cache.resolve(&target_aid, &req, meshes.caller.route_time()),
            RouteResolution::StaleRoute { node, .. } if node == &target_aid
        ));
    }

    // Re-activate target and seed gateway; forwarded invalidation marks both matching slots stale.
    seed_direct_route(
        &meshes.caller,
        &target_aid,
        &rt_v2,
        ForwardingSupport::Disabled,
        AdvertisementVersion {
            epoch: DiscoveryEpoch::Volatile,
            sequence: 0,
        },
    );
    seed_direct_route(
        &meshes.caller,
        &gateway_aid,
        &gw_v2,
        ForwardingSupport::Enabled,
        AdvertisementVersion {
            epoch: DiscoveryEpoch::Volatile,
            sequence: 0,
        },
    );
    let prov_gw_v1 = ForwardingProvenance::single_hop(gateway_aid.clone(), gw_v1);
    let prov_gw_v2 = ForwardingProvenance::single_hop(gateway_aid.clone(), gw_v2);
    meshes
        .caller
        .invalidate_route(&target_aid, &rt_v1, Some(&prov_gw_v1));
    {
        let cache = meshes.caller.route_cache.lock().unwrap();
        let now = meshes.caller.route_time();
        assert!(matches!(
            cache.resolve_direct(&target_aid, &req, now),
            RouteResolution::Ready { .. }
        ));
        assert!(matches!(
            cache.resolve_gateway(&gateway_aid, discovery::DEFAULT_RPC_WIRE_VERSION, now),
            RouteResolution::Ready { .. }
        ));
    }
    meshes
        .caller
        .invalidate_route(&target_aid, &rt_v2, Some(&prov_gw_v2));
    {
        let cache = meshes.caller.route_cache.lock().unwrap();
        let now = meshes.caller.route_time();
        assert!(matches!(
            cache.resolve_direct(&target_aid, &req, now),
            RouteResolution::StaleRoute { .. }
        ));
        assert!(matches!(
            cache.resolve_gateway(&gateway_aid, discovery::DEFAULT_RPC_WIRE_VERSION, now),
            RouteResolution::StaleRoute { .. }
        ));
    }
    meshes.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_host_runtime_discovery_preserves_fresher_fenced_epoch() {
    timeout(BOUND, async {
        let meshes = Meshes::routed(|double| double).await;
        let other_aid: NodeAid = OTHER.parse().unwrap();
        let route = String::from(node_key(&other_aid).unwrap());
        let queryable = meshes
            .host
            .session
            .native()
            .declare_queryable(route.clone())
            .await
            .unwrap();
        await_route_ready(meshes.caller.session.native(), &route).await;

        let slow_signed = sign_advertisement_for(
            &other_aid,
            &runtime("rt-slow"),
            ForwardingSupport::Disabled,
            AdvertisementVersion {
                epoch: DiscoveryEpoch::Fenced(NonZeroU64::new(1).unwrap()),
                sequence: 0,
            },
        )
        .await;
        let (entered_tx, entered_rx) = oneshot::channel();
        let release = Arc::new(Notify::new());
        let responder_release = Arc::clone(&release);
        let responder = tokio::spawn(async move {
            let query = queryable.recv_async().await.unwrap();
            entered_tx.send(()).unwrap();
            responder_release.notified().await;
            query
                .reply(query.key_expr().clone(), slow_signed.protected.as_ref())
                .attachment(slow_signed.proof.as_ref())
                .await
                .unwrap();
        });

        let caller = RemoteCaller::new(pooled(&meshes.caller), other_aid.clone(), PROTOCOL);
        let caller_mesh = Arc::clone(&meshes.caller);
        let slow_discovery = tokio::spawn(async move {
            steps(&caller_mesh, &caller)
                .resolve_route(LocalDelivery::Preferred)
                .await
        });

        entered_rx.await.unwrap();
        let winner = runtime("rt-winner");
        seed_direct_route(
            &meshes.caller,
            &other_aid,
            &winner,
            ForwardingSupport::Disabled,
            AdvertisementVersion {
                epoch: DiscoveryEpoch::Fenced(NonZeroU64::new(2).unwrap()),
                sequence: 0,
            },
        );
        release.notify_one();

        let selected = slow_discovery.await.unwrap().unwrap();
        assert_eq!(selected.host_runtime, winner);

        responder.await.unwrap();
        meshes.close().await;
    })
    .await
    .unwrap();
}

/// What a gateway answers when it still knows itself and `target` at their first epoch.
async fn slow_gateway_bundle(gateway: &NodeAid, target: &NodeAid) -> Vec<u8> {
    let first = AdvertisementVersion {
        epoch: DiscoveryEpoch::Fenced(NonZeroU64::MIN),
        sequence: 0,
    };
    let gateway = sign_advertisement_for(
        gateway,
        &runtime("gw-slow"),
        ForwardingSupport::Enabled,
        first,
    )
    .await;
    let target = sign_advertisement_for(
        target,
        &runtime("rt-slow"),
        ForwardingSupport::Disabled,
        first,
    )
    .await;
    encode_gateway_discovery_bundle(&gateway, &target).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_forwarded_runtime_discovery_preserves_fresher_fenced_epoch() {
    timeout(BOUND, async {
        let gateway = open(GATEWAY, listening(), |double| double).await;
        let gw_addr = bound_locator(&gateway).await;
        let gateway_aid: NodeAid = GATEWAY.parse().unwrap();
        let target_aid: NodeAid = NODE.parse().unwrap();
        let discover_key = String::from(gateway_discover_key(&gateway_aid).unwrap());
        let queryable = gateway
            .session
            .native()
            .declare_queryable(discover_key.clone())
            .await
            .unwrap();
        let caller_node = open(CALLER, connecting_to(gw_addr), |double| double).await;
        await_route_ready(caller_node.session.native(), &discover_key).await;

        let encoded_slow = slow_gateway_bundle(&gateway_aid, &target_aid).await;

        let (entered_tx, entered_rx) = oneshot::channel();
        let release = Arc::new(Notify::new());
        let responder_release = Arc::clone(&release);
        let responder = tokio::spawn(async move {
            let query = queryable.recv_async().await.unwrap();
            entered_tx.send(()).unwrap();
            responder_release.notified().await;
            query
                .reply(query.key_expr().clone(), encoded_slow)
                .await
                .unwrap();
        });

        let forwarded = RemoteCaller::new(pooled(&caller_node), target_aid.clone(), PROTOCOL)
            .via(gateway_aid.clone());
        let caller_mesh = Arc::clone(&caller_node);
        let slow_discovery = tokio::spawn(async move {
            steps(&caller_mesh, &forwarded)
                .resolve_route(LocalDelivery::Preferred)
                .await
        });

        entered_rx.await.unwrap();
        let gw_winner = runtime("gw-winner");
        let rt_winner = runtime("rt-winner");
        seed_direct_route(
            &caller_node,
            &gateway_aid,
            &gw_winner,
            ForwardingSupport::Enabled,
            AdvertisementVersion {
                epoch: DiscoveryEpoch::Fenced(NonZeroU64::new(2).unwrap()),
                sequence: 0,
            },
        );
        seed_direct_route(
            &caller_node,
            &target_aid,
            &rt_winner,
            ForwardingSupport::Disabled,
            AdvertisementVersion {
                epoch: DiscoveryEpoch::Fenced(NonZeroU64::new(2).unwrap()),
                sequence: 0,
            },
        );
        release.notify_one();

        let slow_outcome = slow_discovery.await.unwrap();
        assert!(
            matches!(
                slow_outcome,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
            ),
            "stale Fenced(1) gateway bundle must not bypass RouteCache: {slow_outcome:?}"
        );
        let cached = steps(
            &caller_node,
            &RemoteCaller::new(pooled(&caller_node), target_aid, PROTOCOL).via(gateway_aid),
        )
        .resolve_route(LocalDelivery::Preferred)
        .await
        .unwrap();
        assert_eq!(cached.host_runtime, rt_winner);
        assert_eq!(cached.forwarding.unwrap().last_hop().runtime, gw_winner);

        responder.await.unwrap();
        caller_node.close().await.unwrap();
        gateway.close().await.unwrap();
    })
    .await
    .unwrap();
}

/// A caller cannot claim another runtime of its own node than the one its link proved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_directly_linked_caller_must_call_as_the_runtime_its_link_proved() {
    let meshes = Meshes::linked(|double| double, |double| double).await;
    let proven = meshes.binding(NODE, "increment");
    let claimed = RequestBinding {
        caller: CallerSession {
            runtime: runtime("another-runtime"),
            ..proven.caller.clone()
        },
        ..proven.clone()
    };
    let refused = meshes.admitted(&meshes.sealed(&claimed).await).await;
    assert!(
        matches!(refused, Err(InboundRefusal::LinkRuntime)),
        "{refused:?}"
    );
    let admitted = meshes.admitted(&meshes.sealed(&proven).await).await;
    assert!(
        matches!(admitted, Ok(Admission::Call { .. })),
        "{admitted:?}"
    );
    meshes.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_live_meshes_sharing_one_node_aid_isolate_requests_by_runtime() {
    let host_a = open(NODE, listening(), |double| double).await;
    let host_b = open(NODE, listening(), |double| double).await;
    let caller = open(CALLER, listening(), |double| double).await;
    assert_ne!(host_a.runtime, host_b.runtime);

    let binding_for_a = steps(
        &caller,
        &RemoteCaller::new(pooled(&caller), NODE.parse().unwrap(), PROTOCOL),
    )
    .binding(
        "increment",
        OperationPermission::Send,
        ActorHost {
            node: NODE.parse().unwrap(),
            runtime: host_a.runtime.clone(),
            generation: 0,
        },
        None,
    )
    .unwrap();
    let protected = envelope::encode_request(&binding_for_a, &(3_u64,)).unwrap();
    let sealed = caller
        .seal(protected, ProofSubject::Request(&binding_for_a))
        .await
        .unwrap();

    let rejected_by_b = host_b
        .admit(
            &sealed.protected,
            &sealed.proof,
            &protocol(),
            counter_permission,
        )
        .await;
    assert!(
        matches!(rejected_by_b, Err(InboundRefusal::Misrouted)),
        "host_b must reject request bound to host_a's runtime: {rejected_by_b:?}"
    );

    let admitted_by_a = host_a
        .admit(
            &sealed.protected,
            &sealed.proof,
            &protocol(),
            counter_permission,
        )
        .await;
    assert!(
        matches!(admitted_by_a, Ok(Admission::Call { .. })),
        "host_a must admit its own bound request: {admitted_by_a:?}"
    );

    caller.close().await.unwrap();
    host_b.close().await.unwrap();
    host_a.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_runtime_discovery_survives_bad_replies_and_enforces_wire_limits() {
    timeout(BOUND, async {
        let other_aid: NodeAid = OTHER.parse().unwrap();
        let honest = sign_advertisement_for(
            &other_aid,
            &runtime("rt-honest"),
            ForwardingSupport::Disabled,
            AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 0,
            },
        )
        .await;

        // 1. Multi-reply eclipse defense: error + non-UTF-8 + empty + unsigned + valid signed -> succeeds.
        let recovered = probe_discovery_replies(
            DEFAULT_MESH_WIRE_LIMITS,
            vec![
                DiscoveryReply::Error("transient-error"),
                DiscoveryReply::Payload {
                    payload: vec![0xff, 0xfe],
                    proof: Some(b"bad-proof".to_vec()),
                },
                DiscoveryReply::Payload {
                    payload: Vec::new(),
                    proof: Some(b"empty".to_vec()),
                },
                DiscoveryReply::Payload {
                    payload: honest.protected.to_vec(),
                    proof: None,
                },
                DiscoveryReply::Signed(honest.clone()),
            ],
        )
        .await;
        assert_eq!(recovered.unwrap(), runtime("rt-honest"));

        // 2. Under DISC-07 (Joel Decision #1), all unauthenticated/malformed discovery replies
        //    fail verification and map uniformly to Refused(Unreachable) regardless of arrival order.
        for script in [
            vec![DiscoveryReply::Payload {
                payload: vec![0xff, 0xfe],
                proof: Some(b"bad".to_vec()),
            }],
            vec![
                DiscoveryReply::Error("transient-error"),
                DiscoveryReply::Payload {
                    payload: vec![0xff, 0xfe],
                    proof: Some(b"bad".to_vec()),
                },
                DiscoveryReply::Payload {
                    payload: Vec::new(),
                    proof: Some(b"empty".to_vec()),
                },
            ],
            vec![
                DiscoveryReply::Payload {
                    payload: Vec::new(),
                    proof: Some(b"empty".to_vec()),
                },
                DiscoveryReply::Payload {
                    payload: vec![0xff, 0xfe],
                    proof: Some(b"bad".to_vec()),
                },
                DiscoveryReply::Error("transient-error"),
            ],
        ] {
            let refused = probe_discovery_replies(DEFAULT_MESH_WIRE_LIMITS, script).await;
            assert!(
                matches!(
                    refused,
                    Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
                ),
                "unauthenticated/malformed discovery replies must map to Refused(Unreachable): {refused:?}"
            );
        }

        assert_discovery_wire_limit_boundaries(honest).await;
    })
    .await
    .unwrap();
}

async fn assert_discovery_wire_limit_boundaries(honest: SignedDiscovery) {
    let exact_payload_bytes = honest.protected.len();
    let exact_proof_bytes = honest.proof.len();
    let payload_over = probe_discovery_replies(
        limited(exact_payload_bytes - 1, exact_proof_bytes),
        vec![DiscoveryReply::Signed(honest.clone())],
    )
    .await;
    assert!(
        matches!(
            payload_over,
            Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
        ),
        "signed advertisement 1 byte over input_bytes must fail Refused(Unreachable): {payload_over:?}"
    );
    let proof_over = probe_discovery_replies(
        limited(exact_payload_bytes, exact_proof_bytes - 1),
        vec![DiscoveryReply::Signed(honest.clone())],
    )
    .await;
    assert!(
        matches!(
            proof_over,
            Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
        ),
        "signed advertisement 1 byte over proof_bytes must fail Refused(Unreachable): {proof_over:?}"
    );
    let exact = probe_discovery_replies(
        limited(exact_payload_bytes, exact_proof_bytes),
        vec![DiscoveryReply::Signed(honest)],
    )
    .await;
    assert_eq!(exact.unwrap(), runtime("rt-honest"));
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct WhiteboxLegacyArgs {
    old_amount: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct WhiteboxCurrentArgs {
    new_delta: u64,
    reason: String,
}

#[derive(Clone, Debug)]
struct SharedProtoV2 {
    state: u64,
}

#[bombay::actor(remote = "SharedProto")]
impl SharedProtoV2 {
    #[expect(
        clippy::needless_pass_by_value,
        reason = "remote actor arguments must be owned for wire deserialization"
    )]
    fn mutate(&mut self, args: WhiteboxCurrentArgs) -> u64 {
        assert!(!args.reason.is_empty(), "v2 mutation requires a reason");
        self.state = self.state.saturating_add(args.new_delta);
        self.state
    }

    const fn health(&self) -> u64 {
        self.state
    }
}

async fn seal_shared_proto_call<Args: Serialize>(
    caller: &Arc<Mesh<Double>>,
    host_runtime: RuntimeSessionId,
    method: &'static str,
    args: &Args,
) -> Sealed {
    let binding = steps(
        caller,
        &RemoteCaller::new(pooled(caller), NODE.parse().unwrap(), "SharedProto"),
    )
    .binding(
        method,
        OperationPermission::Send,
        ActorHost {
            node: NODE.parse().unwrap(),
            runtime: host_runtime,
            generation: 0,
        },
        None,
    )
    .unwrap();
    let protected = envelope::encode_request(&binding, args).unwrap();
    caller
        .seal(protected, ProofSubject::Request(&binding))
        .await
        .unwrap()
}

async fn admit_shared_proto_call(
    host: &Mesh<Double>,
    sealed: &Sealed,
    proto: &ProtocolName,
    required_permission: impl FnOnce(&str) -> Option<OperationPermission>,
) -> InboundCall {
    let Admission::Call { call, .. } = host
        .admit(&sealed.protected, &sealed.proof, proto, required_permission)
        .await
        .unwrap()
    else {
        panic!("expected admitted call for SharedProto dispatch check");
    };
    call
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_actor_dispatch_reports_exact_unknown_method_and_arguments_errors() {
    timeout(BOUND, async {
        let mut app = App::begin().open().await.unwrap();
        let actor = app.actor(SharedProtoV2 { state: 42 }).await.unwrap();
        let app = app.ready().await.unwrap();
        let host = open(NODE, listening(), |double| double).await;
        let caller = open(CALLER, listening(), |double| double).await;
        let proto = ProtocolName::try_from(Box::from("SharedProto")).unwrap();

        // 1. Unknown method: operation_permission rejects at Mesh::admit as Misrouted, and a
        //    genuine Mesh::admit-minted InboundCall for the unknown method yields DispatchError::UnknownMethod.
        assert_eq!(SharedProtoV2::operation_permission("removed_in_v2"), None);
        let unknown_sealed =
            seal_shared_proto_call(&caller, host.runtime.clone(), "removed_in_v2", &()).await;
        let misrouted = host
            .admit(
                &unknown_sealed.protected,
                &unknown_sealed.proof,
                &proto,
                SharedProtoV2::operation_permission,
            )
            .await;
        assert!(matches!(misrouted, Err(InboundRefusal::Misrouted)));
        let unknown_call = admit_shared_proto_call(&host, &unknown_sealed, &proto, |_method| {
            Some(OperationPermission::Send)
        })
        .await;
        let unknown_err = <SharedProtoV2 as RemoteActor>::dispatch(&actor, unknown_call).await;
        assert!(
            matches!(unknown_err, Err(DispatchError::UnknownMethod(ref name)) if name.as_ref() == "removed_in_v2"),
            "expected DispatchError::UnknownMethod(\"removed_in_v2\"), got {unknown_err:?}"
        );

        // 2. Mismatched arguments: Mesh::admit accepts the valid method, and RemoteActor::dispatch
        //    rejects with DispatchError::Arguments while leaving actor state untouched.
        let bad_args_sealed = seal_shared_proto_call(
            &caller,
            host.runtime.clone(),
            "mutate",
            &(WhiteboxLegacyArgs { old_amount: 9 },),
        )
        .await;
        let bad_args_call = admit_shared_proto_call(
            &host,
            &bad_args_sealed,
            &proto,
            SharedProtoV2::operation_permission,
        )
        .await;
        let args_err = <SharedProtoV2 as RemoteActor>::dispatch(&actor, bad_args_call).await;
        assert!(
            matches!(args_err, Err(DispatchError::Arguments(_))),
            "expected DispatchError::Arguments, got {args_err:?}"
        );
        let health_after_bad = actor.health().await.unwrap();
        assert_eq!(health_after_bad, 42);

        // 3. Control: valid v2 arguments dispatch cleanly and update state.
        let valid_sealed = seal_shared_proto_call(
            &caller,
            host.runtime.clone(),
            "mutate",
            &(WhiteboxCurrentArgs {
                new_delta: 5,
                reason: "valid-v2".to_owned(),
            },),
        )
        .await;
        let valid_call = admit_shared_proto_call(
            &host,
            &valid_sealed,
            &proto,
            SharedProtoV2::operation_permission,
        )
        .await;
        let output = <SharedProtoV2 as RemoteActor>::dispatch(&actor, valid_call)
            .await
            .unwrap();
        assert!(matches!(
            output.encoded_ref(),
            crate::remote_adapter::mesh::EncodedOutput::Json(value)
                if value == &serde_json::json!(47)
        ));
        let health_after_valid = actor.health().await.unwrap();
        assert_eq!(health_after_valid, 47);

        caller.close().await.unwrap();
        host.close().await.unwrap();
        app.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_caller_refuses_topic_permissions_before_route_resolution_or_sequence() {
    timeout(BOUND, async {
        let meshes = Meshes::open(|id| id).await;
        let caller_handle = RemoteCaller::new(
            pooled(&meshes.caller),
            meshes.host.identity.node_aid().clone(),
            PROTOCOL,
        )
        .with_timeout(Duration::from_secs(10));

        for permission in [OperationPermission::Publish, OperationPermission::Subscribe] {
            let refused = timeout(
                Duration::from_secs(1),
                caller_handle.call_with_permission::<_, Value>("topic_op", permission, Value::Null),
            )
            .await
            .expect("topic permission refusal must return immediately before route resolution");
            assert!(
                matches!(
                    refused,
                    Err(RemoteCallError::Refused(RemoteRefusal::Envelope(
                        EnvelopeError::UnsupportedPermission
                    )))
                ),
                "expected UnsupportedPermission for {permission:?}, got {refused:?}"
            );
        }

        // Neither call allocated a request sequence on the caller mesh.
        assert!(
            meshes.caller.sequences.lock().unwrap().is_empty(),
            "refused topic permissions must not allocate request sequences"
        );

        meshes.caller.close().await.unwrap();
        meshes.host.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[path = "discovery.rs"]
mod discovery_tests;
mod net1;
mod placement;
mod query;
mod query_fan_out;
