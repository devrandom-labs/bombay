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
use core::num::NonZeroUsize;
use core::time::Duration;
use std::sync::{Arc, Mutex};

use network_support::certificates::{Holder, deployment_roots, endpoints};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;

use super::super::forwarding::{
    DEFAULT_DISCOVERY_TIMEOUT, ForwardedKey, ForwardingConfig, ForwardingConfigError,
    GatewayReplayGuard, ReplayAdmission, gateway_discover_key, gateway_forward_key,
};
use super::super::key_cases::refused_keys;
use super::{
    Admission, CallOutput, CallRoute, InboundCall, InboundRefusal, Mesh, MeshIdentity,
    REPLAY_SESSIONS, RemoteCallError, RemoteCaller, RemoteRefusal, RemoteUncertainty, Responder,
    Sealed, actor_key, json, node_key,
};
use crate::application::{App, DispatchError, RemoteActor};
use crate::domain::auth::ReplayRefusal;
use crate::ports::identity::{
    ActorName, AuthorizationDenial, CallerSession, DeploymentId, DeploymentMode, EvidenceClaims,
    ForwardingProvenance, ForwardingRefusal, IdentityAssurance, NodeAid, OperationPermission,
    PrincipalAid, ProofBinding, ProofEvidence, ProofPurpose, ProtectionInput, ProtocolName,
    RequestBinding, RuntimeSessionId, TenantId, VerificationFailure, VerificationInput,
};
use crate::remote::{DEFAULT_CALL_TIMEOUT, DEFAULT_MESH_WIRE_LIMITS, Network, request_binding};
use crate::remote_adapter::envelope::{
    self, DiscoveredForwardRoute, EnvelopeError, ForwardedProofs,
};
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

    fn grant_issuer(&self, target: &NodeAid) -> PrincipalAid {
        self.grant_issuer_override
            .clone()
            .unwrap_or_else(|| self.inner.grant_issuer(target))
    }

    fn authority_revision(&self, _target: &NodeAid) -> u64 {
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
        let mut binding = claims.binding.clone();
        let proof = match self.conduct {
            Conduct::ClaimDenial => ProofEvidence::Denial,
            Conduct::ClaimForeignBinding => {
                binding.sequence = binding.sequence.checked_add(1).unwrap();
                ProofEvidence::Reply
            }
            Conduct::Honest | Conduct::RefuseProtection => return Ok(claims),
        };
        Ok(Arc::new(EvidenceClaims {
            binding,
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
}

fn listening() -> Network {
    Network::peer(
        Some(endpoints(
            &Holder::Recipient,
            vec!["localhost:0".to_owned()],
        )),
        None,
        deployment_roots(),
    )
}

async fn bound_locator(node: &Node) -> String {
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

fn connecting_to(address: String) -> Network {
    Network::peer(
        None,
        Some(endpoints(&Holder::Caller, vec![address])),
        deployment_roots(),
    )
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
        RemoteCaller::new(
            Arc::clone(&self.caller),
            target.parse::<NodeAid>().unwrap(),
            PROTOCOL,
        )
        .binding(method, permission, self.host.runtime.clone(), forwarding)
        .unwrap()
    }

    async fn sealed(&self, binding: &RequestBinding) -> Sealed {
        let protected = envelope::encode_request(binding, &(3_u64,)).unwrap();
        self.caller
            .seal(protected, ProofPurpose::Request, binding)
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

    /// A reference to the host's `Counter` that already knows its runtime.
    fn counter(&self) -> RemoteCaller<Double> {
        let caller = RemoteCaller::new(Arc::clone(&self.caller), NODE.parse().unwrap(), PROTOCOL);
        let CallRoute::Direct { ref host_runtime } = caller.route else {
            panic!("direct route expected");
        };
        *host_runtime.lock().unwrap() = Some(self.host.runtime.clone());
        caller
    }

    async fn close(&self) {
        self.caller.close().await.unwrap();
        self.host.close().await.unwrap();
    }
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
    let Ok(Admission::Call { binding, call }) = admitted else {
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
        .seal(protected, ProofPurpose::Reply, &binding)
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
    let refused = meshes.admitted(&meshes.sealed(&binding).await).await;
    assert!(
        matches!(
            refused,
            Err(InboundRefusal::Replay(ReplayRefusal::SessionCapacity))
        ),
        "{refused:?}"
    );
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
            let exposure = meshes.host.expose(PROTOCOL, counting).await.unwrap();
            let caller =
                RemoteCaller::new(Arc::clone(&meshes.caller), NODE.parse().unwrap(), PROTOCOL);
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
        .seal(protected, ProofPurpose::Reply, binding)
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
                    binding: ProofBinding {
                        purpose: ProofPurpose::Request,
                        request: binding,
                    },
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
    let route = actor_key(
        host.identity.deployment(),
        host.identity.node_aid(),
        PROTOCOL,
    )
    .unwrap();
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
) -> Result<u64, RemoteCallError<SimulatedProofError>> {
    let meshes = Meshes::linked(|double| double, caller).await;
    let answered = raw_host(&meshes.host, answering).await;
    let outcome = RemoteCaller::new(Arc::clone(&meshes.caller), NODE.parse().unwrap(), PROTOCOL)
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
        let exposure = meshes.host.expose(PROTOCOL, gated).await.unwrap();
        let caller = RemoteCaller::new(Arc::clone(&meshes.caller), NODE.parse().unwrap(), PROTOCOL);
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
    let deployment = deployment();
    let node = NODE.parse::<NodeAid>().unwrap();
    for (protocol, expected) in refused_keys() {
        let refused = actor_key(&deployment, &node, &protocol);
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

    // Atomic gateway discovery framing roundtrip + invalid runtime rejection.
    let gw_rt = runtime("gw-rt");
    let target_rt = runtime("target-rt");
    let encoded_disc = envelope::encode_gateway_discovery(&gw_rt, &target_rt).unwrap();
    let decoded_disc = envelope::decode_gateway_discovery(&encoded_disc).unwrap();
    assert_eq!(decoded_disc.gateway_runtime, gw_rt);
    assert_eq!(decoded_disc.target_runtime, target_rt);
    assert!(matches!(
        envelope::decode_gateway_discovery(br#"{"gateway_runtime":"","target_runtime":"ok"}"#),
        Err(EnvelopeError::Name {
            field: "gateway_runtime",
            ..
        })
    ));

    meshes.close().await;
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

    let dep = deployment();
    let gw: NodeAid = GATEWAY.parse().unwrap();
    let discover_key = String::from(gateway_discover_key(&dep, &gw).unwrap());
    let forward_key = String::from(gateway_forward_key(&dep, &gw).unwrap());
    assert!(discover_key.starts_with("bombay/v1-gw/"));
    assert!(forward_key.starts_with("bombay/v1-gw/"));
    assert_ne!(
        discover_key,
        String::from(actor_key(&dep, &gw, "discover").unwrap())
    );
    assert_ne!(
        forward_key,
        String::from(actor_key(&dep, &gw, "forward").unwrap())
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
            binding: ProofBinding {
                purpose: ProofPurpose::Forward,
                request: binding,
            },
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

    let direct = RemoteCaller::new(Arc::clone(&caller_node), NODE.parse().unwrap(), PROTOCOL);
    let CallRoute::Direct { ref host_runtime } = direct.route else {
        panic!("direct route expected");
    };
    *host_runtime.lock().unwrap() = Some(runtime("stale-direct-rt"));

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

    // Switching to .via() allocates a fresh atomic route cache instead of inheriting direct's cache.
    let forwarded_caller = direct.via(GATEWAY.parse().unwrap());
    let CallRoute::Forwarded { ref runtimes, .. } = forwarded_caller.route else {
        panic!("forwarded route expected");
    };
    assert!(runtimes.lock().unwrap().is_none());

    let bound = forwarded_caller
        .binding(
            "value",
            OperationPermission::Send,
            runtime("target-rt"),
            None,
        )
        .unwrap();
    assert_eq!(bound.grant_issuer, root_issuer);
    assert_eq!(bound.authority_revision, 42);

    caller_node.close().await.unwrap();
}

/// Wait until `session`'s Zenoh routing table observes a matching queryable for `key`.
async fn await_route_ready(session: &zenoh::Session, key: &str) {
    let querier = session.declare_querier(key).await.unwrap();
    let matching = querier.matching_listener().await.unwrap();
    if !querier.matching_status().await.unwrap().matching() {
        while !matching.recv_async().await.unwrap().matching() {}
    }
    matching.undeclare().await.unwrap();
    querier.undeclare().await.unwrap();
}

/// Wait until both hops (`caller -> gateway` and `gateway -> target`) have propagated their
/// discovery and serving queryables across Zenoh's routing tables.
async fn await_two_hop_routes_ready(caller: &Node, gateway: &Node, target: &Node) {
    let dep = deployment();
    let target_aid = target.identity.node_aid();
    let gateway_aid = gateway.identity.node_aid();
    let target_node_key = String::from(node_key(&dep, target_aid).unwrap());
    let target_actor_key = String::from(actor_key(&dep, target_aid, PROTOCOL).unwrap());
    let gw_discover_key = String::from(gateway_discover_key(&dep, gateway_aid).unwrap());
    let gw_forward_key = String::from(gateway_forward_key(&dep, gateway_aid).unwrap());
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
        let route = String::from(
            actor_key(
                meshes.host.identity.deployment(),
                meshes.host.identity.node_aid(),
                PROTOCOL,
            )
            .unwrap(),
        );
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
                    ProofPurpose::Denial,
                    &first_binding,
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
    let target_route = actor_key(
        target.identity.deployment(),
        target.identity.node_aid(),
        PROTOCOL,
    )
    .unwrap();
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
                        .seal(reply_bytes, ProofPurpose::Reply, &binding)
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
    let gw_fwd_key = gateway_forward_key(&deployment(), &GATEWAY.parse().unwrap()).unwrap();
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
        let gateway = open(
            GATEWAY,
            Network::peer(
                Some(endpoints(&Holder::Router, vec!["localhost:0".to_owned()])),
                Some(endpoints(&Holder::Caller, vec![target_addr])),
                deployment_roots(),
            ),
            |d| d,
        )
        .await;
        let gw_addr = bound_locator(&gateway).await;
        let gw_exposures = gateway
            .expose_gateway(ForwardingConfig::standard())
            .await
            .unwrap();
        let caller_node = open(CALLER, connecting_to(gw_addr), |d| d).await;
        await_two_hop_routes_ready(&caller_node, &gateway, &target).await;

        let fwd_caller =
            RemoteCaller::new(Arc::clone(&caller_node), NODE.parse().unwrap(), PROTOCOL)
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
            .seal(replay_protected, ProofPurpose::Request, &seq_zero)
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
        let gateway = open(
            GATEWAY,
            Network::peer(
                Some(endpoints(&Holder::Router, vec!["localhost:0".to_owned()])),
                Some(endpoints(&Holder::Caller, vec![target_addr])),
                deployment_roots(),
            ),
            |d| d,
        )
        .await;
        let gw_addr = bound_locator(&gateway).await;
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
        let fwd_caller =
            RemoteCaller::new(Arc::clone(&caller_node), NODE.parse().unwrap(), PROTOCOL)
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

        let discover_key =
            String::from(gateway_discover_key(&deployment(), &GATEWAY.parse().unwrap()).unwrap());
        let forward_key =
            String::from(gateway_forward_key(&deployment(), &GATEWAY.parse().unwrap()).unwrap());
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
            let encoded =
                envelope::encode_gateway_discovery(&gw_clone.runtime, &runtime("target-rt"))
                    .unwrap();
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
                    binding: ProofBinding {
                        purpose: ProofPurpose::Forward,
                        request: &binding,
                    },
                })
                .await
                .unwrap();
            fwd.reply(fwd.key_expr().clone(), fake_reply)
                .attachment(wrong_purpose_proof.into_vec())
                .await
                .unwrap();
        });

        let outcome = RemoteCaller::new(Arc::clone(&caller_node), NODE.parse().unwrap(), PROTOCOL)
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
    Payload(Vec<u8>),
}

async fn probe_discovery_replies(
    limits: json::Limits,
    script: Vec<DiscoveryReply>,
) -> Result<RuntimeSessionId, RemoteCallError<SimulatedProofError>> {
    let meshes = Meshes::linked(|double| double, |double| double.limits(limits)).await;
    let other_aid: NodeAid = OTHER.parse().unwrap();
    let route = String::from(node_key(&deployment(), &other_aid).unwrap());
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
                DiscoveryReply::Payload(bytes) => {
                    query.reply(query.key_expr().clone(), bytes).await.unwrap();
                }
            }
        }
    });

    let caller = RemoteCaller::new(Arc::clone(&meshes.caller), other_aid, PROTOCOL);
    let CallRoute::Direct { ref host_runtime } = caller.route else {
        panic!("direct route expected");
    };
    let outcome = caller.host_runtime(host_runtime).await;
    responder.await.unwrap();
    meshes.close().await;
    outcome
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forget_route_runtimes_evicts_only_matching_cached_runtime() {
    let meshes = Meshes::open(|identity| identity).await;
    let direct = RemoteCaller::new(Arc::clone(&meshes.caller), NODE.parse().unwrap(), PROTOCOL);
    let (rt_v1, rt_v2) = (runtime("rt-v1"), runtime("rt-v2"));
    let CallRoute::Direct { ref host_runtime } = direct.route else {
        panic!("direct route expected");
    };
    *host_runtime.lock().unwrap() = Some(rt_v2.clone());

    direct.forget_route_runtimes(&rt_v1, None);
    assert_eq!(*host_runtime.lock().unwrap(), Some(rt_v2.clone()));

    direct.forget_route_runtimes(&rt_v2, None);
    assert_eq!(*host_runtime.lock().unwrap(), None);

    let gateway_aid: NodeAid = GATEWAY.parse().unwrap();
    let forwarded = RemoteCaller::new(Arc::clone(&meshes.caller), NODE.parse().unwrap(), PROTOCOL)
        .via(gateway_aid.clone());
    let (gw_v1, gw_v2) = (runtime("gw-v1"), runtime("gw-v2"));
    let cached_route = DiscoveredForwardRoute {
        gateway_runtime: gw_v2.clone(),
        target_runtime: rt_v2.clone(),
    };
    let CallRoute::Forwarded { ref runtimes, .. } = forwarded.route else {
        panic!("forwarded route expected");
    };
    *runtimes.lock().unwrap() = Some(cached_route.clone());

    let prov_gw_v1 = ForwardingProvenance::single_hop(gateway_aid.clone(), gw_v1);
    let prov_gw_v2 = ForwardingProvenance::single_hop(gateway_aid, gw_v2);
    forwarded.forget_route_runtimes(&rt_v1, Some(&prov_gw_v2));
    assert_eq!(*runtimes.lock().unwrap(), Some(cached_route.clone()));
    forwarded.forget_route_runtimes(&rt_v2, Some(&prov_gw_v1));
    assert_eq!(*runtimes.lock().unwrap(), Some(cached_route.clone()));
    forwarded.forget_route_runtimes(&rt_v2, None);
    assert_eq!(*runtimes.lock().unwrap(), Some(cached_route));

    forwarded.forget_route_runtimes(&rt_v2, Some(&prov_gw_v2));
    assert_eq!(*runtimes.lock().unwrap(), None);
    meshes.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_host_runtime_discovery_preserves_first_winner_cache() {
    timeout(BOUND, async {
        let meshes = Meshes::linked(|double| double, |double| double).await;
        let other_aid: NodeAid = OTHER.parse().unwrap();
        let route = String::from(node_key(&deployment(), &other_aid).unwrap());
        let queryable = meshes
            .host
            .session
            .native()
            .declare_queryable(route.clone())
            .await
            .unwrap();
        await_route_ready(meshes.caller.session.native(), &route).await;

        let (entered_tx, entered_rx) = oneshot::channel();
        let release = Arc::new(Notify::new());
        let responder_release = Arc::clone(&release);
        let responder = tokio::spawn(async move {
            let query = queryable.recv_async().await.unwrap();
            entered_tx.send(()).unwrap();
            responder_release.notified().await;
            query
                .reply(query.key_expr().clone(), b"rt-slow".to_vec())
                .await
                .unwrap();
        });

        let caller = RemoteCaller::new(Arc::clone(&meshes.caller), other_aid, PROTOCOL);
        let sibling = caller.clone();
        let slow_discovery = tokio::spawn(async move {
            let CallRoute::Direct { ref host_runtime } = caller.route else {
                panic!("direct route expected");
            };
            caller.host_runtime(host_runtime).await
        });

        entered_rx.await.unwrap();
        let winner = runtime("rt-winner");
        let CallRoute::Direct { ref host_runtime } = sibling.route else {
            panic!("direct route expected");
        };
        *host_runtime.lock().unwrap() = Some(winner.clone());
        release.notify_one();

        let selected = slow_discovery.await.unwrap().unwrap();
        assert_eq!(selected, winner);
        assert_eq!(*host_runtime.lock().unwrap(), Some(winner));

        responder.await.unwrap();
        meshes.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_forwarded_runtime_discovery_preserves_first_winner_cache() {
    timeout(BOUND, async {
        let gateway = open(GATEWAY, listening(), |double| double).await;
        let gw_addr = bound_locator(&gateway).await;
        let gateway_aid: NodeAid = GATEWAY.parse().unwrap();
        let discover_key = String::from(gateway_discover_key(&deployment(), &gateway_aid).unwrap());
        let queryable = gateway
            .session
            .native()
            .declare_queryable(discover_key.clone())
            .await
            .unwrap();
        let caller_node = open(CALLER, connecting_to(gw_addr), |double| double).await;
        await_route_ready(caller_node.session.native(), &discover_key).await;

        let (entered_tx, entered_rx) = oneshot::channel();
        let release = Arc::new(Notify::new());
        let responder_release = Arc::clone(&release);
        let responder = tokio::spawn(async move {
            let query = queryable.recv_async().await.unwrap();
            entered_tx.send(()).unwrap();
            responder_release.notified().await;
            let encoded =
                envelope::encode_gateway_discovery(&runtime("gw-slow"), &runtime("rt-slow"))
                    .unwrap();
            query
                .reply(query.key_expr().clone(), encoded)
                .await
                .unwrap();
        });

        let forwarded =
            RemoteCaller::new(Arc::clone(&caller_node), NODE.parse().unwrap(), PROTOCOL)
                .via(gateway_aid.clone());
        let sibling = forwarded.clone();
        let slow_discovery = tokio::spawn(async move {
            let CallRoute::Forwarded {
                ref gateway,
                ref runtimes,
            } = forwarded.route
            else {
                panic!("forwarded route expected");
            };
            forwarded.forwarded_runtimes(gateway, runtimes).await
        });

        entered_rx.await.unwrap();
        let winner = DiscoveredForwardRoute {
            gateway_runtime: runtime("gw-winner"),
            target_runtime: runtime("rt-winner"),
        };
        let CallRoute::Forwarded { ref runtimes, .. } = sibling.route else {
            panic!("forwarded route expected");
        };
        *runtimes.lock().unwrap() = Some(winner.clone());
        release.notify_one();

        let selected = slow_discovery.await.unwrap().unwrap();
        assert_eq!(selected, winner);
        assert_eq!(*runtimes.lock().unwrap(), Some(winner));

        responder.await.unwrap();
        caller_node.close().await.unwrap();
        gateway.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_live_meshes_sharing_one_node_aid_isolate_requests_by_runtime() {
    let host_a = open(NODE, listening(), |double| double).await;
    let host_b = open(NODE, listening(), |double| double).await;
    let caller = open(CALLER, listening(), |double| double).await;
    assert_ne!(host_a.runtime, host_b.runtime);

    let binding_for_a = RemoteCaller::new(Arc::clone(&caller), NODE.parse().unwrap(), PROTOCOL)
        .binding(
            "increment",
            OperationPermission::Send,
            host_a.runtime.clone(),
            None,
        )
        .unwrap();
    let protected = envelope::encode_request(&binding_for_a, &(3_u64,)).unwrap();
    let sealed = caller
        .seal(protected, ProofPurpose::Request, &binding_for_a)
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
async fn host_runtime_discovery_survives_bad_replies_and_enforces_precedence_and_wire_limits() {
    timeout(BOUND, async {
        // 1. Multi-reply eclipse defense: error + non-UTF-8 + empty name + valid runtime -> succeeds.
        let recovered = probe_discovery_replies(
            DEFAULT_MESH_WIRE_LIMITS,
            vec![
                DiscoveryReply::Error("transient-error"),
                DiscoveryReply::Payload(vec![0xff, 0xfe]),
                DiscoveryReply::Payload(Vec::new()),
                DiscoveryReply::Payload(b"rt-honest".to_vec()),
            ],
        )
        .await;
        assert_eq!(recovered.unwrap(), runtime("rt-honest"));

        // 1b. Standalone non-UTF-8 payload maps to Unreachable (not Name).
        let invalid_utf8 = probe_discovery_replies(
            DEFAULT_MESH_WIRE_LIMITS,
            vec![DiscoveryReply::Payload(vec![0xff, 0xfe])],
        )
        .await;
        assert!(
            matches!(
                invalid_utf8,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
            ),
            "non-UTF-8 discovery payload must map to Unreachable: {invalid_utf8:?}"
        );

        // 2. Deterministic Name-over-Unreachable precedence regardless of arrival order.
        for script in [
            vec![
                DiscoveryReply::Error("transient-error"),
                DiscoveryReply::Payload(vec![0xff, 0xfe]),
                DiscoveryReply::Payload(Vec::new()),
            ],
            vec![
                DiscoveryReply::Payload(Vec::new()),
                DiscoveryReply::Payload(vec![0xff, 0xfe]),
                DiscoveryReply::Error("transient-error"),
            ],
        ] {
            let refused = probe_discovery_replies(DEFAULT_MESH_WIRE_LIMITS, script).await;
            assert!(
                matches!(
                    refused,
                    Err(RemoteCallError::Refused(RemoteRefusal::Name {
                        field: "host_runtime",
                        ..
                    }))
                ),
                "invalid runtime name must take precedence over unreachable: {refused:?}"
            );
        }

        // 3. WIRE-08 sharp defect inversion: 65-byte valid-alphabet runtime exceeds 64-byte limit
        //    (<= MAX_IDENTITY_BYTES = 256) and is refused as Unreachable; exact 64 bytes succeeds.
        let oversized = probe_discovery_replies(
            limited(64, 64),
            vec![DiscoveryReply::Payload(vec![b'a'; 65])],
        )
        .await;
        assert!(
            matches!(
                oversized,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
            ),
            "65-byte discovery reply must fail 64-byte input limit: {oversized:?}"
        );

        let exact = probe_discovery_replies(
            limited(64, 64),
            vec![DiscoveryReply::Payload(vec![b'a'; 64])],
        )
        .await;
        assert_eq!(exact.unwrap(), runtime(&"a".repeat(64)));
    })
    .await
    .unwrap();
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
    let binding = RemoteCaller::new(Arc::clone(caller), NODE.parse().unwrap(), "SharedProto")
        .binding(method, OperationPermission::Send, host_runtime, None)
        .unwrap();
    let protected = envelope::encode_request(&binding, args).unwrap();
    caller
        .seal(protected, ProofPurpose::Request, &binding)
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
        let app = App::new()
            .actor(SharedProtoV2 { state: 42 })
            .start()
            .await
            .unwrap();
        let actor = app.actor::<SharedProtoV2, _>();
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
        assert_eq!(output.value, serde_json::json!(47));
        let health_after_valid = actor.health().await.unwrap();
        assert_eq!(health_after_valid, 47);

        caller.close().await.unwrap();
        host.close().await.unwrap();
        app.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

mod net1;
