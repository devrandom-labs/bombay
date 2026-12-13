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
use network_support::network::reserve_listener;
use serde_json::Value;
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;

use super::super::key_cases::refused_keys;
use super::{
    Admission, CallOutput, InboundCall, InboundRefusal, Mesh, MeshIdentity, REPLAY_SESSIONS,
    RemoteCallError, RemoteCaller, RemoteRefusal, RemoteUncertainty, Responder, Sealed, actor_key,
    json,
};
use crate::domain::auth::ReplayRefusal;
use crate::ports::identity::{
    ActorName, AuthorizationDenial, DeploymentId, DeploymentMode, EvidenceClaims,
    IdentityAssurance, NodeAid, OperationPermission, PrincipalAid, ProofBinding, ProofEvidence,
    ProofPurpose, ProtectionInput, ProtocolName, RequestBinding, RuntimeSessionId, TenantId,
    VerificationFailure, VerificationInput,
};
use crate::remote::{DEFAULT_MESH_WIRE_LIMITS, Network, request_binding};
use crate::remote_adapter::envelope;
use crate::testing::{SimulatedMeshIdentity, SimulatedProofError};

const NODE: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CALLER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const OTHER: &str = "EG5vYm9keQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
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
}

impl MeshIdentity for Double {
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

fn reserved_address() -> String {
    let reserved = reserve_listener();
    format!("localhost:{}", reserved.local_addr().unwrap().port())
}

fn listening_at(address: String) -> Network {
    Network::peer(
        Some(endpoints(&Holder::Recipient, vec![address])),
        None,
        deployment_roots(),
    )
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
    };
    Arc::new(
        Mesh::open(configure(identity), DeploymentMode::ExplicitTest)
            .await
            .unwrap(),
    )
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
            host: open(NODE, listening_at(reserved_address()), |double| Double {
                inner: configure(double.inner),
                ..double
            })
            .await,
            caller: open(CALLER, listening_at(reserved_address()), |double| double).await,
        }
    }

    /// A caller linked to a listening host, so calls travel the mesh.
    async fn linked(
        host: impl FnOnce(Double) -> Double,
        caller: impl FnOnce(Double) -> Double,
    ) -> Self {
        let address = reserved_address();
        let host = open(NODE, listening_at(address.clone()), host).await;
        let caller = open(CALLER, connecting_to(address), caller).await;
        Self { host, caller }
    }

    fn binding(&self, target: &str, method: &'static str) -> RequestBinding {
        RemoteCaller::new(
            Arc::clone(&self.caller),
            target.parse::<NodeAid>().unwrap(),
            PROTOCOL,
        )
        .binding(method, OperationPermission::Send, self.host.runtime.clone())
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
            .admit(&request.protected, &request.proof, &protocol())
            .await
    }

    /// A reference to the host's `Counter` that already knows its runtime.
    fn counter(&self) -> RemoteCaller<Double> {
        let caller = RemoteCaller::new(Arc::clone(&self.caller), NODE.parse().unwrap(), PROTOCOL);
        *caller.host_runtime.lock().unwrap() = Some(self.host.runtime.clone());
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
        .admit(&request.protected, &request.proof, &other)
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
        .admit(&request.protected, &forged, &protocol())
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
        host: open(NODE, listening_at(reserved_address()), |double| {
            double.limits(limited(request.protected.len().checked_sub(1).unwrap(), 64))
        })
        .await,
        caller: Arc::clone(&meshes.caller),
    };
    let inbound = small
        .host
        .admit(&request.protected, &request.proof, &protocol())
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
        caller: open(CALLER, listening_at(reserved_address()), |double| {
            double.limits(limited(64, 64))
        })
        .await,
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
        caller: open(CALLER, listening_at(reserved_address()), |double| {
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
