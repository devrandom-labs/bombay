//! Layer 3 live-`Mesh` whitebox tests for `ZenohJobTransport`, `Mesh::admit_job`,
//! discovery/gateway live updates, and cancel-safe shutdown lifecycle (`#868`).
#![allow(
    clippy::unwrap_used,
    reason = "whitebox tests assert exact outcomes and setup preconditions directly"
)]

use core::fmt;
use core::future::{Future, ready};
use core::num::{NonZeroU32, NonZeroU64};
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::{Arc, PoisonError};

use tokio::sync::Notify;
use tokio::time::{Instant, sleep, timeout};
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, QueryTarget};

#[path = "../network_support/mod.rs"]
#[allow(
    clippy::duplicate_mod,
    reason = "every compile root mounts the same shared TLS fixture"
)]
mod network_support;

use network_support::certificates::{Holder, deployment_roots, endpoints};
use network_support::network::reserve_localhost_addresses;

use super::super::discovery;
use super::super::envelope::{self, EnvelopeError, decode_gateway_discovery_bundle};
use super::super::forwarding::{ForwardingConfig, gateway_discover_key};
use super::super::mesh::{InboundRefusal, Mesh, MeshIdentity, MeshStartupError, RemoteUncertainty};
use super::super::network::Network;
use super::super::peer_discovery::DiscoveryPublication;
use super::wire::{
    WireJobOrigin, WireJobReply, WireJobRequest, WireJobRequestKind, WireJobRun, WireOccurrence,
};
use super::{
    InboundJobDelivery, JOB_WIRE_SCHEMA_VERSION, JobAdmission, JobDeliveryOutcome, JobPeerResolver,
    JobResponder, ResolvedJobPeer, ZenohJobError, ZenohJobTransport, job_key, job_protocol_name,
};
use crate::ports::identity::{
    ActorHost, ActorName, AdvertisedProtocol, AdvertisementError, AdvertisementLimits,
    AdvertisementRoute, AdvertisementVersion, AuthorizationDenial, AuthorizationRefusal,
    CallerSession, CompatibilityRequirement, DeploymentId, DeploymentMode, DiscoveryEpoch,
    EvidenceClaims, ForwardingProvenance, ForwardingSupport, IdentityAssurance, NodeAid, Operation,
    OperationName, OperationPermission, PrincipalAid, ProofSubject, ProtectionInput, ProtocolName,
    RequestBinding, RequestScope, RouteResolution, RuntimeSessionId, ScopedActorId, TenantId,
    VerificationFailure, VerificationInput,
};
use crate::ports::job::{
    EventOrigin, JobAttempt, JobDelivery, JobId, JobOrigin, JobOutcome, JobQueueName,
    JobQueueSchema, JobWorker, Occurrence, PriorAttempt,
};
use crate::testing::{SimulatedMeshIdentity, SimulatedProofError};

const SENDER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const TARGET: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const GATEWAY: &str = "EGdhdGV3YXkAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const PEER_B: &str = "EG5vYm9keQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: u64 = 0x8680;
const BOUND: Duration = Duration::from_secs(20);
const SHORT_TIMEOUT: Duration = Duration::from_millis(400);

fn aid(qb64: &str) -> NodeAid {
    qb64.parse().unwrap()
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("job-wb")).unwrap()
}

fn queue(name: &str) -> JobQueueName {
    JobQueueName::new(name).unwrap()
}

struct LedgerQueue;

impl JobQueueSchema for LedgerQueue {
    const NAME: &'static str = "ledger";
    type Payload = Vec<u8>;
}

struct GatedQueue;

impl JobQueueSchema for GatedQueue {
    const NAME: &'static str = "gated";
    type Payload = Vec<u8>;
}

struct UncertainQueue;

impl JobQueueSchema for UncertainQueue {
    const NAME: &'static str = "uncertain";
    type Payload = Vec<u8>;
}

struct EclipseQueue;

impl JobQueueSchema for EclipseQueue {
    const NAME: &'static str = "eclipse";
    type Payload = Vec<u8>;
}

struct MismatchQueue;

impl JobQueueSchema for MismatchQueue {
    const NAME: &'static str = "mismatch";
    type Payload = Vec<u8>;
}

/// A valid queue name that is no concrete route segment.
struct TraversalQueue;

impl JobQueueSchema for TraversalQueue {
    const NAME: &'static str = "..";
    type Payload = Vec<u8>;
}

/// One job as its queue's runner holds it between claims.
struct ClaimedJob {
    origin: JobOrigin,
    id: JobId,
    payload: Vec<u8>,
}

fn claimed_job(serial: u64, payload: &[u8]) -> ClaimedJob {
    let mut id = [0_u8; 32];
    id[..8].copy_from_slice(&serial.to_be_bytes());
    ClaimedJob {
        origin: JobOrigin::Event(EventOrigin::new(
            *b"ord-1",
            NonZeroU64::new(serial).unwrap(),
            0,
        )),
        id: JobId::from_bytes(id),
        payload: payload.to_vec(),
    }
}

/// Run attempt `number` of `job` the way the durable runner hands a claim to its worker.
async fn run_attempt<Q, Id>(
    transport: &ZenohJobTransport<Id, StaticResolver>,
    job: &ClaimedJob,
    number: u32,
    prior: PriorAttempt,
) -> Result<JobOutcome, ZenohJobError<Id::Error, FakeResolverError>>
where
    Q: JobQueueSchema<Payload = Vec<u8>>,
    Id: MeshIdentity,
{
    let delivery = JobDelivery::issued(
        queue(Q::NAME),
        job.origin.clone(),
        job.id,
        Occurrence::Single,
        job.payload.as_slice(),
    );
    let attempt = JobAttempt::new(
        delivery,
        job.payload.clone(),
        NonZeroU32::new(number).unwrap(),
        prior,
    );
    JobWorker::<Q>::run(transport, attempt).await
}

#[derive(Clone, Debug)]
struct FakeResolverError(&'static str);

impl fmt::Display for FakeResolverError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0)
    }
}

impl std::error::Error for FakeResolverError {}

#[derive(Clone)]
struct StaticResolver {
    target: Result<NodeAid, &'static str>,
}

impl<Q: JobQueueSchema> JobPeerResolver<Q> for StaticResolver {
    type Error = FakeResolverError;

    fn resolve(
        &self,
        _attempt: &JobAttempt<Q::Payload>,
    ) -> impl Future<Output = Result<ResolvedJobPeer, Self::Error>> + Send {
        let outcome = match &self.target {
            Ok(node) => Ok(ResolvedJobPeer::new(node.clone())),
            Err(message) => Err(FakeResolverError(message)),
        };
        ready(outcome)
    }
}

/// Configurable identity wrapper for testing `Assurance` downgrade, `Protection` failure,
/// and dynamic `authorize_inbound` denial without consuming a replay slot.
struct ConfigurableIdentity {
    inner: SimulatedMeshIdentity,
    downgrade_assurance: Arc<AtomicBool>,
    fail_protect: Arc<AtomicBool>,
    deny_inbound: Arc<AtomicBool>,
}

impl ConfigurableIdentity {
    fn new(inner: SimulatedMeshIdentity) -> Self {
        Self {
            inner,
            downgrade_assurance: Arc::new(AtomicBool::new(false)),
            fail_protect: Arc::new(AtomicBool::new(false)),
            deny_inbound: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl MeshIdentity for ConfigurableIdentity {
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
        if self.downgrade_assurance.load(Ordering::Acquire) {
            IdentityAssurance::Cryptographic
        } else {
            self.inner.assurance()
        }
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + Send + 'a {
        let fail = self.fail_protect.load(Ordering::Acquire);
        async move {
            if fail {
                return Err(SimulatedProofError::Mismatch);
            }
            self.inner.protect(input).await
        }
    }

    fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>>> + Send + 'a
    {
        self.inner.verify(input)
    }

    fn authorize_inbound(
        &self,
        _claims: &EvidenceClaims,
        _request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        if self.deny_inbound.load(Ordering::Acquire) {
            Err(AuthorizationDenial::Forbidden)
        } else {
            Ok(())
        }
    }
}

struct DeliveryGate {
    trigger_on_call: usize,
    entered: Arc<Notify>,
    release: Arc<Notify>,
    completed: Arc<AtomicUsize>,
}

struct FixedOutcomeResponder {
    outcome: JobDeliveryOutcome,
    calls: Arc<AtomicUsize>,
    gate: Option<DeliveryGate>,
}

impl JobResponder for FixedOutcomeResponder {
    async fn deliver(&self, _delivery: InboundJobDelivery) -> JobDeliveryOutcome {
        let call_index = self.calls.fetch_add(1, Ordering::AcqRel) + 1;
        if let Some(gate) = &self.gate
            && call_index == gate.trigger_on_call
        {
            gate.entered.notify_one();
            gate.release.notified().await;
            gate.completed.fetch_add(1, Ordering::AcqRel);
        }
        self.outcome
    }
}

fn peer_pair() -> (Network, Network) {
    let [addr] = reserve_localhost_addresses::<1>();
    let target = Network::peer(
        Some(endpoints(&Holder::Recipient, vec![addr.clone()])),
        None,
        deployment_roots(),
    );
    let sender = Network::peer(
        None,
        Some(endpoints(&Holder::Caller, vec![addr])),
        deployment_roots(),
    );
    (target, sender)
}

fn valid_job_binding(
    target: &Mesh<ConfigurableIdentity>,
    name: &str,
    sequence: u64,
) -> RequestBinding {
    let protocol = job_protocol_name(&queue(name)).unwrap();
    RequestBinding {
        caller: CallerSession {
            principal: aid(SENDER).into(),
            runtime: RuntimeSessionId::try_from(Box::from("caller-rt")).unwrap(),
        },
        deployment: deployment(),
        scope: RequestScope {
            tenant: target.identity().tenant().clone(),
            actor: ScopedActorId {
                controller: PrincipalAid::from(target.identity().node_aid().clone()),
                name: ActorName::try_from(Box::from(protocol.as_str())).unwrap(),
            },
            protocol,
            operation: Operation {
                name: OperationName::try_from(Box::from("deliver")).unwrap(),
                permission: OperationPermission::Send,
            },
        },
        target: ActorHost {
            node: target.identity().node_aid().clone(),
            runtime: target.runtime_ref().clone(),
            generation: 0,
        },
        sequence,
        grant_issuer: aid(SENDER).into(),
        authority_revision: 0,
        forwarding: None,
    }
}

fn wire_request_for(name: &str) -> WireJobRequest {
    WireJobRequest {
        version: JOB_WIRE_SCHEMA_VERSION,
        kind: WireJobRequestKind::DeliverV2,
        queue: name.into(),
        origin: WireJobOrigin::Event {
            stream: Box::from(*b"ord-1"),
            version: NonZeroU64::new(99).unwrap(),
            index: 0,
        },
        run: WireJobRun {
            id: [0x63; 32],
            occurrence: WireOccurrence::Single,
            attempt: NonZeroU32::MIN,
        },
        payload: Box::from(*b"hello"),
    }
}

async fn sign_request(
    signer: &SimulatedMeshIdentity,
    binding: &RequestBinding,
    wire: &WireJobRequest,
) -> (Vec<u8>, Box<[u8]>) {
    let protected = envelope::encode_request(binding, wire).unwrap();
    let proof = signer
        .protect(ProtectionInput {
            protected: &protected,
            subject: ProofSubject::Request(binding),
        })
        .await
        .unwrap();
    (protected, proof)
}

async fn verify_presend_refusals(
    transport: &ZenohJobTransport<ConfigurableIdentity, StaticResolver>,
) {
    let unroutable = run_attempt::<TraversalQueue, _>(
        transport,
        &claimed_job(3, b"ok"),
        1,
        PriorAttempt::Resolved,
    )
    .await
    .unwrap();
    assert_eq!(unroutable, JobOutcome::Retry);

    let oversized = run_attempt::<LedgerQueue, _>(
        transport,
        &claimed_job(4, &vec![b'x'; 16_384]),
        1,
        PriorAttempt::Resolved,
    )
    .await
    .unwrap();
    assert_eq!(oversized, JobOutcome::Retry);

    let unexposed =
        run_attempt::<LedgerQueue, _>(transport, &claimed_job(5, b"ok"), 1, PriorAttempt::Resolved)
            .await
            .unwrap();
    assert_eq!(unexposed, JobOutcome::Retry);
}

async fn warmup_target_route(transport: &ZenohJobTransport<ConfigurableIdentity, StaticResolver>) {
    let warmup = claimed_job(100, b"warmup");
    for number in 1..=20 {
        let outcome =
            run_attempt::<LedgerQueue, _>(transport, &warmup, number, PriorAttempt::Resolved).await;
        if matches!(outcome, Ok(JobOutcome::Done)) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("target job route must become reachable over mTLS");
}

async fn verify_incompatible_and_conserved_errors(
    sender_mesh: &Arc<Mesh<ConfigurableIdentity>>,
    fail_protect: &AtomicBool,
    transport: &ZenohJobTransport<ConfigurableIdentity, StaticResolver>,
) {
    let incompat_transport = ZenohJobTransport::new(
        Arc::clone(sender_mesh),
        StaticResolver {
            target: Ok(aid(TARGET)),
        },
    )
    .with_timeout(SHORT_TIMEOUT)
    .unwrap()
    .with_schema_version(NonZeroU64::new(99).unwrap());
    let incompatible = run_attempt::<LedgerQueue, _>(
        &incompat_transport,
        &claimed_job(6, b"prior-sent"),
        2,
        PriorAttempt::Unresolved,
    )
    .await
    .unwrap();
    assert_eq!(incompatible, JobOutcome::Retry);

    let failing_resolver = ZenohJobTransport::new(
        Arc::clone(sender_mesh),
        StaticResolver {
            target: Err("directory temporarily unavailable"),
        },
    )
    .with_timeout(SHORT_TIMEOUT)
    .unwrap();
    let unresolved_peer = run_attempt::<LedgerQueue, _>(
        &failing_resolver,
        &claimed_job(7, b"ok"),
        1,
        PriorAttempt::Resolved,
    )
    .await;
    assert!(matches!(
        unresolved_peer,
        Err(ZenohJobError::Resolver(FakeResolverError(
            "directory temporarily unavailable"
        )))
    ));

    fail_protect.store(true, Ordering::Release);
    let unprotected =
        run_attempt::<LedgerQueue, _>(transport, &claimed_job(8, b"ok"), 1, PriorAttempt::Resolved)
            .await;
    fail_protect.store(false, Ordering::Release);
    assert!(matches!(
        unprotected,
        Err(ZenohJobError::Protection(SimulatedProofError::Mismatch))
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zenoh_job_transport_law2_refusals_and_conserved_errors_via_worker() {
    timeout(BOUND, async {
        let (target_net, sender_net) = peer_pair();
        let target_mesh = Arc::new(
            Mesh::open(
                SimulatedMeshIdentity::new(aid(TARGET), deployment(), target_net, SECRET),
                DeploymentMode::ExplicitTest,
            )
            .await
            .unwrap(),
        );
        let sender_cfg = ConfigurableIdentity::new(SimulatedMeshIdentity::new(
            aid(SENDER),
            deployment(),
            sender_net,
            SECRET,
        ));
        let fail_protect = Arc::clone(&sender_cfg.fail_protect);
        let sender_mesh = Arc::new(
            Mesh::open(sender_cfg, DeploymentMode::ExplicitTest)
                .await
                .unwrap(),
        );
        let transport = ZenohJobTransport::new(
            Arc::clone(&sender_mesh),
            StaticResolver {
                target: Ok(aid(TARGET)),
            },
        )
        .with_timeout(SHORT_TIMEOUT)
        .unwrap();

        verify_presend_refusals(&transport).await;
        let _exposure = target_mesh
            .expose_jobs(
                &queue("ledger"),
                FixedOutcomeResponder {
                    outcome: JobDeliveryOutcome::Committed,
                    calls: Arc::new(AtomicUsize::new(0)),
                    gate: None,
                },
            )
            .await
            .unwrap();
        warmup_target_route(&transport).await;
        verify_incompatible_and_conserved_errors(&sender_mesh, &fail_protect, &transport).await;

        sender_mesh.close().await.unwrap();
        target_mesh.close().await.unwrap();
    })
    .await
    .unwrap();
}

async fn verify_misrouted_matrix(
    target: &Mesh<ConfigurableIdentity>,
    signer: &SimulatedMeshIdentity,
    protocol: &ProtocolName,
    wire: &WireJobRequest,
) {
    let ledger = queue("ledger");
    let mut bad_actor = valid_job_binding(target, "ledger", 20);
    bad_actor.scope.actor.name = ActorName::try_from(Box::from("other")).unwrap();
    let mut bad_op = valid_job_binding(target, "ledger", 21);
    bad_op.scope.operation.name = OperationName::try_from(Box::from("credit")).unwrap();
    let mut bad_perm = valid_job_binding(target, "ledger", 22);
    bad_perm.scope.operation.permission = OperationPermission::Stop;
    let mut bad_fwd = valid_job_binding(target, "ledger", 23);
    bad_fwd.forwarding = Some(ForwardingProvenance::single_hop(
        aid(GATEWAY),
        RuntimeSessionId::try_from(Box::from("gw-rt")).unwrap(),
    ));
    let mut bad_ctrl = valid_job_binding(target, "ledger", 24);
    bad_ctrl.scope.actor.controller = PrincipalAid::from(aid(PEER_B));
    let mut bad_tenant = valid_job_binding(target, "ledger", 25);
    bad_tenant.scope.tenant = TenantId::try_from(Box::from("other-tenant")).unwrap();
    let seq26 = valid_job_binding(target, "ledger", 26);
    let mut other_deployment = seq26.clone();
    other_deployment.deployment = DeploymentId::try_from(Box::<str>::from("other-dep")).unwrap();

    for binding in [
        bad_actor,
        bad_op,
        bad_perm,
        bad_fwd,
        bad_ctrl,
        bad_tenant,
        other_deployment,
    ] {
        let (protected, proof) = sign_request(signer, &binding, wire).await;
        let refusal = target
            .admit_job(&protected, &proof, protocol, &ledger)
            .await;
        assert!(matches!(refusal, Err(InboundRefusal::Misrouted)));
    }

    let smuggled = wire_request_for("billing");
    let (protected, proof) = sign_request(signer, &seq26, &smuggled).await;
    let refusal = target
        .admit_job(&protected, &proof, protocol, &ledger)
        .await;
    assert!(matches!(refusal, Err(InboundRefusal::Misrouted)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admit_job_enforces_full_security_matrix_and_shared_replay_window() {
    timeout(BOUND, async {
        let (target_net, sender_net) = peer_pair();
        let target_id = ConfigurableIdentity::new(SimulatedMeshIdentity::new(
            aid(TARGET),
            deployment(),
            target_net,
            SECRET,
        ));
        let downgrade = Arc::clone(&target_id.downgrade_assurance);
        let deny = Arc::clone(&target_id.deny_inbound);
        let target = Arc::new(
            Mesh::open(target_id, DeploymentMode::ExplicitTest)
                .await
                .unwrap(),
        );
        let signer = SimulatedMeshIdentity::new(aid(SENDER), deployment(), sender_net, SECRET);
        let ledger = queue("ledger");
        let protocol = job_protocol_name(&ledger).unwrap();

        let valid = valid_job_binding(&target, "ledger", 10);
        let wire = wire_request_for("ledger");
        let (protected, proof) = sign_request(&signer, &valid, &wire).await;
        let first_admit = target
            .admit_job(&protected, &proof, &protocol, &ledger)
            .await
            .unwrap();
        assert!(matches!(first_admit, JobAdmission::Deliver { .. }));
        let replay_job = target
            .admit_job(&protected, &proof, &protocol, &ledger)
            .await;
        assert!(matches!(replay_job, Err(InboundRefusal::Replay(_))));

        let rpc_protocol = ProtocolName::try_from(Box::from("Counter")).unwrap();
        let mut rpc_binding = valid.clone();
        rpc_binding.scope.protocol = rpc_protocol.clone();
        rpc_binding.scope.actor.name = ActorName::try_from(Box::from("Counter")).unwrap();
        rpc_binding.scope.operation.name = OperationName::try_from(Box::from("value")).unwrap();
        let rpc_protected = envelope::encode_request(&rpc_binding, &()).unwrap();
        let rpc_proof = signer
            .protect(ProtectionInput {
                protected: &rpc_protected,
                subject: ProofSubject::Request(&rpc_binding),
            })
            .await
            .unwrap();
        let replay_rpc = target
            .admit(&rpc_protected, &rpc_proof, &rpc_protocol, |_| {
                Some(OperationPermission::Send)
            })
            .await;
        assert!(matches!(replay_rpc, Err(InboundRefusal::Replay(_))));

        deny.store(true, Ordering::Release);
        let seq11 = valid_job_binding(&target, "ledger", 11);
        let (protected_11, proof_11) = sign_request(&signer, &seq11, &wire).await;
        let denied = target
            .admit_job(&protected_11, &proof_11, &protocol, &ledger)
            .await
            .unwrap();
        assert!(matches!(
            denied,
            JobAdmission::Denied {
                denial: AuthorizationDenial::Forbidden,
                ..
            }
        ));
        deny.store(false, Ordering::Release);
        let after_denial = target
            .admit_job(&protected_11, &proof_11, &protocol, &ledger)
            .await
            .unwrap();
        assert!(matches!(after_denial, JobAdmission::Deliver { .. }));

        verify_misrouted_matrix(&target, &signer, &protocol, &wire).await;

        downgrade.store(true, Ordering::Release);
        let seq27 = valid_job_binding(&target, "ledger", 27);
        let (protected_27, proof_27) = sign_request(&signer, &seq27, &wire).await;
        let assurance_refusal = target
            .admit_job(&protected_27, &proof_27, &protocol, &ledger)
            .await;
        assert!(matches!(assurance_refusal, Err(InboundRefusal::Assurance)));
        downgrade.store(false, Ordering::Release);
        target.close().await.unwrap();
    })
    .await
    .unwrap();
}

async fn pull_gateway_advertisement_summary(
    caller: &Mesh<SimulatedMeshIdentity>,
) -> (Vec<String>, ForwardingSupport, u64) {
    let discover_key = gateway_discover_key(&deployment(), &aid(GATEWAY)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let reply = loop {
        let replies = caller
            .session
            .native()
            .get(discover_key.as_str())
            .payload(aid(TARGET).to_qb64().into_bytes())
            .target(QueryTarget::BestMatching)
            .consolidation(ConsolidationMode::None)
            .congestion_control(CongestionControl::Drop)
            .timeout(Duration::from_millis(500))
            .await
            .unwrap();
        if let Ok(reply) = replies.recv_async().await {
            break reply;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for gateway_discover_key route propagation"
        );
        sleep(Duration::from_millis(25)).await;
    };
    let sample = reply.result().unwrap();
    let raw = sample.payload().to_bytes();
    let bundle = decode_gateway_discovery_bundle(&raw).unwrap();
    let msg = discovery::decode_discovery_message(
        bundle.gateway_protected,
        AdvertisementLimits::standard(),
    )
    .unwrap();
    let discovery::DiscoveryMessage::Advertisement(adv) = msg else {
        panic!("expected gateway NodeAdvertisement");
    };
    let AdvertisementRoute::Direct(direct) = adv.route() else {
        panic!("expected Direct route");
    };
    let names = direct
        .protocols()
        .iter()
        .map(|p| p.protocol.as_str().to_owned())
        .collect();
    (names, direct.forwarding(), adv.version().sequence)
}

async fn verify_target_drop_sequence_and_close_races(
    target: &Arc<Mesh<SimulatedMeshIdentity>>,
    counter_proto: AdvertisedProtocol,
) {
    let dropped_exposure = target
        .expose_jobs(
            &queue("ledger"),
            FixedOutcomeResponder {
                outcome: JobDeliveryOutcome::Committed,
                calls: Arc::new(AtomicUsize::new(0)),
                gate: None,
            },
        )
        .await
        .unwrap();
    drop(dropped_exposure);
    let re_exposed = target
        .expose_jobs(
            &queue("ledger"),
            FixedOutcomeResponder {
                outcome: JobDeliveryOutcome::Committed,
                calls: Arc::new(AtomicUsize::new(0)),
                gate: None,
            },
        )
        .await
        .unwrap();

    let near_max = target
        .prepare_advertisement_with_version(
            vec![
                counter_proto,
                AdvertisedProtocol {
                    protocol: job_protocol_name(&queue("ledger")).unwrap(),
                    schema_version: JOB_WIRE_SCHEMA_VERSION,
                },
            ],
            ForwardingSupport::Disabled,
            AdvertisementVersion {
                epoch: target.identity().discovery_epoch(),
                sequence: u64::MAX - 1,
            },
        )
        .await
        .unwrap();
    target.publish_discovery(near_max).await.unwrap();
    let seq_reserved_err = target
        .expose_jobs(
            &queue("billing"),
            FixedOutcomeResponder {
                outcome: JobDeliveryOutcome::Committed,
                calls: Arc::new(AtomicUsize::new(0)),
                gate: None,
            },
        )
        .await
        .expect_err("sequence u64::MAX must remain reserved for terminal withdrawal");
    assert!(matches!(seq_reserved_err, MeshStartupError::Declaration(_)));

    drop(re_exposed);
    let concurrent = queue("concurrent");
    let t_expose = Arc::clone(target);
    let t_withdraw = Arc::clone(target);
    let (expose_res, withdraw_res) = tokio::join!(
        t_expose.expose_jobs(
            &concurrent,
            FixedOutcomeResponder {
                outcome: JobDeliveryOutcome::Committed,
                calls: Arc::new(AtomicUsize::new(0)),
                gate: None,
            },
        ),
        t_withdraw.withdraw_discovery(),
    );
    withdraw_res.unwrap();
    drop(expose_res);
    assert!(matches!(
        *target
            .discovery
            .lock()
            .unwrap_or_else(PoisonError::into_inner),
        DiscoveryPublication::Withdrawn
    ));
}

struct GatewayTopology {
    target: Arc<Mesh<SimulatedMeshIdentity>>,
    gateway: Arc<Mesh<SimulatedMeshIdentity>>,
    caller: Arc<Mesh<SimulatedMeshIdentity>>,
}

async fn open_gateway_topology() -> GatewayTopology {
    let [gw_addr, target_addr] = reserve_localhost_addresses::<2>();
    let target = Arc::new(
        Mesh::open(
            SimulatedMeshIdentity::new(
                aid(TARGET),
                deployment(),
                Network::peer(
                    Some(endpoints(&Holder::Recipient, vec![target_addr.clone()])),
                    None,
                    deployment_roots(),
                ),
                SECRET,
            ),
            DeploymentMode::ExplicitTest,
        )
        .await
        .unwrap(),
    );
    let gateway = Arc::new(
        Mesh::open(
            SimulatedMeshIdentity::new(
                aid(GATEWAY),
                deployment(),
                Network::peer(
                    Some(endpoints(&Holder::Router, vec![gw_addr.clone()])),
                    Some(endpoints(&Holder::Caller, vec![target_addr])),
                    deployment_roots(),
                ),
                SECRET,
            ),
            DeploymentMode::ExplicitTest,
        )
        .await
        .unwrap(),
    );
    let caller = Arc::new(
        Mesh::open(
            SimulatedMeshIdentity::new(
                aid(SENDER),
                deployment(),
                Network::peer(
                    None,
                    Some(endpoints(&Holder::Caller, vec![gw_addr])),
                    deployment_roots(),
                ),
                SECRET,
            ),
            DeploymentMode::ExplicitTest,
        )
        .await
        .unwrap(),
    );
    GatewayTopology {
        target,
        gateway,
        caller,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn job_discovery_gateway_drop_and_shutdown_lifecycle_invariants() {
    timeout(BOUND, async {
        let GatewayTopology {
            target,
            gateway,
            caller,
        } = open_gateway_topology().await;

        let counter_proto = AdvertisedProtocol {
            protocol: ProtocolName::try_from(Box::from("Counter")).unwrap(),
            schema_version: NonZeroU64::MIN,
        };
        let target_prep = target
            .prepare_advertisement(vec![counter_proto.clone()], ForwardingSupport::Disabled)
            .await
            .unwrap();
        target.publish_discovery(target_prep).await.unwrap();
        let gw_prep = gateway
            .prepare_advertisement(vec![counter_proto.clone()], ForwardingSupport::Enabled)
            .await
            .unwrap();
        gateway.publish_discovery(gw_prep).await.unwrap();
        let gw_exposures = gateway
            .expose_gateway(ForwardingConfig::standard())
            .await
            .unwrap();

        let gw_jobs = gateway
            .expose_jobs(
                &queue("orders"),
                FixedOutcomeResponder {
                    outcome: JobDeliveryOutcome::Committed,
                    calls: Arc::new(AtomicUsize::new(0)),
                    gate: None,
                },
            )
            .await
            .unwrap();
        let duplicate_exposure = gateway
            .expose_jobs(
                &queue("orders"),
                FixedOutcomeResponder {
                    outcome: JobDeliveryOutcome::Committed,
                    calls: Arc::new(AtomicUsize::new(0)),
                    gate: None,
                },
            )
            .await;
        assert!(matches!(
            duplicate_exposure,
            Err(MeshStartupError::Advertisement(
                AdvertisementError::DuplicateProtocol
            ))
        ));

        let (names_exposed, fwd_exposed, seq_exposed) =
            pull_gateway_advertisement_summary(&caller).await;
        assert!(names_exposed.contains(&"Counter".to_owned()));
        assert!(names_exposed.contains(&"job/orders".to_owned()));
        assert_eq!(fwd_exposed, ForwardingSupport::Enabled);
        assert_eq!(seq_exposed, 1);

        gw_jobs.withdraw().await.unwrap();
        let (names_after, fwd_after, seq_after) = pull_gateway_advertisement_summary(&caller).await;
        assert_eq!(names_after, vec!["Counter".to_owned()]);
        assert_eq!(fwd_after, ForwardingSupport::Enabled);
        assert_eq!(seq_after, 2);

        verify_target_drop_sequence_and_close_races(&target, counter_proto).await;

        for exposure in gw_exposures {
            exposure.withdraw().await.unwrap();
        }
        let target_weak = Arc::downgrade(&target);
        caller.close().await.unwrap();
        gateway.close().await.unwrap();
        target.close().await.unwrap();
        drop(target);
        assert!(
            target_weak.upgrade().is_none(),
            "dropped JobExposure and closed Mesh must not retain any Arc<Mesh> cycle"
        );
    })
    .await
    .unwrap();
}

fn direct_route_runtime(
    sender: &Mesh<SimulatedMeshIdentity>,
    target: &NodeAid,
    name: &str,
) -> Option<RuntimeSessionId> {
    let protocol = job_protocol_name(&queue(name)).unwrap();
    let req = CompatibilityRequirement {
        deployment: sender.identity_ref().deployment(),
        tenant: sender.identity_ref().tenant(),
        wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
        protocol: &protocol,
        schema_version: JOB_WIRE_SCHEMA_VERSION,
    };
    let time = sender.route_time();
    let cache = sender.route_cache_ref().lock().unwrap();
    match cache.resolve_direct(target, &req, time) {
        RouteResolution::Ready { advertisement, .. } => Some(advertisement.runtime().clone()),
        _ => None,
    }
}

fn is_direct_route_stale(
    sender: &Mesh<SimulatedMeshIdentity>,
    target: &NodeAid,
    name: &str,
) -> bool {
    let protocol = job_protocol_name(&queue(name)).unwrap();
    let req = CompatibilityRequirement {
        deployment: sender.identity_ref().deployment(),
        tenant: sender.identity_ref().tenant(),
        wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
        protocol: &protocol,
        schema_version: JOB_WIRE_SCHEMA_VERSION,
    };
    let time = sender.route_time();
    let cache = sender.route_cache_ref().lock().unwrap();
    matches!(
        cache.resolve_direct(target, &req, time),
        RouteResolution::StaleRoute { .. }
    )
}

async fn run_until_done<Q>(
    transport: &ZenohJobTransport<SimulatedMeshIdentity, StaticResolver>,
    serial: u64,
) where
    Q: JobQueueSchema<Payload = Vec<u8>>,
{
    let job = claimed_job(serial, b"payload");
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut number = 1_u32;
    loop {
        let outcome = run_attempt::<Q, _>(transport, &job, number, PriorAttempt::Resolved).await;
        if matches!(outcome, Ok(JobOutcome::Done)) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "route `{}` did not converge in time",
            Q::NAME
        );
        number = number.checked_add(1).unwrap();
        sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn job_dropped_exposure_joins_inflight_delivery_before_mesh_close() {
    timeout(BOUND, async {
        let (target_net, sender_net) = peer_pair();
        let target = Arc::new(
            Mesh::open(
                SimulatedMeshIdentity::new(aid(TARGET), deployment(), target_net, SECRET),
                DeploymentMode::ExplicitTest,
            )
            .await
            .unwrap(),
        );
        let sender = Arc::new(
            Mesh::open(
                SimulatedMeshIdentity::new(aid(SENDER), deployment(), sender_net, SECRET),
                DeploymentMode::ExplicitTest,
            )
            .await
            .unwrap(),
        );
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let completed = Arc::new(AtomicUsize::new(0));
        let exposure = target
            .expose_jobs(
                &queue("gated"),
                FixedOutcomeResponder {
                    outcome: JobDeliveryOutcome::Committed,
                    calls: Arc::new(AtomicUsize::new(0)),
                    gate: Some(DeliveryGate {
                        trigger_on_call: 1,
                        entered: Arc::clone(&entered),
                        release: Arc::clone(&release),
                        completed: Arc::clone(&completed),
                    }),
                },
            )
            .await
            .unwrap();
        let transport = Arc::new(
            ZenohJobTransport::new(
                Arc::clone(&sender),
                StaticResolver {
                    target: Ok(aid(TARGET)),
                },
            )
            .with_timeout(Duration::from_secs(3))
            .unwrap(),
        );

        let send_task = tokio::spawn({
            let transport = Arc::clone(&transport);
            async move { run_until_done::<GatedQueue>(&transport, 701).await }
        });

        entered.notified().await;
        drop(exposure);
        let close_task = tokio::spawn({
            let target = Arc::clone(&target);
            async move { target.close().await }
        });
        let premature_close = timeout(Duration::from_millis(80), async {
            while !close_task.is_finished() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            premature_close.is_err(),
            "Mesh::close() must wait for dropped JobExposure in-flight delivery to finish"
        );
        assert_eq!(completed.load(Ordering::Acquire), 0);

        release.notify_one();
        let close_res = close_task.await.unwrap();
        close_res.unwrap();
        assert_eq!(completed.load(Ordering::Acquire), 1);
        send_task.abort();
        let _send_joined = send_task.await;
        sender.close().await.unwrap();
    })
    .await
    .unwrap();
}

async fn open_volatile_target(addr: String) -> Arc<Mesh<SimulatedMeshIdentity>> {
    Arc::new(
        Mesh::open(
            SimulatedMeshIdentity::new(
                aid(TARGET),
                deployment(),
                Network::peer(
                    Some(endpoints(&Holder::Recipient, vec![addr])),
                    None,
                    deployment_roots(),
                ),
                SECRET,
            )
            .with_discovery_epoch(DiscoveryEpoch::Volatile),
            DeploymentMode::ExplicitTest,
        )
        .await
        .unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expose_jobs_refuses_a_discovery_epoch_behind_the_published_one_as_stale() {
    timeout(BOUND, async {
        let [addr] = reserve_localhost_addresses::<1>();
        let target = open_volatile_target(addr).await;
        let ahead = target
            .prepare_advertisement_with_version(
                Vec::new(),
                ForwardingSupport::Disabled,
                AdvertisementVersion {
                    epoch: DiscoveryEpoch::Fenced(NonZeroU64::MIN),
                    sequence: 0,
                },
            )
            .await
            .unwrap();
        target.publish_discovery(ahead).await.unwrap();
        let refused = target
            .expose_jobs(
                &queue("ledger"),
                FixedOutcomeResponder {
                    outcome: JobDeliveryOutcome::Committed,
                    calls: Arc::new(AtomicUsize::new(0)),
                    gate: None,
                },
            )
            .await
            .expect_err("a volatile epoch behind the published fenced one must not republish");
        assert!(
            matches!(
                refused,
                MeshStartupError::AdvertisementDenied(AuthorizationRefusal::Stale)
            ),
            "{refused:?}"
        );
        target.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn volatile_sender_invalidates_stale_runtime_and_recovers_onto_rt2_without_restarting() {
    timeout(BOUND, async {
        let [addr] = reserve_localhost_addresses::<1>();
        let target_1 = open_volatile_target(addr.clone()).await;
        let sender = Arc::new(
            Mesh::open(
                SimulatedMeshIdentity::new(
                    aid(SENDER),
                    deployment(),
                    Network::peer(
                        None,
                        Some(endpoints(&Holder::Caller, vec![addr.clone()])),
                        deployment_roots(),
                    ),
                    SECRET,
                )
                .with_discovery_epoch(DiscoveryEpoch::Volatile),
                DeploymentMode::ExplicitTest,
            )
            .await
            .unwrap(),
        );
        let transport = ZenohJobTransport::new(
            Arc::clone(&sender),
            StaticResolver {
                target: Ok(aid(TARGET)),
            },
        )
        .with_timeout(Duration::from_millis(500))
        .unwrap();

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let completed = Arc::new(AtomicUsize::new(0));
        let exp_1 = target_1
            .expose_jobs(
                &queue("ledger"),
                FixedOutcomeResponder {
                    outcome: JobDeliveryOutcome::Committed,
                    calls: Arc::new(AtomicUsize::new(0)),
                    gate: Some(DeliveryGate {
                        trigger_on_call: 2,
                        entered: Arc::clone(&entered),
                        release: Arc::clone(&release),
                        completed,
                    }),
                },
            )
            .await
            .unwrap();
        run_until_done::<LedgerQueue>(&transport, 801).await;
        let rt1 = target_1.runtime_ref().clone();
        assert_eq!(
            direct_route_runtime(&sender, &aid(TARGET), "ledger"),
            Some(rt1.clone())
        );

        let stalled = run_attempt::<LedgerQueue, _>(
            &transport,
            &claimed_job(802, b"stalled"),
            1,
            PriorAttempt::Resolved,
        )
        .await;
        assert!(
            matches!(
                stalled,
                Err(ZenohJobError::Uncertain(RemoteUncertainty::NoReply))
            ),
            "{stalled:?}"
        );
        assert!(is_direct_route_stale(&sender, &aid(TARGET), "ledger"));

        release.notify_one();
        drop(exp_1);
        target_1.close().await.unwrap();

        let target_2 = open_volatile_target(addr).await;
        let rt2 = target_2.runtime_ref().clone();
        assert_ne!(rt1, rt2);
        let exp_2 = target_2
            .expose_jobs(
                &queue("ledger"),
                FixedOutcomeResponder {
                    outcome: JobDeliveryOutcome::Committed,
                    calls: Arc::new(AtomicUsize::new(0)),
                    gate: None,
                },
            )
            .await
            .unwrap();

        run_until_done::<LedgerQueue>(&transport, 803).await;
        assert_eq!(
            direct_route_runtime(&sender, &aid(TARGET), "ledger"),
            Some(rt2)
        );

        exp_2.withdraw().await.unwrap();
        sender.close().await.unwrap();
        target_2.close().await.unwrap();
    })
    .await
    .unwrap();
}

async fn verify_anti_eclipse_reply(
    target: &Arc<Mesh<SimulatedMeshIdentity>>,
    transport: &ZenohJobTransport<SimulatedMeshIdentity, StaticResolver>,
) {
    let key = job_key(&deployment(), &aid(TARGET), &queue("eclipse")).unwrap();
    let forged_queryable = target
        .session
        .native()
        .declare_queryable(key.as_str())
        .complete(false)
        .await
        .unwrap();
    let forged_sent = Arc::new(AtomicUsize::new(0));
    let forged_sent_clone = Arc::clone(&forged_sent);
    let release_valid = Arc::new(Notify::new());
    let release_valid_clone = Arc::clone(&release_valid);
    let forged_task = tokio::spawn(async move {
        if let Ok(query) = forged_queryable.recv_async().await {
            let _forged_reply = query
                .reply(query.key_expr().clone(), b"forged-garbage".as_slice())
                .attachment(b"bad-proof".as_slice())
                .await;
            forged_sent_clone.fetch_add(1, Ordering::AcqRel);
            release_valid_clone.notify_one();
        }
    });
    let exp = target
        .expose_jobs(
            &queue("eclipse"),
            FixedOutcomeResponder {
                outcome: JobDeliveryOutcome::Committed,
                calls: Arc::new(AtomicUsize::new(0)),
                gate: Some(DeliveryGate {
                    trigger_on_call: 1,
                    entered: Arc::new(Notify::new()),
                    release: Arc::clone(&release_valid),
                    completed: Arc::new(AtomicUsize::new(0)),
                }),
            },
        )
        .await
        .unwrap();
    run_until_done::<EclipseQueue>(transport, 901).await;
    assert_eq!(forged_sent.load(Ordering::Acquire), 1);
    exp.withdraw().await.unwrap();
    forged_task.await.unwrap();
}

async fn verify_run_mismatch_rejected(
    target: &Arc<Mesh<SimulatedMeshIdentity>>,
    transport: &ZenohJobTransport<SimulatedMeshIdentity, StaticResolver>,
) {
    let mismatch = queue("mismatch");
    let mismatch_proto = job_protocol_name(&mismatch).unwrap();
    let prep = target
        .prepare_advertisement_with_version(
            vec![AdvertisedProtocol {
                protocol: mismatch_proto.clone(),
                schema_version: JOB_WIRE_SCHEMA_VERSION,
            }],
            ForwardingSupport::Disabled,
            AdvertisementVersion {
                epoch: target.identity().discovery_epoch(),
                sequence: 10,
            },
        )
        .await
        .unwrap();
    target.publish_discovery(prep).await.unwrap();
    let mismatch_key = job_key(&deployment(), &aid(TARGET), &mismatch).unwrap();
    let mismatch_queryable = target
        .session
        .native()
        .declare_queryable(mismatch_key.as_str())
        .complete(false)
        .await
        .unwrap();
    let target_clone = Arc::clone(target);
    let saw_mismatch_query = Arc::new(AtomicUsize::new(0));
    let saw_clone = Arc::clone(&saw_mismatch_query);
    let mismatch_task = tokio::spawn(async move {
        if let Ok(query) = mismatch_queryable.recv_async().await {
            saw_clone.fetch_add(1, Ordering::AcqRel);
            let payload = query.payload().unwrap().to_bytes();
            let attachment = query.attachment().unwrap().to_bytes();
            let admitted = target_clone
                .admit_job(&payload, &attachment, &mismatch_proto, &mismatch)
                .await
                .unwrap();
            if let JobAdmission::Deliver { binding, delivery } = admitted {
                let run = delivery.job.run();
                let wrong_reply = WireJobReply::new(
                    WireJobRun {
                        attempt: run.attempt.saturating_add(99),
                        ..run
                    },
                    JobDeliveryOutcome::Committed,
                );
                let protected = envelope::encode_reply(&binding, &wrong_reply).unwrap();
                let proof = target_clone
                    .identity_ref()
                    .protect(ProtectionInput {
                        protected: &protected,
                        subject: ProofSubject::Reply(&binding),
                    })
                    .await
                    .unwrap();
                let _mismatch_reply = query
                    .reply(query.key_expr().clone(), protected)
                    .attachment(proof.into_vec())
                    .await;
            }
        }
    });
    let job = claimed_job(902, b"m");
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut number = 1_u32;
    loop {
        let outcome =
            run_attempt::<MismatchQueue, _>(transport, &job, number, PriorAttempt::Resolved).await;
        assert!(!matches!(outcome, Ok(JobOutcome::Done)));
        if saw_mismatch_query.load(Ordering::Acquire) == 1 {
            assert!(matches!(
                outcome,
                Err(ZenohJobError::Uncertain(RemoteUncertainty::Envelope(
                    EnvelopeError::Binding
                )))
            ));
            break;
        }
        assert!(Instant::now() < deadline, "mismatch witness did not run");
        number = number.checked_add(1).unwrap();
        sleep(Duration::from_millis(25)).await;
    }
    mismatch_task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settle_replies_anti_eclipse_run_mismatch_and_live_uncertain_route_preservation() {
    timeout(BOUND, async {
        let (target_net, sender_net) = peer_pair();
        let target = Arc::new(
            Mesh::open(
                SimulatedMeshIdentity::new(aid(TARGET), deployment(), target_net, SECRET),
                DeploymentMode::ExplicitTest,
            )
            .await
            .unwrap(),
        );
        let sender = Arc::new(
            Mesh::open(
                SimulatedMeshIdentity::new(aid(SENDER), deployment(), sender_net, SECRET),
                DeploymentMode::ExplicitTest,
            )
            .await
            .unwrap(),
        );
        let transport = ZenohJobTransport::new(
            Arc::clone(&sender),
            StaticResolver {
                target: Ok(aid(TARGET)),
            },
        )
        .with_timeout(Duration::from_millis(600))
        .unwrap();

        let uncertain_calls = Arc::new(AtomicUsize::new(0));
        let uncertain_exp = target
            .expose_jobs(
                &queue("uncertain"),
                FixedOutcomeResponder {
                    outcome: JobDeliveryOutcome::Uncertain,
                    calls: Arc::clone(&uncertain_calls),
                    gate: None,
                },
            )
            .await
            .unwrap();
        let job = claimed_job(900, b"u");
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut number = 1_u32;
        loop {
            let outcome =
                run_attempt::<UncertainQueue, _>(&transport, &job, number, PriorAttempt::Resolved)
                    .await;
            assert!(!matches!(outcome, Ok(JobOutcome::Done)));
            if uncertain_calls.load(Ordering::Acquire) >= 1 {
                assert_eq!(outcome.unwrap(), JobOutcome::Retry);
                break;
            }
            assert!(
                Instant::now() < deadline,
                "uncertain route did not converge"
            );
            number = number.checked_add(1).unwrap();
            sleep(Duration::from_millis(25)).await;
        }
        let rt1 = target.runtime_ref().clone();
        assert_eq!(
            direct_route_runtime(&sender, &aid(TARGET), "uncertain"),
            Some(rt1),
            "verified live JobDeliveryOutcome::Uncertain must preserve RouteCache"
        );
        uncertain_exp.withdraw().await.unwrap();

        verify_anti_eclipse_reply(&target, &transport).await;
        verify_run_mismatch_rejected(&target, &transport).await;

        sender.close().await.unwrap();
        target.close().await.unwrap();
    })
    .await
    .unwrap();
}
