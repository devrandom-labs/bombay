//! Live mTLS Zenoh whitebox tests for `QUERY-01..06`:
//! - `QUERY-01`: admission mutability enforcement, gateway `/forward` `FanOutRead` refusal,
//!   and pre-permit `CommandRequiresExactEpoch` refusal.
//! - `QUERY-02`: overlapping command responder refusal (`RefuseConflict`, direct & gateway)
//!   and single-stale-responder Law 2 preservation.
//! - `QUERY-03` & `QUERY-05`: `Accepted -> Committed` milestone streaming (direct & gateway)
//!   and caller deadline independence while server finishes committing.
//! - `QUERY-04`: `max_replies_per_query` reply-flood abort and `max_concurrent_queries` `QueryCapacity`.
//! - `QUERY-06`: fail-closed pre-send authority checks (`Production`, revoked/expired/mismatched grants,
//!   stale-discovery re-pull), mid-flight grant withdrawal/revocation/expiry, and actor-scoped
//!   `authorize_hosting` + post-execution re-check (`None -> Some(1)` & revocation).
#![allow(
    clippy::unwrap_used,
    reason = "whitebox live mTLS tests assert exact setup and protocol outcomes"
)]

use core::convert::Infallible;
use core::future::{Future, ready};
use core::num::{NonZeroU64, NonZeroUsize};
use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use serde_json::Value;
use tokio::sync::{Notify, mpsc};
use tokio::time::{sleep, timeout};
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, QueryTarget};

use super::super::super::forwarding::{ForwardingConfig, gateway_forward_key};
use super::super::{
    CallOutput, InboundCall, InboundRefusal, Mesh, MeshIdentity, RemoteCallError, RemoteCaller,
    RemoteRefusal, RemoteUncertainty, Responder,
};
use super::{
    BOUND, CALLER, Double, GATEWAY, Meshes, NODE, OTHER, PROTOCOL, await_route_ready,
    await_route_withdrawn, await_two_hop_routes_ready, bound_locator, connecting_to,
    counter_permission, deployment, listening, open, protocol, publish_counter_discovery,
    publish_protocols_discovery,
};
use crate::domain::wire::query::{
    CommittedFraming, DuplicateResponderPolicy, ExpectedEpoch, OperationMutability,
    OwnedResponderAuthority, OwnershipEpoch, QueryCollectionError, QueryLimits, QueryRefusal,
    QueryWireDirective, ResponderGrantRefusal, ResponderIdentity, StreamTermination,
};
use crate::ports::identity::{
    ActorHost, ActorName, AuthorityTime, AuthorizationDenial, AuthorizationRefusal, DeploymentId,
    DeploymentMode, DiscoveryEpoch, EvidenceClaims, ForwardingProvenance, ForwardingSupport,
    HostedActor, HostingGrant, IdentityAssurance, IssuerAuthority, NodeAdvertisement, NodeAid,
    OperationPermission, PrincipalAid, ProofSubject, ProtectionInput, RequestBinding,
    RouteCacheConfig, TenantId, VerificationFailure, VerificationInput,
};
use crate::remote::ConnectionEndpoints;
use crate::remote::{
    AidSignatureRefusal, DEFAULT_MESH_WIRE_LIMITS, Network, TransportBindingProof,
};
use crate::remote_adapter::ExposureReach;
use crate::remote_adapter::envelope;
use crate::remote_adapter::keys::{actor_key, node_key};
use crate::remote_adapter::test_pool::{pooled, steps};
use crate::testing::{SimulatedMeshIdentity, SimulatedProofError, SimulatedResponderGrant};

const SHORT_TIMEOUT: Duration = Duration::from_millis(250);
const SIBLING_PROTOCOL: &str = "SiblingCounter";

fn nz(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("positive usize")
}

fn epoch(value: u64) -> OwnershipEpoch {
    OwnershipEpoch::new(NonZeroU64::new(value).expect("positive epoch"))
}

fn counter_mutability(method: &str) -> Option<OperationMutability> {
    match method {
        "value" => Some(OperationMutability::ReadOnly),
        "increment" | "halt" | "reconfigure" => Some(OperationMutability::Mutating),
        _ => None,
    }
}

fn grant_for(
    node: NodeAid,
    runtime: crate::ports::identity::RuntimeSessionId,
    actor: &str,
    controller_revision: u64,
    expires_at: AuthorityTime,
    authoritative_epoch: Option<OwnershipEpoch>,
) -> SimulatedResponderGrant {
    SimulatedResponderGrant {
        hosting: HostingGrant {
            deployment: deployment(),
            target: HostedActor {
                actor: crate::ports::identity::ScopedActorId {
                    controller: PrincipalAid::from(node.clone()),
                    name: ActorName::try_from(Box::from(actor)).unwrap(),
                },
                placement: ActorHost {
                    node,
                    runtime,
                    generation: 0,
                },
            },
            controller_revision,
            expires_at,
        },
        controller: IssuerAuthority::Active {
            revision: controller_revision,
        },
        authoritative_epoch,
    }
}

#[derive(Clone)]
struct GatedCommitResponder {
    entered: mpsc::Sender<u64>,
    release: Arc<Notify>,
    committed: Arc<AtomicU64>,
}

impl Responder for GatedCommitResponder {
    type Error = Infallible;

    fn required_permission(&self, method: &str) -> Option<OperationPermission> {
        counter_permission(method)
    }

    fn mutability(&self, method: &str) -> Option<OperationMutability> {
        counter_mutability(method)
    }

    async fn respond(&self, call: InboundCall) -> Result<CallOutput, Infallible> {
        let (delta,) = call.arguments::<(u64,)>().unwrap_or((1,));
        let _sent = self.entered.try_send(delta);
        self.release.notified().await;
        let next = self.committed.fetch_add(delta, Ordering::AcqRel) + delta;
        Ok(CallOutput::encode(&next).unwrap())
    }
}

#[derive(Clone)]
struct SimpleEpochResponder {
    value: Arc<AtomicU64>,
}

impl Responder for SimpleEpochResponder {
    type Error = Infallible;

    fn required_permission(&self, method: &str) -> Option<OperationPermission> {
        counter_permission(method)
    }

    fn mutability(&self, method: &str) -> Option<OperationMutability> {
        counter_mutability(method)
    }

    fn respond(&self, call: InboundCall) -> impl Future<Output = Result<CallOutput, Infallible>> {
        let out = if call.method() == "value" {
            self.value.fetch_add(1, Ordering::AcqRel)
        } else {
            let (delta,) = call.arguments::<(u64,)>().unwrap_or((1,));
            self.value.fetch_add(delta, Ordering::AcqRel) + delta
        };
        ready(Ok(CallOutput::encode(&out).unwrap()))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DynamicHostPolicy {
    Epoch(Option<OwnershipEpoch>),
    Revoked,
}

#[derive(Clone)]
struct StatefulAuthorityControl {
    assurance: IdentityAssurance,
    authority_time: Arc<AtomicU64>,
    evidence_expires_at: Arc<AtomicU64>,
    responder_authority: Arc<Mutex<Option<OwnedResponderAuthority>>>,
    responder_authority_calls: Arc<AtomicUsize>,
    withdraw_after_call: Arc<AtomicUsize>,
    actor_hosting: Arc<Mutex<BTreeMap<Box<str>, DynamicHostPolicy>>>,
}

impl StatefulAuthorityControl {
    fn new(assurance: IdentityAssurance) -> Self {
        Self {
            assurance,
            authority_time: Arc::new(AtomicU64::new(10)),
            evidence_expires_at: Arc::new(AtomicU64::new(1_000)),
            responder_authority: Arc::new(Mutex::new(None)),
            responder_authority_calls: Arc::new(AtomicUsize::new(0)),
            withdraw_after_call: Arc::new(AtomicUsize::new(usize::MAX)),
            actor_hosting: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    fn set_authority(&self, authority: Option<OwnedResponderAuthority>) {
        *self.responder_authority.lock().unwrap() = authority;
    }

    fn set_actor_policy(&self, actor: &str, policy: DynamicHostPolicy) {
        self.actor_hosting
            .lock()
            .unwrap()
            .insert(Box::from(actor), policy);
    }
}

struct StatefulIdentity {
    inner: SimulatedMeshIdentity,
    control: StatefulAuthorityControl,
}

impl MeshIdentity for StatefulIdentity {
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
        self.control.assurance
    }

    fn sign_transport_binding(&self, message: &[u8]) -> Result<Bytes, AidSignatureRefusal> {
        self.inner.sign_transport_binding(message)
    }

    fn verify_transport_binding(
        &self,
        proof: &TransportBindingProof,
    ) -> Result<(), AidSignatureRefusal> {
        self.inner.verify_transport_binding(proof)
    }

    fn wire_limits(&self) -> crate::remote::json::Limits {
        DEFAULT_MESH_WIRE_LIMITS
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
        let mut claims = Arc::try_unwrap(self.inner.verify(input).await?)
            .expect("simulated verify returns a fresh Arc");
        if matches!(
            claims.proof,
            crate::ports::identity::ProofEvidence::Reply(_)
                | crate::ports::identity::ProofEvidence::Denial(_)
        ) {
            claims.expires_at =
                AuthorityTime(self.control.evidence_expires_at.load(Ordering::Acquire));
        }
        Ok(Arc::new(claims))
    }

    fn authorize_inbound(
        &self,
        claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        self.inner.authorize_inbound(claims, request)
    }

    fn discovery_epoch(&self) -> DiscoveryEpoch {
        self.inner.discovery_epoch()
    }

    fn authority_time(&self) -> AuthorityTime {
        AuthorityTime(self.control.authority_time.load(Ordering::Acquire))
    }

    fn advertisement_expires_at(&self) -> AuthorityTime {
        self.inner.advertisement_expires_at()
    }

    fn route_cache_config(&self) -> RouteCacheConfig {
        self.inner.route_cache_config()
    }

    fn authorize_advertisement(
        &self,
        advertisement: &NodeAdvertisement,
    ) -> Result<(), AuthorizationRefusal> {
        self.inner.authorize_advertisement(advertisement)
    }

    fn authorize_redirect(&self, from: &NodeAid, to: &NodeAid) -> Result<(), AuthorizationRefusal> {
        self.inner.authorize_redirect(from, to)
    }

    fn query_limits(&self) -> QueryLimits {
        self.inner.query_limits()
    }

    fn authorize_hosting(
        &self,
        binding: &RequestBinding,
        expected_epoch: ExpectedEpoch,
    ) -> Result<Option<OwnershipEpoch>, ResponderGrantRefusal> {
        let policy = self
            .control
            .actor_hosting
            .lock()
            .unwrap()
            .get(binding.scope.actor.name.as_str())
            .copied();
        let current = match policy {
            Some(DynamicHostPolicy::Revoked) => {
                return Err(ResponderGrantRefusal::UnauthorizedHost);
            }
            Some(DynamicHostPolicy::Epoch(epoch_opt)) => epoch_opt,
            None => return self.inner.authorize_hosting(binding, expected_epoch),
        };
        match (expected_epoch, current) {
            (ExpectedEpoch::Any, value) => Ok(value),
            (ExpectedEpoch::Exact(_) | ExpectedEpoch::AtLeast(_), None) => {
                Err(ResponderGrantRefusal::MissingEpoch)
            }
            (expected, Some(value)) if expected.matches(value) => Ok(Some(value)),
            (expected, Some(offered)) => {
                Err(ResponderGrantRefusal::EpochMismatch { expected, offered })
            }
        }
    }

    fn responder_authority(&self, _request: &RequestBinding) -> Option<OwnedResponderAuthority> {
        let call_index = self
            .control
            .responder_authority_calls
            .fetch_add(1, Ordering::AcqRel);
        if call_index >= self.control.withdraw_after_call.load(Ordering::Acquire) {
            return None;
        }
        self.control.responder_authority.lock().unwrap().clone()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query01_admit_rejects_forged_mutating_reads_gateway_rejects_fan_out_and_at_least_fails_fast()
 {
    timeout(BOUND, async {
        let meshes = Meshes::open(|identity| identity).await;

        // 1. Forged Read and FanOutRead directives on mutating `&mut self`, `stop`, and `administer`
        //    are rejected at admission with exact `InboundRefusal::QueryKindMismatch`.
        for (method, permission, directive, expected_refusal) in [
            (
                "increment",
                OperationPermission::Send,
                QueryWireDirective::Read {
                    expected_epoch: ExpectedEpoch::Any,
                },
                QueryRefusal::MutatingReadForbidden,
            ),
            (
                "increment",
                OperationPermission::Send,
                QueryWireDirective::FanOutRead {
                    expected_epoch: ExpectedEpoch::Any,
                },
                QueryRefusal::MutatingFanOutForbidden,
            ),
            (
                "halt",
                OperationPermission::Stop,
                QueryWireDirective::Read {
                    expected_epoch: ExpectedEpoch::Any,
                },
                QueryRefusal::MutatingReadForbidden,
            ),
            (
                "reconfigure",
                OperationPermission::Administer,
                QueryWireDirective::FanOutRead {
                    expected_epoch: ExpectedEpoch::Any,
                },
                QueryRefusal::MutatingFanOutForbidden,
            ),
        ] {
            let mut binding = meshes.binding(NODE, method);
            binding.scope.operation.permission = permission;
            let protected =
                envelope::encode_request_with_directive(&binding, directive, &(1_u64,)).unwrap();
            let sealed = meshes
                .caller
                .seal(protected, ProofSubject::Request(&binding))
                .await
                .unwrap();
            let admitted = meshes
                .host
                .admit_with_mutability(
                    &sealed.protected,
                    &sealed.proof,
                    &protocol(),
                    counter_permission,
                    counter_mutability,
                )
                .await;
            assert!(
                matches!(admitted, Err(InboundRefusal::QueryKindMismatch(refusal)) if refusal == expected_refusal),
                "expected QueryKindMismatch({expected_refusal:?}) for {method}, got {admitted:?}"
            );
        }

        // Control: `&self` `value` with `Read` directive admits cleanly.
        let read_binding = meshes.binding(NODE, "value");
        let read_protected = envelope::encode_request_with_directive(
            &read_binding,
            QueryWireDirective::Read {
                expected_epoch: ExpectedEpoch::Any,
            },
            &(),
        )
        .unwrap();
        let read_sealed = meshes
            .caller
            .seal(read_protected, ProofSubject::Request(&read_binding))
            .await
            .unwrap();
        let read_admitted = meshes
            .host
            .admit_with_mutability(
                &read_sealed.protected,
                &read_sealed.proof,
                &protocol(),
                counter_permission,
                counter_mutability,
            )
            .await;
        assert!(
            matches!(read_admitted, Ok(super::super::Admission::Call { .. })),
            "valid Read on `&self` method must admit: {read_admitted:?}"
        );

        assert_at_least_fails_fast_pre_permit(&meshes.caller).await;
        assert_gateway_rejects_forged_fan_out_read().await;
        meshes.close().await;
    })
    .await
    .unwrap();
}

async fn assert_at_least_fails_fast_pre_permit(caller: &Arc<Mesh<Double>>) {
    let unlinked_caller = RemoteCaller::new(pooled(caller), OTHER.parse().unwrap(), PROTOCOL)
        .with_expected_epoch(ExpectedEpoch::AtLeast(epoch(2)));
    let at_least_err = unlinked_caller.call::<_, u64>("increment", (1_u64,)).await;
    assert!(
        matches!(
            at_least_err,
            Err(RemoteCallError::Refused(RemoteRefusal::Query(
                QueryRefusal::CommandRequiresExactEpoch
            )))
        ),
        "Command + AtLeast must fail fast pre-permit: {at_least_err:?}"
    );
}

async fn send_forged_fan_out_over_gateway(
    caller: &Arc<Mesh<Double>>,
    gateway: &Arc<Mesh<Double>>,
    target: &Arc<Mesh<Double>>,
    gw_fwd_key: String,
) {
    let fwd_binding = steps(
        caller,
        &RemoteCaller::new(pooled(caller), NODE.parse().unwrap(), PROTOCOL),
    )
    .binding(
        "value",
        OperationPermission::Send,
        ActorHost {
            node: NODE.parse().unwrap(),
            runtime: target.runtime.clone(),
            generation: 0,
        },
        Some(ForwardingProvenance::single_hop(
            GATEWAY.parse().unwrap(),
            gateway.runtime.clone(),
        )),
    )
    .unwrap();
    let fan_out_bytes = envelope::encode_request_with_directive(
        &fwd_binding,
        QueryWireDirective::FanOutRead {
            expected_epoch: ExpectedEpoch::Any,
        },
        &(),
    )
    .unwrap();
    let sealed_fan_out = caller
        .seal(fan_out_bytes, ProofSubject::Request(&fwd_binding))
        .await
        .unwrap();
    let replies = caller
        .session
        .native()
        .get(gw_fwd_key)
        .payload(sealed_fan_out.protected)
        .attachment(sealed_fan_out.proof.into_vec())
        .target(QueryTarget::BestMatching)
        .consolidation(ConsolidationMode::None)
        .congestion_control(CongestionControl::Drop)
        .timeout(SHORT_TIMEOUT)
        .await
        .unwrap();
    assert!(
        replies.recv_async().await.is_err(),
        "gateway /forward must drop FanOutRead unanswered"
    );
}

async fn assert_gateway_rejects_forged_fan_out_read() {
    let target = open(NODE, listening(), |d| d).await;
    let target_addr = bound_locator(&target).await;
    let gw_net = Network::peer(
        Some(ConnectionEndpoints::new(vec!["localhost:0".to_owned()])),
        Some(ConnectionEndpoints::new(vec![target_addr])),
    );
    let gateway = open(GATEWAY, gw_net, |d| d).await;
    let gw_addr = bound_locator(&gateway).await;
    let caller = open(CALLER, connecting_to(gw_addr), |d| d).await;
    run_gateway_fan_out_rejection_check(&caller, &gateway, &target).await;
    caller.close().await.unwrap();
    gateway.close().await.unwrap();
    target.close().await.unwrap();
}

async fn run_gateway_fan_out_rejection_check(
    caller: &Arc<Mesh<Double>>,
    gateway: &Arc<Mesh<Double>>,
    target: &Arc<Mesh<Double>>,
) {
    let target_calls = Arc::new(AtomicU64::new(0));
    let target_exp = target
        .expose(
            PROTOCOL,
            ExposureReach::Cluster,
            SimpleEpochResponder {
                value: Arc::clone(&target_calls),
            },
        )
        .await
        .unwrap();
    let _target_disc = publish_counter_discovery(target, ForwardingSupport::Disabled).await;
    let _gw_disc = publish_counter_discovery(gateway, ForwardingSupport::Enabled).await;
    let gw_exps = gateway
        .expose_gateway(ForwardingConfig::standard())
        .await
        .unwrap();
    await_two_hop_routes_ready(caller, gateway, target).await;
    let gw_fwd_key = String::from(gateway_forward_key(&GATEWAY.parse().unwrap()).unwrap());

    send_forged_fan_out_over_gateway(caller, gateway, target, gw_fwd_key).await;
    assert_eq!(target_calls.load(Ordering::Acquire), 0);

    for exp in gw_exps {
        exp.withdraw().await.unwrap();
    }
    target_exp.withdraw().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn query03_and_05_milestones_direct_and_gateway_and_caller_deadline_vs_server_commit() {
    timeout(BOUND, async {
        let host = open(NODE, listening(), |d| Double {
            inner: d.inner.with_hosting_epoch(epoch(4)),
            ..d
        })
        .await;
        let host_addr = bound_locator(&host).await;
        let gw_net = Network::peer(
            Some(ConnectionEndpoints::new(vec!["localhost:0".to_owned()])),
            Some(ConnectionEndpoints::new(vec![host_addr.clone()])),
        );
        let gateway = open(GATEWAY, gw_net, |d| d).await;
        let gw_addr = bound_locator(&gateway).await;
        let caller_direct = open(CALLER, connecting_to(host_addr), |d| {
            let grant = grant_for(
                NODE.parse().unwrap(),
                host.runtime.clone(),
                PROTOCOL,
                1,
                AuthorityTime(1_000),
                Some(epoch(4)),
            );
            Double {
                inner: d.inner.with_responder_grant(grant),
                ..d
            }
        })
        .await;
        let caller_gw = open(CALLER, connecting_to(gw_addr), |d| {
            let grant = grant_for(
                NODE.parse().unwrap(),
                host.runtime.clone(),
                PROTOCOL,
                1,
                AuthorityTime(1_000),
                Some(epoch(4)),
            );
            Double {
                inner: d.inner.with_responder_grant(grant),
                ..d
            }
        })
        .await;

        let (entered_tx, mut entered_rx) = mpsc::channel(8);
        let release = Arc::new(Notify::new());
        let committed = Arc::new(AtomicU64::new(0));
        let host_exp = host
            .expose(
                PROTOCOL,
                ExposureReach::Cluster,
                GatedCommitResponder {
                    entered: entered_tx,
                    release: Arc::clone(&release),
                    committed: Arc::clone(&committed),
                },
            )
            .await
            .unwrap();
        let _host_disc = publish_counter_discovery(&host, ForwardingSupport::Disabled).await;
        let _gw_disc = publish_counter_discovery(&gateway, ForwardingSupport::Enabled).await;
        let gw_exps = gateway
            .expose_gateway(ForwardingConfig::standard())
            .await
            .unwrap();

        let route_str = String::from(actor_key(&NODE.parse().unwrap(), PROTOCOL).unwrap());
        let node_disc = String::from(node_key(&NODE.parse().unwrap()).unwrap());
        await_route_ready(caller_direct.session.native(), &node_disc).await;
        await_route_ready(caller_direct.session.native(), &route_str).await;
        await_two_hop_routes_ready(&caller_gw, &gateway, &host).await;

        assert_direct_milestones_and_timeout(&caller_direct, &mut entered_rx, &release, &committed)
            .await;
        assert_gateway_milestones_and_timeout(&caller_gw, &mut entered_rx, &release, &committed)
            .await;

        for exp in gw_exps {
            exp.withdraw().await.unwrap();
        }
        host_exp.withdraw().await.unwrap();
        caller_direct.close().await.unwrap();
        caller_gw.close().await.unwrap();
        gateway.close().await.unwrap();
        host.close().await.unwrap();
    })
    .await
    .unwrap();
}

async fn assert_direct_milestones_and_timeout(
    caller_direct: &Arc<Mesh<Double>>,
    entered_rx: &mut mpsc::Receiver<u64>,
    release: &Arc<Notify>,
    committed: &Arc<AtomicU64>,
) {
    assert_direct_milestone_round_trip(caller_direct, entered_rx, release, committed).await;
    assert_direct_deadline_after_accepted(caller_direct, entered_rx, release, committed).await;
}

async fn assert_direct_milestone_round_trip(
    caller_direct: &Arc<Mesh<Double>>,
    entered_rx: &mut mpsc::Receiver<u64>,
    release: &Arc<Notify>,
    committed: &Arc<AtomicU64>,
) {
    let direct_ref = RemoteCaller::new(pooled(caller_direct), NODE.parse().unwrap(), PROTOCOL)
        .with_expected_epoch(ExpectedEpoch::Exact(epoch(4)));
    let direct_task = tokio::spawn(async move {
        direct_ref
            .call_command_with_milestones::<_, u64>("increment", (5_u64,))
            .await
    });
    assert_eq!(entered_rx.recv().await, Some(5));
    assert_eq!(committed.load(Ordering::Acquire), 0);
    release.notify_one();
    let direct_outcome = direct_task.await.unwrap().unwrap();
    assert_eq!(direct_outcome.output, 5);
    assert_eq!(direct_outcome.responder.epoch, Some(epoch(4)));
    assert_eq!(
        direct_outcome.accepted.as_ref().map(|m| m.responder.epoch),
        Some(Some(epoch(4)))
    );
}

async fn assert_direct_deadline_after_accepted(
    caller_direct: &Arc<Mesh<Double>>,
    entered_rx: &mut mpsc::Receiver<u64>,
    release: &Arc<Notify>,
    committed: &Arc<AtomicU64>,
) {
    let timed_ref = RemoteCaller::new(pooled(caller_direct), NODE.parse().unwrap(), PROTOCOL)
        .with_expected_epoch(ExpectedEpoch::Exact(epoch(4)))
        .with_timeout(SHORT_TIMEOUT);
    let timed_task = tokio::spawn(async move {
        timed_ref
            .call_command_with_milestones::<_, u64>("increment", (7_u64,))
            .await
    });
    assert_eq!(entered_rx.recv().await, Some(7));
    let timed_outcome = timed_task.await.unwrap();
    assert!(
        matches!(
            timed_outcome,
            Err(RemoteCallError::Uncertain(
                RemoteUncertainty::IncompleteStream {
                    ref accepted,
                    termination: StreamTermination::DeadlineExpired
                }
            )) if accepted.responder.epoch == Some(epoch(4))
        ),
        "caller timeout after Accepted must conserve Accepted milestone: {timed_outcome:?}"
    );
    release.notify_one();
    timeout(Duration::from_secs(2), async {
        while committed.load(Ordering::Acquire) < 12 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(committed.load(Ordering::Acquire), 12);
}

async fn assert_gateway_milestones_and_timeout(
    caller_gw: &Arc<Mesh<Double>>,
    entered_rx: &mut mpsc::Receiver<u64>,
    release: &Arc<Notify>,
    committed: &Arc<AtomicU64>,
) {
    // 3. Gateway (C -> G -> T) Accepted -> Committed milestone delivery.
    let gw_ref = RemoteCaller::new(pooled(caller_gw), NODE.parse().unwrap(), PROTOCOL)
        .via(GATEWAY.parse().unwrap())
        .with_expected_epoch(ExpectedEpoch::Exact(epoch(4)));
    let gw_task = tokio::spawn(async move {
        gw_ref
            .call_command_with_milestones::<_, u64>("increment", (8_u64,))
            .await
    });
    assert_eq!(entered_rx.recv().await, Some(8));
    release.notify_one();
    let gw_outcome = gw_task.await.unwrap().unwrap();
    assert_eq!(gw_outcome.output, 20);
    assert!(gw_outcome.accepted.is_some());

    // 4. Gateway caller deadline expires AFTER Accepted while server commits 20 + 3 = 23.
    let gw_timed = RemoteCaller::new(pooled(caller_gw), NODE.parse().unwrap(), PROTOCOL)
        .via(GATEWAY.parse().unwrap())
        .with_expected_epoch(ExpectedEpoch::Exact(epoch(4)))
        .with_timeout(SHORT_TIMEOUT);
    let gw_timed_task = tokio::spawn(async move {
        gw_timed
            .call_command_with_milestones::<_, u64>("increment", (3_u64,))
            .await
    });
    assert_eq!(entered_rx.recv().await, Some(3));
    let gw_timed_out = gw_timed_task.await.unwrap();
    assert!(
        matches!(
            gw_timed_out,
            Err(RemoteCallError::Uncertain(
                RemoteUncertainty::IncompleteStream {
                    termination: StreamTermination::DeadlineExpired,
                    ..
                }
            ))
        ),
        "gateway timeout after Accepted must preserve IncompleteStream: {gw_timed_out:?}"
    );
    release.notify_one();
    timeout(Duration::from_secs(2), async {
        while committed.load(Ordering::Acquire) < 23 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(committed.load(Ordering::Acquire), 23);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn query02_and_04_overlapping_responders_single_stale_law2_reply_flood_and_concurrency_cap() {
    timeout(BOUND, async {
        let host = open(NODE, listening(), |d| d).await;
        let host_addr = bound_locator(&host).await;
        let gw_net = Network::peer(
            Some(ConnectionEndpoints::new(vec!["localhost:0".to_owned()])),
            Some(ConnectionEndpoints::new(vec![host_addr.clone()])),
        );
        let gateway = open(GATEWAY, gw_net, |d| d).await;
        let gw_addr = bound_locator(&gateway).await;

        let caller_limits = QueryLimits {
            max_concurrent_queries: nz(1),
            max_replies_per_query: nz(2),
            max_fan_out_responders: nz(4),
        };
        let caller = open(CALLER, connecting_to(host_addr), |d| {
            let grant = grant_for(
                NODE.parse().unwrap(),
                host.runtime.clone(),
                PROTOCOL,
                1,
                AuthorityTime(1_000),
                Some(epoch(5)),
            );
            Double {
                inner: d
                    .inner
                    .with_query_limits(caller_limits)
                    .with_responder_grant(grant),
                ..d
            }
        })
        .await;
        let caller_gw = open(CALLER, connecting_to(gw_addr), |d| {
            let grant = grant_for(
                NODE.parse().unwrap(),
                host.runtime.clone(),
                PROTOCOL,
                1,
                AuthorityTime(1_000),
                Some(epoch(5)),
            );
            Double {
                inner: d.inner.with_responder_grant(grant),
                ..d
            }
        })
        .await;

        let _host_disc = publish_counter_discovery(&host, ForwardingSupport::Disabled).await;
        let _gw_disc = publish_counter_discovery(&gateway, ForwardingSupport::Enabled).await;
        let gw_exps = gateway
            .expose_gateway(ForwardingConfig::standard())
            .await
            .unwrap();

        let route = actor_key(&NODE.parse().unwrap(), PROTOCOL).unwrap();
        let route_str = route.as_str().to_owned();
        let node_disc = String::from(node_key(&NODE.parse().unwrap()).unwrap());
        let queryable = host
            .session
            .native()
            .declare_queryable(route_str.clone())
            .await
            .unwrap();
        await_route_ready(caller.session.native(), &node_disc).await;
        await_route_ready(caller.session.native(), &route_str).await;
        await_two_hop_routes_ready(&caller_gw, &gateway, &host).await;

        let (hold_entered_tx, mut hold_entered_rx) = mpsc::channel(2);
        let hold_release = Arc::new(Notify::new());
        let server_task = tokio::spawn(drive_query02_and_04_responder(
            Arc::clone(&host),
            queryable,
            hold_entered_tx,
            Arc::clone(&hold_release),
        ));

        assert_query02_and_04_assertions(&caller, &caller_gw, &mut hold_entered_rx, &hold_release)
            .await;

        server_task.await.unwrap();
        for exp in gw_exps {
            exp.withdraw().await.unwrap();
        }
        caller.close().await.unwrap();
        caller_gw.close().await.unwrap();
        gateway.close().await.unwrap();
        host.close().await.unwrap();
    })
    .await
    .unwrap();
}

async fn send_signed_committed(
    host: &Mesh<Double>,
    query: &zenoh::query::Query,
    binding: &RequestBinding,
    responder: &ResponderIdentity,
    value: u64,
) {
    let bytes = envelope::encode_committed_reply(
        binding,
        responder,
        CommittedFraming::Explicit,
        &Value::from(value),
    )
    .unwrap();
    let sealed = host
        .seal(bytes, ProofSubject::Reply(binding))
        .await
        .unwrap();
    drop(
        query
            .reply(query.key_expr().clone(), sealed.protected)
            .attachment(sealed.proof.into_vec())
            .await,
    );
}

async fn drive_query02_and_04_responder(
    responder_host: Arc<Mesh<Double>>,
    queryable: zenoh::query::Queryable<zenoh::handlers::FifoChannelHandler<zenoh::query::Query>>,
    hold_entered_tx: mpsc::Sender<()>,
    hold_release_task: Arc<Notify>,
) {
    // Queries 1 & 2: Direct and Gateway RefuseConflict with 2 distinct verified responders.
    for (v1, v2) in [(1_u64, 2_u64), (10_u64, 20_u64)] {
        let q = queryable.recv_async().await.unwrap();
        let req = envelope::decode_request(&q.payload().unwrap().to_bytes()).unwrap();
        let honest = ResponderIdentity {
            host: req.binding.target.clone(),
            epoch: Some(epoch(5)),
        };
        let stale = ResponderIdentity {
            host: req.binding.target.clone(),
            epoch: Some(epoch(4)),
        };
        send_signed_committed(&responder_host, &q, &req.binding, &honest, v1).await;
        send_signed_committed(&responder_host, &q, &req.binding, &stale, v2).await;
        drop(q);
    }

    // Query 3: Single stale responder under RefuseConflict -> preserves exact EpochMismatch!
    let q3 = queryable.recv_async().await.unwrap();
    let req3 = envelope::decode_request(&q3.payload().unwrap().to_bytes()).unwrap();
    let only_stale = ResponderIdentity {
        host: req3.binding.target.clone(),
        epoch: Some(epoch(4)),
    };
    send_signed_committed(&responder_host, &q3, &req3.binding, &only_stale, 30).await;
    drop(q3);

    // Query 4: Reply flood (3 bad replies against max_replies_per_query = 2) -> ReplyLimitExceeded.
    let q4 = queryable.recv_async().await.unwrap();
    for _ in 0..3 {
        drop(
            q4.reply(q4.key_expr().clone(), b"{}".to_vec())
                .attachment(b"bad-proof".to_vec())
                .await,
        );
    }
    drop(q4);

    // Query 5: Hold open so 2nd concurrent call hits max_concurrent_queries = 1 (QueryCapacity).
    let q5 = queryable.recv_async().await.unwrap();
    let req5 = envelope::decode_request(&q5.payload().unwrap().to_bytes()).unwrap();
    hold_entered_tx.try_send(()).unwrap();
    hold_release_task.notified().await;
    let honest5 = ResponderIdentity {
        host: req5.binding.target.clone(),
        epoch: Some(epoch(5)),
    };
    send_signed_committed(&responder_host, &q5, &req5.binding, &honest5, 55).await;
    drop(q5);
    queryable.undeclare().await.unwrap();
}

async fn assert_query02_and_04_assertions(
    caller: &Arc<Mesh<Double>>,
    caller_gw: &Arc<Mesh<Double>>,
    hold_entered_rx: &mut mpsc::Receiver<()>,
    hold_release: &Arc<Notify>,
) {
    assert_query02_conflicts(caller, caller_gw).await;
    assert_query04_flood_and_capacity(caller, hold_entered_rx, hold_release).await;
}

async fn assert_query02_conflicts(caller: &Arc<Mesh<Double>>, caller_gw: &Arc<Mesh<Double>>) {
    let direct_conflict_caller = RemoteCaller::new(pooled(caller), NODE.parse().unwrap(), PROTOCOL)
        .with_duplicate_responder_policy(DuplicateResponderPolicy::RefuseConflict)
        .with_expected_epoch(ExpectedEpoch::Exact(epoch(5)));
    let direct_conflict = direct_conflict_caller
        .call::<_, u64>("increment", (1_u64,))
        .await;
    assert!(
        matches!(
            direct_conflict,
            Err(RemoteCallError::Uncertain(
                RemoteUncertainty::QueryProtocol(QueryCollectionError::DuplicateResponder)
            ))
        ),
        "direct overlapping responder under RefuseConflict must abort DuplicateResponder: {direct_conflict:?}"
    );

    let gw_conflict_caller = RemoteCaller::new(pooled(caller_gw), NODE.parse().unwrap(), PROTOCOL)
        .via(GATEWAY.parse().unwrap())
        .with_duplicate_responder_policy(DuplicateResponderPolicy::RefuseConflict)
        .with_expected_epoch(ExpectedEpoch::Exact(epoch(5)));
    let gw_conflict = gw_conflict_caller
        .call::<_, u64>("increment", (1_u64,))
        .await;
    assert!(
        matches!(
            gw_conflict,
            Err(RemoteCallError::Uncertain(
                RemoteUncertainty::QueryProtocol(QueryCollectionError::DuplicateResponder)
            ))
        ),
        "gateway overlapping responder under RefuseConflict must abort DuplicateResponder: {gw_conflict:?}"
    );

    let single_stale = direct_conflict_caller
        .call::<_, u64>("increment", (1_u64,))
        .await;
    assert!(
        matches!(
            single_stale,
            Err(RemoteCallError::Uncertain(
                RemoteUncertainty::ResponderGrant(ResponderGrantRefusal::EpochMismatch {
                    expected: ExpectedEpoch::Exact(exp),
                    offered,
                })
            )) if exp == epoch(5) && offered == epoch(4)
        ),
        "single stale responder must conserve exact EpochMismatch: {single_stale:?}"
    );
}

async fn assert_query04_flood_and_capacity(
    caller: &Arc<Mesh<Double>>,
    hold_entered_rx: &mut mpsc::Receiver<()>,
    hold_release: &Arc<Notify>,
) {
    let flood_err = RemoteCaller::new(pooled(caller), NODE.parse().unwrap(), PROTOCOL)
        .with_expected_epoch(ExpectedEpoch::Exact(epoch(5)))
        .call::<_, u64>("increment", (1_u64,))
        .await;
    assert!(
        matches!(
            flood_err,
            Err(RemoteCallError::Uncertain(
                RemoteUncertainty::QueryProtocol(QueryCollectionError::ReplyLimitExceeded)
            ))
        ),
        "reply flood exceeding max_replies_per_query must abort ReplyLimitExceeded: {flood_err:?}"
    );

    let held_caller = RemoteCaller::new(pooled(caller), NODE.parse().unwrap(), PROTOCOL)
        .with_expected_epoch(ExpectedEpoch::Exact(epoch(5)));
    let held_task =
        tokio::spawn(async move { held_caller.call::<_, u64>("increment", (1_u64,)).await });
    hold_entered_rx.recv().await.unwrap();
    let overflow_err = RemoteCaller::new(pooled(caller), NODE.parse().unwrap(), PROTOCOL)
        .with_expected_epoch(ExpectedEpoch::Exact(epoch(5)))
        .call::<_, u64>("increment", (1_u64,))
        .await;
    assert!(
        matches!(
            overflow_err,
            Err(RemoteCallError::Refused(RemoteRefusal::QueryCapacity))
        ),
        "exceeding max_concurrent_queries must refuse pre-send with QueryCapacity: {overflow_err:?}"
    );
    hold_release.notify_one();
    assert_eq!(held_task.await.unwrap().unwrap(), 55);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn query06_pre_send_fail_closed_stale_discovery_mid_flight_revocation_and_actor_scoped_hosting()
 {
    timeout(BOUND, async {
        // 1. Host with actor-scoped epochs: Counter -> epoch 3, SiblingCounter -> epoch 9.
        let host_control = StatefulAuthorityControl::new(IdentityAssurance::SimulatedTestOnly);
        host_control.set_actor_policy(PROTOCOL, DynamicHostPolicy::Epoch(Some(epoch(3))));
        host_control.set_actor_policy(SIBLING_PROTOCOL, DynamicHostPolicy::Epoch(Some(epoch(9))));
        let host_mesh = Arc::new(
            Mesh::open(
                StatefulIdentity {
                    inner: SimulatedMeshIdentity::new(
                        NODE.parse().unwrap(),
                        deployment(),
                        listening(),
                        7,
                    )
                    .with_discovery_epoch(DiscoveryEpoch::Fenced(NonZeroU64::new(2).unwrap()))
                    .deny("halt"),
                    control: host_control.clone(),
                },
                DeploymentMode::ExplicitTest,
            )
            .await
            .unwrap(),
        );
        let host_addr = bound_locator(&host_mesh).await;
        let counter_calls = Arc::new(AtomicU64::new(0));
        let sibling_calls = Arc::new(AtomicU64::new(0));
        let exp_counter = host_mesh
            .expose(
                PROTOCOL,
                ExposureReach::Cluster,
                SimpleEpochResponder {
                    value: Arc::clone(&counter_calls),
                },
            )
            .await
            .unwrap();
        let exp_sibling = host_mesh
            .expose(
                SIBLING_PROTOCOL,
                ExposureReach::Cluster,
                SimpleEpochResponder {
                    value: Arc::clone(&sibling_calls),
                },
            )
            .await
            .unwrap();
        let _host_disc = publish_protocols_discovery(
            &host_mesh,
            &[PROTOCOL, SIBLING_PROTOCOL],
            ForwardingSupport::Disabled,
        )
        .await;

        let node_disc = String::from(node_key(&NODE.parse().unwrap()).unwrap());
        let counter_route = String::from(actor_key(&NODE.parse().unwrap(), PROTOCOL).unwrap());
        let sibling_route =
            String::from(actor_key(&NODE.parse().unwrap(), SIBLING_PROTOCOL).unwrap());
        assert_production_and_stale_discovery_pre_send(
            &host_mesh,
            &host_addr,
            &node_disc,
            &counter_route,
            &counter_calls,
        )
        .await;
        assert_volatile_grant_and_hosting_lifecycle(&node_disc, &counter_route, &sibling_route)
            .await;

        exp_counter.withdraw().await.unwrap();
        exp_sibling.withdraw().await.unwrap();
        host_mesh.close().await.unwrap();
    })
    .await
    .unwrap();
}

async fn assert_production_and_stale_discovery_pre_send(
    host_mesh: &Arc<Mesh<StatefulIdentity>>,
    host_addr: &str,
    node_disc: &str,
    counter_route: &str,
    counter_calls: &Arc<AtomicU64>,
) {
    let prod_control = StatefulAuthorityControl::new(IdentityAssurance::Cryptographic);
    let prod_caller = Arc::new(
        Mesh::open(
            StatefulIdentity {
                inner: SimulatedMeshIdentity::new(
                    CALLER.parse().unwrap(),
                    deployment(),
                    connecting_to(host_addr.to_owned()),
                    7,
                ),
                control: prod_control.clone(),
            },
            DeploymentMode::Production,
        )
        .await
        .unwrap(),
    );
    await_route_ready(prod_caller.session.native(), node_disc).await;
    await_route_ready(prod_caller.session.native(), counter_route).await;

    let prod_none_err = RemoteCaller::new(pooled(&prod_caller), NODE.parse().unwrap(), PROTOCOL)
        .call::<_, u64>("increment", (1_u64,))
        .await;
    assert!(
        matches!(
            prod_none_err,
            Err(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
                ResponderGrantRefusal::UnauthorizedHost
            )))
        ),
        "Production responder_authority == None must refuse pre-send: {prod_none_err:?}"
    );
    assert_eq!(counter_calls.load(Ordering::Acquire), 0);

    let valid_counter_grant = grant_for(
        NODE.parse().unwrap(),
        host_mesh.runtime.clone(),
        PROTOCOL,
        1,
        AuthorityTime(1_000),
        Some(epoch(3)),
    );
    prod_control.set_authority(Some(OwnedResponderAuthority {
        hosting: valid_counter_grant.hosting,
        controller: valid_counter_grant.controller,
        authoritative_epoch: Some(epoch(3)),
    }));
    let stale_disc_err = RemoteCaller::new(pooled(&prod_caller), NODE.parse().unwrap(), PROTOCOL)
        .call::<_, u64>("increment", (1_u64,))
        .await;
    assert!(
        matches!(
            stale_disc_err,
            Err(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
                ResponderGrantRefusal::EpochMismatch {
                    expected: ExpectedEpoch::AtLeast(exp),
                    offered,
                }
            ))) if exp == epoch(3) && offered == epoch(2)
        ),
        "stale discovery epoch after 1 re-pull must fail closed pre-send: {stale_disc_err:?}"
    );
    assert_eq!(counter_calls.load(Ordering::Acquire), 0);
    prod_caller.close().await.unwrap();
}

async fn open_stateful_caller(
    host_addr: String,
    control: StatefulAuthorityControl,
    routes: &[&str],
) -> Arc<Mesh<StatefulIdentity>> {
    let caller = Arc::new(
        Mesh::open(
            StatefulIdentity {
                inner: SimulatedMeshIdentity::new(
                    CALLER.parse().unwrap(),
                    deployment(),
                    connecting_to(host_addr),
                    7,
                ),
                control,
            },
            DeploymentMode::ExplicitTest,
        )
        .await
        .unwrap(),
    );
    for route in routes {
        await_route_ready(caller.session.native(), route).await;
    }
    caller
}

async fn assert_volatile_grant_and_hosting_lifecycle(
    node_disc: &str,
    counter_route: &str,
    sibling_route: &str,
) {
    let volatile_host_control = StatefulAuthorityControl::new(IdentityAssurance::SimulatedTestOnly);
    volatile_host_control.set_actor_policy(PROTOCOL, DynamicHostPolicy::Epoch(Some(epoch(3))));
    volatile_host_control
        .set_actor_policy(SIBLING_PROTOCOL, DynamicHostPolicy::Epoch(Some(epoch(9))));
    let vhost = Arc::new(
        Mesh::open(
            StatefulIdentity {
                inner: SimulatedMeshIdentity::new(
                    NODE.parse().unwrap(),
                    deployment(),
                    listening(),
                    7,
                )
                .deny("halt"),
                control: volatile_host_control.clone(),
            },
            DeploymentMode::ExplicitTest,
        )
        .await
        .unwrap(),
    );
    let vhost_addr = bound_locator(&vhost).await;
    let vcounter_calls = Arc::new(AtomicU64::new(0));
    let vsibling_calls = Arc::new(AtomicU64::new(0));
    let vexp_c = vhost
        .expose(
            PROTOCOL,
            ExposureReach::Cluster,
            SimpleEpochResponder {
                value: Arc::clone(&vcounter_calls),
            },
        )
        .await
        .unwrap();
    let vexp_s = vhost
        .expose(
            SIBLING_PROTOCOL,
            ExposureReach::Cluster,
            SimpleEpochResponder {
                value: Arc::clone(&vsibling_calls),
            },
        )
        .await
        .unwrap();
    let _vdisc = publish_protocols_discovery(
        &vhost,
        &[PROTOCOL, SIBLING_PROTOCOL],
        ForwardingSupport::Disabled,
    )
    .await;

    let vcaller_control = StatefulAuthorityControl::new(IdentityAssurance::SimulatedTestOnly);
    let vcaller = open_stateful_caller(
        vhost_addr,
        vcaller_control.clone(),
        &[node_disc, counter_route, sibling_route],
    )
    .await;

    let base_grant = grant_for(
        NODE.parse().unwrap(),
        vhost.runtime.clone(),
        PROTOCOL,
        1,
        AuthorityTime(1_000),
        Some(epoch(3)),
    );
    assert_local_pre_send_grant_refusals(&vcaller, &vcaller_control, &base_grant, &vcounter_calls)
        .await;
    assert_actor_scoped_and_mid_flight_revocation(&vhost, &vcaller, &vcaller_control, &base_grant)
        .await;
    assert_admit_revocation_and_mid_call_transition(
        &vhost,
        &volatile_host_control,
        &vcaller,
        &vcaller_control,
        vexp_c,
        counter_route,
    )
    .await;

    vexp_s.withdraw().await.unwrap();
    vcaller.close().await.unwrap();
    vhost.close().await.unwrap();
}

async fn assert_local_pre_send_grant_refusals(
    vcaller: &Arc<Mesh<StatefulIdentity>>,
    vcaller_control: &StatefulAuthorityControl,
    base_grant: &SimulatedResponderGrant,
    vcounter_calls: &Arc<AtomicU64>,
) {
    vcaller_control.set_authority(Some(OwnedResponderAuthority {
        hosting: base_grant.hosting.clone(),
        controller: IssuerAuthority::Revoked,
        authoritative_epoch: Some(epoch(3)),
    }));
    assert!(matches!(
        RemoteCaller::new(pooled(vcaller), NODE.parse().unwrap(), PROTOCOL)
            .call::<_, u64>("increment", (1_u64,))
            .await,
        Err(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
            ResponderGrantRefusal::UnauthorizedHost
        )))
    ));

    let mut expired_hosting = base_grant.hosting.clone();
    expired_hosting.expires_at = AuthorityTime(10);
    vcaller_control.set_authority(Some(OwnedResponderAuthority {
        hosting: expired_hosting,
        controller: base_grant.controller,
        authoritative_epoch: Some(epoch(3)),
    }));
    assert!(matches!(
        RemoteCaller::new(pooled(vcaller), NODE.parse().unwrap(), PROTOCOL)
            .call::<_, u64>("increment", (1_u64,))
            .await,
        Err(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
            ResponderGrantRefusal::GrantExpired
        )))
    ));

    vcaller_control.set_authority(Some(OwnedResponderAuthority {
        hosting: base_grant.hosting.clone(),
        controller: IssuerAuthority::Active { revision: 2 },
        authoritative_epoch: Some(epoch(3)),
    }));
    assert!(matches!(
        RemoteCaller::new(pooled(vcaller), NODE.parse().unwrap(), PROTOCOL)
            .call::<_, u64>("increment", (1_u64,))
            .await,
        Err(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
            ResponderGrantRefusal::StaleControllerRevision
        )))
    ));

    vcaller_control.set_authority(Some(OwnedResponderAuthority {
        hosting: base_grant.hosting.clone(),
        controller: base_grant.controller,
        authoritative_epoch: None,
    }));
    assert!(matches!(
        RemoteCaller::new(pooled(vcaller), NODE.parse().unwrap(), PROTOCOL)
            .with_expected_epoch(ExpectedEpoch::Exact(epoch(3)))
            .call::<_, u64>("increment", (1_u64,))
            .await,
        Err(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
            ResponderGrantRefusal::MissingEpoch
        )))
    ));
    assert_eq!(vcounter_calls.load(Ordering::Acquire), 0);
}

async fn assert_actor_scoped_and_mid_flight_revocation(
    vhost: &Arc<Mesh<StatefulIdentity>>,
    vcaller: &Arc<Mesh<StatefulIdentity>>,
    vcaller_control: &StatefulAuthorityControl,
    base_grant: &SimulatedResponderGrant,
) {
    vcaller_control.set_authority(Some(OwnedResponderAuthority {
        hosting: base_grant.hosting.clone(),
        controller: base_grant.controller,
        authoritative_epoch: Some(epoch(3)),
    }));
    assert_eq!(
        RemoteCaller::new(pooled(vcaller), NODE.parse().unwrap(), PROTOCOL)
            .with_expected_epoch(ExpectedEpoch::Exact(epoch(3)))
            .call::<_, u64>("increment", (2_u64,))
            .await
            .unwrap(),
        2
    );
    let sibling_grant = grant_for(
        NODE.parse().unwrap(),
        vhost.runtime.clone(),
        SIBLING_PROTOCOL,
        1,
        AuthorityTime(1_000),
        Some(epoch(9)),
    );
    vcaller_control.set_authority(Some(OwnedResponderAuthority {
        hosting: sibling_grant.hosting,
        controller: sibling_grant.controller,
        authoritative_epoch: Some(epoch(9)),
    }));
    assert_eq!(
        RemoteCaller::new(pooled(vcaller), NODE.parse().unwrap(), SIBLING_PROTOCOL)
            .with_expected_epoch(ExpectedEpoch::Exact(epoch(9)))
            .call::<_, u64>("increment", (4_u64,))
            .await
            .unwrap(),
        4
    );

    // Unfenced ProviderGrant (`authoritative_epoch: None` + `ExpectedEpoch::Any` in `ExplicitTest`)
    // withdrawing to `None` mid-flight isolates `PreSendAuthoritySource::ProviderGrant` fail-closed.
    vcaller_control.set_authority(Some(OwnedResponderAuthority {
        hosting: base_grant.hosting.clone(),
        controller: base_grant.controller,
        authoritative_epoch: None,
    }));
    let current_calls = vcaller_control
        .responder_authority_calls
        .load(Ordering::Acquire);
    vcaller_control
        .withdraw_after_call
        .store(current_calls + 1, Ordering::Release);
    let withdrawn_reply = RemoteCaller::new(pooled(vcaller), NODE.parse().unwrap(), PROTOCOL)
        .call::<_, u64>("increment", (1_u64,))
        .await;
    assert!(
        matches!(
            withdrawn_reply,
            Err(RemoteCallError::Uncertain(
                RemoteUncertainty::ResponderGrant(ResponderGrantRefusal::UnauthorizedHost)
            ))
        ),
        "mid-flight unfenced ProviderGrant -> None must fail closed in ExplicitTest: {withdrawn_reply:?}"
    );
    vcaller_control
        .withdraw_after_call
        .store(usize::MAX, Ordering::Release);
    vcaller_control.set_authority(Some(OwnedResponderAuthority {
        hosting: base_grant.hosting.clone(),
        controller: base_grant.controller,
        authoritative_epoch: Some(epoch(3)),
    }));

    vcaller_control
        .evidence_expires_at
        .store(10, Ordering::Release);
    let expired_denial = RemoteCaller::new(pooled(vcaller), NODE.parse().unwrap(), PROTOCOL)
        .with_expected_epoch(ExpectedEpoch::Exact(epoch(3)))
        .call_with_permission::<_, u64>("halt", OperationPermission::Stop, ())
        .await;
    assert!(
        matches!(
            expired_denial,
            Err(RemoteCallError::Uncertain(
                RemoteUncertainty::ResponderGrant(ResponderGrantRefusal::EvidenceExpired)
            ))
        ),
        "expired evidence on Denied reply must fail closed as EvidenceExpired: {expired_denial:?}"
    );
    vcaller_control
        .evidence_expires_at
        .store(1_000, Ordering::Release);
}

async fn assert_admit_revocation_and_mid_call_transition(
    vhost: &Arc<Mesh<StatefulIdentity>>,
    volatile_host_control: &StatefulAuthorityControl,
    vcaller: &Arc<Mesh<StatefulIdentity>>,
    vcaller_control: &StatefulAuthorityControl,
    vexp_c: super::super::Exposure,
    counter_route: &str,
) {
    volatile_host_control.set_actor_policy(PROTOCOL, DynamicHostPolicy::Revoked);
    let rev_binding = steps(
        vcaller,
        &RemoteCaller::new(pooled(vcaller), NODE.parse().unwrap(), PROTOCOL),
    )
    .binding(
        "increment",
        OperationPermission::Send,
        ActorHost {
            node: NODE.parse().unwrap(),
            runtime: vhost.runtime.clone(),
            generation: 0,
        },
        None,
    )
    .unwrap();
    let rev_bytes = envelope::encode_request_with_directive(
        &rev_binding,
        QueryWireDirective::default_command(),
        &(1_u64,),
    )
    .unwrap();
    let rev_sealed = vcaller
        .seal(rev_bytes, ProofSubject::Request(&rev_binding))
        .await
        .unwrap();
    let rev_admit = vhost
        .admit_with_mutability(
            &rev_sealed.protected,
            &rev_sealed.proof,
            &protocol(),
            counter_permission,
            counter_mutability,
        )
        .await;
    assert!(
        matches!(
            rev_admit,
            Err(InboundRefusal::HostingEpoch(
                ResponderGrantRefusal::UnauthorizedHost
            ))
        ),
        "revoked actor hosting must fail admit with HostingEpoch(UnauthorizedHost): {rev_admit:?}"
    );

    vexp_c.withdraw().await.unwrap();
    await_route_withdrawn(vcaller.session.native(), counter_route).await;
    let (mid_tx, mut mid_rx) = mpsc::channel(2);
    let mid_release = Arc::new(Notify::new());
    let mid_committed = Arc::new(AtomicU64::new(0));
    volatile_host_control.set_actor_policy(PROTOCOL, DynamicHostPolicy::Epoch(None));
    vcaller_control.set_authority(None);
    let mid_exp = vhost
        .expose(
            PROTOCOL,
            ExposureReach::Cluster,
            GatedCommitResponder {
                entered: mid_tx,
                release: Arc::clone(&mid_release),
                committed: Arc::clone(&mid_committed),
            },
        )
        .await
        .unwrap();
    await_route_ready(vcaller.session.native(), counter_route).await;
    let mid_caller = RemoteCaller::new(pooled(vcaller), NODE.parse().unwrap(), PROTOCOL)
        .with_timeout(SHORT_TIMEOUT);
    let mid_task = tokio::spawn(async move {
        mid_caller
            .call_command_with_milestones::<_, u64>("increment", (1_u64,))
            .await
    });
    assert_eq!(mid_rx.recv().await, Some(1));
    volatile_host_control.set_actor_policy(PROTOCOL, DynamicHostPolicy::Epoch(Some(epoch(1))));
    mid_release.notify_one();
    let mid_outcome = mid_task.await.unwrap();
    assert!(
        matches!(
            mid_outcome,
            Err(RemoteCallError::Uncertain(
                RemoteUncertainty::IncompleteStream {
                    termination: StreamTermination::Closed | StreamTermination::DeadlineExpired,
                    ..
                }
            ))
        ),
        "None -> Some(1) mid-call transition must drop Committed unanswered: {mid_outcome:?}"
    );
    mid_exp.withdraw().await.unwrap();
}
