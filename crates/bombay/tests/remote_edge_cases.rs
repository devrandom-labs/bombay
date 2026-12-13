//! Adversarial distributed edge-case verification over real mTLS meshes:
//! peer restart / runtime turnover on held and cloned `RemoteRef`s, intermediate
//! `Router` drop during in-flight calls, simultaneous duplicate `NodeAid`
//! collision isolation, bidirectional minimum-mailbox crossfire, reentrant
//! `A -> B -> A` callback cycles, wire-limit boundaries, schema skew, and
//! cancellation / simultaneous shutdown races.
#![cfg(feature = "remote")]

mod network_support;

use core::fmt::Debug;
use core::future::Future;
use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::{Arc, Mutex, OnceLock};

use bombay::ports::identity::{
    AuthorizationDenial, DeploymentId, EvidenceClaims, IdentityAssurance, InvalidEvidence, NodeAid,
    ProtectionInput, RequestBinding, TenantId, VerificationFailure, VerificationInput,
};
use bombay::prelude::*;
use bombay::remote::{
    ConfiguredIdentity, ConnectionEndpoints, DEFAULT_MESH_WIRE_LIMITS, EnvelopeError, Exposed,
    MeshIdentity, Network, RemoteRefusal, RemoteUncertainty, json,
};
use bombay::testing::{SimulatedMeshIdentity, SimulatedProofError};
use bombay::{ActorFailureAssessment, MailboxCapacity, RetirementAssessment, RunningApp};
use network_support::certificates::{Holder, deployment_roots, endpoints};
use network_support::network::reserve_localhost_addresses;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

const ROUTER_AID: &str = "EHJvdXRlcmEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CALLER_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const WIDE_CALLER_AID: &str = "DGNhbGxlci13aWRlAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const HOST_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const COLLISION_AID: &str = "EGhvc3QtY29sbGlzaW9uAAAAAAAAAAAAAAAAAAAAAAAA";

const SECRET: u64 = 0x5eed;
const BOUND: Duration = Duration::from_secs(30);
const SHORT_TIMEOUT: Duration = Duration::from_millis(750);
const CYCLE_TIMEOUT: Duration = Duration::from_millis(250);
const LOAD_CALL_TIMEOUT: Duration = Duration::from_millis(500);
const ROUTER_DROP_TIMEOUT: Duration = Duration::from_secs(2);
const READY_POLL: Duration = Duration::from_millis(10);
const SIMULATED_PROOF_BYTES: usize = 64;
const MAX_PAYLOAD_CHUNK_BYTES: usize = 512;

type SimulatedMesh = ConfiguredIdentity<SimulatedMeshIdentity>;
type TrackerApp = RunningApp<(Exposed<GenerationTracker>, ()), (), SimulatedMesh>;
type RouterPingApp = RunningApp<(Exposed<RouterPing>, ()), (), SimulatedMesh>;
type EmptyClientApp = RunningApp<(), (), SimulatedMesh>;
type GatedWorkerApp = RunningApp<(Exposed<GatedWorker>, ()), (), SimulatedMesh>;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct GenerationReply {
    generation_tag: u64,
    calls: u64,
}

#[derive(Clone, Debug)]
struct GenerationTracker {
    generation_tag: u64,
    calls: u64,
}

#[bombay::actor(remote = "GenerationTracker")]
impl GenerationTracker {
    fn touch(&mut self) -> GenerationReply {
        self.calls = self.calls.saturating_add(1);
        GenerationReply {
            generation_tag: self.generation_tag,
            calls: self.calls,
        }
    }

    const fn inspect(&self) -> GenerationReply {
        GenerationReply {
            generation_tag: self.generation_tag,
            calls: self.calls,
        }
    }
}

/// Lightweight readiness barrier exposed on `Router` so joining `Client`s can
/// establish a deterministic TCP/TLS happens-before barrier confirming their
/// `DeclareQueryable` frames reached `Router`.
#[derive(Clone, Debug, Default)]
struct RouterPing;

#[bombay::actor(remote = "RouterPing")]
impl RouterPing {
    #[expect(
        clippy::unused_self,
        reason = "actor method receiver required by #[bombay::actor]"
    )]
    const fn ping(&self) -> u64 {
        1
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GateState {
    Held,
    Released,
}

#[derive(Clone)]
struct GatedWorker {
    entered: mpsc::Sender<u32>,
    release: watch::Receiver<GateState>,
}

#[bombay::actor(remote = "GatedWorker")]
impl GatedWorker {
    fn hold(&mut self, ticket: u32) -> u32 {
        self.entered
            .try_send(ticket)
            .expect("gate entry channel accepts ticket");
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                let mut rx = self.release.clone();
                timeout(BOUND, rx.wait_for(|state| *state == GateState::Released))
                    .await
                    .expect("gate releases within bound")
                    .expect("gate sender remains open");
            });
        });
        ticket
    }

    #[expect(
        clippy::unused_self,
        reason = "actor method receiver required by #[bombay::actor]"
    )]
    const fn fast(&self, tag: u32) -> u32 {
        tag
    }
}

/// Drop guard latching `GateState::Released` so assertion failures never wedge worker threads.
struct GateReleaseGuard {
    release: watch::Sender<GateState>,
}

impl GateReleaseGuard {
    fn release(&self) {
        let _ignored = self.release.send(GateState::Released);
    }
}

impl Drop for GateReleaseGuard {
    fn drop(&mut self) {
        self.release();
    }
}

fn aid(qb64: &str) -> NodeAid {
    qb64.parse().expect("valid test node AID")
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("remote-edge-cases")).expect("valid test deployment")
}

fn single_endpoint(holder: &Holder, address: String) -> ConnectionEndpoints {
    endpoints(holder, vec![address])
}

fn simulated_identity(node: &str, network: Network) -> SimulatedMeshIdentity {
    SimulatedMeshIdentity::new(aid(node), deployment(), network, SECRET)
}

async fn start_router(listen_addr: String) -> RouterPingApp {
    let network = Network::router(
        single_endpoint(&Holder::Router, listen_addr),
        None,
        deployment_roots(),
    );
    App::new()
        .test_identity(simulated_identity(ROUTER_AID, network))
        .actor(RouterPing.expose())
        .start()
        .await
        .expect("router starts")
}

async fn start_empty_client(node: &str, router_addr: String, holder: &Holder) -> EmptyClientApp {
    let network = Network::client(single_endpoint(holder, router_addr), deployment_roots());
    App::new()
        .test_identity(simulated_identity(node, network))
        .start()
        .await
        .expect("client starts")
}

async fn start_tracker_client(
    node: &str,
    router_addr: String,
    holder: &Holder,
    generation_tag: u64,
) -> TrackerApp {
    let network = Network::client(single_endpoint(holder, router_addr), deployment_roots());
    App::new()
        .test_identity(simulated_identity(node, network))
        .actor(
            GenerationTracker {
                generation_tag,
                calls: 0,
            }
            .expose(),
        )
        .start()
        .await
        .expect("tracker client starts")
}

async fn start_tracker_peer_dialer(
    node: &str,
    peer_addr: String,
    generation_tag: u64,
) -> TrackerApp {
    let network = Network::peer(
        None,
        Some(single_endpoint(&Holder::Caller, peer_addr)),
        deployment_roots(),
    );
    App::new()
        .test_identity(simulated_identity(node, network))
        .actor(
            GenerationTracker {
                generation_tag,
                calls: 0,
            }
            .expose(),
        )
        .start()
        .await
        .expect("tracker peer dialer starts")
}

/// Wait for asynchronous `DeclareQueryable` propagation using a read-only probe,
/// retrying strictly `Refused(Unreachable)` and `Uncertain(NoReply)`.
async fn await_ready<Output, Probe, ProbeFuture>(
    label: &str,
    mut probe: Probe,
    mut is_ready: impl FnMut(&Output) -> bool,
) where
    Output: Debug,
    Probe: FnMut() -> ProbeFuture,
    ProbeFuture: Future<Output = Result<Output, RemoteCallError<SimulatedProofError>>>,
{
    loop {
        match probe().await {
            Ok(ref value) if is_ready(value) => return,
            Err(
                RemoteCallError::Refused(RemoteRefusal::Unreachable)
                | RemoteCallError::Uncertain(RemoteUncertainty::NoReply),
            ) => sleep(READY_POLL).await,
            other => panic!("unexpected {label} readiness outcome: {other:?}"),
        }
    }
}

async fn await_tracker_ready(
    target: &RemoteRef<GenerationTracker, SimulatedMeshIdentity>,
    expected_generation: u64,
) {
    let probe = target.clone().with_timeout(SHORT_TIMEOUT);
    await_ready(
        "GenerationTracker",
        || probe.inspect(),
        |reply| reply.generation_tag == expected_generation,
    )
    .await;
}

async fn await_router_ping(router: &RemoteRef<RouterPing, SimulatedMeshIdentity>) {
    let probe = router.clone().with_timeout(SHORT_TIMEOUT);
    await_ready("RouterPing", || probe.ping(), |reply| *reply == 1).await;
}

async fn await_worker_ready(worker: &RemoteRef<GatedWorker, SimulatedMeshIdentity>) {
    let probe = worker.clone().with_timeout(SHORT_TIMEOUT);
    await_ready("GatedWorker", || probe.fast(0), |reply| *reply == 0).await;
}

async fn assert_downtime_transition(
    host_ref: &RemoteRef<GenerationTracker, SimulatedMeshIdentity>,
    cloned_ref: &RemoteRef<GenerationTracker, SimulatedMeshIdentity>,
) {
    // A call racing with async Router/Peer TCP teardown after host shutdown can observe
    // either silent timeout (`NoReply`) or a Zenoh link-close `ReplyError` (`Transport`).
    let first = host_ref.clone().with_timeout(SHORT_TIMEOUT).touch().await;
    assert!(
        matches!(
            first,
            Err(RemoteCallError::Uncertain(
                RemoteUncertainty::NoReply | RemoteUncertainty::Transport
            ))
        ),
        "first downtime call with cached stale runtime must be Uncertain(NoReply | Transport): {first:?}"
    );
    let second = cloned_ref.clone().with_timeout(SHORT_TIMEOUT).touch().await;
    assert!(
        matches!(
            second,
            Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
        ),
        "second downtime call after shared cache clear must be Refused(Unreachable): {second:?}"
    );
}

async fn assert_generation_touches(
    host_ref: &RemoteRef<GenerationTracker, SimulatedMeshIdentity>,
    cloned_ref: &RemoteRef<GenerationTracker, SimulatedMeshIdentity>,
    expected_generation: u64,
) {
    let first = host_ref
        .touch()
        .await
        .expect("held RemoteRef touch succeeds");
    assert_eq!(
        first,
        GenerationReply {
            generation_tag: expected_generation,
            calls: 1,
        }
    );
    let second = cloned_ref
        .touch()
        .await
        .expect("cloned RemoteRef touch succeeds");
    assert_eq!(
        second,
        GenerationReply {
            generation_tag: expected_generation,
            calls: 2,
        }
    );
}

async fn assert_clean_shutdown<Actors: Registrations, Id: MeshIdentity>(
    app: RunningApp<Actors, (), ConfiguredIdentity<Id>>,
    label: &str,
) {
    let report = timeout(BOUND, app.shutdown_with_report())
        .await
        .unwrap_or_else(|_| panic!("{label} shutdown completes within bound"))
        .unwrap_or_else(|cause| panic!("{label} retires cleanly: {cause:?}"));
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established,
        "{label} retirement must be Established"
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::NoFailuresFound,
        "{label} must report zero actor failures"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn held_and_cloned_remote_ref_recovers_after_peer_restart_via_router() {
    timeout(BOUND, async {
        let [router_addr] = reserve_localhost_addresses::<1>();
        let router = start_router(router_addr.clone()).await;
        let caller = start_empty_client(CALLER_AID, router_addr.clone(), &Holder::Caller).await;
        let host_v1 =
            start_tracker_client(HOST_AID, router_addr.clone(), &Holder::Recipient, 1).await;

        let host_aid = aid(HOST_AID);
        let host_ref = caller.remote::<GenerationTracker>(host_aid.clone());
        let cloned_ref = host_ref.clone();

        await_tracker_ready(&host_ref, 1).await;
        assert_generation_touches(&host_ref, &cloned_ref, 1).await;

        // Downtime transition: cached runtime fails Uncertain and clears shared cache.
        host_v1.shutdown().await.expect("host_v1 shuts down");
        assert_downtime_transition(&host_ref, &cloned_ref).await;

        // Recovery on host_v2 (same NodeAid, fresh RuntimeSessionId).
        let host_v2 =
            start_tracker_client(HOST_AID, router_addr.clone(), &Holder::Recipient, 2).await;
        await_tracker_ready(&host_ref, 2).await;
        assert_generation_touches(&host_ref, &cloned_ref, 2).await;

        // Silent turnover (host_v2 -> host_v3 with NO downtime call while host_ref caches v2).
        host_v2.shutdown().await.expect("host_v2 shuts down");
        let host_v3 =
            start_tracker_client(HOST_AID, router_addr.clone(), &Holder::Recipient, 3).await;
        let fresh_probe = caller.remote::<GenerationTracker>(host_aid);
        await_tracker_ready(&fresh_probe, 3).await;

        let stale = host_ref.clone().with_timeout(SHORT_TIMEOUT).touch().await;
        assert!(
            matches!(
                stale,
                Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
            ),
            "stale cached runtime must be dropped unanswered by host_v3 as Uncertain(NoReply): {stale:?}"
        );
        let local_v3 = host_v3
            .actor::<GenerationTracker, _>()
            .inspect()
            .await
            .expect("host_v3 local inspect");
        assert_eq!(
            local_v3,
            GenerationReply {
                generation_tag: 3,
                calls: 0,
            },
            "host_v3 must not execute stale-runtime request"
        );

        assert_generation_touches(&cloned_ref, &host_ref, 3).await;

        host_v3.shutdown().await.expect("host_v3 shuts down");
        caller.shutdown().await.expect("caller shuts down");
        router.shutdown().await.expect("router shuts down");
    })
    .await
    .expect("router peer-restart recovery completes within bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn held_and_cloned_remote_ref_recovers_after_peer_restart_direct_peer() {
    timeout(BOUND, async {
        let [caller_addr] = reserve_localhost_addresses::<1>();
        let caller_network = Network::peer(
            Some(single_endpoint(&Holder::Recipient, caller_addr.clone())),
            None,
            deployment_roots(),
        );
        let caller = App::new()
            .test_identity(simulated_identity(CALLER_AID, caller_network))
            .start()
            .await
            .expect("listening peer caller starts");

        let host_v1 = start_tracker_peer_dialer(HOST_AID, caller_addr.clone(), 1).await;
        let host_ref = caller.remote::<GenerationTracker>(aid(HOST_AID));
        let cloned_ref = host_ref.clone();

        await_tracker_ready(&host_ref, 1).await;
        assert_generation_touches(&host_ref, &cloned_ref, 1).await;

        host_v1.shutdown().await.expect("host_v1 shuts down");
        assert_downtime_transition(&host_ref, &cloned_ref).await;

        let host_v2 = start_tracker_peer_dialer(HOST_AID, caller_addr, 2).await;
        await_tracker_ready(&host_ref, 2).await;
        assert_generation_touches(&host_ref, &cloned_ref, 2).await;

        host_v2.shutdown().await.expect("host_v2 shuts down");
        caller.shutdown().await.expect("caller shuts down");
    })
    .await
    .expect("direct peer restart recovery completes within bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn router_drop_during_inflight_call_resolves_uncertain_and_orphaned_clients_shut_down_cleanly()
 {
    timeout(BOUND, async {
        let [router_addr] = reserve_localhost_addresses::<1>();
        let router = start_router(router_addr.clone()).await;
        let client_a = start_empty_client(CALLER_AID, router_addr.clone(), &Holder::Caller).await;

        let (entered_tx, mut entered_rx) = mpsc::channel(4);
        let (release_tx, release_rx) = watch::channel(GateState::Held);
        let gate_guard = GateReleaseGuard {
            release: release_tx,
        };
        let client_b_network = Network::client(
            single_endpoint(&Holder::Recipient, router_addr),
            deployment_roots(),
        );
        let client_b: GatedWorkerApp = App::new()
            .test_identity(simulated_identity(HOST_AID, client_b_network))
            .actor(
                GatedWorker {
                    entered: entered_tx,
                    release: release_rx,
                }
                .expose(),
            )
            .start()
            .await
            .expect("client_b starts");

        let worker_ref = client_a.remote::<GatedWorker>(aid(HOST_AID));
        await_worker_ready(&worker_ref).await;

        let inflight_ref = worker_ref.with_timeout(ROUTER_DROP_TIMEOUT);
        let inflight = tokio::spawn(async move { inflight_ref.hold(1).await });
        let ticket = entered_rx
            .recv()
            .await
            .expect("client_b entered hold before router drop");
        assert_eq!(ticket, 1);

        router.shutdown().await.expect("router shuts down cleanly");

        // Closing Router mid-query yields either silent NoReply or Zenoh's link-drop ReplyError (Transport).
        let outcome = inflight.await.expect("in-flight call task did not panic");
        assert!(
            matches!(
                outcome,
                Err(RemoteCallError::Uncertain(
                    RemoteUncertainty::NoReply | RemoteUncertainty::Transport
                ))
            ),
            "router drop during in-flight call must resolve Uncertain(NoReply | Transport): {outcome:?}"
        );

        gate_guard.release();
        assert_clean_shutdown(client_a, "orphaned client_a").await;
        assert_clean_shutdown(client_b, "orphaned client_b").await;
    })
    .await
    .expect("router drop and orphaned-client shutdown complete within bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn duplicate_node_aid_collision_isolates_runtimes_and_recovers_on_failover() {
    timeout(BOUND, async {
        let [router_addr] = reserve_localhost_addresses::<1>();
        let router = start_router(router_addr.clone()).await;
        let caller = start_empty_client(CALLER_AID, router_addr.clone(), &Holder::Caller).await;
        let router_aid = aid(ROUTER_AID);
        let collision_aid = aid(COLLISION_AID);

        let host_a =
            start_tracker_client(COLLISION_AID, router_addr.clone(), &Holder::Recipient, 1).await;
        await_router_ping(&host_a.remote::<RouterPing>(router_aid.clone())).await;

        let target = caller.remote::<GenerationTracker>(collision_aid);
        await_tracker_ready(&target, 1).await;

        let host_b =
            start_tracker_client(COLLISION_AID, router_addr, &Holder::Recipient, 2).await;
        await_router_ping(&host_b.remote::<RouterPing>(router_aid)).await;

        for expected_calls in 1..=10_u64 {
            let reply = target
                .touch()
                .await
                .expect("pinned collision call reaches host_a");
            assert_eq!(
                reply,
                GenerationReply {
                    generation_tag: 1,
                    calls: expected_calls,
                }
            );
        }

        let local_a = host_a
            .actor::<GenerationTracker, _>()
            .inspect()
            .await
            .expect("host_a local inspect");
        let local_b = host_b
            .actor::<GenerationTracker, _>()
            .inspect()
            .await
            .expect("host_b local inspect");
        assert_eq!(
            local_a,
            GenerationReply {
                generation_tag: 1,
                calls: 10,
            }
        );
        assert_eq!(
            local_b,
            GenerationReply {
                generation_tag: 2,
                calls: 0,
            }
        );

        host_a.shutdown().await.expect("host_a shuts down");
        // Observed in live runs: an immediate call after host_a.shutdown() can race with Router
        // draining host_a's TCP FIN and receive Zenoh's synthesized ReplyError (`Transport`) while
        // host_b silently drops the Misrouted request (`NoReply` once host_a's link is drained).
        let stale = target.clone().with_timeout(SHORT_TIMEOUT).touch().await;
        assert!(
            matches!(
                stale,
                Err(RemoteCallError::Uncertain(
                    RemoteUncertainty::NoReply | RemoteUncertainty::Transport
                ))
            ),
            "stale call bound to host_a must be rejected by host_b as Uncertain(NoReply | Transport): {stale:?}"
        );
        let local_b_after_stale = host_b
            .actor::<GenerationTracker, _>()
            .inspect()
            .await
            .expect("host_b local inspect after stale call");
        assert_eq!(
            local_b_after_stale,
            GenerationReply {
                generation_tag: 2,
                calls: 0,
            },
            "host_b must not execute stale-runtime request bound to host_a"
        );

        await_tracker_ready(&target, 2).await;
        let recovered = target
            .touch()
            .await
            .expect("failover call re-discovers host_b");
        assert_eq!(
            recovered,
            GenerationReply {
                generation_tag: 2,
                calls: 1,
            }
        );

        host_b.shutdown().await.expect("host_b shuts down");
        caller.shutdown().await.expect("caller shuts down");
        router.shutdown().await.expect("router shuts down");
    })
    .await
    .expect("duplicate NodeAid collision test completes within bound");
}

// ---------------------------------------------------------------------------
// Step 2: Crossfire, Reentrancy Cycles, Wire Limits, Schema Skew & Races
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
struct CrossfireCounter {
    total: u64,
}

#[bombay::actor(remote = "CrossfireCounter")]
impl CrossfireCounter {
    fn increment(&mut self, delta: u64) -> u64 {
        self.total = self.total.saturating_add(delta);
        self.total
    }

    const fn total(&self) -> u64 {
        self.total
    }
}

type CrossfireApp = RunningApp<(Exposed<CrossfireCounter>, ()), (), SimulatedMesh>;

async fn start_crossfire_node(
    node: &str,
    router_addr: String,
    holder: &Holder,
    capacity: MailboxCapacity,
) -> CrossfireApp {
    let network = Network::client(single_endpoint(holder, router_addr), deployment_roots());
    App::new()
        .mailbox_capacity(capacity)
        .test_identity(simulated_identity(node, network))
        .actor(CrossfireCounter::default().expose())
        .start()
        .await
        .expect("crossfire node starts")
}

async fn run_crossfire_wave(
    a_to_b: &RemoteRef<CrossfireCounter, SimulatedMeshIdentity>,
    b_to_a: &RemoteRef<CrossfireCounter, SimulatedMeshIdentity>,
    start_delta: u64,
    per_direction: u64,
) {
    let mut wave = JoinSet::new();
    for offset in 0..per_direction {
        let delta = start_delta + offset;
        let ref_ab = a_to_b.clone();
        wave.spawn(async move { ref_ab.increment(delta).await });
        let ref_ba = b_to_a.clone();
        wave.spawn(async move { ref_ba.increment(delta).await });
    }
    let expected = usize::try_from(per_direction * 2).expect("wave size fits usize");
    let mut completed = 0_usize;
    while let Some(joined) = wave.join_next().await {
        let outcome = joined.expect("crossfire task did not panic");
        let _total = outcome.expect("crossfire increment succeeds");
        completed += 1;
    }
    assert_eq!(completed, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn bidirectional_crossfire_under_minimum_mailbox_capacity() {
    timeout(BOUND, async {
        let min_capacity = MailboxCapacity::new(1).expect("minimum capacity");
        assert_eq!(
            min_capacity.get(),
            2,
            "MailboxCapacity::new(1) must round up to Bombay's minimum effective capacity of 2"
        );

        let [router_addr] = reserve_localhost_addresses::<1>();
        let router = start_router(router_addr.clone()).await;
        let node_a = start_crossfire_node(
            CALLER_AID,
            router_addr.clone(),
            &Holder::Caller,
            min_capacity,
        )
        .await;
        let node_b =
            start_crossfire_node(HOST_AID, router_addr, &Holder::Recipient, min_capacity).await;

        let a_to_b = node_a.remote::<CrossfireCounter>(aid(HOST_AID));
        let b_to_a = node_b.remote::<CrossfireCounter>(aid(CALLER_AID));

        let probe_ab = a_to_b.clone().with_timeout(SHORT_TIMEOUT);
        await_ready("CrossfireCounter A->B", || probe_ab.total(), |t| *t == 0).await;
        let probe_ba = b_to_a.clone().with_timeout(SHORT_TIMEOUT);
        await_ready("CrossfireCounter B->A", || probe_ba.total(), |t| *t == 0).await;

        // Two back-to-back simultaneous 12+12 waves (24 in-flight per wave = 12x mailbox slots).
        run_crossfire_wave(&a_to_b, &b_to_a, 1, 12).await;
        run_crossfire_wave(&a_to_b, &b_to_a, 13, 12).await;

        let expected_sum: u64 = (1..=24).sum();
        let total_a = node_a
            .actor::<CrossfireCounter, _>()
            .total()
            .await
            .expect("node_a local total");
        let total_b = node_b
            .actor::<CrossfireCounter, _>()
            .total()
            .await
            .expect("node_b local total");
        assert_eq!(total_a, expected_sum);
        assert_eq!(total_b, expected_sum);

        assert_clean_shutdown(node_a, "crossfire node_a").await;
        assert_clean_shutdown(node_b, "crossfire node_b").await;
        assert_clean_shutdown(router, "crossfire router").await;
    })
    .await
    .expect("bidirectional crossfire completes within bound");
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum CycleOutcome {
    InnerTimedOut,
    UnexpectedSuccess(u64),
    UnexpectedProtection,
    UnexpectedRefusal,
    UnexpectedDenied,
    UnexpectedOtherUncertainty,
}

struct Alpha {
    beta: Arc<OnceLock<RemoteRef<Beta, SimulatedMeshIdentity>>>,
    reenter_count: u64,
}

#[bombay::actor(remote = "Alpha")]
impl Alpha {
    fn relay_via_sibling(&mut self, value: u64) -> Result<u64, String> {
        let beta = self
            .beta
            .get()
            .expect("Alpha -> Beta remote ref wired")
            .clone()
            .with_timeout(BOUND);
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async move {
                match beta.bounce_to_sibling(value).await {
                    Ok(inner) => inner,
                    Err(cause) => Err(format!("outer call to Beta failed: {cause:?}")),
                }
            })
        })
    }

    fn relay_into_self_cycle(&mut self) -> Result<CycleOutcome, String> {
        let beta = self
            .beta
            .get()
            .expect("Alpha -> Beta remote ref wired")
            .clone()
            .with_timeout(BOUND);
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async move {
                beta.callback_alpha()
                    .await
                    .map_err(|cause| format!("outer call to Beta failed: {cause:?}"))
            })
        })
    }

    fn reenter(&mut self) -> u64 {
        self.reenter_count = self.reenter_count.saturating_add(1);
        self.reenter_count
    }

    const fn ping(&self) -> u64 {
        self.reenter_count
    }
}

struct Gamma {
    bonus: u64,
}

#[bombay::actor(remote = "Gamma")]
impl Gamma {
    const fn echo_and_add(&self, value: u64) -> u64 {
        value + self.bonus
    }
}

struct Beta {
    gamma: Arc<OnceLock<RemoteRef<Gamma, SimulatedMeshIdentity>>>,
    alpha: Arc<OnceLock<RemoteRef<Alpha, SimulatedMeshIdentity>>>,
}

#[bombay::actor(remote = "Beta")]
impl Beta {
    fn bounce_to_sibling(&self, value: u64) -> Result<u64, String> {
        let gamma = self
            .gamma
            .get()
            .expect("Beta -> Gamma remote ref wired")
            .clone()
            .with_timeout(BOUND);
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async move {
                gamma
                    .echo_and_add(value)
                    .await
                    .map(|reply| reply + 10)
                    .map_err(|cause| format!("Beta -> Gamma call failed: {cause:?}"))
            })
        })
    }

    fn callback_alpha(&self) -> CycleOutcome {
        let alpha = self
            .alpha
            .get()
            .expect("Beta -> Alpha remote ref wired")
            .clone()
            .with_timeout(CYCLE_TIMEOUT);
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async move {
                match alpha.reenter().await {
                    // Zenoh emits ReplyError("Timeout") (`Transport`) when a live Query outlives
                    // `CYCLE_TIMEOUT`, or closes silently (`NoReply`) if dropped first.
                    Err(RemoteCallError::Uncertain(
                        RemoteUncertainty::NoReply | RemoteUncertainty::Transport,
                    )) => CycleOutcome::InnerTimedOut,
                    Ok(count) => CycleOutcome::UnexpectedSuccess(count),
                    Err(RemoteCallError::Protection(_)) => CycleOutcome::UnexpectedProtection,
                    Err(RemoteCallError::Refused(_)) => CycleOutcome::UnexpectedRefusal,
                    Err(RemoteCallError::Denied(_)) => CycleOutcome::UnexpectedDenied,
                    Err(RemoteCallError::Uncertain(_)) => CycleOutcome::UnexpectedOtherUncertainty,
                }
            })
        })
    }

    #[expect(
        clippy::unused_self,
        reason = "actor method receiver required by #[bombay::actor]"
    )]
    const fn ping(&self) -> u64 {
        1
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn reentrant_sibling_succeeds_and_self_cycle_times_out_cleanly() {
    timeout(BOUND, async {
        let [router_addr] = reserve_localhost_addresses::<1>();
        let router = start_router(router_addr.clone()).await;

        let alpha_beta_slot = Arc::new(OnceLock::new());
        let beta_gamma_slot = Arc::new(OnceLock::new());
        let beta_alpha_slot = Arc::new(OnceLock::new());

        let alpha_network = Network::client(
            single_endpoint(&Holder::Caller, router_addr.clone()),
            deployment_roots(),
        );
        let node_a = App::new()
            .test_identity(simulated_identity(CALLER_AID, alpha_network))
            .actor(
                Alpha {
                    beta: Arc::clone(&alpha_beta_slot),
                    reenter_count: 0,
                }
                .expose(),
            )
            .actor(Gamma { bonus: 100 }.expose())
            .start()
            .await
            .expect("node_a starts");

        let beta_network = Network::client(
            single_endpoint(&Holder::Recipient, router_addr),
            deployment_roots(),
        );
        let node_b = App::new()
            .test_identity(simulated_identity(HOST_AID, beta_network))
            .actor(
                Beta {
                    gamma: Arc::clone(&beta_gamma_slot),
                    alpha: Arc::clone(&beta_alpha_slot),
                }
                .expose(),
            )
            .start()
            .await
            .expect("node_b starts");

        let alpha_to_beta = node_a.remote::<Beta>(aid(HOST_AID));
        let beta_to_gamma = node_b.remote::<Gamma>(aid(CALLER_AID));
        let beta_to_alpha = node_b.remote::<Alpha>(aid(CALLER_AID));

        // Pre-warm all three internal RemoteRefs so Case 2b never races discovery inside CYCLE_TIMEOUT.
        let p_beta = alpha_to_beta.clone().with_timeout(SHORT_TIMEOUT);
        await_ready("Beta", || p_beta.ping(), |v| *v == 1).await;
        let p_gamma = beta_to_gamma.clone().with_timeout(SHORT_TIMEOUT);
        await_ready("Gamma", || p_gamma.echo_and_add(0), |v| *v == 100).await;
        let p_alpha = beta_to_alpha.clone().with_timeout(SHORT_TIMEOUT);
        await_ready("Alpha", || p_alpha.ping(), |v| *v == 0).await;

        alpha_beta_slot
            .set(alpha_to_beta.clone())
            .expect("set alpha->beta once");
        beta_gamma_slot
            .set(beta_to_gamma.clone())
            .expect("set beta->gamma once");
        beta_alpha_slot
            .set(beta_to_alpha.clone())
            .expect("set beta->alpha once");

        // Case 2a: Alpha -> Beta -> Gamma (sibling on Node A) succeeds cleanly.
        let sibling_reply = beta_to_alpha
            .clone()
            .with_timeout(BOUND)
            .relay_via_sibling(7)
            .await
            .expect("Case 2a outer call succeeds");
        assert_eq!(sibling_reply, Ok(117));

        // Case 2b: Alpha -> Beta -> Alpha (true self-cycle) times out cleanly as Uncertain(NoReply | Transport).
        let cycle_reply = beta_to_alpha
            .clone()
            .with_timeout(BOUND)
            .relay_into_self_cycle()
            .await
            .expect("Case 2b outer call succeeds");
        assert_eq!(cycle_reply, Ok(CycleOutcome::InnerTimedOut));

        // Post-cycle liveness & Law 2 proof: queued reenter() drained once Alpha unblocked.
        let alpha_reenters = beta_to_alpha.ping().await.expect("Alpha stays live");
        assert_eq!(
            alpha_reenters, 1,
            "Law 2 proof: timed-out inner reenter() drained from Alpha's mailbox after unblock"
        );
        let gamma_reply = beta_to_gamma
            .echo_and_add(1)
            .await
            .expect("Gamma stays live");
        assert_eq!(gamma_reply, 101);
        let beta_reply = alpha_to_beta.ping().await.expect("Beta stays live");
        assert_eq!(beta_reply, 1);

        assert_clean_shutdown(node_a, "reentrancy node_a").await;
        assert_clean_shutdown(node_b, "reentrancy node_b").await;
        assert_clean_shutdown(router, "reentrancy router").await;
    })
    .await
    .expect("reentrant callback cycles complete within bound");
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ProofSizing {
    Natural,
    Padded(usize),
}

struct WireProbeControl {
    proof_sizing: Mutex<ProofSizing>,
    last_protected_len: AtomicUsize,
    last_sequence: AtomicU64,
    protect_calls: AtomicUsize,
}

impl WireProbeControl {
    const fn new() -> Self {
        Self {
            proof_sizing: Mutex::new(ProofSizing::Natural),
            last_protected_len: AtomicUsize::new(0),
            last_sequence: AtomicU64::new(0),
            protect_calls: AtomicUsize::new(0),
        }
    }

    fn set_proof_sizing(&self, sizing: ProofSizing) {
        let mut guard = self.proof_sizing.lock().expect("unpoisoned proof sizing");
        *guard = sizing;
    }

    fn last_protected_len(&self) -> usize {
        self.last_protected_len.load(Ordering::Acquire)
    }

    fn last_sequence(&self) -> u64 {
        self.last_sequence.load(Ordering::Acquire)
    }

    fn protect_calls(&self) -> usize {
        self.protect_calls.load(Ordering::Acquire)
    }
}

struct WireProbeIdentity {
    inner: SimulatedMeshIdentity,
    limits: json::Limits,
    control: Arc<WireProbeControl>,
}

impl WireProbeIdentity {
    fn new(
        node: &str,
        network: Network,
        limits: json::Limits,
        control: Arc<WireProbeControl>,
    ) -> Self {
        Self {
            inner: simulated_identity(node, network),
            limits,
            control,
        }
    }
}

impl MeshIdentity for WireProbeIdentity {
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
        let sizing = *self
            .control
            .proof_sizing
            .lock()
            .expect("unpoisoned proof sizing");
        self.control
            .last_protected_len
            .store(input.protected.len(), Ordering::Release);
        if let Some(request) = input.subject.request() {
            self.control
                .last_sequence
                .store(request.sequence, Ordering::Release);
        }
        self.control.protect_calls.fetch_add(1, Ordering::Release);
        let base = self.inner.protect(input).await?;
        assert_eq!(base.len(), SIMULATED_PROOF_BYTES);
        match sizing {
            ProofSizing::Natural => Ok(base),
            ProofSizing::Padded(target) => {
                let extra = target
                    .checked_sub(base.len())
                    .expect("padded target must be at least 64 bytes");
                let mut padded = Vec::with_capacity(target);
                padded.extend_from_slice(&base);
                padded.resize(base.len() + extra, 0_u8);
                Ok(padded.into_boxed_slice())
            }
        }
    }

    async fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        if input.proof.len() < SIMULATED_PROOF_BYTES
            || !input.proof[SIMULATED_PROOF_BYTES..]
                .iter()
                .all(|byte| *byte == 0)
        {
            return Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                SimulatedProofError::Mismatch,
            ))));
        }
        self.inner
            .verify(VerificationInput {
                protected: input.protected,
                proof: &input.proof[..SIMULATED_PROOF_BYTES],
                context: input.context,
            })
            .await
    }

    fn authorize_inbound(
        &self,
        claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        self.inner.authorize_inbound(claims, request)
    }
}

/// Build non-empty ASCII string chunks (`<= 512` bytes each, well below `token_bytes = 1024`)
/// whose JSON array encoding has exact length `2 + extra_bytes`.
fn chunked_payload(extra_bytes: usize) -> Vec<String> {
    if extra_bytes == 0 {
        return Vec::new();
    }
    assert!(
        extra_bytes >= 3,
        "non-empty JSON string array needs extra_bytes == 0 or >= 3, got {extra_bytes}"
    );
    let mut chunks = Vec::new();
    let first_max = MAX_PAYLOAD_CHUNK_BYTES + 2;
    let mut rem = if extra_bytes <= first_max {
        chunks.push("a".repeat(extra_bytes - 2));
        0
    } else {
        chunks.push("a".repeat(MAX_PAYLOAD_CHUNK_BYTES));
        extra_bytes - first_max
    };
    let next_max = MAX_PAYLOAD_CHUNK_BYTES + 3;
    while rem > 0 {
        if rem <= 3 {
            let prev = chunks.last_mut().expect("preceding chunk exists");
            prev.truncate(prev.len() - 3);
            rem += 3;
        }
        if rem <= next_max {
            chunks.push("a".repeat(rem - 3));
            rem = 0;
        } else {
            chunks.push("a".repeat(MAX_PAYLOAD_CHUNK_BYTES));
            rem -= next_max;
        }
    }
    assert_eq!(
        serde_json::to_vec(&chunks)
            .expect("chunked payload encodes")
            .len(),
        2 + extra_bytes
    );
    chunks
}

#[derive(Clone, Debug, Default)]
struct WireProbeActor {
    echo_calls: u64,
}

#[bombay::actor(remote = "WireProbeActor")]
impl WireProbeActor {
    #[expect(
        clippy::needless_pass_by_value,
        reason = "remote actor arguments must be owned for wire deserialization"
    )]
    fn echo_chunks(&mut self, chunks: Vec<String>) -> usize {
        self.echo_calls = self.echo_calls.saturating_add(1);
        chunks.iter().map(String::len).sum()
    }

    #[expect(
        clippy::unused_self,
        reason = "actor method receiver required by #[bombay::actor]"
    )]
    fn return_chunks(&self, extra_bytes: usize) -> Vec<String> {
        chunked_payload(extra_bytes)
    }

    const fn echo_count(&self) -> u64 {
        self.echo_calls
    }
}

async fn assert_request_input_bytes_edge(
    probe_ref: &RemoteRef<WireProbeActor, WireProbeIdentity>,
    caller_control: &WireProbeControl,
) {
    let _ = probe_ref
        .echo_chunks(Vec::new())
        .await
        .expect("baseline echo_chunks");
    let base_len = caller_control.last_protected_len();
    assert!((10..=99).contains(&caller_control.last_sequence()));
    let max_input = DEFAULT_MESH_WIRE_LIMITS.input_bytes.get();
    let exact_extra = max_input
        .checked_sub(base_len)
        .expect("baseline request fits input_bytes");

    let exact_payload = chunked_payload(exact_extra);
    let expected_chars: usize = exact_payload.iter().map(String::len).sum();
    let echoed = probe_ref
        .echo_chunks(exact_payload)
        .await
        .expect("exact 8192-byte request succeeds");
    assert_eq!(echoed, expected_chars);
    assert_eq!(caller_control.last_protected_len(), max_input);
    assert!((10..=99).contains(&caller_control.last_sequence()));

    let protect_before = caller_control.protect_calls();
    let oversized = probe_ref
        .echo_chunks(chunked_payload(exact_extra + 1))
        .await;
    assert!(
        matches!(
            oversized,
            Err(RemoteCallError::Refused(RemoteRefusal::WireLimits(
                json::Error::InputBytes
            )))
        ),
        "8193-byte request must be refused locally as WireLimits(InputBytes): {oversized:?}"
    );
    assert_eq!(
        caller_control.protect_calls(),
        protect_before,
        "oversized request must fail before protect()"
    );

    let small = probe_ref
        .echo_chunks(vec!["ok".to_owned()])
        .await
        .expect("small call recovers after oversized request");
    assert_eq!(small, 2);
}

async fn assert_reply_input_bytes_edge(
    probe_ref: &RemoteRef<WireProbeActor, WireProbeIdentity>,
    host_control: &WireProbeControl,
) {
    let empty_reply = probe_ref
        .return_chunks(0)
        .await
        .expect("baseline return_chunks");
    assert_eq!(empty_reply, Vec::<String>::new());
    let base_reply_len = host_control.last_protected_len();
    assert!((10..=99).contains(&host_control.last_sequence()));
    let max_input = DEFAULT_MESH_WIRE_LIMITS.input_bytes.get();
    let exact_extra = max_input
        .checked_sub(base_reply_len)
        .expect("baseline reply fits input_bytes");

    let exact_reply = probe_ref
        .return_chunks(exact_extra)
        .await
        .expect("exact 8192-byte reply succeeds");
    assert_eq!(
        serde_json::to_vec(&exact_reply)
            .expect("exact reply encodes")
            .len(),
        2 + exact_extra
    );
    assert_eq!(host_control.last_protected_len(), max_input);
    assert!((10..=99).contains(&host_control.last_sequence()));

    let oversized_reply = probe_ref.return_chunks(exact_extra + 1).await;
    assert!(
        matches!(
            oversized_reply,
            Err(RemoteCallError::Uncertain(RemoteUncertainty::WireLimits(
                json::Error::InputBytes
            )))
        ),
        "8193-byte reply must fail as Uncertain(WireLimits(InputBytes)): {oversized_reply:?}"
    );
    assert_eq!(host_control.last_protected_len(), max_input + 1);

    let small_reply = probe_ref
        .return_chunks(0)
        .await
        .expect("small call recovers after oversized reply");
    assert_eq!(small_reply, Vec::<String>::new());
}

async fn assert_proof_bytes_edges(
    probe_ref: &RemoteRef<WireProbeActor, WireProbeIdentity>,
    caller_control: &WireProbeControl,
    host_control: &WireProbeControl,
) {
    let max_proof = DEFAULT_MESH_WIRE_LIMITS.proof_bytes.get();

    // Request proof_bytes: exact 16_384 succeeds, 16_385 refused locally.
    caller_control.set_proof_sizing(ProofSizing::Padded(max_proof));
    let request_exact = probe_ref
        .echo_count()
        .await
        .expect("exact 16384-byte request proof succeeds");
    caller_control.set_proof_sizing(ProofSizing::Padded(max_proof + 1));
    let request_oversized = probe_ref.echo_count().await;
    assert!(
        matches!(
            request_oversized,
            Err(RemoteCallError::Refused(RemoteRefusal::WireLimits(
                json::Error::ProofBytes
            )))
        ),
        "16385-byte request proof must be refused as WireLimits(ProofBytes): {request_oversized:?}"
    );
    caller_control.set_proof_sizing(ProofSizing::Natural);
    let recovered_req = probe_ref
        .echo_count()
        .await
        .expect("recovery after oversized request proof");
    assert_eq!(recovered_req, request_exact);

    // Reply proof_bytes: exact 16_384 succeeds, 16_385 fails Uncertain(WireLimits(ProofBytes)).
    host_control.set_proof_sizing(ProofSizing::Padded(max_proof));
    let reply_exact = probe_ref
        .echo_count()
        .await
        .expect("exact 16384-byte reply proof succeeds");
    assert_eq!(reply_exact, request_exact);
    host_control.set_proof_sizing(ProofSizing::Padded(max_proof + 1));
    let reply_oversized = probe_ref.echo_count().await;
    assert!(
        matches!(
            reply_oversized,
            Err(RemoteCallError::Uncertain(RemoteUncertainty::WireLimits(
                json::Error::ProofBytes
            )))
        ),
        "16385-byte reply proof must fail as Uncertain(WireLimits(ProofBytes)): {reply_oversized:?}"
    );
    host_control.set_proof_sizing(ProofSizing::Natural);
    let recovered_reply = probe_ref
        .echo_count()
        .await
        .expect("recovery after oversized reply proof");
    assert_eq!(recovered_reply, reply_exact);
}

type WireProbeHostApp =
    RunningApp<(Exposed<WireProbeActor>, ()), (), ConfiguredIdentity<WireProbeIdentity>>;

async fn assert_asymmetric_ingress_limit_drop(router_addr: String, host: &WireProbeHostApp) {
    let wide_control = Arc::new(WireProbeControl::new());
    let wide_limits = json::Limits {
        input_bytes: NonZeroUsize::new(32_768).expect("positive wide limit"),
        ..DEFAULT_MESH_WIRE_LIMITS
    };
    let wide_net = Network::client(
        single_endpoint(&Holder::Caller, router_addr),
        deployment_roots(),
    );
    let wide_caller = App::new()
        .test_identity(WireProbeIdentity::new(
            WIDE_CALLER_AID,
            wide_net,
            wide_limits,
            wide_control,
        ))
        .start()
        .await
        .expect("wide caller starts");
    let wide_ref = wide_caller.remote::<WireProbeActor>(aid(HOST_AID));
    let wide_ready = wide_ref.clone().with_timeout(SHORT_TIMEOUT);
    await_ready("WireProbeActor wide", || wide_ready.echo_count(), |_| true).await;

    let count_before = host
        .actor::<WireProbeActor, _>()
        .echo_count()
        .await
        .expect("local echo_count before asymmetric send");
    let dropped = wide_ref
        .clone()
        .with_timeout(SHORT_TIMEOUT)
        .echo_chunks(chunked_payload(10_240))
        .await;
    assert!(
        matches!(
            dropped,
            Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
        ),
        "host must drop asymmetric 10 KiB request at answer() ingress as Uncertain(NoReply): {dropped:?}"
    );
    let count_after_drop = host
        .actor::<WireProbeActor, _>()
        .echo_count()
        .await
        .expect("local echo_count after asymmetric drop");
    assert_eq!(
        count_after_drop, count_before,
        "host actor must not run for ingress-dropped oversized request"
    );
    let recovered = wide_ref
        .echo_chunks(vec!["small".to_owned()])
        .await
        .expect("small call succeeds after asymmetric drop");
    assert_eq!(recovered, 5);
    let count_after_small = host
        .actor::<WireProbeActor, _>()
        .echo_count()
        .await
        .expect("local echo_count after small recovery");
    assert_eq!(count_after_small, count_before + 1);

    assert_clean_shutdown(wide_caller, "wire probe wide caller").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn wire_limits_exact_and_plus_one_request_reply_and_proof() {
    timeout(BOUND, async {
        let [router_addr] = reserve_localhost_addresses::<1>();
        let router = start_router(router_addr.clone()).await;

        let caller_control = Arc::new(WireProbeControl::new());
        let host_control = Arc::new(WireProbeControl::new());

        let caller_net = Network::client(
            single_endpoint(&Holder::Caller, router_addr.clone()),
            deployment_roots(),
        );
        let caller = App::new()
            .test_identity(WireProbeIdentity::new(
                CALLER_AID,
                caller_net,
                DEFAULT_MESH_WIRE_LIMITS,
                Arc::clone(&caller_control),
            ))
            .start()
            .await
            .expect("wire probe caller starts");

        let host_net = Network::client(
            single_endpoint(&Holder::Recipient, router_addr.clone()),
            deployment_roots(),
        );
        let host: WireProbeHostApp = App::new()
            .test_identity(WireProbeIdentity::new(
                HOST_AID,
                host_net,
                DEFAULT_MESH_WIRE_LIMITS,
                Arc::clone(&host_control),
            ))
            .actor(WireProbeActor::default().expose())
            .start()
            .await
            .expect("wire probe host starts");

        let probe_ref = caller.remote::<WireProbeActor>(aid(HOST_AID));
        let ready_probe = probe_ref.clone().with_timeout(SHORT_TIMEOUT);
        await_ready("WireProbeActor", || ready_probe.echo_count(), |c| *c == 0).await;

        // Enter the 2-digit constant-width sequence plateau (10..=99) before calibration.
        while caller_control.last_sequence() < 10 {
            let _ = probe_ref.echo_count().await.expect("advance sequence");
        }
        assert!((10..=99).contains(&caller_control.last_sequence()));

        assert_request_input_bytes_edge(&probe_ref, &caller_control).await;
        assert_reply_input_bytes_edge(&probe_ref, &host_control).await;
        assert_proof_bytes_edges(&probe_ref, &caller_control, &host_control).await;
        assert_asymmetric_ingress_limit_drop(router_addr, &host).await;

        assert_clean_shutdown(caller, "wire probe caller").await;
        assert_clean_shutdown(host, "wire probe host").await;
        assert_clean_shutdown(router, "wire probe router").await;
    })
    .await
    .expect("wire limit boundary tests complete within bound");
}

mod proto_v1 {
    use serde::{Deserialize, Serialize};

    #[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
    pub(super) struct LegacyArgs {
        pub(super) old_amount: u64,
    }

    #[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
    pub(super) struct LegacyReply {
        pub(super) legacy_code: u64,
    }

    #[derive(Clone, Debug, Default)]
    pub(super) struct SharedProto {
        pub(super) state: u64,
    }

    #[bombay::actor(remote = "SharedProto")]
    impl SharedProto {
        pub(super) const fn removed_in_v2(&self) -> u64 {
            self.state
        }

        #[expect(
            clippy::needless_pass_by_value,
            reason = "remote actor arguments must be owned for wire deserialization"
        )]
        pub(super) fn mutate(&mut self, args: LegacyArgs) -> u64 {
            self.state = self.state.saturating_add(args.old_amount);
            self.state
        }

        pub(super) const fn fetch(&self) -> LegacyReply {
            LegacyReply {
                legacy_code: self.state,
            }
        }

        pub(super) const fn health(&self) -> u64 {
            self.state
        }
    }
}

mod proto_v2 {
    use serde::{Deserialize, Serialize};

    #[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
    pub(super) struct CurrentArgs {
        pub(super) new_delta: u64,
        pub(super) reason: String,
    }

    #[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
    pub(super) struct CurrentReply {
        pub(super) status_label: String,
        pub(super) tags: Vec<u64>,
    }

    #[derive(Clone, Debug)]
    pub(super) struct SharedProto {
        pub(super) state: u64,
    }

    #[bombay::actor(remote = "SharedProto")]
    impl SharedProto {
        #[expect(
            clippy::needless_pass_by_value,
            reason = "remote actor arguments must be owned for wire deserialization"
        )]
        pub(super) fn mutate(&mut self, args: CurrentArgs) -> u64 {
            assert!(!args.reason.is_empty(), "v2 mutation requires a reason");
            self.state = self.state.saturating_add(args.new_delta);
            self.state
        }

        pub(super) fn fetch(&self) -> CurrentReply {
            CurrentReply {
                status_label: "v2-only".to_owned(),
                tags: vec![self.state],
            }
        }

        pub(super) const fn health(&self) -> u64 {
            self.state
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn protocol_version_and_schema_skew_stays_bounded_and_healthy() {
    timeout(BOUND, async {
        let [router_addr] = reserve_localhost_addresses::<1>();
        let router = start_router(router_addr.clone()).await;
        let caller = start_empty_client(CALLER_AID, router_addr.clone(), &Holder::Caller).await;

        let host_net = Network::client(
            single_endpoint(&Holder::Recipient, router_addr),
            deployment_roots(),
        );
        let host = App::new()
            .test_identity(simulated_identity(HOST_AID, host_net))
            .actor(proto_v2::SharedProto { state: 42 }.expose())
            .start()
            .await
            .expect("v2 host starts");

        let skew_ref = caller.remote::<proto_v1::SharedProto>(aid(HOST_AID));
        let ready_probe = skew_ref.clone().with_timeout(SHORT_TIMEOUT);
        await_ready("SharedProto", || ready_probe.health(), |s| *s == 42).await;

        // 1. Removed method -> Uncertain(NoReply) within bound.
        let removed = skew_ref
            .clone()
            .with_timeout(SHORT_TIMEOUT)
            .removed_in_v2()
            .await;
        assert!(
            matches!(
                removed,
                Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
            ),
            "removed v1 method must resolve Uncertain(NoReply): {removed:?}"
        );

        // 2. Mismatched argument schema -> Uncertain(NoReply), host state untouched.
        let bad_args = skew_ref
            .clone()
            .with_timeout(SHORT_TIMEOUT)
            .mutate(proto_v1::LegacyArgs { old_amount: 9 })
            .await;
        assert!(
            matches!(
                bad_args,
                Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
            ),
            "mismatched argument fields must resolve Uncertain(NoReply): {bad_args:?}"
        );
        let local_health = host
            .actor::<proto_v2::SharedProto, _>()
            .health()
            .await
            .expect("host local health after bad args");
        assert_eq!(local_health, 42);

        // 3. Incompatible reply shape -> Uncertain(Envelope(Malformed(_))).
        let bad_reply = skew_ref.clone().with_timeout(SHORT_TIMEOUT).fetch().await;
        assert!(
            matches!(
                bad_reply,
                Err(RemoteCallError::Uncertain(RemoteUncertainty::Envelope(
                    EnvelopeError::Malformed(_)
                )))
            ),
            "incompatible v2 reply shape must resolve Uncertain(Envelope(Malformed)): {bad_reply:?}"
        );

        // 4. Same RemoteRef and host remain completely healthy immediately afterward.
        let healthy = skew_ref
            .health()
            .await
            .expect("valid call succeeds immediately after skew errors");
        assert_eq!(healthy, 42);

        assert_clean_shutdown(caller, "skew caller").await;
        assert_clean_shutdown(host, "skew host").await;
        assert_clean_shutdown(router, "skew router").await;
    })
    .await
    .expect("protocol skew test completes within bound");
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LoadPhase {
    Running,
    Stopping,
}

async fn verify_midflight_caller_future_drop() {
    let [router_addr] = reserve_localhost_addresses::<1>();
    let router = start_router(router_addr.clone()).await;
    let caller = start_empty_client(CALLER_AID, router_addr.clone(), &Holder::Caller).await;

    let (entered_tx, mut entered_rx) = mpsc::channel(4);
    let (release_tx, release_rx) = watch::channel(GateState::Held);
    let gate_guard = GateReleaseGuard {
        release: release_tx,
    };
    let host_net = Network::client(
        single_endpoint(&Holder::Recipient, router_addr),
        deployment_roots(),
    );
    let host: GatedWorkerApp = App::new()
        .test_identity(simulated_identity(HOST_AID, host_net))
        .actor(
            GatedWorker {
                entered: entered_tx,
                release: release_rx,
            }
            .expose(),
        )
        .start()
        .await
        .expect("cancellation host starts");

    let worker_ref = caller.remote::<GatedWorker>(aid(HOST_AID));
    await_worker_ready(&worker_ref).await;

    let inflight_ref = worker_ref.clone().with_timeout(BOUND);
    let handle = tokio::spawn(async move { inflight_ref.hold(7).await });
    let ticket = entered_rx
        .recv()
        .await
        .expect("host entered hold(7) before cancellation");
    assert_eq!(ticket, 7);

    handle.abort();
    let cancelled = handle
        .await
        .expect_err("aborted caller task returns JoinError");
    assert!(
        cancelled.is_cancelled(),
        "caller future must observe cancellation before gate release"
    );

    gate_guard.release();

    let follow_up = worker_ref
        .fast(9)
        .await
        .expect("same RemoteRef stays healthy after mid-flight cancellation");
    assert_eq!(follow_up, 9);

    assert_clean_shutdown(caller, "cancellation caller").await;
    assert_clean_shutdown(host, "cancellation host").await;
    assert_clean_shutdown(router, "cancellation router").await;
}

fn spawn_shutdown_race_workers(
    target: &RemoteRef<CrossfireCounter, SimulatedMeshIdentity>,
    phase_rx: &watch::Receiver<LoadPhase>,
    first_ok: &Arc<Notify>,
    count: usize,
) -> JoinSet<()> {
    let mut workers = JoinSet::new();
    for _ in 0..count {
        let worker_ref = target.clone().with_timeout(LOAD_CALL_TIMEOUT);
        let worker_phase = phase_rx.clone();
        let worker_ok = Arc::clone(first_ok);
        workers.spawn(async move {
            loop {
                match worker_ref.increment(1).await {
                    Ok(_) => worker_ok.notify_one(),
                    Err(RemoteCallError::Refused(_) | RemoteCallError::Uncertain(_)) => {}
                    Err(unexpected) => {
                        panic!("unexpected load-task error during shutdown race: {unexpected:?}");
                    }
                }
                if *worker_phase.borrow() == LoadPhase::Stopping {
                    break;
                }
            }
        });
    }
    workers
}

async fn verify_simultaneous_shutdown_race_under_load() {
    let [router_addr] = reserve_localhost_addresses::<1>();
    let router = start_router(router_addr.clone()).await;
    let caller = start_empty_client(CALLER_AID, router_addr.clone(), &Holder::Caller).await;
    let host = start_crossfire_node(
        HOST_AID,
        router_addr,
        &Holder::Recipient,
        MailboxCapacity::default(),
    )
    .await;

    let target = caller.remote::<CrossfireCounter>(aid(HOST_AID));
    let ready_probe = target.clone().with_timeout(SHORT_TIMEOUT);
    await_ready("shutdown-race host", || ready_probe.total(), |t| *t == 0).await;

    let (phase_tx, phase_rx) = watch::channel(LoadPhase::Running);
    let first_ok = Arc::new(Notify::new());
    let mut workers = spawn_shutdown_race_workers(&target, &phase_rx, &first_ok, 16);

    // Prove live traffic is flowing before latching Stopping and racing shutdowns.
    first_ok.notified().await;
    phase_tx
        .send(LoadPhase::Stopping)
        .expect("load workers observe stopping phase");

    let (caller_res, host_res) = timeout(BOUND, async {
        tokio::join!(caller.shutdown_with_report(), host.shutdown_with_report())
    })
    .await
    .expect("simultaneous caller+host shutdown completes within bound");

    let caller_report = caller_res.expect("caller shuts down cleanly");
    assert_eq!(
        caller_report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        caller_report.assessment().failures(),
        ActorFailureAssessment::NoFailuresFound
    );

    let host_report = host_res.expect("host shuts down cleanly");
    assert_eq!(
        host_report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        host_report.assessment().failures(),
        ActorFailureAssessment::NoFailuresFound
    );

    let mut finished = 0_usize;
    while let Some(joined) = workers.join_next().await {
        joined.expect("load worker task terminated without panic");
        finished += 1;
    }
    assert_eq!(finished, 16);

    assert_clean_shutdown(router, "shutdown-race router").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn caller_future_drop_and_simultaneous_shutdown_race() {
    timeout(BOUND, async {
        verify_midflight_caller_future_drop().await;
        verify_simultaneous_shutdown_race_under_load().await;
    })
    .await
    .expect("cancellation and simultaneous shutdown races complete within bound");
}
