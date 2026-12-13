//! Adversarial distributed edge-case verification over real mTLS meshes:
//! peer restart / runtime turnover on held and cloned `RemoteRef`s, intermediate
//! `Router` drop during in-flight calls, and simultaneous duplicate `NodeAid`
//! collision isolation.
#![cfg(feature = "remote")]

mod network_support;

use core::fmt::Debug;
use core::future::Future;
use core::time::Duration;

use bombay::ports::identity::{DeploymentId, NodeAid};
use bombay::prelude::*;
use bombay::remote::{
    ConfiguredIdentity, ConnectionEndpoints, Exposed, Network, RemoteRefusal, RemoteUncertainty,
};
use bombay::testing::{SimulatedMeshIdentity, SimulatedProofError};
use bombay::{ActorFailureAssessment, RetirementAssessment, RunningApp};
use network_support::certificates::{Holder, deployment_roots, endpoints};
use network_support::network::reserve_localhost_addresses;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch};
use tokio::time::{sleep, timeout};

const ROUTER_AID: &str = "EHJvdXRlcmEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CALLER_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const HOST_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const COLLISION_AID: &str = "EGhvc3QtY29sbGlzaW9uAAAAAAAAAAAAAAAAAAAAAAAA";

const SECRET: u64 = 0x5eed;
const BOUND: Duration = Duration::from_secs(30);
const SHORT_TIMEOUT: Duration = Duration::from_millis(750);
const ROUTER_DROP_TIMEOUT: Duration = Duration::from_secs(2);
const READY_POLL: Duration = Duration::from_millis(10);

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

async fn assert_clean_shutdown<Actors: Registrations>(
    app: RunningApp<Actors, (), SimulatedMesh>,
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
