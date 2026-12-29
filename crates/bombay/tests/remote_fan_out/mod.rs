//! Layer 4 live mTLS `App::remote_fan_out` and `RemoteRef` query DX tests (`QUERY-01..06`).
//!
//! Mounted from `remote_app.rs` so `bombay-remote-debug`, `bombay-remote-release`, and
//! `bombay-minimum-remote` (MSRV 1.99) execute these scenarios automatically.

use core::num::{NonZeroU64, NonZeroUsize};
use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Instant;

use bombay::ports::identity::AuthorizationDenial;
use bombay::prelude::*;
use bombay::remote::{
    CollectionCompleteness, DeploymentId, DuplicateResponderPolicy, ExpectedEpoch,
    FanOutOptionsError, FanOutReadOptions, FanOutTargetPolicy, MilestoneMode, Network, NodeAid,
    OwnershipEpoch, QueryLimits, QueryRefusal, ReadConsolidation, RemoteCallError, RemoteRefusal,
    RemoteUncertainty, ResponderGrantRefusal,
};
use bombay::testing::SimulatedMeshIdentity;
use tokio::time::{sleep, timeout};

use super::network_support::network::endpoints;
use super::network_support::network::reserve_localhost_addresses;
use super::network_support::startup::ExpectStarted;

const ROUTER_AID: &str = "EHJvdXRlci1mYW4tb3V0AAAAAAAAAAAAAAAAAAAAAAAA";
const PEER_ONE_AID: &str = "EHBlZXItMQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const PEER_TWO_AID: &str = "EHBlZXItMgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const PEER_THREE_AID: &str = "EHBlZXItMwAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const PEER_DENIED_AID: &str = "EHBlZXItZGVuaWVkAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const PEER_SLOW_AID: &str = "EHBlZXItc2xvdwAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const BLACKHOLE_AID: &str = "EGJsYWNraG9sZQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const EXTRA_PEER_AID: &str = "EGV4dHJhLXBlZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CALLER_AID: &str = "DGNhbGxlci1mYW4tb3V0AAAAAAAAAAAAAAAAAAAAAAAA";

const SECRET: u64 = 0x476f;
const BOUND: Duration = Duration::from_secs(30);
const SHORT_TIMEOUT: Duration = Duration::from_millis(350);
const READY_POLL: Duration = Duration::from_millis(15);

#[derive(Clone, Debug, Default)]
struct Ledger {
    value: u64,
}

#[bombay::actor(remote)]
impl Ledger {
    const fn snapshot(&self) -> u64 {
        self.value
    }

    fn record(&mut self, delta: u64) -> u64 {
        self.value = self.value.saturating_add(delta);
        self.value
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GateState {
    Blocked,
    Released,
}

#[derive(Debug)]
struct SlowGateInner {
    state: Mutex<GateState>,
    ready: Condvar,
}

#[derive(Clone, Debug)]
struct SlowGate {
    inner: Arc<SlowGateInner>,
}

impl SlowGate {
    fn blocked() -> Self {
        Self {
            inner: Arc::new(SlowGateInner {
                state: Mutex::new(GateState::Blocked),
                ready: Condvar::new(),
            }),
        }
    }

    fn wait_until_released(&self, bound: Duration) {
        let guard = self.inner.state.lock().expect("gate lock");
        let (guard, _wait_result) = self
            .inner
            .ready
            .wait_timeout_while(guard, bound, |state| *state == GateState::Blocked)
            .expect("gate wait");
        drop(guard);
    }

    fn release(&self) {
        let mut state = self.inner.state.lock().expect("gate lock");
        *state = GateState::Released;
        self.inner.ready.notify_all();
    }
}

#[derive(Clone, Debug)]
struct SlowLedger {
    value: u64,
    gate: SlowGate,
}

#[bombay::actor(remote = "Ledger")]
impl SlowLedger {
    fn snapshot(&self) -> u64 {
        self.gate.wait_until_released(Duration::from_secs(12));
        self.value
    }

    const fn ping(&self) -> u64 {
        self.value
    }
}

fn aid(qb64: &str) -> NodeAid {
    qb64.parse().expect("valid test node AID")
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("remote-fan-out")).expect("valid deployment")
}

fn nz(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("positive usize")
}

fn epoch(value: u64) -> OwnershipEpoch {
    OwnershipEpoch::new(NonZeroU64::new(value).expect("positive epoch"))
}

fn client_network(router_address: &str) -> Network {
    Network::client(endpoints(vec![router_address.to_owned()]))
}

async fn start_router(router_address: &str) -> RunningApp {
    let app = App::begin()
        .test_identity(SimulatedMeshIdentity::new(
            aid(ROUTER_AID),
            deployment(),
            Network::router(endpoints(vec![router_address.to_owned()])),
            SECRET,
        ))
        .open()
        .await
        .expect_started("router starts");
    app.ready().await.expect_started("router starts")
}

async fn start_ledger_peer(
    node: &str,
    router_address: &str,
    initial: u64,
    configure: impl FnOnce(SimulatedMeshIdentity) -> SimulatedMeshIdentity,
) -> RunningApp {
    let mut app = App::begin()
        .test_identity(configure(SimulatedMeshIdentity::new(
            aid(node),
            deployment(),
            client_network(router_address),
            SECRET,
        )))
        .open()
        .await
        .expect_started("ledger peer starts");
    app.actor(Ledger { value: initial }.expose())
        .await
        .expect_started("ledger peer starts");
    app.ready().await.expect_started("ledger peer starts")
}

async fn await_ledger_ready(caller: &RunningApp, peer: NodeAid, expected: u64) {
    let probe = caller.remote::<Ledger>(peer).with_timeout(SHORT_TIMEOUT);
    loop {
        match probe.snapshot().await {
            Ok(value) if value == expected => return,
            Err(
                RemoteCallError::Refused(RemoteRefusal::Unreachable)
                | RemoteCallError::Uncertain(RemoteUncertainty::NoReply),
            ) => sleep(READY_POLL).await,
            other => panic!("unexpected ledger readiness probe outcome: {other:?}"),
        }
    }
}

async fn await_ledger_denied_ready(caller: &RunningApp, peer: NodeAid) {
    let probe = caller.remote::<Ledger>(peer).with_timeout(SHORT_TIMEOUT);
    loop {
        match probe.snapshot().await {
            Err(RemoteCallError::Denied(AuthorizationDenial::Forbidden)) => return,
            Err(
                RemoteCallError::Refused(RemoteRefusal::Unreachable)
                | RemoteCallError::Uncertain(RemoteUncertainty::NoReply),
            ) => sleep(READY_POLL).await,
            other => panic!("unexpected denied readiness probe outcome: {other:?}"),
        }
    }
}

async fn await_slow_ledger_ready(caller: &RunningApp, peer: NodeAid, expected: u64) {
    let probe = caller
        .remote::<SlowLedger>(peer)
        .with_timeout(SHORT_TIMEOUT);
    loop {
        match probe.ping().await {
            Ok(value) if value == expected => return,
            Err(
                RemoteCallError::Refused(RemoteRefusal::Unreachable)
                | RemoteCallError::Uncertain(RemoteUncertainty::NoReply),
            ) => sleep(READY_POLL).await,
            other => panic!("unexpected slow ledger readiness probe outcome: {other:?}"),
        }
    }
}

async fn assert_pre_send_refusals(caller: &RunningApp, peers: &[NodeAid; 3]) {
    assert_eq!(
        FanOutReadOptions::standard().with_timeout(Duration::ZERO),
        Err(FanOutOptionsError::ZeroTimeout)
    );
    assert!(matches!(
        caller.remote_fan_out::<Ledger>(Vec::new()),
        Err(RemoteRefusal::Query(QueryRefusal::EmptyFanOutTargets))
    ));
    assert!(matches!(
        caller.remote_fan_out::<Ledger>(vec![aid(PEER_ONE_AID), aid(PEER_ONE_AID)]),
        Err(RemoteRefusal::Query(QueryRefusal::DuplicateFanOutTarget))
    ));
    assert!(matches!(
        caller.remote_fan_out::<Ledger>(vec![
            aid(PEER_ONE_AID),
            aid(PEER_TWO_AID),
            aid(PEER_THREE_AID),
            aid(PEER_DENIED_AID),
            aid(EXTRA_PEER_AID),
        ]),
        Err(RemoteRefusal::Query(QueryRefusal::TooManyFanOutTargets))
    ));

    let over_cap = caller
        .remote_fan_out::<Ledger>(peers.to_vec())
        .expect("valid 3-peer fan-out")
        .with_options(FanOutReadOptions::standard().with_max_responders(nz(5)))
        .snapshot()
        .await;
    assert!(
        matches!(
            over_cap,
            Err(RemoteRefusal::Query(QueryRefusal::TooManyFanOutTargets))
        ),
        "expected TooManyFanOutTargets, got {over_cap:?}"
    );
}

async fn assert_healthy_fan_out(caller: &RunningApp, peers: &[NodeAid; 3]) {
    let all_matching = caller
        .remote_fan_out::<Ledger>(peers.to_vec())
        .expect("valid fan-out")
        .snapshot()
        .await
        .expect("AllMatching fan-out succeeds");
    assert_eq!(all_matching.completeness, CollectionCompleteness::Complete);
    assert_eq!(all_matching.denials.len(), 0);
    assert!(all_matching.failures.is_empty());
    let values: BTreeMap<NodeAid, u64> = all_matching
        .replies
        .into_iter()
        .map(|reply| (reply.responder.host.node, reply.output))
        .collect();
    assert_eq!(values.get(&aid(PEER_ONE_AID)), Some(&11));
    assert_eq!(values.get(&aid(PEER_TWO_AID)), Some(&22));
    assert_eq!(values.get(&aid(PEER_THREE_AID)), Some(&33));
}

async fn assert_all_complete_and_bounded_fan_out(caller: &RunningApp, peers: &[NodeAid; 3]) {
    let all_complete = caller
        .remote_fan_out::<Ledger>(peers.to_vec())
        .expect("valid fan-out")
        .with_options(
            FanOutReadOptions::standard()
                .with_target(FanOutTargetPolicy::AllComplete)
                .with_max_responders(nz(3)),
        )
        .snapshot()
        .await
        .expect("AllComplete fan-out succeeds");
    assert_eq!(all_complete.completeness, CollectionCompleteness::Complete);
    assert_eq!(all_complete.replies.len(), 3);
    assert_eq!(all_complete.denials.len(), 0);
    assert!(all_complete.failures.is_empty());

    let bounded = caller
        .remote_fan_out::<Ledger>(peers.to_vec())
        .expect("valid fan-out")
        .with_options(FanOutReadOptions::standard().with_max_responders(nz(2)))
        .snapshot()
        .await
        .expect("bounded fan-out succeeds");
    assert_eq!(
        bounded.completeness,
        CollectionCompleteness::ResponderBoundReached
    );
    assert_eq!(bounded.replies.len(), 2);
}

async fn assert_mixed_outcomes(caller: &RunningApp) {
    let mixed = caller
        .remote_fan_out::<Ledger>(vec![
            aid(PEER_ONE_AID),
            aid(PEER_DENIED_AID),
            aid(BLACKHOLE_AID),
        ])
        .expect("mixed 3-peer fan-out")
        .snapshot()
        .await
        .expect("mixed fan-out settles");
    assert_eq!(mixed.completeness, CollectionCompleteness::Complete);
    assert_eq!(mixed.replies.len(), 1);
    assert_eq!(mixed.replies[0].responder.host.node, aid(PEER_ONE_AID));
    assert_eq!(mixed.replies[0].output, 11);
    assert_eq!(mixed.denials.len(), 1);
    assert_eq!(mixed.denials[0].responder.host.node, aid(PEER_DENIED_AID));
    assert_eq!(mixed.denials[0].denial, AuthorizationDenial::Forbidden);
    assert_eq!(mixed.failures.len(), 1);
    assert_eq!(mixed.failures[0].peer, aid(BLACKHOLE_AID));
    assert!(
        matches!(
            mixed.failures[0].error,
            RemoteCallError::Refused(RemoteRefusal::Unreachable)
        ),
        "expected Unreachable failure for unstarted peer, got {:?}",
        mixed.failures[0].error
    );
}

async fn assert_fenced_and_remote_ref_builders(caller: &RunningApp) {
    let fenced_without_grant = caller
        .remote_fan_out::<Ledger>(vec![aid(PEER_ONE_AID)])
        .expect("valid 1-peer fan-out")
        .with_options(
            FanOutReadOptions::standard().with_expected_epoch(ExpectedEpoch::AtLeast(epoch(2))),
        )
        .snapshot()
        .await
        .expect("fenced fan-out settles");
    assert_eq!(fenced_without_grant.replies.len(), 0);
    assert_eq!(fenced_without_grant.failures.len(), 1);
    assert!(
        matches!(
            fenced_without_grant.failures[0].error,
            RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
                ResponderGrantRefusal::UnauthorizedHost
            ))
        ),
        "expected pre-send UnauthorizedHost when fenced without grant, got {:?}",
        fenced_without_grant.failures[0].error
    );

    let configured = caller
        .remote::<Ledger>(aid(PEER_ONE_AID))
        .with_expected_epoch(ExpectedEpoch::Any)
        .with_duplicate_responder_policy(DuplicateResponderPolicy::RefuseConflict)
        .with_milestones(MilestoneMode::AcceptedAndCommitted)
        .with_read_consolidation(ReadConsolidation::LatestByResponder);
    let collected = configured
        .remote_caller()
        .call_command_with_milestones::<(u64,), u64>("record", (5,))
        .await
        .expect("milestone command succeeds");
    assert!(collected.accepted.is_some());
    assert_eq!(collected.output, 16);
    assert_eq!(configured.snapshot().await.expect("configured read"), 16);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fan_out_all_matching_all_complete_mixed_outcomes_limits_and_remote_ref_builders() {
    timeout(BOUND, async {
        let [router_address] = reserve_localhost_addresses::<1>();
        let router = start_router(&router_address).await;
        let peer_one = start_ledger_peer(PEER_ONE_AID, &router_address, 11, |id| id).await;
        let peer_two = start_ledger_peer(PEER_TWO_AID, &router_address, 22, |id| id).await;
        let peer_three = start_ledger_peer(PEER_THREE_AID, &router_address, 33, |id| id).await;
        let peer_denied = start_ledger_peer(PEER_DENIED_AID, &router_address, 44, |id| {
            id.deny("snapshot")
        })
        .await;

        let caller_limits = QueryLimits {
            max_fan_out_responders: nz(4),
            ..QueryLimits::standard()
        };
        let caller = App::begin()
            .test_identity(
                SimulatedMeshIdentity::new(
                    aid(CALLER_AID),
                    deployment(),
                    client_network(&router_address),
                    SECRET,
                )
                .with_query_limits(caller_limits),
            )
            .open()
            .await
            .expect_started("caller starts");
        let caller = caller.ready().await.expect_started("caller starts");

        await_ledger_ready(&caller, aid(PEER_ONE_AID), 11).await;
        await_ledger_ready(&caller, aid(PEER_TWO_AID), 22).await;
        await_ledger_ready(&caller, aid(PEER_THREE_AID), 33).await;
        await_ledger_denied_ready(&caller, aid(PEER_DENIED_AID)).await;

        let peers = [aid(PEER_ONE_AID), aid(PEER_TWO_AID), aid(PEER_THREE_AID)];
        assert_pre_send_refusals(&caller, &peers).await;
        assert_healthy_fan_out(&caller, &peers).await;
        assert_all_complete_and_bounded_fan_out(&caller, &peers).await;
        assert_mixed_outcomes(&caller).await;
        assert_fenced_and_remote_ref_builders(&caller).await;

        caller.shutdown().await.expect("caller retires");
        peer_denied.shutdown().await.expect("peer_denied retires");
        peer_three.shutdown().await.expect("peer_three retires");
        peer_two.shutdown().await.expect("peer_two retires");
        peer_one.shutdown().await.expect("peer_one retires");
        router.shutdown().await.expect("router retires");
    })
    .await
    .expect("fan-out scenario finishes in bound");
}

async fn assert_stalled_first_verified_and_bounded(caller: &RunningApp, targets: &[NodeAid; 3]) {
    let long_timeout = Duration::from_secs(10);

    let started_first = Instant::now();
    let first_verified = caller
        .remote_fan_out::<Ledger>(targets.to_vec())
        .expect("valid fan-out")
        .with_options(
            FanOutReadOptions::standard()
                .with_consolidation(ReadConsolidation::FirstVerified)
                .with_timeout(long_timeout)
                .expect("non-zero timeout"),
        )
        .snapshot()
        .await
        .expect("FirstVerified settles");
    assert!(
        started_first.elapsed() < Duration::from_secs(4),
        "stalled peer starved FirstVerified: {:?}",
        started_first.elapsed()
    );
    assert_eq!(first_verified.replies.len(), 1);
    assert!(matches!(first_verified.replies[0].output, 101 | 202));
    assert!(first_verified.failures.is_empty());

    let started_two = Instant::now();
    let two_of_three = caller
        .remote_fan_out::<Ledger>(targets.to_vec())
        .expect("valid fan-out")
        .with_options(
            FanOutReadOptions::standard()
                .with_max_responders(nz(2))
                .with_timeout(long_timeout)
                .expect("non-zero timeout"),
        )
        .snapshot()
        .await
        .expect("2-of-3 settles");
    assert!(
        started_two.elapsed() < Duration::from_secs(4),
        "stalled peer starved max_responders = 2: {:?}",
        started_two.elapsed()
    );
    assert_eq!(
        two_of_three.completeness,
        CollectionCompleteness::ResponderBoundReached
    );
    assert_eq!(two_of_three.replies.len(), 2);
    assert!(two_of_three.failures.is_empty());
}

async fn assert_stalled_deadline_conservation(caller: &RunningApp, targets: &[NodeAid; 3]) {
    let deadline_outcome = caller
        .remote_fan_out::<Ledger>(targets.to_vec())
        .expect("valid fan-out")
        .with_options(
            FanOutReadOptions::standard()
                .with_max_responders(nz(3))
                .with_timeout(SHORT_TIMEOUT)
                .expect("non-zero timeout"),
        )
        .snapshot()
        .await
        .expect("deadline outcome settles");
    assert_eq!(
        deadline_outcome.completeness,
        CollectionCompleteness::DeadlineExpired
    );
    assert_eq!(deadline_outcome.replies.len(), 2);
    assert_eq!(deadline_outcome.failures.len(), 1);
    assert_eq!(deadline_outcome.failures[0].peer, aid(PEER_SLOW_AID));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fan_out_blackholed_peer_does_not_starve_healthy_peers_and_deadline_conserves_partial_replies()
 {
    timeout(BOUND, async {
        let [router_address] = reserve_localhost_addresses::<1>();
        let router = start_router(&router_address).await;
        let peer_one = start_ledger_peer(PEER_ONE_AID, &router_address, 101, |id| id).await;
        let peer_two = start_ledger_peer(PEER_TWO_AID, &router_address, 202, |id| id).await;
        let gate = SlowGate::blocked();
        let mut peer_slow = App::begin()
            .test_identity(SimulatedMeshIdentity::new(
                aid(PEER_SLOW_AID),
                deployment(),
                client_network(&router_address),
                SECRET,
            ))
            .open()
            .await
            .expect_started("slow peer starts");
        peer_slow
            .actor(
                SlowLedger {
                    value: 303,
                    gate: gate.clone(),
                }
                .expose(),
            )
            .await
            .expect_started("slow peer starts");
        let peer_slow = peer_slow.ready().await.expect_started("slow peer starts");
        let caller = App::begin()
            .test_identity(SimulatedMeshIdentity::new(
                aid(CALLER_AID),
                deployment(),
                client_network(&router_address),
                SECRET,
            ))
            .open()
            .await
            .expect_started("caller starts");
        let caller = caller.ready().await.expect_started("caller starts");

        await_ledger_ready(&caller, aid(PEER_ONE_AID), 101).await;
        await_ledger_ready(&caller, aid(PEER_TWO_AID), 202).await;
        await_slow_ledger_ready(&caller, aid(PEER_SLOW_AID), 303).await;

        let targets = [aid(PEER_SLOW_AID), aid(PEER_ONE_AID), aid(PEER_TWO_AID)];
        assert_stalled_first_verified_and_bounded(&caller, &targets).await;
        assert_stalled_deadline_conservation(&caller, &targets).await;

        gate.release();
        caller.shutdown().await.expect("caller retires");
        peer_slow.shutdown().await.expect("peer_slow retires");
        peer_two.shutdown().await.expect("peer_two retires");
        peer_one.shutdown().await.expect("peer_one retires");
        router.shutdown().await.expect("router retires");
    })
    .await
    .expect("blackholed fan-out finishes in bound");
}
