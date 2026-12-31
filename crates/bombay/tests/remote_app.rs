//! `App::identity`, `#[bombay::actor(remote)]`, `.expose()` and `app.remote`
//! between two applications on one real mTLS mesh.
#![cfg(feature = "remote")]

mod network_support;
mod remote_fan_out;
mod remote_forwarding;

#[cfg(feature = "axum")]
use bombay::ServeError;
#[cfg(feature = "axum")]
use bombay::http::Router;
use bombay::ports::identity::{
    EvidenceClaims, IdentityAssurance, ProofSubject, ProtectionInput, TenantId,
    VerificationContext, VerificationFailure, VerificationInput,
};
use bombay::prelude::*;
use bombay::remote::{
    AuthorizationDenial, AuthorizationRefusal, CompatibilityRefusal, ConnectStrategy, DeploymentId,
    IdentityStartupError, LinkKeepAlive, MeshStartupError, Network, NetworkLayout, NodeAid,
    OperationPermission, RemoteRefusal, RemoteUncertainty,
};
use bombay::testing::{SimulatedMeshIdentity, SimulatedProofError};
use bombay::{RunningApp, StartupError};
use core::num::NonZeroU64;
use core::time::Duration;
use network_support::network::endpoints;
use network_support::network::reserve_localhost_addresses;
use network_support::silent_peer::SilentPeer;
use network_support::startup::ExpectStarted;
use serde::{Deserialize, Serialize};
#[cfg(feature = "axum")]
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tokio::time::{sleep, timeout};

const HOST: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CALLER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NOBODY: &str = "EG5vYm9keQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ROUTER: &str = "EHJvdXRlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const UPSTREAM_ROUTER: &str = "EHVwc3RyZWFtAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1";
const FIRST_CLIENT: &str = "DGNsaWVudGEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECOND_CLIENT: &str = "DGNsaWVudGIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: u64 = 0x5eed;
const BOUND: Duration = Duration::from_secs(30);
const UNANSWERED: Duration = Duration::from_millis(750);
const READY_POLL: Duration = Duration::from_millis(10);
const NO_DIAL_WINDOW: Duration = Duration::from_millis(100);

#[derive(Clone, Debug, Default)]
struct Counter {
    value: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Step {
    by: u64,
}

#[bombay::actor(remote)]
impl Counter {
    fn increment(&mut self, step: Step) -> Option<u64> {
        self.value = self.value.checked_add(step.by)?;
        Some(self.value)
    }

    const fn value(&self) -> u64 {
        self.value
    }

    const fn r#type(&self) -> u64 {
        self.value
    }
}

/// A second actor exposed under `Counter`'s protocol name.
#[derive(Debug, Default)]
struct Twin {
    value: u64,
}

#[bombay::actor(remote = "Counter")]
impl Twin {
    const fn value(&self) -> u64 {
        self.value
    }
}

/// A running node and the counter it exposes.
struct CounterNode {
    app: RunningApp,
    counter: ActorRef<Counter>,
}

fn aid(qb64: &str) -> NodeAid {
    qb64.parse().expect("a valid test node AID")
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("remote-app")).expect("a valid test deployment")
}

/// A host listening on a fresh local TLS port, and the caller network that reaches it.
fn networks() -> (Network, Network) {
    let [address] = reserve_localhost_addresses::<1>();
    let host = Network::peer(Some(endpoints(vec![address.clone()])), None);
    let caller = Network::peer(None, Some(endpoints(vec![address])));
    (host, caller)
}

async fn host(
    network: Network,
    identity: impl FnOnce(SimulatedMeshIdentity) -> SimulatedMeshIdentity,
) -> CounterNode {
    exposed_node(HOST, network, identity).await
}

async fn exposed_node(
    node: &str,
    network: Network,
    identity: impl FnOnce(SimulatedMeshIdentity) -> SimulatedMeshIdentity,
) -> CounterNode {
    let mut app = App::begin()
        .test_identity(identity(SimulatedMeshIdentity::new(
            aid(node),
            deployment(),
            network,
            SECRET,
        )))
        .open()
        .await
        .expect_started("the node starts");
    let counter = app
        .actor(Counter::default().expose())
        .await
        .expect_started("the node starts");
    let app = app.ready().await.expect_started("the node starts");
    CounterNode { app, counter }
}

async fn caller(network: Network, secret: u64) -> RunningApp {
    let app = App::begin()
        .test_identity(SimulatedMeshIdentity::new(
            aid(CALLER),
            deployment(),
            network,
            secret,
        ))
        .open()
        .await
        .expect_started("the caller starts");
    app.ready().await.expect_started("the caller starts")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_calls_an_exposed_actor_that_stays_reachable_locally() {
    timeout(BOUND, async {
        let (host_network, caller_network) = networks();
        let host = host(host_network, |identity| identity).await;
        let caller = caller(caller_network, SECRET).await;
        let counter = caller.remote::<Counter>(aid(HOST));

        assert_eq!(
            counter.increment(Step { by: 2 }).await.expect("first call"),
            Some(2)
        );
        assert_eq!(
            counter
                .clone()
                .increment(Step { by: 3 })
                .await
                .expect("second call"),
            Some(5)
        );
        assert_eq!(counter.value().await.expect("remote value"), 5);
        assert_eq!(host.counter.value().await.expect("local value"), 5);

        caller.shutdown().await.expect("the caller retires");
        host.app.shutdown().await.expect("the host retires");
    })
    .await
    .expect("the round trip finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_authenticated_denial_is_denied_and_the_method_never_runs() {
    timeout(BOUND, async {
        let (host_network, caller_network) = networks();
        let host = host(host_network, |identity| identity.deny("increment")).await;
        let caller = caller(caller_network, SECRET).await;
        let counter = caller.remote::<Counter>(aid(HOST));

        let denied = counter.increment(Step { by: 7 }).await;
        assert!(
            matches!(
                denied,
                Err(RemoteCallError::Denied(AuthorizationDenial::Forbidden))
            ),
            "{denied:?}"
        );
        assert_eq!(counter.value().await.expect("an allowed method runs"), 0);

        caller.shutdown().await.expect("the caller retires");
        host.app.shutdown().await.expect("the host retires");
    })
    .await
    .expect("the denial finishes in bound");
}

/// Caller identity that verifies authentic discovery advertisements while
/// signing RPC requests with a forged secret so the host drops them unanswered.
struct ForgedRequestIdentity {
    discovery: SimulatedMeshIdentity,
    forged_requests: SimulatedMeshIdentity,
}

impl MeshIdentity for ForgedRequestIdentity {
    type Error = SimulatedProofError;

    fn node_aid(&self) -> &NodeAid {
        self.discovery.node_aid()
    }

    fn deployment(&self) -> &DeploymentId {
        self.discovery.deployment()
    }

    fn tenant(&self) -> &TenantId {
        self.discovery.tenant()
    }

    fn network(&self) -> &Network {
        self.discovery.network()
    }

    fn assurance(&self) -> IdentityAssurance {
        self.discovery.assurance()
    }

    async fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> Result<Box<[u8]>, SimulatedProofError> {
        match input.subject {
            ProofSubject::Request(_) => self.forged_requests.protect(input).await,
            _ => self.discovery.protect(input).await,
        }
    }

    async fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        match input.context {
            VerificationContext::InboundAdvertisement { .. }
            | VerificationContext::InboundWithdrawal { .. } => self.discovery.verify(input).await,
            _ => self.forged_requests.verify(input).await,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_the_host_cannot_verify_is_uncertain_and_never_runs() {
    timeout(BOUND, async {
        let (host_network, caller_network) = networks();
        let host = host(host_network, |identity| identity).await;
        let forger = App::begin()
            .test_identity(ForgedRequestIdentity {
                discovery: SimulatedMeshIdentity::new(
                    aid(CALLER),
                    deployment(),
                    caller_network,
                    SECRET,
                ),
                forged_requests: SimulatedMeshIdentity::new(
                    aid(CALLER),
                    deployment(),
                    Network::peer(None, None),
                    SECRET ^ 1,
                ),
            })
            .open()
            .await
            .expect_started("the forging caller starts");
        let forger = forger
            .ready()
            .await
            .expect_started("the forging caller starts");

        let unverified = forger
            .remote::<Counter>(aid(HOST))
            .with_timeout(UNANSWERED)
            .increment(Step { by: 1 })
            .await;
        assert!(
            matches!(
                unverified,
                Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
            ),
            "{unverified:?}"
        );
        assert_eq!(host.counter.value().await.expect("local value"), 0);

        forger.shutdown().await.expect("the forger retires");
        host.app.shutdown().await.expect("the host retires");
    })
    .await
    .expect("the unverified call finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn denied_advertisement_authority_blocks_startup_before_any_route_is_declared() {
    timeout(BOUND, async {
        let (host_network, caller_network) = networks();
        let mut app = App::begin()
            .test_identity(
                SimulatedMeshIdentity::new(aid(HOST), deployment(), host_network, SECRET)
                    .deny_advertisement(),
            )
            .open()
            .await
            .expect_started("the session opens");
        app.actor(Counter::default().expose())
            .await
            .expect_started("the actor starts");
        let refused = app.ready().await;
        let Err(StartupError::Mesh { error, started }) = refused else {
            panic!("denied advertisement authority must fail OpenApp::ready");
        };
        assert!(
            matches!(
                error,
                MeshStartupError::AdvertisementDenied(AuthorizationRefusal::Hosting)
            ),
            "expected AdvertisementDenied(Hosting), got {error:?}"
        );
        // Actor started locally and was cleanly retired during startup rollback.
        assert_eq!(started.actors().len(), 1);

        let caller = caller(caller_network, SECRET).await;
        let probe = caller
            .remote::<Counter>(aid(HOST))
            .with_timeout(UNANSWERED)
            .value()
            .await;
        assert!(
            matches!(
                probe,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
            ),
            "denied host must never advertise or expose routes: {probe:?}"
        );
        caller.shutdown().await.expect("caller retires");
    })
    .await
    .expect("denied advertisement startup check finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_version_mismatch_is_refused_pre_send_before_reaching_host() {
    timeout(BOUND, async {
        let (host_network, caller_network) = networks();
        let host = host(host_network, |identity| identity).await;
        let caller = caller(caller_network, SECRET).await;

        let expected = NonZeroU64::new(2).expect("nonzero schema version");
        let incompatible = caller
            .remote::<Counter>(aid(HOST))
            .with_schema_version(expected)
            .with_timeout(UNANSWERED)
            .increment(Step { by: 5 })
            .await;
        assert!(
            matches!(
                incompatible,
                Err(RemoteCallError::Refused(RemoteRefusal::Incompatible(
                    CompatibilityRefusal::SchemaVersionMismatch {
                        expected: exp,
                        advertised,
                    }
                ))) if exp == expected && advertised == NonZeroU64::MIN
            ),
            "mismatched schema_version must refuse pre-send: {incompatible:?}"
        );
        assert_eq!(host.counter.value().await.expect("local value"), 0);

        caller.shutdown().await.expect("caller retires");
        host.app.shutdown().await.expect("host retires");
    })
    .await
    .expect("schema mismatch pre-send check finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_secret_peer_fails_authenticated_discovery_before_sending() {
    timeout(BOUND, async {
        let (host_network, caller_network) = networks();
        let host = host(host_network, |identity| identity).await;
        let wrong_secret_caller = caller(caller_network, SECRET ^ 1).await;

        let refused = wrong_secret_caller
            .remote::<Counter>(aid(HOST))
            .with_timeout(UNANSWERED)
            .increment(Step { by: 1 })
            .await;
        assert!(
            matches!(
                refused,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
            ),
            "wrong-secret discovery must fail pre-send as Refused(Unreachable): {refused:?}"
        );
        assert_eq!(host.counter.value().await.expect("local value"), 0);

        wrong_secret_caller
            .shutdown()
            .await
            .expect("the wrong-secret caller retires");
        host.app.shutdown().await.expect("the host retires");
    })
    .await
    .expect("the wrong-secret discovery check finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unknown_node_is_refused_before_anything_is_sent() {
    timeout(BOUND, async {
        let (host_network, caller_network) = networks();
        let host = host(host_network, |identity| identity).await;
        let caller = caller(caller_network, SECRET).await;

        let missing = caller
            .remote::<Counter>(aid(NOBODY))
            .with_timeout(UNANSWERED)
            .value()
            .await;
        assert!(
            matches!(
                missing,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
            ),
            "{missing:?}"
        );

        caller.shutdown().await.expect("the caller retires");
        host.app.shutdown().await.expect("the host retires");
    })
    .await
    .expect("the refusal finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_that_shuts_down_withdraws_discovery_to_unreachable() {
    timeout(BOUND, async {
        let (host_network, caller_network) = networks();
        let host = host(host_network, |identity| identity).await;
        let caller = caller(caller_network, SECRET).await;
        let counter = caller.remote::<Counter>(aid(HOST)).with_timeout(UNANSWERED);
        assert_eq!(counter.value().await.expect("the host answers"), 0);

        host.app.shutdown().await.expect("the host retires");
        timeout(Duration::from_secs(5), async {
            loop {
                match counter.increment(Step { by: 1 }).await {
                    Err(RemoteCallError::Refused(RemoteRefusal::Unreachable)) => return,
                    Err(RemoteCallError::Uncertain(
                        RemoteUncertainty::NoReply | RemoteUncertainty::Transport,
                    )) => sleep(READY_POLL).await,
                    other => {
                        panic!("graceful host shutdown must converge to Unreachable: {other:?}")
                    }
                }
            }
        })
        .await
        .expect("signed withdrawal converges to Refused(Unreachable)");

        caller.shutdown().await.expect("the caller retires");
    })
    .await
    .expect("the shutdown withdrawal check finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn production_refuses_a_simulated_identity_before_any_actor_starts() {
    let (host_network, _) = networks();
    let refused = App::begin()
        .identity(SimulatedMeshIdentity::new(
            aid(HOST),
            deployment(),
            host_network,
            SECRET,
        ))
        .open()
        .await;
    let Err(StartupError::Mesh { error, started }) = refused else {
        panic!("a production deployment refuses simulated proofs");
    };
    assert!(
        matches!(
            error,
            MeshStartupError::Identity(IdentityStartupError::Assurance)
        ),
        "{error:?}"
    );
    assert!(started.actors().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_calls_its_own_exposed_actor_by_its_own_aid() {
    timeout(BOUND, async {
        let (host_network, _) = networks();
        let host = host(host_network, |identity| identity).await;
        let counter = host.app.remote::<Counter>(aid(HOST));

        assert_eq!(
            counter
                .increment(Step { by: 4 })
                .await
                .expect("a self call"),
            Some(4)
        );
        assert_eq!(counter.r#type().await.expect("a raw-named method"), 4);
        host.app.shutdown().await.expect("the host retires");
    })
    .await
    .expect("the self call finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_exposed_worker_pool_and_supervised_actor_answer_peers() {
    timeout(BOUND, async {
        let (pool_network, pool_caller_network) = networks();
        let mut pool = App::begin()
            .test_identity(SimulatedMeshIdentity::new(
                aid(HOST),
                deployment(),
                pool_network,
                SECRET,
            ))
            .open()
            .await
            .expect_started("the pool starts");
        pool.actor(Counter::default().workers(2).expose())
            .await
            .expect_started("the pool starts");
        let pool = pool.ready().await.expect_started("the pool starts");
        let pool_caller = caller(pool_caller_network, SECRET).await;
        let pooled = pool_caller
            .remote::<Counter>(aid(HOST))
            .increment(Step { by: 3 })
            .await;
        assert_eq!(pooled.expect("a pooled worker answers"), Some(3));
        pool_caller.shutdown().await.expect("the caller retires");
        pool.shutdown().await.expect("the pool retires");

        let (supervised_network, supervised_caller_network) = networks();
        let mut supervised = App::begin()
            .test_identity(SimulatedMeshIdentity::new(
                aid(HOST),
                deployment(),
                supervised_network,
                SECRET,
            ))
            .open()
            .await
            .expect_started("the supervised actor starts");
        let local = supervised
            .actor(Counter::default().supervise().expose())
            .await
            .expect_started("the supervised actor starts");
        let supervised = supervised
            .ready()
            .await
            .expect_started("the supervised actor starts");
        let supervised_caller = caller(supervised_caller_network, SECRET).await;
        let counter = supervised_caller.remote::<Counter>(aid(HOST));
        assert_eq!(
            counter
                .increment(Step { by: 6 })
                .await
                .expect("the supervised actor answers"),
            Some(6)
        );
        assert_eq!(local.value().await.expect("local value"), 6);
        supervised_caller
            .shutdown()
            .await
            .expect("the caller retires");
        supervised
            .shutdown()
            .await
            .expect("the supervised actor retires");
    })
    .await
    .expect("both exposures finish in bound");
}

/// A remote actor whose one pool worker stays busy until its gate opens.
#[derive(Clone, Debug)]
struct Turnstile {
    passed: u64,
    entered: Arc<Semaphore>,
    gate: Arc<Semaphore>,
}

#[bombay::actor(remote)]
impl Turnstile {
    fn pass(&mut self) -> ActorAnswer<Self> {
        self.entered.add_permits(1);
        let gate = Arc::clone(&self.gate);
        Answer::then(
            async move {
                gate.acquire()
                    .await
                    .expect("the gate stays open for the test")
                    .forget();
            },
            |turnstile: &mut Self, ()| {
                turnstile.passed += 1;
            },
        )
    }

    const fn passed(&self) -> u64 {
        self.passed
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shedding_pool_answers_a_peer_with_an_authenticated_overload() {
    timeout(BOUND, async {
        let (host_network, caller_network) = networks();
        let entered = Arc::new(Semaphore::new(0));
        let gate = Arc::new(Semaphore::new(0));
        let turnstile = Turnstile {
            passed: 0,
            entered: Arc::clone(&entered),
            gate: Arc::clone(&gate),
        };
        let mut host = App::begin()
            .test_identity(SimulatedMeshIdentity::new(
                aid(HOST),
                deployment(),
                host_network,
                SECRET,
            ))
            .open()
            .await
            .expect_started("the shedding pool starts");
        host.actor(turnstile.workers(1).backlog(0).shed_on_full().expose())
            .await
            .expect_started("the shedding pool starts");
        let host = host
            .ready()
            .await
            .expect_started("the shedding pool starts");
        let caller = caller(caller_network, SECRET).await;
        let remote = caller.remote::<Turnstile>(aid(HOST));
        // With no backlog, a call that arrives while the worker starts is shed.
        while matches!(remote.passed().await, Err(RemoteCallError::Overloaded)) {
            sleep(READY_POLL).await;
        }

        let held = remote.pass();
        tokio::pin!(held);
        // Probing only once the worker holds the call keeps the two calls
        // from racing to the pool, where the probe could shed the held one.
        tokio::select! {
            biased;
            early = &mut held => panic!("the gate is closed, got {early:?}"),
            assigned = entered.acquire() => assigned.expect("the entry stays open").forget(),
        }
        let probe = remote.passed().await;
        assert!(
            matches!(probe, Err(RemoteCallError::Overloaded)),
            "expected an authenticated overload, got {probe:?}"
        );

        gate.add_permits(1);
        held.await.expect("the held call answers");
        // The overloaded host stayed reachable: the same route answers again.
        let passed = remote.passed().await.expect("the freed worker answers");
        assert_eq!(passed, 1);
        caller.shutdown().await.expect("the caller retires");
        host.shutdown().await.expect("the host retires");
    })
    .await
    .expect("the overload settles in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_actors_exposed_under_one_protocol_are_refused_and_retire_the_first() {
    let (host_network, _) = networks();
    let mut app = App::begin()
        .test_identity(SimulatedMeshIdentity::new(
            aid(HOST),
            deployment(),
            host_network,
            SECRET,
        ))
        .open()
        .await
        .expect_started("the session opens");
    app.actor(Counter::default().expose())
        .await
        .expect_started("the first exposure starts");
    let refused = app.actor(Twin::default().expose()).await;
    let Err(StartupError::DuplicateProtocol {
        protocol,
        first,
        second,
        started,
    }) = refused
    else {
        panic!("a shared protocol is refused at startup");
    };
    assert_eq!(protocol, "Counter");
    assert_eq!(first, core::any::type_name::<Counter>());
    assert_eq!(second, core::any::type_name::<Twin>());
    // Only the first exposure had started, and it was retired.
    let [first_retired] = started.actors() else {
        panic!("one actor had started, got {started:?}");
    };
    assert_eq!(first_retired.actor(), first);
}

/// A remote actor exercising every declared operation permission.
#[derive(Debug, Default)]
struct Governed {
    state: u64,
}

#[bombay::actor(remote)]
impl Governed {
    const fn default_send(&self) -> u64 {
        self.state + 1
    }

    #[bombay(permission = "send")]
    const fn explicit_send(&self) -> u64 {
        self.state + 2
    }

    #[bombay(permission = "stop")]
    const fn halt(&mut self) -> u64 {
        self.state = 3;
        self.state
    }

    #[bombay(permission = "administer")]
    const fn reconfigure(&mut self) -> u64 {
        self.state = 4;
        self.state
    }
}

#[test]
fn remote_actor_macro_projects_declared_operation_permissions_and_fails_closed() {
    assert_eq!(
        <Governed as RemoteProtocol>::operation_permission("default_send"),
        Some(OperationPermission::Send)
    );
    assert_eq!(
        <Governed as RemoteProtocol>::operation_permission("explicit_send"),
        Some(OperationPermission::Send)
    );
    assert_eq!(
        <Governed as RemoteProtocol>::operation_permission("halt"),
        Some(OperationPermission::Stop)
    );
    assert_eq!(
        <Governed as RemoteProtocol>::operation_permission("reconfigure"),
        Some(OperationPermission::Administer)
    );
    assert_eq!(
        <Governed as RemoteProtocol>::operation_permission("unknown"),
        None
    );
    let mut actor = Governed::default();
    assert_eq!(actor.default_send(), 1);
    assert_eq!(actor.explicit_send(), 2);
    let halted = actor.halt();
    assert_eq!(halted, 3);
    let reconfigured = actor.reconfigure();
    assert_eq!(reconfigured, 4);
}

/// Wait for Zenoh's asynchronous `DeclareQueryable` route propagation across
/// router hops using a read-only `value()` query before issuing mutating calls.
async fn await_counter_ready(counter: &RemoteRef<Counter>) {
    let probe = counter.clone().with_timeout(UNANSWERED);
    loop {
        match probe.value().await {
            Ok(0) => return,
            Err(
                RemoteCallError::Refused(RemoteRefusal::Unreachable)
                | RemoteCallError::Uncertain(RemoteUncertainty::NoReply),
            ) => sleep(READY_POLL).await,
            other => panic!("unexpected readiness probe outcome: {other:?}"),
        }
    }
}

async fn assert_routed_increment(
    remote: &RemoteRef<Counter>,
    target: &CounterNode,
    by: u64,
    expected: u64,
    label: &str,
) {
    assert_eq!(
        remote.increment(Step { by }).await.expect(label),
        Some(expected)
    );
    assert_eq!(target.counter.value().await.expect("local value"), expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outbound_clients_call_each_other_and_the_router_through_an_embedded_router() {
    timeout(BOUND, async {
        let [router_address] = reserve_localhost_addresses::<1>();
        let router = exposed_node(
            ROUTER,
            Network::router(endpoints(vec![router_address.clone()])),
            |identity| identity,
        )
        .await;
        let first_client = exposed_node(
            FIRST_CLIENT,
            Network::client(endpoints(vec![router_address.clone()])),
            |identity| identity,
        )
        .await;
        let second_client = exposed_node(
            SECOND_CLIENT,
            Network::client(endpoints(vec![router_address])),
            |identity| identity.deny("type"),
        )
        .await;

        let first_to_second = first_client.app.remote::<Counter>(aid(SECOND_CLIENT));
        let second_to_first = second_client.app.remote::<Counter>(aid(FIRST_CLIENT));
        let first_to_router = first_client.app.remote::<Counter>(aid(ROUTER));
        let router_to_second = router.app.remote::<Counter>(aid(SECOND_CLIENT));
        for target in [
            &first_to_second,
            &second_to_first,
            &first_to_router,
            &router_to_second,
        ] {
            await_counter_ready(target).await;
        }

        assert_routed_increment(&first_to_second, &second_client, 4, 4, "client->client").await;
        let denied = first_to_second.r#type().await;
        assert!(
            matches!(
                denied,
                Err(RemoteCallError::Denied(AuthorizationDenial::Forbidden))
            ),
            "authenticated denial survives router forwarding: {denied:?}"
        );
        assert_routed_increment(&second_to_first, &first_client, 9, 9, "client->client").await;
        assert_routed_increment(&first_to_router, &router, 5, 5, "client->router").await;
        assert_routed_increment(&router_to_second, &second_client, 3, 7, "router->client").await;

        first_client
            .app
            .shutdown()
            .await
            .expect("first client retires");
        second_client
            .app
            .shutdown()
            .await
            .expect("second client retires");
        router.app.shutdown().await.expect("the router retires");
    })
    .await
    .expect("client-to-client routing through the embedded router finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outbound_clients_route_across_chained_embedded_routers() {
    timeout(BOUND, async {
        let [upstream_address, edge_address] = reserve_localhost_addresses::<2>();

        let upstream_router = exposed_node(
            UPSTREAM_ROUTER,
            Network::router(endpoints(vec![upstream_address.clone()])),
            |identity| identity,
        )
        .await;
        let edge_router = exposed_node(
            ROUTER,
            Network::router(endpoints(vec![edge_address.clone()]))
                .with_upstream(endpoints(vec![upstream_address.clone()])),
            |identity| identity,
        )
        .await;
        let first_client = exposed_node(
            FIRST_CLIENT,
            Network::client(endpoints(vec![edge_address])),
            |identity| identity,
        )
        .await;
        let second_client = exposed_node(
            SECOND_CLIENT,
            Network::client(endpoints(vec![upstream_address])),
            |identity| identity,
        )
        .await;

        let first_to_second = first_client.app.remote::<Counter>(aid(SECOND_CLIENT));
        await_counter_ready(&first_to_second).await;
        assert_eq!(
            first_to_second
                .increment(Step { by: 6 })
                .await
                .expect("first client calls second client across two mTLS routers"),
            Some(6)
        );
        assert_eq!(
            second_client
                .counter
                .value()
                .await
                .expect("second client local value"),
            6
        );

        first_client
            .app
            .shutdown()
            .await
            .expect("first client retires");
        second_client
            .app
            .shutdown()
            .await
            .expect("second client retires");
        edge_router
            .app
            .shutdown()
            .await
            .expect("edge router retires");
        upstream_router
            .app
            .shutdown()
            .await
            .expect("upstream router retires");
    })
    .await
    .expect("chained router forwarding finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mobile_client_fails_over_from_unreachable_primary_to_live_router_for_rpc() {
    timeout(BOUND, async {
        let [router_address] = reserve_localhost_addresses::<1>();
        let mut router_network = Network::router(endpoints(vec![router_address.clone()]));
        router_network.link_keep_alive = LinkKeepAlive::cellular();
        let router = exposed_node(ROUTER, router_network, |identity| identity).await;

        let [unused_primary] = reserve_localhost_addresses::<1>();
        assert_ne!(
            unused_primary, router_address,
            "unused primary port must not collide with live router"
        );
        let mobile_network =
            Network::mobile_client(endpoints(vec![unused_primary, router_address]));
        assert!(matches!(
            mobile_network.layout,
            NetworkLayout::Client {
                strategy: ConnectStrategy::PriorityFailover,
                ..
            }
        ));
        assert_eq!(mobile_network.link_keep_alive, LinkKeepAlive::cellular());

        let mobile_client = caller(mobile_network, SECRET).await;
        let to_router = mobile_client.remote::<Counter>(aid(ROUTER));
        await_counter_ready(&to_router).await;
        assert_routed_increment(&to_router, &router, 3, 3, "mobile failover RPC").await;

        mobile_client
            .shutdown()
            .await
            .expect("mobile client retires");
        router.app.shutdown().await.expect("the router retires");
    })
    .await
    .expect("mobile client failover RPC finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mobile_client_connects_to_primary_router_without_dialing_secondary() {
    timeout(BOUND, async {
        let [router_address] = reserve_localhost_addresses::<1>();
        let mut router_network = Network::router(endpoints(vec![router_address.clone()]));
        router_network.link_keep_alive = LinkKeepAlive::cellular();
        let router = exposed_node(ROUTER, router_network, |identity| identity).await;
        let silent_secondary = SilentPeer::bind();

        let mobile_network =
            Network::mobile_client(endpoints(vec![router_address, silent_secondary.locator()]));
        let mobile_client = caller(mobile_network, SECRET).await;
        let to_router = mobile_client.remote::<Counter>(aid(ROUTER));
        await_counter_ready(&to_router).await;
        assert_routed_increment(&to_router, &router, 2, 2, "primary mobile RPC").await;
        silent_secondary.assert_no_dial_within(NO_DIAL_WINDOW).await;

        mobile_client
            .shutdown()
            .await
            .expect("mobile client retires");
        router.app.shutdown().await.expect("the router retires");
    })
    .await
    .expect("mobile client primary-preference check finishes in bound");
}

#[test]
fn remote_actors_require_an_identity_and_a_routable_name() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/compile/fail/expose_requires_identity.rs");
    cases.compile_fail("tests/compile/fail/remote_actor_misuse.rs");
    cases.compile_fail("tests/compile/fail/remote_permission_misuse.rs");
}

#[tokio::test]
async fn an_application_without_an_identity_refuses_every_remote_call() {
    let app = App::begin().open().await.expect("the application opens");
    let app = app.ready().await.expect("the application starts");

    let refused = app.remote::<Counter>(aid(HOST)).value().await;
    assert!(
        matches!(
            refused,
            Err(RemoteCallError::Refused(RemoteRefusal::NoIdentity))
        ),
        "{refused:?}"
    );
    let refused = app.try_remote::<Counter>(aid(HOST));
    assert!(matches!(refused, Err(RemoteRefusal::NoIdentity)));
    app.shutdown().await.expect("the application retires");
}

#[cfg(feature = "axum")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mesh_node_refuses_to_serve_http_and_retires() {
    let node = caller(networks().0, SECRET).await;
    let stopped = node.shutdown_signal();
    let address = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let refused = node.serve(address, Router::new()).await;
    assert!(
        matches!(refused, Err(ServeError::MeshIdentity { shutdown: Ok(()) })),
        "{refused:?}"
    );
    assert!(stopped.is_triggered(), "the refused node has shut down");
}
