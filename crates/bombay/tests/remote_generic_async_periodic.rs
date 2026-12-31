//! Generic remote actors reached from caller-only nodes, remote `async fn`
//! methods, and an exposed periodic actor, between two applications on one
//! real mTLS mesh.
#![cfg(feature = "remote")]

mod network_support;

use core::time::Duration;
use std::collections::BTreeMap;

use bombay::prelude::*;
use bombay::remote::{CollectionCompleteness, DeploymentId, Network, NodeAid, OperationMutability};
use bombay::testing::SimulatedMeshIdentity;
use network_support::network::endpoints;
use network_support::network::reserve_localhost_addresses;
use network_support::startup::ExpectStarted;
use tokio::time::{sleep, timeout};

const HOST: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CALLER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: u64 = 0x5eed;
const BOUND: Duration = Duration::from_secs(30);
const BEAT: Duration = Duration::from_millis(5);

fn aid(qb64: &str) -> NodeAid {
    qb64.parse().expect("a valid test node AID")
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("remote-generic")).expect("a valid test deployment")
}

/// A host listening on a fresh local TLS port, and the caller network that reaches it.
fn networks() -> (Network, Network) {
    let [address] = reserve_localhost_addresses::<1>();
    let host = Network::peer(Some(endpoints(vec![address.clone()])), None);
    let caller = Network::peer(None, Some(endpoints(vec![address])));
    (host, caller)
}

fn identity(node: &str, network: Network) -> SimulatedMeshIdentity {
    SimulatedMeshIdentity::new(aid(node), deployment(), network, SECRET)
}

/// A node that registers no actor and has no storage backend.
async fn caller(network: Network) -> RunningApp {
    let app = App::begin()
        .test_identity(identity(CALLER, network))
        .open()
        .await
        .expect_started("the caller starts");
    app.ready().await.expect_started("the caller starts")
}

/// The storage a generic directory reads; caller-only nodes need none.
trait StoreBackend: Clone + Send + Sync + 'static {
    fn read(&self, key: &str) -> Option<u64>;
}

#[derive(Clone, Default)]
struct MemoryStore {
    entries: BTreeMap<String, u64>,
}

impl StoreBackend for MemoryStore {
    fn read(&self, key: &str) -> Option<u64> {
        self.entries.get(key).copied()
    }
}

fn store() -> MemoryStore {
    MemoryStore {
        entries: BTreeMap::from([("alpha".to_owned(), 1), ("beta".to_owned(), 2)]),
    }
}

#[derive(Clone)]
struct Directory<S = ()> {
    store: S,
}

#[bombay::actor(remote)]
impl<S: StoreBackend> Directory<S> {
    pub fn lookup(&self, key: String) -> Option<u64> {
        self.store.read(&key)
    }

    #[bombay(read_only)]
    pub async fn lookup_later(&self, key: String) -> Option<u64> {
        tokio::task::yield_now().await;
        self.store.read(&key)
    }

    pub async fn audit(&self, key: String) -> bool {
        tokio::task::yield_now().await;
        self.store.read(&key).is_some()
    }

    pub async fn explode(&self) -> u64 {
        tokio::task::yield_now().await;
        panic!("the remote async method fails after its first await");
    }
}

#[test]
fn async_methods_mutate_unless_declared_read_only_on_every_type_argument() {
    assert_eq!(
        <Directory as RemoteProtocol>::operation_mutability("lookup"),
        Some(OperationMutability::ReadOnly)
    );
    assert_eq!(
        <Directory as RemoteProtocol>::operation_mutability("lookup_later"),
        Some(OperationMutability::ReadOnly)
    );
    assert_eq!(
        <Directory as RemoteProtocol>::operation_mutability("audit"),
        Some(OperationMutability::Mutating)
    );
    assert_eq!(
        <Directory<MemoryStore> as RemoteProtocol>::PROTOCOL,
        <Directory as RemoteProtocol>::PROTOCOL
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_caller_only_node_reaches_a_generic_pool_without_its_backend() {
    timeout(BOUND, async {
        let (host_network, caller_network) = networks();
        let mut host = App::begin()
            .test_identity(identity(HOST, host_network))
            .open()
            .await
            .expect_started("the generic pool host starts");
        host.actor(Directory { store: store() }.workers(4).expose())
            .await
            .expect_started("the generic pool host starts");
        let host = host
            .ready()
            .await
            .expect_started("the generic pool host starts");
        let caller = caller(caller_network).await;
        let directory = caller.remote::<Directory>(aid(HOST));

        assert_eq!(
            directory.lookup("alpha".to_owned()).await.ok(),
            Some(Some(1))
        );
        assert_eq!(
            directory.lookup_later("beta".to_owned()).await.ok(),
            Some(Some(2))
        );
        assert_eq!(directory.audit("gamma".to_owned()).await.ok(), Some(false));

        let fan_out = caller
            .remote_fan_out::<Directory>(vec![aid(HOST)])
            .expect("a one-peer fan-out is valid");
        for read in [
            fan_out.lookup("alpha".to_owned()).await,
            fan_out.lookup_later("alpha".to_owned()).await,
        ] {
            let read = read.expect("the fan-out read is sent");
            assert_eq!(read.completeness, CollectionCompleteness::Complete);
            assert!(read.failures.is_empty());
            let outputs: Vec<_> = read.replies.into_iter().map(|reply| reply.output).collect();
            assert_eq!(outputs, [Some(1)]);
        }

        caller.shutdown().await.expect("the caller retires");
        host.shutdown().await.expect("the host retires");
    })
    .await
    .expect("the generic pool exchange finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_async_panic_is_uncertain_and_the_default_pool_restarts_its_worker() {
    timeout(BOUND, async {
        let (host_network, caller_network) = networks();
        let mut host = App::begin()
            .test_identity(identity(HOST, host_network))
            .open()
            .await
            .expect_started("the generic pool host starts");
        host.actor(Directory { store: store() }.workers(1).expose())
            .await
            .expect_started("the generic pool host starts");
        let host = host
            .ready()
            .await
            .expect_started("the generic pool host starts");
        let caller = caller(caller_network).await;
        let directory = caller.remote::<Directory>(aid(HOST));

        assert!(matches!(
            directory.explode().await,
            Err(RemoteCallError::Uncertain(_))
        ));
        let restarted = loop {
            if let Ok(value) = directory.lookup("alpha".to_owned()).await {
                break value;
            }
            sleep(BEAT).await;
        };
        assert_eq!(restarted, Some(1));

        caller.shutdown().await.expect("the caller retires");
        let report = host
            .shutdown_with_report()
            .await
            .expect("every host actor is joined");
        assert_eq!(
            report.assessment().failures(),
            bombay::ActorFailureAssessment::FailuresFound
        );
    })
    .await
    .expect("the panicking exchange finishes in bound");
}

#[derive(Clone)]
struct Accounts<S = ()> {
    store: S,
    balances: BTreeMap<String, u64>,
}

#[bombay::actor(remote)]
impl<S: StoreBackend> Accounts<S> {
    pub fn deposit(&mut self, #[bombay(route_key)] account: String, amount: u64) -> u64 {
        let opening = self.store.read(&account).unwrap_or_default();
        let balance = self.balances.entry(account).or_insert(opening);
        *balance += amount;
        *balance
    }

    pub fn balance(&self, #[bombay(route_key)] account: String) -> Option<u64> {
        self.balances.get(&account).copied()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_caller_only_node_routes_keyed_calls_into_a_generic_keyed_pool() {
    timeout(BOUND, async {
        let (host_network, caller_network) = networks();
        let mut host = App::begin()
            .test_identity(identity(HOST, host_network))
            .open()
            .await
            .expect_started("the generic keyed pool host starts");
        host.actor(
            Accounts {
                store: store(),
                balances: BTreeMap::new(),
            }
            .keyed_workers::<String>(4)
            .expose_keyed(),
        )
        .await
        .expect_started("the generic keyed pool host starts");
        let host = host
            .ready()
            .await
            .expect_started("the generic keyed pool host starts");
        let caller = caller(caller_network).await;
        let accounts = caller.remote::<Accounts>(aid(HOST));

        assert_eq!(accounts.deposit("alpha".to_owned(), 5).await.ok(), Some(6));
        assert_eq!(accounts.deposit("alpha".to_owned(), 4).await.ok(), Some(10));
        assert_eq!(accounts.deposit("gamma".to_owned(), 3).await.ok(), Some(3));
        assert_eq!(
            accounts.balance("alpha".to_owned()).await.ok(),
            Some(Some(10))
        );
        assert_eq!(accounts.balance("delta".to_owned()).await.ok(), Some(None));

        caller.shutdown().await.expect("the caller retires");
        host.shutdown().await.expect("the host retires");
    })
    .await
    .expect("the keyed exchange finishes in bound");
}

#[derive(Clone, Default)]
struct Heartbeat {
    ticks: u64,
}

#[bombay::actor(remote)]
impl Heartbeat {
    pub const fn ticks(&self) -> u64 {
        self.ticks
    }
}

impl Heartbeat {
    fn beat(&mut self) -> Answer {
        self.ticks += 1;
        Answer::deferred()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_exposed_periodic_actor_answers_peers_between_its_ticks() {
    timeout(BOUND, async {
        let (host_network, caller_network) = networks();
        let mut host = App::begin()
            .test_identity(identity(HOST, host_network))
            .open()
            .await
            .expect_started("the periodic host starts");
        let local = host
            .actor(Heartbeat::default().every(BEAT, Heartbeat::beat).expose())
            .await
            .expect_started("the periodic host starts");
        let host = host
            .ready()
            .await
            .expect_started("the periodic host starts");
        let caller = caller(caller_network).await;
        let heartbeat = caller.remote::<Heartbeat>(aid(HOST));

        let first = heartbeat.ticks().await.expect("the periodic actor answers");
        let later = loop {
            let ticks = heartbeat.ticks().await.expect("the periodic actor answers");
            if ticks > first {
                break ticks;
            }
            sleep(BEAT).await;
        };
        assert!(later > first);
        assert!(local.ticks().await.expect("local ticks") >= later);

        caller.shutdown().await.expect("the caller retires");
        host.shutdown().await.expect("the host retires");
    })
    .await
    .expect("the periodic exchange finishes in bound");
}
