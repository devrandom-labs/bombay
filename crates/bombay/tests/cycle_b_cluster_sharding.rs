//! Nodes that divide the entities of one store: routing, handoff, fencing, and the
//! election of one replica for a table projection.
#![cfg(all(feature = "remote", feature = "durable"))]
#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

mod scripted_store;

use core::convert::Infallible;
use core::future::Future;
use core::num::NonZeroU16;
use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::{Arc, mpsc};

use bombay::RunningApp;
use bombay::durable::{
    AuthorityError, Decision, DurableStateError, Entities, EntityError, Hosted, ProjectedEvent,
    ProjectionStatus, ProjectionTables, ProtocolName, Resolution, RoutedCommand,
    RoutedStateCommand, ShardCount, ShardLeaseConfig, ShardRefusal, StateEntities,
    StateTableSchema, StoreConfig, TableChangeset, TableProjectionHosting, TableProjectionOwner,
    TableProjectionRef, TableProjector, TransactionError, WorkspaceError,
};
use bombay::prelude::*;
use bombay::remote::{ConnectionEndpoints, DeploymentId, Network};
use bombay::testing::SimulatedMeshIdentity;
use bombay_durable_drivers::fjall::FjallStore;
use bombay_durable_drivers::memory::InMemoryStore;
use bombay_durable_drivers::tempdir;
use mnesis::{AggregateState, DomainEvent, Events, Handle};
use mnesis_store::bytes::Bytes;
use mnesis_store::table::ManualClock;
use mnesis_store::{RawEventStore, Store};
use scripted_store::{CallOrigin, ScriptedStore, StoreScript};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;
use tokio::task::block_in_place;
use tokio::time::{Instant, sleep, timeout};

const FIRST: &str = "EHJvdXRlcmEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECOND: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const THIRD: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const PROOF_SECRET: u64 = 0xc1a5;

const TTL: Duration = Duration::from_secs(9);
const GUARD: Duration = Duration::from_secs(1);
/// How long a renewed lease serves its holder from the holder's clock alone: [`TTL`]
/// without [`GUARD`].
const WINDOW: Duration = Duration::from_secs(8);
/// How often a node renews its leases.
const ROUND: Duration = Duration::from_millis(2_666);
/// Longer than any correct run needs to settle, also on a busy machine.
const SETTLED: Duration = Duration::from_secs(60);

// =============================================================================
// The families every node hosts
// =============================================================================

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Account {
    cents: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, thiserror::Error)]
#[error("{held} cents do not cover {requested}")]
struct Overdrawn {
    held: u64,
    requested: u64,
}

impl DurableState for Account {
    const NAME: &'static str = "accounts";
    type Id = String;
    type Error = Overdrawn;

    fn key(id: &String) -> TableKey {
        TableKey::try_from_slice(id.as_bytes()).unwrap()
    }
}

/// Add to an account or a ledger.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
struct Deposit(u64);

/// Take from an account or a ledger.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
struct Withdraw(u64);

fn withdrawn(held: u64, Withdraw(requested): Withdraw) -> Result<u64, Overdrawn> {
    held.checked_sub(requested)
        .ok_or(Overdrawn { held, requested })
}

impl StateCommand<Account> for Deposit {
    type Reply = u64;

    fn decide(self, stored: Option<&Account>) -> Result<StateEffect<Account, u64>, Overdrawn> {
        let cents = stored.map_or(0, |account| account.cents) + self.0;
        Ok(StateEffect::persist(Account { cents }, cents))
    }
}

impl RoutedStateCommand<Account> for Deposit {
    const WIRE_NAME: &'static str = "deposit";
}

impl StateCommand<Account> for Withdraw {
    type Reply = u64;

    fn decide(self, stored: Option<&Account>) -> Result<StateEffect<Account, u64>, Overdrawn> {
        let cents = withdrawn(stored.map_or(0, |account| account.cents), self)?;
        Ok(StateEffect::persist(Account { cents }, cents))
    }
}

impl RoutedStateCommand<Account> for Withdraw {
    const WIRE_NAME: &'static str = "withdraw";
}

/// A deposit whose turn lasts until the test releases it.
struct LongDeposit {
    cents: u64,
    entered: oneshot::Sender<()>,
    release: mpsc::Receiver<()>,
}

impl StateCommand<Account> for LongDeposit {
    type Reply = u64;

    fn decide(self, stored: Option<&Account>) -> Result<StateEffect<Account, u64>, Overdrawn> {
        self.entered.send(()).unwrap();
        block_in_place(|| self.release.recv_timeout(SETTLED)).unwrap();
        Deposit(self.cents).decide(stored)
    }
}

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum Entry {
    Deposited(u64),
    Withdrawn(u64),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Total(u64);

impl AggregateState for Total {
    type Event = Entry;

    fn initial() -> Self {
        Self(0)
    }

    fn apply(self, event: &Entry) -> Self {
        Self(match event {
            Entry::Deposited(cents) => self.0 + cents,
            Entry::Withdrawn(cents) => self.0 - cents,
        })
    }
}

/// As [`Account`], recorded as events.
#[mnesis::aggregate(state = Total, error = Overdrawn, id = String)]
struct Ledger;

impl Handle<Deposit> for Ledger {
    fn handle(_: &Total, Deposit(cents): Deposit) -> Result<Option<Events<Entry>>, Overdrawn> {
        Ok(Some(Events::new(Entry::Deposited(cents))))
    }
}

impl Handle<Withdraw> for Ledger {
    fn handle(total: &Total, command: Withdraw) -> Result<Option<Events<Entry>>, Overdrawn> {
        withdrawn(total.0, command)?;
        Ok(Some(Events::new(Entry::Withdrawn(command.0))))
    }
}

impl RoutedCommand<Ledger> for Deposit {
    const WIRE_NAME: &'static str = "deposit";
}

impl RoutedCommand<Ledger> for Withdraw {
    const WIRE_NAME: &'static str = "withdraw";
}

type StateRefused = DurableStateError<Overdrawn>;

/// Why another node must serve the shard, if that is why the entity did not answer.
fn shard_refusal<Answer>(answer: Result<Answer, EntityError<Ledger>>) -> Option<ShardRefusal> {
    match answer {
        Err(EntityError::Store(stopped)) => match *stopped {
            Resolution::Authority(AuthorityError::Shard(refusal)) => Some(refusal),
            _ => None,
        },
        _ => None,
    }
}

// =============================================================================
// Nodes
// =============================================================================

fn lease() -> ShardLeaseConfig {
    ShardLeaseConfig::standard().lease(TTL, GUARD).unwrap()
}

/// Three shards, so that each of three nodes serves exactly one.
fn three_shards<Backend>(store: Store<Backend>) -> StoreConfig<Backend> {
    StoreConfig::new(store).shards(ShardCount::new(NonZeroU16::new(3).unwrap()))
}

struct Node {
    app: RunningApp,
    accounts: StateEntities<Account>,
    ledgers: Entities<Ledger>,
}

/// Host both families on an open application and let it run.
macro_rules! node_on {
    ($opening:expr) => {{
        let mut app = $opening.open().await.unwrap();
        let accounts = app
            .durable_state(
                DurableStateHosting::<Account>::new()
                    .cluster_sharded(lease())
                    .routes::<Deposit>()
                    .routes::<Withdraw>(),
            )
            .await
            .unwrap();
        let ledgers = app
            .entity(
                Ledger
                    .hosting()
                    .cluster_sharded(lease())
                    .route::<Deposit, _>()
                    .route::<Withdraw, _>(),
            )
            .await
            .unwrap();
        Node {
            app: app.ready().await.unwrap(),
            accounts,
            ledgers,
        }
    }};
}

impl Node {
    async fn deposit(&self, id: &str, cents: u64) -> Result<u64, StateRefused> {
        self.accounts.get(id).ask(Deposit(cents)).await
    }

    /// What the store holds, whoever wrote it.
    async fn stored(&self, id: &str) -> Option<u64> {
        let account = self.accounts.get(id).read().await.unwrap();
        account.map(|account| account.cents)
    }

    /// What this node answers for an account that it serves itself.
    async fn resident(&self, id: &str) -> Result<Option<u64>, StateRefused> {
        let account = self.accounts.get(id).read_linearizable().await?;
        Ok(account.map(|account| account.cents))
    }

    async fn read_routed(&self, id: &str) -> Option<u64> {
        let account = self.accounts.get(id).read_linearizable_routed().await;
        account.unwrap().map(|account| account.cents)
    }
}

/// Repeat `attempt` until it gives an answer.
async fn until_some<Answer, Attempt: Future<Output = Option<Answer>>>(
    mut attempt: impl FnMut() -> Attempt,
) -> Answer {
    let answered = async {
        loop {
            if let Some(answer) = attempt().await {
                break answer;
            }
            sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(SETTLED, answered).await.unwrap()
}

/// Wait until `node` itself serves `id`.
async fn until_served(node: &Node, id: &str) {
    until_some(async || node.resident(id).await.ok().map(drop)).await;
}

// =============================================================================
// Nodes of one mesh
// =============================================================================

fn at(address: &str) -> ConnectionEndpoints {
    ConnectionEndpoints::new(vec![address.to_owned()])
}

fn identity(node: &str, network: Network) -> SimulatedMeshIdentity {
    let deployment = DeploymentId::try_from(Box::<str>::from("cluster-sharding")).unwrap();
    SimulatedMeshIdentity::new(node.parse().unwrap(), deployment, network, PROOF_SECRET)
}

fn listening() -> SimulatedMeshIdentity {
    identity(FIRST, Network::router(at("127.0.0.1:0")))
}

/// A node that reaches the others through `router`.
fn linked(node: &str, router: &Node) -> SimulatedMeshIdentity {
    let [address] = router.app.bound_locators().try_into().unwrap();
    identity(node, Network::client(at(&address)))
}

/// A shard, and two of its entities.
#[derive(Clone, Debug)]
struct Shard {
    /// The position of the node that serves it.
    served_by: usize,
    id: String,
    neighbour: String,
}

/// Who serves every shard, once each entity is served by one of `nodes` and refused by the
/// others, which name that node. `None` while a shard moves.
async fn seats(nodes: &[(&str, &Node)]) -> Option<BTreeMap<u16, Shard>> {
    let mut shards: BTreeMap<u16, Shard> = BTreeMap::new();
    for number in 0..16 {
        let id = format!("account-{number}");
        let mut serving = None;
        let mut named = Vec::new();
        for (position, (_, node)) in nodes.iter().enumerate() {
            match node.resident(&id).await {
                Ok(_) => serving = Some(position),
                Err(DurableStateError::Shard(ShardRefusal::NotOwned {
                    shard,
                    owner: Some(owner),
                })) => named.push((shard.get(), owner.endpoint()?.to_owned())),
                Err(_moving) => return None,
            }
        }
        let served_by = serving?;
        let (shard, _) = named.first()?.clone();
        let (owner, _) = nodes.get(served_by)?;
        if named != vec![(shard, (*owner).to_owned()); nodes.len() - 1] {
            return None;
        }
        shards
            .entry(shard)
            .and_modify(|known| known.neighbour.clone_from(&id))
            .or_insert(Shard {
                served_by,
                id: id.clone(),
                neighbour: id,
            });
    }
    Some(shards)
}

/// Wait until the shards 0, 1 and 2 are served by the nodes at the positions `expected`.
async fn settled(nodes: &[(&str, &Node)], expected: [usize; 3]) -> [Shard; 3] {
    until_some(async || {
        let shards: [Shard; 3] = seats(nodes)
            .await?
            .into_values()
            .collect::<Vec<_>>()
            .try_into()
            .ok()?;
        (shards.each_ref().map(|shard| shard.served_by) == expected).then_some(shards)
    })
    .await
}

/// The store the nodes of a test share, whose clock moves only when the test moves it.
struct SharedStore {
    rows: Store<InMemoryStore>,
    clock: Arc<ManualClock>,
}

impl SharedStore {
    fn new() -> Self {
        let clock = Arc::new(ManualClock::new(1_000_000));
        let ticks: Arc<ManualClock> = Arc::clone(&clock);
        Self {
            rows: InMemoryStore::new().with_clock(ticks).into_store(),
            clock,
        }
    }

    /// Let every lease end that nobody renews from now on.
    fn expire_leases(&self) {
        self.clock
            .advance_ms(u64::try_from(TTL.as_millis()).unwrap());
    }

    async fn meshed(&self, identity: SimulatedMeshIdentity) -> Node {
        let store = three_shards(self.rows.clone());
        node_on!(App::begin().store(store).test_identity(identity))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_node_of_three_reaches_every_entity_at_its_owner() {
    let shared = SharedStore::new();
    let first = shared.meshed(listening()).await;
    let second = shared.meshed(linked(SECOND, &first)).await;
    settled(&[(FIRST, &first), (SECOND, &second)], [1, 0, 0]).await;
    let third = shared.meshed(linked(THIRD, &first)).await;
    let nodes = [(FIRST, &first), (SECOND, &second), (THIRD, &third)];
    let shards = settled(&nodes, [1, 2, 0]).await;

    for shard in &shards {
        let id = shard.id.as_str();
        for (asked, (_, node)) in (1_u64..).zip(&nodes) {
            let account = node.accounts.get(id);
            assert_eq!(
                account.ask_routed(Deposit(10)).await.unwrap(),
                asked * 10,
                "{id} at node {asked}"
            );
            let ledger = node.ledgers.get(id);
            let decided = ledger.handle_routed(Deposit(10)).await.unwrap();
            assert!(
                matches!(decided, Decision::Changed(Total(total)) if total == asked * 10),
                "{id} at node {asked}: {decided:?}"
            );
        }
        for (_, node) in &nodes {
            assert_eq!(node.read_routed(id).await, Some(30));
            let total = node.ledgers.get(id).state_routed().await;
            assert_eq!(total.unwrap(), Total(30));
            // The entity's own refusals come back typed, and change nothing.
            let refused = node.accounts.get(id).ask_routed(Withdraw(31)).await;
            let Err(DurableStateError::Rejected(overdrawn)) = refused else {
                panic!("the account must refuse: {refused:?}");
            };
            let expected = Overdrawn {
                held: 30,
                requested: 31,
            };
            assert_eq!(overdrawn, expected);
            let refused = node.ledgers.get(id).handle_routed(Withdraw(31)).await;
            assert!(
                matches!(refused, Ok(Decision::Rejected(overdrawn)) if overdrawn == expected),
                "{refused:?}"
            );
        }
        for (position, (_, node)) in nodes.iter().enumerate() {
            // Only the owner has the entities. The others forwarded every call.
            let account = node.resident(id).await;
            let ledger = node.ledgers.get(id).state().await;
            if position == shard.served_by {
                assert_eq!(account.unwrap(), Some(30));
                assert_eq!(ledger.unwrap(), Total(30));
                continue;
            }
            let Err(DurableStateError::Shard(ShardRefusal::NotOwned { owner, .. })) = account
            else {
                panic!("another node serves {id}: {account:?}");
            };
            let serving = nodes.get(shard.served_by).map(|(name, _)| *name);
            assert_eq!(owner.as_ref().and_then(|owner| owner.endpoint()), serving);
            let Some(ShardRefusal::NotOwned { owner, .. }) = shard_refusal(ledger) else {
                panic!("another node serves the ledger {id}");
            };
            assert_eq!(owner.as_ref().and_then(|owner| owner.endpoint()), serving);
        }
    }
    for node in [third, second, first] {
        node.app.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_shard_moves_to_a_joining_node_only_after_its_last_turn_ended() {
    let shared = SharedStore::new();
    let first = shared.meshed(listening()).await;
    let second = shared.meshed(linked(SECOND, &first)).await;
    let pair = [(FIRST, &first), (SECOND, &second)];
    let [_, moving, _] = settled(&pair, [1, 0, 0]).await;
    assert_ne!(moving.id, moving.neighbour);
    assert_eq!(first.deposit(&moving.id, 1).await.unwrap(), 1);

    let (entered, runs) = oneshot::channel();
    let (release, released) = mpsc::sync_channel(1);
    let account = first.accounts.get(moving.id.as_str());
    let long = LongDeposit {
        cents: 10,
        entered,
        release: released,
    };
    let turn = tokio::spawn(async move { account.ask(long).await });
    runs.await.unwrap();

    // The third node joins, and the first one hands the shard off to it.
    let third = shared.meshed(linked(THIRD, &first)).await;
    let named = until_some(async || match first.resident(&moving.neighbour).await {
        Err(DurableStateError::Shard(ShardRefusal::NotOwned { owner, .. })) => owner,
        _served => None,
    })
    .await;
    assert_eq!(named.endpoint(), Some(THIRD));
    // Until the turn ends, no node serves the shard.
    let early = until_some(async || third.resident(&moving.neighbour).await.ok());
    assert_eq!(timeout(ROUND / 8, early).await.ok(), None);

    release.send(()).unwrap();
    assert_eq!(turn.await.unwrap().unwrap(), 11);
    let nodes = [(FIRST, &first), (SECOND, &second), (THIRD, &third)];
    settled(&nodes, [1, 2, 0]).await;
    assert_eq!(third.deposit(&moving.id, 100).await.unwrap(), 111);
    assert_eq!(first.stored(&moving.id).await, Some(111));
    for node in [third, second, first] {
        node.app.shutdown().await.unwrap();
    }
}

/// How the deposits of one caller ended.
#[derive(Clone, Copy, Debug, Default)]
struct Deposited {
    accepted: u64,
    uncertain: u64,
}

/// Deposit one cent at a time through `accounts` until `stop`.
async fn keep_depositing(
    accounts: StateEntities<Account>,
    id: String,
    mut stop: oneshot::Receiver<()>,
) -> Deposited {
    let mut deposited = Deposited::default();
    while stop.try_recv() == Err(oneshot::error::TryRecvError::Empty) {
        match accounts.get(id.as_str()).ask_routed(Deposit(1)).await {
            Ok(_) => deposited.accepted += 1,
            Err(DurableStateError::Shard(_) | DurableStateError::NotApplied(_)) => {}
            Err(DurableStateError::Uncertain(_)) => deposited.uncertain += 1,
            Err(other) => panic!("a deposit cannot fail so: {other:?}"),
        }
        sleep(Duration::from_millis(5)).await;
    }
    deposited
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_shuts_down_hands_its_shard_over_without_losing_a_deposit() {
    let shared = SharedStore::new();
    let first = shared.meshed(listening()).await;
    let second = shared.meshed(linked(SECOND, &first)).await;
    settled(&[(FIRST, &first), (SECOND, &second)], [1, 0, 0]).await;
    let third = shared.meshed(linked(THIRD, &first)).await;
    let nodes = [(FIRST, &first), (SECOND, &second), (THIRD, &third)];
    let shards = settled(&nodes, [1, 2, 0]).await;

    let mut stops = Vec::new();
    let mut callers = Vec::new();
    for shard in &shards {
        for (id, node) in [(&shard.id, &first), (&shard.neighbour, &second)] {
            let (stop, stopped) = oneshot::channel();
            stops.push(stop);
            let calling = keep_depositing(node.accounts.clone(), id.clone(), stopped);
            callers.push((id.clone(), tokio::spawn(calling)));
        }
    }
    sleep(Duration::from_millis(200)).await;
    let gone = third.accounts.clone();
    third.app.shutdown().await.unwrap();
    // The store's clock stands still, so the shard moves only because it was released.
    let left = until_some(async || {
        let shards = seats(&[(FIRST, &first), (SECOND, &second)]).await?;
        (shards.len() == 3).then_some(shards)
    })
    .await;
    assert_eq!(left.keys().copied().collect::<Vec<_>>(), [0, 1, 2]);
    sleep(Duration::from_millis(200)).await;
    for stop in stops {
        stop.send(()).unwrap();
    }
    for (id, caller) in callers {
        let deposited = caller.await.unwrap();
        let stored = first.stored(&id).await.unwrap_or(0);
        assert!(deposited.accepted > 0, "{id} was never served");
        assert!(
            (deposited.accepted..=deposited.accepted + deposited.uncertain).contains(&stored),
            "{id} holds {stored} after {deposited:?}"
        );
    }
    let refused = gone.get(shards[1].id.as_str()).ask(Deposit(1)).await;
    assert!(
        matches!(refused, Err(DurableStateError::Stopped)),
        "a stopped node serves nothing: {refused:?}"
    );
    for node in [second, first] {
        node.app.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_nodes_share_one_store_on_disk() {
    let directory = tempdir().unwrap();
    let store = FjallStore::builder(directory.path())
        .open()
        .unwrap()
        .into_store();
    let first = node_on!(
        App::begin()
            .store(three_shards(store.clone()))
            .test_identity(listening())
    );
    let second = node_on!(
        App::begin()
            .store(three_shards(store.clone()))
            .test_identity(linked(SECOND, &first))
    );
    let nodes = [(FIRST, &first), (SECOND, &second)];
    let shards = settled(&nodes, [1, 0, 0]).await;
    for Shard { id, .. } in &shards {
        for (asked, (_, node)) in (1_u64..).zip(&nodes) {
            let account = node.accounts.get(id.as_str());
            assert_eq!(account.ask_routed(Deposit(5)).await.unwrap(), asked * 5);
            let ledger = node.ledgers.get(id.as_str());
            let decided = ledger.handle_routed(Deposit(5)).await.unwrap();
            assert!(
                matches!(decided, Decision::Changed(Total(total)) if total == asked * 5),
                "{decided:?}"
            );
        }
        for (_, node) in &nodes {
            assert_eq!(node.read_routed(id).await, Some(10));
        }
    }
    // The node that stays takes the other one's shard, with everything it wrote.
    let Node { app, .. } = second;
    app.shutdown().await.unwrap();
    for Shard { id, .. } in &shards {
        until_served(&first, id).await;
        assert_eq!(first.deposit(id, 1).await.unwrap(), 11);
        let decided = first.ledgers.get(id.as_str()).handle(Deposit(1)).await;
        assert!(
            matches!(decided, Ok(Decision::Changed(Total(11)))),
            "{decided:?}"
        );
    }
    first.app.shutdown().await.unwrap();
}

// =============================================================================
// Fencing: nodes that reach each other only through the store
// =============================================================================

/// A node, and the script of what its store does.
struct ScriptedNode {
    node: Node,
    script: StoreScript,
}

impl ScriptedNode {
    async fn on(shared: &SharedStore) -> Self {
        let (store, script) = ScriptedStore::over(shared.rows.clone());
        let node = node_on!(App::begin().store(three_shards(store)));
        Self { node, script }
    }
}

const ID: &str = "account";
/// An account that no other node writes to.
const UNTOUCHED: &str = "untouched";

/// A paused node whose lease ended, and the one that serves its entities since.
struct TakenOver {
    paused: ScriptedNode,
    owner: ScriptedNode,
}

/// Pause every write of a node that serves [`ID`], also those of its leases, and let
/// another node take over once the store saw them expire.
async fn taken_over(shared: &SharedStore, paused: ScriptedNode) -> TakenOver {
    shared.expire_leases();
    let owner = ScriptedNode::on(shared).await;
    until_served(&owner.node, ID).await;
    TakenOver { paused, owner }
}

#[tokio::test(start_paused = true)]
async fn the_writes_of_a_paused_node_are_refused_after_its_shard_moved() {
    let shared = SharedStore::new();
    let paused = ScriptedNode::on(&shared).await;
    for id in [ID, UNTOUCHED] {
        until_served(&paused.node, id).await;
    }
    for id in [ID, UNTOUCHED] {
        assert_eq!(paused.node.deposit(id, 10).await.unwrap(), 10);
    }

    // Two commands are on their way to the store when the node pauses.
    paused.script.hold_writes();
    let [command, untouched] = [ID, UNTOUCHED].map(|id| {
        let account = paused.node.accounts.get(id);
        tokio::spawn(async move { account.ask(Deposit(100)).await })
    });
    sleep(Duration::from_millis(1)).await;
    let TakenOver { paused, owner } = taken_over(&shared, paused).await;
    assert_eq!(owner.node.deposit(ID, 1).await.unwrap(), 11);
    paused.script.release_writes();

    // Each write names the row revision it read and the lease it was made under.
    let refused = command.await.unwrap();
    assert!(
        matches!(
            refused,
            Err(DurableStateError::Superseded { found: Some(_) })
        ),
        "the row has a newer revision: {refused:?}"
    );
    let refused = untouched.await.unwrap();
    let Err(DurableStateError::Shard(ShardRefusal::Moved { shard })) = refused else {
        panic!("only the lease can stop this write: {refused:?}");
    };
    assert_eq!(owner.node.stored(ID).await, Some(11));
    assert_eq!(owner.node.stored(UNTOUCHED).await, Some(10));
    assert_eq!(owner.node.deposit(ID, 1).await.unwrap(), 12);

    let refused = paused.node.deposit(UNTOUCHED, 100).await;
    let Err(DurableStateError::Shard(
        ShardRefusal::NotOwned { shard: named, .. } | ShardRefusal::Moved { shard: named },
    )) = refused
    else {
        panic!("a node must not write to a shard it lost: {refused:?}");
    };
    assert_eq!(named, shard);
    assert_eq!(owner.node.stored(ID).await, Some(12));
    for node in [paused.node, owner.node] {
        node.app.shutdown().await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn a_transaction_of_a_paused_node_is_refused_after_its_shard_moved() {
    let shared = SharedStore::new();
    let paused = ScriptedNode::on(&shared).await;
    until_served(&paused.node, ID).await;
    assert_eq!(paused.node.deposit(ID, 10).await.unwrap(), 10);
    paused.script.hold_writes();
    let accounts = paused.node.accounts.clone();
    let transaction = paused.node.app.transaction();
    let doubling = tokio::spawn(async move {
        transaction
            .write(&accounts, &ID.to_owned())
            .run(|rows| {
                let cents = rows
                    .get(&accounts, &ID.to_owned())?
                    .map_or(0, |account| account.cents * 2);
                rows.put(&accounts, &ID.to_owned(), &Account { cents })?;
                Ok::<_, WorkspaceError>(cents)
            })
            .await
    });
    sleep(Duration::from_millis(1)).await;
    let TakenOver { paused, owner } = taken_over(&shared, paused).await;
    assert_eq!(owner.node.deposit(ID, 1).await.unwrap(), 11);
    paused.script.release_writes();
    let refused = doubling.await.unwrap();
    assert!(
        matches!(
            refused,
            Err(TransactionError::Shard(
                ShardRefusal::Moved { .. } | ShardRefusal::NotOwned { .. }
            ))
        ),
        "{refused:?}"
    );
    assert_eq!(owner.node.stored(ID).await, Some(11));
    for node in [paused.node, owner.node] {
        node.app.shutdown().await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn the_new_owner_of_a_stream_fences_the_paused_nodes_appends() {
    let shared = SharedStore::new();
    let paused = ScriptedNode::on(&shared).await;
    until_served(&paused.node, ID).await;
    let ledger = paused.node.ledgers.get(ID);
    let decided = ledger.handle(Deposit(10)).await;
    assert!(
        matches!(decided, Ok(Decision::Changed(Total(10)))),
        "{decided:?}"
    );
    let claimed = ledger.hosting_epoch().await.unwrap().unwrap();
    paused.script.hold_writes();
    let TakenOver { paused, owner } = taken_over(&shared, paused).await;
    let successor = owner.node.ledgers.get(ID);
    let decided = successor.handle(Deposit(1)).await;
    assert!(
        matches!(decided, Ok(Decision::Changed(Total(11)))),
        "{decided:?}"
    );
    let epoch = successor.hosting_epoch().await.unwrap().unwrap();
    assert!(epoch > claimed, "{epoch:?} must follow {claimed:?}");

    // The paused node still counts on its lease, so only the epoch can stop it.
    let answer = ledger.handle(Deposit(100)).await;
    let Err(EntityError::Store(stopped)) = &answer else {
        panic!("a stale owner must not append: {answer:?}");
    };
    assert!(
        matches!(
            **stopped,
            Resolution::Authority(AuthorityError::Stale { .. })
        ),
        "{answer:?}"
    );
    assert_eq!(successor.state().await.unwrap(), Total(11));
    paused.script.release_writes();
    for node in [paused.node, owner.node] {
        node.app.shutdown().await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn a_read_past_the_lease_window_asks_the_store_whether_the_lease_still_holds() {
    let shared = SharedStore::new();
    let node = ScriptedNode::on(&shared).await;
    until_served(&node.node, ID).await;
    assert_eq!(node.node.deposit(ID, 3).await.unwrap(), 3);
    node.script.hold_writes();

    // The last renewal was at most one round ago.
    let margin = Duration::from_millis(100);
    sleep(WINDOW.checked_sub(ROUND + margin).unwrap()).await;
    let before = node.script.table_reads();
    assert_eq!(node.node.resident(ID).await.unwrap(), Some(3));
    assert_eq!(node.script.table_reads(), before);

    sleep(ROUND + margin).await;
    for confirmed in 1..=2 {
        assert_eq!(node.node.resident(ID).await.unwrap(), Some(3));
        assert_eq!(node.script.table_reads(), before + confirmed);
    }

    let TakenOver { paused, owner } = taken_over(&shared, node).await;
    assert_eq!(owner.node.deposit(ID, 1).await.unwrap(), 4);
    let stale = paused.node.resident(ID).await;
    assert!(
        matches!(
            stale,
            Err(DurableStateError::Shard(ShardRefusal::Moved { .. }))
        ),
        "a replaced balance must not be read: {stale:?}"
    );
    paused.script.release_writes();
    for node in [paused.node, owner.node] {
        node.app.shutdown().await.unwrap();
    }
}

// =============================================================================
// A table projection that several replicas host
// =============================================================================

struct Sums;

impl StateTableSchema for Sums {
    const NAME: &'static str = "sums";
}

/// Adds up every deposit in one row, so applying one twice would show.
struct SumOfDeposits;

fn sum_key() -> TableKey {
    TableKey::try_from_slice(b"sum").unwrap()
}

fn sum_in(row: &[u8]) -> u64 {
    u64::from_be_bytes(row.try_into().unwrap())
}

impl TableProjector for SumOfDeposits {
    type Event = Entry;
    type Tables = Sums;
    type Error = Infallible;

    async fn plan_batch(
        &self,
        tables: &ProjectionTables<'_, Sums>,
        batch: &[ProjectedEvent<Entry>],
    ) -> Result<TableChangeset<Sums>, Infallible> {
        let mut changes = TableChangeset::new();
        // An interrupted read voids the plan.
        let Ok(stored) = tables.get::<Sums, _>(&sum_key()).await else {
            return Ok(changes);
        };
        let deposited: u64 = batch
            .iter()
            .map(|projected| match projected.event {
                Entry::Deposited(cents) => cents,
                Entry::Withdrawn(_) => 0,
            })
            .sum();
        let sum = stored.map_or(0, |row| sum_in(&row.value)) + deposited;
        let value = Bytes::copy_from_slice(&sum.to_be_bytes());
        changes.on::<Sums, _>().put(sum_key(), value, None);
        Ok(changes)
    }
}

struct Replica {
    app: RunningApp,
    sums: TableProjectionRef<Sums>,
    script: StoreScript,
}

impl Replica {
    async fn on(shared: &SharedStore) -> Self {
        let (store, script) = ScriptedStore::over(shared.rows.clone());
        let mut app = App::begin().store(store).open().await.unwrap();
        let sums = app
            .table_projection(TableProjectionHosting::new(
                ProtocolName::try_from(Box::<str>::from("sums")).unwrap(),
                TableProjectionOwner::ClusterLease { lease_ttl: TTL },
                SumOfDeposits,
            ))
            .await
            .unwrap();
        Self {
            app: app.ready().await.unwrap(),
            sums,
            script,
        }
    }

    /// The sum once it covers every deposit made so far.
    async fn sum(&self) -> u64 {
        self.sums.follower().catch_up(3 * TTL).await.unwrap();
        let row = self.sums.table::<Sums, _>().get(&sum_key()).await.unwrap();
        row.map_or(0, |row| sum_in(&row.value))
    }

    fn status(&self) -> ProjectionStatus {
        self.sums.follower().status()
    }

    /// How many batches this replica applied.
    fn checkpoints(&self) -> usize {
        self.script
            .committed()
            .iter()
            .filter(|call| call.origin == CallOrigin::Checkpoint)
            .count()
    }
}

/// An application that records deposits and projects nothing.
struct Recorder {
    app: RunningApp,
    ledgers: Entities<Ledger>,
}

impl Recorder {
    async fn on(shared: &SharedStore) -> Self {
        let store = shared.rows.clone();
        let mut app = App::begin().store(store).open().await.unwrap();
        let ledgers = app.entity(Ledger).await.unwrap();
        let app = app.ready().await.unwrap();
        Self { app, ledgers }
    }

    async fn deposit(&self, cents: u64) {
        let decided = self.ledgers.get("ledger").handle(Deposit(cents)).await;
        assert!(matches!(decided, Ok(Decision::Changed(_))), "{decided:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn one_replica_applies_a_projection_until_it_shuts_down() {
    let shared = SharedStore::new();
    let recorder = Recorder::on(&shared).await;
    let active = Replica::on(&shared).await;
    let standby = Replica::on(&shared).await;
    recorder.deposit(5).await;
    assert_eq!(active.sum().await, 5);
    recorder.deposit(7).await;
    // The standby's readers wait for what the active replica commits.
    assert_eq!(standby.sum().await, 12);
    sleep(5 * TTL).await;
    recorder.deposit(1).await;
    assert_eq!(standby.sum().await, 13);
    assert_eq!(
        [active.status(), standby.status()],
        [ProjectionStatus::Live, ProjectionStatus::Standby]
    );
    assert_ne!(active.checkpoints(), 0);
    assert_eq!(standby.checkpoints(), 0);

    // The store's clock stands still, so only a released lease can be claimed.
    let applied = active.script.clone();
    active.app.shutdown().await.unwrap();
    let before = applied.committed().len();
    let left = Instant::now();
    recorder.deposit(100).await;
    assert_eq!(standby.sum().await, 113);
    assert!(left.elapsed() < TTL / 2, "it took {:?}", left.elapsed());
    assert_eq!(standby.status(), ProjectionStatus::Live);
    assert_eq!(standby.checkpoints(), 1);
    assert_eq!(applied.committed().len(), before);
    standby.app.shutdown().await.unwrap();
    recorder.app.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_standby_applies_the_projection_once_the_lease_of_a_paused_replica_expires() {
    let shared = SharedStore::new();
    let recorder = Recorder::on(&shared).await;
    let paused = Replica::on(&shared).await;
    let standby = Replica::on(&shared).await;
    recorder.deposit(5).await;
    assert_eq!(paused.sum().await, 5);
    let applied = paused.checkpoints();

    // The active replica stops with a batch on its way to the store.
    paused.script.hold_intake();
    paused.script.hold_writes();
    recorder.deposit(7).await;
    sleep(2 * TTL).await;
    assert_eq!(standby.status(), ProjectionStatus::Standby);
    assert_eq!(standby.checkpoints(), 0);

    shared.expire_leases();
    assert_eq!(standby.sum().await, 12);
    assert_eq!(standby.status(), ProjectionStatus::Live);

    // Its batch arrives after the standby applied the same deposit.
    paused.script.release_intake();
    paused.script.release_writes();
    recorder.deposit(1).await;
    assert_eq!(standby.sum().await, 13);
    assert_eq!(paused.sum().await, 13);
    assert_eq!(paused.checkpoints(), applied);
    assert_eq!(
        [paused.status(), standby.status()],
        [ProjectionStatus::Standby, ProjectionStatus::Live]
    );
    for app in [paused.app, standby.app, recorder.app] {
        app.shutdown().await.unwrap();
    }
}
