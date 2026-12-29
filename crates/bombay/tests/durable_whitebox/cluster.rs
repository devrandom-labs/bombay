//! Nodes that share one store, each with its own custodians, leases and residents.

use core::num::{NonZeroU16, NonZeroUsize};
use core::pin::pin;
use core::time::Duration;
use std::borrow::Cow;
use std::sync::Arc;

use bombay_durable_drivers::memory::InMemoryStore;
use mnesis_store::table::{
    ClockSource, ExpiryTick, ManualClock, ScanLimit, StateTableStore, TableKey, TableRange,
};
use mnesis_store::{RawEventStore, Store, StreamKey};
use serde::{Deserialize, Serialize};
use tokio::runtime::Handle;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep};

use super::scripted_store::{ScriptedStore, StoreScript};
use crate::address::ApplicationAddresses;
use crate::application::MailboxCapacity;
use crate::domain::durable::KeyBudget;
use crate::domain::placement::{ShardCount, ShardId, shard_for_key};
use crate::durable::durable_state::{OpenedDurableState, StateParts, StateTablePort};
use crate::durable::fault_escalation::{StoreFaultEscalation, StoreFaultMonitor};
use crate::durable::job::JobQueue;
use crate::durable::mnesis_port::Streams;
use crate::durable::sharding::{
    GroupStore, JoinedGroup, LayoutRecord, MemberAddress, OfferedFamily, ReachableGroups,
    ShardDispatch, ShardGroups, ShardInlet, ShardLayout, ShardPlacement, ShardTables, ShardWorker,
    SystemTable,
};
use crate::durable::state_table::{
    ExecutedOperation, OpenedTable, StateTableRequest, TableCapacity, TableRoute, execute,
};
use crate::durable::transaction::TransactionScope;
use crate::durable::{
    DurableState, DurableStateHosting, RoutedStateCommand, ShardLeaseConfig, StateCommand,
    StateEffect, StateEntities, StateTable, StateTableSchema, Transaction,
};
use crate::entity::durable::DurableEntity;
use crate::entity::{DirectoryConfig, EntityCapacity, EntityHost, InstalledEntityFamily};
use crate::ports::job::{JobQueueSchema, ManualPersistentClock, PersistentTimestamp};
use crate::topology::AppSpaces;

type Shared = ScriptedStore<InMemoryStore>;

/// How long a lease of these nodes lasts, and how early its holder stops relying on it.
pub(crate) const TTL: Duration = Duration::from_secs(15);
pub(crate) const GUARD: Duration = Duration::from_secs(3);
/// How long a lease serves its holder: [`TTL`] without [`GUARD`].
pub(crate) const HELD: Duration = Duration::from_secs(12);
pub(crate) const SHARDS: ShardCount = ShardCount::new(NonZeroU16::new(8).expect("eight"));

/// The store's clock: it keeps pace with the test's, and a test may put it ahead.
#[derive(Debug)]
pub(crate) struct StoreClock {
    started: Instant,
    ahead: ManualClock,
}

impl StoreClock {
    pub(crate) fn put_ahead(&self, by: Duration) {
        let by = u64::try_from(by.as_millis()).expect("a test's step is short");
        let _now = self.ahead.advance_ms(by);
    }
}

impl ClockSource for StoreClock {
    fn now_tick(&self) -> ExpiryTick {
        let elapsed = u64::try_from(self.started.elapsed().as_millis()).expect("a test is short");
        let now = self.ahead.now_tick().as_raw().checked_add(elapsed);
        ExpiryTick::from_raw(now.expect("a test's clock stays in range"))
    }
}

/// The store every node of a test shares.
pub(crate) struct SharedStore {
    pub(crate) rows: Store<InMemoryStore>,
    pub(crate) clock: Arc<StoreClock>,
}

impl SharedStore {
    pub(crate) fn new() -> Self {
        let clock = Arc::new(StoreClock {
            started: Instant::now(),
            ahead: ManualClock::new(1_000_000),
        });
        let ticks: Arc<StoreClock> = Arc::clone(&clock);
        Self {
            rows: InMemoryStore::new().with_clock(ticks).into_store(),
            clock,
        }
    }
}

/// Serve `table` as an application's custodian does.
pub(crate) fn serve_table(
    custodians: &mut JoinSet<()>,
    store: &Store<Shared>,
    table: StreamKey,
    monitor: &Arc<StoreFaultMonitor>,
) -> TableRoute {
    let OpenedTable {
        callers,
        mut requests,
        slots,
        ..
    } = TableRoute::open(
        table,
        StoreFaultEscalation::ReturnErrorOnly,
        Arc::clone(monitor),
        TableCapacity::callers_only(MailboxCapacity::default()),
    );
    let (store, monitor) = (store.clone(), Arc::clone(monitor));
    custodians.spawn(async move {
        let _open_while_served = slots;
        let mut running = JoinSet::new();
        while let Some(StateTableRequest { operation, reply }) = requests.recv().await {
            let call = execute(store.clone(), Arc::clone(&monitor), operation);
            running.spawn(async move {
                let ExecutedOperation { answer, .. } = call.await;
                reply.answer(answer);
            });
        }
    });
    callers
}

/// Serve the table that records the shard layout of `shared`'s store.
pub(crate) fn serve_layout(custodians: &mut JoinSet<()>, shared: &SharedStore) -> TableRoute {
    let (store, _script) = ScriptedStore::over(shared.rows.clone());
    let monitor = Arc::new(StoreFaultMonitor::new(
        StoreFaultEscalation::ReturnErrorOnly,
    ));
    serve_table(custodians, &store, layout_table(), &monitor)
}

fn layout_table() -> StreamKey {
    SystemTable::ShardMeta.key(&Streams::<()>::Dedicated)
}

/// The part of an ID before the slash, which keeps a tenant's entities together.
fn tenant_of(id: &str) -> &[u8] {
    id.split_once('/')
        .map_or(id, |(tenant, _)| tenant)
        .as_bytes()
}

pub(crate) fn row_key(id: &str) -> TableKey {
    TableKey::try_from_slice(id.as_bytes()).expect("a test's key is short and not empty")
}

pub(crate) fn shard_of(id: &str) -> ShardId {
    shard_for_key(tenant_of(id), SHARDS)
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct Account {
    pub(crate) balance: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, thiserror::Error)]
#[error("a balance of {balance} does not cover {requested}")]
pub(crate) struct Overdrawn {
    pub(crate) balance: u64,
    pub(crate) requested: u64,
}

impl DurableState for Account {
    const NAME: &'static str = "accounts";
    type Id = String;
    type Error = Overdrawn;

    fn key(id: &String) -> TableKey {
        row_key(id)
    }

    fn shard_key(id: &String) -> Cow<'_, [u8]> {
        Cow::Borrowed(tenant_of(id))
    }
}

/// Add to the balance and answer the new one.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(crate) struct Deposit(pub(crate) u64);

impl StateCommand<Account> for Deposit {
    type Reply = u64;

    fn decide(self, state: Option<&Account>) -> Result<StateEffect<Account, u64>, Overdrawn> {
        let balance = state.map_or(0, |account| account.balance) + self.0;
        Ok(StateEffect::persist(Account { balance }, balance))
    }
}

impl RoutedStateCommand<Account> for Deposit {
    const WIRE_NAME: &'static str = "deposit";
}

/// Take from the balance and answer the new one.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(crate) struct Withdraw(pub(crate) u64);

impl StateCommand<Account> for Withdraw {
    type Reply = u64;

    fn decide(self, state: Option<&Account>) -> Result<StateEffect<Account, u64>, Overdrawn> {
        let balance = state.map_or(0, |account| account.balance);
        let left = balance.checked_sub(self.0).ok_or(Overdrawn {
            balance,
            requested: self.0,
        })?;
        Ok(StateEffect::persist(Account { balance: left }, left))
    }
}

impl RoutedStateCommand<Account> for Withdraw {
    const WIRE_NAME: &'static str = "withdraw";
}

/// How many transfers a tenant made.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct Journal {
    pub(crate) transfers: u64,
}

impl DurableState for Journal {
    const NAME: &'static str = "journals";
    type Id = String;
    type Error = Overdrawn;

    fn key(id: &String) -> TableKey {
        row_key(id)
    }

    fn shard_key(id: &String) -> Cow<'_, [u8]> {
        Cow::Borrowed(tenant_of(id))
    }
}

pub(crate) struct Notices;

impl JobQueueSchema for Notices {
    const NAME: &'static str = "notices";
    type Payload = u64;
}

pub(crate) struct Prices;

impl StateTableSchema for Prices {
    const NAME: &'static str = "prices";
}

pub(crate) struct Stock;

impl StateTableSchema for Stock {
    const NAME: &'static str = "stock";
}

/// How the nodes of a test relate to each other.
#[derive(Clone)]
pub(crate) enum Placement {
    Local(ShardLayout),
    Clustered(ShardLeaseConfig),
}

impl Placement {
    pub(crate) fn clustered() -> Self {
        Self::Clustered(
            ShardLeaseConfig::standard()
                .lease(TTL, GUARD)
                .expect("the lease is longer than its guard"),
        )
    }
}

type Residents<M> = InstalledEntityFamily<DurableEntity<StateTablePort<M>>>;

/// One process: it reaches the others only through the store and its dispatches.
pub(crate) struct Node {
    pub(crate) accounts: StateEntities<Account>,
    pub(crate) journals: StateEntities<Journal>,
    pub(crate) notices: JobQueue<Notices>,
    pub(crate) prices: StateTable<Prices>,
    pub(crate) stock: StateTable<Stock>,
    pub(crate) script: StoreScript,
    pub(crate) placement: ShardPlacement,
    pub(crate) dispatches: mpsc::Receiver<ShardDispatch>,
    pub(crate) inlet: ShardInlet,
    notices_table: TableRoute,
    /// The worker that keeps this node's leases.
    leases: JoinSet<()>,
    stop: watch::Sender<Stopping>,
    _residents: Residents<Account>,
    _journal_residents: Residents<Journal>,
    _custodians: JoinSet<()>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Stopping {
    No,
    Requested,
}

async fn keep_leases(worker: ShardWorker, mut stopping: watch::Receiver<Stopping>) {
    let stop = pin!(async move {
        let _requested = stopping.wait_for(|stop| *stop == Stopping::Requested).await;
    });
    let _left = worker.run(stop).await;
}

impl Node {
    pub(crate) fn start(shared: &SharedStore, name: &str, placement: &Placement) -> Self {
        let (store, script) = ScriptedStore::over(shared.rows.clone());
        let monitor = Arc::new(StoreFaultMonitor::new(
            StoreFaultEscalation::ReturnErrorOnly,
        ));
        let mut custodians = JoinSet::new();
        let mut leases = JoinSet::new();
        let (stop, stopping) = watch::channel(Stopping::No);
        let ReachableGroups {
            mut groups,
            dispatches,
        } = ShardGroups::reachable_at(
            MemberAddress {
                endpoint: name.into(),
                sender: name.into(),
            },
            NonZeroUsize::new(64).expect("nonzero"),
        );
        let budget = KeyBudget::new(store.point_lock_keys());
        let placed = match placement {
            Placement::Local(layout) => ShardPlacement::Local(*layout),
            Placement::Clustered(config) => {
                let mut system = |table: SystemTable| {
                    let key = table.key(&Streams::<()>::Dedicated);
                    serve_table(&mut custodians, &store, key, &monitor)
                };
                let tables = ShardTables {
                    leases: system(SystemTable::ShardLeases),
                    members: system(SystemTable::ClusterMembers),
                    assigner: system(SystemTable::ShardAssigner),
                };
                let JoinedGroup { clerk, worker } = groups
                    .join(
                        config,
                        ShardLayout::Sharded(SHARDS),
                        GroupStore { tables, budget },
                    )
                    .expect("the node joins the group");
                let worker = worker.expect("the first family starts the group's worker");
                leases.spawn(keep_leases(worker, stopping));
                ShardPlacement::Clustered(clerk)
            }
        };
        let clock = ManualPersistentClock::starting_at(PersistentTimestamp::from_unix_millis(1));
        let clustered = |hosting: DurableStateHosting<Account>| match placement {
            Placement::Local(_) => hosting,
            Placement::Clustered(config) => hosting.cluster_sharded(config.clone()),
        };
        let accounts = clustered(DurableStateHosting::new())
            .clock(clock.clock())
            .routes::<Deposit>()
            .routes::<Withdraw>();
        let journals = DurableStateHosting::<Journal>::new().clock(clock.clock());
        let mut open = |name: &'static str| {
            let table = StreamKey::from_slice(name.as_bytes());
            serve_table(&mut custodians, &store, table, &monitor)
        };
        let notices_table = open(Notices::NAME);
        let prices = StateTable::new(open(Prices::NAME));
        let stock = StateTable::new(open(Stock::NAME));
        let account_rows = open(Account::NAME);
        let journal_rows = open(Journal::NAME);
        let parts = |table: TableRoute| StateParts {
            layout: match placement {
                Placement::Local(layout) => {
                    Some(LayoutRecord::new(table.to(layout_table()), *layout))
                }
                Placement::Clustered(_) => None,
            },
            table,
            budget,
            placement: placed.clone(),
        };
        let accounts = host(accounts, parts(account_rows));
        let journals = host(journals, parts(journal_rows));
        if let Some(OfferedFamily { server, offer }) = accounts.routed {
            groups.offer(offer);
            custodians.spawn(async move {
                let _served = server.run(pin!(core::future::pending::<()>())).await;
            });
        }
        Self {
            accounts: accounts.states,
            journals: journals.states,
            notices: JobQueue::stored_in(notices_table.clone(), clock.clock()),
            prices,
            stock,
            script,
            placement: placed.clone(),
            dispatches,
            inlet: groups.inlet(),
            notices_table,
            leases,
            stop,
            _residents: accounts.residents,
            _journal_residents: journals.residents,
            _custodians: custodians,
        }
    }

    #[expect(
        clippy::unused_self,
        reason = "a transaction reads as one of this node"
    )]
    pub(crate) fn transaction(&self) -> Transaction {
        TransactionScope::new(Handle::current()).transaction()
    }

    /// Let the node's leases run out without telling anyone. Its residents go on.
    pub(crate) async fn freeze_leases(&mut self) {
        self.leases.shutdown().await;
    }

    /// Leave the group as a stopping application does.
    pub(crate) async fn leave(&mut self) {
        self.stop.send_replace(Stopping::Requested);
        while self.leases.join_next().await.is_some() {}
    }

    /// The balance the store holds for account `id`, whoever wrote it.
    pub(crate) async fn stored_balance(&self, id: &str) -> Option<u64> {
        let account = self.accounts.get(id).read().await;
        account
            .expect("the store answers")
            .map(|account| account.balance)
    }

    pub(crate) async fn stored_transfers(&self, id: &str) -> Option<u64> {
        let journal = self.journals.get(id).read().await;
        journal
            .expect("the store answers")
            .map(|journal| journal.transfers)
    }

    /// The balance the serving resident answers from its memory.
    pub(crate) async fn resident_balance(&self, id: &str) -> Option<u64> {
        let account = self.accounts.get(id).read_linearizable().await;
        account
            .expect("the resident answers")
            .map(|account| account.balance)
    }

    /// How many rows the job queue holds. Every job without a unique key is one row.
    pub(crate) async fn queued(&self) -> usize {
        let page = self
            .notices_table
            .scan(TableRange::all(), ScanLimit::new(64).expect("a valid page"))
            .await
            .expect("the store answers");
        page.entries.len()
    }
}

struct HostedStates<M: DurableState> {
    states: StateEntities<M>,
    residents: Residents<M>,
    routed: Option<OfferedFamily<StateEntities<M>>>,
}

fn host<M: DurableState>(hosting: DurableStateHosting<M>, parts: StateParts) -> HostedStates<M> {
    let OpenedDurableState { port, routed, .. } =
        hosting.open(parts).expect("the store allows a page");
    let allocations = ApplicationAddresses::new();
    let residents = InstalledEntityFamily::install(
        DurableEntity::new(port.clone()),
        DirectoryConfig::default(),
        EntityCapacity::standard(),
        Arc::new(AppSpaces::default()),
        &EntityHost {
            allocations: allocations.clone(),
            executor: Handle::current(),
            mailbox_capacity: MailboxCapacity::default(),
            identity: None,
        },
    );
    let states = StateEntities::new(residents.entities(), port, allocations);
    HostedStates {
        routed: routed.serve(states.clone()),
        states,
        residents,
    }
}

/// Wait until `node` serves account `id`, for no longer than two leases.
pub(crate) async fn until_served(node: &Node, id: &str) {
    let deadline = Instant::now() + 2 * TTL;
    while node.accounts.get(id).read_linearizable().await.is_err() {
        assert!(Instant::now() < deadline, "nobody seated {id} here");
        sleep(Duration::from_millis(50)).await;
    }
}
