//! Transactions over several durable states, several state tables and a job queue.
#![cfg(feature = "durable")]
#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

mod application_support;
mod scripted_store;

use core::convert::Infallible;
use core::future::{Future, poll_fn};
use core::num::NonZeroU32;
use core::pin::{Pin, pin};
use core::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use core::task::Poll;
use core::time::Duration;
use std::borrow::Cow;
use std::sync::Arc;
use std::thread;

use application_support::{retired_clean, within};
use bombay::RunningApp;
use bombay::durable::{
    StateEntities, StateTable, TableRow, TransactionError, TxWorkspace, WorkspaceError,
};
use bombay::prelude::*;
use bombay_durable_drivers::memory::InMemoryStore;
use bombay_test_support::assert_cancellation_safe;
use mnesis_store::Store;
use scripted_store::{CallOrigin, ScriptedStore, StoreScript, WriteFault};
use serde::{Deserialize, Serialize};
use tokio::runtime::Handle;
use tokio::sync::Barrier;
use tokio::sync::mpsc::{Receiver, Sender, channel};
use tokio::task::{JoinSet, spawn_blocking};
use tokio::time::{sleep, timeout};

const OPENING: u64 = 10_000;
/// Longer than any correct run here takes, also on a busy machine.
const NO_DEADLOCK: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Wallet {
    cents: u64,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct WalletId {
    tenant: u32,
    owner: u32,
}

const fn wallet(owner: u32) -> WalletId {
    WalletId { tenant: 7, owner }
}

fn key_of(bytes: &[u8]) -> TableKey {
    TableKey::try_from(bytes).unwrap()
}

impl DurableState for Wallet {
    const NAME: &'static str = "wallets";
    type Id = WalletId;
    type Error = Infallible;

    fn key(id: &WalletId) -> TableKey {
        key_of(&[id.tenant.to_be_bytes(), id.owner.to_be_bytes()].concat())
    }

    /// The wallets of one tenant share a shard.
    fn shard_key(id: &WalletId) -> Cow<'_, [u8]> {
        Cow::Owned(id.tenant.to_be_bytes().to_vec())
    }
}

/// Answer the wallet as the next command sees it, and change nothing.
struct Look;

impl StateCommand<Wallet> for Look {
    type Reply = Option<u64>;

    fn decide(
        self,
        stored: Option<&Wallet>,
    ) -> Result<StateEffect<Wallet, Option<u64>>, Infallible> {
        Ok(StateEffect::keep(stored.map(|wallet| wallet.cents)))
    }
}

struct Deposit(u64);

impl StateCommand<Wallet> for Deposit {
    type Reply = u64;

    fn decide(self, stored: Option<&Wallet>) -> Result<StateEffect<Wallet, u64>, Infallible> {
        let cents = stored.map_or(0, |wallet| wallet.cents) + self.0;
        Ok(StateEffect::persist(Wallet { cents }, cents))
    }
}

/// Whether the wallets of one tenant may be drawn from.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
enum Policy {
    Open,
    Frozen,
}

impl DurableState for Policy {
    const NAME: &'static str = "policies";
    type Id = u32;
    type Error = Infallible;

    fn key(tenant: &u32) -> TableKey {
        key_of(&tenant.to_be_bytes())
    }

    fn shard_key(tenant: &u32) -> Cow<'_, [u8]> {
        Cow::Owned(tenant.to_be_bytes().to_vec())
    }
}

struct Set(Policy);

impl StateCommand<Policy> for Set {
    type Reply = ();

    fn decide(self, _: Option<&Policy>) -> Result<StateEffect<Policy, ()>, Infallible> {
        Ok(StateEffect::persist(self.0, ()))
    }
}

/// A wallet that names no shard key, so each one has a shard of its own.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Purse {
    cents: u64,
}

impl DurableState for Purse {
    const NAME: &'static str = "purses";
    type Id = u32;
    type Error = Infallible;

    fn key(id: &u32) -> TableKey {
        key_of(&id.to_be_bytes())
    }
}

#[derive(Debug, thiserror::Error)]
enum TransferRefusal {
    #[error("{held} cents do not cover {requested}")]
    TooLittle { held: u64, requested: u64 },
    #[error("the tenant's wallets are frozen")]
    Frozen,
    #[error(transparent)]
    Workspace(#[from] WorkspaceError),
}

#[derive(Clone, Copy, Debug)]
struct Transfer {
    from: WalletId,
    to: WalletId,
    cents: u64,
}

impl Transfer {
    fn decide(
        &self,
        wallets: &StateEntities<Wallet>,
        rows: &mut TxWorkspace<'_>,
    ) -> Result<(), TransferRefusal> {
        let from = rows.get(wallets, &self.from)?.map_or(0, |held| held.cents);
        let to = rows.get(wallets, &self.to)?.map_or(0, |held| held.cents);
        let cents = from
            .checked_sub(self.cents)
            .ok_or(TransferRefusal::TooLittle {
                held: from,
                requested: self.cents,
            })?;
        rows.put(wallets, &self.from, &Wallet { cents })?;
        let cents = to + self.cents;
        rows.put(wallets, &self.to, &Wallet { cents })?;
        Ok(())
    }

    async fn run(
        self,
        app: &RunningApp,
        wallets: &StateEntities<Wallet>,
    ) -> Result<(), TransactionError<TransferRefusal>> {
        app.transaction()
            .write(wallets, &self.from)
            .write(wallets, &self.to)
            .run(|rows| self.decide(wallets, rows))
            .await
    }
}

/// What the store holds, whoever wrote it.
async fn stored(wallets: &StateEntities<Wallet>, id: WalletId) -> Option<u64> {
    let wallet = wallets.get(id).read().await.unwrap();
    wallet.map(|wallet| wallet.cents)
}

/// What the entity's actor answers from its memory.
async fn resident(wallets: &StateEntities<Wallet>, id: WalletId) -> Option<u64> {
    let wallet = wallets.get(id).read_linearizable().await.unwrap();
    wallet.map(|wallet| wallet.cents)
}

/// Run the first transaction of a store, which also records how its rows map to shards. The
/// writes a test counts and scripts afterwards are then those of its own transactions.
async fn lay_out(app: &RunningApp, wallets: &StateEntities<Wallet>) {
    app.transaction()
        .write(wallets, &wallet(0))
        .run(|_rows| Ok::<_, Infallible>(()))
        .await
        .unwrap();
}

/// One application over a store that a test can script.
struct Bank {
    app: RunningApp,
    wallets: StateEntities<Wallet>,
    policies: StateEntities<Policy>,
    script: StoreScript,
}

impl Bank {
    async fn over(store: &Store<InMemoryStore>) -> Self {
        let (scripted, script) = ScriptedStore::over(store.clone());
        let mut app = App::begin().store(scripted).open().await.unwrap();
        let wallets = app
            .durable_state(DurableStateHosting::<Wallet>::new())
            .await
            .unwrap();
        let policies = app
            .durable_state(DurableStateHosting::<Policy>::new())
            .await
            .unwrap();
        let app = app.ready().await.unwrap();
        lay_out(&app, &wallets).await;
        Self {
            app,
            wallets,
            policies,
            script,
        }
    }

    async fn open() -> Self {
        Self::over(&Store::new(InMemoryStore::new())).await
    }

    async fn fund(&self, owners: impl IntoIterator<Item = u32>, cents: u64) {
        for owner in owners {
            let held = self.wallets.get(wallet(owner)).ask(Deposit(cents)).await;
            assert_eq!(held.unwrap(), cents);
        }
    }

    async fn close(self) {
        let _report = retired_clean(self.app).await;
    }
}

// =============================================================================
// Concurrent transactions
// =============================================================================

/// How many transfers one caller made, written in the transaction of each transfer.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Receipts(u64);

impl DurableState for Receipts {
    const NAME: &'static str = "receipts";
    type Id = u32;
    type Error = Infallible;

    fn key(caller: &u32) -> TableKey {
        key_of(&caller.to_be_bytes())
    }

    /// The receipts of tenant 7, beside its wallets.
    fn shard_key(_: &u32) -> Cow<'_, [u8]> {
        Cow::Owned(wallet(0).tenant.to_be_bytes().to_vec())
    }
}

struct CountReceipts;

impl StateCommand<Receipts> for CountReceipts {
    type Reply = u64;

    fn decide(self, stored: Option<&Receipts>) -> Result<StateEffect<Receipts, u64>, Infallible> {
        Ok(StateEffect::keep(stored.map_or(0, |receipts| receipts.0)))
    }
}

/// The transfer caller `caller` makes in every round. Every wallet is in four of them.
fn transfer_of(caller: u32) -> Transfer {
    let step = 1 + caller / 4;
    Transfer {
        from: wallet(caller % 4),
        to: wallet((caller + step) % 4),
        cents: u64::from(caller) + 1,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn eight_callers_transfer_at_once_and_lose_and_create_nothing() {
    const CALLERS: u32 = 8;
    const ROUNDS: u64 = 25;
    let mut app = App::begin()
        .store(InMemoryStore::new())
        .open()
        .await
        .unwrap();
    let wallets = app
        .durable_state(DurableStateHosting::<Wallet>::new())
        .await
        .unwrap();
    let receipts = app
        .durable_state(DurableStateHosting::<Receipts>::new())
        .await
        .unwrap();
    let app = Arc::new(app.ready().await.unwrap());
    for owner in 0..4 {
        let _opened = wallets
            .get(wallet(owner))
            .ask(Deposit(OPENING))
            .await
            .unwrap();
    }

    let start = Arc::new(Barrier::new(8));
    let mut callers = JoinSet::new();
    for caller in 0..CALLERS {
        let (app, start) = (Arc::clone(&app), Arc::clone(&start));
        let (wallets, receipts) = (wallets.clone(), receipts.clone());
        callers.spawn(async move {
            let transfer = transfer_of(caller);
            start.wait().await;
            for round in 1..=ROUNDS {
                let committed = app
                    .transaction()
                    .write(&wallets, &transfer.from)
                    .write(&wallets, &transfer.to)
                    .write(&receipts, &caller)
                    .run(|rows| -> Result<u64, TransferRefusal> {
                        transfer.decide(&wallets, rows)?;
                        let made = rows.get(&receipts, &caller)?.map_or(0, |made| made.0) + 1;
                        rows.put(&receipts, &caller, &Receipts(made))?;
                        Ok(made)
                    })
                    .await;
                assert_eq!(committed.unwrap(), round);
                // Whoever sees the commit return reads it, from memory and in a command.
                let own = receipts.get(caller);
                assert_eq!(
                    own.read_linearizable().await.unwrap().as_deref(),
                    Some(&Receipts(round))
                );
                assert_eq!(own.ask(CountReceipts).await.unwrap(), round);
            }
        });
    }
    timeout(NO_DEADLOCK, callers.join_all()).await.unwrap();

    let mut expected = [OPENING; 4];
    for transfer in (0..CALLERS).map(transfer_of) {
        let [from, to] = [transfer.from, transfer.to].map(|id| usize::try_from(id.owner).unwrap());
        expected[from] -= ROUNDS * transfer.cents;
        expected[to] += ROUNDS * transfer.cents;
    }
    assert_eq!(expected.iter().sum::<u64>(), 4 * OPENING);
    for (owner, expected) in (0..).zip(expected) {
        let id = wallet(owner);
        assert_eq!(stored(&wallets, id).await, Some(expected), "{id:?}");
        assert_eq!(resident(&wallets, id).await, Some(expected), "{id:?}");
        assert_eq!(wallets.get(id).ask(Look).await.unwrap(), Some(expected));
    }
    let app = Arc::try_unwrap(app).unwrap();
    let _report = retired_clean(app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transactions_that_name_two_wallets_in_opposite_orders_never_wait_for_each_other() {
    const ROUNDS: u64 = 200;
    let bank = Arc::new(Bank::open().await);
    bank.fund([1, 2], OPENING).await;
    let start = Arc::new(Barrier::new(2));
    let mut callers = JoinSet::new();
    for (from, to, cents) in [(1, 2, 3), (2, 1, 5)] {
        let (bank, start) = (Arc::clone(&bank), Arc::clone(&start));
        callers.spawn(async move {
            let transfer = Transfer {
                from: wallet(from),
                to: wallet(to),
                cents,
            };
            start.wait().await;
            for _round in 0..ROUNDS {
                transfer.run(&bank.app, &bank.wallets).await.unwrap();
            }
        });
    }
    timeout(NO_DEADLOCK, callers.join_all()).await.unwrap();
    let gained = ROUNDS * 2;
    assert_eq!(
        resident(&bank.wallets, wallet(1)).await,
        Some(OPENING + gained)
    );
    assert_eq!(
        resident(&bank.wallets, wallet(2)).await,
        Some(OPENING - gained)
    );
}

/// Poll `future` until `reached`, and give it back unfinished.
async fn until_reached<Run: Future + Unpin>(run: &mut Run, reached: impl Fn() -> bool) {
    within(poll_fn(|context| {
        if reached() {
            return Poll::Ready(());
        }
        let ended = Pin::new(&mut *run).poll(context).is_ready();
        assert!(!ended, "the run ended before the store saw its commit");
        context.waker().wake_by_ref();
        Poll::Pending
    }))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_is_only_read_must_stand_until_the_commit() {
    let store = Store::new(InMemoryStore::new());
    let here = Bank::over(&store).await;
    here.fund([1], 100).await;
    here.policies
        .get(7_u32)
        .ask(Set(Policy::Open))
        .await
        .unwrap();
    let tries = AtomicU32::new(0);
    let withdraw = || {
        here.app
            .transaction()
            .read(&here.policies, &7)
            .write(&here.wallets, &wallet(1))
            .run(|rows| -> Result<u64, TransferRefusal> {
                tries.fetch_add(1, Ordering::AcqRel);
                if rows.get(&here.policies, &7)? != Some(Policy::Open) {
                    return Err(TransferRefusal::Frozen);
                }
                let held = rows
                    .get(&here.wallets, &wallet(1))?
                    .map_or(0, |held| held.cents);
                let cents = held - 10;
                rows.put(&here.wallets, &wallet(1), &Wallet { cents })?;
                Ok(cents)
            })
    };
    assert_eq!(withdraw().await.unwrap(), 90);
    assert_eq!(tries.swap(0, Ordering::AcqRel), 1);

    // Another process freezes the tenant once this one decided on the open policy, and
    // before its commit. Neither writes a row that the other one writes.
    let elsewhere = Bank::over(&store).await;
    here.script.hold_writes();
    let offered = here.script.table_writes();
    let mut skewed = Box::pin(withdraw());
    until_reached(&mut skewed, || here.script.table_writes() > offered).await;
    elsewhere
        .policies
        .get(7_u32)
        .ask(Set(Policy::Frozen))
        .await
        .unwrap();
    here.script.release_writes();
    let refused = within(skewed).await;
    assert!(
        matches!(
            refused,
            Err(TransactionError::Rejected(TransferRefusal::Frozen))
        ),
        "{refused:?}"
    );
    assert_eq!(tries.load(Ordering::Acquire), 2);
    assert_eq!(stored(&here.wallets, wallet(1)).await, Some(90));
    assert_eq!(resident(&here.wallets, wallet(1)).await, Some(90));
    elsewhere.close().await;
    here.close().await;
}

// =============================================================================
// Jobs
// =============================================================================

struct Notices;

impl JobQueueSchema for Notices {
    const NAME: &'static str = "notices";
    type Payload = u64;
}

struct Notifier {
    sent: Sender<u64>,
}

impl JobWorker<Notices> for Notifier {
    type Error = Infallible;

    async fn run(&self, attempt: JobAttempt<u64>) -> Result<JobOutcome, Infallible> {
        self.sent.send(*attempt.payload()).await.unwrap();
        Ok(JobOutcome::Done)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_is_enqueued_exactly_when_its_transaction_commits() {
    let (scripted, script) = ScriptedStore::over(Store::new(InMemoryStore::new()));
    let (sent, mut notices): (_, Receiver<u64>) = channel(8);
    let mut app = App::begin().store(scripted).open().await.unwrap();
    let wallets = app
        .durable_state(DurableStateHosting::<Wallet>::new())
        .await
        .unwrap();
    let timings = JobTimings::standard(Duration::from_secs(30)).unwrap();
    let queue = app
        .job_queue(JobQueueHosting::<Notices, _>::new(
            Notifier { sent },
            timings,
        ))
        .await
        .unwrap();
    let app = app.ready().await.unwrap();
    lay_out(&app, &wallets).await;
    let _opened = wallets.get(wallet(1)).ask(Deposit(50)).await.unwrap();
    let pay = |cents: u64| {
        let transfer = Transfer {
            from: wallet(1),
            to: wallet(2),
            cents,
        };
        app.transaction()
            .write(&wallets, &transfer.from)
            .write(&wallets, &transfer.to)
            .with_job_queue(&queue)
            .run({
                let (wallets, queue) = (&wallets, &queue);
                move |rows| -> Result<(), TransferRefusal> {
                    // Staged before the decision that may still refuse everything.
                    rows.enqueue(queue, JobChange::Enqueue(JobDraft::new(cents)))?;
                    transfer.decide(wallets, rows)
                }
            })
    };

    let before = script.committed().len();
    let refused = pay(51).await;
    assert!(
        matches!(
            refused,
            Err(TransactionError::Rejected(TransferRefusal::TooLittle {
                held: 50,
                requested: 51,
            }))
        ),
        "{refused:?}"
    );
    assert_eq!(script.committed().len(), before);
    script.fault_writes([WriteFault::Refuse]);
    let unwritten = pay(20).await;
    assert!(
        matches!(unwritten, Err(TransactionError::NotApplied(_))),
        "{unwritten:?}"
    );

    pay(30).await.unwrap();
    // The wallets and the job are one write.
    let queued = script.table(Notices::NAME).unwrap();
    let paid = script.table(Wallet::NAME).unwrap();
    let transactions: Vec<_> = script
        .committed()
        .into_iter()
        .filter(|call| call.tables.len() > 1)
        .collect();
    let [transaction] = transactions.as_slice() else {
        panic!("one transaction committed, got {transactions:?}");
    };
    assert_eq!(transaction.origin, CallOrigin::Tables);
    let mut tables: Vec<_> = transaction
        .tables
        .iter()
        .map(|written| (written.table == paid, written.table == queued))
        .collect();
    tables.sort_unstable();
    assert_eq!(tables, [(false, true), (true, false)]);

    // Only that job ever runs: a later one follows it directly.
    pay(7).await.unwrap();
    let mut ran = [
        within(notices.recv()).await.unwrap(),
        within(notices.recv()).await.unwrap(),
    ];
    ran.sort_unstable();
    assert_eq!(ran, [7, 30]);
    assert_eq!(resident(&wallets, wallet(1)).await, Some(13));
    assert_eq!(resident(&wallets, wallet(2)).await, Some(37));
    let _report = retired_clean(app).await;
    assert_eq!(notices.recv().await, None);
}

// =============================================================================
// Shards
// =============================================================================

#[tokio::test]
async fn one_node_refuses_rows_of_two_shards_as_a_cluster_would() {
    let (scripted, script) = ScriptedStore::over(Store::new(InMemoryStore::new()));
    let mut app = App::begin().store(scripted).open().await.unwrap();
    let purses = app
        .durable_state(DurableStateHosting::<Purse>::new())
        .await
        .unwrap();
    let wallets = app
        .durable_state(DurableStateHosting::<Wallet>::new())
        .await
        .unwrap();
    let app = app.ready().await.unwrap();
    let runs = AtomicU32::new(0);
    // Opening the store recorded its format.
    let written_before = script.table_writes();

    let refused = app
        .transaction()
        .write(&purses, &1)
        .write(&purses, &2)
        .run(|rows| {
            runs.fetch_add(1, Ordering::AcqRel);
            rows.put(&purses, &1, &Purse { cents: 1 })
        })
        .await;
    let Err(TransactionError::CrossShardUnsupported { first, second }) = refused else {
        panic!("two purses have two shards, got {refused:?}");
    };
    assert_ne!(first, second);
    assert_eq!(runs.load(Ordering::Acquire), 0);
    assert_eq!(script.table_writes(), written_before);

    // The wallets of a tenant name one shard key, so the same transaction runs.
    let ids = [wallet(1), wallet(2)];
    app.transaction()
        .write(&wallets, &ids[0])
        .write(&wallets, &ids[1])
        .run(|rows| {
            rows.put(&wallets, &ids[0], &Wallet { cents: 1 })?;
            rows.put(&wallets, &ids[1], &Wallet { cents: 2 })
        })
        .await
        .unwrap();
    assert_eq!(stored(&wallets, ids[0]).await, Some(1));
    assert_eq!(stored(&wallets, ids[1]).await, Some(2));

    // Two tenants are two shards again.
    let other = WalletId {
        tenant: 8,
        owner: 1,
    };
    let refused = Transfer {
        from: ids[1],
        to: other,
        cents: 1,
    }
    .run(&app, &wallets)
    .await;
    assert!(
        matches!(refused, Err(TransactionError::CrossShardUnsupported { .. })),
        "{refused:?}"
    );
    let _report = retired_clean(app).await;
}

// =============================================================================
// Cancellation
// =============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transaction_dropped_at_any_await_leaves_no_turn_taken_and_no_stale_state() {
    let bank = Arc::new(Bank::open().await);
    bank.fund([1, 2], OPENING).await;
    let runtime = Handle::current();
    let dropped = Arc::new(AtomicUsize::new(0));
    let (cancelled, count) = (Arc::clone(&bank), Arc::clone(&dropped));
    spawn_blocking(move || {
        let bank = cancelled;
        let _entered = runtime.enter();
        let transfer = Transfer {
            from: wallet(1),
            to: wallet(2),
            cents: 1,
        };
        let completed = assert_cancellation_safe(
            64,
            || transfer.run(&bank.app, &bank.wallets),
            // The transaction's own steps run on the runtime's threads.
            |_step| thread::sleep(Duration::from_millis(2)),
            |_polls| {
                count.fetch_add(1, Ordering::AcqRel);
                runtime.block_on(within(async {
                    // Two commands prove that both turns came back, and what they saw is
                    // what the store holds.
                    let [from, to] = [transfer.from, transfer.to];
                    let seen = [
                        bank.wallets.get(from).ask(Look).await.unwrap(),
                        bank.wallets.get(to).ask(Look).await.unwrap(),
                    ];
                    assert_eq!(seen.map(Option::unwrap).iter().sum::<u64>(), 2 * OPENING);
                    let stored = [
                        stored(&bank.wallets, from).await,
                        stored(&bank.wallets, to).await,
                    ];
                    assert_eq!(seen, stored);
                }));
            },
        );
        completed.unwrap();
    })
    .await
    .unwrap();
    assert!(
        dropped.load(Ordering::Acquire) > 1,
        "a transaction awaits its turns and its commit"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transaction_dropped_during_its_commit_makes_the_entities_reload() {
    let bank = Bank::open().await;
    bank.fund([1, 2], 100).await;
    let transfer = Transfer {
        from: wallet(1),
        to: wallet(2),
        cents: 30,
    };
    bank.script.hold_writes();
    let offered = bank.script.table_writes();
    {
        let mut run = pin!(transfer.run(&bank.app, &bank.wallets));
        until_reached(&mut run, || bank.script.table_writes() > offered).await;
    }
    let reads = bank.script.table_reads();
    bank.script.release_writes();
    // The commit was on its way, and nobody waits for its answer any more. The next turn of
    // each entity must not trust what the entity remembers.
    assert_eq!(within(resident(&bank.wallets, wallet(1))).await, Some(70));
    assert_eq!(within(resident(&bank.wallets, wallet(2))).await, Some(130));
    assert_eq!(bank.script.table_reads(), reads + 2);
    assert_eq!(
        bank.wallets.get(wallet(1)).ask(Deposit(1)).await.unwrap(),
        71
    );
    assert_eq!(
        bank.wallets.get(wallet(2)).ask(Deposit(1)).await.unwrap(),
        131
    );
    bank.close().await;
}

/// Defect inversion: an entity that reloads its row while the abandoned commit is still on
/// its way remembers the former row, and answers it for good once the commit has landed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_entity_never_remembers_a_row_that_an_abandoned_commit_still_changes() {
    let bank = Bank::open().await;
    bank.fund([1, 2], 100).await;
    let transfer = Transfer {
        from: wallet(1),
        to: wallet(2),
        cents: 30,
    };
    bank.script.hold_writes();
    let offered = bank.script.table_writes();
    {
        let mut run = pin!(transfer.run(&bank.app, &bank.wallets));
        until_reached(&mut run, || bank.script.table_writes() > offered).await;
    }
    let early = {
        let wallets = bank.wallets.clone();
        tokio::spawn(async move { resident(&wallets, wallet(1)).await })
    };
    sleep(Duration::from_millis(50)).await;
    bank.script.release_writes();
    // The read overlapped the commit, so either order is a correct answer to it.
    let early = within(early).await.unwrap();
    assert!(matches!(early, Some(100 | 70)), "{early:?}");
    within(async {
        while stored(&bank.wallets, wallet(1)).await != Some(70) {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    // This one began after the commit.
    assert_eq!(resident(&bank.wallets, wallet(1)).await, Some(70));
    assert_eq!(
        bank.wallets.get(wallet(1)).ask(Look).await.unwrap(),
        Some(70)
    );
    bank.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_whose_answer_is_lost_makes_the_entities_reload() {
    for (fault, left) in [(WriteFault::LoseAnswer, 70), (WriteFault::LoseWrite, 100)] {
        let bank = Bank::open().await;
        bank.fund([1, 2], 100).await;
        bank.script.fault_writes([fault]);
        let transfer = Transfer {
            from: wallet(1),
            to: wallet(2),
            cents: 30,
        };
        let uncertain = transfer.run(&bank.app, &bank.wallets).await;
        assert!(
            matches!(uncertain, Err(TransactionError::Uncertain(_))),
            "{fault:?}: {uncertain:?}"
        );
        let reads = bank.script.table_reads();
        assert_eq!(resident(&bank.wallets, wallet(1)).await, Some(left));
        assert_eq!(bank.script.table_reads(), reads + 1, "{fault:?}");
        // Reloaded once, the entity answers from its memory again.
        assert_eq!(resident(&bank.wallets, wallet(1)).await, Some(left));
        assert_eq!(bank.script.table_reads(), reads + 1, "{fault:?}");
        // A lost answer is a store fault, which the application reports as it stops.
        drop(bank);
    }
}

// =============================================================================
// State tables
// =============================================================================

struct Sources;

impl StateTableSchema for Sources {
    const NAME: &'static str = "sources";
}

struct Targets;

impl StateTableSchema for Targets {
    const NAME: &'static str = "targets";
}

struct Limits;

impl StateTableSchema for Limits {
    const NAME: &'static str = "limits";
}

/// One application's handles on three tables.
struct Tables {
    app: RunningApp,
    sources: StateTable<Sources>,
    targets: StateTable<Targets>,
    limits: StateTable<Limits>,
    script: StoreScript,
}

fn number(row: Option<TableEntry>) -> u64 {
    row.map_or(0, |row| decoded(&row.value))
}

fn decoded(value: &[u8]) -> u64 {
    u64::from_be_bytes(value.try_into().unwrap())
}

impl Tables {
    async fn over(store: &Store<InMemoryStore>) -> Self {
        let (scripted, script) = ScriptedStore::over(store.clone());
        let mut app = App::begin().store(scripted).open().await.unwrap();
        let sources = app.state_table(StateTableHosting::new()).await.unwrap();
        let targets = app.state_table(StateTableHosting::new()).await.unwrap();
        let limits = app.state_table(StateTableHosting::new()).await.unwrap();
        Self {
            app: app.ready().await.unwrap(),
            sources,
            targets,
            limits,
            script,
        }
    }

    /// Move one unit from the source to the target while the target is below its limit.
    async fn move_one(&self, tries: &AtomicU32) -> Result<u64, TransactionError<MoveRefusal>> {
        let row = key_of(b"row");
        self.app
            .table_transaction()
            .read(&self.limits, &row)
            .write(&self.sources, &row)
            .write(&self.targets, &row)
            .max_retries(1_000)
            .run(|rows| {
                tries.fetch_add(1, Ordering::AcqRel);
                let limit = rows
                    .get(&self.limits, &row)?
                    .map_or(0, |row| decoded(row.value));
                let source = rows
                    .get(&self.sources, &row)?
                    .map_or(0, |row| decoded(row.value));
                let target = rows
                    .get(&self.targets, &row)?
                    .map_or(0, |row| decoded(row.value));
                if target >= limit {
                    return Err(MoveRefusal::Full { limit });
                }
                let [source, target] = [source - 1, target + 1];
                let moved =
                    [source, target].map(|count| Bytes::copy_from_slice(&count.to_be_bytes()));
                rows.put(&self.sources, &row, plain(&moved[0]))?;
                rows.put(&self.targets, &row, plain(&moved[1]))?;
                Ok(target)
            })
            .await
    }
}

const fn plain(value: &Bytes) -> TableRow<'_> {
    TableRow {
        value,
        expires_at: None,
    }
}

#[derive(Debug, thiserror::Error)]
enum MoveRefusal {
    #[error("the target is at its limit of {limit}")]
    Full { limit: u64 },
    #[error(transparent)]
    Workspace(#[from] WorkspaceError),
}

async fn set<T: StateTableSchema>(table: &StateTable<T>, count: u64) {
    let mut batch = TableBatchBuilder::new();
    batch.put(
        key_of(b"row"),
        Bytes::copy_from_slice(&count.to_be_bytes()),
        None,
    );
    let _committed = table.commit(batch.build().unwrap()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn table_transactions_of_many_callers_change_every_table_or_none() {
    const CALLERS: usize = 8;
    const MOVES: u64 = 10;
    const LIMIT: u64 = 75;
    let tables = Arc::new(Tables::over(&Store::new(InMemoryStore::new())).await);
    set(&tables.sources, 100).await;
    set(&tables.limits, LIMIT).await;
    let start = Arc::new(Barrier::new(CALLERS));
    let mut callers = JoinSet::new();
    for _caller in 0..CALLERS {
        let (tables, start) = (Arc::clone(&tables), Arc::clone(&start));
        callers.spawn(async move {
            let tries = AtomicU32::new(0);
            let mut moved = 0;
            start.wait().await;
            for _move in 0..MOVES {
                match tables.move_one(&tries).await {
                    Ok(_target) => moved += 1,
                    Err(TransactionError::Rejected(MoveRefusal::Full { limit: LIMIT })) => {}
                    Err(refused) => panic!("only the limit stops a move: {refused:?}"),
                }
            }
            moved
        });
    }
    let moved: Vec<u64> = timeout(NO_DEADLOCK, callers.join_all()).await.unwrap();
    // Eighty moves were tried and exactly the allowed ones happened, each in both tables.
    assert_eq!(moved.iter().sum::<u64>(), LIMIT);
    let row = key_of(b"row");
    assert_eq!(number(tables.sources.get(&row).await.unwrap()), 100 - LIMIT);
    assert_eq!(number(tables.targets.get(&row).await.unwrap()), LIMIT);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_row_that_is_only_read_must_stand_until_the_commit() {
    let store = Store::new(InMemoryStore::new());
    let here = Tables::over(&store).await;
    let elsewhere = Tables::over(&store).await;
    set(&here.sources, 10).await;
    set(&here.limits, 5).await;
    let tries = AtomicU32::new(0);
    assert_eq!(here.move_one(&tries).await.unwrap(), 1);
    assert_eq!(tries.swap(0, Ordering::AcqRel), 1);

    here.script.hold_writes();
    let offered = here.script.table_writes();
    let mut outdated = Box::pin(here.move_one(&tries));
    until_reached(&mut outdated, || here.script.table_writes() > offered).await;
    // The new limit allows no further move, and no table the transaction writes changed.
    set(&elsewhere.limits, 1).await;
    here.script.release_writes();
    let refused = within(outdated).await;
    assert!(
        matches!(
            refused,
            Err(TransactionError::Rejected(MoveRefusal::Full { limit: 1 }))
        ),
        "{refused:?}"
    );
    assert_eq!(tries.load(Ordering::Acquire), 2);
    let row = key_of(b"row");
    assert_eq!(number(here.sources.get(&row).await.unwrap()), 9);
    assert_eq!(number(here.targets.get(&row).await.unwrap()), 1);

    // Without another retry the lost race itself is reported.
    here.script.fault_writes([WriteFault::LoseRace]);
    let conflict = here
        .app
        .table_transaction()
        .write(&here.sources, &row)
        .max_retries(0)
        .run(|rows| rows.delete(&here.sources, &row))
        .await;
    assert!(
        matches!(conflict, Err(TransactionError::Conflict { tries }) if tries == NonZeroU32::MIN),
        "{conflict:?}"
    );
    assert_eq!(number(here.sources.get(&row).await.unwrap()), 9);
    let _report = retired_clean(elsewhere.app).await;
    let _report = retired_clean(here.app).await;
}

// =============================================================================
// Cloneable `Transactions` handle inside registered actors while `RunningApp` runs
// =============================================================================

const _: fn() = || {
    fn assert_send_sync_unpin<T: Clone + Send + Sync + Unpin + 'static>() {}
    assert_send_sync_unpin::<Transactions>();
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct WalletPair {
    from: u64,
    to: u64,
}

#[derive(Clone)]
struct SettlementClerk {
    transactions: Transactions,
    wallets: StateEntities<Wallet>,
    sources: StateTable<Sources>,
    targets: StateTable<Targets>,
    limits: StateTable<Limits>,
}

#[bombay::actor]
impl SettlementClerk {
    async fn settle_wallets(
        &self,
        from: WalletId,
        to: WalletId,
        cents: u64,
    ) -> Result<WalletPair, String> {
        let transfer = Transfer { from, to, cents };
        self.transactions
            .transaction()
            .write(&self.wallets, &from)
            .write(&self.wallets, &to)
            .run(|rows| -> Result<WalletPair, TransferRefusal> {
                transfer.decide(&self.wallets, rows)?;
                let left = rows.get(&self.wallets, &from)?.map_or(0, |w| w.cents);
                let right = rows.get(&self.wallets, &to)?.map_or(0, |w| w.cents);
                Ok(WalletPair {
                    from: left,
                    to: right,
                })
            })
            .await
            .map_err(|err| err.to_string())
    }

    async fn move_unit(&self) -> Result<u64, String> {
        let row = key_of(b"row");
        self.transactions
            .table_transaction()
            .read(&self.limits, &row)
            .write(&self.sources, &row)
            .write(&self.targets, &row)
            .run(|rows| -> Result<u64, MoveRefusal> {
                let limit = rows
                    .get(&self.limits, &row)?
                    .map_or(0, |entry| decoded(entry.value));
                let source = rows
                    .get(&self.sources, &row)?
                    .map_or(0, |entry| decoded(entry.value));
                let target = rows
                    .get(&self.targets, &row)?
                    .map_or(0, |entry| decoded(entry.value));
                if target >= limit {
                    return Err(MoveRefusal::Full { limit });
                }
                let [next_source, next_target] = [source - 1, target + 1];
                let encoded = [next_source, next_target]
                    .map(|count| Bytes::copy_from_slice(&count.to_be_bytes()));
                rows.put(&self.sources, &row, plain(&encoded[0]))?;
                rows.put(&self.targets, &row, plain(&encoded[1]))?;
                Ok(next_target)
            })
            .await
            .map_err(|err| err.to_string())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_actor_given_app_transactions_commits_entity_and_table_pacts_while_running_app_is_owned()
{
    let mut app = App::begin()
        .store(InMemoryStore::new())
        .open()
        .await
        .unwrap();
    let open_tx = app.transactions();
    let wallets = app
        .durable_state(DurableStateHosting::<Wallet>::new())
        .await
        .unwrap();
    let sources = app.state_table(StateTableHosting::new()).await.unwrap();
    let targets = app.state_table(StateTableHosting::new()).await.unwrap();
    let limits = app.state_table(StateTableHosting::new()).await.unwrap();

    // `OpenApp::transactions()` executes entity and table pacts before `app.ready().await`.
    let row = key_of(b"row");
    open_tx
        .transaction()
        .write(&wallets, &wallet(1))
        .write(&wallets, &wallet(2))
        .run(|rows| {
            rows.put(&wallets, &wallet(1), &Wallet { cents: 100 })?;
            rows.put(&wallets, &wallet(2), &Wallet { cents: 100 })
        })
        .await
        .unwrap();
    let initial_tables = [10_u64, 0_u64, 2_u64].map(|v| Bytes::copy_from_slice(&v.to_be_bytes()));
    open_tx
        .table_transaction()
        .write(&sources, &row)
        .write(&targets, &row)
        .write(&limits, &row)
        .run(|rows| {
            rows.put(&sources, &row, plain(&initial_tables[0]))?;
            rows.put(&targets, &row, plain(&initial_tables[1]))?;
            rows.put(&limits, &row, plain(&initial_tables[2]))
        })
        .await
        .unwrap();
    assert_eq!(stored(&wallets, wallet(1)).await, Some(100));
    assert_eq!(number(sources.get(&row).await.unwrap()), 10);

    let clerk = app
        .actor(SettlementClerk {
            transactions: open_tx.clone(),
            wallets: wallets.clone(),
            sources: sources.clone(),
            targets: targets.clone(),
            limits: limits.clone(),
        })
        .await
        .unwrap();

    let running = app.ready().await.unwrap();
    let running_tx = running.transactions();
    let stop = running.stop_handle();
    let hosted = tokio::spawn(async move {
        running.stopped().await;
        retired_clean(running).await
    });

    let settled = clerk
        .settle_wallets(wallet(1), wallet(2), 35)
        .await
        .unwrap();
    assert_eq!(settled, Ok(WalletPair { from: 65, to: 135 }));
    assert_eq!(stored(&wallets, wallet(1)).await, Some(65));
    assert_eq!(stored(&wallets, wallet(2)).await, Some(135));
    assert_eq!(resident(&wallets, wallet(1)).await, Some(65));
    assert_eq!(resident(&wallets, wallet(2)).await, Some(135));

    assert_eq!(clerk.move_unit().await.unwrap(), Ok(1));
    assert_eq!(clerk.move_unit().await.unwrap(), Ok(2));
    assert_eq!(
        clerk.move_unit().await.unwrap(),
        Err("the target is at its limit of 2".to_owned())
    );
    assert_eq!(number(sources.get(&row).await.unwrap()), 8);
    assert_eq!(number(targets.get(&row).await.unwrap()), 2);

    stop.stop();
    let report = within(hosted).await.unwrap();
    assert_eq!(report.actors().len(), 1);

    // After `RunningApp::shutdown`, cloned `Transactions` handles fail deterministically with `Stopped`.
    let entity_after_stop: Result<(), TransactionError<Infallible>> = open_tx
        .transaction()
        .read(&wallets, &wallet(1))
        .run(|_rows| Ok(()))
        .await;
    assert!(
        matches!(entity_after_stop, Err(TransactionError::Stopped)),
        "expected TransactionError::Stopped after shutdown, got {entity_after_stop:?}"
    );
    let table_after_stop: Result<(), TransactionError<Infallible>> = running_tx
        .table_transaction()
        .read(&sources, &row)
        .run(|_rows| Ok(()))
        .await;
    assert!(
        matches!(table_after_stop, Err(TransactionError::Stopped)),
        "expected TransactionError::Stopped for table_transaction after shutdown, got {table_after_stop:?}"
    );
}
