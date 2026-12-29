//! Laws of [`OpenApp::durable_state`](bombay::OpenApp::durable_state) and of the state
//! tables below it: expiry, revisions, atomic jobs and atomic multi-table
//! commits.
#![cfg(feature = "durable")]

use core::convert::Infallible;
use core::num::{NonZeroU32, NonZeroU64};
use core::time::Duration;
use std::sync::Arc;

use bombay::App;
use bombay::durable::{
    CommittedBatch, DurableState, DurableStateError, DurableStateHosting, ExpectedEntry,
    ExpiryTick, JobChange, JobDraft, JobQueue, JobQueueHosting, KeyConflict, ScanLimit,
    StateCommand, StateEffect, StateEntities, StateEntityRef, StateTable, StateTableError,
    StateTableHosting, StateTableSchema, TableBatch, TableEntry, TableKey, TableRange,
    TableRejection, TableRow, TableTransaction, TransactionError, WorkspaceError,
};
use bombay::ports::job::{
    JobAttempt, JobOrigin, JobOutcome, JobQueueSchema, JobSchedule, JobTimings, JobWorker,
    ManualPersistentClock, PersistentTimestamp, UniqueKey,
};
use bombay_durable_drivers::memory::InMemoryStore;
use mnesis_store::Store;
use mnesis_store::bytes::Bytes;
use mnesis_store::table::StateTableStore;
use serde::{Deserialize, Serialize};
use tokio::sync::{Barrier, mpsc};
use tokio::time::{sleep, timeout};

use scripted_store::{CallOrigin, ScriptedStore, StoreScript, WriteFault};

mod scripted_store;

const START: u64 = 1_000_000;
const STEP_LIMIT: Duration = Duration::from_secs(10);

const fn at(millis: u64) -> PersistentTimestamp {
    PersistentTimestamp::from_unix_millis(millis)
}

fn row_key(id: &str) -> TableKey {
    TableKey::try_from_slice(id.as_bytes()).expect("a law's key is short and not empty")
}

// =============================================================================
// Wallet State and Notice Queue
// =============================================================================

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Wallet {
    balance: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("a balance of {balance} does not cover {requested}")]
struct Overdrawn {
    balance: u64,
    requested: u64,
}

impl DurableState for Wallet {
    const NAME: &'static str = "wallets";
    type Id = String;
    type Error = Overdrawn;

    fn key(id: &String) -> TableKey {
        row_key(id)
    }
}

type WalletEffect<Reply> = Result<StateEffect<Wallet, Reply>, Overdrawn>;

/// Add to the balance and answer the new one. Without a stored wallet it opens one.
struct Deposit(u64);

impl StateCommand<Wallet> for Deposit {
    type Reply = u64;

    fn decide(self, state: Option<&Wallet>) -> WalletEffect<u64> {
        let balance = state
            .map_or(0, |wallet| wallet.balance)
            .checked_add(self.0)
            .expect("a law deposits little");
        Ok(StateEffect::persist(Wallet { balance }, balance))
    }
}

struct Withdraw(u64);

impl StateCommand<Wallet> for Withdraw {
    type Reply = u64;

    fn decide(self, state: Option<&Wallet>) -> WalletEffect<u64> {
        let balance = state.map_or(0, |wallet| wallet.balance);
        let left = balance.checked_sub(self.0).ok_or(Overdrawn {
            balance,
            requested: self.0,
        })?;
        Ok(StateEffect::persist(Wallet { balance: left }, left))
    }
}

/// Answer the wallet `decide` sees and change nothing.
struct Look;

impl StateCommand<Wallet> for Look {
    type Reply = Option<Wallet>;

    fn decide(self, state: Option<&Wallet>) -> WalletEffect<Option<Wallet>> {
        Ok(StateEffect::keep(state.copied()))
    }
}

struct OpenUntil {
    balance: u64,
    expires: PersistentTimestamp,
}

impl StateCommand<Wallet> for OpenUntil {
    type Reply = ();

    fn decide(self, _state: Option<&Wallet>) -> WalletEffect<()> {
        let wallet = Wallet {
            balance: self.balance,
        };
        Ok(StateEffect::persist(wallet, ()).expiring_at(self.expires))
    }
}

/// Keep the wallet as it is and move its expiry.
struct KeepUntil(PersistentTimestamp);

impl StateCommand<Wallet> for KeepUntil {
    type Reply = ();

    fn decide(self, _state: Option<&Wallet>) -> WalletEffect<()> {
        Ok(StateEffect::keep(()).expiring_at(self.0))
    }
}

struct Close;

impl StateCommand<Wallet> for Close {
    type Reply = ();

    fn decide(self, _state: Option<&Wallet>) -> WalletEffect<()> {
        Ok(StateEffect::delete(()))
    }
}

/// Withdraw and tell the owner about it in the same write.
struct WithdrawNoticed {
    amount: u64,
    notices: JobQueue<Notices>,
}

impl StateCommand<Wallet> for WithdrawNoticed {
    type Reply = u64;

    fn decide(self, state: Option<&Wallet>) -> WalletEffect<u64> {
        let notice = JobChange::Enqueue(
            JobDraft::new(self.amount)
                .scheduled(JobSchedule::At(at(START + 500_000)))
                .unique(notice_key()),
        );
        let effect = Withdraw(self.amount).decide(state)?;
        Ok(effect.with_job(&self.notices, notice))
    }
}

/// Change no state, only cancel the notice.
struct Unnotice(JobQueue<Notices>);

impl StateCommand<Wallet> for Unnotice {
    type Reply = ();

    fn decide(self, _state: Option<&Wallet>) -> WalletEffect<()> {
        Ok(StateEffect::keep(()).with_job(&self.0, JobChange::Cancel(notice_key())))
    }
}

struct Notices;

impl JobQueueSchema for Notices {
    const NAME: &'static str = "notices";
    type Payload = u64;
}

fn notice_key() -> UniqueKey {
    UniqueKey::new(*b"notice").expect("the key is short and not empty")
}

struct NoticeWorker {
    sent: mpsc::Sender<(JobOrigin, u64)>,
}

impl JobWorker<Notices> for NoticeWorker {
    type Error = Infallible;

    async fn run(&self, attempt: JobAttempt<u64>) -> Result<JobOutcome, Infallible> {
        let sent = (attempt.delivery().origin().clone(), *attempt.payload());
        self.sent
            .send(sent)
            .await
            .expect("the law still listens to its worker");
        Ok(JobOutcome::Done)
    }
}

// =============================================================================
// Host
// =============================================================================

struct Scene {
    wallets: StateEntities<Wallet>,
    notices: JobQueue<Notices>,
    sent: mpsc::Receiver<(JobOrigin, u64)>,
    script: StoreScript,
    /// The store below the script, as another writer would reach it.
    store: Store<InMemoryStore>,
}

impl Scene {
    fn wallet(&self) -> StateEntityRef<Wallet> {
        self.wallets.get("w")
    }

    async fn row(&self) -> Option<TableEntry> {
        let table = self.script.table(Wallet::NAME)?;
        self.store
            .get_entry(&table, &row_key("w"))
            .await
            .expect("the inner store reads the row")
    }

    async fn revision(&self) -> NonZeroU64 {
        self.row().await.expect("the wallet is stored").revision
    }

    /// Write below the script.
    async fn commit_beside(&self, batch: TableBatch) -> CommittedBatch {
        let table = self
            .script
            .table(Wallet::NAME)
            .expect("the wallets' table was used");
        self.store
            .commit_table_batch(&table, &batch)
            .await
            .expect("the inner store commits")
    }
}

fn manual_clock() -> ManualPersistentClock {
    ManualPersistentClock::starting_at(at(START))
}

fn advance(clock: &ManualPersistentClock, millis: u64) {
    clock
        .advance(Duration::from_millis(millis))
        .expect("a law stays in representable time");
}

/// Run `work` beside a host of the wallets and notices in `store`.
async fn with_wallets<Output>(
    store: &Store<InMemoryStore>,
    clock: &ManualPersistentClock,
    work: impl AsyncFnOnce(Scene) -> Output,
) -> Output {
    let (scripted, script) = ScriptedStore::over(store.clone());
    let (sent, received) = mpsc::channel(16);
    let timings = JobTimings::standard(Duration::from_secs(5)).expect("the timings are valid");
    let mut app = App::begin()
        .store(scripted)
        .open()
        .await
        .expect("the application starts");
    let notices = app
        .job_queue(
            JobQueueHosting::<Notices, _>::new(NoticeWorker { sent }, timings).clock(clock.clock()),
        )
        .await
        .expect("the application starts");
    let wallet = app
        .durable_state(DurableStateHosting::<Wallet>::new().clock(clock.clock()))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let output = work(Scene {
        wallets: wallet.clone(),
        notices: notices.clone(),
        sent: received,
        script,
        store: store.clone(),
    })
    .await;
    app.shutdown().await.expect("the application stops cleanly");
    output
}

fn memory() -> Store<InMemoryStore> {
    Store::new(InMemoryStore::new())
}

// =============================================================================
// Commands and Replies
// =============================================================================

#[tokio::test]
async fn a_command_replies_after_its_write_and_a_refusal_writes_nothing() {
    let store = memory();
    let clock = manual_clock();
    with_wallets(&store, &clock, async |scene| {
        let wallet = scene.wallet();
        assert_eq!(wallet.read().await.expect("read"), None);
        assert_eq!(wallet.ask(Look).await.expect("answered"), None);
        assert_eq!(scene.script.table_writes(), 0, "looking writes nothing");

        assert_eq!(wallet.ask(Deposit(50)).await.expect("answered"), 50);
        assert_eq!(wallet.ask(Withdraw(20)).await.expect("answered"), 30);
        let stored = scene.revision().await;
        let refused = wallet.ask(Withdraw(31)).await;
        assert!(matches!(
            refused,
            Err(DurableStateError::Rejected(Overdrawn {
                balance: 30,
                requested: 31
            }))
        ));
        assert_eq!(scene.revision().await, stored);
        assert_eq!(
            wallet.read().await.expect("read"),
            Some(Wallet { balance: 30 })
        );

        wallet.ask(Close).await.expect("answered");
        assert_eq!(scene.row().await, None);
        assert_eq!(wallet.ask(Look).await.expect("answered"), None);
    })
    .await;
    with_wallets(&store, &clock, async |scene| {
        assert_eq!(scene.wallet().ask(Deposit(1)).await.expect("answered"), 1);
    })
    .await;
    // A later process finds what the earlier one stored.
    with_wallets(&store, &clock, async |scene| {
        let seen = scene.wallet().ask(Look).await.expect("answered");
        assert_eq!(seen, Some(Wallet { balance: 1 }));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_commands_of_one_entity_run_one_after_another() {
    const CALLERS: usize = 32;
    let store = memory();
    with_wallets(&store, &manual_clock(), async |scene| {
        let gate = Arc::new(Barrier::new(CALLERS));
        let callers: Vec<_> = (0..CALLERS)
            .map(|_| {
                let (gate, wallet) = (Arc::clone(&gate), scene.wallet());
                tokio::spawn(async move {
                    gate.wait().await;
                    wallet.ask(Deposit(1)).await
                })
            })
            .collect();
        let mut balances = Vec::new();
        for caller in callers {
            let deposited = caller.await.expect("the caller ends");
            balances.push(deposited.expect("the deposit is answered"));
        }
        balances.sort_unstable();
        assert_eq!(balances, (1..=32).collect::<Vec<u64>>());
    })
    .await;
}

// =============================================================================
// Expiry
// =============================================================================

#[tokio::test]
async fn warm_resident_sees_its_state_expire() {
    let store = memory();
    let clock = manual_clock();
    with_wallets(&store, &clock, async |scene| {
        let wallet = scene.wallet();
        wallet
            .ask(OpenUntil {
                balance: 5,
                expires: at(START + 10),
            })
            .await
            .expect("answered");
        advance(&clock, 9);
        let live = Some(Wallet { balance: 5 });
        assert_eq!(wallet.ask(Look).await.expect("answered"), live);
        assert_eq!(wallet.read().await.expect("read"), live);

        advance(&clock, 1);
        assert_eq!(wallet.ask(Look).await.expect("answered"), None);
        assert_eq!(wallet.read().await.expect("read"), None);
        let row = scene.row().await.expect("no sweep has removed the row yet");
        assert_eq!(row.expires_at, Some(ExpiryTick::from_raw(START + 10)));
    })
    .await;
}

#[tokio::test]
async fn expired_row_is_replaced_under_its_revision() {
    let store = memory();
    let clock = manual_clock();
    with_wallets(&store, &clock, async |scene| {
        let wallet = scene.wallet();
        wallet
            .ask(OpenUntil {
                balance: 5,
                expires: at(START + 10),
            })
            .await
            .expect("answered");
        let expired = scene.revision().await;
        advance(&clock, 10);
        // `decide` starts from nothing, yet the write depends on the old row.
        assert_eq!(wallet.ask(Deposit(1)).await.expect("answered"), 1);
        let last = scene.script.committed().pop().expect("a write committed");
        let [table] = &last.tables[..] else {
            panic!("one table was written: {last:?}");
        };
        let conditions: Vec<_> = table
            .batch
            .conditions()
            .iter()
            .map(|condition| condition.expected)
            .collect();
        assert_eq!(conditions, [ExpectedEntry::Revision(expired)]);
        let row = scene.row().await.expect("the wallet is stored");
        assert_eq!(row.expires_at, None, "a new wallet does not expire");
    })
    .await;
}

#[tokio::test]
async fn swept_row_retries_once_as_absent() {
    let store = memory();
    let clock = manual_clock();
    with_wallets(&store, &clock, async |scene| {
        let wallet = scene.wallet();
        wallet
            .ask(OpenUntil {
                balance: 5,
                expires: at(START + 10),
            })
            .await
            .expect("answered");
        advance(&clock, 10);
        let mut sweep = TableBatch::builder();
        sweep.delete(row_key("w"));
        let swept = scene
            .commit_beside(sweep.build().expect("one deletion forms a batch"))
            .await;
        assert_eq!(swept.deleted_entries, 1);

        let writes = scene.script.table_writes();
        assert_eq!(wallet.ask(Deposit(7)).await.expect("answered"), 7);
        assert_eq!(scene.script.table_writes(), writes + 2);
        assert_eq!(
            wallet.read().await.expect("read"),
            Some(Wallet { balance: 7 })
        );
    })
    .await;
}

#[tokio::test]
async fn keeping_the_state_can_move_its_expiry() {
    let store = memory();
    let clock = manual_clock();
    with_wallets(&store, &clock, async |scene| {
        let wallet = scene.wallet();
        wallet
            .ask(KeepUntil(at(START + 10)))
            .await
            .expect("answered");
        assert_eq!(scene.row().await, None, "there is nothing to keep");
        wallet
            .ask(OpenUntil {
                balance: 5,
                expires: at(START + 10),
            })
            .await
            .expect("answered");
        wallet
            .ask(KeepUntil(at(START + 20)))
            .await
            .expect("answered");
        advance(&clock, 19);
        assert_eq!(
            wallet.ask(Look).await.expect("answered"),
            Some(Wallet { balance: 5 })
        );
        advance(&clock, 1);
        assert_eq!(wallet.ask(Look).await.expect("answered"), None);
    })
    .await;
}

#[tokio::test]
async fn a_new_host_sweeps_expired_rows() {
    let store = memory();
    let clock = manual_clock();
    with_wallets(&store, &clock, async |scene| {
        for (id, expires) in [("gone", START + 10), ("kept", START + 11)] {
            scene
                .wallets
                .get(id)
                .ask(OpenUntil {
                    balance: 5,
                    expires: at(expires),
                })
                .await
                .expect("answered");
        }
    })
    .await;
    advance(&clock, 10);
    with_wallets(&store, &clock, async |scene| {
        let left = timeout(STEP_LIMIT, async {
            loop {
                if let Some(table) = scene.script.table(Wallet::NAME) {
                    let limit = ScanLimit::new(10).expect("the limit is allowed");
                    let page = store.scan_entries(&table, &TableRange::all(), limit).await;
                    let page = page.expect("the inner store scans");
                    if page.entries.len() < 2 {
                        break page.entries;
                    }
                }
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the first sweep runs at once");
        let left: Vec<_> = left.into_iter().map(|row| row.key).collect();
        assert_eq!(left, [row_key("kept")]);
    })
    .await;
}

// =============================================================================
// Revisions and Store Answers
// =============================================================================

#[tokio::test]
async fn conflict_retires_resident_and_next_call_reloads() {
    let store = memory();
    let clock = manual_clock();
    with_wallets(&store, &clock, async |here| {
        assert_eq!(here.wallet().ask(Deposit(1)).await.expect("answered"), 1);
        with_wallets(&store, &clock, async |there| {
            assert_eq!(there.wallet().ask(Deposit(10)).await.expect("answered"), 11);
        })
        .await;
        let found = here.revision().await;
        let stale = here.wallet().ask(Deposit(100)).await;
        let Err(DurableStateError::Superseded { found: actual }) = stale else {
            panic!("a stale resident may not write: {stale:?}");
        };
        assert_eq!(actual, Some(found));
        assert_eq!(here.revision().await, found, "nothing was written");
        assert_eq!(
            here.wallet().ask(Deposit(100)).await.expect("answered"),
            111
        );
    })
    .await;
}

#[tokio::test]
async fn a_wallet_created_elsewhere_is_not_overwritten() {
    let store = memory();
    let clock = manual_clock();
    with_wallets(&store, &clock, async |here| {
        // This resident knows that there is no wallet.
        assert_eq!(here.wallet().ask(Look).await.expect("answered"), None);
        with_wallets(&store, &clock, async |there| {
            assert_eq!(there.wallet().ask(Deposit(10)).await.expect("answered"), 10);
        })
        .await;
        let blind = here.wallet().ask(Deposit(1)).await;
        assert!(matches!(
            blind,
            Err(DurableStateError::Superseded { found: Some(_) })
        ));
        assert_eq!(here.wallet().ask(Deposit(1)).await.expect("answered"), 11);
    })
    .await;
}

#[tokio::test]
async fn uncertain_write_is_never_reported_as_rejected() {
    let store = memory();
    with_wallets(&store, &manual_clock(), async |scene| {
        let wallet = scene.wallet();
        assert_eq!(wallet.ask(Deposit(1)).await.expect("answered"), 1);

        scene.script.fault_writes([WriteFault::LoseAnswer]);
        let written = wallet.ask(Deposit(10)).await;
        assert!(matches!(written, Err(DurableStateError::Uncertain(_))));
        // The next command reads what really happened.
        assert_eq!(wallet.ask(Deposit(0)).await.expect("answered"), 11);

        scene.script.fault_writes([WriteFault::LoseWrite]);
        let unwritten = wallet.ask(Deposit(10)).await;
        assert!(matches!(unwritten, Err(DurableStateError::Uncertain(_))));
        assert_eq!(wallet.ask(Deposit(0)).await.expect("answered"), 11);
    })
    .await;
}

#[tokio::test]
async fn refused_write_is_not_applied() {
    let store = memory();
    with_wallets(&store, &manual_clock(), async |scene| {
        let wallet = scene.wallet();
        assert_eq!(wallet.ask(Deposit(1)).await.expect("answered"), 1);
        let before = scene.row().await;
        scene.script.fault_writes([WriteFault::Refuse]);
        let refused = wallet.ask(Deposit(10)).await;
        assert!(matches!(refused, Err(DurableStateError::NotApplied(_))));
        assert_eq!(scene.row().await, before);
        assert_eq!(wallet.ask(Deposit(10)).await.expect("answered"), 11);
    })
    .await;
}

/// The wallets as a later release stores them.
#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
struct WalletV2 {
    balance: u64,
    currency: String,
}

const SECOND_VERSION: NonZeroU32 = NonZeroU32::MIN.saturating_add(1);

impl DurableState for WalletV2 {
    const NAME: &'static str = Wallet::NAME;
    const SCHEMA_VERSION: NonZeroU32 = SECOND_VERSION;
    type Id = String;
    type Error = Infallible;

    fn key(id: &String) -> TableKey {
        row_key(id)
    }
}

struct LookV2;

impl StateCommand<WalletV2> for LookV2 {
    type Reply = bool;

    fn decide(self, state: Option<&WalletV2>) -> Result<StateEffect<WalletV2, bool>, Infallible> {
        Ok(StateEffect::keep(state.is_some()))
    }
}

#[tokio::test]
async fn row_of_another_schema_version_is_refused() {
    let store = memory();
    with_wallets(&store, &manual_clock(), async |scene| {
        assert_eq!(scene.wallet().ask(Deposit(1)).await.expect("answered"), 1);
    })
    .await;
    let mut later = App::begin()
        .store(store.clone())
        .open()
        .await
        .expect("the later release starts");
    let wallet_v2 = later
        .durable_state(DurableStateHosting::<WalletV2>::new())
        .await
        .expect("the later release starts");
    let later = later.ready().await.expect("the later release starts");
    let wallet = wallet_v2.get("w");
    let asked = wallet.ask(LookV2).await;
    assert!(matches!(
        asked,
        Err(DurableStateError::SchemaMismatch {
            stored: NonZeroU32::MIN,
            expected: SECOND_VERSION
        })
    ));
    let read = wallet.read().await;
    assert!(matches!(
        read,
        Err(DurableStateError::SchemaMismatch {
            stored: NonZeroU32::MIN,
            expected: SECOND_VERSION
        })
    ));
    later.shutdown().await.expect("the later release stops");
}

// =============================================================================
// Jobs in the Same Write
// =============================================================================

#[tokio::test]
async fn state_and_job_commit_together() {
    let store = memory();
    let clock = manual_clock();
    with_wallets(&store, &clock, async |mut scene| {
        let wallet = scene.wallet();
        assert_eq!(wallet.ask(Deposit(50)).await.expect("answered"), 50);
        let replaced = scene.revision().await;
        let withdraw = |amount| WithdrawNoticed {
            amount,
            notices: scene.notices.clone(),
        };

        let refused = wallet.ask(withdraw(51)).await;
        assert!(matches!(refused, Err(DurableStateError::Rejected(_))));
        scene.script.fault_writes([WriteFault::Refuse]);
        let unwritten = wallet.ask(withdraw(20)).await;
        assert!(matches!(unwritten, Err(DurableStateError::NotApplied(_))));
        assert_eq!(scene.revision().await, replaced);

        assert_eq!(wallet.ask(withdraw(20)).await.expect("answered"), 30);
        let last = scene.script.committed().pop().expect("a write committed");
        assert_eq!(last.origin, CallOrigin::Tables);
        let changed: Vec<_> = last
            .tables
            .iter()
            .map(|table| table.batch.mutations().len())
            .collect();
        // The wallet's row; the job's row and its unique key's.
        assert_eq!(changed, [1, 2]);

        advance(&clock, 500_000);
        let (origin, amount) = timeout(STEP_LIMIT, scene.sent.recv())
            .await
            .expect("the notice runs in time")
            .expect("the worker is alive");
        assert_eq!(amount, 20);
        let JobOrigin::StateRow(row) = origin else {
            panic!("the notice comes from a state row: {origin:?}");
        };
        assert_eq!(
            (row.key(), row.revision(), row.index()),
            (&b"w"[..], replaced, 0)
        );
    })
    .await;
}

#[tokio::test]
async fn a_command_can_cancel_a_job_without_touching_its_state() {
    let store = memory();
    let clock = manual_clock();
    with_wallets(&store, &clock, async |mut scene| {
        let wallet = scene.wallet();
        assert_eq!(wallet.ask(Deposit(50)).await.expect("answered"), 50);
        let noticed = WithdrawNoticed {
            amount: 20,
            notices: scene.notices.clone(),
        };
        assert_eq!(wallet.ask(noticed).await.expect("answered"), 30);
        let stored = scene.revision().await;
        wallet
            .ask(Unnotice(scene.notices.clone()))
            .await
            .expect("answered");
        assert_eq!(scene.revision().await, stored);
        let last = scene.script.committed().pop().expect("a write committed");
        let changed: Vec<_> = last
            .tables
            .iter()
            .map(|table| table.batch.mutations().len())
            .collect();
        assert_eq!(changed, [0, 2]);

        advance(&clock, 500_000);
        let silent = timeout(Duration::from_millis(1_200), scene.sent.recv()).await;
        assert!(matches!(silent, Err(_elapsed)));
    })
    .await;
}

// =============================================================================
// State Tables: Live Reads and Atomic Commits
// =============================================================================

struct Stock;

impl StateTableSchema for Stock {
    const NAME: &'static str = "stock";
}

struct Orders;

impl StateTableSchema for Orders {
    const NAME: &'static str = "orders";
}

struct Row {
    key: &'static str,
    expected: ExpectedEntry,
    expires: Option<u64>,
}

fn put(row: &Row) -> TableBatch {
    let mut batch = TableBatch::builder();
    batch.expect(row_key(row.key), row.expected).put(
        row_key(row.key),
        Bytes::from_static(b"row"),
        row.expires.map(ExpiryTick::from_raw),
    );
    batch.build().expect("one row forms a batch")
}

const fn absent(key: &'static str) -> Row {
    Row {
        key,
        expected: ExpectedEntry::Absent,
        expires: None,
    }
}

#[tokio::test]
async fn live_reads_leave_out_rows_at_their_expiry() {
    let mut app = App::begin()
        .store(memory())
        .open()
        .await
        .expect("the application starts");
    let stock = app
        .state_table(StateTableHosting::<Stock>::new())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    for row in [
        Row {
            expires: Some(100),
            ..absent("a")
        },
        Row {
            expires: Some(101),
            ..absent("b")
        },
        absent("c"),
    ] {
        let committed = stock.commit(put(&row)).await.expect("the row commits");
        assert_eq!(committed.deleted_entries, 0);
    }
    let live_keys = async |as_of: u64| {
        let limit = ScanLimit::new(10).expect("the limit is allowed");
        let page = stock
            .scan_live(TableRange::all(), limit, ExpiryTick::from_raw(as_of))
            .await
            .expect("the table scans");
        page.entries
            .into_iter()
            .map(|row| row.key)
            .collect::<Vec<_>>()
    };
    assert_eq!(live_keys(99).await, ["a", "b", "c"].map(row_key));
    assert_eq!(live_keys(100).await, ["b", "c"].map(row_key));
    assert_eq!(live_keys(101).await, ["c"].map(row_key));

    let key = row_key("a");
    let stored = stock.get(&key).await.expect("the row is read");
    assert!(stored.is_some(), "an unswept row is still stored");
    let before = stock.get_live(&key, ExpiryTick::from_raw(99)).await;
    assert_eq!(before.expect("the row is read"), stored);
    let at_expiry = stock.get_live(&key, ExpiryTick::from_raw(100)).await;
    assert_eq!(at_expiry.expect("the row is read"), None);

    // A page is cut before expired rows are left out, so it may come back short.
    let one = ScanLimit::new(1).expect("the limit is allowed");
    let page = stock
        .scan_live(TableRange::all(), one, ExpiryTick::from_raw(100))
        .await
        .expect("the table scans");
    assert_eq!((page.entries, page.next_after), (Vec::new(), Some(key)));
    app.shutdown().await.expect("the application stops cleanly");
}

#[derive(Debug, thiserror::Error)]
enum NewRowRefusal {
    #[error(transparent)]
    Workspace(#[from] WorkspaceError),
    #[error("a row is stored at {key:?} already")]
    Stored { key: TableKey },
}

static ROW: Bytes = Bytes::from_static(b"row");

fn new_row() -> TableRow<'static> {
    TableRow {
        value: &ROW,
        expires_at: None,
    }
}

/// One row that no table holds yet.
struct Vacancy<'a, T: StateTableSchema> {
    table: &'a StateTable<T>,
    key: TableKey,
}

impl<'a, T: StateTableSchema> Vacancy<'a, T> {
    const fn new(table: &'a StateTable<T>, key: TableKey) -> Self {
        Self { table, key }
    }
}

/// Put a new row into each table at once, or into neither when one has a row there.
async fn put_new(
    transaction: TableTransaction,
    stock: Vacancy<'_, Stock>,
    orders: Vacancy<'_, Orders>,
) -> Result<(), TransactionError<NewRowRefusal>> {
    transaction
        .write(stock.table, &stock.key)
        .write(orders.table, &orders.key)
        .run(|work| {
            for (key, stored) in [
                (&stock.key, work.get(stock.table, &stock.key)?),
                (&orders.key, work.get(orders.table, &orders.key)?),
            ] {
                if stored.is_some() {
                    return Err(NewRowRefusal::Stored { key: key.clone() });
                }
            }
            work.put(stock.table, &stock.key, new_row())?;
            Ok(work.put(orders.table, &orders.key, new_row())?)
        })
        .await
}

#[tokio::test]
async fn a_table_transaction_writes_every_table_or_none() {
    let (store, script) = ScriptedStore::over(memory());
    let mut app = App::begin()
        .store(store)
        .open()
        .await
        .expect("the application starts");
    let stock = app
        .state_table(StateTableHosting::<Stock>::new())
        .await
        .expect("the application starts");
    let orders = app
        .state_table(StateTableHosting::<Orders>::new())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let (a, b, c) = (row_key("a"), row_key("b"), row_key("c"));
    let both = || {
        put_new(
            app.table_transaction(),
            Vacancy::new(&stock, a.clone()),
            Vacancy::new(&orders, a.clone()),
        )
    };
    let stored = async || {
        let in_stock = stock.get(&a).await.expect("the row is read");
        let ordered = orders.get(&a).await.expect("the row is read");
        [in_stock, ordered].map(|row| row.map(|row| row.value))
    };

    script.fault_writes([WriteFault::Refuse]);
    let refused = both().await;
    assert!(matches!(refused, Err(TransactionError::NotApplied(_))));
    script.fault_writes([WriteFault::LoseWrite]);
    let lost = both().await;
    assert!(matches!(lost, Err(TransactionError::Uncertain(_))));
    assert_eq!(stored().await, [None, None]);

    both().await.expect("both rows commit");
    let row = Bytes::from_static(b"row");
    assert_eq!(stored().await, [Some(row.clone()), Some(row.clone())]);
    assert_eq!(script.committed().len(), 1, "one call wrote both tables");

    // The orders' row exists by now, so the new stock row may not appear either.
    let half = put_new(
        app.table_transaction(),
        Vacancy::new(&stock, b.clone()),
        Vacancy::new(&orders, a.clone()),
    )
    .await;
    let Err(TransactionError::Rejected(NewRowRefusal::Stored { key })) = half else {
        panic!("a row in one table refuses both: {half:?}");
    };
    assert_eq!(key, a);
    // Nor may it when only the store finds that the orders' row has changed since.
    script.fault_writes([WriteFault::LoseRace]);
    let raced = app
        .table_transaction()
        .read(&orders, &a)
        .write(&stock, &b)
        .max_retries(0)
        .run(|work| work.put(&stock, &b, new_row()))
        .await;
    assert!(
        matches!(raced, Err(TransactionError::Conflict { tries }) if tries == NonZeroU32::MIN),
        "{raced:?}"
    );
    let unwritten = stock.get(&b).await.expect("the row is read");
    assert_eq!(unwritten, None);

    // Rows of one table are written together as well.
    let calls = script.committed().len();
    app.table_transaction()
        .write(&stock, &b)
        .write(&stock, &c)
        .run(|work| {
            work.put(&stock, &b, new_row())?;
            work.put(&stock, &c, new_row())
        })
        .await
        .expect("nothing stands in the way");
    for key in [&b, &c] {
        let written = stock.get(key).await.expect("the row is read");
        assert_eq!(written.map(|row| row.value), Some(row.clone()));
    }
    assert_eq!(script.committed().len(), calls + 1);
    app.shutdown().await.expect("the application stops cleanly");
}

#[tokio::test]
async fn a_table_transaction_refuses_tables_of_different_stores() {
    let mut here = App::begin()
        .store(memory())
        .open()
        .await
        .expect("the application starts");
    let stock = here
        .state_table(StateTableHosting::<Stock>::new())
        .await
        .expect("the application starts");
    let here = here.ready().await.expect("the application starts");
    let mut there = App::begin()
        .store(memory())
        .open()
        .await
        .expect("the application starts");
    let orders = there
        .state_table(StateTableHosting::<Orders>::new())
        .await
        .expect("the application starts");
    let there = there.ready().await.expect("the application starts");
    let refused = put_new(
        here.table_transaction(),
        Vacancy::new(&stock, row_key("a")),
        Vacancy::new(&orders, row_key("a")),
    )
    .await;
    assert!(
        matches!(refused, Err(TransactionError::DifferentStores)),
        "{refused:?}"
    );
    let unwritten = stock.get(&row_key("a")).await.expect("the row is read");
    assert_eq!(unwritten, None);
    let unwritten = orders.get(&row_key("a")).await.expect("the row is read");
    assert_eq!(unwritten, None);
    here.shutdown()
        .await
        .expect("the application stops cleanly");

    let stopped = stock.commit(put(&absent("a"))).await;
    assert!(matches!(stopped, Err(StateTableError::Stopped)));
    there
        .shutdown()
        .await
        .expect("the application stops cleanly");
}

#[tokio::test]
async fn an_expired_row_counts_as_absent_only_where_the_batch_says_so() {
    let mut app = App::begin()
        .store(memory())
        .open()
        .await
        .expect("the application starts");
    let stock = app
        .state_table(StateTableHosting::<Stock>::new())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let expiring = Row {
        expires: Some(100),
        ..absent("a")
    };
    let first = stock.commit(put(&expiring)).await.expect("the row commits");
    let strict = stock.commit(put(&absent("a"))).await;
    assert!(matches!(
        strict,
        Err(StateTableError::Rejected(TableRejection::Conflict { first: KeyConflict { actual, .. }, .. }))
            if actual == first.last_revision
    ));
    let lapsed_at = |tick| Row {
        expected: ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(tick)),
        ..absent("a")
    };
    let early = stock.commit(put(&lapsed_at(99))).await;
    assert!(matches!(early, Err(StateTableError::Rejected(_))));
    let replaced = stock
        .commit(put(&lapsed_at(100)))
        .await
        .expect("an expired row is replaced");
    assert!(replaced.last_revision > first.last_revision);
    app.shutdown().await.expect("the application stops cleanly");
}
