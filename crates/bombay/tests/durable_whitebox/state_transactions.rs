//! Laws of transactions over durable state entities, state tables and job queues.

use core::fmt::Debug;
use core::future::Future;
use core::num::NonZeroU32;
use core::pin::{Pin, pin};
use core::sync::atomic::{AtomicU32, Ordering};
use core::time::Duration;
use std::sync::Arc;

use futures_util::poll;
use mnesis_store::StreamKey;
use mnesis_store::bytes::Bytes;
use mnesis_store::table::{ExpectedEntry, StateTableStore, TableBatch};
use tokio::sync::Barrier;
use tokio::task::{JoinSet, yield_now};
use tokio::time::{Instant, sleep, timeout};

use super::cluster::{
    Account, Deposit, Journal, Node, Notices, Overdrawn, Placement, SHARDS, SharedStore, TTL,
    row_key, shard_of, until_served,
};
use super::scripted_store::{CommittedTable, WriteFault};
use crate::durable::mnesis_port::Streams;
use crate::durable::sharding::{ShardLayout, SystemTable};
use crate::durable::transaction::{TableTransaction, WorkspaceError};
use crate::durable::{
    DurableState, DurableStateError, JobChange, JobDraft, ShardRefusal, TableRow, TransactionError,
    TxWorkspace,
};

const LOCAL: Placement = Placement::Local(ShardLayout::Sharded(SHARDS));
const PATIENCE: Duration = Duration::from_secs(60);

#[derive(Debug, thiserror::Error)]
enum TransferRefusal {
    #[error(transparent)]
    Workspace(#[from] WorkspaceError),
    #[error(transparent)]
    Overdrawn(#[from] Overdrawn),
}

/// Move `amount` from one account to another and answer both balances.
fn transfer(
    node: &Node,
    work: &mut TxWorkspace<'_>,
    accounts: [&str; 2],
    amount: u64,
) -> Result<[u64; 2], TransferRefusal> {
    let [from, to] = accounts.map(str::to_owned);
    let balance = |id: &String| {
        work.get(&node.accounts, id)
            .map(|account| account.map_or(0, |account| account.balance))
    };
    let balances = [balance(&from)?, balance(&to)?];
    let left = balances[0].checked_sub(amount).ok_or(Overdrawn {
        balance: balances[0],
        requested: amount,
    })?;
    let received = balances[1] + amount;
    work.put(&node.accounts, &from, &Account { balance: left })?;
    work.put(&node.accounts, &to, &Account { balance: received })?;
    Ok([left, received])
}

/// Run [`transfer`] as one transaction.
async fn transferred(
    node: &Node,
    accounts: [&str; 2],
    amount: u64,
) -> Result<[u64; 2], TransactionError<TransferRefusal>> {
    let [from, to] = accounts.map(str::to_owned);
    node.transaction()
        .write(&node.accounts, &from)
        .write(&node.accounts, &to)
        .run(|work| transfer(node, work, accounts, amount))
        .await
}

/// A node whose store already records its shard layout, as every transaction after the
/// first one finds it. The writes these laws count and script are then the transaction's.
async fn laid_out(shared: &SharedStore) -> Node {
    let node = Node::start(shared, "one", &LOCAL);
    let layout = node.accounts.layout().expect("a node that shares nothing");
    layout.verify().await.expect("the store has no layout yet");
    node
}

async fn opened(node: &Node, id: &str, balance: u64) {
    let reply = node.accounts.get(id).ask(Deposit(balance)).await;
    assert_eq!(reply.ok(), Some(balance));
}

#[tokio::test(start_paused = true)]
async fn a_transaction_commits_entities_of_two_families_and_a_job_at_once() {
    let shared = SharedStore::new();
    let node = laid_out(&shared).await;
    opened(&node, "t/a", 10).await;
    let writes = node.script.table_writes();

    let tenant = "t/journal".to_owned();
    let balances = node
        .transaction()
        .write(&node.accounts, &"t/b".to_owned())
        .write(&node.accounts, &"t/a".to_owned())
        .write(&node.journals, &tenant)
        .with_job_queue(&node.notices)
        .run(|work| {
            let balances = transfer(&node, work, ["t/a", "t/b"], 4)?;
            work.put(&node.journals, &tenant, &Journal { transfers: 1 })?;
            work.enqueue(&node.notices, JobChange::Enqueue(JobDraft::new(4)))?;
            Ok::<_, TransferRefusal>(balances)
        })
        .await
        .expect("nothing stands in the way");
    assert_eq!(balances, [6, 4]);
    assert_eq!(node.script.table_writes(), writes + 1);

    assert_eq!(node.stored_balance("t/a").await, Some(6));
    assert_eq!(node.stored_balance("t/b").await, Some(4));
    assert_eq!(node.stored_transfers("t/journal").await, Some(1));
    assert_eq!(node.queued().await, 1);
    assert_eq!(node.resident_balance("t/a").await, Some(6));
    assert_eq!(node.resident_balance("t/b").await, Some(4));
    // The residents go on from the committed rows.
    assert_eq!(node.accounts.get("t/a").ask(Deposit(1)).await.ok(), Some(7));
    assert_eq!(node.accounts.get("t/b").ask(Deposit(1)).await.ok(), Some(5));
}

#[tokio::test(start_paused = true)]
async fn a_refusal_writes_nothing_and_leaves_the_residents_as_they_were() {
    let shared = SharedStore::new();
    let node = laid_out(&shared).await;
    opened(&node, "t/a", 3).await;
    let writes = node.script.table_writes();
    let refused = transferred(&node, ["t/a", "t/b"], 4).await;
    let Err(TransactionError::Rejected(TransferRefusal::Overdrawn(overdrawn))) = refused else {
        panic!("the transaction's own refusal comes back: {refused:?}");
    };
    assert_eq!(
        overdrawn,
        Overdrawn {
            balance: 3,
            requested: 4
        }
    );
    assert_eq!(node.script.table_writes(), writes);
    let reads = node.script.table_reads();
    assert_eq!(node.resident_balance("t/a").await, Some(3));
    assert_eq!(node.script.table_reads(), reads);
}

#[tokio::test(start_paused = true)]
async fn one_node_refuses_entities_of_different_shards() {
    let shared = SharedStore::new();
    let node = Node::start(&shared, "one", &LOCAL);
    let [here, there] = ["tenant-0/a", "tenant-1/a"];
    assert_ne!(shard_of(here), shard_of(there));
    let refused = transferred(&node, [here, there], 0).await;
    let Err(TransactionError::CrossShardUnsupported { first, second }) = refused else {
        panic!("a later cluster could not run this transaction: {refused:?}");
    };
    assert_eq!([first, second], [shard_of(here), shard_of(there)]);
    assert_eq!(node.script.table_writes(), 0);
    assert_eq!(node.script.table_reads(), 0);
}

#[tokio::test(start_paused = true)]
async fn an_unsharded_singleton_allows_entities_of_any_shard_key() {
    let shared = SharedStore::new();
    let singleton = Placement::Local(ShardLayout::UnshardedSingleton);
    let node = Node::start(&shared, "one", &singleton);
    opened(&node, "tenant-0/a", 5).await;
    let moved = transferred(&node, ["tenant-0/a", "tenant-1/a"], 5).await;
    assert_eq!(moved.ok(), Some([0, 5]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opposing_transactions_end_and_conserve_the_total() {
    const TASKS: usize = 8;
    const ROUNDS: usize = 25;
    let shared = SharedStore::new();
    let node = Arc::new(laid_out(&shared).await);
    for id in ["t/a", "t/b", "t/c"] {
        opened(&node, id, 1000).await;
    }
    let start = Arc::new(Barrier::new(TASKS));
    let mut callers = JoinSet::new();
    for task in 0..TASKS {
        let (node, start) = (Arc::clone(&node), Arc::clone(&start));
        callers.spawn(async move {
            // Each neighbour names the same accounts in the opposite order.
            let mut accounts = ["t/a", "t/b", "t/c"];
            accounts.rotate_left(task % 3);
            let [first, second, _] = accounts;
            let pair = if task % 2 == 0 {
                [first, second]
            } else {
                [second, first]
            };
            start.wait().await;
            for _round in 0..ROUNDS {
                transferred(&node, pair, 1).await.expect("no try fails");
                node.accounts
                    .get(first)
                    .ask(Deposit(1))
                    .await
                    .expect("ordinary commands go on");
            }
        });
    }
    timeout(PATIENCE, callers.join_all())
        .await
        .expect("no two transactions wait on each other");
    let mut total = 0;
    for id in ["t/a", "t/b", "t/c"] {
        let stored = node.stored_balance(id).await;
        assert_eq!(node.resident_balance(id).await, stored);
        total += stored.expect("the account exists");
    }
    let deposited = u64::try_from(TASKS * ROUNDS).expect("a small product");
    assert_eq!(total, 3000 + deposited);
}

#[tokio::test(start_paused = true)]
async fn a_transaction_that_cannot_get_every_turn_gives_back_those_it_has() {
    let shared = SharedStore::new();
    let node = Arc::new(laid_out(&shared).await);
    opened(&node, "t/a", 5).await;
    node.script.hold_writes();
    let busy = node.accounts.get("t/b");
    let busy = tokio::spawn(async move { busy.ask(Deposit(1)).await });
    let writes = node.script.table_writes();
    while node.script.table_writes() == writes {
        yield_now().await;
    }

    let began = Instant::now();
    let refused = node
        .transaction()
        .write(&node.accounts, &"t/a".to_owned())
        .write(&node.accounts, &"t/b".to_owned())
        .lease_timeout(Duration::from_secs(2))
        .run(|work| transfer(&node, work, ["t/a", "t/b"], 1))
        .await;
    let Err(TransactionError::LeaseTimeout { table, key }) = refused else {
        panic!("the busy entity is named: {refused:?}");
    };
    assert_eq!(table, StreamKey::from_slice(Account::NAME.as_bytes()));
    assert_eq!(key, row_key("t/b"));
    assert_eq!(began.elapsed(), Duration::from_secs(2));

    let reads = node.script.table_reads();
    assert_eq!(node.resident_balance("t/a").await, Some(5));
    assert_eq!(node.script.table_reads(), reads);
    node.script.release_writes();
    assert_eq!(busy.await.expect("the call ends").ok(), Some(1));
    assert_eq!(
        transferred(&node, ["t/a", "t/b"], 5).await.ok(),
        Some([0, 6])
    );
}

#[tokio::test(start_paused = true)]
async fn a_lost_race_is_decided_again_on_the_new_rows() {
    let shared = SharedStore::new();
    let node = laid_out(&shared).await;
    opened(&node, "t/a", 5).await;
    node.script
        .fault_writes([WriteFault::LoseRace, WriteFault::LoseRace]);
    let tries = AtomicU32::new(0);
    let moved = node
        .transaction()
        .write(&node.accounts, &"t/a".to_owned())
        .write(&node.accounts, &"t/b".to_owned())
        .run(|work| {
            tries.fetch_add(1, Ordering::AcqRel);
            transfer(&node, work, ["t/a", "t/b"], 2)
        })
        .await;
    assert_eq!(moved.ok(), Some([3, 2]));
    assert_eq!(tries.load(Ordering::Acquire), 3);
    assert_eq!(node.resident_balance("t/a").await, Some(3));
}

#[tokio::test(start_paused = true)]
async fn a_transaction_gives_up_after_its_last_retry_and_its_residents_reload() {
    let shared = SharedStore::new();
    let node = laid_out(&shared).await;
    opened(&node, "t/a", 5).await;
    node.script
        .fault_writes([WriteFault::LoseRace, WriteFault::LoseRace]);
    let refused = node
        .transaction()
        .write(&node.accounts, &"t/a".to_owned())
        .write(&node.accounts, &"t/b".to_owned())
        .max_retries(1)
        .run(|work| transfer(&node, work, ["t/a", "t/b"], 2))
        .await;
    let Err(TransactionError::Conflict { tries }) = refused else {
        panic!("a transaction must not retry for ever: {refused:?}");
    };
    assert_eq!(tries, NonZeroU32::new(2).expect("two"));
    // The other writer changed the revision, so only a resident that reloads can write.
    assert_eq!(node.accounts.get("t/a").ask(Deposit(1)).await.ok(), Some(6));
}

#[tokio::test(start_paused = true)]
async fn an_uncertain_commit_makes_the_residents_read_their_rows_again() {
    for (fault, left) in [(WriteFault::LoseAnswer, 3), (WriteFault::LoseWrite, 5)] {
        let shared = SharedStore::new();
        let node = laid_out(&shared).await;
        opened(&node, "t/a", 5).await;
        node.script.fault_writes([fault]);
        let answer = transferred(&node, ["t/a", "t/b"], 2).await;
        assert!(
            matches!(answer, Err(TransactionError::Uncertain(_))),
            "{fault:?}: {answer:?}"
        );
        let reads = node.script.table_reads();
        assert_eq!(node.resident_balance("t/a").await, Some(left), "{fault:?}");
        assert_eq!(node.script.table_reads(), reads + 1, "{fault:?}");
        assert_eq!(
            node.accounts.get("t/a").ask(Deposit(1)).await.ok(),
            Some(left + 1),
            "{fault:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_refused_commit_that_wrote_nothing_keeps_the_residents_rows() {
    let shared = SharedStore::new();
    let node = laid_out(&shared).await;
    opened(&node, "t/a", 5).await;
    node.script.fault_writes([WriteFault::Refuse]);
    let answer = transferred(&node, ["t/a", "t/b"], 2).await;
    assert!(
        matches!(answer, Err(TransactionError::NotApplied(_))),
        "{answer:?}"
    );
    let reads = node.script.table_reads();
    assert_eq!(node.resident_balance("t/a").await, Some(5));
    assert_eq!(node.script.table_reads(), reads);
}

/// Poll `run` until `reached`, without finishing it.
async fn drive_until<Run: Future<Output: Debug>>(
    mut run: Pin<&mut Run>,
    reached: impl Fn() -> bool,
) {
    while !reached() {
        let polled = poll!(run.as_mut());
        assert!(polled.is_pending(), "it ended early: {polled:?}");
        yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn dropping_a_transaction_before_its_commit_leaves_the_residents_untouched() {
    let shared = SharedStore::new();
    let node = laid_out(&shared).await;
    opened(&node, "t/a", 5).await;
    opened(&node, "t/b", 1).await;
    // The second entity is busy, so the transaction holds the first one's turn and waits.
    node.script.hold_writes();
    let busy = node.accounts.get("t/b");
    let busy = tokio::spawn(async move { busy.ask(Deposit(1)).await });
    let writes = node.script.table_writes();
    while node.script.table_writes() == writes {
        yield_now().await;
    }
    {
        let mut run = pin!(transferred(&node, ["t/a", "t/b"], 2));
        for _turn in 0..100 {
            assert!(poll!(run.as_mut()).is_pending());
            yield_now().await;
        }
        // The first entity's turn is taken: it answers nobody else.
        let mut waiting = pin!(node.resident_balance("t/a"));
        for _turn in 0..100 {
            assert!(poll!(waiting.as_mut()).is_pending());
            yield_now().await;
        }
    }
    let reads = node.script.table_reads();
    assert_eq!(node.resident_balance("t/a").await, Some(5));
    assert_eq!(node.script.table_reads(), reads);
    node.script.release_writes();
    assert_eq!(busy.await.expect("the call ends").ok(), Some(2));
    assert_eq!(node.stored_balance("t/a").await, Some(5));
}

#[tokio::test(start_paused = true)]
async fn dropping_a_transaction_while_it_commits_makes_the_residents_reload() {
    let shared = SharedStore::new();
    let node = laid_out(&shared).await;
    opened(&node, "t/a", 5).await;
    node.script.hold_writes();
    let writes = node.script.table_writes();
    {
        let run = pin!(transferred(&node, ["t/a", "t/b"], 2));
        drive_until(run, || node.script.table_writes() > writes).await;
    }
    node.script.release_writes();
    while node.stored_balance("t/a").await != Some(3) {
        yield_now().await;
    }
    let reads = node.script.table_reads();
    assert_eq!(node.resident_balance("t/a").await, Some(3));
    assert!(node.script.table_reads() <= reads + 1);
    assert_eq!(node.accounts.get("t/a").ask(Deposit(1)).await.ok(), Some(4));
    assert_eq!(node.accounts.get("t/b").ask(Deposit(1)).await.ok(), Some(3));
}

#[tokio::test(start_paused = true)]
async fn dropping_a_transaction_after_its_commit_keeps_the_committed_rows() {
    let shared = SharedStore::new();
    let node = laid_out(&shared).await;
    opened(&node, "t/a", 5).await;
    let reads;
    {
        let mut run = pin!(
            node.transaction()
                .write(&node.accounts, &"t/a".to_owned())
                .run(|work| {
                    work.put(&node.accounts, &"t/a".to_owned(), &Account { balance: 8 })
                })
        );
        node.script.hold_writes();
        let writes = node.script.table_writes();
        drive_until(run.as_mut(), || node.script.table_writes() > writes).await;
        node.script.release_writes();
        while node.stored_balance("t/a").await != Some(8) {
            yield_now().await;
        }
        for _turn in 0..100 {
            yield_now().await;
        }
        // This poll learns of the commit and settles the turn. It still waits for the
        // resident to take the row back.
        assert!(poll!(run.as_mut()).is_pending());
        reads = node.script.table_reads();
    }
    assert_eq!(node.resident_balance("t/a").await, Some(8));
    assert_eq!(node.script.table_reads(), reads);
}

#[tokio::test(start_paused = true)]
async fn a_command_sent_during_a_transaction_waits_and_sees_its_commit() {
    let shared = SharedStore::new();
    let node = laid_out(&shared).await;
    opened(&node, "t/a", 5).await;
    node.script.hold_writes();
    let writes = node.script.table_writes();
    let mut run = pin!(transferred(&node, ["t/a", "t/b"], 5));
    drive_until(run.as_mut(), || node.script.table_writes() > writes).await;

    let account = node.accounts.get("t/a");
    let asked = tokio::spawn(async move { account.ask(Deposit(1)).await });
    for _turn in 0..100 {
        yield_now().await;
    }
    assert!(!asked.is_finished());
    node.script.release_writes();
    assert_eq!(run.await.ok(), Some([0, 5]));
    assert_eq!(asked.await.expect("the call ends").ok(), Some(1));
    assert_eq!(node.stored_balance("t/a").await, Some(1));
}

#[tokio::test(start_paused = true)]
async fn a_workspace_refuses_rows_and_queues_the_transaction_did_not_declare() {
    let shared = SharedStore::new();
    let node = laid_out(&shared).await;
    let [read, other] = ["t/read", "t/other"].map(str::to_owned);
    let account = Account { balance: 1 };
    node.transaction()
        .read(&node.accounts, &read)
        .run(|work| {
            assert!(matches!(
                work.put(&node.accounts, &read, &account),
                Err(WorkspaceError::ReadOnlyRow { key, .. }) if key == row_key(&read)
            ));
            assert!(matches!(
                work.get(&node.accounts, &other),
                Err(WorkspaceError::UndeclaredRow { key, .. }) if key == row_key(&other)
            ));
            assert!(matches!(
                work.enqueue(
                    &node.notices,
                    JobChange::Enqueue(JobDraft::<Notices>::new(1))
                ),
                Err(WorkspaceError::UndeclaredQueue { .. })
            ));
            Ok::<_, WorkspaceError>(())
        })
        .await
        .expect("a read-only transaction commits");
    assert_eq!(node.stored_balance(&read).await, None);
}

#[tokio::test(start_paused = true)]
async fn an_entity_declared_twice_is_locked_once_with_the_greater_access() {
    let shared = SharedStore::new();
    let node = laid_out(&shared).await;
    let id = "t/a".to_owned();
    node.transaction()
        .read(&node.accounts, &id)
        .write(&node.accounts, &id)
        .read(&node.accounts, &id)
        .run(|work| work.put(&node.accounts, &id, &Account { balance: 2 }))
        .await
        .expect("the entity does not wait for itself");
    assert_eq!(node.resident_balance(&id).await, Some(2));
}

#[tokio::test(start_paused = true)]
async fn a_row_that_is_only_read_conditions_the_commit() {
    let shared = SharedStore::new();
    let node = laid_out(&shared).await;
    opened(&node, "t/a", 5).await;
    let [read, written] = ["t/a", "t/b"].map(str::to_owned);
    node.transaction()
        .read(&node.accounts, &read)
        .write(&node.accounts, &written)
        .run(|work| {
            let seen = work.get(&node.accounts, &read)?;
            work.put(&node.accounts, &written, &seen.expect("it was opened"))
        })
        .await
        .expect("nothing stands in the way");
    let commit = node.script.committed().pop().expect("a commit");
    let [accounts] = commit.tables.as_slice() else {
        panic!("one table changed: {commit:?}");
    };
    let conditions: Vec<_> = accounts
        .batch
        .conditions()
        .iter()
        .map(|condition| (condition.key.clone(), condition.expected))
        .collect();
    let revision = shared
        .rows
        .get_entry(&accounts.table, &row_key(&read))
        .await
        .expect("the store answers")
        .expect("the row exists")
        .revision;
    assert_eq!(
        conditions,
        vec![
            (row_key(&read), ExpectedEntry::Revision(revision)),
            (row_key(&written), ExpectedEntry::Absent),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_clustered_commit_names_the_shard_lease_it_relies_on() {
    let shared = SharedStore::new();
    let node = Node::start(&shared, "one", &Placement::clustered());
    until_served(&node, "t/a").await;
    opened(&node, "t/a", 5).await;
    let leases = SystemTable::ShardLeases.key(&Streams::<()>::Dedicated);
    let guarded = |tables: &[CommittedTable]| {
        tables
            .iter()
            .filter(|changed| changed.table == leases)
            .map(|changed| changed.batch.conditions().len())
            .collect::<Vec<_>>()
    };
    let deposit = node.script.committed();
    let deposit = deposit
        .iter()
        .rfind(|call| call.tables.iter().any(|table| table.table != leases))
        .expect("the deposit committed");
    assert_eq!(guarded(&deposit.tables), vec![1]);

    transferred(&node, ["t/a", "t/b"], 1)
        .await
        .expect("this node serves the shard");
    let commit = node.script.committed().pop().expect("a commit");
    assert_eq!(guarded(&commit.tables), vec![1]);
}

#[tokio::test(start_paused = true)]
async fn a_zombie_cannot_commit_a_transaction() {
    let shared = SharedStore::new();
    let mut first = Node::start(&shared, "first", &Placement::clustered());
    until_served(&first, "t/a").await;
    opened(&first, "t/a", 5).await;
    first.freeze_leases().await;
    shared.clock.put_ahead(TTL);
    let second = Node::start(&shared, "second", &Placement::clustered());
    until_served(&second, "t/a").await;

    let refused = transferred(&first, ["t/a", "t/b"], 1).await;
    let Err(TransactionError::Shard(ShardRefusal::Moved { shard })) = refused else {
        panic!("the zombie's commit must be fenced: {refused:?}");
    };
    assert_eq!(shard, shard_of("t/a"));
    assert_eq!(second.stored_balance("t/a").await, Some(5));
    assert_eq!(
        transferred(&second, ["t/a", "t/b"], 1).await.ok(),
        Some([4, 1])
    );
}

#[tokio::test(start_paused = true)]
async fn a_node_refuses_a_transaction_on_a_shard_it_does_not_hold() {
    let shared = SharedStore::new();
    let first = Node::start(&shared, "first", &Placement::clustered());
    until_served(&first, "t/a").await;
    let second = Node::start(&shared, "second", &Placement::clustered());
    sleep(2 * TTL).await;
    let elsewhere = if first.accounts.get("t/a").read_linearizable().await.is_ok() {
        &second
    } else {
        &first
    };
    let refused = transferred(elsewhere, ["t/a", "t/b"], 0).await;
    assert!(
        matches!(
            refused,
            Err(TransactionError::Shard(ShardRefusal::NotOwned {
                owner: Some(_),
                ..
            }))
        ),
        "{refused:?}"
    );
    let asked = elsewhere.accounts.get("t/a").ask(Deposit(1)).await;
    assert!(matches!(asked, Err(DurableStateError::Shard(_))));
}

fn priced(value: &'static [u8]) -> TableBatch {
    let mut batch = TableBatch::builder();
    batch.put(row_key("apple"), Bytes::from_static(value), None);
    batch.build().expect("one row forms a batch")
}

#[tokio::test(start_paused = true)]
async fn a_table_transaction_commits_tables_and_a_job_while_what_it_read_stands() {
    let shared = SharedStore::new();
    let node = laid_out(&shared).await;
    node.prices
        .commit(priced(b"3"))
        .await
        .expect("a first price");
    let key = row_key("apple");
    let mut seen = Vec::new();
    // Another writer rewrites the price after the first try read it.
    node.script.fault_writes([WriteFault::LoseRace]);
    TableTransaction::new()
        .read(&node.prices, &key)
        .write(&node.stock, &key)
        .with_job_queue(&node.notices)
        .run(|work| {
            let price = work
                .get(&node.prices, &key)?
                .map(|row| row.value.clone())
                .expect("the price is stored");
            seen.push(price.clone());
            assert!(matches!(
                work.get(&node.stock, &row_key("pear")),
                Err(WorkspaceError::UndeclaredRow { .. })
            ));
            work.put(
                &node.stock,
                &key,
                TableRow {
                    value: &price,
                    expires_at: None,
                },
            )?;
            work.enqueue(&node.notices, JobChange::Enqueue(JobDraft::new(1)))
        })
        .await
        .expect("the second try wins");
    assert_eq!(seen, vec![Bytes::from_static(b"3"); 2]);
    let stocked = node.stock.get(&key).await.expect("the store answers");
    assert_eq!(stocked.map(|row| row.value), Some(Bytes::from_static(b"3")));
    assert_eq!(node.queued().await, 1);
}

#[tokio::test]
async fn participants_of_two_stores_are_refused() {
    let [one, other] = [SharedStore::new(), SharedStore::new()];
    let [one, other] = [&one, &other].map(|shared| Node::start(shared, "one", &LOCAL));
    let id = "t/a".to_owned();
    let refused = one
        .transaction()
        .write(&one.accounts, &id)
        .write(&other.journals, &id)
        .run(|_work| Ok::<_, WorkspaceError>(()))
        .await;
    assert!(
        matches!(refused, Err(TransactionError::DifferentStores)),
        "{refused:?}"
    );
}
