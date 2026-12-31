//! Laws of shard groups: placement, leases, fencing, handoff and forwarding.

use core::num::NonZeroU16;
use core::time::Duration;
use std::sync::Arc;

use mnesis_store::bytes::Bytes;
use mnesis_store::table::{ScanLimit, TableRange};
use tokio::sync::{Barrier, mpsc};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep};

use super::cluster::{
    Account, Deposit, GUARD, HELD, Node, Overdrawn, Placement, SHARDS, SharedStore, TTL, Withdraw,
    serve_layout, shard_of, until_served,
};
use crate::domain::placement::{MemberId, ShardCount, ShardId};
use crate::durable::sharding::{
    ForwardFailure, ShardDispatch, ShardInlet, ShardLayout, verify_shard_meta,
};
use crate::durable::{
    DurableStateError, ShardMetaError, ShardRefusal, SharedError, TransactionError,
};

fn sharded(count: u16) -> ShardLayout {
    ShardLayout::Sharded(ShardCount::new(
        NonZeroU16::new(count).expect("a test has shards"),
    ))
}

#[tokio::test]
async fn a_store_keeps_the_layout_it_was_first_used_with() {
    let mut custodians = JoinSet::new();
    let meta = serve_layout(&mut custodians, &SharedStore::new());
    for _boot in 0..2 {
        verify_shard_meta(&meta, ShardLayout::default())
            .await
            .expect("the same layout is accepted at every boot");
    }
    for other in [sharded(255), sharded(1), ShardLayout::UnshardedSingleton] {
        let refused = verify_shard_meta(&meta, other).await;
        let Err(ShardMetaError::Mismatch { stored, configured }) = refused else {
            panic!("another layout must be refused: {refused:?}");
        };
        assert_eq!(
            [stored, configured],
            [ShardLayout::default(), other].map(ShardLayout::count)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nodes_that_boot_at_once_agree_on_one_layout() {
    let mut custodians = JoinSet::new();
    let meta = serve_layout(&mut custodians, &SharedStore::new());
    let start = Arc::new(Barrier::new(8));
    let mut boots = JoinSet::new();
    for node in 0..8_u16 {
        let (meta, start) = (meta.clone(), Arc::clone(&start));
        boots.spawn(async move {
            start.wait().await;
            let layout = sharded(if node % 2 == 0 { 64 } else { 128 });
            verify_shard_meta(&meta, layout)
                .await
                .map_or(None, |()| layout.count())
        });
    }
    let accepted: Vec<ShardCount> = boots.join_all().await.into_iter().flatten().collect();
    let first = accepted.first().copied().expect("one layout is recorded");
    assert_eq!(accepted, vec![first; 4]);
}

#[tokio::test]
async fn a_node_that_shares_nothing_records_its_layout_with_its_first_transaction() {
    let shared = SharedStore::new();
    let node = Node::start(&shared, "only", &Placement::Local(sharded(64)));
    node.accounts
        .get("a")
        .ask(Deposit(1))
        .await
        .expect("the command commits");
    assert_eq!(recorded_layouts(&shared).await, 0);
    for _again in 0..2 {
        node.transaction()
            .write(&node.accounts, &"a".to_owned())
            .run(|_work| Ok::<_, Overdrawn>(()))
            .await
            .expect("nothing stands in its way");
        assert_eq!(recorded_layouts(&shared).await, 1);
    }

    let other = Node::start(&shared, "other", &Placement::Local(sharded(128)));
    let refused = other
        .transaction()
        .write(&other.accounts, &"a".to_owned())
        .run(|_work| Ok::<_, Overdrawn>(()))
        .await;
    let Err(TransactionError::Layout(ShardMetaError::Mismatch { stored, configured })) = refused
    else {
        panic!("another layout must be refused: {refused:?}");
    };
    assert_eq!(
        [stored, configured],
        [sharded(64), sharded(128)].map(ShardLayout::count)
    );
}

/// How many shard layouts the store holds.
async fn recorded_layouts(shared: &SharedStore) -> usize {
    let mut custodians = JoinSet::new();
    let page = serve_layout(&mut custodians, shared)
        .scan(TableRange::all(), ScanLimit::new(8).expect("a valid page"))
        .await
        .expect("the store answers");
    page.entries.len()
}

/// Accounts of 64 tenants, which cover every one of the test's shards.
fn tenants() -> impl Iterator<Item = String> {
    (0..64).map(|tenant| format!("tenant-{tenant}/main"))
}

/// The shards of `tenants` that `node` serves.
async fn serves(node: &Node) -> Vec<ShardId> {
    let mut served = Vec::new();
    for id in tenants() {
        if node
            .accounts
            .get(id.clone())
            .read_linearizable()
            .await
            .is_ok()
        {
            served.push(shard_of(&id));
        }
    }
    served.sort_unstable();
    served.dedup();
    served
}

/// An account that `node` serves.
async fn served_by(node: &Node) -> String {
    for id in tenants() {
        if node
            .accounts
            .get(id.clone())
            .read_linearizable()
            .await
            .is_ok()
        {
            return id;
        }
    }
    panic!("the node serves nothing");
}

async fn settle() {
    sleep(2 * TTL).await;
}

#[tokio::test(start_paused = true)]
async fn one_node_serves_every_shard_of_its_group() {
    let shared = SharedStore::new();
    let node = Node::start(&shared, "one", &Placement::clustered());
    until_served(&node, "tenant-0/main").await;
    assert_eq!(serves(&node).await, SHARDS.shards().collect::<Vec<_>>());
    assert_eq!(
        node.accounts
            .get("tenant-0/main")
            .ask(Deposit(5))
            .await
            .ok(),
        Some(5)
    );
    assert_eq!(node.stored_balance("tenant-0/main").await, Some(5));
}

#[tokio::test(start_paused = true)]
async fn two_nodes_split_the_shards_and_name_each_other() {
    let shared = SharedStore::new();
    let first = Node::start(&shared, "first", &Placement::clustered());
    until_served(&first, "tenant-0/main").await;
    let second = Node::start(&shared, "second", &Placement::clustered());
    settle().await;

    let (ours, theirs) = (serves(&first).await, serves(&second).await);
    assert_eq!([ours.len(), theirs.len()], [4, 4]);
    let mut together = [ours, theirs].concat();
    together.sort_unstable();
    assert_eq!(together, SHARDS.shards().collect::<Vec<_>>());

    let id = served_by(&second).await;
    let refused = first.accounts.get(id.clone()).ask(Deposit(1)).await;
    let Err(DurableStateError::Shard(ShardRefusal::NotOwned { shard, owner })) = refused else {
        panic!("a node must refuse a shard it does not hold: {refused:?}");
    };
    assert_eq!(shard, shard_of(&id));
    let owner = owner.expect("the owner is known");
    assert_eq!(owner.endpoint(), Some("second"));
    assert_eq!(second.stored_balance(&id).await, None);
}

#[tokio::test(start_paused = true)]
async fn a_node_that_dies_is_replaced_once_its_leases_expire() {
    let shared = SharedStore::new();
    let first = Node::start(&shared, "first", &Placement::clustered());
    until_served(&first, "tenant-0/main").await;
    let id = served_by(&first).await;
    first
        .accounts
        .get(id.clone())
        .ask(Deposit(7))
        .await
        .expect("the owner writes");
    drop(first);

    let died = Instant::now();
    let second = Node::start(&shared, "second", &Placement::clustered());
    until_served(&second, &id).await;
    // The last renewal of the dead node was at most a third of its window ago.
    let waited = died.elapsed();
    assert!(
        waited + HELD / 3 >= TTL && waited < 2 * TTL,
        "the shard moved after {waited:?}"
    );
    assert_eq!(second.resident_balance(&id).await, Some(7));
}

#[tokio::test(start_paused = true)]
async fn a_node_that_leaves_is_replaced_without_waiting_for_its_leases() {
    let shared = SharedStore::new();
    let mut first = Node::start(&shared, "first", &Placement::clustered());
    until_served(&first, "tenant-0/main").await;
    first.leave().await;
    let left = Instant::now();
    let second = Node::start(&shared, "second", &Placement::clustered());
    until_served(&second, "tenant-0/main").await;
    assert!(left.elapsed() < GUARD, "it took {:?}", left.elapsed());
    let refused = first.accounts.get("tenant-0/main").ask(Deposit(1)).await;
    assert!(
        matches!(refused, Err(DurableStateError::Shard(_))),
        "a node that left serves nothing: {refused:?}"
    );
}

/// `first` keeps its residents but stops renewing, and `second` takes its shard over after
/// the store saw the lease expire, while `first` still believes in its own clock.
async fn taken_over(shared: &SharedStore) -> (Node, Node, String) {
    let mut first = Node::start(shared, "first", &Placement::clustered());
    until_served(&first, "tenant-0/main").await;
    let id = "tenant-0/main".to_owned();
    first
        .accounts
        .get(id.clone())
        .ask(Deposit(10))
        .await
        .expect("the owner writes");
    first.freeze_leases().await;
    shared.clock.put_ahead(TTL);
    let second = Node::start(shared, "second", &Placement::clustered());
    until_served(&second, &id).await;
    (first, second, id)
}

#[tokio::test(start_paused = true)]
async fn a_zombie_cannot_write_after_its_shard_was_taken_over() {
    let shared = SharedStore::new();
    let (first, second, id) = taken_over(&shared).await;
    let refused = first.accounts.get(id.clone()).ask(Deposit(100)).await;
    let Err(DurableStateError::Shard(ShardRefusal::Moved { shard })) = refused else {
        panic!("the zombie's write must be fenced: {refused:?}");
    };
    assert_eq!(shard, shard_of(&id));
    assert_eq!(second.stored_balance(&id).await, Some(10));
    assert_eq!(
        second.accounts.get(id.clone()).ask(Deposit(1)).await.ok(),
        Some(11)
    );
    assert_eq!(second.stored_balance(&id).await, Some(11));
}

#[tokio::test(start_paused = true)]
async fn a_zombies_refusal_is_not_answered_from_a_state_another_node_replaced() {
    let shared = SharedStore::new();
    let (first, second, id) = taken_over(&shared).await;
    second
        .accounts
        .get(id.clone())
        .ask(Deposit(1000))
        .await
        .expect("the owner writes");
    sleep(TTL).await;
    // From its memory the zombie would answer `Overdrawn`.
    let answer = first.accounts.get(id).ask(Withdraw(500)).await;
    assert!(
        matches!(
            answer,
            Err(DurableStateError::Shard(ShardRefusal::Moved { .. }))
        ),
        "{answer:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_linearizable_read_uses_memory_within_the_window_and_the_store_after_it() {
    let shared = SharedStore::new();
    let mut node = Node::start(&shared, "one", &Placement::clustered());
    let id = "tenant-0/main";
    until_served(&node, id).await;
    node.accounts
        .get(id)
        .ask(Deposit(3))
        .await
        .expect("the owner writes");
    node.freeze_leases().await;

    let before = node.script.table_reads();
    assert_eq!(node.resident_balance(id).await, Some(3));
    assert_eq!(node.script.table_reads(), before);

    // Nobody claimed the shard, so the store confirms the lease and memory answers.
    sleep(HELD).await;
    assert_eq!(node.resident_balance(id).await, Some(3));
    assert_eq!(node.script.table_reads(), before + 1);
}

#[tokio::test(start_paused = true)]
async fn a_linearizable_read_past_the_window_notices_the_new_owner() {
    let shared = SharedStore::new();
    let (first, second, id) = taken_over(&shared).await;
    second
        .accounts
        .get(id.clone())
        .ask(Deposit(1))
        .await
        .expect("the owner writes");
    sleep(HELD).await;
    let answer = first.accounts.get(id.clone()).read_linearizable().await;
    assert!(
        matches!(
            answer,
            Err(DurableStateError::Shard(ShardRefusal::Moved { .. }))
        ),
        "{answer:?}"
    );
    assert_eq!(second.resident_balance(&id).await, Some(11));
}

/// Carry the dispatches of one node to the other's inlet, as a mesh does.
fn bridge(
    carried: &mut JoinSet<()>,
    sender: &'static str,
    mut dispatches: mpsc::Receiver<ShardDispatch>,
    inlet: ShardInlet,
) {
    carried.spawn(async move {
        while let Some(ShardDispatch { request, reply, .. }) = dispatches.recv().await {
            let answer: Bytes = inlet.deliver(sender, &request).await;
            if let Some(reply) = reply {
                let _caller_gone = reply.send(Ok(answer));
            }
        }
    });
}

struct BridgedPair {
    first: Node,
    second: Node,
    _carried: JoinSet<()>,
}

async fn bridged(shared: &SharedStore) -> BridgedPair {
    let mut first = Node::start(shared, "first", &Placement::clustered());
    until_served(&first, "tenant-0/main").await;
    let mut second = Node::start(shared, "second", &Placement::clustered());
    let mut carried = JoinSet::new();
    let (_closed, nothing) = mpsc::channel(1);
    let from_first = core::mem::replace(&mut first.dispatches, nothing);
    let (_closed, nothing) = mpsc::channel(1);
    let from_second = core::mem::replace(&mut second.dispatches, nothing);
    bridge(&mut carried, "first", from_first, second.inlet.clone());
    bridge(&mut carried, "second", from_second, first.inlet.clone());
    settle().await;
    BridgedPair {
        first,
        second,
        _carried: carried,
    }
}

#[tokio::test(start_paused = true)]
async fn a_routed_command_runs_at_the_owner_and_its_reply_comes_back() {
    let shared = SharedStore::new();
    let pair = bridged(&shared).await;
    let id = served_by(&pair.second).await;
    let remote = pair.first.accounts.get(id.clone());
    assert_eq!(remote.ask_routed(Deposit(9)).await.ok(), Some(9));
    let refused = remote.ask_routed(Withdraw(10)).await;
    let Err(DurableStateError::Rejected(overdrawn)) = refused else {
        panic!("the entity's own error must come back: {refused:?}");
    };
    assert_eq!(
        overdrawn,
        Overdrawn {
            balance: 9,
            requested: 10
        }
    );
    assert_eq!(pair.second.resident_balance(&id).await, Some(9));
}

#[tokio::test(start_paused = true)]
async fn a_routed_command_follows_a_shard_that_moved_while_it_was_sent() {
    let shared = SharedStore::new();
    let mut pair = bridged(&shared).await;
    let id = served_by(&pair.second).await;
    // The first node's routes still name the second one.
    pair.second.leave().await;
    let remote = pair.first.accounts.get(id.clone());
    assert_eq!(remote.ask_routed(Deposit(4)).await.ok(), Some(4));
    assert_eq!(pair.first.resident_balance(&id).await, Some(4));
}

#[tokio::test(start_paused = true)]
async fn a_routed_command_whose_answer_was_lost_is_uncertain() {
    let shared = SharedStore::new();
    let mut first = Node::start(&shared, "first", &Placement::clustered());
    until_served(&first, "tenant-0/main").await;
    let second = Node::start(&shared, "second", &Placement::clustered());
    settle().await;
    let id = served_by(&second).await;
    while first.dispatches.try_recv().is_ok() {}
    let remote = first.accounts.get(id.clone());
    let asked = tokio::spawn(async move { remote.ask_routed(Deposit(4)).await });
    let ShardDispatch { to, reply, request } =
        first.dispatches.recv().await.expect("the command is sent");
    assert_eq!(to.endpoint(), Some("second"));
    let _answer = second.inlet.deliver("first", &request).await;
    let lost = SharedError::new(core::fmt::Error);
    reply
        .expect("a command waits for its answer")
        .send(Err(ForwardFailure::Lost(lost)))
        .expect("the caller still waits");
    let answer = asked.await.expect("the call ends");
    assert!(
        matches!(answer, Err(DurableStateError::Uncertain(_))),
        "{answer:?}"
    );
    assert_eq!(second.stored_balance(&id).await, Some(4));
}

#[tokio::test(start_paused = true)]
async fn a_routed_read_whose_answer_was_lost_failed_and_may_be_repeated() {
    let shared = SharedStore::new();
    let mut first = Node::start(&shared, "first", &Placement::clustered());
    until_served(&first, "tenant-0/main").await;
    let second = Node::start(&shared, "second", &Placement::clustered());
    settle().await;
    let id = served_by(&second).await;
    while first.dispatches.try_recv().is_ok() {}
    let remote = first.accounts.get(id);
    let read = tokio::spawn(async move { remote.read_linearizable_routed().await });
    let ShardDispatch { reply, .. } = first.dispatches.recv().await.expect("the read is sent");
    drop(reply);
    let answer = read.await.expect("the call ends");
    assert!(
        matches!(answer, Err(DurableStateError::Read(_))),
        "{answer:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_routed_read_sees_every_command_the_owner_confirmed() {
    let shared = SharedStore::new();
    let pair = bridged(&shared).await;
    let id = served_by(&pair.second).await;
    let remote = pair.first.accounts.get(id.clone());
    assert_eq!(remote.read_linearizable_routed().await.ok(), Some(None));
    remote.ask_routed(Deposit(9)).await.expect("it is accepted");
    for node in [&pair.first, &pair.second] {
        let account = node.accounts.get(id.clone());
        let read = account.read_linearizable_routed().await;
        assert_eq!(read.ok(), Some(Some(Account { balance: 9 })));
    }
}

#[tokio::test(start_paused = true)]
async fn a_frame_that_cannot_be_read_is_answered_and_changes_nothing() {
    let shared = SharedStore::new();
    let node = Node::start(&shared, "one", &Placement::clustered());
    until_served(&node, "tenant-0/main").await;
    let answer = node.inlet.deliver("one", b"not a frame").await;
    assert_ne!(answer, Bytes::new());
    assert_eq!(node.stored_balance("tenant-0/main").await, None);
}

#[tokio::test(start_paused = true)]
async fn moving_shards_never_lose_or_repeat_an_accepted_deposit() {
    let shared = SharedStore::new();
    let pair = Arc::new(bridged(&shared).await);
    let ids: Vec<String> = tenants().take(16).collect();
    let mut callers = JoinSet::new();
    for id in ids.clone() {
        let pair = Arc::clone(&pair);
        callers.spawn(async move {
            let mut accepted = 0;
            for round in 0..40 {
                let node = if round % 2 == 0 {
                    &pair.first
                } else {
                    &pair.second
                };
                match node.accounts.get(id.clone()).ask_routed(Deposit(1)).await {
                    Ok(_) => accepted += 1,
                    Err(DurableStateError::Shard(_) | DurableStateError::NotApplied(_)) => {}
                    Err(other) => panic!("{other:?}"),
                }
                sleep(Duration::from_secs(1)).await;
            }
            (id, accepted)
        });
    }
    // A third node takes some of the shards while the callers run.
    sleep(Duration::from_secs(5)).await;
    let third = Node::start(&shared, "third", &Placement::clustered());
    let mut accepted = callers.join_all().await;
    accepted.sort();
    let mut stored = Vec::new();
    for (id, _) in &accepted {
        stored.push((id.clone(), third.stored_balance(id).await.unwrap_or(0)));
    }
    assert_eq!(stored, accepted);
    assert_ne!(serves(&third).await, Vec::new());
}

#[test]
fn a_member_prints_as_its_whole_identity() {
    let member = MemberId::from_bytes([0xab; 16]);
    assert_eq!(member.to_string(), "ab".repeat(16));
}
