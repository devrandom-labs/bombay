//! Cycle A Loop 1 Independent Red-Team Breaker B suite for `bombay-rs v0.28.0`:
//! runtime, macro, pub/sub, pools, cancellation safety, and remote topic traps.

mod application_support;
#[cfg(feature = "remote")]
mod network_support;
#[cfg(all(feature = "durable", feature = "remote"))]
mod scripted_store;

use core::future::Future;
use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};

use application_support::{poll_once, retired_clean, within};
use bombay::Batch;
use bombay::discovery::{PubSubLimit, PubSubLimits, SlowSubscriber};
use bombay::prelude::*;
use bombay::{PubSubError, PubSubSubscription, Published};
use bombay_test_support::assert_cancellation_safe;
use proptest::prelude::*;
use proptest::test_runner::TestRunner;
#[cfg(feature = "remote")]
use tokio::sync::Barrier;
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};

#[cfg(feature = "remote")]
use bombay::ports::identity::{
    CallContext, CallerSession, DeploymentId, NodeAid, OperationPermission, RuntimeSessionId,
};
#[cfg(feature = "remote")]
use bombay::ports::topic::{
    TopicCheckpoint, TopicCheckpointAdvance, TopicCheckpointError, TopicCheckpointExpectation,
    TopicCheckpointKey, TopicCheckpointPort, TopicCheckpointScope, TopicName, TopicPublisherConfig,
    TopicReplayCapacity, TopicSequenceProvenance, TopicSubscriberConfig, TopicSubscriberGate,
};
#[cfg(feature = "remote")]
use bombay::remote::{
    DEFAULT_MESH_WIRE_LIMITS, InMemoryTopicCheckpoints, MeshWireLimits, TopicDelivery,
    TopicPublishError, TopicRecv, TopicSubscriberMatch,
};
#[cfg(feature = "remote")]
use bombay::testing::{SimulatedMeshIdentity, SimulatedTopicAuthority};
#[cfg(feature = "remote")]
use network_support::network::{EndpointRole, configuration, reserve_localhost_addresses};
#[cfg(feature = "remote")]
use serde::{Deserialize, Serialize};

#[cfg(all(feature = "durable", feature = "remote"))]
use bombay::durable::{ProjectionStatus, StateTableError, TopicProducerHosting};
#[cfg(all(feature = "durable", feature = "remote"))]
use bombay::ports::identity::{
    AuthorizationDenial, AuthorizationRefusal, DiscoveryEpoch, EvidenceClaims, IdentityAssurance,
    ProofSubject, ProtectionInput, ProtocolName, TenantId, VerificationFailure, VerificationInput,
};
#[cfg(all(feature = "durable", feature = "remote"))]
use bombay::ports::topic::{TopicAuthorityRequest, TopicPublicationBinding};
#[cfg(all(feature = "durable", feature = "remote"))]
use bombay::remote::{Network, TopicEvent};
#[cfg(all(feature = "durable", feature = "remote"))]
use bombay::testing::SimulatedProofError;
#[cfg(all(feature = "durable", feature = "remote"))]
use bombay::{FollowerEndKind, MailboxCapacity};
#[cfg(all(feature = "durable", feature = "remote"))]
use bombay_durable_drivers::memory::InMemoryStore;
#[cfg(all(feature = "durable", feature = "remote"))]
use core::convert::Infallible;
#[cfg(all(feature = "durable", feature = "remote"))]
use mnesis::{AggregateState, DomainEvent, Events, Handle};
#[cfg(all(feature = "durable", feature = "remote"))]
use mnesis_store::Store;
#[cfg(all(feature = "durable", feature = "remote"))]
use scripted_store::ScriptedStore;

const PROPTEST_CASES: u32 = 256;
const RECLOSE_SENTINEL: u64 = u64::MAX;
const STASH_CAP: usize = 4;

fn lock_clean<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn non_zero_usize(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("positive non-zero bound")
}

fn non_zero_u32(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).expect("positive non-zero count")
}

// =============================================================================
// LAYER A.1: Zero-Shared-Code Reference Model for `#[bombay(stash_unless)]`
// =============================================================================

#[derive(Clone, Copy, Debug)]
enum StashStep {
    Push(u64),
    PushReclose,
    OpenAccept,
    OpenReject,
    BypassPeek,
}

fn stash_step_strategy() -> impl Strategy<Value = StashStep> {
    prop_oneof![
        5 => (1_u64..=200_u64).prop_map(StashStep::Push),
        2 => Just(StashStep::PushReclose),
        2 => Just(StashStep::OpenAccept),
        2 => Just(StashStep::OpenReject),
        2 => Just(StashStep::BypassPeek),
    ]
}

#[derive(Default)]
struct StashOracle {
    open: bool,
    stashed: VecDeque<u64>,
    committed: Vec<u64>,
}

impl StashOracle {
    fn replay_until_closed(&mut self) -> Vec<usize> {
        let mut results = Vec::new();
        while self.open {
            let Some(next) = self.stashed.pop_front() else {
                break;
            };
            results.push(self.apply_push(next));
        }
        results
    }

    fn apply_push(&mut self, value: u64) -> usize {
        if value == RECLOSE_SENTINEL {
            self.open = false;
        } else {
            self.committed.push(value);
        }
        self.committed.len()
    }
}

#[derive(Default)]
struct GatekeeperActor {
    open: bool,
    log: Vec<u64>,
    bypass_reads: u64,
}

#[bombay::actor]
#[bombay(stash_unless = Self::is_open, stash_limit = 4)]
impl GatekeeperActor {
    const fn is_open(&self) -> bool {
        self.open
    }

    #[bombay(unstash_all)]
    fn set_gate(&mut self, next_open: bool) -> Result<bool, &'static str> {
        self.open = next_open;
        if self.open {
            Ok(true)
        } else {
            Err("gate-refused")
        }
    }

    #[bombay(bypass_stash)]
    fn peek_state(&mut self) -> (bool, usize, u64) {
        self.bypass_reads += 1;
        (self.open, self.log.len(), self.bypass_reads)
    }

    fn push(&mut self, value: u64) -> usize {
        if value == RECLOSE_SENTINEL {
            self.open = false;
        } else {
            self.log.push(value);
        }
        self.log.len()
    }
}

type PendingPush = Pin<Box<dyn Future<Output = Result<usize, LocalCallError>> + Send>>;

async fn apply_stash_push(
    actor: &ActorRef<GatekeeperActor>,
    oracle: &mut StashOracle,
    pending: &mut VecDeque<PendingPush>,
    expected_bypass: &mut u64,
    wire_value: u64,
) -> Result<(), TestCaseError> {
    if oracle.open {
        let expected = oracle.apply_push(wire_value);
        let actual = within(actor.push(wire_value))
            .await
            .expect("open actor answers push");
        prop_assert_eq!(actual, expected);
    } else if oracle.stashed.len() < STASH_CAP {
        let cloned = actor.clone();
        let mut fut: PendingPush = Box::pin(async move { cloned.push(wire_value).await });
        prop_assert!(poll_once(&mut fut).await.is_pending());
        *expected_bypass += 1;
        let observed = within(actor.peek_state())
            .await
            .expect("bypass runs while closed");
        prop_assert_eq!(observed, (false, oracle.committed.len(), *expected_bypass));
        oracle.stashed.push_back(wire_value);
        pending.push_back(fut);
    } else {
        let refused = within(actor.push(wire_value)).await;
        prop_assert!(
            matches!(refused, Err(LocalCallError::StashFull)),
            "expected StashFull at capacity, got {refused:?}"
        );
    }
    Ok(())
}

async fn apply_stash_open_accept(
    actor: &ActorRef<GatekeeperActor>,
    oracle: &mut StashOracle,
    pending: &mut VecDeque<PendingPush>,
    expected_bypass: &mut u64,
) -> Result<(), TestCaseError> {
    let outcome = within(actor.set_gate(true))
        .await
        .expect("unstash_all open runs");
    prop_assert_eq!(outcome, Ok(true));
    oracle.open = true;
    for expected in oracle.replay_until_closed() {
        let fut = pending.pop_front().expect("pending stashed future exists");
        let actual = within(fut).await.expect("replayed call answers");
        prop_assert_eq!(actual, expected);
    }
    *expected_bypass += 1;
    let observed = within(actor.peek_state())
        .await
        .expect("bypass verifies post-replay state");
    prop_assert_eq!(
        observed,
        (oracle.open, oracle.committed.len(), *expected_bypass)
    );
    if let Some(front) = pending.front_mut() {
        prop_assert!(poll_once(front).await.is_pending());
    }
    Ok(())
}

async fn apply_stash_open_reject(
    actor: &ActorRef<GatekeeperActor>,
    oracle: &mut StashOracle,
    pending: &mut VecDeque<PendingPush>,
    expected_bypass: &mut u64,
) -> Result<(), TestCaseError> {
    let outcome = within(actor.set_gate(false))
        .await
        .expect("unstash_all reject runs");
    prop_assert_eq!(outcome, Err("gate-refused"));
    oracle.open = false;
    *expected_bypass += 1;
    let observed = within(actor.peek_state())
        .await
        .expect("bypass runs after rejected open");
    prop_assert_eq!(observed, (false, oracle.committed.len(), *expected_bypass));
    if let Some(front) = pending.front_mut() {
        prop_assert!(poll_once(front).await.is_pending());
    }
    Ok(())
}

async fn execute_stash_trace(steps: Vec<StashStep>) -> Result<(), TestCaseError> {
    let mut app = within(App::begin().open())
        .await
        .expect("gatekeeper app starts");
    let actor = within(app.actor(GatekeeperActor::default()))
        .await
        .expect("gatekeeper app starts");
    let app = within(app.ready()).await.expect("gatekeeper app starts");
    let mut oracle = StashOracle::default();
    let mut pending: VecDeque<PendingPush> = VecDeque::new();
    let mut expected_bypass = 0_u64;

    for step in steps {
        match step {
            StashStep::Push(_) | StashStep::PushReclose => {
                apply_stash_push(
                    &actor,
                    &mut oracle,
                    &mut pending,
                    &mut expected_bypass,
                    value_of(step),
                )
                .await?;
            }
            StashStep::OpenAccept => {
                apply_stash_open_accept(&actor, &mut oracle, &mut pending, &mut expected_bypass)
                    .await?;
            }
            StashStep::OpenReject => {
                apply_stash_open_reject(&actor, &mut oracle, &mut pending, &mut expected_bypass)
                    .await?;
            }
            StashStep::BypassPeek => {
                expected_bypass += 1;
                let observed = within(actor.peek_state())
                    .await
                    .expect("bypass_stash executes immediately");
                prop_assert_eq!(
                    observed,
                    (oracle.open, oracle.committed.len(), expected_bypass)
                );
            }
        }
    }

    drop(retired_clean(app).await);
    prop_assert_eq!(pending.len(), oracle.stashed.len());
    for remaining in pending {
        let settled = within(remaining).await;
        prop_assert!(
            matches!(settled, Err(LocalCallError::Unread)),
            "remaining stashed call must settle as Unread on retirement, got {settled:?}"
        );
    }
    Ok(())
}

const fn value_of(step: StashStep) -> u64 {
    match step {
        StashStep::Push(value) => value,
        StashStep::PushReclose => RECLOSE_SENTINEL,
        StashStep::OpenAccept | StashStep::OpenReject | StashStep::BypassPeek => 0,
    }
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn proptest_stash_reference_model() {
    let handle = tokio::runtime::Handle::current();
    let executed = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&executed);
    tokio::task::block_in_place(move || {
        let mut runner = TestRunner::new(ProptestConfig::with_cases(PROPTEST_CASES));
        let strategy = prop::collection::vec(stash_step_strategy(), 1..=18);
        runner
            .run(&strategy, |steps| {
                counter.fetch_add(1, Ordering::AcqRel);
                handle.block_on(execute_stash_trace(steps))
            })
            .expect("stash reference model matches implementation");
    });
    assert_eq!(executed.load(Ordering::Acquire), PROPTEST_CASES as usize);
}

// =============================================================================
// LAYER A.2a: Zero-Shared-Code Reference Model for Partitioned `#[bombay(batch)]`
// =============================================================================

#[derive(Clone, Copy, Debug)]
pub struct BatchJob {
    tenant: u8,
    seq: u32,
    omit_reply: bool,
}

fn batch_job_strategy() -> impl Strategy<Value = BatchJob> {
    (0_u8..4_u8, 1_u32..1_000_u32, any::<bool>()).prop_map(|(tenant, seq, omit_reply)| BatchJob {
        tenant,
        seq,
        omit_reply,
    })
}

const fn correlated_batch_output(tenant: u8, seq: u32) -> u64 {
    ((tenant as u64) << 32) | (seq as u64)
}

#[derive(Clone, Default)]
struct MutBatchActor {
    batches_seen: u64,
}

#[bombay::actor]
impl MutBatchActor {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "the batch attribute calls its key with a borrowed request"
    )]
    const fn tenant(job: &BatchJob) -> u8 {
        job.tenant
    }

    #[bombay(batch = Self::tenant)]
    fn execute_batch(&mut self, batch: Batch<u8, BatchedCall<BatchJob, u64>>) {
        self.batches_seen += 1;
        let partition = batch.partition;
        for call in batch.items {
            let job = *call.request();
            assert_eq!(job.tenant, partition);
            if job.omit_reply {
                drop(call);
            } else {
                call.reply(correlated_batch_output(job.tenant, job.seq));
            }
        }
    }
}

#[derive(Clone, Default)]
struct SharedBatchActor;

#[bombay::actor]
impl SharedBatchActor {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "the batch attribute calls its key with a borrowed request"
    )]
    const fn tenant(job: &BatchJob) -> u8 {
        job.tenant
    }

    #[bombay(batch = Self::tenant)]
    fn execute_batch(&self, batch: Batch<u8, BatchedCall<BatchJob, u64>>) {
        let partition = batch.partition;
        for call in batch.items {
            let job = *call.request();
            assert_eq!(job.tenant, partition);
            if job.omit_reply {
                return;
            }
            call.reply(correlated_batch_output(job.tenant, job.seq));
        }
    }
}

#[derive(Clone, Default)]
struct AsyncBatchActor;

#[bombay::actor]
impl AsyncBatchActor {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "the batch attribute calls its key with a borrowed request"
    )]
    const fn tenant(job: &BatchJob) -> u8 {
        job.tenant
    }

    #[bombay(batch = Self::tenant)]
    async fn execute_batch(&self, batch: Batch<u8, BatchedCall<BatchJob, u64>>) {
        let partition = batch.partition;
        bombay::yield_now().await;
        for call in batch.items {
            let job = *call.request();
            assert_eq!(job.tenant, partition);
            if job.omit_reply {
                drop(call);
            } else {
                call.reply(correlated_batch_output(job.tenant, job.seq));
            }
        }
    }
}

async fn verify_batch_burst(
    mut_actor: &ActorRef<MutBatchActor>,
    shared_actor: &ActorRef<SharedBatchActor>,
    async_actor: &ActorRef<AsyncBatchActor>,
    jobs: Vec<BatchJob>,
) -> Result<(), TestCaseError> {
    let mut mut_futs = Vec::with_capacity(jobs.len());
    let mut async_futs = Vec::with_capacity(jobs.len());
    for &job in &jobs {
        mut_futs.push(mut_actor.execute_batch(job));
        async_futs.push(async_actor.execute_batch(job));
    }
    let mut_outcomes = within(futures_util::future::join_all(mut_futs)).await;
    let async_outcomes = within(futures_util::future::join_all(async_futs)).await;
    for ((job, mut_res), async_res) in jobs.iter().zip(mut_outcomes).zip(async_outcomes) {
        if job.omit_reply {
            prop_assert!(matches!(mut_res, Err(LocalCallError::Unanswered)));
            prop_assert!(matches!(async_res, Err(LocalCallError::Unanswered)));
        } else {
            let expected = correlated_batch_output(job.tenant, job.seq);
            prop_assert_eq!(mut_res.expect("mut batch reply"), expected);
            prop_assert_eq!(async_res.expect("async batch reply"), expected);
        }
    }

    // Exercise `&self` early-return batch dropping remaining calls cleanly without hanging.
    let mut shared_futs = Vec::with_capacity(jobs.len());
    for &job in &jobs {
        shared_futs.push(shared_actor.execute_batch(job));
    }
    let shared_outcomes = within(futures_util::future::join_all(shared_futs)).await;
    for (job, res) in jobs.iter().zip(shared_outcomes) {
        if job.omit_reply {
            prop_assert!(matches!(res, Err(LocalCallError::Unanswered)));
        } else {
            let expected = correlated_batch_output(job.tenant, job.seq);
            match res {
                Ok(val) => prop_assert_eq!(val, expected),
                Err(LocalCallError::Unanswered) => {
                    // Valid when an earlier `omit_reply` in the same partition batch returned early.
                    prop_assert!(
                        jobs.iter()
                            .any(|other| other.tenant == job.tenant && other.omit_reply)
                    );
                }
                Err(other) => prop_assert!(false, "unexpected shared batch error: {other:?}"),
            }
        }
    }
    Ok(())
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn proptest_batch_partition_reference_model() {
    let limits = BatchLimits {
        max_items: non_zero_usize(4),
        max_partitions: non_zero_usize(8),
        linger: Some(Duration::from_millis(1)),
        ..BatchLimits::standard()
    };
    let mut app = within(App::begin().open())
        .await
        .expect("batch pool app starts");
    let mut_actor = within(app.actor(MutBatchActor::default().workers(2).batch_workers(limits)))
        .await
        .expect("batch pool app starts");
    let shared_actor = within(app.actor(SharedBatchActor.workers(2).batch_workers(limits)))
        .await
        .expect("batch pool app starts");
    let async_actor = within(app.actor(AsyncBatchActor.workers(2).batch_workers(limits)))
        .await
        .expect("batch pool app starts");
    let app = within(app.ready()).await.expect("batch pool app starts");
    let handle = tokio::runtime::Handle::current();
    let executed = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&executed);

    tokio::task::block_in_place(move || {
        let mut runner = TestRunner::new(ProptestConfig::with_cases(PROPTEST_CASES));
        let strategy = prop::collection::vec(batch_job_strategy(), 1..=10);
        runner
            .run(&strategy, |jobs| {
                counter.fetch_add(1, Ordering::AcqRel);
                handle.block_on(verify_batch_burst(
                    &mut_actor,
                    &shared_actor,
                    &async_actor,
                    jobs,
                ))
            })
            .expect("partitioned batch reference model matches");
    });
    assert_eq!(executed.load(Ordering::Acquire), PROPTEST_CASES as usize);
    drop(retired_clean(app).await);
}

// =============================================================================
// LAYER A.2b: Zero-Shared-Code Reference Model for `App::pubsub`
// =============================================================================

#[derive(Clone, Copy, Debug)]
enum PubSubStep {
    Subscribe { topic: u8, buffer_pow: u8 },
    Publish { topic: u8, value: u32 },
    Recv { slot: usize },
    DropSub { slot: usize },
}

fn pubsub_step_strategy() -> impl Strategy<Value = PubSubStep> {
    prop_oneof![
        3 => (0_u8..3_u8, 0_u8..=2_u8).prop_map(|(topic, buffer_pow)| PubSubStep::Subscribe { topic, buffer_pow }),
        5 => (0_u8..3_u8, 1_u32..500_u32).prop_map(|(topic, value)| PubSubStep::Publish { topic, value }),
        4 => (0_usize..4_usize).prop_map(|slot| PubSubStep::Recv { slot }),
        2 => (0_usize..4_usize).prop_map(|slot| PubSubStep::DropSub { slot }),
    ]
}

struct SubOracle {
    topic: u8,
    capacity: usize,
    next_ordinal: u64,
    buffered: VecDeque<(NonZeroU64, u32)>,
    consecutive_misses: u32,
    evicted: bool,
    last_received: Option<NonZeroU64>,
}

struct PubSubOracle {
    max_topics: usize,
    evict_after: Option<u32>,
    subs: Vec<SubOracle>,
}

impl PubSubOracle {
    fn new(max_topics: usize, evict_after: Option<u32>) -> Self {
        Self {
            max_topics,
            evict_after,
            subs: Vec::new(),
        }
    }

    fn active_topics(&self) -> BTreeSet<u8> {
        self.subs
            .iter()
            .filter(|sub| !sub.evicted)
            .map(|sub| sub.topic)
            .collect()
    }

    fn live_count_on(&self, topic: u8) -> usize {
        self.subs
            .iter()
            .filter(|sub| !sub.evicted && sub.topic == topic)
            .count()
    }
}

async fn apply_pubsub_subscribe(
    hub: &PubSubRef<u8, u32>,
    oracle: &mut PubSubOracle,
    live_subs: &mut Vec<PubSubSubscription<u8, u32>>,
    topic: u8,
    buffer_pow: u8,
) -> Result<(), TestCaseError> {
    let raw_buf = 1_usize << (buffer_pow + 1);
    let active = oracle.active_topics();
    let would_exceed = !active.contains(&topic) && active.len() >= oracle.max_topics;
    let res = within(hub.subscribe(topic, non_zero_usize(raw_buf))).await;
    if would_exceed {
        prop_assert!(
            matches!(res, Err(PubSubError::Refused(PubSubLimit::Topics))),
            "expected Topics refusal, got {res:?}"
        );
    } else {
        let sub = res.expect("subscription within topic limit succeeds");
        live_subs.push(sub);
        oracle.subs.push(SubOracle {
            topic,
            capacity: raw_buf,
            next_ordinal: 1,
            buffered: VecDeque::new(),
            consecutive_misses: 0,
            evicted: false,
            last_received: None,
        });
    }
    Ok(())
}

async fn apply_pubsub_publish(
    hub: &PubSubRef<u8, u32>,
    oracle: &mut PubSubOracle,
    topic: u8,
    value: u32,
) -> Result<(), TestCaseError> {
    let expected_subs = oracle.live_count_on(topic);
    let outcome = within(hub.publish(topic, value))
        .await
        .expect("publish answers");
    if expected_subs == 0 {
        prop_assert_eq!(outcome, Published::NoSubscribers);
        return Ok(());
    }
    let Published::Offered { subscribers, .. } = outcome else {
        prop_assert!(false, "expected Offered, got {outcome:?}");
        return Ok(());
    };
    prop_assert_eq!(subscribers.get(), expected_subs);
    for sub in &mut oracle.subs {
        if sub.evicted || sub.topic != topic {
            continue;
        }
        let ordinal = NonZeroU64::new(sub.next_ordinal).expect("non-zero ordinal");
        sub.next_ordinal += 1;
        if sub.buffered.len() < sub.capacity {
            sub.buffered.push_back((ordinal, value));
            sub.consecutive_misses = 0;
        } else {
            sub.consecutive_misses += 1;
            if oracle
                .evict_after
                .is_some_and(|limit| sub.consecutive_misses >= limit)
            {
                sub.evicted = true;
            }
        }
    }
    Ok(())
}

async fn apply_pubsub_recv(
    oracle: &mut PubSubOracle,
    live_subs: &mut [PubSubSubscription<u8, u32>],
    slot: usize,
) -> Result<(), TestCaseError> {
    if live_subs.is_empty() {
        return Ok(());
    }
    let index = slot % live_subs.len();
    let expected = oracle.subs[index].buffered.pop_front();
    match expected {
        Some((exp_ord, exp_val)) => {
            let received = within(live_subs[index].recv())
                .await
                .expect("buffered publication must arrive");
            prop_assert_eq!(received.topic, oracle.subs[index].topic);
            prop_assert_eq!(received.value, exp_val);
            if let Some(prev) = oracle.subs[index].last_received {
                prop_assert!(received.ordinal > prev);
            }
            prop_assert_eq!(received.ordinal, exp_ord);
            oracle.subs[index].last_received = Some(received.ordinal);
        }
        None if oracle.subs[index].evicted => {
            let received = within(live_subs[index].recv()).await;
            prop_assert_eq!(received, None);
        }
        None => {}
    }
    Ok(())
}

async fn apply_pubsub_drop(
    hub: &PubSubRef<u8, u32>,
    oracle: &mut PubSubOracle,
    live_subs: &mut Vec<PubSubSubscription<u8, u32>>,
    slot: usize,
) -> Result<(), TestCaseError> {
    if live_subs.is_empty() {
        return Ok(());
    }
    let index = slot % live_subs.len();
    drop(live_subs.remove(index));
    oracle.subs.remove(index);
    if oracle.active_topics().len() >= oracle.max_topics {
        return Ok(());
    }
    let probe_topic = 99_u8;
    for _ in 0..64 {
        match within(hub.subscribe(probe_topic, non_zero_usize(2))).await {
            Ok(probe) => {
                drop(probe);
                break;
            }
            Err(PubSubError::Refused(PubSubLimit::Topics)) => {
                sleep(Duration::from_millis(1)).await;
            }
            Err(other) => {
                prop_assert!(false, "topic prune failed: {other:?}");
                return Ok(());
            }
        }
    }
    for _ in 0..64 {
        if within(hub.publish(probe_topic, 0))
            .await
            .expect("probe publish")
            == Published::NoSubscribers
        {
            break;
        }
        sleep(Duration::from_millis(1)).await;
    }
    Ok(())
}

async fn execute_pubsub_trace(
    evict_mode: bool,
    steps: Vec<PubSubStep>,
) -> Result<(), TestCaseError> {
    let max_topics = 2_usize;
    let slow_policy = if evict_mode {
        SlowSubscriber::EvictAfter(non_zero_u32(2))
    } else {
        SlowSubscriber::Skip
    };
    let limits = PubSubLimits {
        topics: non_zero_usize(max_topics),
        subscribers_per_topic: non_zero_usize(8),
        slow_subscriber: slow_policy,
    };
    let mut app = within(App::begin().open())
        .await
        .expect("pubsub app starts");
    let hub = within(app.pubsub(PubSubHosting::<u8, u32>::new(limits)))
        .await
        .expect("pubsub app starts");
    let app = within(app.ready()).await.expect("pubsub app starts");
    let mut oracle = PubSubOracle::new(max_topics, evict_mode.then_some(2));
    let mut live_subs: Vec<PubSubSubscription<u8, u32>> = Vec::new();

    for step in steps {
        match step {
            PubSubStep::Subscribe { topic, buffer_pow } => {
                apply_pubsub_subscribe(&hub, &mut oracle, &mut live_subs, topic, buffer_pow)
                    .await?;
            }
            PubSubStep::Publish { topic, value } => {
                apply_pubsub_publish(&hub, &mut oracle, topic, value).await?;
            }
            PubSubStep::Recv { slot } => {
                apply_pubsub_recv(&mut oracle, &mut live_subs, slot).await?;
            }
            PubSubStep::DropSub { slot } => {
                apply_pubsub_drop(&hub, &mut oracle, &mut live_subs, slot).await?;
            }
        }
    }

    drop(live_subs);
    drop(retired_clean(app).await);
    Ok(())
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn proptest_pubsub_reference_model() {
    let handle = tokio::runtime::Handle::current();
    let executed = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&executed);
    tokio::task::block_in_place(move || {
        let mut runner = TestRunner::new(ProptestConfig::with_cases(PROPTEST_CASES));
        let strategy = (
            any::<bool>(),
            prop::collection::vec(pubsub_step_strategy(), 1..=16),
        );
        runner
            .run(&strategy, |(evict_mode, steps)| {
                counter.fetch_add(1, Ordering::AcqRel);
                handle.block_on(execute_pubsub_trace(evict_mode, steps))
            })
            .expect("pubsub reference model matches implementation");
    });
    assert_eq!(executed.load(Ordering::Acquire), PROPTEST_CASES as usize);
}

// =============================================================================
// LAYER A.2c: Reference Model for `#[bombay(flow_key)]`, `CallContext`, `.fair()`, `.rate_limited()`
// =============================================================================

#[derive(Clone)]
struct FairGate {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl FairGate {
    fn new() -> Self {
        Self {
            entered: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
        }
    }
}

struct TenantTicket {
    tenant: u8,
    seq: u32,
}

#[derive(Clone)]
struct FairTenantActor {
    gate: FairGate,
    log: Vec<(u8, u32)>,
}

#[bombay::actor]
impl FairTenantActor {
    const fn owner(ticket: &TenantTicket) -> u8 {
        ticket.tenant
    }

    fn block_worker(&mut self, reply: ReplyHandle<()>) -> Answer {
        let gate = self.gate.clone();
        reply.respond_async(async move {
            gate.entered.notify_one();
            gate.release.notified().await;
        })
    }

    fn record_direct(&mut self, #[bombay(flow_key)] tenant: u8, seq: u32) {
        self.log.push((tenant, seq));
    }

    #[bombay(flow_key = Self::owner)]
    fn record_ticket(&mut self, ticket: TenantTicket) {
        self.log.push((ticket.tenant, ticket.seq));
    }

    fn served_log(&self) -> Vec<(u8, u32)> {
        self.log.clone()
    }
}

#[cfg(feature = "remote")]
#[derive(Clone, Default)]
struct RemoteFlowCounter {
    served: u64,
}

#[cfg(feature = "remote")]
#[bombay::actor(remote)]
impl RemoteFlowCounter {
    pub fn record(&mut self, value: u64, caller: CallContext) -> (u64, u64, String) {
        self.served += 1;
        (self.served, value, caller.caller_id().to_qb64())
    }
}

#[cfg(feature = "remote")]
fn synth_context(principal: &str, runtime: &str) -> CallContext {
    let session = CallerSession {
        principal: principal.parse().expect("valid principal AID"),
        runtime: RuntimeSessionId::try_from(Box::from(runtime)).expect("valid runtime id"),
    };
    CallContext::new(session, None, OperationPermission::Send)
}

#[cfg(feature = "remote")]
const FLOW_PRINCIPALS: [&str; 4] = [
    "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    "EHJvdXRlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    "EG5vYm9keQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
];

async fn verify_fair_pool_case(calls: &[(u8, bool)]) -> Result<(), TestCaseError> {
    let gate = FairGate::new();
    let mut fair_app = within(App::begin().open()).await.expect("fair app starts");
    let pool = within(
        fair_app.actor(
            FairTenantActor {
                gate: gate.clone(),
                log: Vec::new(),
            }
            .workers(1)
            .fair(),
        ),
    )
    .await
    .expect("fair app starts");
    let fair_app = within(fair_app.ready()).await.expect("fair app starts");
    let blocker = tokio::spawn({
        let pool = pool.clone();
        async move { pool.block_worker().await }
    });
    within(gate.entered.notified()).await;

    let mut per_tenant_sent: BTreeMap<u8, Vec<u32>> = BTreeMap::new();
    let teller = calls::try_tell(&pool);
    for (idx, &(raw_tenant, via_ticket)) in calls.iter().enumerate() {
        let tenant = raw_tenant % 4;
        let seq = u32::try_from(idx + 1).expect("bounded index");
        per_tenant_sent.entry(tenant).or_default().push(seq);
        if via_ticket {
            teller
                .record_ticket(TenantTicket { tenant, seq })
                .expect("fair mailbox accepts ticket");
        } else {
            teller
                .record_direct(tenant, seq)
                .expect("fair mailbox accepts direct call");
        }
    }
    // Wait until the fair pool actor has ingested all queued submissions into its
    // per-flow queues before releasing the worker, proving cross-flow round-robin.
    within(async {
        loop {
            let drained = fair_app
                .supervision_tree()
                .nodes
                .iter()
                .filter(|node| matches!(node.kind, ActorNodeKind::Pool { .. }))
                .all(|node| node.mailbox.as_ref().is_none_or(|mb| mb.depth == 0));
            if drained {
                break;
            }
            bombay::yield_now().await;
        }
    })
    .await;
    gate.release.notify_one();
    within(blocker)
        .await
        .expect("blocker task joins")
        .expect("blocker call answers");

    let served = within(async {
        loop {
            let log = pool.served_log().await.expect("served_log answers");
            if log.len() == calls.len() {
                break log;
            }
            bombay::yield_now().await;
        }
    })
    .await;
    prop_assert_eq!(served.len(), calls.len());

    let distinct_flows = per_tenant_sent.len();
    let first_round: BTreeSet<u8> = served
        .iter()
        .take(distinct_flows)
        .map(|&(tenant, _)| tenant)
        .collect();
    prop_assert_eq!(first_round.len(), distinct_flows);

    let mut per_tenant_seen: BTreeMap<u8, Vec<u32>> = BTreeMap::new();
    for &(tenant, seq) in &served {
        per_tenant_seen.entry(tenant).or_default().push(seq);
    }
    prop_assert_eq!(per_tenant_seen, per_tenant_sent);
    drop(retired_clean(fair_app).await);
    Ok(())
}

#[cfg(feature = "remote")]
async fn verify_remote_flow_rate_limit_case(
    burst: u32,
    max_parts: usize,
    calls: &[(u8, bool)],
) -> Result<(), TestCaseError> {
    let policy = RatePolicy::new(non_zero_u32(burst), Duration::from_secs(3_600))
        .expect("valid policy")
        .with_max_partitions(non_zero_usize(max_parts));
    let mut rate_app = within(App::begin().open())
        .await
        .expect("rate-limited remote flow app starts");
    let counter = within(rate_app.actor(RemoteFlowCounter::default().rate_limited(policy)))
        .await
        .expect("rate-limited remote flow app starts");
    let rate_app = within(rate_app.ready())
        .await
        .expect("rate-limited remote flow app starts");
    let mut used_by_principal: BTreeMap<u8, u32> = BTreeMap::new();
    let mut expected_served = 0_u64;

    for (idx, &(raw_tenant, alt_runtime)) in calls.iter().enumerate() {
        let principal_idx = raw_tenant % 4;
        let principal = FLOW_PRINCIPALS[usize::from(principal_idx)];
        let runtime = if alt_runtime { "rt-beta" } else { "rt-alpha" };
        let ctx = synth_context(principal, runtime);
        let outcome = within(counter.record(idx as u64, ctx)).await;
        if let Some(used) = used_by_principal.get_mut(&principal_idx) {
            if *used < burst {
                *used += 1;
                expected_served += 1;
                let (count, echoed, who) = outcome.expect("call within burst admitted");
                prop_assert_eq!(count, expected_served);
                prop_assert_eq!(echoed, idx as u64);
                prop_assert_eq!(who, principal);
            } else {
                prop_assert!(
                    matches!(outcome, Err(LocalCallError::Throttled { .. })),
                    "expected Throttled once burst spent, got {outcome:?}"
                );
            }
        } else if used_by_principal.len() < max_parts {
            used_by_principal.insert(principal_idx, 1);
            expected_served += 1;
            let (count, echoed, who) = outcome.expect("first call for new partition admitted");
            prop_assert_eq!(count, expected_served);
            prop_assert_eq!(echoed, idx as u64);
            prop_assert_eq!(who, principal);
        } else {
            prop_assert!(
                matches!(outcome, Err(LocalCallError::RatePartitionsExhausted)),
                "expected RatePartitionsExhausted beyond max_partitions, got {outcome:?}"
            );
        }
    }
    drop(retired_clean(rate_app).await);
    Ok(())
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_local_flow_rate_limit_case(
    burst: u32,
    max_parts: usize,
    calls: &[(u8, bool)],
) -> Result<(), TestCaseError> {
    let policy = RatePolicy::new(non_zero_u32(burst), Duration::from_secs(3_600))
        .expect("valid policy")
        .with_max_partitions(non_zero_usize(max_parts));
    let mut rate_app = within(App::begin().open())
        .await
        .expect("rate-limited local flow app starts");
    let actor = within(
        rate_app.actor(
            FairTenantActor {
                gate: FairGate::new(),
                log: Vec::new(),
            }
            .rate_limited(policy),
        ),
    )
    .await
    .expect("rate-limited local flow app starts");
    let rate_app = within(rate_app.ready())
        .await
        .expect("rate-limited local flow app starts");
    let mut used_by_tenant: BTreeMap<u8, u32> = BTreeMap::new();
    let mut expected_log = Vec::new();

    for (idx, &(raw_tenant, via_ticket)) in calls.iter().enumerate() {
        let tenant = raw_tenant % 4;
        let seq = u32::try_from(idx + 1).expect("bounded index");
        let outcome = if via_ticket {
            within(actor.record_ticket(TenantTicket { tenant, seq })).await
        } else {
            within(actor.record_direct(tenant, seq)).await
        };
        if let Some(used) = used_by_tenant.get_mut(&tenant) {
            if *used < burst {
                *used += 1;
                expected_log.push((tenant, seq));
                prop_assert_eq!(outcome.expect("call within burst admitted"), ());
            } else {
                prop_assert!(
                    matches!(outcome, Err(LocalCallError::Throttled { .. })),
                    "expected Throttled once burst spent, got {outcome:?}"
                );
            }
        } else if used_by_tenant.len() < max_parts {
            used_by_tenant.insert(tenant, 1);
            expected_log.push((tenant, seq));
            prop_assert_eq!(outcome.expect("first call for partition admitted"), ());
        } else {
            prop_assert!(
                matches!(outcome, Err(LocalCallError::RatePartitionsExhausted)),
                "expected RatePartitionsExhausted beyond max_partitions, got {outcome:?}"
            );
        }
    }
    // `served_log` has no flow key so it shares the `None` flow; verify via bypass or check count if admitted.
    if used_by_tenant.len() < max_parts {
        let observed = within(actor.served_log())
            .await
            .expect("served_log answers");
        prop_assert_eq!(observed, expected_log);
    }
    drop(retired_clean(rate_app).await);
    Ok(())
}

async fn execute_flow_rate_and_fair_case(
    burst: u32,
    max_parts: usize,
    calls: Vec<(u8, bool)>,
) -> Result<(), TestCaseError> {
    verify_fair_pool_case(&calls).await?;
    verify_local_flow_rate_limit_case(burst, max_parts, &calls).await?;
    #[cfg(feature = "remote")]
    verify_remote_flow_rate_limit_case(burst, max_parts, &calls).await?;
    Ok(())
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn proptest_flow_key_fair_and_rate_limited_reference_model() {
    let handle = tokio::runtime::Handle::current();
    let executed = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&executed);
    tokio::task::block_in_place(move || {
        let mut runner = TestRunner::new(ProptestConfig::with_cases(PROPTEST_CASES));
        let strategy = (
            1_u32..=3_u32,
            1_usize..=3_usize,
            prop::collection::vec((0_u8..4_u8, any::<bool>()), 1..=12),
        );
        runner
            .run(&strategy, |(burst, max_parts, calls)| {
                counter.fetch_add(1, Ordering::AcqRel);
                handle.block_on(execute_flow_rate_and_fair_case(burst, max_parts, calls))
            })
            .expect("flow_key fair and rate-limited reference model holds");
    });
    assert_eq!(executed.load(Ordering::Acquire), PROPTEST_CASES as usize);
}

// =============================================================================
// LAYER B: `assert_cancellation_safe` Poll-by-Poll Drop Torture
// =============================================================================

#[derive(Clone)]
struct SlowBatchWorker {
    yields: usize,
}

#[bombay::actor]
impl SlowBatchWorker {
    const fn partition(input: &(u8, u64)) -> u8 {
        input.0
    }

    #[bombay(batch = Self::partition)]
    async fn compute(&self, batch: Batch<u8, BatchedCall<(u8, u64), u64>>) {
        for _ in 0..self.yields {
            bombay::yield_now().await;
        }
        for call in batch.items {
            let (part, val) = *call.request();
            call.reply(u64::from(part) * 1_000 + val);
        }
    }
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn cancellation_torture_batched_call_futures() {
    let limits = BatchLimits {
        max_items: non_zero_usize(2),
        linger: Some(Duration::from_millis(2)),
        ..BatchLimits::standard()
    };
    let mut app = within(App::begin().open())
        .await
        .expect("batch worker app starts");
    let worker = within(
        app.actor(
            SlowBatchWorker { yields: 3 }
                .workers(1)
                .batch_workers(limits),
        ),
    )
    .await
    .expect("batch worker app starts");
    let app = within(app.ready()).await.expect("batch worker app starts");
    let handle = tokio::runtime::Handle::current();
    let next_val = AtomicU64::new(1);

    let output = tokio::task::block_in_place(|| {
        assert_cancellation_safe(
            64,
            || {
                let seq = next_val.fetch_add(1, Ordering::AcqRel);
                let client = worker.clone();
                async move { client.compute((2, seq)).await }
            },
            |_step| {
                handle.block_on(sleep(Duration::from_millis(2)));
            },
            |cancel_step| {
                let probe = handle.block_on(within(worker.compute((2, 900 + cancel_step as u64))));
                assert_eq!(
                    probe.expect("batch worker stays unwedged after drop"),
                    2_900 + cancel_step as u64
                );
            },
        )
    });
    let value = output.expect("final batched call completes");
    assert!(value >= 2_001);
    drop(retired_clean(app).await);
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn cancellation_torture_stashing_actor_futures() {
    let mut app = within(App::begin().open())
        .await
        .expect("stashing actor app starts");
    let actor = within(app.actor(GatekeeperActor::default()))
        .await
        .expect("stashing actor app starts");
    let app = within(app.ready())
        .await
        .expect("stashing actor app starts");
    let handle = tokio::runtime::Handle::current();
    let step_val = AtomicU64::new(10);

    let output = tokio::task::block_in_place(|| {
        assert_cancellation_safe(
            64,
            || {
                let closed = handle
                    .block_on(within(actor.set_gate(false)))
                    .expect("close gate");
                assert_eq!(closed, Err("gate-refused"));
                let val = step_val.fetch_add(1, Ordering::AcqRel);
                let client = actor.clone();
                async move { client.push(val).await }
            },
            |step| {
                if step == 1 {
                    drop(handle.block_on(within(actor.set_gate(true))));
                }
                handle.block_on(sleep(Duration::from_millis(2)));
            },
            |_cancel_step| {
                // Drain any stashed cancelled calls and verify clean capacity + responsiveness.
                let opened = handle
                    .block_on(within(actor.set_gate(true)))
                    .expect("open after drop");
                assert_eq!(opened, Ok(true));
                let peek = handle
                    .block_on(within(actor.peek_state()))
                    .expect("actor responsive after stashed future drop");
                assert!(peek.0);
                // Re-close and verify stash still accepts up to full capacity cleanly.
                let closed = handle
                    .block_on(within(actor.set_gate(false)))
                    .expect("re-close after drop");
                assert_eq!(closed, Err("gate-refused"));
            },
        )
    });
    assert!(output.expect("completed push returns log len") >= 1);
    drop(retired_clean(app).await);
}

#[derive(Default)]
struct PipeRpcActor {
    admitted: u64,
}

#[bombay::actor]
impl PipeRpcActor {
    fn compute(
        &mut self,
        input: u64,
        reply: ReplyHandle<Result<u64, PipeRefusal>>,
    ) -> ActorAnswer<Self> {
        self.admitted += 1;
        Answer::pipe(
            non_zero_usize(2),
            async move {
                sleep(Duration::from_millis(3)).await;
                input * 10
            },
            |_actor: &mut Self, outcome| reply.stage(outcome),
        )
    }

    const fn admitted(&self) -> u64 {
        self.admitted
    }
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn cancellation_torture_answer_pipe_and_reply_handle_futures() {
    let mut app = within(App::begin().open())
        .await
        .expect("pipe rpc actor starts");
    let actor = within(app.actor(PipeRpcActor::default()))
        .await
        .expect("pipe rpc actor starts");
    let app = within(app.ready()).await.expect("pipe rpc actor starts");
    let handle = tokio::runtime::Handle::current();

    let output = tokio::task::block_in_place(|| {
        assert_cancellation_safe(
            64,
            || {
                let client = actor.clone();
                async move { client.compute(7).await }
            },
            |_step| {
                handle.block_on(sleep(Duration::from_millis(2)));
            },
            |_cancel_step| {
                // Allow any in-flight cancelled pipe to finish and prove neither of the 2 pipe slots leaked.
                handle.block_on(sleep(Duration::from_millis(8)));
                let (a, b) = handle.block_on(within(async {
                    tokio::join!(actor.compute(3), actor.compute(4))
                }));
                assert_eq!(a.expect("slot 1 call"), Ok(30));
                assert_eq!(b.expect("slot 2 call"), Ok(40));
                let count = handle
                    .block_on(within(actor.admitted()))
                    .expect("admitted count reads");
                assert!(count >= 2);
            },
        )
    });
    assert_eq!(output.expect("final piped RPC answers"), Ok(70));
    drop(retired_clean(app).await);
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn cancellation_torture_pubsub_recv_futures() {
    let mut app = within(App::begin().open())
        .await
        .expect("pubsub app starts");
    let hub = within(app.pubsub(PubSubHosting::<&'static str, u64>::default()))
        .await
        .expect("pubsub app starts");
    let app = within(app.ready()).await.expect("pubsub app starts");
    let sub = Arc::new(tokio::sync::Mutex::new(
        within(hub.subscribe("ticks", non_zero_usize(16)))
            .await
            .expect("subscribe succeeds"),
    ));
    let handle = tokio::runtime::Handle::current();
    let published = AtomicBool::new(false);

    let output = tokio::task::block_in_place(|| {
        assert_cancellation_safe(
            32,
            || {
                let sub = Arc::clone(&sub);
                async move {
                    let mut guard = sub.lock().await;
                    guard.recv().await
                }
            },
            |step| {
                if step == 2 && !published.swap(true, Ordering::AcqRel) {
                    let offered = handle
                        .block_on(within(hub.publish("ticks", 555)))
                        .expect("publish succeeds");
                    assert!(matches!(offered, Published::Offered { .. }));
                }
                handle.block_on(sleep(Duration::from_millis(2)));
            },
            |_cancel_step| {
                // Dropping recv() before completion must neither wedge the hub nor lose publications.
                let live_check = handle
                    .block_on(within(hub.publish("other", 1)))
                    .expect("hub remains live");
                assert_eq!(live_check, Published::NoSubscribers);
            },
        )
    });
    let publication = output.expect("publication must not be lost across recv cancellations");
    assert_eq!(publication.topic, "ticks");
    assert_eq!(publication.value, 555);
    assert_eq!(publication.ordinal.get(), 1);
    drop(sub);
    drop(retired_clean(app).await);
}

// =============================================================================
// LAYER C: Deterministic Failing `red_witness_trap_*` Tests (6 Runtime/Remote Traps)
// =============================================================================

#[cfg(feature = "remote")]
const WITNESS_PUB_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
#[cfg(feature = "remote")]
const WITNESS_SUB_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
#[cfg(feature = "remote")]
const WITNESS_SECRET: u64 = 0x0280;

#[cfg(feature = "remote")]
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct WitnessNote {
    body: String,
}

#[cfg(feature = "remote")]
#[derive(Clone, Debug, Default)]
struct WitnessTopicOwner;

#[cfg(feature = "remote")]
#[bombay::actor]
impl WitnessTopicOwner {
    const fn alive(&self) -> u64 {
        1
    }
}

#[cfg(feature = "remote")]
fn witness_deployment(name: &str) -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from(name)).expect("valid deployment")
}

#[cfg(feature = "remote")]
fn witness_topic(name: &str) -> TopicName {
    TopicName::try_from(name).expect("valid topic")
}

#[cfg(feature = "remote")]
fn witness_node(aid: &str) -> NodeAid {
    aid.parse().expect("valid AID")
}

/// Trap 07: `TopicPublisher::publish` allocates a sequence number via
/// `self.issue_sequence()` BEFORE enforcing `WireLimits`, `identity.protect()`,
/// and `check_live_authority()`. A pre-submission rejection therefore burns a
/// sequence slot and induces a false `TopicSequenceProvenance::Gap` on
/// `ReplayableHistory` subscribers.
#[cfg(feature = "remote")]
#[bombay::test(multi_thread, worker_threads = 2)]
async fn red_witness_trap_07_rejected_topic_publish_does_not_burn_sequence_number() {
    let [listen] = reserve_localhost_addresses::<1>();
    let tls_addr = format!("tls/{listen}");
    let tight_limits = MeshWireLimits {
        input_bytes: non_zero_usize(1_024),
        ..DEFAULT_MESH_WIRE_LIMITS
    };
    let authority = SimulatedTopicAuthority::new();
    let topic = witness_topic("witness/trap07");

    let pub_id = SimulatedMeshIdentity::new(
        witness_node(WITNESS_PUB_AID),
        witness_deployment("trap07"),
        configuration(&tls_addr, &EndpointRole::Receiver),
        WITNESS_SECRET,
    )
    .with_wire_limits(tight_limits)
    .with_topic_authority(authority.clone());

    let sub_id = SimulatedMeshIdentity::new(
        witness_node(WITNESS_SUB_AID),
        witness_deployment("trap07"),
        configuration(&tls_addr, &EndpointRole::Caller),
        WITNESS_SECRET,
    )
    .with_wire_limits(tight_limits)
    .with_topic_authority(authority);

    let mut pub_app = within(App::begin().test_identity(pub_id).open())
        .await
        .expect("publisher app starts");
    let pub_owner = within(pub_app.actor(WitnessTopicOwner))
        .await
        .expect("publisher app starts");
    let pub_topics = pub_app.topics();
    let pub_app = within(pub_app.ready()).await.expect("publisher app starts");
    let mut sub_app = within(App::begin().test_identity(sub_id).open())
        .await
        .expect("subscriber app starts");
    let sub_owner = within(sub_app.actor(WitnessTopicOwner))
        .await
        .expect("subscriber app starts");
    let sub_topics = sub_app.topics();
    let sub_app = within(sub_app.ready())
        .await
        .expect("subscriber app starts");

    let publisher = within(pub_topics.publisher::<WitnessTopicOwner, WitnessNote>(
        &pub_owner,
        topic.clone(),
        TopicPublisherConfig::replayable().with_subscriber_gate(
            TopicSubscriberGate::verified_with_replay(
                TopicReplayCapacity::new(16).expect("valid replay cap"),
            ),
        ),
    ))
    .await
    .expect("replayable publisher opens");

    let checkpoints = Arc::new(InMemoryTopicCheckpoints::standard());
    let mut subscriber = within(
        sub_topics.replayable_subscriber::<WitnessTopicOwner, WitnessNote, _>(
            &sub_owner,
            topic,
            TopicSubscriberConfig::standard(),
            checkpoints,
        ),
    )
    .await
    .expect("replayable subscriber opens");

    let matched = within(publisher.wait_for_subscribers(Duration::from_secs(5)))
        .await
        .expect("wait_for_subscribers");
    assert_eq!(matched, TopicSubscriberMatch::Matched);

    // Valid publish 1 -> sequence 0.
    let first = within(publisher.publish(&WitnessNote {
        body: "first".to_owned(),
    }))
    .await
    .expect("first publish succeeds");
    assert_eq!(first.sequence, 0);

    // Oversized publish rejected by WireLimits BEFORE transport handoff.
    let oversized = within(publisher.publish(&WitnessNote {
        body: "x".repeat(2_048),
    }))
    .await;
    assert!(
        matches!(oversized, Err(TopicPublishError::WireLimits(_))),
        "expected WireLimits refusal, got {oversized:?}"
    );

    // Valid publish 2 -> must receive contiguous sequence 1 and arrive with zero false gap.
    let second = within(publisher.publish(&WitnessNote {
        body: "second".to_owned(),
    }))
    .await
    .expect("second publish succeeds");

    let delivery_1 = match within(subscriber.recv()).await {
        TopicRecv::Delivered(d) => d,
        other => panic!("expected first delivery, got {other:?}"),
    };
    let delivery_2 = match within(subscriber.recv()).await {
        TopicRecv::Delivered(d) => d,
        other => panic!("expected second delivery, got {other:?}"),
    };

    drop(within(subscriber.close()).await);
    drop(within(publisher.close()).await);
    within(sub_app.shutdown())
        .await
        .expect("sub shutdown clean");
    within(pub_app.shutdown())
        .await
        .expect("pub shutdown clean");

    assert_eq!(
        *delivery_1.provenance(),
        TopicSequenceProvenance::Initial { sequence: 0 }
    );
    assert_eq!(
        (
            second.sequence,
            delivery_2.binding().sequence,
            delivery_2.provenance().clone()
        ),
        (1, 1, TopicSequenceProvenance::InOrder),
        "rejected publish burned sequence 1 and caused a false subscriber gap"
    );
}

#[derive(Clone, Default)]
struct PeriodicStashedSession {
    open: bool,
    frames: Vec<u64>,
    ticks: u64,
}

#[bombay::actor]
#[bombay(stash_unless = Self::is_open, stash_limit = 16)]
impl PeriodicStashedSession {
    const fn is_open(&self) -> bool {
        self.open
    }

    #[bombay(unstash_all)]
    fn open(&mut self) {
        self.open = true;
    }

    #[bombay(bypass_stash)]
    fn received_count(&self) -> usize {
        self.frames.len()
    }

    fn push(&mut self, frame: u64) -> u64 {
        self.frames.push(frame);
        frame
    }

    fn frames(&self) -> Vec<u64> {
        self.frames.clone()
    }
}

/// Trap 08: `PeriodicActor` (`TickingMethodActor`) constructs its behavior
/// directly around `self` instead of composing `StashingActor`, silently
/// bypassing `#[bombay(stash_unless = ...)]` so normal calls execute while the
/// actor is closed.
///
/// Note: `.workers(n)` and `.keyed_workers(n)` on a stashing actor must also
/// be rejected at compile time because cloned workers cannot share one stash.
#[bombay::test]
async fn red_witness_trap_08_stashing_actor_combinators_do_not_silently_bypass_stash() {
    let periodic = PeriodicStashedSession::default().every(
        Duration::from_secs(60),
        |session: &mut PeriodicStashedSession| {
            session.ticks += 1;
            Answer::deferred()
        },
    );
    let mut app = within(App::begin().open())
        .await
        .expect("periodic stashing actor starts");
    let session = within(app.actor(periodic))
        .await
        .expect("periodic stashing actor starts");
    let app = within(app.ready())
        .await
        .expect("periodic stashing actor starts");

    let mut push_call = Box::pin(session.push(42));
    let _first_poll = poll_once(&mut push_call).await;
    // Causal barrier: `received_count` is `bypass_stash` and runs after `push(42)` entered mailbox.
    let count_while_closed = within(session.received_count())
        .await
        .expect("bypass_stash executes while closed");
    let premature = timeout(Duration::from_millis(80), &mut push_call).await;
    if let Ok(early_result) = premature {
        drop(retired_clean(app).await);
        assert_eq!(
            count_while_closed, 0,
            ".every() silently bypassed #[bombay(stash_unless)] and ran push(42) while closed (early_result={early_result:?})"
        );
        panic!(
            ".every() silently bypassed #[bombay(stash_unless)] and resolved push(42) before open(): {early_result:?}"
        );
    }

    within(session.open())
        .await
        .expect("unstash_all opens actor");
    let pushed = within(push_call).await.expect("push completes after open");
    let frames = within(session.frames()).await.expect("frames read");
    drop(retired_clean(app).await);

    assert_eq!(count_while_closed, 0);
    assert_eq!(pushed, 42);
    assert_eq!(frames, vec![42]);
}

#[derive(Default)]
struct StashedThenActor {
    open: bool,
    phase: u64,
}

#[bombay::actor]
#[bombay(stash_unless = Self::is_open, stash_limit = 32)]
impl StashedThenActor {
    const fn is_open(&self) -> bool {
        self.open
    }

    #[bombay(unstash_all)]
    fn open(&mut self) {
        self.open = true;
    }

    #[bombay(bypass_stash)]
    const fn peek_phase(&self) -> u64 {
        self.phase
    }

    fn prepare(&mut self, gate: Arc<Notify>, reply: ReplyHandle<u64>) -> ActorAnswer<Self> {
        Answer::then(
            async move {
                gate.notified().await;
                1_u64
            },
            |actor: &mut Self, next_phase| {
                actor.phase = next_phase;
                reply.stage(actor.phase)
            },
        )
    }

    const fn read_phase(&mut self) -> u64 {
        self.phase
    }
}

#[derive(Clone, Default)]
struct StashedAsyncActor {
    open: bool,
}

#[bombay::actor]
#[bombay(stash_unless = Self::is_open, stash_limit = 32)]
impl StashedAsyncActor {
    const fn is_open(&self) -> bool {
        self.open
    }

    #[bombay(unstash_all)]
    fn open(&mut self) {
        self.open = true;
    }

    #[bombay(bypass_stash)]
    const fn is_ready(&self) -> bool {
        self.open
    }

    async fn async_step(&self, gate: Arc<Notify>, trace: Arc<Mutex<Vec<&'static str>>>) -> u64 {
        lock_clean(&trace).push("async-start");
        gate.notified().await;
        lock_clean(&trace).push("async-end");
        1
    }

    fn sync_after(&mut self, trace: Arc<Mutex<Vec<&'static str>>>) -> u64 {
        lock_clean(&trace).push("sync-after");
        2
    }
}

/// Trap 09: `UnlimitedStash::drain_into` replays all stashed calls synchronously
/// in the same turn, running Call 2 BEFORE Call 1's `Answer::then` continuation
/// or `async fn` future finishes (violating `D-TURN-1` non-reentrant turns).
#[bombay::test]
async fn red_witness_trap_09_unstash_replay_pauses_across_async_fn_and_answer_then_continuations() {
    // Part A: `Answer::then` continuation ordering across unstash replay.
    let mut app_then = within(App::begin().open())
        .await
        .expect("then stash app starts");
    let actor_then = within(app_then.actor(StashedThenActor::default()))
        .await
        .expect("then stash app starts");
    let app_then = within(app_then.ready())
        .await
        .expect("then stash app starts");
    let gate_then = Arc::new(Notify::new());

    let mut call_1 = Box::pin(actor_then.prepare(Arc::clone(&gate_then)));
    assert!(poll_once(&mut call_1).await.is_pending());
    let mut call_2 = Box::pin(actor_then.read_phase());
    assert!(poll_once(&mut call_2).await.is_pending());
    assert_eq!(
        within(actor_then.peek_phase())
            .await
            .expect("bypass barrier"),
        0
    );

    within(actor_then.open())
        .await
        .expect("unstash_all open runs");
    sleep(Duration::from_millis(30)).await;
    gate_then.notify_one();

    let phase_1 = within(call_1).await.expect("prepare answers");
    let phase_2 = within(call_2).await.expect("read_phase answers");
    drop(retired_clean(app_then).await);

    // Part B: `async fn(&self)` turn-holding ordering across unstash replay.
    let mut app_async = within(App::begin().open())
        .await
        .expect("async stash app starts");
    let actor_async = within(app_async.actor(StashedAsyncActor::default()))
        .await
        .expect("async stash app starts");
    let app_async = within(app_async.ready())
        .await
        .expect("async stash app starts");
    let gate_async = Arc::new(Notify::new());
    let trace = Arc::new(Mutex::new(Vec::new()));

    let mut async_call =
        Box::pin(actor_async.async_step(Arc::clone(&gate_async), Arc::clone(&trace)));
    assert!(poll_once(&mut async_call).await.is_pending());
    let mut sync_call = Box::pin(actor_async.sync_after(Arc::clone(&trace)));
    assert!(poll_once(&mut sync_call).await.is_pending());
    assert!(
        !within(actor_async.is_ready())
            .await
            .expect("bypass barrier")
    );

    within(actor_async.open())
        .await
        .expect("unstash_all open runs");
    sleep(Duration::from_millis(30)).await;
    gate_async.notify_one();

    let r1 = within(async_call).await.expect("async_step answers");
    let r2 = within(sync_call).await.expect("sync_after answers");
    drop(retired_clean(app_async).await);

    let observed_trace = lock_clean(&trace).clone();
    assert_eq!(
        (phase_1, phase_2, r1, r2, observed_trace),
        (1, 1, 1, 2, vec!["async-start", "async-end", "sync-after"]),
        "unstash replay violated D-TURN-1: synchronous replay overtook Answer::then and/or async fn"
    );
}

#[cfg(feature = "remote")]
#[derive(Clone, Default)]
struct PrioritizedTopicActor {
    received: Vec<String>,
}

#[cfg(feature = "remote")]
#[bombay::actor]
impl PrioritizedTopicActor {
    #[bombay(priority = "high")]
    const fn ping(&self) -> u64 {
        77
    }

    fn received(&self) -> Vec<String> {
        self.received.clone()
    }
}

#[cfg(feature = "remote")]
#[derive(Debug, thiserror::Error)]
#[error("blocked checkpoint store error")]
struct BlockedCheckpointFault;

#[cfg(feature = "remote")]
struct BlockingTopicCheckpoints {
    stored: InMemoryTopicCheckpoints,
    commit_started: Arc<Notify>,
    release_commit: Arc<Notify>,
}

#[cfg(feature = "remote")]
fn map_infallible_checkpoint<T>(
    result: Result<T, TopicCheckpointError>,
) -> Result<T, TopicCheckpointError<BlockedCheckpointFault>> {
    result.map_err(|err| match err {
        TopicCheckpointError::Conflict { expected, stored } => {
            TopicCheckpointError::Conflict { expected, stored }
        }
        TopicCheckpointError::Regression => TopicCheckpointError::Regression,
        TopicCheckpointError::RevisionExhausted => TopicCheckpointError::RevisionExhausted,
        TopicCheckpointError::CapacityExhausted => TopicCheckpointError::CapacityExhausted,
        TopicCheckpointError::Unavailable(never) | TopicCheckpointError::Uncertain(never) => {
            match never {}
        }
        TopicCheckpointError::TimedOut { within } => TopicCheckpointError::TimedOut { within },
    })
}

#[cfg(feature = "remote")]
impl TopicCheckpointPort for BlockingTopicCheckpoints {
    type Error = BlockedCheckpointFault;

    async fn load_topic<'a>(
        &'a self,
        scope: TopicCheckpointScope<'a>,
        limit: NonZeroUsize,
    ) -> Result<Vec<TopicCheckpoint>, TopicCheckpointError<BlockedCheckpointFault>> {
        map_infallible_checkpoint(self.stored.load_topic(scope, limit).await)
    }

    async fn load<'a>(
        &'a self,
        key: &'a TopicCheckpointKey,
    ) -> Result<Option<TopicCheckpoint>, TopicCheckpointError<BlockedCheckpointFault>> {
        map_infallible_checkpoint(self.stored.load(key).await)
    }

    async fn commit(
        &self,
        expected: TopicCheckpointExpectation,
        advance: TopicCheckpointAdvance,
    ) -> Result<TopicCheckpoint, TopicCheckpointError<BlockedCheckpointFault>> {
        self.commit_started.notify_one();
        let _released = timeout(Duration::from_secs(2), self.release_commit.notified()).await;
        map_infallible_checkpoint(self.stored.commit(expected, advance).await)
    }
}

/// Trap 10: `TopicMethodActor::commit_after` uses turn-holding `Answer::then`
/// instead of non-blocking `Answer::pipe`, stalling even `#[bombay(priority = "high")]`
/// RPCs behind slow durable checkpoint commits.
#[cfg(feature = "remote")]
#[bombay::test(multi_thread, worker_threads = 2)]
async fn red_witness_trap_10_topic_actor_checkpoint_commit_does_not_block_high_priority_rpc() {
    let [listen] = reserve_localhost_addresses::<1>();
    let tls_addr = format!("tls/{listen}");
    let authority = SimulatedTopicAuthority::new();
    let topic = witness_topic("witness/trap10");

    let pub_id = SimulatedMeshIdentity::new(
        witness_node(WITNESS_PUB_AID),
        witness_deployment("trap10"),
        configuration(&tls_addr, &EndpointRole::Receiver),
        WITNESS_SECRET,
    )
    .with_topic_authority(authority.clone());
    let sub_id = SimulatedMeshIdentity::new(
        witness_node(WITNESS_SUB_AID),
        witness_deployment("trap10"),
        configuration(&tls_addr, &EndpointRole::Caller),
        WITNESS_SECRET,
    )
    .with_topic_authority(authority);

    let mut pub_app = within(App::begin().test_identity(pub_id).open())
        .await
        .expect("publisher app starts");
    let pub_owner = within(pub_app.actor(WitnessTopicOwner))
        .await
        .expect("publisher app starts");
    let pub_topics = pub_app.topics();
    let pub_app = within(pub_app.ready()).await.expect("publisher app starts");
    let publisher = within(pub_topics.publisher::<WitnessTopicOwner, WitnessNote>(
        &pub_owner,
        topic.clone(),
        TopicPublisherConfig::replayable().with_subscriber_gate(
            TopicSubscriberGate::verified_with_replay(
                TopicReplayCapacity::new(16).expect("valid replay cap"),
            ),
        ),
    ))
    .await
    .expect("publisher opens");

    let commit_started = Arc::new(Notify::new());
    let release_commit = Arc::new(Notify::new());
    let checkpoints = Arc::new(BlockingTopicCheckpoints {
        stored: InMemoryTopicCheckpoints::standard(),
        commit_started: Arc::clone(&commit_started),
        release_commit: Arc::clone(&release_commit),
    });

    let mut sub_app = within(App::begin().test_identity(sub_id).open())
        .await
        .expect("topic actor app starts");
    let consumer = within(
        sub_app.actor(PrioritizedTopicActor::default().on_replayable_topic(
            topic,
            TopicSubscriberConfig::standard(),
            checkpoints,
            |actor: &mut PrioritizedTopicActor, delivery: TopicDelivery<WitnessNote>| {
                actor.received.push(delivery.into_payload().body);
            },
        )),
    )
    .await
    .expect("topic actor app starts");
    let sub_app = within(sub_app.ready())
        .await
        .expect("topic actor app starts");

    let matched = within(publisher.wait_for_subscribers(Duration::from_secs(5)))
        .await
        .expect("wait_for_subscribers");
    assert_eq!(matched, TopicSubscriberMatch::Matched);

    let _receipt = within(publisher.publish(&WitnessNote {
        body: "checkpoint-me".to_owned(),
    }))
    .await
    .expect("publish succeeds");

    within(commit_started.notified()).await;

    let ping_while_committing = timeout(Duration::from_millis(120), consumer.ping()).await;

    release_commit.notify_one();
    let delivered = within(consumer.received())
        .await
        .expect("received after commit");
    drop(within(publisher.close()).await);
    within(sub_app.shutdown()).await.expect("sub shutdown");
    within(pub_app.shutdown()).await.expect("pub shutdown");

    assert_eq!(delivered, vec!["checkpoint-me".to_owned()]);
    assert_eq!(
        ping_while_committing
            .expect("high-priority ping must not time out behind TopicCheckpointPort::commit")
            .expect("ping call succeeds"),
        77
    );
}

// =============================================================================
// Traps 12 & 13 Support (`durable` + `remote`)
// =============================================================================

#[cfg(all(feature = "durable", feature = "remote"))]
struct TrapTable;

#[cfg(all(feature = "durable", feature = "remote"))]
impl StateTableSchema for TrapTable {
    const NAME: &'static str = "trap-admission";
}

#[cfg(all(feature = "durable", feature = "remote"))]
#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum ProducerOrderEvent {
    Paid { cents: u64 },
}

#[cfg(all(feature = "durable", feature = "remote"))]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct ProducerOrderState {
    total: u64,
}

#[cfg(all(feature = "durable", feature = "remote"))]
impl AggregateState for ProducerOrderState {
    type Event = ProducerOrderEvent;

    fn initial() -> Self {
        Self::default()
    }

    fn apply(self, ProducerOrderEvent::Paid { cents }: &ProducerOrderEvent) -> Self {
        Self {
            total: self.total + cents,
        }
    }
}

#[cfg(all(feature = "durable", feature = "remote"))]
#[mnesis::aggregate(state = ProducerOrderState, error = Infallible, id = String)]
struct ProducerOrder;

#[cfg(all(feature = "durable", feature = "remote"))]
struct PayOrder(u64);

#[cfg(all(feature = "durable", feature = "remote"))]
impl Handle<PayOrder> for ProducerOrder {
    fn handle(
        _state: &ProducerOrderState,
        PayOrder(cents): PayOrder,
    ) -> Result<Option<Events<ProducerOrderEvent>>, Infallible> {
        Ok(Some(Events::new(ProducerOrderEvent::Paid { cents })))
    }
}

#[cfg(all(feature = "durable", feature = "remote"))]
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct OutboundPayment {
    cents: u64,
}

#[cfg(all(feature = "durable", feature = "remote"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ObservedProofKind {
    NodeAdvertisement,
    TopicPublication,
}

#[cfg(all(feature = "durable", feature = "remote"))]
struct ObservedMeshIdentity {
    inner: SimulatedMeshIdentity,
    proof_log: Arc<Mutex<Vec<ObservedProofKind>>>,
    pause_topic_publish: Option<(Arc<Notify>, Arc<Notify>)>,
}

#[cfg(all(feature = "durable", feature = "remote"))]
impl MeshIdentity for ObservedMeshIdentity {
    type Error = SimulatedProofError;

    fn node_aid(&self) -> &NodeAid {
        self.inner.node_aid()
    }

    fn deployment(&self) -> &DeploymentId {
        self.inner.deployment()
    }

    fn tenant(&self) -> &TenantId {
        self.inner.tenant()
    }

    fn network(&self) -> &Network {
        self.inner.network()
    }

    fn assurance(&self) -> IdentityAssurance {
        self.inner.assurance()
    }

    fn wire_limits(&self) -> MeshWireLimits {
        self.inner.wire_limits()
    }

    fn discovery_epoch(&self) -> DiscoveryEpoch {
        self.inner.discovery_epoch()
    }

    async fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> Result<Box<[u8]>, SimulatedProofError> {
        match input.subject {
            ProofSubject::NodeAdvertisement(_) => {
                lock_clean(&self.proof_log).push(ObservedProofKind::NodeAdvertisement);
            }
            ProofSubject::TopicPublication(_) => {
                lock_clean(&self.proof_log).push(ObservedProofKind::TopicPublication);
                if let Some((entered, release)) = &self.pause_topic_publish {
                    entered.notify_one();
                    let _waited = timeout(Duration::from_secs(2), release.notified()).await;
                }
            }
            _ => {}
        }
        self.inner.protect(input).await
    }

    async fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        self.inner.verify(input).await
    }

    fn authorize_topic(&self, request: &TopicAuthorityRequest) -> Result<(), AuthorizationRefusal> {
        self.inner.authorize_topic(request)
    }

    fn authorize_topic_subscribe(
        &self,
        subscriber: &CallerSession,
        topic: &TopicName,
    ) -> Result<(), AuthorizationDenial> {
        self.inner.authorize_topic_subscribe(subscriber, topic)
    }

    fn authorize_inbound_publication(
        &self,
        claims: &EvidenceClaims,
        binding: &TopicPublicationBinding,
    ) -> Result<(), AuthorizationDenial> {
        self.inner.authorize_inbound_publication(claims, binding)
    }
}

#[cfg(all(feature = "durable", feature = "remote"))]
fn single_put_batch(key_bytes: &[u8], val: &'static [u8]) -> bombay::durable::TableBatch {
    let key = TableKey::try_from(key_bytes).expect("valid table key");
    let mut builder = TableBatchBuilder::new();
    builder.put(key, Bytes::from_static(val), None);
    builder.build().expect("valid table batch")
}

/// Trap 12:
/// (12a) `StateTableCustodian` closes its `mpsc` receiver on shutdown without
/// closing `TableRoute::slots`, so new `StateTable::commit` calls arriving when
/// all in-flight slots are draining block on the semaphore instead of failing
/// fast with `StateTableError::Stopped`.
/// (12b) `lifecycle::shutdown_parts` runs `Identity::close(mesh)` BEFORE
/// `custody.retire()`, tearing down the mesh session under active `TopicProducer`
/// followers and failing them with `TopicPublishError::MeshClosed` instead of
/// retiring followers cleanly before closing the mesh.
#[cfg(all(feature = "durable", feature = "remote"))]
#[bombay::test(multi_thread, worker_threads = 2)]
async fn red_witness_trap_12_shutdown_closes_state_table_admission_and_retires_topic_producer_before_mesh()
 {
    // --- Part 12a: StateTable admission closes fast on shutdown ---
    let (scripted, script) = ScriptedStore::over(Store::new(InMemoryStore::new()));
    let cap_two = MailboxCapacity::new(2).expect("two slots");
    let mut table_app = within(App::begin().store(scripted).open())
        .await
        .expect("state table app starts");
    let table =
        within(table_app.state_table(StateTableHosting::<TrapTable>::new().max_in_flight(cap_two)))
            .await
            .expect("state table app starts");
    let table_app = within(table_app.ready())
        .await
        .expect("state table app starts");

    script.hold_writes();
    let inflight_1 = tokio::spawn({
        let t = table.clone();
        async move { t.commit(single_put_batch(b"k1", b"v1")).await }
    });
    let inflight_2 = tokio::spawn({
        let t = table.clone();
        async move { t.commit(single_put_batch(b"k2", b"v2")).await }
    });
    within(async {
        while script.table_writes() < 2 {
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await;

    let mut table_shutdown = Box::pin(table_app.shutdown());
    assert!(poll_once(&mut table_shutdown).await.is_pending());
    sleep(Duration::from_millis(60)).await;

    // While the 2 draining writes hold both slots, a 3rd commit must fail fast with Stopped.
    let late_commit = timeout(
        Duration::from_millis(120),
        table.commit(single_put_batch(b"k3", b"v3")),
    )
    .await;

    script.release_writes();
    let c1 = within(inflight_1).await.expect("c1 join");
    let c2 = within(inflight_2).await.expect("c2 join");
    within(table_shutdown)
        .await
        .expect("table app shuts down cleanly");
    let _committed_1 = c1.expect("in-flight commit 1 drains cleanly");
    let _committed_2 = c2.expect("in-flight commit 2 drains cleanly");

    // --- Part 12b: TopicProducer follower retires cleanly BEFORE mesh closes ---
    let [listen] = reserve_localhost_addresses::<1>();
    let tls_addr = format!("tls/{listen}");
    let publish_entered = Arc::new(Notify::new());
    let publish_release = Arc::new(Notify::new());
    let proof_log = Arc::new(Mutex::new(Vec::new()));
    let observed_id = ObservedMeshIdentity {
        inner: SimulatedMeshIdentity::new(
            witness_node(WITNESS_PUB_AID),
            witness_deployment("trap12b"),
            configuration(&tls_addr, &EndpointRole::Receiver),
            WITNESS_SECRET,
        ),
        proof_log,
        pause_topic_publish: Some((Arc::clone(&publish_entered), Arc::clone(&publish_release))),
    };

    let orders_family = ProtocolName::try_from(Box::<str>::from("orders")).expect("valid name");
    let producer_name = ProtocolName::try_from(Box::<str>::from("payments")).expect("valid name");
    let topic = witness_topic("witness/trap12b");

    let mut producer_app = within(
        App::begin()
            .store(InMemoryStore::new())
            .test_identity(observed_id)
            .open(),
    )
    .await
    .expect("topic producer app starts");
    let producer_orders = within(producer_app.entity(ProducerOrder.family(orders_family)))
        .await
        .expect("topic producer app starts");
    let sink_ref = within(
        producer_app.topic_producer(
            TopicProducerHosting::new(producer_name, ProjectionOwner::SingleProcess, topic)
                .publisher(TopicPublisherConfig::ephemeral()),
            &producer_orders,
            |event: &ProjectedEvent<ProducerOrderEvent>| {
                let ProducerOrderEvent::Paid { cents } = &event.event;
                Some(OutboundPayment { cents: *cents })
            },
        ),
    )
    .await
    .expect("topic producer app starts");
    let producer_app = within(producer_app.ready())
        .await
        .expect("topic producer app starts");

    let committed = within(producer_orders.get("ord-1").handle(PayOrder(55)))
        .await
        .expect("order payment commits");
    assert_eq!(
        committed,
        Decision::Changed(ProducerOrderState { total: 55 })
    );

    within(publish_entered.notified()).await;

    let mut producer_shutdown = Box::pin(producer_app.shutdown_with_report());
    let _polled = poll_once(&mut producer_shutdown).await;
    sleep(Duration::from_millis(80)).await;
    publish_release.notify_one();

    let report = within(producer_shutdown)
        .await
        .expect("producer shutdown with report");
    let follower_ends: Vec<Option<FollowerEndKind>> = report
        .followers()
        .iter()
        .map(bombay::RetiredFollower::end)
        .collect();
    let final_sink_status = sink_ref.status();

    let table_closed_fast = matches!(late_commit, Ok(Err(StateTableError::Stopped)));
    let producer_retired_clean = final_sink_status == ProjectionStatus::Live
        && follower_ends == vec![Some(FollowerEndKind::StopRequested)];
    assert!(
        table_closed_fast && producer_retired_clean,
        "Trap 12 failed — 12a late_commit={late_commit:?} (expected Ok(Err(StateTableError::Stopped))); \
         12b sink_status={final_sink_status:?} failure={:?} follower_ends={follower_ends:?} \
         (expected Live + [Some(StopRequested)])",
        sink_ref.failure()
    );
}

/// Trap 13: `HostedProjectionSink::start` runs `TopicProducer` backlog catch-up
/// during `StartEntry::start` BEFORE `Identity::expose` activates
/// `DeferredTopicGate` and publishes discovery. Pre-start backlog events are
/// published and checkpointed before exposure — breaking `App::start()` exposure
/// ordering and permanently dropping backlog events across unexposed starts.
#[cfg(all(feature = "durable", feature = "remote"))]
#[bombay::test(multi_thread, worker_threads = 2)]
async fn red_witness_trap_13_topic_producer_publishes_pre_start_backlog_after_mesh_exposure() {
    let orders_family = ProtocolName::try_from(Box::<str>::from("orders")).expect("valid name");
    let producer_name = ProtocolName::try_from(Box::<str>::from("payments")).expect("valid name");
    let topic = witness_topic("witness/trap13");

    // Seed a pre-start backlog event into `InMemoryStore` before the meshed App starts.
    let shared_store = Store::new(InMemoryStore::new());
    let mut seeder = within(App::begin().store(shared_store.clone()).open())
        .await
        .expect("seeder app starts");
    let producer_orders = within(seeder.entity(ProducerOrder.family(orders_family.clone())))
        .await
        .expect("seeder app starts");
    let seeder = within(seeder.ready()).await.expect("seeder app starts");
    let seeded = within(producer_orders.get("ord-backlog").handle(PayOrder(42)))
        .await
        .expect("backlog event commits");
    assert_eq!(seeded, Decision::Changed(ProducerOrderState { total: 42 }));
    within(seeder.shutdown()).await.expect("seeder shuts down");

    // --- Part A: `App::start()` must activate DeferredTopicGate & discovery BEFORE publishing backlog ---
    let [listen] = reserve_localhost_addresses::<1>();
    let tls_addr = format!("tls/{listen}");
    let authority = SimulatedTopicAuthority::new();
    let proof_log = Arc::new(Mutex::new(Vec::new()));
    let pub_id = ObservedMeshIdentity {
        inner: SimulatedMeshIdentity::new(
            witness_node(WITNESS_PUB_AID),
            witness_deployment("trap13"),
            configuration(&tls_addr, &EndpointRole::Receiver),
            WITNESS_SECRET,
        )
        .with_topic_authority(authority.clone()),
        proof_log: Arc::clone(&proof_log),
        pause_topic_publish: None,
    };

    let mut pub_app = within(
        App::begin()
            .store(shared_store)
            .test_identity(pub_id)
            .open(),
    )
    .await
    .expect("meshed producer app starts");
    let pub_orders = within(pub_app.entity(ProducerOrder.family(orders_family.clone())))
        .await
        .expect("meshed producer app starts");
    within(
        pub_app.topic_producer(
            TopicProducerHosting::new(
                producer_name.clone(),
                ProjectionOwner::SingleProcess,
                topic.clone(),
            )
            .publisher(TopicPublisherConfig::replayable().with_subscriber_gate(
                TopicSubscriberGate::verified_with_replay(
                    TopicReplayCapacity::new(16).expect("valid replay cap"),
                ),
            )),
            &pub_orders,
            |event: &ProjectedEvent<ProducerOrderEvent>| {
                let ProducerOrderEvent::Paid { cents } = &event.event;
                Some(OutboundPayment { cents: *cents })
            },
        ),
    )
    .await
    .expect("meshed producer app starts");
    let pub_app = within(pub_app.ready())
        .await
        .expect("meshed producer app starts");

    let sub_id = SimulatedMeshIdentity::new(
        witness_node(WITNESS_SUB_AID),
        witness_deployment("trap13"),
        configuration(&tls_addr, &EndpointRole::Caller),
        WITNESS_SECRET,
    )
    .with_topic_authority(authority);
    let mut sub_app = within(App::begin().test_identity(sub_id).open())
        .await
        .expect("subscriber app starts");
    within(sub_app.actor(WitnessTopicOwner))
        .await
        .expect("subscriber app starts");
    let sub_control = sub_app.mesh_control();
    let sub_app = within(sub_app.ready())
        .await
        .expect("subscriber app starts");

    let admission = within(sub_control.request_topic_subscription_admission(
        &witness_node(WITNESS_PUB_AID),
        &topic,
        None,
        Duration::from_secs(5),
    ))
    .await
    .expect("replay admission query succeeds");
    let replayed: Vec<OutboundPayment> = admission
        .replayed
        .iter()
        .map(|frame| {
            frame
                .decode::<TopicEvent<OutboundPayment>>()
                .expect("replayed TopicEvent decodes")
                .payload
        })
        .collect();
    let recorded_proofs = lock_clean(&proof_log).clone();

    within(sub_app.shutdown()).await.expect("sub shutdown");
    within(pub_app.shutdown()).await.expect("pub shutdown");

    assert_eq!(
        replayed,
        vec![OutboundPayment { cents: 42 }],
        "pre-start backlog event must be replayable after App::start()"
    );
    let first_adv = recorded_proofs
        .iter()
        .position(|kind| *kind == ObservedProofKind::NodeAdvertisement);
    let first_pub = recorded_proofs
        .iter()
        .position(|kind| *kind == ObservedProofKind::TopicPublication);
    assert!(
        matches!((first_adv, first_pub), (Some(adv), Some(pub_idx)) if adv < pub_idx),
        "TopicProducer published pre-start backlog during StartEntry::start BEFORE Identity::expose activated DeferredTopicGate and discovery: {recorded_proofs:?}"
    );
}

// =============================================================================
// LOOP 2 RE-ATTACK 3: TRAP-8 + TRAP-9 Stash Mixed pipe + then + Re-Close + .every()
// =============================================================================

#[derive(Clone)]
struct MixedReplayPeriodicActor {
    open: bool,
    phase: u64,
    ticks: Arc<AtomicUsize>,
    trace: Arc<Mutex<Vec<&'static str>>>,
}

#[bombay::actor]
#[bombay(stash_unless = Self::is_open, stash_limit = 16)]
impl MixedReplayPeriodicActor {
    const fn is_open(&self) -> bool {
        self.open
    }

    #[bombay(unstash_all)]
    fn open(&mut self) {
        self.open = true;
        lock_clean(&self.trace).push("open");
    }

    #[bombay(bypass_stash)]
    fn snapshot(&self) -> (bool, u64, usize) {
        (self.open, self.phase, self.ticks.load(Ordering::Acquire))
    }

    fn piped_work(
        &mut self,
        pipe_started: Arc<Notify>,
        pipe_release: Arc<Notify>,
        reply: ReplyHandle<Result<u64, PipeRefusal>>,
    ) -> ActorAnswer<Self> {
        lock_clean(&self.trace).push("pipe-admitted");
        Answer::pipe(
            non_zero_usize(2),
            async move {
                pipe_started.notify_one();
                pipe_release.notified().await;
                10_u64
            },
            |actor: &mut Self, outcome| {
                lock_clean(&actor.trace).push("pipe-folded");
                reply.stage(outcome)
            },
        )
    }

    fn then_work(
        &mut self,
        then_started: Arc<Notify>,
        then_release: Arc<Notify>,
        reply: ReplyHandle<u64>,
    ) -> ActorAnswer<Self> {
        lock_clean(&self.trace).push("then-admitted");
        Answer::then(
            async move {
                then_started.notify_one();
                then_release.notified().await;
                20_u64
            },
            |actor: &mut Self, value| {
                actor.phase = value;
                lock_clean(&actor.trace).push("then-folded");
                reply.stage(value)
            },
        )
    }

    fn close(&mut self) -> u64 {
        self.open = false;
        lock_clean(&self.trace).push("close");
        self.phase
    }

    fn read_after_close(&mut self) -> u64 {
        lock_clean(&self.trace).push("read-after-close");
        self.phase + 1
    }
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn loop2_reattack_trap_08_09_stash_mixed_pipe_then_reclose_and_periodic() {
    let ticks = Arc::new(AtomicUsize::new(0));
    let trace = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let periodic = MixedReplayPeriodicActor {
        open: false,
        phase: 0,
        ticks: Arc::clone(&ticks),
        trace: Arc::clone(&trace),
    }
    .every(
        Duration::from_millis(15),
        |actor: &mut MixedReplayPeriodicActor| {
            actor.ticks.fetch_add(1, Ordering::AcqRel);
            Answer::deferred()
        },
    );

    let mut app = within(App::begin().open())
        .await
        .expect("mixed periodic stashing actor starts");
    let actor = within(app.actor(periodic))
        .await
        .expect("mixed periodic stashing actor starts");
    let app = within(app.ready())
        .await
        .expect("mixed periodic stashing actor starts");

    // Confirm `.every()` ticks run while the actor is closed without releasing stashed calls.
    within(async {
        while ticks.load(Ordering::Acquire) < 1 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await;

    let pipe_started = Arc::new(Notify::new());
    let pipe_release = Arc::new(Notify::new());
    let then_started = Arc::new(Notify::new());
    let then_release = Arc::new(Notify::new());

    // Queue all 4 calls in strict FIFO order while closed, using bypass_stash barriers.
    let mut call_1 =
        Box::pin(actor.piped_work(Arc::clone(&pipe_started), Arc::clone(&pipe_release)));
    assert!(poll_once(&mut call_1).await.is_pending());
    assert!(!within(actor.snapshot()).await.expect("barrier 1").0);

    let mut call_2 =
        Box::pin(actor.then_work(Arc::clone(&then_started), Arc::clone(&then_release)));
    assert!(poll_once(&mut call_2).await.is_pending());
    assert!(!within(actor.snapshot()).await.expect("barrier 2").0);

    let mut call_3 = Box::pin(actor.close());
    assert!(poll_once(&mut call_3).await.is_pending());
    assert!(!within(actor.snapshot()).await.expect("barrier 3").0);

    let mut call_4 = Box::pin(actor.read_after_close());
    assert!(poll_once(&mut call_4).await.is_pending());
    let (closed_before_open, phase_before_open, ticks_before_open) =
        within(actor.snapshot()).await.expect("barrier 4");
    assert!(!closed_before_open);
    assert_eq!(phase_before_open, 0);
    assert!(ticks_before_open >= 1);

    // First open(): Call 1 (pipe) fires without stalling Call 2 (then), while Call 3 waits on Call 2.
    within(actor.open())
        .await
        .expect("first unstash_all open succeeds");
    within(pipe_started.notified()).await;
    within(then_started.notified()).await;

    // While Call 2's Answer::then is pending (and Call 1's pipe is still in flight), Call 3 MUST wait.
    sleep(Duration::from_millis(30)).await;
    assert!(poll_once(&mut call_3).await.is_pending());
    assert!(poll_once(&mut call_4).await.is_pending());
    {
        let mid_trace = lock_clean(&trace).clone();
        assert!(
            !mid_trace.contains(&"close") && !mid_trace.contains(&"read-after-close"),
            "Call 3 or Call 4 overtook pending Answer::then: {mid_trace:?}"
        );
    }

    // Release Call 2's Answer::then: Call 2 folds phase=20, then Call 3 closes gate, leaving Call 4 stashed!
    then_release.notify_one();
    assert_eq!(within(call_2).await.expect("Call 2 answers"), 20);
    assert_eq!(
        within(call_3)
            .await
            .expect("Call 3 runs after Call 2 folds"),
        20
    );

    // Verify gate is re-closed, more `.every()` ticks fire, AND Call 1's pipe folds WITHOUT leaking Call 4!
    let (open_after_reclose, phase_after_reclose, ticks_at_reclose) = within(actor.snapshot())
        .await
        .expect("post-reclose snapshot");
    assert!(!open_after_reclose);
    assert_eq!(phase_after_reclose, 20);

    pipe_release.notify_one();
    assert_eq!(within(call_1).await.expect("Call 1 pipe answers"), Ok(10));

    within(async {
        while ticks.load(Ordering::Acquire) <= ticks_at_reclose {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(
        timeout(Duration::from_millis(60), &mut call_4)
            .await
            .is_err(),
        "Call 4 executed prematurely while gate was re-closed"
    );

    // Second open(): releases Call 4 from the stash.
    within(actor.open())
        .await
        .expect("second unstash_all open succeeds");
    assert_eq!(
        within(call_4)
            .await
            .expect("Call 4 delivers after second open"),
        21
    );

    drop(retired_clean(app).await);

    let recorded = lock_clean(&trace).clone();
    let idx = |label: &'static str| {
        recorded
            .iter()
            .position(|entry| *entry == label)
            .unwrap_or_else(|| panic!("missing trace event `{label}` in {recorded:?}"))
    };
    assert!(idx("pipe-admitted") < idx("then-admitted"), "{recorded:?}");
    assert!(idx("then-admitted") < idx("then-folded"), "{recorded:?}");
    assert!(idx("then-folded") < idx("close"), "{recorded:?}");
    assert!(idx("close") < idx("read-after-close"), "{recorded:?}");
    let second_open = recorded
        .iter()
        .rposition(|entry| *entry == "open")
        .expect("second open recorded");
    assert!(second_open < idx("read-after-close"), "{recorded:?}");
    assert!(recorded.contains(&"pipe-folded"), "{recorded:?}");
    assert!(ticks.load(Ordering::Acquire) >= 2);
}

// =============================================================================
// LOOP 2 RE-ATTACK 4: TRAP-7 Concurrent 8-Task Valid + Rejected Topic Burst
// =============================================================================

#[cfg(feature = "remote")]
#[bombay::test(multi_thread, worker_threads = 4)]
async fn loop2_reattack_trap_07_concurrent_mixed_valid_and_rejected_topic_publish_burst() {
    const TASKS: usize = 8;
    const VALID_PER_TASK: usize = 4;
    const TOTAL_VALID: usize = TASKS * VALID_PER_TASK;

    let [listen] = reserve_localhost_addresses::<1>();
    let tls_addr = format!("tls/{listen}");
    let tight_limits = MeshWireLimits {
        input_bytes: non_zero_usize(1_024),
        ..DEFAULT_MESH_WIRE_LIMITS
    };
    let authority = SimulatedTopicAuthority::new();
    let topic = witness_topic("witness/loop2-trap07");

    let pub_id = SimulatedMeshIdentity::new(
        witness_node(WITNESS_PUB_AID),
        witness_deployment("loop2-trap07"),
        configuration(&tls_addr, &EndpointRole::Receiver),
        WITNESS_SECRET,
    )
    .with_wire_limits(tight_limits)
    .with_topic_authority(authority.clone());

    let sub_id = SimulatedMeshIdentity::new(
        witness_node(WITNESS_SUB_AID),
        witness_deployment("loop2-trap07"),
        configuration(&tls_addr, &EndpointRole::Caller),
        WITNESS_SECRET,
    )
    .with_wire_limits(tight_limits)
    .with_topic_authority(authority);

    let mut pub_app = within(App::begin().test_identity(pub_id).open())
        .await
        .expect("publisher app starts");
    let pub_owner = within(pub_app.actor(WitnessTopicOwner))
        .await
        .expect("publisher app starts");
    let pub_topics = pub_app.topics();
    let pub_app = within(pub_app.ready()).await.expect("publisher app starts");
    let mut sub_app = within(App::begin().test_identity(sub_id).open())
        .await
        .expect("subscriber app starts");
    let sub_owner = within(sub_app.actor(WitnessTopicOwner))
        .await
        .expect("subscriber app starts");
    let sub_topics = sub_app.topics();
    let sub_app = within(sub_app.ready())
        .await
        .expect("subscriber app starts");

    let publisher = Arc::new(
        within(pub_topics.publisher::<WitnessTopicOwner, WitnessNote>(
            &pub_owner,
            topic.clone(),
            TopicPublisherConfig::replayable().with_subscriber_gate(
                TopicSubscriberGate::verified_with_replay(
                    TopicReplayCapacity::new(128).expect("valid replay cap"),
                ),
            ),
        ))
        .await
        .expect("replayable publisher opens"),
    );

    let checkpoints = Arc::new(InMemoryTopicCheckpoints::standard());
    let mut subscriber = within(
        sub_topics.replayable_subscriber::<WitnessTopicOwner, WitnessNote, _>(
            &sub_owner,
            topic,
            TopicSubscriberConfig::standard(),
            checkpoints,
        ),
    )
    .await
    .expect("replayable subscriber opens");

    let matched = within(publisher.wait_for_subscribers(Duration::from_secs(5)))
        .await
        .expect("wait_for_subscribers");
    assert_eq!(matched, TopicSubscriberMatch::Matched);

    // Seed sequence 0 so the concurrent 8-task burst occupies sequences 1..=N_valid.
    let initial = within(publisher.publish(&WitnessNote {
        body: String::from("seed-0"),
    }))
    .await
    .expect("initial publish succeeds");
    assert_eq!(initial.sequence, 0);
    let seed_delivery = match within(subscriber.recv()).await {
        TopicRecv::Delivered(delivery) => delivery,
        other => panic!("expected seed delivery, got {other:?}"),
    };
    assert_eq!(
        *seed_delivery.provenance(),
        TopicSequenceProvenance::Initial { sequence: 0 }
    );
    assert_eq!(seed_delivery.payload().body, "seed-0");

    let start_gate = Arc::new(Barrier::new(TASKS));
    let mut handles = Vec::with_capacity(TASKS);
    for task_idx in 0..TASKS {
        let publisher = Arc::clone(&publisher);
        let gate = Arc::clone(&start_gate);
        handles.push(tokio::spawn(async move {
            gate.wait().await;
            let mut issued = Vec::with_capacity(VALID_PER_TASK);
            let mut rejected_count = 0_usize;
            for step in 0..VALID_PER_TASK {
                // Alternate oversized (rejected) and valid payloads on every task.
                let rejected = publisher
                    .publish(&WitnessNote {
                        body: "z".repeat(2_048),
                    })
                    .await;
                assert!(
                    matches!(rejected, Err(TopicPublishError::WireLimits(_))),
                    "oversized publish must fail with WireLimits, got {rejected:?}"
                );
                rejected_count += 1;

                let label = format!("t{task_idx}-m{step}");
                let receipt = publisher
                    .publish(&WitnessNote {
                        body: label.clone(),
                    })
                    .await
                    .expect("valid concurrent publish must succeed");
                issued.push((receipt.sequence, label));
            }
            (issued, rejected_count)
        }));
    }

    let mut received_sequences = Vec::with_capacity(TOTAL_VALID);
    let mut received_provenances = Vec::with_capacity(TOTAL_VALID);
    let mut received_bodies = BTreeSet::new();
    for _ in 0..TOTAL_VALID {
        let delivery = match within(subscriber.recv()).await {
            TopicRecv::Delivered(delivery) => delivery,
            other => panic!("expected Delivered during concurrent burst, got {other:?}"),
        };
        received_sequences.push(delivery.binding().sequence);
        received_provenances.push(delivery.provenance().clone());
        assert!(
            received_bodies.insert(delivery.into_payload().body),
            "duplicate payload delivered"
        );
    }

    let mut receipt_sequences = BTreeSet::new();
    let mut expected_bodies = BTreeSet::new();
    let mut total_rejected = 0_usize;
    for handle in handles {
        let (issued, rejected_count) = within(handle).await.expect("publisher task joins");
        total_rejected += rejected_count;
        for (seq, body) in issued {
            assert!(
                receipt_sequences.insert(seq),
                "duplicate receipt sequence {seq}"
            );
            assert!(expected_bodies.insert(body));
        }
    }

    let publisher = Arc::try_unwrap(publisher).expect("single owner of publisher after tasks join");
    drop(within(subscriber.close()).await);
    drop(within(publisher.close()).await);
    within(sub_app.shutdown())
        .await
        .expect("sub shutdown clean");
    within(pub_app.shutdown())
        .await
        .expect("pub shutdown clean");

    let expected_seq_vec: Vec<u64> = (1..=(TOTAL_VALID as u64)).collect();
    let expected_seq_set: BTreeSet<u64> = expected_seq_vec.iter().copied().collect();
    assert_eq!(total_rejected, TOTAL_VALID);
    assert_eq!(receipt_sequences, expected_seq_set);
    assert_eq!(received_bodies, expected_bodies);

    let gaps_or_reorders: Vec<(u64, TopicSequenceProvenance)> = received_sequences
        .iter()
        .copied()
        .zip(received_provenances.iter().cloned())
        .filter(|(_, prov)| *prov != TopicSequenceProvenance::InOrder)
        .collect();
    assert_eq!(
        (received_sequences, gaps_or_reorders),
        (expected_seq_vec, Vec::new()),
        "concurrent valid+rejected TopicPublisher burst produced non-contiguous sequences or Gap/OutOfOrder deliveries"
    );
}
