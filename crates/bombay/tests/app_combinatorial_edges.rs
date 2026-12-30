//! Exhaustive local `bombay::App` registration combinations, backpressure,
//! reentrancy, cancellation, worker/supervisor fault isolation, durable
//! contention, and partial-startup rollback edge cases.

mod application_support;
#[cfg(feature = "durable")]
#[macro_use]
#[path = "durable_whitebox/delegated_backend.rs"]
mod delegated_backend;
#[cfg(feature = "durable")]
#[path = "application_support/supervised_worker.rs"]
mod supervised_worker;
#[cfg(feature = "durable")]
#[path = "application_support/templates.rs"]
mod templates;

use core::any::type_name;
use core::future::{Future, poll_fn};
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use core::task::Poll;
use core::time::Duration;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, PoisonError};

use application_support::{retired, retired_clean, within};
use bombay::behavior::{
    Actions, BehaviorActed, EstablishedDelivery, EstablishedRecipient, MessageProtocol, Never,
};
use bombay::pool::queue::AdmissionRejection;
use bombay::prelude::*;
use bombay::{
    ActorFailureAssessment, LaunchPhase, LocalClient, MailboxCapacity, RetirementAssessment,
};
use tokio::sync::Barrier;
use tokio::sync::mpsc::{Receiver as AsyncReceiver, Sender as AsyncSender, channel};
use tokio::time::timeout;

/// Poll `future` once so admission or shutdown submission occurs without
/// waiting for completion.
async fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    poll_fn(|context| Poll::Ready(Pin::new(&mut *future).poll(context))).await
}

/// Acquire a mutex without tripping on poison from test panic scenarios.
fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

// ---------------------------------------------------------------------------
// Shared actor fixtures for combinatorial local runtime scenarios
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MethodRejection {
    ZeroInput,
}

#[derive(Clone, Debug, Default)]
struct KeywordActor {
    accumulated: u64,
    notes: Vec<u64>,
}

#[bombay::actor]
impl KeywordActor {
    fn r#match(&mut self, r#type: u64) -> Result<u64, MethodRejection> {
        if r#type == 0 {
            return Err(MethodRejection::ZeroInput);
        }
        self.accumulated += r#type;
        self.notes.push(r#type);
        Ok(self.accumulated)
    }

    fn r#type(&self, r#in: u64) -> Option<u64> {
        self.notes.iter().copied().find(|value| *value == r#in)
    }

    const fn total(&self) -> u64 {
        self.accumulated
    }

    fn clear_notes(&mut self) {
        self.notes.clear();
    }
}

#[derive(Clone, Debug, Default)]
struct CounterAlpha {
    value: u64,
}

#[bombay::actor]
impl CounterAlpha {
    fn add(&mut self, amount: u64) -> u64 {
        self.value += amount;
        self.value
    }

    const fn read(&self) -> u64 {
        self.value
    }
}

#[derive(Clone, Debug, Default)]
struct CounterBeta {
    value: u64,
}

#[bombay::actor]
impl CounterBeta {
    fn add(&mut self, amount: u64) -> u64 {
        self.value += amount;
        self.value
    }

    const fn read(&self) -> u64 {
        self.value
    }
}

/// A worker that gates normal calls until released and panics on `boom`.
#[derive(Clone)]
struct SelectiveGate {
    entered: AsyncSender<u32>,
    release: Arc<Mutex<Receiver<()>>>,
}

#[bombay::actor]
impl SelectiveGate {
    fn pass(&mut self, call: u32) -> u32 {
        self.entered
            .try_send(call)
            .expect("the test observes each entered call");
        let receiver = lock_unpoisoned(&self.release);
        receiver.recv().expect("the test releases each held call");
        call
    }

    fn ping(&self, value: u32) -> u32 {
        assert!(!self.entered.is_closed());
        value
    }

    fn boom(&mut self) -> u32 {
        panic!(
            "selective gate worker panicked on command (closed={})",
            self.entered.is_closed()
        );
    }
}

struct GateFixture {
    actor: SelectiveGate,
    entered: AsyncReceiver<u32>,
    release: SyncSender<()>,
}

fn gate_fixture(capacity: usize) -> GateFixture {
    let (entered_sender, entered) = channel(capacity);
    let (release, released) = sync_channel(capacity);
    GateFixture {
        actor: SelectiveGate {
            entered: entered_sender,
            release: Arc::new(Mutex::new(released)),
        },
        entered,
        release,
    }
}

/// A supervised actor with observable state and deterministic panic command.
#[derive(Clone, Debug)]
struct BudgetedActor {
    value: u64,
}

#[bombay::actor]
impl BudgetedActor {
    fn add(&mut self, by: u64) -> u64 {
        self.value += by;
        self.value
    }

    const fn read(&self) -> u64 {
        self.value
    }

    fn crash(&mut self) -> u64 {
        panic!("budgeted actor crashed on command at value {}", self.value);
    }
}

/// Raw ping-pong / forwarding cycle messages between two mutually wired actors.
enum PeerSignal {
    Wire(EstablishedRecipient<RelayMirror>),
    Bounce {
        remaining: u32,
        reply: EstablishedRecipient<MessageProtocol<MailAddr, u32>>,
    },
    Spin {
        reply: Reply<u64>,
    },
}

enum MirrorSignal {
    Wire(EstablishedRecipient<RelayPeer>),
    Bounce {
        remaining: u32,
        reply: EstablishedRecipient<MessageProtocol<MailAddr, u32>>,
    },
    Spin {
        reply: Reply<u64>,
    },
}

struct RelayPeer {
    peer: Option<EstablishedRecipient<RelayMirror>>,
    hops: Arc<AtomicU64>,
}

impl RelayPeer {
    fn new(hops: Arc<AtomicU64>) -> Self {
        Self { peer: None, hops }
    }
}

#[bombay::actor(
    sends = {
        to_mirror: Vec<EstablishedDelivery<RelayMirror>>,
        peer_answers: Vec<EstablishedDelivery<MessageProtocol<MailAddr, u32>>>,
    }
)]
impl RelayPeer {
    fn receive(&mut self, message: PeerSignal) -> BehaviorActed<Self> {
        match message {
            PeerSignal::Wire(peer) => {
                self.peer = Some(peer);
                Ok(Actions::cont())
            }
            PeerSignal::Bounce { remaining, reply } => {
                self.hops.fetch_add(1, Ordering::Relaxed);
                if remaining == 0 {
                    Ok(Actions::cont().send_peer_answers(EstablishedDelivery::new(reply, 1)))
                } else {
                    let target = self
                        .peer
                        .clone()
                        .expect("relay peer must be wired before bounce");
                    Ok(Actions::cont().send_to_mirror(EstablishedDelivery::new(
                        target,
                        MirrorSignal::Bounce {
                            remaining: remaining - 1,
                            reply,
                        },
                    )))
                }
            }
            PeerSignal::Spin { reply } => {
                self.hops.fetch_add(1, Ordering::Relaxed);
                let target = self
                    .peer
                    .clone()
                    .expect("relay peer must be wired before spin");
                Ok(Actions::cont().send_to_mirror(EstablishedDelivery::new(
                    target,
                    MirrorSignal::Spin { reply },
                )))
            }
        }
    }
}

/// Distinct second relay type so both peers register statically on one `App`.
struct RelayMirror {
    peer: Option<EstablishedRecipient<RelayPeer>>,
    hops: Arc<AtomicU64>,
}

impl RelayMirror {
    fn new(hops: Arc<AtomicU64>) -> Self {
        Self { peer: None, hops }
    }
}

#[bombay::actor(
    sends = {
        to_peer: Vec<EstablishedDelivery<RelayPeer>>,
        mirror_answers: Vec<EstablishedDelivery<MessageProtocol<MailAddr, u32>>>,
    }
)]
impl RelayMirror {
    fn receive(&mut self, message: MirrorSignal) -> BehaviorActed<Self> {
        match message {
            MirrorSignal::Wire(peer) => {
                self.peer = Some(peer);
                Ok(Actions::cont())
            }
            MirrorSignal::Bounce { remaining, reply } => {
                self.hops.fetch_add(1, Ordering::Relaxed);
                if remaining == 0 {
                    Ok(Actions::cont().send_mirror_answers(EstablishedDelivery::new(reply, 1)))
                } else {
                    let target = self
                        .peer
                        .clone()
                        .expect("relay mirror must be wired before bounce");
                    Ok(Actions::cont().send_to_peer(EstablishedDelivery::new(
                        target,
                        PeerSignal::Bounce {
                            remaining: remaining - 1,
                            reply,
                        },
                    )))
                }
            }
            MirrorSignal::Spin { reply } => {
                self.hops.fetch_add(1, Ordering::Relaxed);
                let target = self
                    .peer
                    .clone()
                    .expect("relay mirror must be wired before spin");
                Ok(Actions::cont()
                    .send_to_peer(EstablishedDelivery::new(target, PeerSignal::Spin { reply })))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Rollback tracking actors
// ---------------------------------------------------------------------------

type DropOrder = Arc<Mutex<Vec<&'static str>>>;

struct TrackedSingleton {
    log: DropOrder,
    _liveness: Arc<()>,
}

#[bombay::actor]
impl TrackedSingleton {
    fn count(&self) -> usize {
        lock_unpoisoned(&self.log).len()
    }
}

impl Drop for TrackedSingleton {
    fn drop(&mut self) {
        lock_unpoisoned(&self.log).push("singleton");
    }
}

struct TrackedPoolMember {
    log: DropOrder,
    live_worker: bool,
    liveness: Arc<()>,
}

impl TrackedPoolMember {
    fn template(log: DropOrder, liveness: Arc<()>) -> Self {
        Self {
            log,
            live_worker: false,
            liveness,
        }
    }
}

impl Clone for TrackedPoolMember {
    fn clone(&self) -> Self {
        Self {
            log: Arc::clone(&self.log),
            live_worker: true,
            liveness: Arc::clone(&self.liveness),
        }
    }
}

#[bombay::actor]
impl TrackedPoolMember {
    fn count(&self) -> usize {
        lock_unpoisoned(&self.log).len()
    }
}

impl Drop for TrackedPoolMember {
    fn drop(&mut self) {
        if self.live_worker {
            lock_unpoisoned(&self.log).push("pool");
        }
    }
}

#[derive(Clone)]
struct TrackedSupervisedMember {
    log: DropOrder,
    _liveness: Arc<()>,
}

#[bombay::actor]
impl TrackedSupervisedMember {
    fn count(&self) -> usize {
        lock_unpoisoned(&self.log).len()
    }
}

impl Drop for TrackedSupervisedMember {
    fn drop(&mut self) {
        lock_unpoisoned(&self.log).push("supervised");
    }
}

#[derive(Debug, thiserror::Error)]
#[error("actor refused initialization")]
struct InitRefusal;

struct InitRefuser;

#[bombay::actor(message = Never, error = InitRefusal)]
impl InitRefuser {
    fn init(&mut self) -> BehaviorActed<Self> {
        Err(InitRefusal)
    }
}

#[derive(Clone)]
struct UnstartableSupervised;

impl RegisteredActor for UnstartableSupervised {
    type Behavior = StopOnShutdown<InitRefuser>;
    type Client = LocalClient<Self>;

    fn into_behavior(self) -> Self::Behavior {
        InitRefuser.stop_on_shutdown()
    }
}

impl MethodCalls for UnstartableSupervised {
    type Call = Never;

    fn answer(&mut self, call: Never) -> ActorAnswer<Self> {
        match call {}
    }
}

fn assert_reverse_rollback_order(drop_order: &DropOrder) {
    let drops = lock_unpoisoned(drop_order).clone();
    let first_supervised = drops
        .iter()
        .position(|entry| *entry == "supervised")
        .expect("supervised retired");
    let last_supervised = drops
        .iter()
        .rposition(|entry| *entry == "supervised")
        .expect("supervised retired");
    let first_pool = drops
        .iter()
        .position(|entry| *entry == "pool")
        .expect("pool retired");
    let last_pool = drops
        .iter()
        .rposition(|entry| *entry == "pool")
        .expect("pool retired");
    let singleton_pos = drops
        .iter()
        .position(|entry| *entry == "singleton")
        .expect("singleton retired");
    assert!(
        first_supervised <= last_supervised
            && last_supervised < first_pool
            && first_pool <= last_pool
            && last_pool < singleton_pos,
        "rollback must retire in strict reverse order (supervised -> pool -> singleton), got {drops:?}"
    );
}

async fn await_restarted_value(supervised: &ActorRef<BudgetedActor>) -> u64 {
    within(async {
        loop {
            // Bound each restart-window probe because upstream
            // `bombay-behavior-actors 0.34.0` `StableProxy` retains
            // `ClosedRecipient` worker deliveries in `Driver.settlements`
            // until proxy retirement (#841).
            match timeout(Duration::from_millis(50), supervised.read()).await {
                Ok(Ok(value)) => break value,
                Ok(Err(LocalCallError::Unread | LocalCallError::Unanswered)) | Err(_) => {
                    tokio::task::yield_now().await;
                }
                Ok(Err(other)) => panic!("unexpected error while awaiting restart: {other:?}"),
            }
        }
    })
    .await
}

fn spawn_counter_contenders(
    alpha: &ActorRef<CounterAlpha>,
    beta: &ActorRef<CounterBeta>,
    barrier: &Arc<Barrier>,
    tasks: usize,
    rounds: u64,
) -> Vec<tokio::task::JoinHandle<()>> {
    (0..tasks)
        .map(|_| {
            let alpha = alpha.clone();
            let beta = beta.clone();
            let barrier = Arc::clone(barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                for _ in 0..rounds {
                    alpha.add(1).await.expect("alpha admits under backpressure");
                    beta.add(1).await.expect("beta admits under backpressure");
                    alpha.add(1).await.expect("alpha return leg admits");
                }
            })
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Non-durable combinatorial tests (run under both default & durable features)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mailbox_capacity_one_saturates_with_external_and_mutual_cross_calls_without_loss() {
    const EXTERNAL_TASKS: usize = 24;
    const ROUNDS_PER_TASK: u64 = 4;
    const PING_PONG_WORKERS: usize = 2;
    const CHAINS_PER_WORKER: usize = 6;
    const HOPS_PER_CHAIN: u32 = 6;

    let hops = Arc::new(AtomicU64::new(0));
    let mut app = within(
        App::begin()
            .mailbox_capacity(MailboxCapacity::new(1).expect("minimum capacity 1 is valid"))
            .open(),
    )
    .await
    .expect("saturated capacity-1 app starts");
    let alpha = within(app.actor(CounterAlpha::default()))
        .await
        .expect("saturated capacity-1 app starts");
    let beta = within(app.actor(CounterBeta::default()))
        .await
        .expect("saturated capacity-1 app starts");
    let relay_a = within(app.actor(RelayPeer::new(Arc::clone(&hops)).stop_on_shutdown()))
        .await
        .expect("saturated capacity-1 app starts");
    let relay_b = within(app.actor(RelayMirror::new(Arc::clone(&hops)).stop_on_shutdown()))
        .await
        .expect("saturated capacity-1 app starts");
    let app = within(app.ready())
        .await
        .expect("saturated capacity-1 app starts");

    let recipient_a = calls::local(&relay_a).recipient().expect("relay A");
    let recipient_b = calls::local(&relay_b).recipient().expect("relay B");
    within(relay_a.send(PeerSignal::Wire(recipient_b)))
        .await
        .expect("wire A -> B");
    within(relay_b.send(MirrorSignal::Wire(recipient_a)))
        .await
        .expect("wire B -> A");

    let barrier = Arc::new(Barrier::new(EXTERNAL_TASKS + PING_PONG_WORKERS));
    let counter_tasks =
        spawn_counter_contenders(&alpha, &beta, &barrier, EXTERNAL_TASKS, ROUNDS_PER_TASK);
    let mut relay_tasks = Vec::with_capacity(PING_PONG_WORKERS);
    for index in 0..PING_PONG_WORKERS {
        let mut reply_box = app
            .external::<MessageProtocol<MailAddr, u32>>()
            .expect("external reply mailbox");
        let start_a = relay_a.clone();
        let start_b = relay_b.clone();
        let barrier = Arc::clone(&barrier);
        relay_tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            for round in 0..CHAINS_PER_WORKER {
                if (index + round) % 2 == 0 {
                    start_a
                        .send(PeerSignal::Bounce {
                            remaining: HOPS_PER_CHAIN,
                            reply: reply_box.recipient(),
                        })
                        .await
                        .expect("relay A accepts bounce");
                } else {
                    start_b
                        .send(MirrorSignal::Bounce {
                            remaining: HOPS_PER_CHAIN,
                            reply: reply_box.recipient(),
                        })
                        .await
                        .expect("relay B accepts bounce");
                }
                let delivered = reply_box
                    .receive()
                    .await
                    .expect("ping-pong chain delivers final answer");
                assert_eq!(delivered.message, 1);
            }
        }));
    }

    for task in counter_tasks.into_iter().chain(relay_tasks) {
        within(task).await.expect("contender task joins cleanly");
    }

    let expected_beta = (EXTERNAL_TASKS as u64) * ROUNDS_PER_TASK;
    assert_eq!(
        within(alpha.read()).await.expect("alpha read"),
        expected_beta * 2
    );
    assert_eq!(within(beta.read()).await.expect("beta read"), expected_beta);
    assert_eq!(
        hops.load(Ordering::Relaxed),
        ((PING_PONG_WORKERS * CHAINS_PER_WORKER) as u64) * u64::from(HOPS_PER_CHAIN + 1)
    );
    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn self_await_forwarding_cycle_under_mailbox_capacity_one_bounds_on_timeout_and_shuts_down_cleanly()
 {
    let hops = Arc::new(AtomicU64::new(0));
    let mut app = within(
        App::begin()
            .mailbox_capacity(MailboxCapacity::new(1).expect("minimum capacity 1 is valid"))
            .open(),
    )
    .await
    .expect("cycle app starts");
    let relay_a = within(app.actor(RelayPeer::new(Arc::clone(&hops)).stop_on_shutdown()))
        .await
        .expect("cycle app starts");
    let relay_b = within(app.actor(RelayMirror::new(Arc::clone(&hops)).stop_on_shutdown()))
        .await
        .expect("cycle app starts");
    let app = within(app.ready()).await.expect("cycle app starts");

    let recipient_a = calls::local(&relay_a)
        .recipient()
        .expect("single relay A has recipient");
    let recipient_b = calls::local(&relay_b)
        .recipient()
        .expect("single relay B has recipient");

    within(relay_a.send(PeerSignal::Wire(recipient_b)))
        .await
        .expect("wire A -> B");
    within(relay_b.send(MirrorSignal::Wire(recipient_a)))
        .await
        .expect("wire B -> A");

    // Two circulating Spin calls saturate the capacity-1 (effective 2-slot) A <-> B cycle.
    let first_spin = timeout(
        Duration::from_millis(60),
        relay_a.call(|reply| PeerSignal::Spin { reply }),
    );
    let second_spin = timeout(
        Duration::from_millis(60),
        relay_b.call(|reply| MirrorSignal::Spin { reply }),
    );
    let (first_outcome, second_outcome) = tokio::join!(first_spin, second_spin);
    assert!(
        first_outcome.is_err(),
        "infinite A -> B -> A forwarding cycle must bound on caller timeout"
    );
    assert!(
        second_outcome.is_err(),
        "second circulating A -> B -> A call must bound on caller timeout"
    );
    assert!(
        hops.load(Ordering::Relaxed) >= 2,
        "A -> B -> A cycle must have actively hopped across both actors before timeout"
    );

    // Dropping the timed-out caller futures must not poison runtime shutdown.
    let report = retired(app).await;
    assert_eq!(report.actors().len(), 2);
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_actor_and_pool_call_futures_mid_queue_and_mid_execution_preserves_actor_health() {
    // 1. Singleton under mailbox_capacity(1) (effective 2 slots)
    let GateFixture {
        actor: gate,
        mut entered,
        release,
    } = gate_fixture(8);
    let mut app = within(
        App::begin()
            .mailbox_capacity(MailboxCapacity::new(1).expect("minimum capacity 1 is valid"))
            .open(),
    )
    .await
    .expect("singleton gate app starts");
    let actor = within(app.actor(gate))
        .await
        .expect("singleton gate app starts");
    let app = within(app.ready())
        .await
        .expect("singleton gate app starts");

    let mut held_call = Box::pin(actor.pass(1));
    let held_poll = poll_once(&mut held_call).await;
    assert!(held_poll.is_pending());
    assert_eq!(within(entered.recv()).await, Some(1));

    // Fill the two effective mailbox slots with calls #2 and #3.
    let mut queued_one = Box::pin(actor.pass(2));
    let queued_one_poll = poll_once(&mut queued_one).await;
    assert!(queued_one_poll.is_pending());
    let mut queued_two = Box::pin(actor.pass(3));
    let queued_two_poll = poll_once(&mut queued_two).await;
    assert!(queued_two_poll.is_pending());

    // Call #4 blocks at mailbox backpressure; drop it while waiting for admission.
    let mut backpressured = Box::pin(actor.pass(4));
    let backpressured_poll = poll_once(&mut backpressured).await;
    assert!(backpressured_poll.is_pending());
    drop(backpressured);

    // Drop call #2 while queued in the full mailbox and call #1 mid-execution.
    drop(queued_one);
    drop(held_call);

    // Release call #1, call #2 (still ran when popped, caller gone), and call #3.
    release.send(()).expect("release call 1");
    assert_eq!(within(entered.recv()).await, Some(2));
    release.send(()).expect("release call 2");
    assert_eq!(within(entered.recv()).await, Some(3));
    release.send(()).expect("release call 3");
    assert_eq!(
        within(queued_two)
            .await
            .expect("remaining queued call succeeds"),
        3
    );

    // Subsequent calls on the exact same ActorRef stay healthy.
    assert_eq!(within(actor.ping(99)).await.expect("follow-up ping"), 99);
    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 1);

    // 2. Pool with 1 worker and backlog 1 under mailbox_capacity(1)
    let GateFixture {
        actor: pool_gate,
        mut entered,
        release,
    } = gate_fixture(8);
    let mut app = within(
        App::begin()
            .mailbox_capacity(MailboxCapacity::new(1).expect("minimum capacity 1 is valid"))
            .open(),
    )
    .await
    .expect("pooled gate app starts");
    let pool = within(app.actor(pool_gate.workers(1).backlog(1)))
        .await
        .expect("pooled gate app starts");
    let app = within(app.ready()).await.expect("pooled gate app starts");

    let mut running_pool_call = Box::pin(pool.pass(10));
    let running_poll = poll_once(&mut running_pool_call).await;
    assert!(running_poll.is_pending());
    assert_eq!(within(entered.recv()).await, Some(10));

    let mut queued_pool_call = Box::pin(pool.pass(20));
    let queued_pool_poll = poll_once(&mut queued_pool_call).await;
    assert!(queued_pool_poll.is_pending());

    // Confirm #20 is actually in the backlog by verifying a 3rd call hits BacklogFull.
    let overflow = within(pool.ping(30))
        .await
        .expect_err("backlog is full while #10 runs and #20 waits");
    assert!(
        matches!(
            overflow,
            LocalCallError::Refused(AdmissionRejection::BacklogFull)
        ),
        "expected BacklogFull, got {overflow:?}"
    );

    // Drop BOTH the queued call future and the executing call future.
    drop(queued_pool_call);
    drop(running_pool_call);

    release.send(()).expect("release #10");
    assert_eq!(within(entered.recv()).await, Some(20));
    release.send(()).expect("release #20");

    assert_eq!(
        within(pool.ping(42))
            .await
            .expect("pool serves normally after mid-flight cancellations"),
        42
    );
    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 2);
}

async fn assert_two_workers_serve_concurrently(
    pool: &ActorRef<SelectiveGate>,
    entered: &mut AsyncReceiver<u32>,
    release: &SyncSender<()>,
) {
    let calls: Vec<_> = (11..=13)
        .map(|call| {
            let pool = pool.clone();
            tokio::spawn(async move { pool.pass(call).await })
        })
        .collect();
    let active_a = within(entered.recv()).await.expect("remaining worker A");
    let active_b = within(entered.recv()).await.expect("remaining worker B");
    assert_ne!(active_a, active_b);
    assert!(
        timeout(Duration::from_millis(40), entered.recv())
            .await
            .is_err(),
        "only 2 workers remain after 1 retired, so the 3rd call must wait"
    );
    for _ in 0..3 {
        release.send(()).expect("release follow-up worker");
    }
    let active_c = within(entered.recv())
        .await
        .expect("queued follow-up call runs once a worker frees");
    assert_eq!(active_a + active_b + active_c, 11 + 12 + 13);
    for (expected, task) in [11, 12, 13].into_iter().zip(calls) {
        assert_eq!(
            within(task).await.expect("join").expect("call succeeds"),
            expected
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pool_worker_panic_isolates_concurrent_healthy_workers_and_exhaustion_settles_cleanly() {
    let GateFixture {
        actor: gate,
        mut entered,
        release,
    } = gate_fixture(16);
    let mut app = within(App::begin().open())
        .await
        .expect("3-worker pool starts");
    let pool = within(app.actor(gate.workers(3).backlog(4).unsupervised()))
        .await
        .expect("3-worker pool starts");
    let app = within(app.ready()).await.expect("3-worker pool starts");

    // Hold 2 of the 3 workers in concurrent healthy calls.
    let healthy_one = tokio::spawn({
        let pool = pool.clone();
        async move { pool.pass(1).await }
    });
    let healthy_two = tokio::spawn({
        let pool = pool.clone();
        async move { pool.pass(2).await }
    });
    let first_entered = within(entered.recv()).await.expect("worker 1 entered");
    let second_entered = within(entered.recv()).await.expect("worker 2 entered");
    assert_ne!(first_entered, second_entered);

    // Trigger a panic on the 3rd free worker while the other 2 remain held.
    let crashed = within(pool.boom())
        .await
        .expect_err("panicking worker returns error");
    assert!(
        matches!(crashed, LocalCallError::Unanswered),
        "expected LocalCallError::Unanswered from panicking worker, got {crashed:?}"
    );

    // Release the 2 healthy workers; both in-flight calls must complete uninterrupted.
    release.send(()).expect("release healthy worker 1");
    release.send(()).expect("release healthy worker 2");
    assert_eq!(
        within(healthy_one).await.expect("join 1").expect("call 1"),
        1
    );
    assert_eq!(
        within(healthy_two).await.expect("join 2").expect("call 2"),
        2
    );

    assert_two_workers_serve_concurrently(&pool, &mut entered, &release).await;

    // Exhaust the remaining 2 workers; subsequent calls must return a typed refusal.
    assert!(matches!(
        within(pool.boom()).await,
        Err(LocalCallError::Unanswered)
    ));
    assert!(matches!(
        within(pool.boom()).await,
        Err(LocalCallError::Unanswered)
    ));

    let post_exhaustion = within(pool.ping(77))
        .await
        .expect_err("exhausted pool must refuse calls without hanging");
    assert!(
        matches!(
            post_exhaustion,
            LocalCallError::Closed
                | LocalCallError::Refused(_)
                | LocalCallError::Returned(_)
                | LocalCallError::Unread
        ),
        "expected deterministic refusal after all workers retired, got {post_exhaustion:?}"
    );
    let report = retired(app).await;
    assert_eq!(report.actors().len(), 2);
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn supervision_recovers_within_restart_budget_and_classifies_exhaustion_cleanly() {
    let mut app = within(App::begin().open())
        .await
        .expect("supervised app starts");
    let supervised = within(
        app.actor(
            BudgetedActor { value: 100 }
                .supervise()
                .restart_limit(2, Duration::from_secs(60)),
        ),
    )
    .await
    .expect("supervised app starts");
    let app = within(app.ready()).await.expect("supervised app starts");
    assert_eq!(within(supervised.add(5)).await.expect("initial add"), 105);

    // Crash #1 (within restart budget of 2): restarts to initial state 100.
    assert!(matches!(
        within(supervised.crash()).await,
        Err(LocalCallError::Unanswered)
    ));
    assert_eq!(await_restarted_value(&supervised).await, 100);
    assert_eq!(
        within(supervised.add(7))
            .await
            .expect("add after restart 1"),
        107
    );

    // Crash #2 (uses 2nd and final allowed restart) while concurrent callers race
    // against the restart window. Synchronize all 4 racers on a barrier after each
    // completes an initial read so every racer is actively polling across crash().
    let race_stop = Arc::new(AtomicBool::new(false));
    let racer_calls = Arc::new(AtomicU64::new(0));
    let start_barrier = Arc::new(Barrier::new(5));
    let racers: Vec<_> = (0..4)
        .map(|_| {
            let supervised = supervised.clone();
            let race_stop = Arc::clone(&race_stop);
            let racer_calls = Arc::clone(&racer_calls);
            let start_barrier = Arc::clone(&start_barrier);
            tokio::spawn(async move {
                let first = supervised.read().await;
                assert!(
                    matches!(first, Ok(107)),
                    "racer initial read before crash should observe 107, got {first:?}"
                );
                racer_calls.fetch_add(1, Ordering::Relaxed);
                start_barrier.wait().await;
                loop {
                    // Per-probe bound avoids hanging a racer if a call hits the
                    // upstream `StableProxy` `ClosedRecipient` retention window (#841).
                    match timeout(Duration::from_millis(50), supervised.read()).await {
                        Ok(Ok(_) | Err(LocalCallError::Unread | LocalCallError::Unanswered))
                        | Err(_) => {
                            racer_calls.fetch_add(1, Ordering::Relaxed);
                            if race_stop.load(Ordering::Relaxed) {
                                break;
                            }
                            tokio::task::yield_now().await;
                        }
                        Ok(Err(other)) => {
                            panic!("racer saw unexpected error during budgeted restart: {other:?}");
                        }
                    }
                }
            })
        })
        .collect();

    within(start_barrier.wait()).await;
    tokio::task::yield_now().await;
    assert!(matches!(
        within(supervised.crash()).await,
        Err(LocalCallError::Unanswered)
    ));
    let after_second = await_restarted_value(&supervised).await;
    race_stop.store(true, Ordering::Relaxed);
    for racer in racers {
        within(racer).await.expect("restart racer joins cleanly");
    }
    assert!(
        racer_calls.load(Ordering::Relaxed) > 4,
        "concurrent racers must continue issuing calls across the restart window"
    );
    assert_eq!(after_second, 100);
    assert_eq!(
        within(supervised.add(9))
            .await
            .expect("add after restart 2"),
        109
    );

    // Crash #3 exceeds restart budget of 2: supervisor stops and app.stopped() resolves.
    assert!(matches!(
        within(supervised.crash()).await,
        Err(LocalCallError::Unanswered)
    ));
    within(app.stopped()).await;
    let exhausted = within(supervised.read())
        .await
        .expect_err("exhausted supervisor must refuse subsequent calls");
    assert!(
        matches!(exhausted, LocalCallError::Closed),
        "expected LocalCallError::Closed after restart exhaustion, got {exhausted:?}"
    );

    let report = retired(app).await;
    assert_eq!(report.actors().len(), 1);
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_startup_refusal_retires_local_singleton_pool_and_supervised_in_reverse_order() {
    let drop_order = DropOrder::default();
    let mut app = App::begin().open().await.expect("the application opens");
    app.actor(TrackedSingleton {
        log: Arc::clone(&drop_order),
        _liveness: Arc::new(()),
    })
    .await
    .expect("the earlier registrations start");
    let refused_check = app
        .actor(TrackedPoolMember::template(Arc::clone(&drop_order), Arc::new(())).workers(0))
        .await
        .expect_err("zero-worker pool refuses check before startup");
    let StartupError::NoWorkers { actor, started } = refused_check else {
        panic!("expected NoWorkers, got {refused_check:?}");
    };
    assert_eq!(actor, type_name::<TrackedPoolMember>());
    // Only the singleton started before the pool that was refused.
    let [singleton] = started.actors() else {
        panic!("one actor had started: {started:?}");
    };
    assert_eq!(singleton.actor(), type_name::<TrackedSingleton>());

    let drop_order = DropOrder::default();
    let singleton_live = Arc::new(());
    let pool_live = Arc::new(());
    let supervised_live = Arc::new(());
    let mut app = App::begin().open().await.expect("the application opens");
    app.actor(TrackedSingleton {
        log: Arc::clone(&drop_order),
        _liveness: Arc::clone(&singleton_live),
    })
    .await
    .expect("the earlier registrations start");
    app.actor(
        TrackedPoolMember::template(Arc::clone(&drop_order), Arc::clone(&pool_live)).workers(2),
    )
    .await
    .expect("the earlier registrations start");
    app.actor(
        TrackedSupervisedMember {
            log: Arc::clone(&drop_order),
            _liveness: Arc::clone(&supervised_live),
        }
        .supervise(),
    )
    .await
    .expect("the earlier registrations start");
    let refused_start = app
        .actor(InitRefuser.stop_on_shutdown())
        .await
        .expect_err("4th registration refuses initialization");
    let StartupError::Actor {
        actor,
        phase,
        started,
        ..
    } = refused_start
    else {
        panic!("expected StartupError::Actor, got {refused_start:?}");
    };
    assert_eq!(actor, type_name::<StopOnShutdown<InitRefuser>>());
    assert_eq!(phase, LaunchPhase::InitializationRejected);
    assert_eq!(started.actors().len(), 4);
    assert_eq!(
        started.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        started.assessment().failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    assert_eq!(Arc::strong_count(&singleton_live), 1);
    assert_eq!(Arc::strong_count(&pool_live), 1);
    assert_eq!(Arc::strong_count(&supervised_live), 1);
    assert_reverse_rollback_order(&drop_order);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_startup_stopped_supervisor_retires_earlier_local_registrations() {
    let drop_order = DropOrder::default();
    let singleton_live = Arc::new(());
    let pool_live = Arc::new(());
    let supervised_live = Arc::new(());
    let mut app = App::begin().open().await.expect("the application opens");
    app.actor(TrackedSingleton {
        log: Arc::clone(&drop_order),
        _liveness: Arc::clone(&singleton_live),
    })
    .await
    .expect("the earlier registrations start");
    app.actor(
        TrackedPoolMember::template(Arc::clone(&drop_order), Arc::clone(&pool_live)).workers(2),
    )
    .await
    .expect("the earlier registrations start");
    app.actor(
        TrackedSupervisedMember {
            log: Arc::clone(&drop_order),
            _liveness: Arc::clone(&supervised_live),
        }
        .supervise(),
    )
    .await
    .expect("the earlier registrations start");
    let refused_stopped = app
        .actor(
            UnstartableSupervised
                .supervise()
                .restart_limit(0, Duration::from_secs(60)),
        )
        .await
        .expect_err("unstartable supervised registration stops before readiness");
    let StartupError::Stopped { actor, started } = refused_stopped else {
        panic!("expected StartupError::Stopped, got {refused_stopped:?}");
    };
    assert_eq!(actor, type_name::<UnstartableSupervised>());
    assert_eq!(started.actors().len(), 5);
    assert_eq!(
        started.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(Arc::strong_count(&singleton_live), 1);
    assert_eq!(Arc::strong_count(&pool_live), 1);
    assert_eq!(Arc::strong_count(&supervised_live), 1);
    assert_reverse_rollback_order(&drop_order);
}

#[test]
fn keyword_actor_methods_also_work_directly_synchronously_without_runtime() {
    let mut actor = KeywordActor::default();
    assert_eq!(actor.r#match(0), Err(MethodRejection::ZeroInput));
    assert_eq!(actor.r#match(11), Ok(11));
    assert_eq!(actor.r#type(11), Some(11));
    assert_eq!(actor.r#type(99), None);
    assert_eq!(actor.total(), 11);
    actor.clear_notes();
    assert_eq!(actor.r#type(11), None);
}

// ---------------------------------------------------------------------------
// Durable combinatorial tests (--features durable)
// ---------------------------------------------------------------------------

#[cfg(feature = "durable")]
mod durable_matrix {
    use core::any::type_name;
    use core::convert::Infallible;
    use core::num::{NonZeroU64, NonZeroUsize};
    use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use core::time::Duration;
    use std::sync::{Arc, Mutex, PoisonError};

    use behavior_actors::composition::replies::ExactReplies;
    use behavior_actors::diagnostic::DiagnosticDisposition;
    use behavior_actors::lifecycle::ActorDrainPolicy;
    use behavior_actors::supervisor::roster::{
        self, CapabilityResult, FailureReaction, FixedCommand, FixedLifecycle, FixedLifecycleEvent,
        FixedSupervisor, Recovery, RecoveryPolicy, Strategy, UnavailablePhase,
    };
    use behavior_actors::worker::{
        OrderedRoles, RestartLimit, RestartRelease, StartupLimit, WorkerSource, WorkerSubmission,
    };
    use bombay::durable::{AggregateHosting, EntityError, Hosted};
    use bombay::entity::{DirectoryConfig, EntityCapacity, Refusal, ResidentRetention};
    use bombay::pool::queue::{AdmissionRejection, QueuedReturnReason};
    use bombay::ports::identity::ProtocolName;
    use bombay::prelude::*;
    use bombay::{
        ActorFailureAssessment, LaunchPhase, MailboxCapacity, RetirementAssessment,
        WorkerPreparationSource, WorkerPreparationStart,
    };
    use bombay_durable_drivers::memory::{InMemoryAllPos, InMemoryStore, InMemoryStoreError};
    use futures_util::StreamExt;
    use mnesis::{AggregateState, DomainEvent, Events, Handle, Version};
    use mnesis_store::inbox::{
        AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
        GuardedCommit, GuardedWrite, InboxError, PolicyChange, PolicyInbox, PolicyRead,
        PolicyRevision, PolicyValue,
    };
    use mnesis_store::{AppendError, PendingBatch, RawEventStore, Store, StreamKey};
    use serde::{Deserialize, Serialize};
    use tokio::sync::{Barrier, Semaphore};

    use super::application_support::{retired_clean, within};
    use super::delegated_backend::OverMemory;
    use super::supervised_worker::{
        Activation, Initialization, SupervisedWorker, WorkerCommand, WorkerGeneration,
    };
    use super::templates::{Inbox, admit, reply};
    use super::{
        DropOrder, GateFixture, InitRefuser, KeywordActor, MethodRejection, SelectiveGate,
        TrackedPoolMember, TrackedSingleton, TrackedSupervisedMember, UnstartableSupervised,
        assert_reverse_rollback_order, gate_fixture, poll_once,
    };

    #[derive(Debug, Deserialize, Serialize, DomainEvent)]
    enum VaultEvent {
        Credited(u64),
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct VaultBalance(u64);

    impl AggregateState for VaultBalance {
        type Event = VaultEvent;

        fn initial() -> Self {
            Self(0)
        }

        fn apply(self, VaultEvent::Credited(amount): &VaultEvent) -> Self {
            Self(self.0 + amount)
        }
    }

    #[mnesis::aggregate(state = VaultBalance, error = Infallible, id = String)]
    struct Vault;

    struct Credit(u64);

    impl Handle<Credit> for Vault {
        fn handle(
            _: &VaultBalance,
            Credit(amount): Credit,
        ) -> Result<Option<Events<VaultEvent>>, Infallible> {
            Ok(Some(Events::new(VaultEvent::Credited(amount))))
        }
    }

    #[derive(Debug, Deserialize, Serialize, DomainEvent)]
    enum LoyaltyEvent {
        Earned(u64),
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct LoyaltyPoints(u64);

    impl AggregateState for LoyaltyPoints {
        type Event = LoyaltyEvent;

        fn initial() -> Self {
            Self(0)
        }

        fn apply(self, LoyaltyEvent::Earned(points): &LoyaltyEvent) -> Self {
            Self(self.0 + points)
        }
    }

    #[mnesis::aggregate(state = LoyaltyPoints, error = Infallible, id = String)]
    struct Loyalty;

    struct Earn(u64);

    impl Handle<Earn> for Loyalty {
        fn handle(
            _: &LoyaltyPoints,
            Earn(points): Earn,
        ) -> Result<Option<Events<LoyaltyEvent>>, Infallible> {
            Ok(Some(Events::new(LoyaltyEvent::Earned(points))))
        }
    }

    #[derive(Clone, Debug, Default)]
    struct TransformWorker {
        multiplier: u64,
    }

    #[bombay::actor]
    impl TransformWorker {
        const fn scale(&self, input: u64) -> u64 {
            input * self.multiplier
        }
    }

    #[derive(Clone, Debug, Default)]
    struct ResilientSink {
        recorded: u64,
    }

    #[bombay::actor]
    impl ResilientSink {
        fn record(&mut self, delta: u64) -> u64 {
            self.recorded += delta;
            self.recorded
        }

        const fn total(&self) -> u64 {
            self.recorded
        }
    }

    #[derive(Clone, Debug, Default)]
    struct AuditLedger {
        entries: usize,
    }

    #[bombay::actor]
    impl AuditLedger {
        fn append(&mut self) -> usize {
            self.entries += 1;
            self.entries
        }

        const fn count(&self) -> usize {
            self.entries
        }
    }

    fn protocol(name: &str) -> ProtocolName {
        ProtocolName::try_from(Box::<str>::from(name)).expect("valid protocol name")
    }

    /// Gated in-memory store that holds the first guarded commit on a chosen stream.
    struct HoldingStore {
        inner: Store<InMemoryStore>,
        held_stream: Arc<Mutex<Option<StreamKey>>>,
        arrived: Arc<Semaphore>,
        release: Arc<Semaphore>,
    }

    impl HoldingStore {
        fn new(stream: &[u8]) -> (Self, Store<InMemoryStore>, Arc<Semaphore>, Arc<Semaphore>) {
            let inner = InMemoryStore::new().into_store();
            let arrived = Arc::new(Semaphore::new(0));
            let release = Arc::new(Semaphore::new(0));
            let store = Self {
                inner: inner.clone(),
                held_stream: Arc::new(Mutex::new(Some(StreamKey::from_slice(stream)))),
                arrived: Arc::clone(&arrived),
                release: Arc::clone(&release),
            };
            (store, inner, arrived, release)
        }
    }

    impl OverMemory for HoldingStore {
        fn memory(&self) -> &InMemoryStore {
            self.inner.raw()
        }
    }

    delegate_durable_backend!(HoldingStore);

    impl RawEventStore for HoldingStore {
        type Error = InMemoryStoreError;
        type Stream = <InMemoryStore as RawEventStore>::Stream;
        type AllStream = <InMemoryStore as RawEventStore>::AllStream;
        type AllPosition = InMemoryAllPos;

        async fn append(
            &self,
            id: &StreamKey,
            expected_version: Option<Version>,
            batch: PendingBatch<'_>,
        ) -> Result<InMemoryAllPos, AppendError<InMemoryStoreError>> {
            self.inner.append(id, expected_version, batch).await
        }

        async fn read_stream(
            &self,
            id: &StreamKey,
            from: Version,
        ) -> Result<Self::Stream, InMemoryStoreError> {
            self.inner.read_stream(id, from).await
        }

        async fn read_all(
            &self,
            from: Option<InMemoryAllPos>,
        ) -> Result<Self::AllStream, InMemoryStoreError> {
            self.inner.read_all(from).await
        }
    }

    impl CommandInbox for HoldingStore {
        async fn transfer_authority(
            &self,
            stream: &StreamKey,
            expected: Option<NonZeroU64>,
        ) -> Result<AuthorityChange, InboxError<InMemoryStoreError>> {
            self.inner.raw().transfer_authority(stream, expected).await
        }

        async fn lookup_command(
            &self,
            stream: &StreamKey,
            key: CommandKey,
        ) -> Result<CommandLookup<InMemoryAllPos>, InboxError<InMemoryStoreError>> {
            self.inner.raw().lookup_command(stream, key).await
        }

        async fn commit_command(
            &self,
            stream: &StreamKey,
            write: CommandWrite<'_>,
        ) -> Result<CommandCommit<InMemoryAllPos>, AppendError<InMemoryStoreError>> {
            self.inner.raw().commit_command(stream, write).await
        }
    }

    impl PolicyInbox for HoldingStore {
        async fn read_policy(
            &self,
            stream: &StreamKey,
            key: Option<CommandKey>,
        ) -> Result<PolicyRead<InMemoryAllPos>, InboxError<InMemoryStoreError>> {
            self.inner.raw().read_policy(stream, key).await
        }

        async fn compare_policy(
            &self,
            stream: &StreamKey,
            expected: Option<PolicyRevision>,
            value: PolicyValue,
        ) -> Result<PolicyChange, InboxError<InMemoryStoreError>> {
            self.inner
                .raw()
                .compare_policy(stream, expected, value)
                .await
        }

        async fn commit_guarded(
            &self,
            stream: &StreamKey,
            expected_policy: Option<PolicyRevision>,
            write: GuardedWrite<'_>,
        ) -> Result<GuardedCommit<InMemoryAllPos>, AppendError<InMemoryStoreError>> {
            let should_hold = {
                let mut held = self
                    .held_stream
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if held.as_ref() == Some(stream) {
                    *held = None;
                    true
                } else {
                    false
                }
            };
            if should_hold {
                self.arrived.add_permits(1);
                self.release
                    .acquire()
                    .await
                    .expect("release semaphore stays open")
                    .forget();
            }
            self.inner
                .raw()
                .commit_guarded(stream, expected_policy, write)
                .await
        }
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum BackoffRole {
        Primary,
    }

    struct BackoffSource;

    type BackoffWorker = StopOnShutdown<SupervisedWorker>;

    impl WorkerSource<BackoffRole, BackoffWorker, Activation> for BackoffSource {
        type WorkerRejection = Never;
        type SourceRejection = Never;
    }

    impl WorkerPreparationSource<BackoffRole, BackoffWorker, Activation> for BackoffSource {
        #[expect(
            clippy::unused_async_trait_impl,
            reason = "WorkerPreparationSource requires an async method"
        )]
        async fn prepare_first(
            &mut self,
            _: &BackoffRole,
        ) -> WorkerPreparationStart<BackoffWorker, Activation, Never, Never> {
            WorkerPreparationStart::Submitted(WorkerSubmission::with_startup(
                SupervisedWorker {
                    generation: WorkerGeneration(1),
                    initialization: Initialization::Succeeds,
                }
                .stop_on_shutdown(),
                Activation::Ready,
            ))
        }

        #[expect(
            clippy::unused_async_trait_impl,
            reason = "WorkerPreparationSource requires an async method"
        )]
        async fn prepare_next(
            &mut self,
            _: &BackoffRole,
        ) -> Result<WorkerSubmission<BackoffWorker, Activation>, Never> {
            Ok(WorkerSubmission::with_startup(
                SupervisedWorker {
                    generation: WorkerGeneration(2),
                    initialization: Initialization::Succeeds,
                }
                .stop_on_shutdown(),
                Activation::Ready,
            ))
        }
    }

    type BackoffLifecycle = Inbox<FixedLifecycle<BackoffRole, BackoffWorker, Activation>>;
    type BackoffSupervisor = StopOnShutdown<
        FixedSupervisor<
            BackoffRole,
            BackoffWorker,
            Activation,
            BackoffSource,
            Infallible,
            EstablishedRecipient<BackoffLifecycle>,
            ExactReplies,
            ExactReplies,
        >,
    >;

    fn build_backoff_supervisor(
        lifecycle: EstablishedRecipient<BackoffLifecycle>,
    ) -> BackoffSupervisor {
        let roles = OrderedRoles::single(BackoffRole::Primary);
        let delay = RestartRelease::constant(Duration::from_secs(60))
            .expect("60s restart backoff is positive");
        let built = roster::new(
            move |_: &BackoffRole| {
                WorkerSubmission::with_startup(
                    SupervisedWorker {
                        generation: WorkerGeneration(1),
                        initialization: Initialization::Succeeds,
                    }
                    .stop_on_shutdown(),
                    Activation::Ready,
                )
            },
            roles,
            roster::Config {
                startup: StartupLimit::new(1).expect("positive startup limit"),
                recovery: Recovery::permanent(
                    BackoffSource,
                    RecoveryPolicy {
                        strategy: Strategy::OneForOne,
                        limit: RestartLimit::new(3, Duration::from_secs(120)),
                        delay,
                    },
                ),
                failure: FailureReaction::StopSupervisor,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::terminate(),
            },
        )
        .publish_lifecycle(lifecycle)
        .build()
        .unwrap_or_else(|_| panic!("backoff supervisor builds cleanly"));
        StopOnShutdown::new(built)
    }

    const COHOSTED_PIPELINES: usize = 16;

    fn loyalty_hosting() -> AggregateHosting<Loyalty> {
        let capacity = EntityCapacity::new(
            NonZeroUsize::new(2).expect("positive hydration limit"),
            NonZeroUsize::new(8).expect("positive resident limit"),
        )
        .expect("valid loyalty capacity");
        let directory = DirectoryConfig::new(
            NonZeroUsize::new(2).expect("power-of-two shards"),
            NonZeroUsize::new(COHOSTED_PIPELINES).expect("positive waiters"),
        )
        .expect("valid loyalty directory");
        AggregateHosting::new(Loyalty)
            .family(protocol("loyalty"))
            .capacity(capacity)
            .directory(directory)
    }

    async fn assert_cohosted_actor_state(
        keyword: &ActorRef<KeywordActor>,
        audit: &ActorRef<AuditLedger>,
        sink: &ActorRef<ResilientSink>,
        pipelines: usize,
    ) {
        let sum_inputs: u64 = (1..=(pipelines as u64)).sum();
        assert_eq!(
            within(keyword.total()).await.expect("keyword total"),
            sum_inputs
        );
        assert_eq!(
            within(keyword.r#type(pipelines as u64))
                .await
                .expect("raw-ident lookup"),
            Some(pipelines as u64)
        );
        within(keyword.clear_notes())
            .await
            .expect("unit return method succeeds");
        assert_eq!(
            within(keyword.r#type(1)).await.expect("notes cleared"),
            None
        );
        assert_eq!(
            within(sink.total()).await.expect("supervised sink total"),
            sum_inputs * 3
        );
        assert_eq!(within(audit.count()).await.expect("audit count"), pipelines);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cohosted_registration_matrix_drives_singleton_pool_durable_and_supervised_cross_calls()
    {
        const PIPELINES: usize = COHOSTED_PIPELINES;

        let started = "full co-hosted App starts cleanly";
        let mut app = within(App::begin().store(InMemoryStore::new()).open())
            .await
            .expect(started);
        let keyword = within(app.actor(KeywordActor::default()))
            .await
            .expect(started);
        let audit = within(app.actor(AuditLedger::default()))
            .await
            .expect(started);
        let pool = within(app.actor(TransformWorker { multiplier: 3 }.workers(3).backlog(16)))
            .await
            .expect(started);
        let sink = within(
            app.actor(
                ResilientSink::default()
                    .supervise()
                    .restart_limit(3, Duration::from_secs(60)),
            ),
        )
        .await
        .expect(started);
        let vaults = within(app.entity(Vault)).await.expect(started);
        let loyalties = within(app.entity(loyalty_hosting())).await.expect(started);
        let app = within(app.ready()).await.expect(started);

        assert_eq!(
            within(keyword.r#match(0)).await.expect("zero input"),
            Err(MethodRejection::ZeroInput)
        );
        assert_eq!(
            within(keyword.r#type(42)).await.expect("missing note"),
            None
        );

        let barrier = Arc::new(Barrier::new(PIPELINES));
        let tasks: Vec<_> = (1..=(PIPELINES as u64))
            .map(|index| {
                let keyword = keyword.clone();
                let audit = audit.clone();
                let pool = pool.clone();
                let sink = sink.clone();
                let vault = vaults.get("shared-account");
                let loyalty = loyalties.get("shared-account");
                let barrier = Arc::clone(&barrier);
                tokio::spawn(async move {
                    barrier.wait().await;
                    let matched = keyword
                        .r#match(index)
                        .await
                        .expect("keyword actor answers")
                        .expect("non-zero input accepted");
                    assert!(matched >= index);
                    let scaled = pool.scale(index).await.expect("pool scales value");
                    assert_eq!(scaled, index * 3);
                    assert!(matches!(
                        vault.handle(Credit(scaled)).await.expect("vault credits"),
                        Decision::Changed(_)
                    ));
                    assert!(matches!(
                        loyalty.handle(Earn(index)).await.expect("loyalty earns"),
                        Decision::Changed(_)
                    ));
                    sink.record(scaled).await.expect("supervised sink records");
                    audit.append().await.expect("audit ledger appends");
                })
            })
            .collect();
        for task in tasks {
            within(task).await.expect("pipeline task joins cleanly");
        }

        let sum_inputs: u64 = (1..=(PIPELINES as u64)).sum();
        assert_cohosted_actor_state(&keyword, &audit, &sink, PIPELINES).await;
        assert_eq!(
            within(vaults.get("shared-account").state())
                .await
                .expect("vault final state"),
            VaultBalance(sum_inputs * 3)
        );
        assert_eq!(
            within(loyalties.get("shared-account").state())
                .await
                .expect("loyalty final state isolated from vault under same ID"),
            LoyaltyPoints(sum_inputs)
        );

        let report = retired_clean(app).await;
        assert_eq!(report.actors().len(), 5);
        assert_eq!(report.families().len(), 2);
        assert!(report.families()[0].evidence::<Vault>().is_some());
        assert!(report.families()[1].evidence::<Loyalty>().is_some());
        assert_eq!(
            report.assessment().retirement(),
            RetirementAssessment::Established
        );
        assert_eq!(
            report.assessment().failures(),
            ActorFailureAssessment::NoFailuresFound
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_entity_ref_futures_mid_commit_and_while_queued_preserves_entity_health() {
        let (holding_store, raw_store, arrived, release) = HoldingStore::new(b"alice");
        let mut app = within(
            App::begin()
                .mailbox_capacity(MailboxCapacity::new(1).expect("minimum capacity 1 is valid"))
                .store(holding_store)
                .open(),
        )
        .await
        .expect("durable holding app starts");
        let vaults = within(app.entity(Vault))
            .await
            .expect("durable holding app starts");
        let app = within(app.ready())
            .await
            .expect("durable holding app starts");
        let alice = vaults.get("alice");

        // Start commit #1 and wait until HoldingStore confirms it is mid-commit.
        let mut mid_commit = Box::pin(alice.handle(Credit(10)));
        let arrived_permit = within(async {
            tokio::select! {
                _ = &mut mid_commit => panic!("held commit must not resolve before release"),
                permit = arrived.acquire() => permit.expect("arrival semaphore open"),
            }
        })
        .await;
        arrived_permit.forget();

        // Issue a command ID upfront so queued_write enters the entity queue immediately on poll.
        let second_id = within(alice.issue_command_id())
            .await
            .expect("issue command id for queued write");
        let mut queued_write = Box::pin(alice.handle_with_id(second_id, b"w2", Credit(20)));
        let queued_write_poll = poll_once(&mut queued_write).await;
        assert!(queued_write_poll.is_pending());

        let mut queued_read = Box::pin(alice.state());
        let queued_read_poll = poll_once(&mut queued_read).await;
        assert!(queued_read_poll.is_pending());

        // Drop both the queued write and the mid-commit future before releasing the store gate.
        drop(queued_write);
        drop(mid_commit);
        release.add_permits(1);

        // The remaining queued read and a fresh command must both succeed with consistent state.
        let observed = within(queued_read)
            .await
            .expect("remaining queued read settles cleanly");
        assert!(
            observed == VaultBalance(10) || observed == VaultBalance(30),
            "observed state must reflect committed writes cleanly, got {observed:?}"
        );
        let follow_up = within(alice.handle(Credit(5)))
            .await
            .expect("subsequent command on same EntityRef succeeds");
        assert_eq!(follow_up, Decision::Changed(VaultBalance(observed.0 + 5)));

        let stored_events: Vec<u64> = raw_store
            .read_stream(&StreamKey::from_slice(b"alice"), Version::INITIAL)
            .await
            .expect("read stored stream")
            .map(|event| event.expect("valid event").version().as_u64())
            .collect()
            .await;
        let expected_events = if observed == VaultBalance(30) { 3 } else { 2 };
        assert_eq!(
            stored_events.len(),
            expected_events,
            "persisted event count must match committed balance ({observed:?}), got {stored_events:?}"
        );
        assert!(
            stored_events.windows(2).all(|pair| pair[0] < pair[1]),
            "persisted event versions must be strictly monotonic, got {stored_events:?}"
        );
        let report = retired_clean(app).await;
        assert_eq!(report.families().len(), 1);
        assert!(report.families()[0].evidence::<Vault>().is_some());
        assert_eq!(
            report.assessment().retirement(),
            RetirementAssessment::Established
        );
        assert_eq!(
            report.assessment().failures(),
            ActorFailureAssessment::NoFailuresFound
        );
    }

    async fn arm_backoff_supervisor(app: &mut RunningApp) {
        let mut lifecycle = app
            .external::<BackoffLifecycle>()
            .expect("lifecycle observer mailbox");
        let supervisor_endpoint =
            within(app.launch(build_backoff_supervisor(lifecycle.recipient())))
                .await
                .expect("backoff supervisor launches");
        let started_event = within(reply(&mut lifecycle)).await;
        assert!(
            matches!(
                started_event.event(),
                FixedLifecycleEvent::Started {
                    role: BackoffRole::Primary,
                    ..
                }
            ),
            "expected backoff worker start event"
        );
        let mut cap_box = app
            .external::<Inbox<CapabilityResult<BackoffRole, SupervisedWorker>>>()
            .expect("capability reply box");
        admit(
            &cap_box,
            &supervisor_endpoint.established_recipient(),
            FixedCommand::capability(BackoffRole::Primary, cap_box.recipient()),
        )
        .await;
        let CapabilityResult::Ready { proxy, .. } = within(reply(&mut cap_box)).await else {
            panic!("backoff supervisor member must be ready");
        };
        admit(&cap_box, &proxy, WorkerCommand::Fail).await;
        within(async {
            loop {
                admit(
                    &cap_box,
                    &supervisor_endpoint.established_recipient(),
                    FixedCommand::capability(BackoffRole::Primary, cap_box.recipient()),
                )
                .await;
                if matches!(
                    reply(&mut cap_box).await,
                    CapabilityResult::Unavailable {
                        phase: UnavailablePhase::Recovering,
                        ..
                    }
                ) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
    }

    async fn assert_post_shutdown_refusals(
        sink: &ActorRef<ResilientSink>,
        pool: &ActorRef<SelectiveGate>,
        entity_three: &bombay::durable::EntityRef<Vault>,
    ) {
        assert!(matches!(
            within(sink.total()).await,
            Err(LocalCallError::Closed)
        ));
        assert!(matches!(
            within(pool.ping(1)).await,
            Err(LocalCallError::Closed)
        ));
        let post_state = within(entity_three.state())
            .await
            .expect_err("lingering EntityRef::state must be refused post-shutdown");
        assert!(
            matches!(post_state, EntityError::Refused(Refusal::Shutdown)),
            "expected Refusal::Shutdown on lingering state(), got {post_state:?}"
        );
        let post_handle = within(entity_three.handle(Credit(1)))
            .await
            .expect_err("lingering EntityRef::handle must be refused post-shutdown");
        assert!(
            matches!(post_handle, EntityError::Refused(Refusal::Shutdown)),
            "expected Refusal::Shutdown on lingering handle(), got {post_handle:?}"
        );
    }

    fn spawn_entity_churn(
        refs: [bombay::durable::EntityRef<Vault>; 3],
        churn_stop: Arc<AtomicBool>,
        churn_commits: Arc<AtomicU64>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut turn = 0_usize;
            while !churn_stop.load(Ordering::Relaxed) {
                let current = &refs[turn % refs.len()];
                match current.handle(Credit(1)).await {
                    Ok(_) => {
                        churn_commits.fetch_add(1, Ordering::Relaxed);
                        let _passivated = current.passivate();
                        let _retired = current.retire().await;
                    }
                    Err(EntityError::Refused(Refusal::Shutdown)) => break,
                    Err(_) => {
                        let _retired = refs[(turn + 2) % refs.len()].retire().await;
                    }
                }
                turn += 1;
            }
        })
    }

    fn spawn_sink_contender(
        sink: ActorRef<ResilientSink>,
        churn_stop: Arc<AtomicBool>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            while !churn_stop.load(Ordering::Relaxed) {
                match sink.record(1).await {
                    Ok(_) => tokio::task::yield_now().await,
                    Err(
                        LocalCallError::Closed
                        | LocalCallError::Unread
                        | LocalCallError::Unanswered,
                    ) => break,
                    Err(other) => panic!("unexpected supervised error: {other:?}"),
                }
            }
        })
    }

    async fn verify_resident_capacity_one(
        entity_one: &bombay::durable::EntityRef<Vault>,
        entity_two: &bombay::durable::EntityRef<Vault>,
    ) {
        assert_eq!(
            within(entity_one.handle(Credit(1)))
                .await
                .expect("e1 activates in resident slot 1"),
            Decision::Changed(VaultBalance(1))
        );
        let at_capacity = within(entity_two.handle(Credit(1)))
            .await
            .expect_err("e2 must observe resident capacity 1 while e1 is active");
        assert!(matches!(at_capacity, EntityError::Refused(_)));
        within(entity_one.retire()).await.expect("retire e1");
        assert_eq!(
            within(entity_two.handle(Credit(2)))
                .await
                .expect("e2 activates after e1 retired"),
            Decision::Changed(VaultBalance(2))
        );
    }

    async fn hold_two_pool_workers(
        pool: &ActorRef<SelectiveGate>,
        entered: &mut super::AsyncReceiver<u32>,
    ) -> [tokio::task::JoinHandle<Result<u32, LocalCallError>>; 2] {
        let first_pool = pool.clone();
        let second_pool = pool.clone();
        let held = [
            tokio::spawn(async move { first_pool.pass(1).await }),
            tokio::spawn(async move { second_pool.pass(2).await }),
        ];
        within(entered.recv()).await.expect("pool worker 1 held");
        within(entered.recv()).await.expect("pool worker 2 held");
        held
    }

    async fn assert_backlog_full(pool: &ActorRef<SelectiveGate>) {
        let backlog_full = within(pool.ping(99)).await.expect_err(
            "5th call must be refused once both workers are held and 2-slot backlog is full",
        );
        assert!(
            matches!(
                backlog_full,
                LocalCallError::Refused(AdmissionRejection::BacklogFull)
            ),
            "expected BacklogFull on 5th pool call, got {backlog_full:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shutdown_under_live_contention_retires_pool_backoff_supervisor_churning_entities_and_refuses_lingering_handles()
     {
        let GateFixture {
            actor: pool_gate,
            mut entered,
            release,
        } = gate_fixture(16);
        let tiny_capacity = EntityCapacity::new(
            NonZeroUsize::new(1).expect("single hydration"),
            NonZeroUsize::new(1).expect("single resident"),
        )
        .expect("1x1 entity capacity")
        .with_retention(ResidentRetention::RefuseWhenFull);

        let mut app = within(
            App::begin()
                .mailbox_capacity(MailboxCapacity::new(1).expect("minimum capacity 1 is valid"))
                .store(InMemoryStore::new())
                .open(),
        )
        .await
        .expect("contention app starts");
        let pool = within(app.actor(pool_gate.workers(2).backlog(2)))
            .await
            .expect("contention app starts");
        let sink = within(app.actor(ResilientSink::default().supervise()))
            .await
            .expect("contention app starts");
        let vaults = within(app.entity(Vault.capacity(tiny_capacity)))
            .await
            .expect("contention app starts");
        let mut app = within(app.ready()).await.expect("contention app starts");

        arm_backoff_supervisor(&mut app).await;

        let entity_one = vaults.get("e1");
        let entity_two = vaults.get("e2");
        let entity_three = vaults.get("e3");

        let held = hold_two_pool_workers(&pool, &mut entered).await;
        // Admitting queued calls 3 and 4 sequentially with `poll_once` places both
        // `Submit` commands into the pool's FIFO mailbox ahead of the 5th probe,
        // so `pool.ping(99)` is deterministically refused with `BacklogFull` once
        // both workers are held and both backlog slots hold calls 3 and 4.
        let mut queued_three = Box::pin(pool.pass(3));
        let queued_three_poll = poll_once(&mut queued_three).await;
        assert!(queued_three_poll.is_pending());
        let mut queued_four = Box::pin(pool.pass(4));
        let queued_four_poll = poll_once(&mut queued_four).await;
        assert!(queued_four_poll.is_pending());
        assert_backlog_full(&pool).await;

        verify_resident_capacity_one(&entity_one, &entity_two).await;

        let churn_stop = Arc::new(AtomicBool::new(false));
        let churn_commits = Arc::new(AtomicU64::new(0));
        let churn_task = spawn_entity_churn(
            [vaults.get("e1"), vaults.get("e2"), vaults.get("e3")],
            Arc::clone(&churn_stop),
            Arc::clone(&churn_commits),
        );
        let external_sink_task = spawn_sink_contender(sink.clone(), Arc::clone(&churn_stop));
        within(async {
            while churn_commits.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await;

        // Drive shutdown concurrently while both pool workers remain held.
        // Observing both queued calls returned with PoolShutdown proves
        // FifoPool entered shutdown while workers [1, 2] were still held and
        // [3, 4] were still queued in the backlog.
        let shutdown_task = tokio::spawn(async move { app.shutdown_with_report().await });
        for pending in [queued_three, queued_four] {
            let outcome = within(pending).await;
            assert!(
                matches!(
                    outcome,
                    Err(LocalCallError::Returned(QueuedReturnReason::PoolShutdown))
                ),
                "queued call must be returned with PoolShutdown while workers are still held, got {outcome:?}"
            );
        }
        assert!(
            !shutdown_task.is_finished(),
            "shutdown must still wait for the two held pool workers"
        );
        for _ in 0..2 {
            release
                .try_send(())
                .expect("release exactly the two held pool workers");
        }
        let report = within(shutdown_task)
            .await
            .expect("shutdown task joins")
            .expect("shutdown joins every actor and family within bound");
        churn_stop.store(true, Ordering::Relaxed);

        assert_eq!(report.actors().len(), 4);
        assert_eq!(report.families().len(), 1);
        assert!(report.families()[0].evidence::<Vault>().is_some());
        assert_eq!(
            report.assessment().retirement(),
            RetirementAssessment::Established
        );
        for (expected, task) in [1, 2].into_iter().zip(held) {
            let outcome = within(task).await.expect("held pool task joins");
            assert_eq!(
                outcome.expect("held pool worker completes after release"),
                expected
            );
        }
        within(churn_task).await.expect("entity churn task joins");
        within(external_sink_task)
            .await
            .expect("external sink task joins");
        assert_post_shutdown_refusals(&sink, &pool, &entity_three).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(
        clippy::too_many_lines,
        reason = "keep the complete test scenario and its assertions together"
    )]
    async fn partial_startup_refusal_with_durable_family_retires_all_started_registrations() {
        let drop_order = DropOrder::default();
        let mut app = within(App::begin().store(InMemoryStore::new()).open())
            .await
            .expect("the application opens");
        within(app.actor(TrackedSingleton {
            log: Arc::clone(&drop_order),
            _liveness: Arc::new(()),
        }))
        .await
        .expect("the earlier registrations start");
        within(
            app.actor(
                TrackedPoolMember::template(Arc::clone(&drop_order), Arc::new(())).workers(2),
            ),
        )
        .await
        .expect("the earlier registrations start");
        within(
            app.actor(
                TrackedSupervisedMember {
                    log: Arc::clone(&drop_order),
                    _liveness: Arc::new(()),
                }
                .supervise(),
            ),
        )
        .await
        .expect("the earlier registrations start");
        within(app.entity(Vault))
            .await
            .expect("the earlier registrations start");
        let refused_scope = within(app.entity(Loyalty))
            .await
            .expect_err("an unisolated second aggregate is refused before it starts");
        let StartupError::SharedStreamSpace {
            first,
            second,
            started,
        } = refused_scope
        else {
            panic!("expected SharedStreamSpace, got {refused_scope:?}");
        };
        assert_eq!(first, type_name::<Vault>());
        assert_eq!(second, type_name::<Loyalty>());
        // The singleton, both pool workers, the supervised member and the first family had
        // started before the aggregate that was refused, and have retired.
        assert_eq!(started.actors().len(), 4);
        assert_eq!(started.families().len(), 1);
        assert!(started.families()[0].evidence::<Vault>().is_some());
        assert_reverse_rollback_order(&drop_order);

        let drop_order = DropOrder::default();
        let singleton_live = Arc::new(());
        let pool_live = Arc::new(());
        let supervised_live = Arc::new(());
        let mut app = within(App::begin().store(InMemoryStore::new()).open())
            .await
            .expect("the application opens");
        within(app.actor(TrackedSingleton {
            log: Arc::clone(&drop_order),
            _liveness: Arc::clone(&singleton_live),
        }))
        .await
        .expect("the earlier registrations start");
        within(app.actor(
            TrackedPoolMember::template(Arc::clone(&drop_order), Arc::clone(&pool_live)).workers(2),
        ))
        .await
        .expect("the earlier registrations start");
        within(
            app.actor(
                TrackedSupervisedMember {
                    log: Arc::clone(&drop_order),
                    _liveness: Arc::clone(&supervised_live),
                }
                .supervise(),
            ),
        )
        .await
        .expect("the earlier registrations start");
        within(app.entity(Vault))
            .await
            .expect("the earlier registrations start");
        let refused_start = within(app.actor(InitRefuser.stop_on_shutdown()))
            .await
            .expect_err("5th registration refuses init after actors and durable family started");
        let StartupError::Actor {
            actor,
            phase,
            started,
            ..
        } = refused_start
        else {
            panic!("expected StartupError::Actor, got {refused_start:?}");
        };
        assert_eq!(actor, type_name::<StopOnShutdown<InitRefuser>>());
        assert_eq!(phase, LaunchPhase::InitializationRejected);
        assert_eq!(started.actors().len(), 4);
        assert_eq!(started.families().len(), 1);
        assert!(started.families()[0].evidence::<Vault>().is_some());
        assert_eq!(
            started.assessment().retirement(),
            RetirementAssessment::Established
        );
        assert_eq!(
            started.assessment().failures(),
            ActorFailureAssessment::NoFailuresFound
        );
        assert_eq!(Arc::strong_count(&singleton_live), 1);
        assert_eq!(Arc::strong_count(&pool_live), 1);
        assert_eq!(Arc::strong_count(&supervised_live), 1);
        assert_reverse_rollback_order(&drop_order);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn partial_startup_stopped_supervisor_retires_durable_family_and_earlier_registrations() {
        let drop_order = DropOrder::default();
        let singleton_live = Arc::new(());
        let pool_live = Arc::new(());
        let supervised_live = Arc::new(());
        let mut app = within(App::begin().store(InMemoryStore::new()).open())
            .await
            .expect("the application opens");
        within(app.actor(TrackedSingleton {
            log: Arc::clone(&drop_order),
            _liveness: Arc::clone(&singleton_live),
        }))
        .await
        .expect("the earlier registrations start");
        within(app.actor(
            TrackedPoolMember::template(Arc::clone(&drop_order), Arc::clone(&pool_live)).workers(2),
        ))
        .await
        .expect("the earlier registrations start");
        within(
            app.actor(
                TrackedSupervisedMember {
                    log: Arc::clone(&drop_order),
                    _liveness: Arc::clone(&supervised_live),
                }
                .supervise(),
            ),
        )
        .await
        .expect("the earlier registrations start");
        within(app.entity(Vault))
            .await
            .expect("the earlier registrations start");
        let refused_stopped = within(
            app.actor(
                UnstartableSupervised
                    .supervise()
                    .restart_limit(0, Duration::from_secs(60)),
            ),
        )
        .await
        .expect_err("unstartable supervised #5 stops after durable family started");
        let StartupError::Stopped { actor, started } = refused_stopped else {
            panic!("expected StartupError::Stopped, got {refused_stopped:?}");
        };
        assert_eq!(actor, type_name::<UnstartableSupervised>());
        assert_eq!(started.actors().len(), 5);
        assert_eq!(started.families().len(), 1);
        assert!(started.families()[0].evidence::<Vault>().is_some());
        assert_eq!(
            started.assessment().retirement(),
            RetirementAssessment::Established
        );
        assert_eq!(Arc::strong_count(&singleton_live), 1);
        assert_eq!(Arc::strong_count(&pool_live), 1);
        assert_eq!(Arc::strong_count(&supervised_live), 1);
        assert_reverse_rollback_order(&drop_order);
    }
}
