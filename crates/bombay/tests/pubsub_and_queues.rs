//! Laws of `App::pubsub` and of what stands between a caller and its actor:
//! call lanes, stashes, pool waiting limits, fair turns, batches and rates.

mod application_support;

use core::iter::repeat_n;
use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use core::time::Duration;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use application_support::{poll_once, within};
use bombay::pool::queue::QueuedReturnReason;
#[cfg(feature = "remote")]
use bombay::ports::identity::{CallerSession, OperationPermission, RuntimeSessionId};
use bombay::prelude::*;
use bombay::{
    Batch, LocalClient, MessageOf, MethodActor, PubSubError, PubSubLimits, Publication, Published,
    SlowSubscriber, UnstashedCalls,
};
use parking_lot::Mutex;
use tokio::join;
use tokio::sync::Semaphore;
use tokio::time::sleep;

fn count(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("a law counts at least one")
}

/// Keeps one turn open until the law releases it.
#[derive(Clone)]
struct TurnGate {
    entered: Arc<Semaphore>,
    release: Arc<Semaphore>,
}

impl TurnGate {
    fn closed() -> Self {
        Self {
            entered: Arc::new(Semaphore::new(0)),
            release: Arc::new(Semaphore::new(0)),
        }
    }

    /// The await a held turn is in.
    fn pass(&self) -> impl Future<Output = ()> + Send + 'static {
        let Self { entered, release } = self.clone();
        async move {
            entered.add_permits(1);
            release
                .acquire()
                .await
                .expect("the gate stays open for the test")
                .forget();
        }
    }

    /// Wait until the turn is held.
    async fn held(&self) {
        within(self.entered.acquire())
            .await
            .expect("the gate stays open for the test")
            .forget();
    }

    fn open(&self) {
        self.release.add_permits(1);
    }
}

// =============================================================================
// Publish and Subscribe
// =============================================================================

fn numbered(topic: &'static str, ordinal: u64, value: u32) -> Publication<&'static str, u32> {
    Publication {
        topic,
        ordinal: NonZeroU64::new(ordinal).expect("ordinals start at one"),
        value,
    }
}

async fn offered(hub: &PubSubRef<&'static str, u32>, topic: &'static str, value: u32) -> usize {
    match within(hub.publish(topic, value)).await {
        Ok(Published::Offered { subscribers, .. }) => subscribers.get(),
        Ok(Published::NoSubscribers) => 0,
        Err(refused) => panic!("the hub publishes: {refused}"),
    }
}

#[tokio::test]
async fn a_slow_subscriber_is_evicted_alone() {
    let limits = PubSubLimits {
        slow_subscriber: SlowSubscriber::EvictAfter(NonZeroU32::MIN),
        ..PubSubLimits::standard()
    };
    let mut app = App::begin().open().await.expect("the application starts");
    let hub = app
        .pubsub(PubSubHosting::<&'static str, u32>::new(limits))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let mut slow = hub.subscribe("jobs", count(2)).await.expect("subscribed");
    let mut fast = hub.subscribe("jobs", count(8)).await.expect("subscribed");
    let mut other = hub.subscribe("news", count(2)).await.expect("subscribed");

    let mut subscribers = Vec::new();
    for value in 1..=4 {
        subscribers.push(offered(&hub, "jobs", value).await);
    }
    // The third value misses the slow subscriber, so the fourth finds one.
    assert_eq!(subscribers, [2, 2, 2, 1]);
    assert_eq!(offered(&hub, "news", 9).await, 1);

    // The evicted subscriber still reads what it was given.
    assert_eq!(within(slow.recv()).await, Some(numbered("jobs", 1, 1)));
    assert_eq!(within(slow.recv()).await, Some(numbered("jobs", 2, 2)));
    assert_eq!(within(slow.recv()).await, None);
    for value in 1..=4 {
        let expected = Some(numbered("jobs", u64::from(value), value));
        assert_eq!(within(fast.recv()).await, expected);
    }
    assert_eq!(within(other.recv()).await, Some(numbered("news", 1, 9)));
    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn dropping_a_subscription_unsubscribes() {
    let mut app = App::begin().open().await.expect("the application starts");
    let hub = app
        .pubsub(PubSubHosting::<&'static str, u32>::default())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    assert_eq!(offered(&hub, "jobs", 0).await, 0);
    let first = hub.subscribe("jobs", count(2)).await.expect("subscribed");
    let second = hub.subscribe("jobs", count(2)).await.expect("subscribed");
    assert_eq!(offered(&hub, "jobs", 1).await, 2);
    drop(first);
    assert_eq!(offered(&hub, "jobs", 2).await, 1);
    drop(second);
    let nobody = hub.publish("jobs", 3).await;
    assert!(matches!(nobody, Ok(Published::NoSubscribers)));
    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn shutdown_ends_every_subscription_after_its_last_value() {
    let mut app = App::begin().open().await.expect("the application starts");
    let hub = app
        .pubsub(PubSubHosting::<&'static str, u32>::default())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let mut unread = hub.subscribe("jobs", count(2)).await.expect("subscribed");
    let mut idle = hub.subscribe("news", count(2)).await.expect("subscribed");
    assert_eq!(offered(&hub, "jobs", 7).await, 1);

    let (waited, stopped) = join!(within(idle.recv()), app.shutdown());
    stopped.expect("the application retires");
    assert_eq!(waited, None);
    assert_eq!(within(unread.recv()).await, Some(numbered("jobs", 1, 7)));
    assert_eq!(within(unread.recv()).await, None);
    assert!(matches!(
        within(hub.publish("jobs", 8)).await,
        Err(PubSubError::Stopped)
    ));
    assert!(matches!(
        within(hub.subscribe("jobs", count(2))).await,
        Err(PubSubError::Stopped)
    ));
}

// =============================================================================
// Call Lanes
// =============================================================================

struct Breaker {
    gate: TurnGate,
    log: Vec<&'static str>,
}

#[bombay::actor]
impl Breaker {
    fn hold(&mut self, reply: ReplyHandle<()>) -> Answer {
        reply.respond_async(self.gate.pass())
    }

    fn record(&mut self) {
        self.log.push("normal");
    }

    #[bombay(priority = "high")]
    fn trip(&mut self) {
        self.log.push("high");
    }

    fn log(&self) -> Vec<&'static str> {
        self.log.clone()
    }
}

/// Queue calls while a turn is held, release it, and answer the order in
/// which they ran.
async fn ran_behind_a_held_turn(queue: impl FnOnce(&ActorRef<Breaker>)) -> Vec<&'static str> {
    let gate = TurnGate::closed();
    let mut app = App::begin().open().await.expect("the application starts");
    let breaker = app
        .actor(Breaker {
            gate: gate.clone(),
            log: Vec::new(),
        })
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let (held, log) = join!(breaker.hold(), async {
        gate.held().await;
        queue(&breaker);
        let mut log = Box::pin(breaker.log());
        assert!(poll_once(&mut log).await.is_pending());
        gate.open();
        within(log).await
    });
    assert!(matches!(held, Ok(())));
    app.shutdown().await.expect("the application retires");
    log.expect("the log is read after every queued call")
}

#[tokio::test]
async fn high_call_overtakes_queued_normal_calls() {
    let ran = ran_behind_a_held_turn(|breaker| {
        for _call in 0..100 {
            calls::try_tell(breaker).record().expect("queued");
        }
        calls::try_tell(breaker).trip().expect("queued");
    })
    .await;
    let expected: Vec<_> = ["high"]
        .into_iter()
        .chain(repeat_n("normal", 100))
        .collect();
    assert_eq!(ran, expected);
}

#[tokio::test]
async fn normal_calls_are_not_starved() {
    let ran = ran_behind_a_held_turn(|breaker| {
        for _call in 0..40 {
            calls::try_tell(breaker).trip().expect("queued");
        }
        calls::try_tell(breaker).record().expect("queued");
    })
    .await;
    // Eight high calls, the waiting normal one, eight more, and then the
    // normal call that read this log.
    let expected: Vec<_> = repeat_n("high", 8)
        .chain(["normal"])
        .chain(repeat_n("high", 8))
        .collect();
    assert_eq!(ran, expected);
}

// =============================================================================
// Calls Held until the Actor Is Ready
// =============================================================================

#[derive(Default)]
struct Session {
    open: bool,
    log: Vec<&'static str>,
}

#[bombay::actor]
#[bombay(stash_unless = Self::is_open, stash_limit = 2)]
impl Session {
    const fn is_open(&self) -> bool {
        self.open
    }

    #[bombay(unstash_all)]
    fn open(&mut self) {
        self.open = true;
        self.log.push("open");
    }

    fn close(&mut self) {
        self.open = false;
    }

    fn push(&mut self, frame: &'static str) -> usize {
        self.log.push(frame);
        self.log.len()
    }

    fn log(&self) -> Vec<&'static str> {
        self.log.clone()
    }
}

#[tokio::test]
async fn calls_before_open_run_after_open_in_arrival_order() {
    let mut app = App::begin().open().await.expect("the application starts");
    let session = app
        .actor(Session::default())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let (first, second, opened, third) = join!(
        session.push("first"),
        session.push("second"),
        session.open(),
        session.push("third"),
    );
    assert!(matches!(opened, Ok(())));
    assert_eq!([first, second, third].map(Result::ok), [2, 3, 4].map(Some));
    assert_eq!(
        session.log().await.expect("an open session answers"),
        ["open", "first", "second", "third"]
    );

    // The predicate is asked for each call, so a closed session holds again.
    session.close().await.expect("an open session answers");
    let mut held = Box::pin(session.push("fourth"));
    assert!(poll_once(&mut held).await.is_pending());
    session.open().await.expect("opening is never held");
    assert_eq!(within(held).await.ok(), Some(6));
    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn predicate_true_delivers_without_stashing() {
    let mut app = App::begin().open().await.expect("the application starts");
    let session = app
        .actor(Session {
            open: true,
            log: Vec::new(),
        })
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    // More calls than the stash holds, and nothing ever releases it.
    let ran = within(async {
        join!(
            session.push("a"),
            session.push("b"),
            session.push("c"),
            session.push("d"),
        )
    })
    .await;
    assert_eq!(
        [ran.0, ran.1, ran.2, ran.3].map(Result::ok),
        [1, 2, 3, 4].map(Some)
    );
    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn full_stash_refuses_with_stash_full() {
    let mut app = App::begin().open().await.expect("the application starts");
    let session = app
        .actor(Session::default())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let (first, second, refused) = join!(session.push("first"), session.push("second"), async {
        let refused = within(session.push("third")).await;
        session.open().await.expect("opening is never held");
        refused
    });
    let refused = refused.expect_err("the stash holds two calls");
    assert!(matches!(refused, LocalCallError::StashFull));
    assert!(refused.is_overloaded());
    assert_eq!([first, second].map(Result::ok), [2, 3].map(Some));
    assert_eq!(
        session.log().await.expect("an open session answers"),
        ["open", "first", "second"]
    );
    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn shutdown_settles_stashed_calls_as_unread() {
    let mut app = App::begin().open().await.expect("the application starts");
    let session = app
        .actor(Session::default())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let (first, second, stopped) = within(async {
        join!(session.push("first"), session.push("second"), async {
            // The refused call proves that the two before it are held.
            let refused = session.push("third").await;
            assert!(matches!(refused, Err(LocalCallError::StashFull)));
            app.shutdown().await
        })
    })
    .await;
    assert!(matches!(first, Err(LocalCallError::Unread)));
    assert!(matches!(second, Err(LocalCallError::Unread)));
    stopped.expect("the application retires");
}

/// Opens only for the right key, which each attempt tells it.
#[derive(Default)]
struct Vault {
    open: bool,
    attempts: usize,
    stored: Vec<&'static str>,
}

#[bombay::actor]
#[bombay(stash_unless = Self::is_open)]
impl Vault {
    const fn is_open(&self) -> bool {
        self.open
    }

    #[bombay(unstash_all)]
    const fn try_open(&mut self, ok: bool) -> Result<(), &'static str> {
        self.attempts += 1;
        self.open = ok;
        if ok { Ok(()) } else { Err("wrong key") }
    }

    fn store(&mut self, item: &'static str) -> usize {
        self.stored.push(item);
        self.stored.len()
    }

    #[bombay(bypass_stash)]
    fn inspect(&self) -> (usize, Vec<&'static str>) {
        (self.attempts, self.stored.clone())
    }
}

#[tokio::test]
async fn a_bypassing_call_runs_while_closed_and_releases_nothing() {
    let mut app = App::begin().open().await.expect("the application starts");
    let vault = app
        .actor(Vault::default())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let mut held = Box::pin(vault.store("ring"));
    assert!(poll_once(&mut held).await.is_pending());
    assert_eq!(within(vault.inspect()).await.ok(), Some((0, Vec::new())));
    assert!(poll_once(&mut held).await.is_pending());

    let opened = within(vault.try_open(true)).await;
    assert!(matches!(opened, Ok(Ok(()))));
    assert_eq!(within(held).await.ok(), Some(1));
    assert_eq!(within(vault.inspect()).await.ok(), Some((1, vec!["ring"])));
    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn a_failed_opening_leaves_every_held_call_in_its_place() {
    let mut app = App::begin().open().await.expect("the application starts");
    let vault = app
        .actor(Vault::default())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let mut first = Box::pin(vault.store("ring"));
    let mut second = Box::pin(vault.store("deed"));
    assert!(poll_once(&mut first).await.is_pending());
    assert!(poll_once(&mut second).await.is_pending());

    for attempt in 1..=2 {
        let refused = within(vault.try_open(false)).await;
        assert!(matches!(refused, Ok(Err("wrong key"))));
        assert_eq!(
            within(vault.inspect()).await.ok(),
            Some((attempt, Vec::new()))
        );
        assert!(poll_once(&mut first).await.is_pending());
        assert!(poll_once(&mut second).await.is_pending());
    }

    let opened = within(vault.try_open(true)).await;
    assert!(matches!(opened, Ok(Ok(()))));
    assert_eq!(within(first).await.ok(), Some(1));
    assert_eq!(within(second).await.ok(), Some(2));
    assert_eq!(
        within(vault.inspect()).await.ok(),
        Some((3, vec!["ring", "deed"]))
    );
    app.shutdown().await.expect("the application retires");
}

// =============================================================================
// Pool Waiting Limit
// =============================================================================

#[derive(Clone)]
struct Press {
    gate: TurnGate,
    printed: u64,
}

impl Press {
    fn new() -> (Self, TurnGate) {
        let gate = TurnGate::closed();
        let press = Self {
            gate: gate.clone(),
            printed: 0,
        };
        (press, gate)
    }
}

#[bombay::actor]
impl Press {
    fn hold(&mut self, reply: ReplyHandle<()>) -> Answer {
        reply.respond_async(self.gate.pass())
    }

    fn print(&mut self) -> u64 {
        self.printed += 1;
        self.printed
    }
}

#[tokio::test]
async fn a_call_waiting_past_its_limit_returns_as_overloaded() {
    let (press, gate) = Press::new();
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(press.workers(1).max_queue_dwell(Duration::from_millis(50)))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let (held, returned) = join!(pool.hold(), async {
        gate.held().await;
        // The only worker stays busy until this call has come back.
        let returned = within(pool.print()).await;
        gate.open();
        returned
    });
    assert!(matches!(held, Ok(())), "a running call has no limit");
    let returned = returned.expect_err("no worker was free in time");
    assert!(matches!(
        returned,
        LocalCallError::Returned(QueuedReturnReason::DwellExceeded)
    ));
    assert!(returned.is_overloaded());
    let printed = within(async {
        loop {
            if let Ok(printed) = pool.print().await {
                break printed;
            }
        }
    })
    .await;
    assert_eq!(printed, 1, "the returned call never ran");
    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn a_zero_waiting_limit_is_refused_at_startup() {
    let (press, _gate) = Press::new();
    let mut app = App::begin().open().await.expect("the application opens");
    let refused = app
        .actor(press.workers(1).max_queue_dwell(Duration::ZERO))
        .await;
    assert!(matches!(refused, Err(StartupError::ZeroQueueDwell { .. })));
}

// =============================================================================
// Fair Turns
// =============================================================================

enum ScanCall {
    Hold(CallReply<()>),
    Scan { tenant: char, page: u32 },
    Scanned(CallReply<Vec<(char, u32)>>),
}

#[derive(Clone)]
struct Scanner {
    gate: TurnGate,
    scanned: Vec<(char, u32)>,
}

impl RegisteredActor for Scanner {
    type Behavior = StopOnShutdown<MethodActor<Self>>;
    type Client = LocalClient<Self>;

    fn into_behavior(self) -> Self::Behavior {
        MethodActor::new(self).stop_on_shutdown()
    }
}

impl MethodCalls for Scanner {
    type Call = ScanCall;

    fn answer(&mut self, call: ScanCall) -> ActorAnswer<Self> {
        match call {
            ScanCall::Hold(reply) => ReplyHandle::from(reply)
                .respond_async(self.gate.pass())
                .into(),
            ScanCall::Scan { tenant, page } => {
                self.scanned.push((tenant, page));
                ActorAnswer::deferred()
            }
            ScanCall::Scanned(reply) => reply.respond(self.scanned.clone()).into(),
        }
    }
}

impl UnstashedCalls for Scanner {}

const fn tenant(call: &ScanCall) -> Option<char> {
    match call {
        ScanCall::Scan { tenant, .. } => Some(*tenant),
        ScanCall::Hold(_) | ScanCall::Scanned(_) => None,
    }
}

#[tokio::test]
async fn flows_take_turns_and_keep_their_own_order() {
    let gate = TurnGate::closed();
    let scanner = Scanner {
        gate: gate.clone(),
        scanned: Vec::new(),
    };
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(scanner.workers(1).fair_by(tenant))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let queued = [('a', 1), ('a', 2), ('a', 3), ('a', 4), ('b', 1), ('b', 2)];
    let (held, ()) = join!(pool.call_method(ScanCall::Hold), async {
        gate.held().await;
        for (tenant, page) in queued {
            pool.try_send(ScanCall::Scan { tenant, page })
                .expect("the pool has room");
        }
        gate.open();
    });
    assert!(matches!(held, Ok(())));
    let order = within(async {
        loop {
            let seen = pool
                .call_method(ScanCall::Scanned)
                .await
                .expect("the worker answers");
            if seen.len() == queued.len() {
                break seen;
            }
        }
    })
    .await;
    assert_eq!(
        order,
        [('a', 1), ('b', 1), ('a', 2), ('b', 2), ('a', 3), ('a', 4)]
    );
    app.shutdown().await.expect("the application retires");
}

struct PageRange {
    tenant: char,
    first: u32,
}

/// Scans pages for tenants, some of its calls for no tenant at all.
#[derive(Clone)]
struct Archive {
    gate: TurnGate,
    served: Vec<(char, u32)>,
}

#[bombay::actor]
impl Archive {
    const fn owner(range: &PageRange) -> char {
        range.tenant
    }

    fn hold(&mut self, reply: ReplyHandle<()>) -> Answer {
        reply.respond_async(self.gate.pass())
    }

    fn scan(&mut self, page: u32, #[bombay(flow_key)] tenant: char) {
        self.served.push((tenant, page));
    }

    #[bombay(flow_key = Self::owner)]
    fn erase(&mut self, range: PageRange) {
        self.served.push((range.tenant, range.first));
    }

    fn served(&self) -> Vec<(char, u32)> {
        self.served.clone()
    }
}

#[tokio::test]
async fn flow_keys_of_actor_methods_name_whose_turn_it_is() {
    let gate = TurnGate::closed();
    let archive = Archive {
        gate: gate.clone(),
        served: Vec::new(),
    };
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(archive.workers(1).fair())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let (held, served) = join!(pool.hold(), async {
        gate.held().await;
        let queue = calls::try_tell(&pool);
        for page in 1..=3 {
            queue.scan(page, 'a').expect("the pool has room");
        }
        queue
            .erase(PageRange {
                tenant: 'b',
                first: 1,
            })
            .expect("the pool has room");
        queue.scan(2, 'b').expect("the pool has room");
        gate.open();
        within(async {
            loop {
                let served = pool.served().await.expect("the worker answers");
                if served.len() == 5 {
                    break served;
                }
            }
        })
        .await
    });
    assert!(matches!(held, Ok(())));
    assert_eq!(served, [('a', 1), ('b', 1), ('a', 2), ('b', 2), ('a', 3)]);
    app.shutdown().await.expect("the application retires");
}

// =============================================================================
// Batches
// =============================================================================

/// The row whose write takes the rest of its batch down.
const TORN: u64 = 13;

/// Adds each row's batch size to its answer.
#[derive(Clone)]
struct RowWriter;

#[bombay::actor]
impl RowWriter {
    #[bombay(batch)]
    fn write(&mut self, batch: Batch<(), BatchedCall<u64, u64>>) {
        for call in batch.items {
            let row = *call.request();
            assert_ne!(row, TORN, "the store tore this row");
            call.reply(row * 10);
        }
    }
}

#[tokio::test]
async fn a_batch_that_panics_answers_every_row_and_frees_its_partition() {
    let limits = BatchLimits {
        max_items: count(3),
        linger: Some(Duration::from_secs(60)),
        ..BatchLimits::standard()
    };
    let mut app = App::begin().open().await.expect("the application starts");
    let writer = app
        .actor(RowWriter.workers(1).batch_workers(limits))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let (before, torn, after) =
        within(async { join!(writer.write(1), writer.write(TORN), writer.write(2)) }).await;
    assert_eq!(before.ok(), Some(10), "an answer given before the panic");
    assert!(matches!(torn, Err(LocalCallError::Unanswered)));
    assert!(matches!(after, Err(LocalCallError::Unanswered)));

    let next = within(async { join!(writer.write(3), writer.write(4), writer.write(5)) }).await;
    assert_eq!(
        [next.0, next.1, next.2].map(Result::ok),
        [30, 40, 50].map(Some)
    );
    application_support::retired_after_recovery(app).await;
}

/// Commits the rows of one batch together while other clones of it stay free.
#[derive(Clone)]
struct GroupCommit {
    gate: TurnGate,
    running: Arc<AtomicUsize>,
    commits: Arc<Mutex<Vec<Vec<u64>>>>,
}

#[bombay::actor]
impl GroupCommit {
    #[bombay(batch)]
    async fn append(&self, batch: Batch<(), BatchedCall<u64, u64>>) {
        let already_running = self.running.fetch_add(1, Ordering::AcqRel);
        assert_eq!(
            already_running, 0,
            "one batch of a partition runs at a time"
        );
        // A torn row leaves the batch, and its caller learns so, before the
        // others are written.
        let (torn, rows): (Vec<_>, Vec<_>) = batch
            .items
            .into_iter()
            .partition(|row| *row.request() == TORN);
        drop(torn);
        self.gate.pass().await;
        self.commits
            .lock()
            .push(rows.iter().map(|row| *row.request()).collect());
        self.running.fetch_sub(1, Ordering::AcqRel);
        for row in rows {
            let value = *row.request();
            row.reply(value * 10);
        }
    }
}

#[tokio::test]
async fn an_async_batch_holds_its_partition_until_its_write_ends() {
    let limits = BatchLimits {
        max_items: count(3),
        linger: Some(Duration::from_secs(60)),
        ..BatchLimits::standard()
    };
    let gate = TurnGate::closed();
    let commits = Arc::new(Mutex::new(Vec::new()));
    let store = GroupCommit {
        gate: gate.clone(),
        running: Arc::new(AtomicUsize::new(0)),
        commits: Arc::clone(&commits),
    };
    let mut app = App::begin().open().await.expect("the application starts");
    let store = app
        .actor(store.workers(2).batch_workers(limits))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let (written, torn, observed) = within(async {
        join!(
            async { join!(store.append(1), store.append(2)) },
            store.append(TORN),
            async {
                gate.held().await;
                // The second worker is free and this batch is full, yet its
                // partition still writes the first one.
                let mut next =
                    Box::pin(async { join!(store.append(4), store.append(5), store.append(6)) });
                assert!(poll_once(&mut next).await.is_pending());
                sleep(Duration::from_millis(20)).await;
                assert_eq!(gate.entered.available_permits(), 0);
                assert_eq!(*commits.lock(), Vec::<Vec<u64>>::new());
                gate.open();
                let (next, ()) = join!(next, async {
                    gate.held().await;
                    gate.open();
                });
                next
            }
        )
    })
    .await;
    assert_eq!([written.0, written.1].map(Result::ok), [10, 20].map(Some));
    assert!(matches!(torn, Err(LocalCallError::Unanswered)));
    assert_eq!(
        [observed.0, observed.1, observed.2].map(Result::ok),
        [40, 50, 60].map(Some)
    );
    assert_eq!(*commits.lock(), [vec![1, 2], vec![4, 5, 6]]);
    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn a_dropped_batched_call_is_answered_before_its_batch_ends() {
    let gate = TurnGate::closed();
    let store = GroupCommit {
        gate: gate.clone(),
        running: Arc::new(AtomicUsize::new(0)),
        commits: Arc::new(Mutex::new(Vec::new())),
    };
    let limits = BatchLimits {
        max_items: count(2),
        linger: Some(Duration::from_secs(60)),
        ..BatchLimits::standard()
    };
    let mut app = App::begin().open().await.expect("the application starts");
    let store = app
        .actor(store.workers(1).batch_workers(limits))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let mut written = Box::pin(store.append(1));
    assert!(poll_once(&mut written).await.is_pending());
    let torn = within(store.append(TORN)).await;
    assert!(matches!(torn, Err(LocalCallError::Unanswered)));
    gate.held().await;
    assert!(
        poll_once(&mut written).await.is_pending(),
        "the write of the batch has not ended"
    );
    gate.open();
    assert_eq!(within(written).await.ok(), Some(10));
    app.shutdown().await.expect("the application retires");
}

// =============================================================================
// Rates
// =============================================================================

/// Every method names a flow, so a flow is the key itself.
#[derive(Clone, Default)]
struct Mailroom {
    sent: Vec<char>,
}

#[bombay::actor]
impl Mailroom {
    const fn reports() -> char {
        '*'
    }

    fn send(&mut self, #[bombay(flow_key)] tenant: char) -> usize {
        self.sent.push(tenant);
        self.sent.len()
    }

    #[bombay(flow_key = Self::reports)]
    const fn sent(&self) -> usize {
        self.sent.len()
    }
}

/// One call per flow within the life of a law.
fn one_call_each() -> RatePolicy {
    RatePolicy::new(NonZeroU32::MIN, Duration::from_secs(3_600)).expect("a representable rate")
}

/// Every flow has a rate of its own, whatever hosts the actor.
async fn assert_each_flow_has_its_own_rate(room: &ActorRef<Mailroom>) {
    assert_eq!(within(room.send('a')).await.ok(), Some(1));
    let again = within(room.send('a')).await;
    assert!(matches!(again, Err(LocalCallError::Throttled { .. })));
    assert_eq!(within(room.send('b')).await.ok(), Some(2));
    assert_eq!(within(room.sent()).await.ok(), Some(2));
    let again = within(room.sent()).await;
    assert!(matches!(again, Err(LocalCallError::Throttled { .. })));
}

#[tokio::test]
async fn flow_keys_partition_the_rate_of_every_kind_of_actor() {
    let keyed: fn(&MessageOf<Mailroom>) -> char = <Mailroom as FlowCalls>::flow;
    let mut app = App::begin().open().await.expect("the application starts");
    let handle = app
        .actor(Mailroom::default().rate_limited_by(one_call_each(), keyed))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    assert_each_flow_has_its_own_rate(&handle).await;
    app.shutdown().await.expect("the application retires");

    let mut app = App::begin().open().await.expect("the application starts");
    let handle = app
        .actor(Mailroom::default().rate_limited(one_call_each()))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    assert_each_flow_has_its_own_rate(&handle).await;
    app.shutdown().await.expect("the application retires");

    let mut app = App::begin().open().await.expect("the application starts");
    let handle = app
        .actor(
            Mailroom::default()
                .supervise()
                .rate_limited(one_call_each()),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    assert_each_flow_has_its_own_rate(&handle).await;
    app.shutdown().await.expect("the application retires");

    let mut app = App::begin().open().await.expect("the application starts");
    let handle = app
        .actor(Mailroom::default().workers(1).rate_limited(one_call_each()))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    assert_each_flow_has_its_own_rate(&handle).await;
    app.shutdown().await.expect("the application retires");

    let mut app = App::begin().open().await.expect("the application starts");
    let handle = app
        .actor(
            Mailroom::default()
                .keyed_workers::<u8>(1)
                .rate_limited(one_call_each()),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    assert_each_flow_has_its_own_rate(&handle.for_key(7_u8)).await;
    app.shutdown().await.expect("the application retires");
}

/// Marks no flow key, so each verified caller is a flow.
#[cfg(feature = "remote")]
#[derive(Default)]
struct Desk {
    served: u64,
}

#[cfg(feature = "remote")]
#[bombay::actor(remote)]
impl Desk {
    pub fn serve(&mut self, question: u64, caller: CallContext) -> String {
        self.served += 1;
        format!("{}: {question} from {}", self.served, caller.caller_id())
    }
}

#[cfg(feature = "remote")]
fn caller(principal: &str, runtime: &str) -> CallContext {
    let session = CallerSession {
        principal: principal.parse().expect("a valid principal"),
        runtime: RuntimeSessionId::try_from(Box::from(runtime)).expect("a valid session"),
    };
    CallContext::new(session, None, OperationPermission::Send)
}

#[cfg(feature = "remote")]
#[tokio::test]
async fn a_remote_actor_without_a_flow_key_limits_each_verified_caller() {
    const FIRST: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const SECOND: &str = "EG5vYm9keQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    let mut app = App::begin().open().await.expect("the application starts");
    let desk = app
        .actor(Desk::default().rate_limited(one_call_each()))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    assert_eq!(
        within(desk.serve(7, caller(FIRST, "first"))).await.ok(),
        Some(format!("1: 7 from {FIRST}"))
    );
    // Another runtime session of one principal has no rate of its own.
    let again = within(desk.serve(8, caller(FIRST, "second"))).await;
    assert!(matches!(again, Err(LocalCallError::Throttled { .. })));
    assert_eq!(
        within(desk.serve(9, caller(SECOND, "first"))).await.ok(),
        Some(format!("2: 9 from {SECOND}"))
    );
    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn a_pool_refuses_calls_over_its_rate_until_the_rate_recovers() {
    const PERIOD: Duration = Duration::from_secs(1);
    let (press, _gate) = Press::new();
    let burst = NonZeroU32::new(2).expect("two calls");
    let policy = RatePolicy::new(burst, PERIOD).expect("the rate is representable");
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(press.workers(1).rate_limited_by(policy, |_call| ()))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    assert_eq!(pool.print().await.ok(), Some(1));
    assert_eq!(pool.print().await.ok(), Some(2));
    let refused = pool.print().await.expect_err("the burst is spent");
    assert!(refused.is_overloaded());
    let LocalCallError::Throttled { retry_after } = refused else {
        panic!("the rate refuses the call: {refused:?}");
    };
    assert!(retry_after <= PERIOD, "one call returns within one period");
    sleep(retry_after).await;
    // Three, so the refused call never ran.
    assert_eq!(pool.print().await.ok(), Some(3));
    app.shutdown().await.expect("the application retires");
}
