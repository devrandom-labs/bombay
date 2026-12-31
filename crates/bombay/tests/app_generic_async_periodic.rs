//! Generic and `async fn(&self, ...)` method actors, supervised-by-default
//! worker pools, and periodic method actors on one `App`.

mod application_support;

use core::future::{Future, poll_fn};
use core::pin::Pin;
use core::sync::atomic::{AtomicU64, Ordering};
use core::task::Poll;
use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::Arc;

use application_support::within;
use bombay::prelude::*;
use bombay::{
    ActorFailureAssessment, KeyedPooled, MessageOf, PeriodicActor, Pooled, RetirementAssessment,
};
use tokio::sync::Semaphore;
use tokio::sync::mpsc::{Receiver, Sender, channel};

async fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    poll_fn(|context| Poll::Ready(Pin::new(&mut *future).poll(context))).await
}

/// Retry `call` until the restarted actor answers, failing after the step limit.
async fn answered<T, F, Call>(mut call: Call) -> T
where
    F: Future<Output = Result<T, LocalCallError>>,
    Call: FnMut() -> F,
{
    within(async {
        loop {
            if let Ok(value) = call().await {
                break value;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
}

/// Retire an application whose supervision recovered a failure: every actor
/// retires established, and the recovered panic stays reported as a failure.
async fn retired_after_recovery(app: RunningApp) {
    let report = within(app.shutdown_with_report())
        .await
        .expect("every actor is joined");
    let assessment = report.assessment();
    assert_eq!(assessment.retirement(), RetirementAssessment::Established);
    assert_eq!(assessment.failures(), ActorFailureAssessment::FailuresFound);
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

#[derive(Clone)]
struct Directory<S = (), const SHARDS: u64 = 1> {
    store: S,
    writes: u64,
}

#[bombay::actor]
impl<S: StoreBackend, const SHARDS: u64> Directory<S, SHARDS> {
    fn lookup(&self, key: String) -> Option<u64> {
        self.store.read(&key)
    }

    const fn record(&mut self) -> u64 {
        self.writes += SHARDS;
        self.writes
    }

    fn echo(&self, value: S) -> S {
        value
    }

    async fn lookup_later(&self, key: String) -> Option<u64> {
        tokio::task::yield_now().await;
        self.store.read(&key)
    }
}

fn store() -> MemoryStore {
    MemoryStore {
        entries: BTreeMap::from([("alpha".to_owned(), 1), ("beta".to_owned(), 2)]),
    }
}

#[tokio::test]
async fn a_generic_actor_runs_its_backend_with_type_and_const_parameters() {
    let mut app = App::begin().open().await.expect("the application starts");
    let directory = app
        .actor(Directory::<MemoryStore, 3> {
            store: store(),
            writes: 0,
        })
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    assert_eq!(
        directory.lookup("alpha".to_owned()).await.ok(),
        Some(Some(1))
    );
    assert_eq!(directory.lookup("gamma".to_owned()).await.ok(), Some(None));
    assert_eq!(directory.record().await.ok(), Some(3));
    assert_eq!(directory.record().await.ok(), Some(6));
    assert_eq!(
        directory.lookup_later("beta".to_owned()).await.ok(),
        Some(Some(2))
    );
    let echoed = directory.echo(store()).await.expect("the store echoes");
    assert_eq!(echoed.read("beta"), Some(2));
    within(app.shutdown())
        .await
        .expect("the application retires");
}

/// An actor whose async methods run as effects outside its synchronous fold.
#[derive(Clone)]
struct Notes {
    noted: Sender<u64>,
    entered: Sender<u32>,
    gate: Arc<Semaphore>,
    panics: Arc<AtomicU64>,
    initial: u64,
}

#[bombay::actor]
impl Notes {
    async fn note(&self, value: u64) {
        tokio::task::yield_now().await;
        self.noted
            .send(value)
            .await
            .expect("the test observes every note");
    }

    async fn hold(&self, call: u32) -> u32 {
        self.entered
            .try_send(call)
            .expect("the test observes each entry");
        self.gate
            .acquire()
            .await
            .expect("the test never closes the gate")
            .forget();
        call
    }

    async fn explode(&self) -> u64 {
        tokio::task::yield_now().await;
        self.panics.fetch_add(1, Ordering::Relaxed);
        panic!("the async method fails after its first await");
    }

    const fn initial(&self) -> u64 {
        self.initial
    }
}

struct NotesFixture {
    notes: Notes,
    noted: Receiver<u64>,
    entered: Receiver<u32>,
    gate: Arc<Semaphore>,
    panics: Arc<AtomicU64>,
}

fn notes(initial: u64) -> NotesFixture {
    let (noted_sender, noted) = channel(OBSERVED);
    let (entered_sender, entered) = channel(OBSERVED);
    let gate = Arc::new(Semaphore::new(0));
    let panics = Arc::new(AtomicU64::new(0));
    NotesFixture {
        notes: Notes {
            noted: noted_sender,
            entered: entered_sender,
            gate: Arc::clone(&gate),
            panics: Arc::clone(&panics),
            initial,
        },
        noted,
        entered,
        gate,
        panics,
    }
}

/// Casts one note onto its target from inside its own turn.
#[derive(Clone)]
struct Relay {
    target: ActorRef<Notes>,
}

#[bombay::actor]
impl Relay {
    fn relay(&mut self, value: u64, reply: ReplyHandle<()>) -> Answer {
        Answer::batch(vec![calls::cast(&self.target).note(value), reply.stage(())])
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_async_method_answers_callers_and_a_cast_runs_its_unit_effect() {
    let NotesFixture {
        notes, mut noted, ..
    } = notes(0);
    let mut app = App::begin().open().await.expect("the application starts");
    let target = app.actor(notes).await.expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    assert_eq!(target.note(4).await.ok(), Some(()));
    assert_eq!(within(noted.recv()).await, Some(4));

    let mut relaying = App::begin().open().await.expect("the relay starts");
    let relay = relaying
        .actor(Relay {
            target: target.clone(),
        })
        .await
        .expect("the relay starts");
    let relaying = relaying.ready().await.expect("the relay starts");
    assert_eq!(relay.relay(9).await.ok(), Some(()));
    assert_eq!(within(noted.recv()).await, Some(9));
    within(relaying.shutdown())
        .await
        .expect("the relay retires");
    within(app.shutdown())
        .await
        .expect("the application retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panicking_async_method_leaves_its_caller_unanswered_and_its_worker_restarts() {
    let NotesFixture { notes, panics, .. } = notes(5);
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(notes.workers(1))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    assert!(matches!(
        pool.explode().await,
        Err(LocalCallError::Unanswered)
    ));
    assert_eq!(panics.load(Ordering::Relaxed), 1);
    assert_eq!(answered(|| pool.initial()).await, 5);
    retired_after_recovery(app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_waits_for_an_in_flight_async_method_and_leaves_later_calls_unread() {
    let NotesFixture {
        notes,
        mut entered,
        gate,
        ..
    } = notes(0);
    let mut app = App::begin().open().await.expect("the application starts");
    let actor = app.actor(notes).await.expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let held = tokio::spawn({
        let actor = actor.clone();
        async move { actor.hold(1).await }
    });
    assert_eq!(within(entered.recv()).await, Some(1));
    let mut unread = Box::pin(actor.hold(2));
    assert!(poll_once(&mut unread).await.is_pending());
    let mut shutdown = Box::pin(app.shutdown_with_report());
    assert!(poll_once(&mut shutdown).await.is_pending());
    gate.add_permits(1);

    assert_eq!(within(held).await.expect("the caller task").ok(), Some(1));
    assert!(matches!(within(unread).await, Err(LocalCallError::Unread)));
    let report = within(shutdown).await.expect("every actor is joined");
    let [retired] = report.actors() else {
        panic!("expected one retired actor");
    };
    assert_eq!(retired.unread_count(), 1);
    assert_eq!(
        retired
            .unread::<MessageOf<Notes>>()
            .expect("the typed unread calls")
            .len(),
        1
    );
}

/// An actor that counts its runs and panics on `fail`.
#[derive(Clone)]
struct Fragile {
    value: u64,
    runs: Arc<AtomicU64>,
}

#[bombay::actor]
impl Fragile {
    const fn value(&self) -> u64 {
        self.value
    }

    fn increment(&mut self, key: String) -> u64 {
        drop(key);
        self.value += 1;
        self.value
    }

    fn fail(&mut self, key: String) -> u64 {
        self.runs.fetch_add(1, Ordering::Relaxed);
        panic!("the fragile actor fails on request for {key:?}");
    }
}

fn fragile(value: u64) -> (Fragile, Arc<AtomicU64>) {
    let runs = Arc::new(AtomicU64::new(0));
    (
        Fragile {
            value,
            runs: Arc::clone(&runs),
        },
        runs,
    )
}

#[test]
fn pools_and_periodic_actors_share_the_supervised_restart_limit() {
    assert_eq!(
        Pooled::<Fragile>::DEFAULT_RESTART_LIMIT,
        Supervised::<Fragile>::DEFAULT_RESTART_LIMIT
    );
    assert_eq!(
        KeyedPooled::<Fragile, String>::DEFAULT_RESTART_LIMIT,
        Supervised::<Fragile>::DEFAULT_RESTART_LIMIT
    );
    assert_eq!(
        PeriodicActor::<Fragile>::DEFAULT_RESTART_LIMIT,
        Supervised::<Fragile>::DEFAULT_RESTART_LIMIT
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_worker_pool_restarts_a_panicked_worker_behind_the_same_ref() {
    let (actor, runs) = fragile(7);
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(actor.workers(1))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    assert_eq!(pool.increment(String::new()).await.ok(), Some(8));
    assert!(matches!(
        pool.fail(String::new()).await,
        Err(LocalCallError::Unanswered)
    ));
    assert_eq!(answered(|| pool.value()).await, 7);
    assert_eq!(runs.load(Ordering::Relaxed), 1);
    retired_after_recovery(app).await;
}

/// Call `fail` until `stopped` resolves, returning how many runs panicked.
async fn fail_until_stopped<Call, F>(app: &RunningApp, runs: &AtomicU64, mut fail: Call) -> u64
where
    Call: FnMut() -> F,
    F: Future<Output = Result<u64, LocalCallError>>,
{
    let stopped = app.stopped();
    tokio::pin!(stopped);
    within(async {
        loop {
            tokio::select! {
                biased;
                () = &mut stopped => break,
                failed = fail() => assert!(failed.is_err(), "every run panics"),
            }
        }
    })
    .await;
    runs.load(Ordering::Relaxed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_worker_pool_stops_the_app_once_the_default_limit_is_exceeded() {
    let (actor, runs) = fragile(0);
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(actor.workers(1))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let panicked = fail_until_stopped(&app, &runs, || pool.fail(String::new())).await;
    // The first worker and its three default replacements each panicked once.
    assert_eq!(panicked, 4);
    drop(pool);
    let report = within(app.shutdown_with_report())
        .await
        .expect("every actor is joined");
    // The pool's queue and its outcome actor.
    assert_eq!(report.actors().len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_keyed_pool_restarts_a_panicked_shard_behind_the_same_ref() {
    let (actor, runs) = fragile(3);
    let mut app = App::begin().open().await.expect("the application starts");
    let shards = app
        .actor(actor.keyed_workers::<String>(2))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let shard = shards.for_key("alpha".to_owned());

    assert_eq!(shard.increment("alpha".to_owned()).await.ok(), Some(4));
    assert!(matches!(
        shard.fail("alpha".to_owned()).await,
        Err(LocalCallError::Unanswered)
    ));
    assert_eq!(answered(|| shard.value()).await, 3);
    assert_eq!(runs.load(Ordering::Relaxed), 1);
    retired_after_recovery(app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_keyed_pool_stops_the_app_once_the_default_limit_is_exceeded() {
    let (actor, runs) = fragile(0);
    let mut app = App::begin().open().await.expect("the application starts");
    let shards = app
        .actor(actor.keyed_workers::<String>(1))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let shard = shards.for_key("alpha".to_owned());
    let panicked = fail_until_stopped(&app, &runs, || shard.fail("alpha".to_owned())).await;
    assert_eq!(panicked, 4);
    drop(shard);
    let report = within(app.shutdown_with_report())
        .await
        .expect("every actor is joined");
    // The keyed pool's router and its outcome actor.
    assert_eq!(report.actors().len(), 2);
}

/// A periodic actor reporting each tick and counting ticks in its state.
#[derive(Clone)]
struct Heartbeat {
    ticks: u64,
    beats: Sender<u64>,
    panic_at: u64,
    panics_left: Arc<AtomicU64>,
}

#[bombay::actor]
impl Heartbeat {
    const fn ticks(&self) -> u64 {
        self.ticks
    }

    fn fail(&mut self) -> u64 {
        panic!("the heartbeat method fails on request");
    }
}

impl Heartbeat {
    fn beat(&mut self) -> Answer {
        self.ticks += 1;
        self.beats
            .try_send(self.ticks)
            .expect("the test observes every beat");
        if self.ticks == self.panic_at && self.panics_left.load(Ordering::Relaxed) > 0 {
            self.panics_left.fetch_sub(1, Ordering::Relaxed);
            panic!("the heartbeat tick fails at its configured beat");
        }
        Answer::deferred()
    }

    fn beat_later(&mut self) -> Answer {
        self.ticks += 1;
        let (beats, ticks) = (self.beats.clone(), self.ticks);
        Answer::effect(async move {
            tokio::task::yield_now().await;
            beats
                .send(ticks)
                .await
                .expect("the test observes every beat");
        })
    }
}

const BEAT: Duration = Duration::from_millis(5);

/// More beats, notes and entries than any test observes before it retires.
const OBSERVED: usize = 4096;

fn heartbeat(panic_at: u64, panics: u64) -> (Heartbeat, Receiver<u64>) {
    let (beats, received) = channel(OBSERVED);
    (
        Heartbeat {
            ticks: 0,
            beats,
            panic_at,
            panics_left: Arc::new(AtomicU64::new(panics)),
        },
        received,
    )
}

async fn next_beats(received: &mut Receiver<u64>, count: usize) -> Vec<u64> {
    let mut beats = Vec::with_capacity(count);
    while beats.len() < count {
        beats.push(within(received.recv()).await.expect("the heartbeat beats"));
    }
    beats
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_periodic_actor_ticks_between_concurrent_method_calls() {
    let (actor, mut received) = heartbeat(0, 0);
    let mut app = App::begin().open().await.expect("the application starts");
    let heartbeat = app
        .actor(actor.every(BEAT, Heartbeat::beat))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    assert_eq!(next_beats(&mut received, 3).await, [1, 2, 3]);
    for observed in concurrent_ticks(&heartbeat).await {
        assert!(observed[0] >= 3, "a call observes the ticks already run");
        assert!(
            observed.windows(2).all(|pair| pair[0] <= pair[1]),
            "one caller's sequential calls never see the ticks go back: {observed:?}"
        );
    }
    within(app.shutdown())
        .await
        .expect("the application retires");
}

/// Four concurrent callers, each calling `ticks` in sequence until its answer
/// has changed twice, so ticks ran between its calls. Answers stay in each caller's own order.
async fn concurrent_ticks(heartbeat: &ActorRef<Heartbeat>) -> Vec<Vec<u64>> {
    let callers: Vec<_> = (0..4)
        .map(|_| {
            let heartbeat = heartbeat.clone();
            tokio::spawn(async move {
                let mut observed = vec![heartbeat.ticks().await?];
                let mut changes = 0;
                while changes < 2 {
                    let ticks = heartbeat.ticks().await?;
                    if observed.last() != Some(&ticks) {
                        changes += 1;
                    }
                    observed.push(ticks);
                }
                Ok::<_, LocalCallError>(observed)
            })
        })
        .collect();
    let mut observed = Vec::with_capacity(callers.len());
    for caller in callers {
        observed.push(
            within(caller)
                .await
                .expect("the caller task")
                .expect("the periodic actor answers"),
        );
    }
    observed
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_periodic_actor_runs_an_async_tick_effect_before_its_next_tick() {
    let (actor, mut received) = heartbeat(0, 0);
    let mut app = App::begin().open().await.expect("the application starts");
    app.actor(actor.every(BEAT, Heartbeat::beat_later))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    assert_eq!(next_beats(&mut received, 4).await, [1, 2, 3, 4]);
    within(app.shutdown())
        .await
        .expect("the application retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panicking_tick_restarts_the_actor_and_its_timer_behind_the_same_ref() {
    let (actor, mut received) = heartbeat(2, 1);
    let mut app = App::begin().open().await.expect("the application starts");
    let heartbeat = app
        .actor(actor.every(BEAT, Heartbeat::beat))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    // The second beat panics once; the replacement restarts from zero.
    assert_eq!(next_beats(&mut received, 5).await, [1, 2, 1, 2, 3]);
    assert!(answered(|| heartbeat.ticks()).await >= 3);
    retired_after_recovery(app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panicking_method_restarts_a_periodic_actor_and_its_timer() {
    let (actor, mut received) = heartbeat(0, 0);
    let mut app = App::begin().open().await.expect("the application starts");
    let heartbeat = app
        .actor(actor.every(BEAT, Heartbeat::beat))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    assert_eq!(next_beats(&mut received, 2).await, [1, 2]);

    assert!(matches!(
        heartbeat.fail().await,
        Err(LocalCallError::Unanswered)
    ));
    let after = within(async {
        loop {
            let beat = received.recv().await.expect("the heartbeat beats");
            if beat == 1 {
                break beat;
            }
        }
    })
    .await;
    assert_eq!(
        after, 1,
        "the replacement's timer starts from its first beat"
    );
    retired_after_recovery(app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_periodic_actor_stops_the_app_once_its_restart_limit_is_exceeded() {
    let (actor, mut received) = heartbeat(1, u64::MAX);
    let mut app = App::begin().open().await.expect("the application starts");
    app.actor(
        actor
            .every(BEAT, Heartbeat::beat)
            .restart_limit(1, Duration::from_secs(60)),
    )
    .await
    .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    within(app.stopped()).await;
    let report = within(app.shutdown_with_report())
        .await
        .expect("every actor is joined");
    // The periodic supervisor is the one root.
    assert_eq!(report.actors().len(), 1);
    // The registered actor and its single allowed replacement each beat once.
    let mut beats = Vec::new();
    while let Some(beat) = received.recv().await {
        beats.push(beat);
    }
    assert_eq!(beats, [1, 1]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unsupervised_periodic_actor_settles_calls_left_unread_at_shutdown() {
    let NotesFixture {
        notes,
        mut entered,
        gate,
        ..
    } = notes(0);
    let mut app = App::begin().open().await.expect("the application starts");
    let actor = app
        .actor(
            notes
                .every(Duration::from_secs(3600), |_notes| Answer::deferred())
                .unsupervised(),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let held = tokio::spawn({
        let actor = actor.clone();
        async move { actor.hold(1).await }
    });
    assert_eq!(within(entered.recv()).await, Some(1));
    let mut unread = Box::pin(actor.hold(2));
    assert!(poll_once(&mut unread).await.is_pending());
    let mut shutdown = Box::pin(app.shutdown_with_report());
    assert!(poll_once(&mut shutdown).await.is_pending());
    gate.add_permits(1);

    assert_eq!(within(held).await.expect("the caller task").ok(), Some(1));
    assert!(matches!(within(unread).await, Err(LocalCallError::Unread)));
    let report = within(shutdown).await.expect("every actor is joined");
    let [retired] = report.actors() else {
        panic!("an unsupervised periodic actor is one root");
    };
    assert_eq!(retired.unread_count(), 1);
}
