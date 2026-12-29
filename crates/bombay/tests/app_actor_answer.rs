//! `ActorAnswer` continuations: `Answer::then` folds an awaited value back into
//! the actor in order, ahead of its mailbox, on single actors, worker pools and
//! periodic actors.

mod application_support;

use core::future::{Future, poll_fn};
use core::pin::Pin;
use core::sync::atomic::{AtomicU64, Ordering};
use core::task::Poll;
use core::time::Duration;
use std::sync::{Arc, Mutex, PoisonError};

use application_support::within;
use bombay::pool::queue::AdmissionRejection;
use bombay::prelude::*;
use tokio::sync::{Notify, Semaphore};
use tokio::time::timeout;

async fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    poll_fn(|context| Poll::Ready(Pin::new(&mut *future).poll(context))).await
}

/// The order in which steps ran, shared between an actor and its test.
#[derive(Clone, Default)]
struct Journal {
    entries: Arc<Mutex<Vec<&'static str>>>,
}

impl Journal {
    fn record(&self, entry: &'static str) {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(entry);
    }

    fn entries(&self) -> Vec<&'static str> {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

async fn admitted(gate: Arc<Semaphore>) {
    gate.acquire()
        .await
        .expect("the gate stays open for the test")
        .forget();
}

struct Ledger {
    total: u64,
    journal: Journal,
    gate: Arc<Semaphore>,
    awaiting: Arc<Notify>,
}

impl Ledger {
    fn new() -> Self {
        Self {
            total: 0,
            journal: Journal::default(),
            gate: Arc::new(Semaphore::new(0)),
            awaiting: Arc::new(Notify::new()),
        }
    }
}

#[bombay::actor]
impl Ledger {
    fn total(&self) -> u64 {
        self.total
    }

    fn add_awaited(&mut self, amount: u64) -> ActorAnswer<Self> {
        Answer::then(async move { amount }, |ledger: &mut Self, amount| {
            ledger.total += amount;
        })
    }

    fn add_when_admitted(&mut self, amount: u64) -> ActorAnswer<Self> {
        let gate = Arc::clone(&self.gate);
        let awaiting = Arc::clone(&self.awaiting);
        Answer::then(
            async move {
                awaiting.notify_one();
                admitted(gate).await;
                amount
            },
            |ledger: &mut Self, amount| {
                ledger.total += amount;
            },
        )
    }

    fn nested(&mut self) -> ActorAnswer<Self> {
        let after = self.journal.clone();
        Answer::then(async { 1 }, |ledger: &mut Self, first| {
            ledger.total += first;
            ledger.journal.record("first fold");
            let effect = ledger.journal.clone();
            Answer::effect(async move { effect.record("first effect") }).and(Answer::then(
                async { 10 },
                |ledger: &mut Self, second| {
                    ledger.total += second;
                    ledger.journal.record("nested fold");
                },
            ))
        })
        .and(Answer::effect(async move { after.record("after") }))
    }

    fn batched(&mut self) -> ActorAnswer<Self> {
        let steps = (1..=3_u64)
            .map(|step| {
                Answer::then(async move { step }, move |ledger: &mut Self, step| {
                    // Each fold sees every earlier fold of the batch.
                    ledger.total = ledger.total * 10 + step;
                })
            })
            .collect::<Vec<_>>();
        ActorAnswer::batch(steps)
    }

    fn deferred_total(&mut self, amount: u64, reply: ReplyHandle<u64>) -> ActorAnswer<Self> {
        Answer::then(async move { amount }, move |ledger: &mut Self, amount| {
            ledger.total += amount;
            reply.stage(ledger.total)
        })
    }

    fn fail_in_fold(&mut self) -> ActorAnswer<Self> {
        let after = self.journal.clone();
        Answer::then(async {}, |_ledger: &mut Self, ()| -> Answer {
            panic!("the continuation fold fails")
        })
        .and(Answer::effect(async move {
            after.record("after a failed fold");
        }))
    }

    fn fail_in_future(&mut self) -> ActorAnswer<Self> {
        let after = self.journal.clone();
        Answer::then(
            async { panic!("the awaited future fails") },
            |_ledger: &mut Self, (): ()| {},
        )
        .and(Answer::effect(async move {
            after.record("after a failed future");
        }))
    }
}

#[tokio::test]
async fn a_staged_method_answers_only_after_its_awaited_value_folded_into_the_actor() {
    let mut app = App::begin().open().await.expect("the application starts");
    let ledger = app
        .actor(Ledger::new())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    within(ledger.add_awaited(42))
        .await
        .expect("the staged call answers");
    let total = within(ledger.total()).await.ok();
    assert_eq!(total, Some(42));

    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn a_nested_chain_finishes_before_the_steps_staged_after_it() {
    let state = Ledger::new();
    let journal = state.journal.clone();
    let mut app = App::begin().open().await.expect("the application starts");
    let ledger = app.actor(state).await.expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    within(ledger.nested()).await.expect("the chain answers");

    // The call answered last: every step is already recorded.
    assert_eq!(
        journal.entries(),
        ["first fold", "first effect", "nested fold", "after"]
    );
    let total = within(ledger.total()).await.ok();
    assert_eq!(total, Some(11));
    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn batched_continuations_fold_strictly_in_order() {
    let mut app = App::begin().open().await.expect("the application starts");
    let ledger = app
        .actor(Ledger::new())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    within(ledger.batched()).await.expect("the batch answers");

    let total = within(ledger.total()).await.ok();
    assert_eq!(total, Some(123));
    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn a_reply_handle_staged_by_a_continuation_answers_with_the_folded_state() {
    let mut app = App::begin().open().await.expect("the application starts");
    let ledger = app
        .actor(Ledger::new())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let total = within(ledger.deferred_total(5)).await.ok();
    assert_eq!(total, Some(5));
    let total = within(ledger.deferred_total(7)).await.ok();
    assert_eq!(total, Some(12));
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_call_runs_between_an_awaited_value_and_its_fold() {
    let state = Ledger::new();
    let gate = Arc::clone(&state.gate);
    let mut app = App::begin().open().await.expect("the application starts");
    let ledger = app.actor(state).await.expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let mut adding = Box::pin(ledger.add_when_admitted(9));
    let polled = poll_once(&mut adding).await;
    assert!(polled.is_pending());
    // Queued behind the awaited value: it must observe the fold.
    let mut reading = Box::pin(ledger.total());
    let polled = poll_once(&mut reading).await;
    assert!(polled.is_pending());
    gate.add_permits(1);

    let outcome = within(reading).await.ok();
    assert_eq!(outcome, Some(9));
    within(adding).await.expect("the staged call answers");
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_graceful_shutdown_finishes_the_continuation_chain_in_flight() {
    let state = Ledger::new();
    let gate = Arc::clone(&state.gate);
    let awaiting = Arc::clone(&state.awaiting);
    let mut app = App::begin().open().await.expect("the application starts");
    let ledger = app.actor(state).await.expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let mut adding = Box::pin(ledger.add_when_admitted(3));
    let polled = poll_once(&mut adding).await;
    assert!(polled.is_pending());
    // The actor read the call and awaits its first step: the chain is in flight.
    within(awaiting.notified()).await;
    let mut shutdown = Box::pin(app.shutdown());
    let polled = poll_once(&mut shutdown).await;
    assert!(polled.is_pending());
    gate.add_permits(1);

    within(adding)
        .await
        .expect("the fold and its answer finish before the actor stops");
    within(shutdown).await.expect("the application retires");
}

/// A cloneable actor whose one call folds once the gate admits it.
#[derive(Clone)]
struct Gated {
    folded: Arc<AtomicU64>,
    gate: Arc<Semaphore>,
    awaiting: Arc<Notify>,
}

#[bombay::actor]
impl Gated {
    fn fold_when_admitted(&mut self) -> ActorAnswer<Self> {
        let gate = Arc::clone(&self.gate);
        let awaiting = Arc::clone(&self.awaiting);
        Answer::then(
            async move {
                awaiting.notify_one();
                admitted(gate).await;
            },
            |gated: &mut Self, ()| {
                gated.folded.fetch_add(1, Ordering::AcqRel);
            },
        )
    }
}

/// Scheduler turns that let a stopping supervisor ask its member to retire.
const RETIREMENT_TURNS: usize = 64;

#[tokio::test]
async fn a_supervised_actor_retired_by_shutdown_drops_the_steps_after_the_one_in_flight() {
    let state = Gated {
        folded: Arc::new(AtomicU64::new(0)),
        gate: Arc::new(Semaphore::new(0)),
        awaiting: Arc::new(Notify::new()),
    };
    let folded = Arc::clone(&state.folded);
    let gate = Arc::clone(&state.gate);
    let awaiting = Arc::clone(&state.awaiting);
    let mut app = App::begin().open().await.expect("the application starts");
    let gated = app
        .actor(state.supervise())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let mut folding = Box::pin(gated.fold_when_admitted());
    let polled = poll_once(&mut folding).await;
    assert!(polled.is_pending());
    within(awaiting.notified()).await;
    let mut shutdown = Box::pin(app.shutdown());
    // This runtime has one thread: each yield runs every task that is ready,
    // so the supervisor has asked its member to retire before the gate opens.
    for _ in 0..RETIREMENT_TURNS {
        let polled = poll_once(&mut shutdown).await;
        assert!(
            polled.is_pending(),
            "the step in flight holds the retirement"
        );
        tokio::task::yield_now().await;
    }
    gate.add_permits(1);

    let answered = within(folding).await;
    assert!(
        matches!(answered, Err(LocalCallError::Unanswered)),
        "expected an unanswered call, got {answered:?}"
    );
    within(shutdown).await.expect("the application retires");
    assert_eq!(folded.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn a_fold_that_panics_drops_the_later_steps_and_leaves_the_call_unanswered() {
    let state = Ledger::new();
    let journal = state.journal.clone();
    let mut app = App::begin().open().await.expect("the application starts");
    let ledger = app.actor(state).await.expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let answered = within(ledger.fail_in_fold()).await;

    assert!(
        matches!(answered, Err(LocalCallError::Unanswered)),
        "expected an unanswered call, got {answered:?}"
    );
    within(app.stopped()).await;
    assert_eq!(journal.entries(), Vec::<&str>::new());
    drop(within(app.shutdown_with_report()).await);
}

#[tokio::test]
async fn a_future_that_panics_drops_the_later_steps_and_leaves_the_call_unanswered() {
    let state = Ledger::new();
    let journal = state.journal.clone();
    let mut app = App::begin().open().await.expect("the application starts");
    let ledger = app.actor(state).await.expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let answered = within(ledger.fail_in_future()).await;

    assert!(
        matches!(answered, Err(LocalCallError::Unanswered)),
        "expected an unanswered call, got {answered:?}"
    );
    within(app.stopped()).await;
    assert_eq!(journal.entries(), Vec::<&str>::new());
    drop(within(app.shutdown_with_report()).await);
}

#[derive(Clone)]
struct Lane {
    served: u64,
    gate: Arc<Semaphore>,
}

#[bombay::actor]
impl Lane {
    fn serve(&mut self) -> ActorAnswer<Self> {
        Answer::then(async {}, |lane: &mut Self, ()| {
            lane.served += 1;
        })
    }

    fn serve_when_admitted(&mut self) -> ActorAnswer<Self> {
        let gate = Arc::clone(&self.gate);
        Answer::then(admitted(gate), |lane: &mut Self, ()| {
            lane.served += 1;
        })
    }

    fn served(&self) -> u64 {
        self.served
    }
}

/// Wait until the pool's one worker serves: with no backlog, a call that
/// arrives while that worker still starts finds no room.
async fn serving(pool: &ActorRef<Lane>) {
    within(async {
        while let Err(LocalCallError::Refused(AdmissionRejection::BacklogFull)) =
            pool.served().await
        {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pool_worker_stays_busy_until_its_continuation_chain_ends() {
    let gate = Arc::new(Semaphore::new(0));
    let lane = Lane {
        served: 0,
        gate: Arc::clone(&gate),
    };
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(lane.workers(1).backlog(0))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    serving(&pool).await;

    let mut held = Box::pin(pool.serve_when_admitted());
    let polled = poll_once(&mut held).await;
    assert!(polled.is_pending());
    // The one worker awaits its continuation: the pool has no room.
    let refused = within(async {
        loop {
            match pool.served().await {
                Err(LocalCallError::Refused(rejection)) => break rejection,
                // The pool has not assigned the held call yet.
                Ok(_) => tokio::task::yield_now().await,
                Err(other) => panic!("expected a full backlog, got {other:?}"),
            }
        }
    })
    .await;
    assert_eq!(refused, AdmissionRejection::BacklogFull);

    gate.add_permits(1);
    within(held).await.expect("the held call answers");
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sequential_caller_never_races_the_completion_of_its_previous_call() {
    let lane = Lane {
        served: 0,
        gate: Arc::new(Semaphore::new(0)),
    };
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(lane.workers(1).backlog(0))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    serving(&pool).await;

    for call in 1..=500_u64 {
        let served = within(pool.serve()).await;
        assert!(
            served.is_ok(),
            "call {call} raced its predecessor's completion: {served:?}"
        );
        let served_calls = within(pool.served()).await.ok();
        assert_eq!(served_calls, Some(call));
    }
    app.shutdown().await.expect("the application retires");
}

/// How the fold of a warm-up's first awaited value ends.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WarmupPolicy {
    Complete,
    Panic,
}

#[derive(Clone)]
struct Warmed {
    seed: Option<u64>,
    warmups: Arc<AtomicU64>,
    warmup: WarmupPolicy,
}

impl Warmed {
    fn new(warmups: &Arc<AtomicU64>) -> Self {
        Self {
            seed: None,
            warmups: Arc::clone(warmups),
            warmup: WarmupPolicy::Complete,
        }
    }

    fn panicking(warmups: &Arc<AtomicU64>) -> Self {
        Self {
            warmup: WarmupPolicy::Panic,
            ..Self::new(warmups)
        }
    }

    /// The periodic tick: await a seed over several scheduler turns, fold it,
    /// then await and fold a second value.
    fn warm(&mut self) -> ActorAnswer<Self> {
        let warmup = self.warmup;
        Answer::then(
            async {
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }
                7_u64
            },
            move |warmed: &mut Self, seed| {
                assert_eq!(warmup, WarmupPolicy::Complete, "the first tick fails");
                warmed.seed = Some(seed);
                Answer::then(
                    async {
                        for _ in 0..8 {
                            tokio::task::yield_now().await;
                        }
                        100_u64
                    },
                    |warmed: &mut Self, bonus| {
                        warmed.seed = warmed.seed.map(|seed| seed + bonus);
                        warmed.warmups.fetch_add(1, Ordering::AcqRel);
                    },
                )
            },
        )
    }
}

#[bombay::actor]
impl Warmed {
    fn seed(&self) -> Option<u64> {
        self.seed
    }

    fn fail(&mut self) {
        panic!("the method fails");
    }
}

const NEVER: Duration = Duration::from_secs(3600);

/// How long one call to a restarting actor may wait before it is sent again.
const ATTEMPT: Duration = Duration::from_millis(250);

#[tokio::test]
async fn an_unsupervised_immediate_first_tick_finishes_its_whole_chain_before_start_returns() {
    let warmups = Arc::new(AtomicU64::new(0));
    let mut app = App::begin().open().await.expect("the application starts");
    let warmed = app
        .actor(
            Warmed::new(&warmups)
                .every(NEVER, Warmed::warm)
                .immediately()
                .unsupervised(),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    // Read before any call: start itself waited for the nested fold.
    assert_eq!(warmups.load(Ordering::Acquire), 1);
    let seed = within(warmed.seed()).await.ok();
    assert_eq!(seed, Some(Some(107)));
    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn an_unsupervised_immediate_first_tick_holds_the_start_until_its_awaited_effect_ends() {
    let warmups = Arc::new(AtomicU64::new(0));
    let ended = Arc::clone(&warmups);
    let mut app = App::begin().open().await.expect("the application starts");
    app.actor(
        Warmed::new(&warmups)
            .every(NEVER, move |_: &mut Warmed| {
                let ended = Arc::clone(&ended);
                Answer::effect(async move {
                    for _ in 0..8 {
                        tokio::task::yield_now().await;
                    }
                    ended.fetch_add(1, Ordering::AcqRel);
                })
            })
            .immediately()
            .unsupervised(),
    )
    .await
    .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    // Read before any call: start itself waited for the effect.
    assert_eq!(warmups.load(Ordering::Acquire), 1);
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_supervised_immediate_first_tick_finishes_its_whole_chain_before_the_first_call() {
    let warmups = Arc::new(AtomicU64::new(0));
    let mut app = App::begin().open().await.expect("the application starts");
    let warmed = app
        .actor(
            Warmed::new(&warmups)
                .every(NEVER, Warmed::warm)
                .immediately(),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let seed = within(warmed.seed()).await.ok();
    assert_eq!(seed, Some(Some(107)));
    assert_eq!(warmups.load(Ordering::Acquire), 1);
    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn a_supervised_immediate_first_tick_that_keeps_panicking_stops_the_actor() {
    let warmups = Arc::new(AtomicU64::new(0));
    let state = Warmed::panicking(&warmups);
    let mut app = App::begin()
        .open()
        .await
        .expect("a supervised actor starts once its supervisor bound it");
    app.actor(state.every(NEVER, Warmed::warm).immediately())
        .await
        .expect("a supervised actor starts once its supervisor bound it");
    let app = app
        .ready()
        .await
        .expect("a supervised actor starts once its supervisor bound it");

    within(app.stopped()).await;
    assert_eq!(warmups.load(Ordering::Acquire), 0);
    drop(within(app.shutdown_with_report()).await);
}

#[tokio::test]
async fn a_periodic_actor_waits_one_interval_for_its_first_tick_by_default() {
    let warmups = Arc::new(AtomicU64::new(0));
    let mut app = App::begin().open().await.expect("the application starts");
    let warmed = app
        .actor(Warmed::new(&warmups).every(NEVER, Warmed::warm))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let seed = within(warmed.seed()).await.ok();
    assert_eq!(seed, Some(None));
    assert_eq!(warmups.load(Ordering::Acquire), 0);
    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn an_immediate_first_tick_whose_fold_panics_fails_the_start() {
    let warmups = Arc::new(AtomicU64::new(0));
    let state = Warmed::panicking(&warmups);

    let mut app = App::begin().open().await.expect("the application opens");
    let started = within(
        app.actor(
            state
                .every(NEVER, Warmed::warm)
                .immediately()
                .unsupervised(),
        ),
    )
    .await;

    assert!(
        started.is_err(),
        "a first tick that fails must fail the start"
    );
    assert_eq!(warmups.load(Ordering::Acquire), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_supervisor_restart_folds_the_immediate_tick_again_before_serving() {
    let warmups = Arc::new(AtomicU64::new(0));
    let mut app = App::begin().open().await.expect("the application starts");
    let warmed = app
        .actor(
            Warmed::new(&warmups)
                .every(NEVER, Warmed::warm)
                .immediately(),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let seed = within(warmed.seed()).await.ok();
    assert_eq!(seed, Some(Some(107)));
    assert_eq!(warmups.load(Ordering::Acquire), 1);

    let outcome = within(warmed.fail()).await;
    assert!(matches!(outcome, Err(LocalCallError::Unanswered)));
    // A call the proxy forwards while its failed worker is closing is neither
    // answered nor refused before shutdown, with or without a first tick: each
    // attempt is bounded so this proof never waits on such a call.
    let seed = within(async {
        loop {
            if let Ok(Ok(seed)) = timeout(ATTEMPT, warmed.seed()).await {
                break seed;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;

    // The replacement answered only after its own first tick folded.
    assert_eq!(seed, Some(107));
    assert_eq!(warmups.load(Ordering::Acquire), 2);
    // The report carries the deliberate failure the supervisor recovered.
    drop(within(app.shutdown_with_report()).await);
}

#[tokio::test]
async fn a_tick_closure_may_return_unit_an_answer_or_an_actor_answer() {
    let warmups = Arc::new(AtomicU64::new(0));
    let mut unit = App::begin().open().await.expect("a unit tick starts");
    let warmed = unit
        .actor(
            Warmed::new(&warmups)
                .every(NEVER, |warmed: &mut Warmed| warmed.seed = Some(1))
                .immediately(),
        )
        .await
        .expect("a unit tick starts");
    let unit = unit.ready().await.expect("a unit tick starts");
    let seed = within(warmed.seed()).await.ok();
    assert_eq!(seed, Some(Some(1)));
    unit.shutdown().await.expect("the application retires");

    let mut answer = App::begin().open().await.expect("an answer tick starts");
    let warmed = answer
        .actor(
            Warmed::new(&warmups)
                .every(NEVER, |warmed: &mut Warmed| {
                    warmed.seed = Some(2);
                    Answer::deferred()
                })
                .immediately(),
        )
        .await
        .expect("an answer tick starts");
    let answer = answer.ready().await.expect("an answer tick starts");
    let seed = within(warmed.seed()).await.ok();
    assert_eq!(seed, Some(Some(2)));
    answer.shutdown().await.expect("the application retires");
}

#[test]
fn an_actor_answer_method_is_neither_async_nor_read_only() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/compile/fail/actor_answer_async.rs");
    #[cfg(feature = "remote")]
    {
        cases.compile_fail("tests/compile/fail/actor_answer_read_only.rs");
        cases.compile_fail("tests/compile/fail/actor_answer_nested_read_only.rs");
        cases.compile_fail("tests/compile/fail/actor_answer_alias_read_only.rs");
    }
}
