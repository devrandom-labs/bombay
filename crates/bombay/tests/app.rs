//! `bombay::App`: method actors, pools, supervised actors and raw behaviors
//! on one running application.

#[cfg(feature = "remote")]
mod network_support;

#[cfg(feature = "remote")]
use std::io::ErrorKind;
#[cfg(feature = "remote")]
use std::net::TcpStream;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};

use bombay::behavior::{InterpreterRequests, MessageProtocol};
use bombay::pool::queue::{AdmissionRejection, QueuedReturnReason};
use bombay::pool::router::{KeyedAdmissionRejection, KeyedQueuedReturnReason};
#[cfg(feature = "remote")]
use bombay::ports::identity::{DeploymentId, NodeAid};
use bombay::prelude::*;
#[cfg(feature = "remote")]
use bombay::remote::Network;
#[cfg(feature = "remote")]
use bombay::testing::SimulatedMeshIdentity;
use bombay::{
    ActorFailureAssessment, KeyRetentionPolicy, KeyedPooled, LaunchPhase, LocalClient,
    MailboxCapacity, MessageOf, MethodActor, Pooled, RetiredActor, RetirementAssessment,
    Supervised, UnstashedCalls,
};
use core::any::type_name;
use core::cmp::Ordering;
use core::future::{Future, poll_fn};
use core::hash::{Hash, Hasher};
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::task::Poll;
use core::time::Duration;
#[cfg(feature = "remote")]
use network_support::network::endpoints;
#[cfg(feature = "remote")]
use network_support::network::reserve_listener;
use tokio::sync::mpsc::{Receiver as AsyncReceiver, Sender as AsyncSender, channel};
use tokio::task::JoinError;
use tokio::time::timeout;

#[derive(Clone, Debug, Default)]
struct Counter {
    value: u64,
}

#[bombay::actor]
impl Counter {
    fn increment(&mut self, by: u64) -> u64 {
        self.value += by;
        self.value
    }

    const fn value(&self) -> u64 {
        self.value
    }

    fn reset(&mut self) {
        self.value = 0;
    }

    fn fail(&mut self) -> u64 {
        assert!(self.value == u64::MAX, "the counter was told to fail");
        self.value
    }
}

#[test]
fn authored_methods_stay_plain_methods_that_need_no_runtime() {
    let mut counter = Counter { value: 40 };
    assert_eq!(counter.increment(2), 42);
    assert_eq!(counter.value(), 42);
    counter.reset();
    assert_eq!(counter.value(), 0);
}

#[tokio::test]
async fn a_method_actor_answers_each_call_with_its_method_result() {
    let mut app = App::begin().open().await.expect("the application starts");
    let counter = app
        .actor(Counter { value: 40 })
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    assert_eq!(counter.increment(2).await.expect("first increment"), 42);
    assert_eq!(
        counter
            .clone()
            .increment(3)
            .await
            .expect("second increment"),
        45
    );
    assert_eq!(counter.value().await.expect("value"), 45);
    counter.reset().await.expect("reset");
    assert_eq!(counter.value().await.expect("value after reset"), 0);

    app.shutdown()
        .await
        .expect("the application retires cleanly");
}

#[test]
fn looking_up_an_unregistered_actor_does_not_compile() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/compile/fail/app_lookup_requires_registration.rs");
    cases.compile_fail("tests/compile/fail/keyed_pool_lookup_requires_registration.rs");
    cases.compile_fail("tests/compile/fail/keyed_pool_lookup_wrong_key_type.rs");
    cases.compile_fail("tests/compile/fail/keyed_pool_not_plain_actor.rs");
}

/// Poll `future` exactly once: enough to admit a call into a mailbox with
/// room, or to submit a shutdown request.
async fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    poll_fn(|context| Poll::Ready(Pin::new(&mut *future).poll(context))).await
}

#[tokio::test]
async fn registering_one_actor_type_twice_refuses_the_second_and_retires_the_first() {
    let mut app = App::begin().open().await.expect("the application opens");
    app.actor(Counter::default())
        .await
        .expect("the earlier registrations start");
    let refused = app
        .actor(Counter::default())
        .await
        .expect_err("the second registration is a duplicate");
    let StartupError::DuplicateActor { actor, started } = refused else {
        panic!("expected a duplicate actor, got {refused:?}");
    };
    assert_eq!(actor, type_name::<Counter>());
    assert_eq!(retired_names(&started), [type_name::<Counter>()]);
}

/// The actors that `started` reports, in its order.
fn retired_names(started: &ShutdownReport) -> Vec<&'static str> {
    started.actors().iter().map(RetiredActor::actor).collect()
}

/// Retirement order, written by each actor's destructor as it retires.
type RetirementLog = Arc<Mutex<Vec<u8>>>;

struct First {
    log: RetirementLog,
}

#[bombay::actor]
impl First {
    fn logged(&self) -> usize {
        self.log.lock().expect("no log writer panicked").len()
    }
}

impl Drop for First {
    fn drop(&mut self) {
        self.log.lock().expect("no log writer panicked").push(1);
    }
}

struct Second {
    log: RetirementLog,
}

#[bombay::actor]
impl Second {
    fn logged(&self) -> usize {
        self.log.lock().expect("no log writer panicked").len()
    }
}

impl Drop for Second {
    fn drop(&mut self) {
        self.log.lock().expect("no log writer panicked").push(2);
    }
}

#[derive(Debug, thiserror::Error)]
#[error("the actor refuses to start")]
struct Refusal;

struct Refuser;

#[bombay::actor(message = Never, error = Refusal)]
impl Refuser {
    fn init(&mut self) -> BehaviorActed<Self> {
        Err(Refusal)
    }
}

#[tokio::test]
async fn a_startup_failure_retires_every_started_actor_newest_first() {
    let log = RetirementLog::default();
    let mut app = App::begin().open().await.expect("the application opens");
    app.actor(First {
        log: Arc::clone(&log),
    })
    .await
    .expect("the earlier registrations start");
    app.actor(Second {
        log: Arc::clone(&log),
    })
    .await
    .expect("the earlier registrations start");
    let refused = app
        .actor(Refuser.stop_on_shutdown())
        .await
        .expect_err("the third actor refuses to start");
    let StartupError::Actor {
        actor,
        phase,
        started,
        ..
    } = refused
    else {
        panic!("expected an actor startup failure, got {refused:?}");
    };
    assert_eq!(actor, type_name::<StopOnShutdown<Refuser>>());
    assert_eq!(phase, LaunchPhase::InitializationRejected);
    let retired: Vec<_> = started.actors().iter().map(RetiredActor::actor).collect();
    assert_eq!(retired, [type_name::<First>(), type_name::<Second>()]);
    assert_eq!(
        started.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(*log.lock().expect("no log writer panicked"), [2, 1]);
}

#[tokio::test]
async fn a_call_whose_method_panics_is_unanswered_and_stops_the_actor() {
    let mut app = App::begin().open().await.expect("the application starts");
    let counter = app
        .actor(Counter::default())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    assert!(matches!(
        counter.fail().await,
        Err(LocalCallError::Unanswered)
    ));
    app.stopped().await;
    assert!(matches!(counter.value().await, Err(LocalCallError::Closed)));

    let unclean = app.shutdown().await.expect_err("the failure is reported");
    let ShutdownError::Unclean { report } = unclean else {
        panic!("expected an unclean shutdown, got {unclean:?}");
    };
    assert_eq!(report.actors().len(), 1);
}

#[tokio::test]
async fn a_caller_leaving_mid_call_does_not_disturb_the_actor() {
    let mut app = App::begin().open().await.expect("the application starts");
    let counter = app
        .actor(Counter::default())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    // One poll admits the call; dropping the caller then gives up only its reply.
    let mut leaving = Box::pin(counter.increment(1));
    poll_fn(|context| {
        let (Poll::Ready(_) | Poll::Pending) = leaving.as_mut().poll(context);
        Poll::Ready(())
    })
    .await;
    drop(leaving);
    assert_eq!(counter.increment(1).await.expect("increment"), 2);

    app.shutdown()
        .await
        .expect("the application retires cleanly");
}

/// A worker that reports each entered call and holds it until released.
#[derive(Clone)]
struct Gate {
    entered: AsyncSender<u32>,
    release: Arc<Mutex<Receiver<()>>>,
}

#[bombay::actor]
impl Gate {
    fn pass(&mut self, call: u32) -> u32 {
        self.entered
            .try_send(call)
            .expect("the test observes each entry");
        self.release
            .lock()
            .expect("no holder panicked")
            .recv()
            .expect("the test releases each held call");
        call
    }

    fn fail(&mut self) -> u32 {
        assert_eq!(
            self.entered.max_capacity(),
            usize::MAX,
            "the gate worker was told to fail"
        );
        0
    }
}

struct Gates {
    gate: Gate,
    entered: AsyncReceiver<u32>,
    release: SyncSender<()>,
}

/// More calls than any gate test enters or releases.
const GATE_CALLS: usize = 8;

fn gates() -> Gates {
    let (entered_sender, entered) = channel(GATE_CALLS);
    let (release, released) = sync_channel(GATE_CALLS);
    Gates {
        gate: Gate {
            entered: entered_sender,
            release: Arc::new(Mutex::new(released)),
        },
        entered,
        release,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pool_refuses_a_call_its_backlog_cannot_hold() {
    let Gates {
        gate,
        mut entered,
        release,
    } = gates();
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(gate.workers(1).backlog(1))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    assert!(calls::local(&pool).recipient().is_none());

    let held = tokio::spawn({
        let pool = pool.clone();
        async move { pool.pass(1).await }
    });
    assert_eq!(entered.recv().await, Some(1));
    // The worker is held and the backlog holds one call: of the next two,
    // whichever the pool admits second is refused while the other waits.
    let mut second = tokio::spawn({
        let pool = pool.clone();
        async move { pool.pass(2).await }
    });
    let mut third = tokio::spawn({
        let pool = pool.clone();
        async move { pool.pass(3).await }
    });
    let (refused, queued, queued_call) = tokio::select! {
        refused = &mut second => (refused, third, 3),
        refused = &mut third => (refused, second, 2),
    };
    let refused = refused
        .expect("refused caller")
        .expect_err("the backlog is full");
    let LocalCallError::Refused(reason) = refused else {
        panic!("expected an admission refusal, got {refused:?}");
    };
    assert_eq!(reason, AdmissionRejection::BacklogFull);

    // Drain `entered` and release the queued call before awaiting `held`:
    // `Gate::pass` blocks one Tokio worker OS thread synchronously on `mpsc::recv`,
    // so if the worker immediately starts `queued_call` in the same poll quantum
    // while `held` sits in its non-stealable `lifo_slot`, awaiting `held` first
    // would deadlock against the second `release.send(())`.
    release.send(()).expect("the first call is held");
    let entered_queued = entered.recv().await;
    assert_eq!(entered_queued, Some(queued_call));
    release.send(()).expect("the queued call is held");
    let held_done = held.await.expect("caller").expect("held call");
    assert_eq!(held_done, 1);
    assert_eq!(
        queued.await.expect("queued caller").expect("queued call"),
        queued_call
    );

    app.shutdown()
        .await
        .expect("the application retires cleanly");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pool_runs_as_many_calls_at_once_as_it_has_workers() {
    let Gates {
        gate,
        mut entered,
        release,
    } = gates();
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(gate.workers(2))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let calls: Vec<_> = (1..=3)
        .map(|call| {
            let pool = pool.clone();
            tokio::spawn(async move { pool.pass(call).await })
        })
        .collect();
    let running = [
        entered.recv().await.expect("one worker entered"),
        entered.recv().await.expect("the other worker entered"),
    ];
    let waiting = 6 - running[0] - running[1];
    assert_ne!(running[0], running[1]);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), entered.recv())
            .await
            .is_err(),
        "the third call waits for a free worker"
    );

    for _held in 0..3 {
        release.send(()).expect("a worker waits for release");
    }
    assert_eq!(entered.recv().await, Some(waiting));
    let mut answers = Vec::new();
    for call in calls {
        answers.push(call.await.expect("caller").expect("call"));
    }
    assert_eq!(answers, [1, 2, 3]);

    app.shutdown()
        .await
        .expect("the application retires cleanly");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_caller_leaving_a_running_pool_call_does_not_disturb_the_pool() {
    let Gates {
        gate,
        mut entered,
        release,
    } = gates();
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(gate.workers(1))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let abandoned = tokio::spawn({
        let pool = pool.clone();
        async move { pool.pass(1).await }
    });
    assert_eq!(entered.recv().await, Some(1));
    abandoned.abort();
    assert!(abandoned.await.expect_err("the caller left").is_cancelled());

    // The worker finishes the abandoned call; its outcome has no customer.
    release.send(()).expect("the abandoned call is held");
    release.send(()).expect("the next call is held");
    assert_eq!(pool.pass(2).await.expect("the pool still serves"), 2);

    app.shutdown()
        .await
        .expect("the application retires cleanly");
}

#[tokio::test]
async fn a_pool_worker_whose_method_panics_retires_and_the_rest_keep_serving() {
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(Counter::default().workers(2).unsupervised())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    assert!(matches!(pool.fail().await, Err(LocalCallError::Unanswered)));
    assert_eq!(pool.increment(5).await.expect("the other worker serves"), 5);
    assert_eq!(
        pool.increment(5).await.expect("the other worker serves"),
        10
    );

    let report = app
        .shutdown_with_report()
        .await
        .expect("every actor is joined");
    // The pool's outcome customer and its queue.
    assert_eq!(report.actors().len(), 2);
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
}

#[tokio::test]
async fn a_pool_of_zero_workers_refuses_startup() {
    let mut app = App::begin().open().await.expect("the application opens");
    let refused = app
        .actor(Counter::default().workers(0))
        .await
        .expect_err("a pool needs a worker");
    let StartupError::NoWorkers { actor, started } = refused else {
        panic!("expected a pool without workers, got {refused:?}");
    };
    assert_eq!(actor, type_name::<Counter>());
    assert!(started.actors().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutting_a_pool_down_returns_its_queued_call_unrun() {
    let Gates {
        gate,
        mut entered,
        release,
    } = gates();
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(gate.workers(1).backlog(1))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let held = tokio::spawn({
        let pool = pool.clone();
        async move { pool.pass(1).await }
    });
    assert_eq!(entered.recv().await, Some(1));
    let mut queued = Box::pin(pool.pass(2));
    assert!(poll_once(&mut queued).await.is_pending());
    // The third call reaches the pool after the second. The full backlog
    // refuses it, which proves the second waits in the pool's queue.
    let refused = pool.pass(3).await.expect_err("the backlog is full");
    assert!(
        matches!(
            refused,
            LocalCallError::Refused(AdmissionRejection::BacklogFull)
        ),
        "expected a full backlog, got {refused:?}"
    );

    // One poll submits the pool's shutdown request; only then is the worker
    // released, so the pool returns the queued call instead of running it.
    let mut shutdown = Box::pin(app.shutdown_with_report());
    assert!(poll_once(&mut shutdown).await.is_pending());
    release.send(()).expect("the first call is held");

    let returned = timeout(Duration::from_secs(10), queued)
        .await
        .expect("the queued call is settled")
        .expect_err("the pool returned the queued call");
    assert!(
        matches!(
            returned,
            LocalCallError::Returned(QueuedReturnReason::PoolShutdown)
        ),
        "expected the queued call returned at shutdown, got {returned:?}"
    );
    assert_eq!(held.await.expect("caller").expect("the held call"), 1);
    let report = shutdown.await.expect("every actor is joined");
    // The pool's outcome customer and its queue.
    assert_eq!(report.actors().len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_left_unread_at_shutdown_is_answered_unread() {
    let Gates {
        gate,
        mut entered,
        release,
    } = gates();
    let mut app = App::begin().open().await.expect("the application starts");
    let actor = app.actor(gate).await.expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let held = tokio::spawn({
        let actor = actor.clone();
        async move { actor.pass(1).await }
    });
    assert_eq!(entered.recv().await, Some(1));
    let mut unread = Box::pin(actor.pass(2));
    assert!(poll_once(&mut unread).await.is_pending());
    // The shutdown request waits on the control lane, which the actor reads
    // before its waiting call once the held call returns.
    let mut shutdown = Box::pin(app.shutdown_with_report());
    assert!(poll_once(&mut shutdown).await.is_pending());
    release.send(()).expect("the first call is held");

    assert_eq!(held.await.expect("caller").expect("the held call"), 1);
    let unanswered = timeout(Duration::from_secs(10), unread)
        .await
        .expect("the unread call is settled")
        .expect_err("the actor never read the call");
    assert!(
        matches!(unanswered, LocalCallError::Unread),
        "expected an unread call, got {unanswered:?}"
    );
    let report = shutdown.await.expect("every actor is joined");
    let [retired] = report.actors() else {
        panic!("expected one retired actor");
    };
    assert_eq!(retired.unread_count(), 1);
    assert_eq!(
        retired
            .unread::<MessageOf<Gate>>()
            .expect("the typed unread calls")
            .len(),
        1
    );
}

#[tokio::test]
async fn every_stopped_waiter_observes_one_stop_request() {
    let mut app = App::begin().open().await.expect("the application starts");
    app.actor(Counter::default())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let first = tokio::spawn(app.stopped());
    let second = tokio::spawn(app.stopped());
    tokio::task::yield_now().await;

    app.stop_handle().stop();
    timeout(Duration::from_secs(5), first)
        .await
        .expect("the first waiter wakes")
        .expect("the first waiter joins");
    timeout(Duration::from_secs(5), second)
        .await
        .expect("the second waiter wakes")
        .expect("the second waiter joins");
    timeout(Duration::from_secs(5), app.stopped())
        .await
        .expect("a later waiter observes the earlier request");

    app.shutdown()
        .await
        .expect("the application retires cleanly");
}

/// Method arguments may reuse the generated code's own names, and methods
/// may take and return `Self`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Echo {
    last: u64,
}

#[bombay::actor]
impl Echo {
    const fn echo(&self, reply: u64) -> Self {
        Self {
            last: self.last + reply,
        }
    }

    fn remember(&mut self, bombay_reply: Self) -> u64 {
        *self = bombay_reply;
        self.last
    }
}

#[tokio::test]
async fn method_arguments_named_like_generated_code_and_self_types_reach_the_actor() {
    let mut app = App::begin().open().await.expect("the application starts");
    let echo = app
        .actor(Echo::default())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    assert_eq!(echo.echo(7).await.expect("echo"), Echo { last: 7 });
    assert_eq!(echo.remember(Echo { last: 9 }).await.expect("remember"), 9);

    app.shutdown()
        .await
        .expect("the application retires cleanly");
}

struct Brittle {
    pings: u8,
}

#[bombay::actor]
impl Brittle {
    const fn ping(&mut self) -> u8 {
        self.pings += 1;
        self.pings
    }
}

impl Drop for Brittle {
    fn drop(&mut self) {
        panic!("the actor's destructor fails");
    }
}

#[tokio::test]
async fn a_panicking_actor_destructor_makes_shutdown_unclean_without_unwinding() {
    let mut app = App::begin().open().await.expect("the application starts");
    let brittle = app
        .actor(Brittle { pings: 0 })
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    assert_eq!(brittle.ping().await.expect("ping"), 1);

    let unclean = app
        .shutdown()
        .await
        .expect_err("the destructor's panic is reported");
    let ShutdownError::Unclean { report } = unclean else {
        panic!("expected an unclean shutdown, got {unclean:?}");
    };
    let [brittle] = report.actors() else {
        panic!("expected one retired actor");
    };
    assert_eq!(
        brittle.retirement().failures(),
        ActorFailureAssessment::FailuresFound
    );
    assert!(brittle.join_error().is_some_and(JoinError::is_panic));
}

/// An actor that refuses to start only after a while, so its supervisor
/// keeps answering readiness questions until then.
struct SlowRefuser;

#[bombay::actor(message = Never, error = Refusal)]
impl SlowRefuser {
    fn init(&mut self) -> BehaviorActed<Self> {
        std::thread::sleep(Duration::from_millis(200));
        Err(Refusal)
    }
}

/// A supervised actor whose every start fails, registered through the
/// public traits a `#[bombay::actor]` impl implements.
#[derive(Clone)]
struct Unstartable;

impl RegisteredActor for Unstartable {
    type Behavior = StopOnShutdown<SlowRefuser>;
    type Client = LocalClient<Self>;

    fn into_behavior(self) -> Self::Behavior {
        SlowRefuser.stop_on_shutdown()
    }
}

impl MethodCalls for Unstartable {
    type Call = Never;

    fn answer(&mut self, call: Never) -> ActorAnswer<Self> {
        match call {}
    }
}

// Startup keeps asking the supervisor whether its actor is ready while the
// actor starts, so the supervisor stops with a question in its mailbox.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_supervisor_that_stops_before_its_actor_is_ready_refuses_startup() {
    let mut app = App::begin().open().await.expect("the application opens");
    let refused = timeout(
        Duration::from_secs(10),
        app.actor(
            Unstartable
                .supervise()
                .restart_limit(0, Duration::from_secs(60)),
        ),
    )
    .await
    .expect("startup settles instead of waiting for readiness forever")
    .expect_err("the supervisor stops before its actor is ready");
    let StartupError::Stopped { actor, started } = refused else {
        panic!("expected a stopped supervisor, got {refused:?}");
    };
    assert_eq!(actor, type_name::<Unstartable>());
    // The supervisor itself started and was joined.
    assert_eq!(started.actors().len(), 1);
}

#[tokio::test]
async fn a_supervised_actor_restarts_from_its_registered_state() {
    let mut app = App::begin().open().await.expect("the application starts");
    let counter = app
        .actor(Counter { value: 7 }.supervise())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    assert!(calls::local(&counter).recipient().is_some());

    assert_eq!(counter.increment(1).await.expect("increment"), 8);
    assert!(matches!(
        counter.fail().await,
        Err(LocalCallError::Unanswered)
    ));
    let restarted = loop {
        if let Ok(value) = counter.value().await {
            break value;
        }
        tokio::task::yield_now().await;
    };
    assert_eq!(restarted, 7);

    let report = app
        .shutdown_with_report()
        .await
        .expect("every actor is joined");
    assert_eq!(report.actors().len(), 1);
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
}

/// An actor whose only method reports its run and then panics.
#[derive(Clone)]
struct Fragile {
    runs: AsyncSender<()>,
}

#[bombay::actor]
impl Fragile {
    fn run(&mut self) {
        self.runs.try_send(()).expect("the test counts each run");
        panic!("the fragile actor always fails");
    }
}

#[tokio::test]
async fn a_supervisor_stops_once_restarts_exceed_the_limit() {
    // The registered actor and its single allowed replacement each run once.
    let (runs, mut ran) = channel(2);
    let mut app = App::begin().open().await.expect("the application starts");
    let fragile = app
        .actor(
            Fragile { runs }
                .supervise()
                .restart_limit(1, Duration::from_secs(60)),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let stopped = app.stopped();
    tokio::pin!(stopped);
    loop {
        tokio::select! {
            biased;
            () = &mut stopped => break,
            failed = fragile.run() => assert!(failed.is_err(), "the method always panics"),
        }
    }
    // The registered actor ran once and its single allowed replacement once.
    drop(fragile);
    let report = app
        .shutdown_with_report()
        .await
        .expect("every actor is joined");
    assert_eq!(report.actors().len(), 1);
    let mut runs = 0_u32;
    while ran.recv().await.is_some() {
        runs += 1;
    }
    assert_eq!(runs, 2);
}

struct Doubler;

#[bombay::actor(sends = InterpreterRequests<ReplyToCaller<u32>>)]
impl Doubler {
    #[allow(
        clippy::unused_self,
        clippy::unnecessary_wraps,
        reason = "a behavior transition is a state-capable, fallible fold"
    )]
    fn receive(&mut self, request: Double) -> BehaviorActed<Self> {
        Ok(Actions::send(InterpreterRequests::one(
            request.reply.respond(request.value * 2),
        )))
    }
}

struct Double {
    value: u32,
    reply: Reply<u32>,
}

#[tokio::test]
async fn a_raw_behavior_registers_under_its_stopping_wrapper() {
    let mut app = App::begin().open().await.expect("the application starts");
    let doubler = app
        .actor(Doubler.stop_on_shutdown())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let answer = doubler
        .call(|reply| Double { value: 21, reply })
        .await
        .expect("the raw behavior answers");
    assert_eq!(answer, 42);

    app.shutdown()
        .await
        .expect("the application retires cleanly");
}

#[tokio::test]
async fn a_launched_behavior_retires_with_the_application() {
    let mut app = App::begin().open().await.expect("the application starts");
    app.actor(Counter::default())
        .await
        .expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let doubler = app
        .launch(Doubler.stop_on_shutdown())
        .await
        .expect("the behavior launches");

    let answer = app
        .call_to(&doubler.established_recipient(), |reply| Double {
            value: 4,
            reply,
        })
        .await
        .expect("the launched behavior answers");
    assert_eq!(answer, 8);

    let report = app
        .shutdown_with_report()
        .await
        .expect("every actor is joined");
    let retired: Vec<_> = report.actors().iter().map(RetiredActor::actor).collect();
    // Rows keep registration order; retirement runs in reverse.
    assert_eq!(
        retired,
        [
            type_name::<Counter>(),
            type_name::<StopOnShutdown<Doubler>>(),
        ]
    );
}

struct Herald {
    audience: EstablishedRecipient<MessageProtocol<MailAddr, u32>>,
}

#[bombay::actor(message = Never, sends = pub(crate) {
    notices: Vec<EstablishedDelivery<MessageProtocol<MailAddr, u32>>>
})]
impl Herald {
    #[expect(
        clippy::unnecessary_wraps,
        reason = "an initializer returns the behavior's fallible result"
    )]
    fn init(&mut self) -> BehaviorActed<Self> {
        Ok(Actions::cont().with_send(EstablishedDelivery::new(self.audience.clone(), 7)))
    }
}

#[tokio::test]
async fn a_mailbox_established_before_start_belongs_to_the_started_application() {
    let app = App::begin();
    let mut audience = app
        .external::<MessageProtocol<MailAddr, u32>>()
        .expect("a new application has addresses left");
    let mut app = app.open().await.expect("the application opens");
    app.actor(
        Herald {
            audience: audience.recipient(),
        }
        .stop_on_shutdown(),
    )
    .await
    .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let notice = audience
        .receive()
        .await
        .expect("the registered actor reaches the earlier mailbox");
    assert_eq!(notice.message, 7);
    // One allocator numbers the mailbox and every actor started after it.
    assert_ne!(notice.from, audience.address());

    app.shutdown()
        .await
        .expect("the application retires cleanly");
}

#[cfg(feature = "remote")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PortObservation {
    Listening,
    Closed,
}

#[cfg(feature = "remote")]
fn observe_port(port: u16) -> PortObservation {
    match TcpStream::connect(("localhost", port)) {
        Ok(connection) => {
            drop(connection);
            PortObservation::Listening
        }
        Err(error) if error.kind() == ErrorKind::ConnectionRefused => PortObservation::Closed,
        Err(error) => panic!("unexpected error probing localhost:{port}: {error}"),
    }
}

#[cfg(feature = "remote")]
struct MeshPortProbe {
    port: u16,
    observations: Arc<Mutex<Vec<PortObservation>>>,
}

#[cfg(feature = "remote")]
#[bombay::actor(message = Never)]
impl MeshPortProbe {
    #[expect(
        clippy::unnecessary_wraps,
        reason = "an initializer returns the behavior's fallible result"
    )]
    fn init(&mut self) -> BehaviorActed<Self> {
        self.observations
            .lock()
            .expect("no observation writer panicked")
            .push(observe_port(self.port));
        Ok(Actions::cont())
    }
}

#[cfg(feature = "remote")]
impl Drop for MeshPortProbe {
    fn drop(&mut self) {
        self.observations
            .lock()
            .expect("no observation writer panicked")
            .push(observe_port(self.port));
    }
}

#[cfg(feature = "remote")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_actor_startup_refusal_closes_the_opened_mesh_and_releases_its_tls_port() {
    const HOST: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const SECRET: u64 = 0x5eed;

    timeout(Duration::from_secs(30), async {
        let reserved = reserve_listener();
        let port = reserved.local_addr().expect("the port is bound").port();
        let address = format!("localhost:{port}");
        drop(reserved);

        let host_aid: NodeAid = HOST.parse().expect("a valid test node AID");
        let deployment =
            DeploymentId::try_from(Box::<str>::from("startup-refusal")).expect("valid deployment");
        let listening = Network::peer(Some(endpoints(vec![address.clone()])), None);
        let observations = Arc::new(Mutex::new(Vec::new()));

        let mut app = App::begin()
            .test_identity(SimulatedMeshIdentity::new(
                host_aid.clone(),
                deployment.clone(),
                listening,
                SECRET,
            ))
            .open()
            .await
            .expect("the application opens");
        app.actor(
            MeshPortProbe {
                port,
                observations: Arc::clone(&observations),
            }
            .stop_on_shutdown(),
        )
        .await
        .expect("the earlier registrations start");
        let refused = app
            .actor(Refuser.stop_on_shutdown())
            .await
            .expect_err("the second actor refuses to initialize");
        let StartupError::Actor {
            actor,
            phase,
            started,
            ..
        } = refused
        else {
            panic!("expected an actor startup failure, got {refused:?}");
        };
        assert_eq!(actor, type_name::<StopOnShutdown<Refuser>>());
        assert_eq!(phase, LaunchPhase::InitializationRejected);
        let retired: Vec<_> = started.actors().iter().map(RetiredActor::actor).collect();
        assert_eq!(retired, [type_name::<StopOnShutdown<MeshPortProbe>>()]);
        assert_eq!(
            started.assessment().retirement(),
            RetirementAssessment::Established
        );
        // The mesh TLS listener was open during startup. It closes last, once the
        // earlier actors retired, so their replies still have a transport.
        assert_eq!(
            *observations.lock().expect("no observation writer panicked"),
            [PortObservation::Listening, PortObservation::Listening]
        );
        assert_eq!(observe_port(port), PortObservation::Closed);

        // The first mesh's TLS listener port must already be released when
        // the refused registration returns, so a fresh application can immediately bind it.
        let rebound = Network::peer(Some(endpoints(vec![address])), None);
        let mut successor = App::begin()
            .test_identity(SimulatedMeshIdentity::new(
                host_aid, deployment, rebound, SECRET,
            ))
            .open()
            .await
            .expect("the released TLS listener port is immediately reusable");
        let counter = successor
            .actor(Counter::default())
            .await
            .expect("the released TLS listener port is immediately reusable");
        let successor = successor
            .ready()
            .await
            .expect("the released TLS listener port is immediately reusable");
        assert_eq!(
            counter.increment(1).await.expect("successor actor answers"),
            1
        );
        successor
            .shutdown()
            .await
            .expect("the successor application retires cleanly");
    })
    .await
    .expect("startup refusal mesh close finishes in bound");
}

#[derive(Clone)]
struct TrackedKey {
    name: String,
    dropped: Option<AsyncSender<()>>,
}

impl TrackedKey {
    const fn plain(name: String) -> Self {
        Self {
            name,
            dropped: None,
        }
    }

    const fn tracked(name: String, dropped: AsyncSender<()>) -> Self {
        Self {
            name,
            dropped: Some(dropped),
        }
    }
}

impl PartialEq for TrackedKey {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for TrackedKey {}

impl PartialOrd for TrackedKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TrackedKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.name.cmp(&other.name)
    }
}

impl Hash for TrackedKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl Drop for TrackedKey {
    fn drop(&mut self) {
        if let Some(dropped) = self.dropped.take() {
            let _notified = dropped.try_send(());
        }
    }
}

enum RetiringGateCall {
    Pass(u32, CallReply<u32>),
    Fail(CallReply<u32>),
    RetiringProbe,
}

#[derive(Clone)]
struct RetiringGate {
    gate: Gate,
}

impl RegisteredActor for RetiringGate {
    type Behavior = StopOnShutdown<MethodActor<Self>>;
    type Client = LocalClient<Self>;

    fn into_behavior(self) -> Self::Behavior {
        MethodActor::new(self).stop_on_shutdown()
    }
}

impl MethodCalls for RetiringGate {
    type Call = RetiringGateCall;

    fn answer(&mut self, call: Self::Call) -> ActorAnswer<Self> {
        match call {
            RetiringGateCall::Pass(value, reply) => reply.respond(self.gate.pass(value)).into(),
            RetiringGateCall::Fail(reply) => reply.respond(self.gate.fail()).into(),
            RetiringGateCall::RetiringProbe => {
                panic!("RetiringProbe is only sent after KeyedPool entered Retiring")
            }
        }
    }

    fn settle_unread(call: &mut Self::Call) {
        match call {
            RetiringGateCall::Pass(_, reply) | RetiringGateCall::Fail(reply) => {
                reply.settle_unread();
            }
            RetiringGateCall::RetiringProbe => {}
        }
    }
}

impl UnstashedCalls for RetiringGate {}

#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct OpaqueKey(u64);

fn assert_boundary_traits<T: Send + Sync + Unpin>() {}

/// Keys to try until one reaches another worker than an earlier key did. Each
/// pool seeds its own hasher, so only asking the pool tells which worker a key
/// reaches.
fn candidate_keys() -> impl Iterator<Item = String> {
    (0..1024_u64).map(|index| format!("shard-{index}"))
}

#[test]
fn pool_and_keyed_pool_boundary_types_implement_send_sync_unpin_clone_and_debug() {
    assert_boundary_traits::<Pooled<Counter>>();
    assert_boundary_traits::<KeyedPooled<Counter, String>>();
    assert_boundary_traits::<KeyedPooled<Counter, OpaqueKey>>();
    assert_boundary_traits::<KeyedPoolRef<Counter, String>>();
    assert_boundary_traits::<KeyedPoolRef<Counter, OpaqueKey>>();
    assert_boundary_traits::<LocalCallError>();

    assert_eq!(
        KeyedPooled::<Counter, String>::DEFAULT_BINDING_CAPACITY.get(),
        1024
    );
    assert_eq!(
        Pooled::<Counter>::DEFAULT_RESTART_LIMIT,
        Supervised::<Counter>::DEFAULT_RESTART_LIMIT
    );
    assert_eq!(
        KeyedPooled::<Counter, String>::DEFAULT_RESTART_LIMIT,
        Supervised::<Counter>::DEFAULT_RESTART_LIMIT
    );

    let pooled = Counter::default()
        .keyed_workers::<OpaqueKey>(2)
        .bindings(NonZeroUsize::new(8).expect("non-zero"))
        .backlog(4)
        .supervise();
    let cloned = pooled.clone();
    assert!(format!("{cloned:?}").contains("KeyedPooled"));
}

#[tokio::test]
async fn a_supervised_pool_replaces_failed_workers_without_replaying_the_failed_call() {
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(Counter { value: 10 }.workers(1).supervise())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    assert_eq!(pool.increment(3).await.expect("initial increment"), 13);
    assert!(matches!(pool.fail().await, Err(LocalCallError::Unanswered)));
    assert_eq!(pool.value().await.expect("replacement worker serves"), 10);

    let report = app
        .shutdown_with_report()
        .await
        .expect("every actor is joined");
    assert_eq!(report.actors().len(), 2);
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::FailuresFound
    );
}

#[tokio::test]
async fn a_supervised_pool_stops_once_worker_restarts_exceed_the_limit() {
    let (runs, mut ran) = channel(2);
    let mut app = App::begin().open().await.expect("the application starts");
    let fragile = app
        .actor(
            Fragile { runs }
                .workers(1)
                .restart_limit(1, Duration::from_secs(60)),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let stopped = app.stopped();
    tokio::pin!(stopped);
    loop {
        tokio::select! {
            biased;
            () = &mut stopped => break,
            failed = fragile.run() => assert!(failed.is_err(), "the method always panics"),
        }
    }
    drop(fragile);
    let report = app
        .shutdown_with_report()
        .await
        .expect("every actor is joined");
    assert_eq!(report.actors().len(), 2);
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::FailuresFound
    );
    let mut count = 0_u32;
    while ran.recv().await.is_some() {
        count += 1;
    }
    assert_eq!(count, 2);
}

#[tokio::test]
async fn a_keyed_pool_of_zero_workers_refuses_startup() {
    let mut app = App::begin().open().await.expect("the application opens");
    let refused = app
        .actor(Counter::default().keyed_workers::<String>(0))
        .await
        .expect_err("a keyed pool needs at least one worker");
    let StartupError::NoWorkers { actor, started } = refused else {
        panic!("expected a pool without workers, got {refused:?}");
    };
    assert_eq!(actor, type_name::<Counter>());
    assert!(started.actors().is_empty());
}

#[tokio::test]
async fn registering_a_keyed_pool_for_a_duplicate_actor_refuses_startup() {
    let mut app = App::begin().open().await.expect("the application opens");
    app.actor(Counter::default())
        .await
        .expect("the earlier registrations start");
    let plain_then_keyed = app
        .actor(Counter::default().keyed_workers::<String>(2))
        .await
        .expect_err("plain and keyed registrations of one actor conflict");
    let StartupError::DuplicateActor { actor, started } = plain_then_keyed else {
        panic!("expected DuplicateActor, got {plain_then_keyed:?}");
    };
    assert_eq!(actor, type_name::<Counter>());
    assert_eq!(retired_names(&started), [type_name::<Counter>()]);

    let mut app = App::begin().open().await.expect("the application opens");
    app.actor(Counter::default().workers(2))
        .await
        .expect("the earlier registrations start");
    let fifo_then_keyed = app
        .actor(Counter::default().keyed_workers::<String>(2))
        .await
        .expect_err("FIFO and keyed registrations of one actor conflict");
    let StartupError::DuplicateActor { actor, started } = fifo_then_keyed else {
        panic!("expected DuplicateActor, got {fifo_then_keyed:?}");
    };
    assert_eq!(actor, type_name::<Counter>());
    // A pool also runs the actor that collects the outcomes of its workers.
    let retired = retired_names(&started);
    assert_eq!(
        (retired.len(), retired.last()),
        (2, Some(&type_name::<Counter>()))
    );

    let mut app = App::begin().open().await.expect("the application opens");
    app.actor(Counter::default().keyed_workers::<String>(2))
        .await
        .expect("the earlier registrations start");
    let two_keyed = app
        .actor(Counter::default().keyed_workers::<u64>(2))
        .await
        .expect_err("two keyed registrations of one actor conflict even across key types");
    let StartupError::DuplicateActor { actor, started } = two_keyed else {
        panic!("expected DuplicateActor, got {two_keyed:?}");
    };
    assert_eq!(actor, type_name::<Counter>());
    let retired = retired_names(&started);
    assert_eq!(
        (retired.len(), retired.last()),
        (2, Some(&type_name::<Counter>()))
    );
}

#[tokio::test]
async fn a_keyed_pool_routes_each_key_with_affinity_and_enforces_binding_capacity() {
    let log = RetirementLog::default();
    // Register plain actors both before and after KeyedPooled so both
    // SelectKeyedPool<..., Inside<_>> and SelectActor skipping past KeyedPooled
    // are verified at runtime.
    let mut app = App::begin().open().await.expect("the application starts");
    let first = app
        .actor(First {
            log: Arc::clone(&log),
        })
        .await
        .expect("the application starts");
    let shards = app
        .actor(
            Counter::default()
                .keyed_workers::<String>(2)
                .bindings(NonZeroUsize::new(1).expect("non-zero"))
                .retention(KeyRetentionPolicy::RejectWhenFull),
        )
        .await
        .expect("the application starts");
    let echo = app
        .actor(Echo::default())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    assert_eq!(first.logged().await.expect("first answers"), 0);
    assert_eq!(echo.echo(2).await.expect("echo answers"), Echo { last: 2 });
    assert!(format!("{shards:?}").contains("KeyedPoolRef"));

    let alpha = shards.for_key("alpha");
    assert!(calls::local(&alpha).recipient().is_none());
    assert_eq!(alpha.increment(3).await.expect("first alpha call"), 3);
    assert_eq!(
        shards
            .clone()
            .for_key("alpha")
            .increment(4)
            .await
            .expect("second alpha call stays on same worker"),
        7
    );

    let refused = shards
        .for_key("beta")
        .value()
        .await
        .expect_err("binding capacity of 1 refuses a second distinct key");
    assert!(
        matches!(
            refused,
            LocalCallError::KeyedRefused(KeyedAdmissionRejection::BindingCapacityExhausted)
        ),
        "expected BindingCapacityExhausted, got {refused:?}"
    );
    assert_eq!(alpha.value().await.expect("alpha remains bound"), 7);

    app.shutdown()
        .await
        .expect("the keyed pool retires cleanly with retained bindings");
    assert_eq!(*log.lock().expect("no log writer panicked"), [1]);
}

#[tokio::test]
async fn a_temporary_keyed_pool_retires_a_panicking_shard_and_refuses_its_key() {
    let mut app = App::begin().open().await.expect("the application starts");
    let shards = app
        .actor(Counter::default().keyed_workers::<String>(2).unsupervised())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let healthy = shards.for_key("healthy");
    assert_eq!(healthy.increment(2).await.expect("healthy shard"), 2);
    let mut apart = None;
    for key in candidate_keys() {
        let shard = shards.for_key(key);
        if shard.value().await.expect("each shard answers") == 0 {
            apart = Some(shard);
            break;
        }
    }
    let doomed = apart.expect("some key reaches the other worker");
    assert!(matches!(
        doomed.fail().await,
        Err(LocalCallError::Unanswered)
    ));

    // Wait until the router processes the retired worker's ChildStopped notice.
    // A call that beats ChildStopped is queued on the failing role and returned
    // as KeyedReturned(RolePermanentlyUnavailable) once the role retires.
    let refused = timeout(Duration::from_secs(5), async {
        loop {
            match doomed.value().await {
                Err(LocalCallError::KeyedRefused(reason)) => return reason,
                other => {
                    assert!(
                        matches!(
                            other,
                            Err(LocalCallError::KeyedReturned(
                                KeyedQueuedReturnReason::RolePermanentlyUnavailable
                            ) | LocalCallError::Unread)
                        ),
                        "unexpected response while shard retires: {other:?}"
                    );
                    tokio::task::yield_now().await;
                }
            }
        }
    })
    .await
    .expect("retired shard refuses calls in bound");
    assert_eq!(refused, KeyedAdmissionRejection::RoleUnavailable);
    assert_eq!(
        healthy
            .increment(5)
            .await
            .expect("other shard keeps serving"),
        7
    );

    let report = app
        .shutdown_with_report()
        .await
        .expect("every actor is joined");
    assert_eq!(report.actors().len(), 2);
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::FailuresFound
    );
}

#[tokio::test]
async fn a_supervised_keyed_pool_replaces_failed_workers_without_replaying_the_failed_call() {
    let mut app = App::begin().open().await.expect("the application starts");
    let shards = app
        .actor(Counter { value: 5 }.keyed_workers::<String>(1).supervise())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let alpha = shards.for_key("alpha");

    assert_eq!(alpha.increment(4).await.expect("initial increment"), 9);
    assert!(matches!(
        alpha.fail().await,
        Err(LocalCallError::Unanswered)
    ));
    assert_eq!(alpha.value().await.expect("replacement shard serves"), 5);

    let report = app
        .shutdown_with_report()
        .await
        .expect("every actor is joined");
    assert_eq!(report.actors().len(), 2);
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::FailuresFound
    );
}

#[tokio::test]
async fn a_supervised_keyed_pool_stops_once_worker_restarts_exceed_the_limit() {
    let (runs, mut ran) = channel(2);
    let mut app = App::begin().open().await.expect("the application starts");
    let shards = app
        .actor(
            Fragile { runs }
                .keyed_workers::<String>(1)
                .restart_limit(1, Duration::from_secs(60)),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let fragile = shards.for_key("alpha");

    let stopped = app.stopped();
    tokio::pin!(stopped);
    loop {
        tokio::select! {
            biased;
            () = &mut stopped => break,
            failed = fragile.run() => assert!(failed.is_err(), "the method always panics"),
        }
    }
    drop((fragile, shards));
    let report = app
        .shutdown_with_report()
        .await
        .expect("every actor is joined");
    assert_eq!(report.actors().len(), 2);
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::FailuresFound
    );
    let mut count = 0_u32;
    while ran.recv().await.is_some() {
        count += 1;
    }
    assert_eq!(count, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutting_a_keyed_pool_down_returns_its_queued_call_and_finishes_in_flight_work() {
    let Gates {
        gate,
        mut entered,
        release,
    } = gates();
    let mut app = App::begin().open().await.expect("the application starts");
    let shards = app
        .actor(gate.keyed_workers::<String>(1).backlog(1))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let alpha = shards.for_key("alpha");

    let held = tokio::spawn({
        let alpha = alpha.clone();
        async move { alpha.pass(1).await }
    });
    assert_eq!(entered.recv().await, Some(1));

    let mut queued = Box::pin(alpha.pass(2));
    assert!(poll_once(&mut queued).await.is_pending());

    // A third call proves the second waits in the single role's backlog.
    let refused = alpha.pass(3).await.expect_err("role backlog is full");
    assert!(
        matches!(
            refused,
            LocalCallError::KeyedRefused(KeyedAdmissionRejection::RoleBacklogFull)
        ),
        "expected RoleBacklogFull, got {refused:?}"
    );

    let mut shutdown = Box::pin(app.shutdown_with_report());
    assert!(poll_once(&mut shutdown).await.is_pending());
    release.send(()).expect("the first call is held");

    let returned = timeout(Duration::from_secs(10), queued)
        .await
        .expect("the queued call is settled")
        .expect_err("the keyed pool returned the queued call");
    assert!(
        matches!(
            returned,
            LocalCallError::KeyedReturned(KeyedQueuedReturnReason::PoolShutdown)
        ),
        "expected KeyedReturned(PoolShutdown), got {returned:?}"
    );
    assert_eq!(held.await.expect("caller").expect("the held call"), 1);

    let report = shutdown.await.expect("every actor is joined");
    assert_eq!(report.actors().len(), 2);
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::NoFailuresFound
    );
}

/// Panic a shard other than the held one, whose full backlog refuses the call.
async fn fail_another_shard(shards: &KeyedPoolRef<RetiringGate, TrackedKey>) {
    let mut failure = None;
    for key in candidate_keys() {
        let shard = shards.for_key(TrackedKey::plain(key));
        match shard.call_method(RetiringGateCall::Fail).await {
            Err(LocalCallError::KeyedRefused(KeyedAdmissionRejection::RoleBacklogFull)) => {}
            other => {
                failure = Some(other);
                break;
            }
        }
    }
    assert!(
        matches!(failure, Some(Err(LocalCallError::Unanswered))),
        "expected shard B to fail its call, got {failure:?}"
    );
}

async fn send_retiring_probes(shard: &ActorRef<RetiringGate>) {
    for step in [
        "first Retiring probe admits into 2-slot mailbox",
        "second Retiring probe proves KeyedPool dequeued Submit(99) while Retiring",
    ] {
        timeout(
            Duration::from_secs(5),
            shard.send(RetiringGateCall::RetiringProbe),
        )
        .await
        .expect(step)
        .expect("KeyedPool still admits while Retiring");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_keyed_pool_early_stop_settles_unadmitted_submissions_as_unread() {
    let held_key = String::from("held");
    let Gates {
        gate,
        mut entered,
        release,
    } = gates();
    // MailboxCapacity::new(1) rounds to the runtime minimum of 2 slots, so
    // sending 2 follow-up probes after Submit(99) cannot complete until
    // KeyedPool has dequeued and diagnosed Submit(99) while Retiring.
    let mut app = App::begin()
        .mailbox_capacity(MailboxCapacity::new(1).expect("minimum capacity"))
        .open()
        .await
        .expect("the application starts");
    let shards = app
        .actor(
            RetiringGate { gate }
                .keyed_workers::<TrackedKey>(2)
                .backlog(1)
                .restart_limit(0, Duration::from_secs(60)),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let held_shard = shards.for_key(TrackedKey::plain(held_key.clone()));

    let held = tokio::spawn({
        let held_shard = held_shard.clone();
        async move {
            held_shard
                .call_method(|reply| RetiringGateCall::Pass(1, reply))
                .await
        }
    });
    assert_eq!(entered.recv().await, Some(1));

    let mut queued = Box::pin(held_shard.call_method(|reply| RetiringGateCall::Pass(2, reply)));
    assert!(poll_once(&mut queued).await.is_pending());
    let overflow = held_shard
        .call_method(|reply| RetiringGateCall::Pass(3, reply))
        .await
        .expect_err("role backlog is full");
    assert!(matches!(
        overflow,
        LocalCallError::KeyedRefused(KeyedAdmissionRejection::RoleBacklogFull)
    ));

    // Panic shard B with restart_limit(0): KeyedPool enters Retiring while shard A
    // is still held, returning queued call 2 as PoolShutdown. A key that reaches
    // shard A too meets its full backlog and runs nothing.
    fail_another_shard(&shards).await;
    let returned = timeout(Duration::from_secs(5), queued)
        .await
        .expect("queued call returns when early StopPool begins retiring")
        .expect_err("queued call was not executed");
    assert!(matches!(
        returned,
        LocalCallError::KeyedReturned(KeyedQueuedReturnReason::PoolShutdown)
    ));

    let (diagnosed_tx, mut diagnosed_rx) = channel(2);
    let retiring_ref = shards.for_key(TrackedKey::tracked(held_key, diagnosed_tx));
    let mut unadmitted =
        Box::pin(retiring_ref.call_method(|reply| RetiringGateCall::Pass(99, reply)));
    assert!(poll_once(&mut unadmitted).await.is_pending());
    send_retiring_probes(&held_shard).await;
    assert!(
        poll_once(&mut unadmitted).await.is_pending(),
        "strong PoolJob custody in pending_admission prevents premature Unanswered while Retiring"
    );

    release.send(()).expect("call 1 is held");
    assert_eq!(
        held.await
            .expect("caller")
            .expect("in-flight call completes"),
        1
    );

    let settled = timeout(Duration::from_secs(5), unadmitted)
        .await
        .expect("early KeyedPool stop settles unadmitted submissions promptly before app.shutdown")
        .expect_err("unadmitted call was never executed");
    assert!(
        matches!(settled, LocalCallError::Unread),
        "expected Unread, got {settled:?}"
    );
    timeout(Duration::from_secs(5), diagnosed_rx.recv())
        .await
        .expect("KeyedPool disposed its Retiring diagnostic before app.shutdown")
        .expect("the diagnosed submission's key dropped");
    timeout(Duration::from_secs(5), app.stopped())
        .await
        .expect("app.stopped wakes on early StopPool");

    let report = app
        .shutdown_with_report()
        .await
        .expect("every actor is joined");
    assert_eq!(report.actors().len(), 2);
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::FailuresFound
    );
}
