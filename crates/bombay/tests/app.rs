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
#[cfg(feature = "remote")]
use bombay::ports::identity::{DeploymentId, NodeAid};
use bombay::prelude::*;
#[cfg(feature = "remote")]
use bombay::remote::Network;
#[cfg(feature = "remote")]
use bombay::testing::SimulatedMeshIdentity;
use bombay::{
    ActorFailureAssessment, Answer, LaunchPhase, LocalClient, MessageOf, RetiredActor,
    RetirementAssessment,
};
use core::any::type_name;
use core::future::{Future, poll_fn};
use core::pin::Pin;
use core::task::Poll;
use core::time::Duration;
#[cfg(feature = "remote")]
use network_support::certificates::{Holder, deployment_roots, endpoints};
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
    let app = App::new()
        .actor(Counter { value: 40 })
        .start()
        .await
        .expect("the application starts");
    let counter = app.actor::<Counter, _>();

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
}

/// Poll `future` exactly once: enough to admit a call into a mailbox with
/// room, or to submit a shutdown request.
async fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    poll_fn(|context| Poll::Ready(Pin::new(&mut *future).poll(context))).await
}

#[tokio::test]
async fn registering_one_actor_type_twice_refuses_startup_before_starting_any() {
    let refused = App::new()
        .actor(Counter::default())
        .actor(Counter::default())
        .start()
        .await
        .expect_err("the second registration is a duplicate");
    let StartupError::DuplicateActor { actor, started } = refused else {
        panic!("expected a duplicate actor, got {refused:?}");
    };
    assert_eq!(actor, type_name::<Counter>());
    assert!(started.actors().is_empty());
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
    let refused = App::new()
        .actor(First {
            log: Arc::clone(&log),
        })
        .actor(Second {
            log: Arc::clone(&log),
        })
        .actor(Refuser.stop_on_shutdown())
        .start()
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
    let app = App::new()
        .actor(Counter::default())
        .start()
        .await
        .expect("the application starts");
    let counter = app.actor::<Counter, _>();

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
    let app = App::new()
        .actor(Counter::default())
        .start()
        .await
        .expect("the application starts");
    let counter = app.actor::<Counter, _>();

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
    let app = App::new()
        .actor(gate.workers(1).backlog(1))
        .start()
        .await
        .expect("the application starts");
    let pool = app.actor::<Gate, _>();
    assert!(ActorRef::local(&pool).recipient().is_none());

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

    release.send(()).expect("the first call is held");
    assert_eq!(held.await.expect("caller").expect("held call"), 1);
    assert_eq!(entered.recv().await, Some(queued_call));
    release.send(()).expect("the queued call is held");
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
    let app = App::new()
        .actor(gate.workers(2))
        .start()
        .await
        .expect("the application starts");
    let pool = app.actor::<Gate, _>();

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
    let app = App::new()
        .actor(gate.workers(1))
        .start()
        .await
        .expect("the application starts");
    let pool = app.actor::<Gate, _>();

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
    let app = App::new()
        .actor(Counter::default().workers(2))
        .start()
        .await
        .expect("the application starts");
    let pool = app.actor::<Counter, _>();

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
    let refused = App::new()
        .actor(Counter::default().workers(0))
        .start()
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
    let app = App::new()
        .actor(gate.workers(1).backlog(1))
        .start()
        .await
        .expect("the application starts");
    let pool = app.actor::<Gate, _>();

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
    let app = App::new()
        .actor(gate)
        .start()
        .await
        .expect("the application starts");
    let actor = app.actor::<Gate, _>();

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
    let app = App::new()
        .actor(Counter::default())
        .start()
        .await
        .expect("the application starts");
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
    let app = App::new()
        .actor(Echo::default())
        .start()
        .await
        .expect("the application starts");
    let echo: ActorRef<Echo> = app.actor();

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
    let app = App::new()
        .actor(Brittle { pings: 0 })
        .start()
        .await
        .expect("the application starts");
    assert_eq!(app.actor::<Brittle, _>().ping().await.expect("ping"), 1);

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

    fn answer(&mut self, call: Never) -> Answer {
        match call {}
    }
}

// Startup keeps asking the supervisor whether its actor is ready while the
// actor starts, so the supervisor stops with a question in its mailbox.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_supervisor_that_stops_before_its_actor_is_ready_refuses_startup() {
    let refused = timeout(
        Duration::from_secs(10),
        App::new()
            .actor(
                Unstartable
                    .supervise()
                    .restart_limit(0, Duration::from_secs(60)),
            )
            .start(),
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
    let app = App::new()
        .actor(Counter { value: 7 }.supervise())
        .start()
        .await
        .expect("the application starts");
    let counter = app.actor::<Counter, _>();
    assert!(ActorRef::local(&counter).recipient().is_some());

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
    let app = App::new()
        .actor(
            Fragile { runs }
                .supervise()
                .restart_limit(1, Duration::from_secs(60)),
        )
        .start()
        .await
        .expect("the application starts");
    let fragile = app.actor::<Fragile, _>();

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
    let app = App::new()
        .actor(Doubler.stop_on_shutdown())
        .start()
        .await
        .expect("the application starts");
    let doubler = app.actor::<StopOnShutdown<Doubler>, _>();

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
    let mut app = App::new()
        .actor(Counter::default())
        .start()
        .await
        .expect("the application starts");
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
    let app = App::new();
    let mut audience = app
        .external::<MessageProtocol<MailAddr, u32>>()
        .expect("a new application has addresses left");
    let app = app
        .actor(
            Herald {
                audience: audience.recipient(),
            }
            .stop_on_shutdown(),
        )
        .start()
        .await
        .expect("the application starts");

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
        let listening = Network::peer(
            Some(endpoints(&Holder::Recipient, vec![address.clone()])),
            None,
            deployment_roots(),
        );
        let observations = Arc::new(Mutex::new(Vec::new()));

        let refused = App::new()
            .test_identity(SimulatedMeshIdentity::new(
                host_aid.clone(),
                deployment.clone(),
                listening,
                SECRET,
            ))
            .actor(
                MeshPortProbe {
                    port,
                    observations: Arc::clone(&observations),
                }
                .stop_on_shutdown(),
            )
            .actor(Refuser.stop_on_shutdown())
            .start()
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
        // The mesh TLS listener was open during startup and already closed
        // before earlier actors retired.
        assert_eq!(
            *observations.lock().expect("no observation writer panicked"),
            [PortObservation::Listening, PortObservation::Closed]
        );
        assert_eq!(observe_port(port), PortObservation::Closed);

        // The first mesh's TLS listener port must already be released when
        // App::start returns, so a fresh application can immediately bind it.
        let rebound = Network::peer(
            Some(endpoints(&Holder::Recipient, vec![address])),
            None,
            deployment_roots(),
        );
        let successor = App::new()
            .test_identity(SimulatedMeshIdentity::new(
                host_aid, deployment, rebound, SECRET,
            ))
            .actor(Counter::default())
            .start()
            .await
            .expect("the released TLS listener port is immediately reusable");
        assert_eq!(
            successor
                .actor::<Counter, _>()
                .increment(1)
                .await
                .expect("successor actor answers"),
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
