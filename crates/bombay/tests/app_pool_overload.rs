//! `Pooled::shed_on_full` and `KeyedPooled::shed_on_full`: a pool with no
//! room fails a call at once, and never sheds a call it has room for. A
//! worker whose call awaits outside its turn has no room until that call
//! answers.

mod application_support;

use core::future::{Future, poll_fn};
use core::pin::Pin;
use core::task::Poll;
use std::sync::Arc;

use application_support::within;
use bombay::pool::queue::AdmissionRejection;
use bombay::pool::router::KeyedAdmissionRejection;
use bombay::prelude::*;
use bombay::{LocalCallError, MailboxCapacity, OverloadPolicy};
use tokio::sync::Semaphore;

type Pending<'call, Value> = Pin<Box<dyn Future<Output = Result<Value, LocalCallError>> + 'call>>;

async fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    poll_fn(|context| Poll::Ready(Pin::new(&mut *future).poll(context))).await
}

#[derive(Clone)]
struct Lane {
    served: u64,
    gate: Arc<Semaphore>,
    /// One permit for each call that began to await the gate.
    entered: Arc<Semaphore>,
}

impl Lane {
    fn gated() -> (Self, Arc<Semaphore>) {
        let gate = Arc::new(Semaphore::new(0));
        let lane = Self {
            served: 0,
            gate: Arc::clone(&gate),
            entered: Arc::new(Semaphore::new(0)),
        };
        (lane, gate)
    }

    /// Report that a call awaits, then wait until the gate admits it.
    fn admission(&self) -> impl Future<Output = ()> + Send + 'static {
        let (entered, gate) = (Arc::clone(&self.entered), Arc::clone(&self.gate));
        async move {
            entered.add_permits(1);
            gate.acquire()
                .await
                .expect("the gate stays open for the test")
                .forget();
        }
    }
}

#[bombay::actor]
impl Lane {
    fn serve(&mut self) -> u64 {
        self.served += 1;
        self.served
    }

    /// Hold this worker until the gate admits one call.
    fn serve_when_admitted(&mut self) -> ActorAnswer<Self> {
        let gate = Arc::clone(&self.gate);
        Answer::then(
            async move {
                gate.acquire()
                    .await
                    .expect("the gate stays open for the test")
                    .forget();
            },
            |lane: &mut Self, ()| {
                lane.served += 1;
            },
        )
    }

    /// Await the gate inside an `async fn`.
    async fn awaited(&self) -> u64 {
        self.admission().await;
        self.served
    }

    /// Await the gate inside [`ReplyHandle::respond_async`].
    fn respond_awaited(&mut self, reply: ReplyHandle<u64>) -> Answer {
        let (admission, served) = (self.admission(), self.served);
        reply.respond_async(async move {
            admission.await;
            served
        })
    }

    /// Await the gate inside [`Answer::effect`].
    fn effect_awaited(&mut self, reply: ReplyHandle<u64>) -> Vec<Answer> {
        vec![Answer::effect(self.admission()), reply.stage(self.served)]
    }

    /// Await the gate inside [`ActorAnswer::effect`].
    fn actor_effect_awaited(&mut self, reply: ReplyHandle<u64>) -> ActorAnswer<Self> {
        ActorAnswer::effect(self.admission()).and(reply.stage(self.served))
    }
}

/// Where a call awaits outside its turn.
#[derive(Clone, Copy, Debug)]
enum Awaited {
    AsyncMethod,
    RespondAsync,
    AnswerEffect,
    ActorAnswerEffect,
}

impl Awaited {
    const EVERY: [Self; 4] = [
        Self::AsyncMethod,
        Self::RespondAsync,
        Self::AnswerEffect,
        Self::ActorAnswerEffect,
    ];

    fn call(self, pool: &ActorRef<Lane>) -> Pending<'_, u64> {
        match self {
            Self::AsyncMethod => Box::pin(pool.awaited()),
            Self::RespondAsync => Box::pin(pool.respond_awaited()),
            Self::AnswerEffect => Box::pin(pool.effect_awaited()),
            Self::ActorAnswerEffect => Box::pin(pool.actor_effect_awaited()),
        }
    }
}

/// Start one call that awaits outside its turn, and wait until its worker
/// is inside that await.
async fn hold_awaiting<'pool>(
    pool: &'pool ActorRef<Lane>,
    entered: &Semaphore,
    awaited: Awaited,
) -> Pending<'pool, u64> {
    let mut held = awaited.call(pool);
    let polled = poll_once(&mut held).await;
    assert!(polled.is_pending(), "{awaited:?} waits for the gate");
    within(entered.acquire())
        .await
        .expect("the entry signal stays open for the test")
        .forget();
    held
}

/// Hold the one worker of `pool`, which has no backlog, in a call that
/// awaits outside its turn. The pool sheds every other call until that call
/// answers, and none after: `is_full` names the refusal.
async fn sheds_only_while_its_worker_awaits(
    pool: &ActorRef<Lane>,
    lane: &Lane,
    is_full: fn(&LocalCallError) -> bool,
) {
    serving(pool).await;
    for awaited in Awaited::EVERY {
        let served = within(pool.serve()).await.expect("the idle worker serves");
        let held = hold_awaiting(pool, &lane.entered, awaited).await;
        for _ in 0..32 {
            let concurrent = within(pool.serve()).await;
            let refused = concurrent.expect_err("the awaiting worker is busy");
            assert!(is_full(&refused), "{awaited:?}: got {refused:?}");
            assert!(refused.is_overloaded());
            tokio::task::yield_now().await;
        }

        lane.gate.add_permits(1);
        let answered = within(held).await;
        assert_eq!(answered.ok(), Some(served), "{awaited:?}");
        // The completion that freed the worker reached the pool before the
        // answer woke this caller.
        let sequential = within(pool.serve()).await;
        assert_eq!(sequential.ok(), Some(served + 1), "{awaited:?}");
    }
}

fn smallest_mailbox() -> MailboxCapacity {
    MailboxCapacity::new(1).expect("the smallest mailbox is valid")
}

/// Call until the pool admits one, proving a worker serves.
async fn serving(pool: &ActorRef<Lane>) {
    within(async {
        while pool.serve().await.is_err() {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

/// Hold the pool's one worker and wait until the pool counts it busy.
async fn hold_the_worker(pool: &ActorRef<Lane>) -> Pending<'_, ()> {
    let mut held: Pending<'_, ()> = Box::pin(pool.serve_when_admitted());
    let polled = poll_once(&mut held).await;
    assert!(polled.is_pending());
    held
}

#[test]
fn only_a_call_shed_under_load_is_overloaded() {
    for overloaded in [
        LocalCallError::Full,
        LocalCallError::Refused(AdmissionRejection::BacklogFull),
        LocalCallError::KeyedRefused(KeyedAdmissionRejection::RoleBacklogFull),
        LocalCallError::KeyedRefused(KeyedAdmissionRejection::BindingCapacityExhausted),
    ] {
        assert!(overloaded.is_overloaded(), "{overloaded:?} is an overload");
    }
    for other in [
        LocalCallError::Closed,
        LocalCallError::Unanswered,
        LocalCallError::Unread,
        LocalCallError::Refused(AdmissionRejection::NoRecoverableWorkers),
        LocalCallError::Refused(AdmissionRejection::ShuttingDown),
        LocalCallError::Refused(AdmissionRejection::JobCorrelationUnavailable),
        LocalCallError::KeyedRefused(KeyedAdmissionRejection::NoRecoverableWorkers),
        LocalCallError::KeyedRefused(KeyedAdmissionRejection::RoleUnavailable),
        LocalCallError::KeyedRefused(KeyedAdmissionRejection::ShuttingDown),
        LocalCallError::KeyedRefused(KeyedAdmissionRejection::UnknownSelectedRole),
    ] {
        assert!(!other.is_overloaded(), "{other:?} is not an overload");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shedding_one_worker_pool_serves_the_call_made_right_after_start() {
    for _ in 0..50 {
        let (lane, _gate) = Lane::gated();
        let mut app = App::begin().open().await.expect("the application starts");
        let pool = app
            .actor(lane.workers(1).shed_on_full())
            .await
            .expect("the application starts");
        let app = app.ready().await.expect("the application starts");

        // No warm-up: the worker may still be starting.
        let served = within(pool.serve()).await;
        assert_eq!(served.ok(), Some(1));
        app.shutdown().await.expect("the application retires");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sequential_caller_of_a_shedding_one_worker_pool_is_never_shed() {
    let (lane, _gate) = Lane::gated();
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(lane.workers(1).shed_on_full())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    for call in 1..=500_u64 {
        let served = within(pool.serve()).await;
        assert_eq!(served.ok(), Some(call));
    }
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shedding_pool_refuses_at_once_the_call_it_has_no_room_for() {
    let (lane, gate) = Lane::gated();
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(lane.workers(1).shed_on_full())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    serving(&pool).await;

    let held = hold_the_worker(&pool).await;
    // One call may wait per worker; the pool refuses the next one at once.
    let mut waiting: Pending<'_, u64> = Box::pin(pool.serve());
    let refused = within(async {
        loop {
            let polled = poll_once(&mut waiting).await;
            assert!(polled.is_pending());
            match pool.serve().await {
                Err(refused) => break refused,
                // The pool has not assigned the held call yet.
                Ok(_) => tokio::task::yield_now().await,
            }
        }
    })
    .await;
    assert!(
        matches!(
            refused,
            LocalCallError::Refused(AdmissionRejection::BacklogFull)
        ),
        "expected a full backlog, got {refused:?}"
    );
    assert!(refused.is_overloaded());

    gate.add_permits(1);
    within(held).await.expect("the held call answers");
    within(waiting).await.expect("the waiting call answers");
    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn a_shedding_pool_whose_mailbox_is_full_fails_the_call_at_once() {
    let (lane, _gate) = Lane::gated();
    let mut app = App::begin()
        .mailbox_capacity(smallest_mailbox())
        .open()
        .await
        .expect("the application starts");
    let pool = app
        .actor(lane.workers(1).backlog(0).shed_on_full())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    serving(&pool).await;

    // Nothing yields here, so the pool reads none of these submissions: the
    // two slots of the smallest mailbox fill and the third call is shed.
    let mut first: Pending<'_, u64> = Box::pin(pool.serve());
    let mut second: Pending<'_, u64> = Box::pin(pool.serve());
    let mut third: Pending<'_, u64> = Box::pin(pool.serve());
    let polled = poll_once(&mut first).await;
    assert!(polled.is_pending());
    let polled = poll_once(&mut second).await;
    assert!(polled.is_pending());
    let Poll::Ready(Err(shed)) = poll_once(&mut third).await else {
        panic!("a full mailbox sheds the call at once");
    };
    assert!(matches!(shed, LocalCallError::Full), "got {shed:?}");
    assert!(shed.is_overloaded());

    let served = within(first).await;
    assert_eq!(served.ok(), Some(2));
    // No backlog: the second call found the one worker busy.
    let refused = within(second).await.expect_err("the pool has no backlog");
    assert!(refused.is_overloaded(), "got {refused:?}");
    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn a_pool_that_waits_for_its_mailbox_never_sheds_there() {
    let (lane, _gate) = Lane::gated();
    let mut app = App::begin()
        .mailbox_capacity(smallest_mailbox())
        .open()
        .await
        .expect("the application starts");
    let pool = app
        .actor(
            lane.workers(1)
                .backlog(2)
                .overload(OverloadPolicy::WaitForMailbox),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    serving(&pool).await;

    let mut calls: Vec<Pending<'_, u64>> = (0..3).map(|_| Box::pin(pool.serve()) as _).collect();
    for call in &mut calls {
        let polled = poll_once(call).await;
        assert!(polled.is_pending());
    }
    for (call, expected) in calls.into_iter().zip(2_u64..) {
        let served = within(call).await;
        assert_eq!(served.ok(), Some(expected));
    }
    app.shutdown().await.expect("the application retires");
}

#[tokio::test]
async fn a_shedding_pool_sizes_its_mailbox_to_the_calls_it_can_hold() {
    let (lane, gate) = Lane::gated();
    let mut app = App::begin()
        .mailbox_capacity(smallest_mailbox())
        .open()
        .await
        .expect("the application starts");
    let pool = app
        .actor(lane.workers(4).backlog(4).shed_on_full())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    serving(&pool).await;

    // Four workers and four waiting calls: a burst of eight fits the pool,
    // so none of it may be shed by the smallest application mailbox.
    let mut burst: Vec<Pending<'_, ()>> = (0..8)
        .map(|_| Box::pin(pool.serve_when_admitted()) as _)
        .collect();
    for call in &mut burst {
        let polled = poll_once(call).await;
        assert!(polled.is_pending());
    }
    let mut ninth: Pending<'_, ()> = Box::pin(pool.serve_when_admitted());
    let Poll::Ready(Err(shed)) = poll_once(&mut ninth).await else {
        panic!("the ninth call exceeds the sized mailbox");
    };
    assert!(matches!(shed, LocalCallError::Full), "got {shed:?}");

    gate.add_permits(8);
    for call in burst {
        within(call).await.expect("every call of the burst answers");
    }
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shedding_keyed_pool_serves_right_after_start_and_refuses_a_full_role() {
    let (lane, gate) = Lane::gated();
    let mut app = App::begin().open().await.expect("the application starts");
    let lanes = app
        .actor(lane.keyed_workers::<u8>(2).shed_on_full())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let role: ActorRef<Lane> = lanes.for_key(7_u8);

    // No warm-up: the role's worker may still be starting.
    for call in 1..=200_u64 {
        let served = within(role.serve()).await;
        assert_eq!(served.ok(), Some(call));
    }

    let held = hold_the_worker(&role).await;
    let mut waiting: Pending<'_, u64> = Box::pin(role.serve());
    let refused = within(async {
        loop {
            let polled = poll_once(&mut waiting).await;
            assert!(polled.is_pending());
            match role.serve().await {
                Err(refused) => break refused,
                Ok(_) => tokio::task::yield_now().await,
            }
        }
    })
    .await;
    assert!(
        matches!(
            refused,
            LocalCallError::KeyedRefused(KeyedAdmissionRejection::RoleBacklogFull)
        ),
        "expected a full role backlog, got {refused:?}"
    );
    assert!(refused.is_overloaded());

    gate.add_permits(1);
    within(held).await.expect("the held call answers");
    within(waiting).await.expect("the waiting call answers");
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pool_worker_awaiting_outside_its_turn_is_busy_until_its_call_answers() {
    let (lane, _gate) = Lane::gated();
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(lane.clone().workers(1).backlog(0).shed_on_full())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    sheds_only_while_its_worker_awaits(&pool, &lane, |refused| {
        matches!(
            refused,
            LocalCallError::Refused(AdmissionRejection::BacklogFull)
        )
    })
    .await;
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_keyed_pool_worker_awaiting_outside_its_turn_is_busy_until_its_call_answers() {
    let (lane, _gate) = Lane::gated();
    let mut app = App::begin().open().await.expect("the application starts");
    let lanes = app
        .actor(
            lane.clone()
                .keyed_workers::<u8>(1)
                .backlog(0)
                .shed_on_full(),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let role: ActorRef<Lane> = lanes.for_key(7_u8);

    sheds_only_while_its_worker_awaits(&role, &lane, |refused| {
        matches!(
            refused,
            LocalCallError::KeyedRefused(KeyedAdmissionRejection::RoleBacklogFull)
        )
    })
    .await;
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn calls_run_on_the_free_worker_while_the_other_awaits_inside_an_async_method() {
    let (lane, gate) = Lane::gated();
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(lane.clone().workers(2))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let mut held = hold_awaiting(&pool, &lane.entered, Awaited::AsyncMethod).await;
    // Each worker counts its own calls: only the free one serves these, and
    // none of them queues behind the worker that awaits.
    for expected in 1..=16_u64 {
        let served = within(pool.serve()).await;
        assert_eq!(served.ok(), Some(expected));
    }
    let polled = poll_once(&mut held).await;
    assert!(polled.is_pending(), "the first call still awaits its gate");

    gate.add_permits(1);
    let answered = within(held).await;
    assert_eq!(answered.ok(), Some(0), "the awaiting worker served nothing");
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sequential_caller_of_calls_that_await_outside_their_turn_is_never_shed() {
    const ROUNDS: usize = 125;
    let (lane, gate) = Lane::gated();
    gate.add_permits(ROUNDS * Awaited::EVERY.len());
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(lane.workers(1).backlog(0).shed_on_full())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    serving(&pool).await;
    let served = within(pool.serve()).await.expect("the idle worker serves");

    for _ in 0..ROUNDS {
        for awaited in Awaited::EVERY {
            let answered = within(awaited.call(&pool)).await;
            assert_eq!(answered.ok(), Some(served), "{awaited:?}");
        }
    }
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pool_worker_whose_awaited_future_panics_fails_and_is_replaced() {
    for awaited in Awaited::EVERY {
        let (lane, gate) = Lane::gated();
        let mut app = App::begin().open().await.expect("the application starts");
        let pool = app
            .actor(lane.clone().workers(1).backlog(0).shed_on_full())
            .await
            .expect("the application starts");
        let app = app.ready().await.expect("the application starts");
        serving(&pool).await;

        let held = hold_awaiting(&pool, &lane.entered, awaited).await;
        let concurrent = within(pool.serve()).await;
        assert!(
            matches!(
                concurrent,
                Err(LocalCallError::Refused(AdmissionRejection::BacklogFull))
            ),
            "{awaited:?}: the awaiting worker is busy, got {concurrent:?}"
        );

        // Closing the gate fails the awaited admission: its future panics.
        gate.close();
        let answered = within(held).await;
        assert!(
            matches!(answered, Err(LocalCallError::Unanswered)),
            "{awaited:?}: expected an unanswered call, got {answered:?}"
        );
        // No completion freed the failed worker: its replacement serves,
        // counting from the registered state.
        let replaced = within(async {
            loop {
                if let Ok(served) = pool.serve().await {
                    break served;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(replaced, 1, "{awaited:?}");
        // The report carries the deliberate failure the pool recovered.
        drop(within(app.shutdown_with_report()).await);
    }
}
