//! Adversarial integration suite for [`Answer::pipe`] and [`ActorAnswer::pipe`].

mod application_support;
#[cfg(feature = "remote")]
mod network_support;

use core::future::{pending, poll_fn};
use core::num::NonZeroUsize;
#[cfg(feature = "remote")]
use core::sync::atomic::AtomicUsize;
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::Poll;
use core::time::Duration;
use std::sync::{Arc, Mutex};

use application_support::{
    ATTEMPT, answered, poll_once, retired, retired_after_recovery, retired_clean, within,
};
#[cfg(feature = "remote")]
use bombay::ports::identity::DeploymentId;
#[cfg(feature = "remote")]
use bombay::ports::topic::{
    TopicCheckpoint, TopicCheckpointAdvance, TopicCheckpointError, TopicCheckpointExpectation,
    TopicCheckpointKey, TopicCheckpointPort, TopicCheckpointScope, TopicContract, TopicName,
    TopicPublisherConfig, TopicReplayCapacity, TopicSubscriberConfig, TopicSubscriberGate,
};
use bombay::prelude::*;
#[cfg(feature = "remote")]
use bombay::remote::{InMemoryTopicCheckpoints, TopicDelivery, TopicNotice, TopicSubscriberMatch};
#[cfg(feature = "remote")]
use bombay::testing::{SimulatedMeshIdentity, SimulatedTopicAuthority};
use bombay::{ActorFailureAssessment, MailboxCapacity};
#[cfg(feature = "remote")]
use network_support::network::{EndpointRole, configuration, reserve_localhost_addresses};
#[cfg(feature = "remote")]
use tokio::sync::Semaphore;
use tokio::sync::{Notify, oneshot};
#[cfg(feature = "remote")]
use tokio::time::sleep;
use tokio::time::timeout;

const ONE: NonZeroUsize = NonZeroUsize::MIN;
const TWO: NonZeroUsize = ONE.saturating_add(1);
const EIGHT: NonZeroUsize = ONE.saturating_add(7);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct PipeRecord {
    outcome: Result<u64, PipeRefusal>,
    total_at_outcome: u64,
}

#[derive(Clone, Default)]
struct PipeActor {
    total: u64,
    records: Vec<PipeRecord>,
}

#[bombay::actor]
impl PipeActor {
    const fn total(&self) -> u64 {
        self.total
    }

    fn records(&self) -> Vec<PipeRecord> {
        self.records.clone()
    }

    fn bump(&mut self, delta: u64) -> u64 {
        self.total += delta;
        self.total
    }

    fn bump_then(&mut self, delta: u64) -> ActorAnswer<Self> {
        Answer::then(async move { delta }, |actor: &mut Self, value| {
            actor.total += value;
        })
    }

    fn pipe_rx(
        &mut self,
        limit: NonZeroUsize,
        rx: oneshot::Receiver<u64>,
        entered: Option<oneshot::Sender<()>>,
    ) -> ActorAnswer<Self> {
        Answer::pipe(
            limit,
            async move {
                if let Some(signal) = entered {
                    let _sent = signal.send(());
                }
                rx.await.unwrap_or(0)
            },
            |actor: &mut Self, outcome| {
                actor.records.push(PipeRecord {
                    outcome,
                    total_at_outcome: actor.total,
                });
            },
        )
    }

    fn pipe_unpolled(&mut self, limit: NonZeroUsize, polled: Arc<AtomicBool>) -> ActorAnswer<Self> {
        Answer::pipe(
            limit,
            poll_fn(move |_| {
                polled.store(true, Ordering::Release);
                Poll::Ready(999_u64)
            }),
            |actor: &mut Self, outcome| {
                actor.records.push(PipeRecord {
                    outcome,
                    total_at_outcome: actor.total,
                });
            },
        )
    }

    fn pipe_chain_one(&mut self, rx: oneshot::Receiver<u64>) -> ActorAnswer<Self> {
        Answer::pipe(
            ONE,
            async move { rx.await.unwrap_or(0) },
            |actor: &mut Self, first| {
                actor.records.push(PipeRecord {
                    outcome: first,
                    total_at_outcome: actor.total,
                });
                let base = first.unwrap_or(0);
                Answer::pipe(ONE, async move { base + 1 }, |actor: &mut Self, second| {
                    actor.records.push(PipeRecord {
                        outcome: second,
                        total_at_outcome: actor.total,
                    });
                })
            },
        )
    }

    fn pipe_forever(&mut self, ran_outcome: Arc<AtomicBool>) -> ActorAnswer<Self> {
        Answer::pipe(ONE, pending::<u64>(), move |_actor: &mut Self, _outcome| {
            ran_outcome.store(true, Ordering::Release);
        })
    }

    fn pipe_future_panic(&mut self, rx: oneshot::Receiver<()>) -> ActorAnswer<Self> {
        Answer::pipe(
            TWO,
            async move {
                let _received = rx.await;
                assert_eq!(1, 2, "deliberate panic inside piped future");
            },
            |_actor: &mut Self, _outcome: Result<(), PipeRefusal>| {},
        )
    }

    fn pipe_outcome_panic(&mut self, rx: oneshot::Receiver<u64>) -> ActorAnswer<Self> {
        Answer::pipe(
            TWO,
            async move { rx.await.unwrap_or(0) },
            |_actor: &mut Self, outcome| {
                assert!(
                    outcome.is_err(),
                    "deliberate panic inside pipe on_outcome: {outcome:?}"
                );
            },
        )
    }

    fn mixed_pipe_then_pipe(
        &mut self,
        rx_pre: oneshot::Receiver<u64>,
        rx_then: oneshot::Receiver<u64>,
        rx_post: oneshot::Receiver<u64>,
        then_folded: Arc<Notify>,
    ) -> ActorAnswer<Self> {
        Answer::pipe(
            TWO,
            async move { rx_pre.await.unwrap_or(0) },
            |actor: &mut Self, outcome| {
                actor.records.push(PipeRecord {
                    outcome,
                    total_at_outcome: actor.total,
                });
            },
        )
        .then(
            async move { rx_then.await.unwrap_or(0) },
            move |actor: &mut Self, delta| {
                actor.total += delta;
                then_folded.notify_one();
            },
        )
        .pipe(
            TWO,
            async move { rx_post.await.unwrap_or(0) },
            |actor: &mut Self, outcome| {
                actor.records.push(PipeRecord {
                    outcome,
                    total_at_outcome: actor.total,
                });
            },
        )
    }

    fn dual_pipe(
        &mut self,
        limit: NonZeroUsize,
        first: oneshot::Receiver<u64>,
        second: oneshot::Receiver<u64>,
        first_settled: Arc<Notify>,
    ) -> ActorAnswer<Self> {
        Answer::pipe(
            limit,
            async move { first.await.unwrap_or(0) },
            move |actor: &mut Self, outcome| {
                actor.records.push(PipeRecord {
                    outcome,
                    total_at_outcome: actor.total,
                });
                first_settled.notify_one();
            },
        )
        .pipe(
            limit,
            async move { second.await.unwrap_or(0) },
            |actor: &mut Self, outcome| {
                actor.records.push(PipeRecord {
                    outcome,
                    total_at_outcome: actor.total,
                });
            },
        )
    }

    fn crash(&mut self) {
        panic!("deliberate crash while piped tasks are in flight");
    }
}

async fn wait_for_records(actor: &ActorRef<PipeActor>, count: usize) -> Vec<PipeRecord> {
    within(async {
        loop {
            match actor.records().await {
                Ok(records) if records.len() >= count => break records,
                Ok(_) => bombay::yield_now().await,
                Err(err) if err.is_overloaded() => bombay::yield_now().await,
                Err(other) => panic!("unexpected call failure: {other:?}"),
            }
        }
    })
    .await
}

#[bombay::test]
async fn singleton_stays_responsive_while_piped_future_awaits() {
    let mut app = App::begin().open().await.expect("app starts");
    let actor = app.actor(PipeActor::default()).await.expect("app starts");
    let app = app.ready().await.expect("app starts");
    let (tx, rx) = oneshot::channel();
    let (entered_tx, entered_rx) = oneshot::channel();

    within(actor.pipe_rx(ONE, rx, Some(entered_tx)))
        .await
        .expect("pipe call returns immediately");
    within(entered_rx).await.expect("piped task is polling");

    let first = within(actor.bump(3)).await.expect("sync call #1");
    assert_eq!(first, 3);
    within(actor.bump_then(7))
        .await
        .expect("Answer::then call while pipe awaits");
    let second = within(actor.bump(5)).await.expect("sync call #2");
    assert_eq!(second, 15);

    tx.send(42).expect("piped receiver is live");
    let records = wait_for_records(&actor, 1).await;
    assert_eq!(
        records,
        vec![PipeRecord {
            outcome: Ok(42),
            total_at_outcome: 15,
        }]
    );
    drop(retired_clean(app).await);
}

#[bombay::test]
async fn pipe_enforces_limit_ahead_of_mailbox_and_chains_at_limit_one() {
    let mut app = App::begin().open().await.expect("app starts");
    let actor = app.actor(PipeActor::default()).await.expect("app starts");
    let app = app.ready().await.expect("app starts");
    let (tx, rx) = oneshot::channel();

    within(actor.pipe_chain_one(rx))
        .await
        .expect("first pipe admitted");

    // Enqueue the refused pipe and a trailing mailbox mutation back-to-back so
    // `bump(50)` is already waiting in the mailbox when the refusal stages.
    let polled = Arc::new(AtomicBool::new(false));
    let mut refused = Box::pin(actor.pipe_unpolled(ONE, Arc::clone(&polled)));
    let mut trailing = Box::pin(actor.bump(50));
    let refused_poll = poll_once(&mut refused).await;
    let trailing_poll = poll_once(&mut trailing).await;
    assert!(refused_poll.is_pending());
    assert!(trailing_poll.is_pending());

    within(refused).await.expect("refused pipe call answers");
    let bumped = within(trailing).await.expect("trailing bump answers");
    assert_eq!(bumped, 50);
    assert!(!polled.load(Ordering::Acquire));

    tx.send(10).expect("chained pipe awaits");
    let records = wait_for_records(&actor, 3).await;
    assert_eq!(
        records,
        vec![
            PipeRecord {
                outcome: Err(PipeRefusal::LimitReached { limit: ONE }),
                total_at_outcome: 0,
            },
            PipeRecord {
                outcome: Ok(10),
                total_at_outcome: 50,
            },
            PipeRecord {
                outcome: Ok(11),
                total_at_outcome: 50,
            },
        ]
    );
    drop(retired_clean(app).await);
}

#[bombay::test]
async fn pipe_refuses_when_activation_task_table_reaches_mailbox_capacity() {
    let capacity = MailboxCapacity::new(2).expect("valid mailbox capacity");
    let mut app = App::begin()
        .mailbox_capacity(capacity)
        .open()
        .await
        .expect("app starts");
    let actor = app.actor(PipeActor::default()).await.expect("app starts");
    let app = app.ready().await.expect("app starts");
    let (tx1, rx1) = oneshot::channel();
    let (tx2, rx2) = oneshot::channel();

    within(actor.pipe_rx(EIGHT, rx1, None))
        .await
        .expect("slot 1 admitted");
    within(actor.pipe_rx(EIGHT, rx2, None))
        .await
        .expect("slot 2 admitted");

    let polled = Arc::new(AtomicBool::new(false));
    within(actor.pipe_unpolled(EIGHT, Arc::clone(&polled)))
        .await
        .expect("slot 3 refused without stalling caller");
    assert!(!polled.load(Ordering::Acquire));

    let refused = wait_for_records(&actor, 1).await;
    assert_eq!(
        refused,
        vec![PipeRecord {
            outcome: Err(PipeRefusal::ActorTasksFull { capacity: 2 }),
            total_at_outcome: 0,
        }]
    );

    tx1.send(1).expect("slot 1 waiting");
    tx2.send(2).expect("slot 2 waiting");
    let all = wait_for_records(&actor, 3).await;
    assert_eq!(all.len(), 3);
    drop(retired_clean(app).await);
}

#[bombay::test]
async fn supervised_crash_isolates_replacement_from_pre_crash_pipes() {
    let mut app = App::begin().open().await.expect("app starts");
    let actor = app
        .actor(PipeActor::default().supervise())
        .await
        .expect("app starts");
    let app = app.ready().await.expect("app starts");
    let (tx_a, rx_a) = oneshot::channel();
    let (mut tx_b, rx_b) = oneshot::channel();
    let (entered_a_tx, entered_a_rx) = oneshot::channel();
    let (entered_b_tx, entered_b_rx) = oneshot::channel();

    within(actor.pipe_rx(TWO, rx_a, Some(entered_a_tx)))
        .await
        .expect("pre-crash pipe A admitted");
    within(actor.pipe_rx(TWO, rx_b, Some(entered_b_tx)))
        .await
        .expect("pre-crash pipe B admitted");
    within(entered_a_rx).await.expect("pipe A polling");
    within(entered_b_rx).await.expect("pipe B polling");
    let pre_crash_total = within(actor.bump(77)).await.expect("pre-crash bump");
    assert_eq!(pre_crash_total, 77);

    let crashed = within(actor.crash()).await;
    assert!(matches!(crashed, Err(LocalCallError::Unanswered)));
    let _sent = tx_a.send(555);
    within(tx_b.closed()).await;

    let replacement_total = answered(|| actor.total()).await;
    assert_eq!(replacement_total, 0);
    let replacement_records = within(actor.records()).await.expect("replacement answers");
    assert_eq!(replacement_records, Vec::<PipeRecord>::new());

    // Replacement's pipe count starts fresh at 0 even though 2 were in flight pre-crash.
    let (tx_new, rx_new) = oneshot::channel();
    within(actor.pipe_rx(ONE, rx_new, None))
        .await
        .expect("replacement admits limit=1 pipe");
    let polled = Arc::new(AtomicBool::new(false));
    within(actor.pipe_unpolled(ONE, Arc::clone(&polled)))
        .await
        .expect("second pipe at limit=1 refuses");
    assert!(!polled.load(Ordering::Acquire));
    tx_new.send(88).expect("replacement pipe waiting");

    let settled = wait_for_records(&actor, 2).await;
    assert_eq!(
        settled,
        vec![
            PipeRecord {
                outcome: Err(PipeRefusal::LimitReached { limit: ONE }),
                total_at_outcome: 0,
            },
            PipeRecord {
                outcome: Ok(88),
                total_at_outcome: 0,
            },
        ]
    );
    retired_after_recovery(app).await;
}

#[bombay::test]
async fn retirement_cancels_pending_pipe_cooperatively() {
    let mut app = App::begin().open().await.expect("app starts");
    let actor = app.actor(PipeActor::default()).await.expect("app starts");
    let app = app.ready().await.expect("app starts");
    let ran_outcome = Arc::new(AtomicBool::new(false));

    within(actor.pipe_forever(Arc::clone(&ran_outcome)))
        .await
        .expect("pending pipe admitted");

    let retired_ok = timeout(Duration::from_secs(2), app.shutdown())
        .await
        .expect("retirement cancels pending pipe within 2s");
    retired_ok.expect("clean shutdown with 0 failures");
    assert!(!ran_outcome.load(Ordering::Acquire));
}

#[bombay::test]
async fn piped_future_and_callback_panics_retire_or_restart_cleanly() {
    let mut sup_app = App::begin().open().await.expect("supervised app starts");
    let sup = sup_app
        .actor(PipeActor::default().supervise())
        .await
        .expect("supervised app starts");
    let sup_app = sup_app.ready().await.expect("supervised app starts");

    let ran_sibling = Arc::new(AtomicBool::new(false));
    within(sup.pipe_forever(Arc::clone(&ran_sibling)))
        .await
        .expect("sibling pending pipe admitted");
    let (panic_tx, panic_rx) = oneshot::channel();
    within(sup.pipe_future_panic(panic_rx))
        .await
        .expect("future-panic pipe admitted");
    assert_eq!(within(sup.bump(9)).await.expect("pre-panic state"), 9);
    panic_tx.send(()).expect("future-panic pipe waiting");

    within(async {
        while !matches!(timeout(ATTEMPT, sup.total()).await, Ok(Ok(0))) {
            bombay::yield_now().await;
        }
    })
    .await;
    assert!(!ran_sibling.load(Ordering::Acquire));

    let (cb_tx, cb_rx) = oneshot::channel();
    within(sup.pipe_outcome_panic(cb_rx))
        .await
        .expect("callback-panic pipe admitted");
    assert_eq!(within(sup.bump(4)).await.expect("state before cb panic"), 4);
    cb_tx.send(1).expect("callback-panic pipe waiting");
    within(async {
        while !matches!(timeout(ATTEMPT, sup.total()).await, Ok(Ok(0))) {
            bombay::yield_now().await;
        }
    })
    .await;
    retired_after_recovery(sup_app).await;

    let mut plain_app = App::begin().open().await.expect("unsupervised app starts");
    let plain = plain_app
        .actor(PipeActor::default())
        .await
        .expect("unsupervised app starts");
    let plain_app = plain_app.ready().await.expect("unsupervised app starts");
    let (plain_tx, plain_rx) = oneshot::channel();
    within(plain.pipe_future_panic(plain_rx))
        .await
        .expect("unsupervised panic pipe admitted");
    plain_tx.send(()).expect("unsupervised panic pipe waiting");
    let report = retired(plain_app).await;
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::FailuresFound
    );
}

async fn assert_worker_overloaded(worker: &ActorRef<PipeActor>) {
    let err = within(worker.total())
        .await
        .expect_err("pool worker should remain busy while continuations are pending");
    assert!(err.is_overloaded(), "expected overload, got {err:?}");
}

async fn verify_pool_mixed_then_pipe(worker: &ActorRef<PipeActor>) {
    let before_len = within(worker.records()).await.expect("records").len();
    let (tx_pre, rx_pre) = oneshot::channel();
    let (tx_then, rx_then) = oneshot::channel();
    let (tx_post, rx_post) = oneshot::channel();
    let then_folded = Arc::new(Notify::new());

    let mut call =
        Box::pin(worker.mixed_pipe_then_pipe(rx_pre, rx_then, rx_post, Arc::clone(&then_folded)));
    assert!(poll_once(&mut call).await.is_pending());
    assert_worker_overloaded(worker).await;

    // Finish Answer::then first so the trailing pipe after `then` admits while
    // `rx_pre` is still pending.
    tx_then.send(100).expect("then future waiting");
    within(then_folded.notified()).await;
    within(call)
        .await
        .expect("mixed call finishes its unit reply once post-pipe admits");
    assert_worker_overloaded(worker).await;

    tx_pre.send(11).expect("pre-pipe waiting");
    for _ in 0..8 {
        bombay::yield_now().await;
    }
    assert_worker_overloaded(worker).await;

    tx_post.send(22).expect("post-pipe waiting");
    let records = wait_for_records(worker, before_len + 2).await;
    assert_eq!(
        records[before_len..],
        [
            PipeRecord {
                outcome: Ok(11),
                total_at_outcome: 100,
            },
            PipeRecord {
                outcome: Ok(22),
                total_at_outcome: 100,
            },
        ]
    );
    assert_eq!(within(worker.total()).await.expect("worker freed"), 100);
}

async fn verify_pool_worker_accounting(worker: &ActorRef<PipeActor>) {
    within(async {
        while worker.total().await.is_err() {
            bombay::yield_now().await;
        }
    })
    .await;
    verify_pool_dual_admitted(worker).await;
    verify_pool_partial_refusal(worker).await;
    verify_pool_mixed_then_pipe(worker).await;
}

async fn verify_pool_dual_admitted(worker: &ActorRef<PipeActor>) {
    let (tx1, rx1) = oneshot::channel();
    let (tx2, rx2) = oneshot::channel();
    let first_settled = Arc::new(Notify::new());
    within(worker.dual_pipe(TWO, rx1, rx2, Arc::clone(&first_settled)))
        .await
        .expect("dual_pipe returns immediately");

    let busy_both = within(worker.total())
        .await
        .expect_err("worker busy while both pipes run");
    assert!(busy_both.is_overloaded(), "got {busy_both:?}");

    tx1.send(10).expect("pipe 1 waiting");
    within(first_settled.notified()).await;
    for _ in 0..8 {
        bombay::yield_now().await;
    }
    let busy_second = within(worker.total())
        .await
        .expect_err("worker busy while second pipe still runs");
    assert!(busy_second.is_overloaded(), "got {busy_second:?}");

    tx2.send(20).expect("pipe 2 waiting");
    let after_dual = wait_for_records(worker, 2).await;
    assert_eq!(
        after_dual,
        vec![
            PipeRecord {
                outcome: Ok(10),
                total_at_outcome: 0,
            },
            PipeRecord {
                outcome: Ok(20),
                total_at_outcome: 0,
            },
        ]
    );
}

async fn verify_pool_partial_refusal(worker: &ActorRef<PipeActor>) {
    let (tx3, rx3) = oneshot::channel();
    let (tx4, rx4) = oneshot::channel();
    let third_settled = Arc::new(Notify::new());
    within(worker.dual_pipe(ONE, rx3, rx4, Arc::clone(&third_settled)))
        .await
        .expect("dual_pipe with refusal returns immediately");
    assert!(tx4.is_closed());
    for _ in 0..16 {
        bombay::yield_now().await;
    }
    let busy_partial = within(worker.total())
        .await
        .expect_err("worker stays busy after refusal until admitted pipe finishes");
    assert!(busy_partial.is_overloaded(), "got {busy_partial:?}");

    tx3.send(30).expect("pipe 1 waiting");
    within(third_settled.notified()).await;
    let after_refusal = wait_for_records(worker, 4).await;
    assert_eq!(
        after_refusal[2..],
        [
            PipeRecord {
                outcome: Err(PipeRefusal::LimitReached { limit: ONE }),
                total_at_outcome: 0,
            },
            PipeRecord {
                outcome: Ok(30),
                total_at_outcome: 0,
            },
        ]
    );
}

#[bombay::test]
async fn pooled_and_keyed_workers_stay_busy_across_multi_pipe_and_refusal() {
    let mut pooled_app = App::begin().open().await.expect("pooled app starts");
    let pool = pooled_app
        .actor(PipeActor::default().workers(1).backlog(0).shed_on_full())
        .await
        .expect("pooled app starts");
    let pooled_app = pooled_app.ready().await.expect("pooled app starts");
    verify_pool_worker_accounting(&pool).await;
    let pool_forever_ran = Arc::new(AtomicBool::new(false));
    within(pool.pipe_forever(Arc::clone(&pool_forever_ran)))
        .await
        .expect("pool admits pending pipe before shutdown");
    timeout(Duration::from_secs(2), pooled_app.shutdown())
        .await
        .expect("pooled app cancels pending pipe within 2s")
        .expect("clean pooled shutdown");
    assert!(!pool_forever_ran.load(Ordering::Acquire));

    let mut keyed_app = App::begin().open().await.expect("keyed app starts");
    let pipe_actor = keyed_app
        .actor(
            PipeActor::default()
                .keyed_workers::<u8>(1)
                .backlog(0)
                .shed_on_full(),
        )
        .await
        .expect("keyed app starts");
    let keyed_app = keyed_app.ready().await.expect("keyed app starts");
    let shard: ActorRef<PipeActor> = pipe_actor.for_key(7_u8);
    verify_pool_worker_accounting(&shard).await;
    let keyed_forever_ran = Arc::new(AtomicBool::new(false));
    within(shard.pipe_forever(Arc::clone(&keyed_forever_ran)))
        .await
        .expect("keyed shard admits pending pipe before shutdown");
    timeout(Duration::from_secs(2), keyed_app.shutdown())
        .await
        .expect("keyed app cancels pending pipe within 2s")
        .expect("clean keyed shutdown");
    assert!(!keyed_forever_ran.load(Ordering::Acquire));
}

#[derive(Clone, Default)]
struct ReadOnlyPipeActor;

#[bombay::actor]
impl ReadOnlyPipeActor {
    fn dual_read_pipe(
        &mut self,
        rx1: oneshot::Receiver<u64>,
        rx2: oneshot::Receiver<u64>,
        outcomes: Arc<Mutex<Vec<Result<u64, PipeRefusal>>>>,
        reply: ReplyHandle<u64>,
    ) -> ActorAnswer<Self> {
        let out1 = Arc::clone(&outcomes);
        let out2 = outcomes;
        Answer::pipe(
            ONE,
            async move { rx1.await.unwrap_or(0) },
            move |(): &mut (), first| {
                out1.lock().expect("lock").push(first);
            },
        )
        .pipe(
            ONE,
            async move { rx2.await.unwrap_or(0) },
            move |(): &mut (), second| {
                out2.lock().expect("lock").push(second);
            },
        )
        .and(reply.stage(7))
        .into_actor()
    }

    const fn ping(&self) -> u64 {
        1
    }
}

#[bombay::test]
async fn independent_into_actor_pipe_preserves_limit_and_pool_accounting() {
    let mut app = App::begin()
        .open()
        .await
        .expect("pooled read-only pipe app starts");
    let pool = app
        .actor(ReadOnlyPipeActor.workers(1).backlog(0).shed_on_full())
        .await
        .expect("pooled read-only pipe app starts");
    let app = app.ready().await.expect("pooled read-only pipe app starts");
    within(async {
        while pool.ping().await.is_err() {
            bombay::yield_now().await;
        }
    })
    .await;

    let (tx1, rx1) = oneshot::channel();
    let (tx2, rx2) = oneshot::channel();
    let outcomes = Arc::new(Mutex::new(Vec::new()));
    let immediate = within(pool.dual_read_pipe(rx1, rx2, Arc::clone(&outcomes)))
        .await
        .expect("reply.stage(7) answers without waiting for rx1");
    assert_eq!(immediate, 7);
    assert!(tx2.is_closed(), "second pipe at limit=1 refused unpolled");

    let busy = within(pool.ping())
        .await
        .expect_err("pool worker stays busy while admitted independent pipe runs");
    assert!(busy.is_overloaded());

    tx1.send(42).expect("independent pipe 1 waiting");
    let pinged = answered(|| pool.ping()).await;
    assert_eq!(pinged, 1);
    assert_eq!(
        *outcomes.lock().expect("lock"),
        vec![Err(PipeRefusal::LimitReached { limit: ONE }), Ok(42)]
    );
    drop(retired_clean(app).await);
}

#[cfg(feature = "remote")]
const PUBLISHER_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
#[cfg(feature = "remote")]
const SUBSCRIBER_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

#[cfg(feature = "remote")]
#[derive(Clone, Default)]
struct TopicFeed;

#[cfg(feature = "remote")]
#[bombay::actor]
impl TopicFeed {
    const fn ready(&self) -> u64 {
        1
    }
}

#[cfg(feature = "remote")]
struct FallibleTopicCheckpoints {
    inner: InMemoryTopicCheckpoints,
    fail_next_commit: AtomicBool,
}

#[cfg(feature = "remote")]
impl FallibleTopicCheckpoints {
    fn new() -> Self {
        Self {
            inner: InMemoryTopicCheckpoints::standard(),
            fail_next_commit: AtomicBool::new(false),
        }
    }

    fn arm_commit_failure(&self) {
        self.fail_next_commit.store(true, Ordering::Release);
    }

    fn len(&self) -> usize {
        self.inner.len()
    }

    fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }
}

#[cfg(feature = "remote")]
impl TopicCheckpointPort for FallibleTopicCheckpoints {
    type Error = core::convert::Infallible;

    async fn load_topic<'a>(
        &'a self,
        scope: TopicCheckpointScope<'a>,
        limit: NonZeroUsize,
    ) -> Result<Vec<TopicCheckpoint>, TopicCheckpointError<Self::Error>> {
        self.inner.load_topic(scope, limit).await
    }

    async fn load<'a>(
        &'a self,
        key: &'a TopicCheckpointKey,
    ) -> Result<Option<TopicCheckpoint>, TopicCheckpointError<Self::Error>> {
        self.inner.load(key).await
    }

    async fn commit(
        &self,
        expected: TopicCheckpointExpectation,
        advance: TopicCheckpointAdvance,
    ) -> Result<TopicCheckpoint, TopicCheckpointError<Self::Error>> {
        if self.fail_next_commit.swap(false, Ordering::AcqRel) {
            return Err(TopicCheckpointError::CapacityExhausted);
        }
        self.inner.commit(expected, advance).await
    }
}

#[cfg(feature = "remote")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct TopicPipeObservation {
    value: Result<u64, PipeRefusal>,
    checkpoints_at_outcome: usize,
    pulled_at_outcome: usize,
}

#[cfg(feature = "remote")]
#[derive(Clone)]
struct TopicPipeActor {
    rpc_total: u64,
    notices_settled: u64,
    observations: Vec<TopicPipeObservation>,
    pulled: Arc<AtomicUsize>,
    checkpoints: Arc<FallibleTopicCheckpoints>,
    delivery_pulled: Arc<Notify>,
    notice_entered: Arc<Notify>,
    delivery_gate: Arc<Semaphore>,
    notice_gate: Arc<Semaphore>,
    stall_forever: Arc<AtomicBool>,
}

#[cfg(feature = "remote")]
#[bombay::actor]
impl TopicPipeActor {
    const fn rpc_total(&self) -> u64 {
        self.rpc_total
    }

    const fn notices_settled(&self) -> u64 {
        self.notices_settled
    }

    fn observations(&self) -> Vec<TopicPipeObservation> {
        self.observations.clone()
    }

    fn bump_rpc(&mut self, delta: u64) -> u64 {
        self.rpc_total += delta;
        self.rpc_total
    }

    fn rpc_pipe(&mut self, rx: oneshot::Receiver<u64>) -> ActorAnswer<Self> {
        Answer::pipe(
            TWO,
            async move { rx.await.unwrap_or(0) },
            |actor: &mut Self, outcome| {
                if let Ok(value) = outcome {
                    actor.rpc_total += value;
                }
            },
        )
    }
}

#[cfg(feature = "remote")]
impl TopicPipeActor {
    fn on_note(&mut self, delivery: TopicDelivery<u64>) -> ActorAnswer<Self> {
        self.pulled.fetch_add(1, Ordering::AcqRel);
        self.delivery_pulled.notify_one();
        let value = delivery.into_payload();
        if self.stall_forever.load(Ordering::Acquire) {
            return Answer::pipe(ONE, pending::<u64>(), |_actor: &mut Self, _outcome| {});
        }
        let gate = Arc::clone(&self.delivery_gate);
        Answer::pipe(
            TWO,
            async move {
                gate.acquire()
                    .await
                    .expect("delivery gate stays open")
                    .forget();
                value
            },
            |actor: &mut Self, outcome| {
                actor.observations.push(TopicPipeObservation {
                    value: outcome,
                    checkpoints_at_outcome: actor.checkpoints.len(),
                    pulled_at_outcome: actor.pulled.load(Ordering::Acquire),
                });
            },
        )
        .and(Answer::effect(async {
            bombay::yield_now().await;
        }))
    }

    fn on_topic_notice(
        &mut self,
        notice: TopicNotice<core::convert::Infallible>,
    ) -> ActorAnswer<Self> {
        if let TopicNotice::CheckpointCommitFailed { binding, .. } = notice {
            let sequence = binding.sequence;
            let entered = Arc::clone(&self.notice_entered);
            let gate = Arc::clone(&self.notice_gate);
            return Answer::pipe(
                EIGHT,
                async move {
                    entered.notify_one();
                    gate.acquire()
                        .await
                        .expect("notice gate stays open")
                        .forget();
                    sequence
                },
                |actor: &mut Self, outcome| {
                    if let Ok(seq) = outcome {
                        actor.notices_settled += u64::from(seq >= 1);
                    }
                },
            );
        }
        ActorAnswer::deferred()
    }
}

#[cfg(feature = "remote")]
struct TopicProbe {
    pulled: Arc<AtomicUsize>,
    checkpoints: Arc<FallibleTopicCheckpoints>,
    delivery_pulled: Arc<Notify>,
    notice_entered: Arc<Notify>,
    delivery_gate: Arc<Semaphore>,
    notice_gate: Arc<Semaphore>,
    stall_forever: Arc<AtomicBool>,
}

#[cfg(feature = "remote")]
impl TopicProbe {
    fn new() -> Self {
        Self {
            pulled: Arc::new(AtomicUsize::new(0)),
            checkpoints: Arc::new(FallibleTopicCheckpoints::new()),
            delivery_pulled: Arc::new(Notify::new()),
            notice_entered: Arc::new(Notify::new()),
            delivery_gate: Arc::new(Semaphore::new(0)),
            notice_gate: Arc::new(Semaphore::new(0)),
            stall_forever: Arc::new(AtomicBool::new(false)),
        }
    }

    fn actor(&self) -> TopicPipeActor {
        TopicPipeActor {
            rpc_total: 0,
            notices_settled: 0,
            observations: Vec::new(),
            pulled: Arc::clone(&self.pulled),
            checkpoints: Arc::clone(&self.checkpoints),
            delivery_pulled: Arc::clone(&self.delivery_pulled),
            notice_entered: Arc::clone(&self.notice_entered),
            delivery_gate: Arc::clone(&self.delivery_gate),
            notice_gate: Arc::clone(&self.notice_gate),
            stall_forever: Arc::clone(&self.stall_forever),
        }
    }

    async fn verify_delivery_pipes_and_rpc(&self, topic_ref: &ActorRef<TopicPipeActor>) {
        within(self.delivery_pulled.notified()).await;
        sleep(Duration::from_millis(60)).await;
        assert!(self.checkpoints.is_empty());
        assert_eq!(self.pulled.load(Ordering::Acquire), 1);

        let rpc_during_topic_pipe = within(topic_ref.bump_rpc(5))
            .await
            .expect("RPC completes without head-of-line blocking while on_message pipe awaits");
        assert_eq!(rpc_during_topic_pipe, 5);

        self.delivery_gate.add_permits(2);
        let observations = within(async {
            loop {
                let obs = topic_ref.observations().await.expect("observations");
                if obs.len() == 2 && self.checkpoints.len() == 1 {
                    break obs;
                }
                bombay::yield_now().await;
            }
        })
        .await;
        assert_eq!(
            observations,
            vec![
                TopicPipeObservation {
                    value: Ok(11),
                    checkpoints_at_outcome: 0,
                    pulled_at_outcome: 1,
                },
                TopicPipeObservation {
                    value: Ok(22),
                    checkpoints_at_outcome: 1,
                    pulled_at_outcome: 2,
                },
            ]
        );
    }

    async fn verify_notice_pipe_and_limit(
        &self,
        topic_ref: &ActorRef<TopicPipeActor>,
        rpc_tx1: oneshot::Sender<u64>,
        rpc_tx2: oneshot::Sender<u64>,
    ) {
        within(self.notice_entered.notified()).await;
        assert_eq!(
            self.pulled.load(Ordering::Acquire),
            3,
            "delivery #4 waits while on_notice pipe is in flight"
        );
        rpc_tx1.send(10).expect("rpc pipe 1 waiting");
        rpc_tx2.send(20).expect("rpc pipe 2 waiting");
        within(async {
            while topic_ref.rpc_total().await.expect("rpc_total") != 35 {
                bombay::yield_now().await;
            }
        })
        .await;
        let rpc_during_notice_pipe = within(topic_ref.bump_rpc(7))
            .await
            .expect("RPC stays non-blocking while on_notice pipe awaits");
        assert_eq!(rpc_during_notice_pipe, 42);

        self.stall_forever.store(true, Ordering::Release);
        self.notice_gate.add_permits(1);
        within(async {
            while self.pulled.load(Ordering::Acquire) < 4 {
                bombay::yield_now().await;
            }
        })
        .await;
        assert_eq!(
            within(topic_ref.notices_settled()).await.expect("notices"),
            1
        );
        let all_obs = within(topic_ref.observations())
            .await
            .expect("observations");
        assert_eq!(
            all_obs[2].value,
            Err(PipeRefusal::LimitReached { limit: TWO })
        );
    }
}

#[cfg(feature = "remote")]
#[bombay::test(multi_thread, worker_threads = 2)]
async fn topic_actor_awaits_pipes_for_checkpoint_and_credit_while_rpc_stays_non_blocking() {
    let [listen] = reserve_localhost_addresses::<1>();
    let address = format!("tls/{listen}");
    let authority = SimulatedTopicAuthority::new();
    let deployment = DeploymentId::try_from(Box::<str>::from("answer-pipe")).expect("deployment");
    let topic = TopicName::try_from("events/piped").expect("topic");

    let pub_id = SimulatedMeshIdentity::new(
        PUBLISHER_AID.parse().expect("publisher AID"),
        deployment.clone(),
        configuration(&address, &EndpointRole::Receiver),
        0x5eed,
    )
    .with_topic_authority(authority.clone());
    let sub_id = SimulatedMeshIdentity::new(
        SUBSCRIBER_AID.parse().expect("subscriber AID"),
        deployment,
        configuration(&address, &EndpointRole::Caller),
        0x5eed,
    )
    .with_topic_authority(authority);

    let mut feed = App::begin()
        .test_identity(pub_id)
        .open()
        .await
        .expect("publisher node starts");
    let owner = feed.actor(TopicFeed).await.expect("publisher node starts");
    let topics = feed.topics();
    let feed = feed.ready().await.expect("publisher node starts");
    let publisher = topics
        .publisher::<TopicFeed, u64>(
            &owner,
            topic.clone(),
            TopicPublisherConfig::standard()
                .with_contract(TopicContract::ReplayableHistory)
                .with_subscriber_gate(TopicSubscriberGate::verified_with_replay(
                    TopicReplayCapacity::new(64).expect("replay capacity"),
                )),
        )
        .await
        .expect("topic publisher opens");

    let probe = TopicProbe::new();
    let mut subscriber = App::begin()
        .test_identity(sub_id)
        .open()
        .await
        .expect("subscriber node starts");
    let topic_ref = subscriber
        .actor(
            probe
                .actor()
                .on_replayable_topic(
                    topic,
                    TopicSubscriberConfig::standard(),
                    Arc::clone(&probe.checkpoints),
                    TopicPipeActor::on_note,
                )
                .on_notice(TopicPipeActor::on_topic_notice),
        )
        .await
        .expect("subscriber node starts");
    let subscriber = subscriber.ready().await.expect("subscriber node starts");
    let matched = publisher
        .wait_for_subscribers(Duration::from_secs(10))
        .await
        .expect("subscriber discovery");
    assert_eq!(matched, TopicSubscriberMatch::Matched);

    let _first = within(publisher.publish(&11_u64))
        .await
        .expect("publish #1");
    let _second = within(publisher.publish(&22_u64))
        .await
        .expect("publish #2");
    probe.verify_delivery_pipes_and_rpc(&topic_ref).await;

    let (rpc_tx1, rpc_rx1) = oneshot::channel();
    let (rpc_tx2, rpc_rx2) = oneshot::channel();
    within(topic_ref.rpc_pipe(rpc_rx1))
        .await
        .expect("rpc pipe 1");
    within(topic_ref.rpc_pipe(rpc_rx2))
        .await
        .expect("rpc pipe 2 fills limit=2");
    probe.checkpoints.arm_commit_failure();
    let _third = within(publisher.publish(&33_u64))
        .await
        .expect("publish #3");
    let _fourth = within(publisher.publish(&44_u64))
        .await
        .expect("publish #4");
    probe
        .verify_notice_pipe_and_limit(&topic_ref, rpc_tx1, rpc_tx2)
        .await;

    timeout(Duration::from_secs(2), subscriber.shutdown())
        .await
        .expect("subscriber cancels pending topic pipe within 2s")
        .expect("subscriber stops cleanly");
    drop(publisher);
    feed.shutdown().await.expect("publisher stops");
}
