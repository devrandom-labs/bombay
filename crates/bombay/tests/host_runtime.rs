//! The host surface an application uses instead of an async-runtime dependency:
//! entrypoints, `RuntimeConfig`, `blocking`, `time` and `Snapshot`.

mod application_support;

use core::future::pending;
use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::error::Error;
use std::io;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::thread::{self, ThreadId};
use std::time::Instant;

use application_support::{STEP_LIMIT, within};
use bombay::blocking::{BlockingError, BlockingLimiter, TryBlockingError};
use bombay::prelude::*;
use bombay::{RuntimeBuildError, RuntimeConfig, RuntimeMode, blocking, time};
use futures_util::FutureExt;

const ONE: NonZeroUsize = NonZeroUsize::MIN;
const TWO: NonZeroUsize = NonZeroUsize::new(2).unwrap();
/// Long enough for a caller to give up on work that is still running.
const IMPATIENCE: Duration = Duration::from_millis(50);

/// Answers which thread runs its turns; the runtime's mode decides that.
struct Turn;

#[bombay::actor]
impl Turn {
    fn thread(&self) -> ThreadId {
        thread::current().id()
    }
}

async fn turn_thread() -> Result<ThreadId, Box<dyn Error>> {
    let mut app = App::begin().open().await?;
    let turn = app.actor(Turn).await?;
    let app = app.ready().await?;
    let ran_on = within(turn.thread()).await?;
    app.shutdown().await?;
    Ok(ran_on)
}

#[bombay::main]
async fn standard_entry() -> Result<ThreadId, Box<dyn Error>> {
    turn_thread().await
}

#[bombay::main(current_thread)]
async fn current_thread_entry() -> Result<ThreadId, Box<dyn Error>> {
    turn_thread().await
}

#[bombay::main(worker_threads = 2)]
async fn two_worker_entry(left: u32) -> u32 {
    left + 1
}

#[test]
fn main_selects_the_threads_that_run_actors_and_returns_its_value() {
    let caller = thread::current().id();
    let ran_on = standard_entry().expect("the actor answers");
    assert_ne!(ran_on, caller);
    let ran_on = current_thread_entry().expect("the actor answers");
    assert_eq!(ran_on, caller);
    let output = two_worker_entry(6);
    assert_eq!(output, 7);
}

/// Both failures are concrete boxes until the declared output coerces them.
#[bombay::main(current_thread)]
async fn failing_entry(early: bool) -> Result<(), Box<dyn Error>> {
    if early {
        return Err(Box::new(io::Error::other("early")));
    }
    Err(Box::new(io::Error::other("tail")))
}

#[bombay::main(current_thread)]
async fn opaque_entry(mut parts: Vec<u8>) -> impl Iterator<Item = u8> {
    parts.push(3);
    parts.into_iter()
}

#[test]
fn the_body_coerces_to_the_declared_output() {
    let tail = failing_entry(false).expect_err("the entry fails");
    assert_eq!(tail.to_string(), "tail");
    let early = failing_entry(true).expect_err("the entry fails");
    assert_eq!(early.to_string(), "early");
    let parts: Vec<u8> = opaque_entry(vec![1, 2]).collect();
    assert_eq!(parts, [1, 2, 3]);
}

#[bombay::test]
async fn a_test_coerces_its_early_error() -> Result<(), Box<dyn Error>> {
    if turn_thread().await? != thread::current().id() {
        return Err(Box::new(io::Error::other("another thread ran the turn")));
    }
    Ok(())
}

#[bombay::test]
#[cfg(not(test))]
async fn a_test_configured_out_leaves_nothing_behind() {
    compile_error!("`#[cfg(..)]` after `#[bombay::test]` must remove the test");
}

#[bombay::test]
#[cfg(test)]
async fn a_test_configured_in_runs() {
    let ran = blocking::run(|| 7).await;
    assert_eq!(ran.expect("the work returns"), 7);
}

#[bombay::test]
async fn test_runs_actors_on_the_calling_thread() {
    let ran_on = turn_thread().await.expect("the actor answers");
    assert_eq!(ran_on, thread::current().id());
}

#[bombay::test(worker_threads = 2)]
#[should_panic(expected = "the body's own panic")]
async fn test_keeps_the_panic_of_its_body() {
    bombay::yield_now().await;
    panic!("the body's own panic");
}

#[test]
fn entrypoint_arguments_are_checked_at_compile_time() {
    let cases = trybuild::TestCases::new();
    cases.pass("tests/compile/pass/entrypoints.rs");
    cases.compile_fail("tests/compile/fail/entrypoint_zero_workers.rs");
    cases.compile_fail("tests/compile/fail/entrypoint_current_thread_workers.rs");
    cases.compile_fail("tests/compile/fail/entrypoint_not_async.rs");
}

#[test]
fn presets_select_their_modes() {
    assert_eq!(RuntimeConfig::default(), RuntimeConfig::standard());
    assert_eq!(
        RuntimeConfig::standard(),
        RuntimeConfig::from_mode(RuntimeMode::MultiThread {
            worker_threads: None
        })
    );
    assert_eq!(
        RuntimeConfig::worker_threads(TWO),
        RuntimeConfig::from_mode(RuntimeMode::MultiThread {
            worker_threads: Some(TWO)
        })
    );
    assert_eq!(
        RuntimeConfig::current_thread(),
        RuntimeConfig::from_mode(RuntimeMode::CurrentThread)
    );
    assert_ne!(RuntimeConfig::standard(), RuntimeConfig::current_thread());
}

#[test]
fn configured_thread_name_reaches_blocking_threads() {
    let config = RuntimeConfig::current_thread().with_thread_name("ledger-io");
    let name = bombay::run_with(config, async {
        blocking::run(|| thread::current().name().map(str::to_owned)).await
    });
    assert_eq!(
        name.expect("the work returns").as_deref(),
        Some("ledger-io")
    );
}

#[inline(never)]
fn consume_stack_frames(frames_of_16_kib: usize, seed: u8) -> u8 {
    let mut page = [seed; 16 * 1024];
    page[0] = page[0].wrapping_add(1);
    let touched = core::hint::black_box(&mut page);
    if frames_of_16_kib <= 1 {
        return touched[0];
    }
    let first = touched[0];
    let last = touched[touched.len() - 1];
    let deeper = consume_stack_frames(frames_of_16_kib - 1, first);
    core::hint::black_box(deeper.wrapping_add(last))
}

#[test]
fn multi_thread_default_and_configured_stack_sizes_reach_spawned_threads() {
    // 160 * ~16 KiB (~2.5 MiB) exceeds Tokio's 2 MiB default and proves the
    // 4 MiB `DEFAULT_WORKER_STACK_BYTES` reaches spawned threads.
    let multi = RuntimeConfig::worker_threads(ONE);
    let default_probe = bombay::run_with(multi, async {
        blocking::run(|| consume_stack_frames(160, 1)).await
    });
    assert!(default_probe.is_ok(), "4 MiB default stack holds ~2.5 MiB");

    // 320 * ~16 KiB (~5.0 MiB) exceeds 4 MiB and proves `with_thread_stack_size`
    // reaches spawned threads on `current_thread` as well.
    let eight_mib = NonZeroUsize::new(8 * 1024 * 1024).expect("8 MiB is non-zero");
    let custom = RuntimeConfig::current_thread().with_thread_stack_size(eight_mib);
    let custom_probe = bombay::run_with(custom, async {
        blocking::run(|| consume_stack_frames(320, 2)).await
    });
    assert!(
        custom_probe.is_ok(),
        "8 MiB configured stack holds ~5.0 MiB"
    );
}

#[test]
fn a_thread_name_no_thread_can_carry_is_refused_before_the_future_runs() {
    let polled = AtomicUsize::new(0);
    let refused = bombay::try_run_with(
        RuntimeConfig::standard().with_thread_name("led\0ger"),
        async { polled.fetch_add(1, Ordering::Relaxed) },
    );
    let Err(RuntimeBuildError::ThreadName { name }) = refused else {
        panic!("a NUL byte must be refused, got {refused:?}");
    };
    assert_eq!(name, "led\0ger");
    assert_eq!(polled.load(Ordering::Relaxed), 0);
    let output = bombay::try_run(async { 7 }).expect("the standard runtime builds");
    assert_eq!(output, 7);
}

#[test]
fn max_blocking_threads_queues_work_beyond_the_limit() {
    let config = RuntimeConfig::current_thread().with_max_blocking_threads(ONE);
    bombay::run_with(config, async {
        let unbounded = BlockingLimiter::new(TWO);
        let (release, held) = Held::new();
        let first = unbounded
            .try_run(move || held.run())
            .expect("a slot is free");
        let second = unbounded.try_run(|| 7).expect("a slot is free");
        let mut second = Box::pin(second);
        // The limiter admitted both; the runtime has one thread for them.
        let waited = time::timeout(IMPATIENCE, &mut second).await;
        assert!(waited.is_err());
        release.send(()).expect("the first closure still waits");
        let first = within(first).await.expect("the first closure returns");
        assert_eq!(first, 1);
        let second = within(second).await.expect("the queued closure runs");
        assert_eq!(second, 7);
    });
}

/// Work that occupies its blocking thread until the test releases it.
struct Held(Receiver<()>);

impl Held {
    fn new() -> (SyncSender<()>, Self) {
        let (release, released) = sync_channel(1);
        (release, Self(released))
    }

    fn run(self) -> u8 {
        self.0
            .recv_timeout(STEP_LIMIT)
            .expect("the test releases the work");
        1
    }
}

#[bombay::test]
async fn blocking_work_reports_its_panic() {
    let failed: Result<(), BlockingError> = blocking::run(|| panic!("the disk is on fire")).await;
    let Err(BlockingError::Panicked(cause)) = failed else {
        panic!("a panicking closure must be reported, got {failed:?}");
    };
    assert!(cause.to_string().contains("the disk is on fire"), "{cause}");
}

#[bombay::test]
async fn a_timed_out_caller_leaves_the_slot_with_the_running_work() {
    let limiter = BlockingLimiter::new(ONE);
    let (release, held) = Held::new();
    let abandoned = time::timeout(IMPATIENCE, limiter.run(move || held.run())).await;
    assert!(abandoned.is_err(), "the held work cannot have returned");

    // The caller's future is gone; its thread is not.
    let refused = limiter.try_run(|| 5).err().expect("the slot is occupied");
    let TryBlockingError::Full(work) = refused else {
        panic!("an occupied limiter is full, got {refused:?}");
    };
    let output = work();
    assert_eq!(output, 5, "the refused closure returns intact");

    release.send(()).expect("the abandoned work still waits");
    let next = within(limiter.run(|| 7)).await;
    assert_eq!(next.expect("the slot is free again"), 7);
}

#[bombay::test]
async fn a_panicking_closure_frees_its_slot() {
    let limiter = BlockingLimiter::new(ONE);
    let failed: Result<(), BlockingError> = limiter.run(|| panic!("lost")).await;
    assert!(matches!(failed, Err(BlockingError::Panicked(_))));
    let next = within(limiter.run(|| 7)).await;
    assert_eq!(next.expect("the slot is free again"), 7);
}

#[bombay::test]
async fn closing_refuses_waiting_and_new_work_but_not_running_work() {
    let limiter = BlockingLimiter::new(ONE);
    let (release, held) = Held::new();
    let running = limiter
        .try_run(move || held.run())
        .expect("the slot is free");
    let mut waiting = Box::pin(limiter.run(|| 5));
    let waited = time::timeout(IMPATIENCE, &mut waiting).await;
    assert!(waited.is_err());

    limiter.clone().close();
    assert!(limiter.is_closed());
    let withdrawn = within(waiting).await;
    assert!(matches!(withdrawn, Err(BlockingError::Closed)));
    let late = limiter.run(|| 5).await;
    assert!(matches!(late, Err(BlockingError::Closed)));
    let refused = limiter.try_run(|| 5).err().expect("the limiter is closed");
    assert!(matches!(refused, TryBlockingError::Closed(_)));
    let output = refused.into_work()();
    assert_eq!(output, 5);

    release.send(()).expect("the running work still waits");
    let output = within(running).await.expect("the work returns");
    assert_eq!(output, 1);
}

#[test]
fn blocking_work_outside_a_runtime_is_refused_intact() {
    let limiter = BlockingLimiter::default();
    let refused = limiter.try_run(|| 5).err().expect("no runtime is running");
    assert!(matches!(refused, TryBlockingError::NoRuntime { .. }));
    let output = refused.into_work()();
    assert_eq!(output, 5);

    let mut context = Context::from_waker(Waker::noop());
    let mut free = Box::pin(blocking::run(|| 5));
    let polled = free.as_mut().poll(&mut context);
    assert!(matches!(
        polled,
        Poll::Ready(Err(BlockingError::NoRuntime(_)))
    ));
    let mut admitted = Box::pin(limiter.run(|| 5));
    let polled = admitted.as_mut().poll(&mut context);
    assert!(matches!(
        polled,
        Poll::Ready(Err(BlockingError::NoRuntime(_)))
    ));
}

#[test]
fn blocking_limits_are_validated() {
    const MAXIMUM: usize = usize::MAX >> 3;
    for limit in [0, MAXIMUM + 1, usize::MAX] {
        let refused = BlockingLimiter::try_new(limit).expect_err("the limit is out of range");
        assert_eq!(refused.limit, limit);
    }
    for limit in [1, MAXIMUM] {
        assert!(BlockingLimiter::try_new(limit).is_ok(), "{limit}");
    }
}

#[bombay::test]
async fn deadlines_expire_only_after_they_pass() {
    let started = Instant::now();
    time::sleep(IMPATIENCE).await;
    assert!(started.elapsed() >= IMPATIENCE);

    let deadline = Instant::now() + IMPATIENCE;
    time::sleep_until(deadline).await;
    assert!(Instant::now() >= deadline);

    let deadline = Instant::now() + IMPATIENCE;
    let expired = time::timeout_at(deadline, pending::<()>()).await;
    assert!(expired.is_err());
    assert!(Instant::now() >= deadline);
    let finished = time::timeout_at(deadline, async { 7 }).await;
    assert_eq!(finished, Ok(7));
}

#[bombay::test]
async fn a_timeout_counts_from_the_call_and_not_from_the_first_poll() {
    let bounded = time::timeout(IMPATIENCE, pending::<()>());
    time::sleep(IMPATIENCE * 2).await;
    // The limit has passed, so the first poll must already report it. No
    // elapsed time is measured, so a loaded machine cannot fail this.
    let first_poll = bounded.now_or_never();
    assert!(matches!(first_poll, Some(Err(_))), "{first_poll:?}");
}

#[test]
fn a_snapshot_replaces_whole_values_and_keeps_loaded_ones() {
    let Snapshot { writer, reader } = Snapshot::new(vec![1]);
    let first = reader.load();
    assert!(reader.is_current(&first));

    writer.publish(vec![1]);
    assert!(!reader.is_current(&first), "an equal value is a new one");
    assert_eq!(*first, [1]);

    let replaced = writer.swap(vec![2, 3]);
    assert_eq!(*replaced, [1]);
    assert_eq!(reader.with(Vec::len), 2);
    assert_eq!(writer.with(Vec::len), 2);

    let shared = Arc::new(vec![4]);
    writer.publish_arc(Arc::clone(&shared));
    assert!(reader.is_current(&shared));
    let replaced = writer.swap_arc(Arc::new(vec![5]));
    assert!(Arc::ptr_eq(&replaced, &shared));

    let late = writer.reader();
    drop(writer);
    assert_eq!(*late.load(), [5]);
    assert_eq!(format!("{reader:?}"), "SnapshotReader([5])");
}

/// Publishes its running total from inside its own turns.
#[derive(Clone)]
struct Meter {
    total: u64,
    published: SnapshotWriter<u64>,
    observer: SnapshotReader<u64>,
}

#[bombay::actor]
impl Meter {
    /// Returns what a reader saw while the turn that staged `by` was running.
    fn add(&mut self, by: u64, reply: ReplyHandle<u64>) -> Vec<Answer> {
        self.total += by;
        let staged = self.published.stage(self.total);
        let seen = *self.observer.load();
        vec![staged, reply.stage(seen)]
    }

    fn abandon(&self) -> u64 {
        drop(self.published.stage(u64::MAX));
        self.total
    }

    fn total(&self) -> u64 {
        self.total
    }

    fn fault(&mut self) -> u64 {
        panic!("the meter fails on purpose")
    }
}

fn meter() -> (Meter, SnapshotReader<u64>) {
    let Snapshot { writer, reader } = Snapshot::new(0);
    let meter = Meter {
        total: 0,
        published: writer,
        observer: reader.clone(),
    };
    (meter, reader)
}

#[bombay::test]
async fn a_staged_snapshot_is_published_after_its_turn_and_before_its_answer() {
    let (meter, reader) = meter();
    let mut app = App::begin().open().await.expect("start");
    let meter = app.actor(meter).await.expect("start");
    let app = app.ready().await.expect("start");

    let seen_inside = within(meter.add(3)).await.expect("the meter answers");
    assert_eq!(seen_inside, 0, "the transition itself publishes nothing");
    assert_eq!(*reader.load(), 3);
    let total = within(meter.abandon()).await.expect("the meter answers");
    assert_eq!(total, 3);
    assert_eq!(*reader.load(), 3, "a dropped stage publishes nothing");

    within(app.shutdown()).await.expect("clean shutdown");
    assert_eq!(*reader.load(), 3);
}

#[bombay::test]
async fn readers_keep_the_published_value_across_a_supervised_restart() {
    let (meter, reader) = meter();
    let mut app = App::begin().open().await.expect("start");
    let meter = app.actor(meter.supervise()).await.expect("start");
    let app = app.ready().await.expect("start");
    within(meter.add(5)).await.expect("the meter answers");
    let faulted = within(meter.fault()).await;
    assert!(faulted.is_err());
    assert_eq!(*reader.load(), 5);

    // The replacement starts from the template and publishes to the same readers.
    let total = within(async {
        loop {
            if let Ok(total) = meter.total().await {
                break total;
            }
            bombay::yield_now().await;
        }
    })
    .await;
    assert_eq!(
        total, 0,
        "the replacement does not inherit the failed state"
    );
    assert_eq!(*reader.load(), 5);
    within(meter.add(2)).await.expect("the replacement answers");
    assert_eq!(*reader.load(), 2);
    drop(within(app.shutdown_with_report()).await.expect("report"));
}
