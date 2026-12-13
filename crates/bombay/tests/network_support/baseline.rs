//! Process-wide descriptor and `dhat` heap baseline checks for isolated remote tests.
//!
//! Each integration test that mounts this module owns the `#[global_allocator]`
//! (`dhat::Alloc`) and runs every measurement in a single-threaded child copy
//! of its own binary via [`isolated_baseline!`].

use core::time::Duration;
use parking_lot::{Condvar, Mutex};
use std::env::{self, VarError};
use std::fs;
use std::process::Command;
use std::sync::{Barrier, Mutex as StdMutex, PoisonError};
use std::thread;
use tokio::task;
use tokio::time::{Instant, sleep};

pub(crate) const QUIESCENCE_POLL: Duration = Duration::from_millis(20);
const STEADY_POLLS: usize = 10;
/// `parking_lot_core` sizes its global table to `(num_threads * 3).next_power_of_two()`;
/// 22 concurrent threads grow it to 128 buckets (covering 42 live threads, well above
/// the 64->128 step whose 8 224 B allocation would exceed `RECHECKED_GROWTH_BOUND_BYTES`).
const PARKING_LOT_WARM_THREADS: usize = 22;
const ROLE: &str = "BOMBAY_BASELINE_ROLE";
pub(crate) const COMPLETED: &str = "isolated baseline completed";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Baseline {
    pub(crate) open_fds: usize,
    pub(crate) heap_bytes: usize,
}

#[derive(Debug)]
pub(crate) struct Residue {
    pub(crate) baseline: Baseline,
    pub(crate) observed: Baseline,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Schedule {
    pub(crate) repeated_rounds: usize,
    pub(crate) warm_up_rounds: usize,
    pub(crate) heap_growth_bytes: usize,
    pub(crate) rechecked_growth_bytes: usize,
    pub(crate) deadline: Duration,
}

#[derive(Clone, Copy)]
pub(crate) enum IsolationRole {
    Launcher,
    Isolated,
}

fn open_fds() -> usize {
    fs::read_dir("/dev/fd")
        .expect("the process descriptor directory")
        .count()
}

pub(crate) fn sample() -> Baseline {
    Baseline {
        open_fds: open_fds(),
        heap_bytes: dhat::HeapStats::get().curr_bytes,
    }
}

/// Wait until open descriptors and live heap return within `heap_growth_bytes` of `baseline`.
pub(crate) async fn quiesce(
    baseline: Baseline,
    heap_growth_bytes: usize,
    deadline: Duration,
) -> Result<Baseline, Residue> {
    let started = Instant::now();
    loop {
        let observed = sample();
        let growth = observed.heap_bytes.saturating_sub(baseline.heap_bytes);
        if observed.open_fds <= baseline.open_fds && growth <= heap_growth_bytes {
            return Ok(observed);
        }
        if started.elapsed() >= deadline {
            return Err(Residue { baseline, observed });
        }
        sleep(QUIESCENCE_POLL).await;
    }
}

/// Wait until both descriptor and live heap counts stop moving, or return the last sample on timeout.
async fn try_settled(baseline: Baseline, deadline: Duration) -> Result<Baseline, Residue> {
    let started = Instant::now();
    let mut previous = sample();
    let mut steady = 0;
    while steady < STEADY_POLLS {
        if started.elapsed() >= deadline {
            return Err(Residue {
                baseline,
                observed: previous,
            });
        }
        sleep(QUIESCENCE_POLL).await;
        let current = sample();
        steady = if current == previous { steady + 1 } else { 0 };
        previous = current;
    }
    Ok(previous)
}

/// The post-warm-up baseline, once both counts stop moving.
pub(crate) async fn settled(deadline: Duration) -> Baseline {
    let initial = sample();
    try_settled(initial, deadline)
        .await
        .unwrap_or_else(|residue| panic!("the warm-up round never settled: {residue:?}"))
}

async fn recheck(
    schedule: &Schedule,
    baseline: Baseline,
    completed: usize,
    residue: Residue,
    run: &impl AsyncFn(usize),
) -> Result<Baseline, Residue> {
    if residue.observed.open_fds > baseline.open_fds {
        return Err(residue);
    }
    let anchor = try_settled(baseline, schedule.deadline).await?;
    let growth = anchor.heap_bytes.saturating_sub(baseline.heap_bytes);
    if anchor.open_fds > baseline.open_fds || growth > schedule.rechecked_growth_bytes {
        return Err(Residue {
            baseline,
            observed: anchor,
        });
    }
    println!("rechecking {residue:?} over {completed} rounds from {anchor:?}");
    for _ in 0..completed.div_ceil(schedule.warm_up_rounds) {
        run(schedule.warm_up_rounds).await;
    }
    quiesce(anchor, schedule.heap_growth_bytes, schedule.deadline).await?;
    Ok(anchor)
}

/// Heap growth past the bound is rechecked once: from a new anchor, at least as
/// many rounds again as have already run, no more at once than the warm-up. A
/// container that grows by doubling reallocates within that, and so does a
/// steady leak; a one-time allocation stays flat. The batches that remain are
/// then held to the new anchor. A held descriptor is never rechecked.
pub(crate) async fn batches(
    schedule: &Schedule,
    run: impl AsyncFn(usize),
) -> Result<Baseline, Residue> {
    assert!(
        schedule.warm_up_rounds > 0,
        "warm-up rounds must be positive"
    );
    run(schedule.warm_up_rounds).await;
    let mut anchor = settled(schedule.deadline).await;
    let mut completed = schedule.warm_up_rounds;
    let plus_one = schedule
        .repeated_rounds
        .checked_add(1)
        .expect("repeated rounds fit");
    let mut remaining = [1, schedule.repeated_rounds, plus_one].into_iter();
    while let Some(rounds) = remaining.next() {
        run(rounds).await;
        completed = completed.checked_add(rounds).expect("completed rounds fit");
        let Err(residue) = quiesce(anchor, schedule.heap_growth_bytes, schedule.deadline).await
        else {
            continue;
        };
        anchor = recheck(schedule, anchor, completed, residue, &run).await?;
        for later in remaining.by_ref() {
            run(later).await;
            quiesce(anchor, schedule.heap_growth_bytes, schedule.deadline).await?;
        }
    }
    Ok(anchor)
}

/// Pre-size `parking_lot_core`'s global hash table before `dhat::Profiler`
/// begins recording so first-time thread lock contention on `dhat::Alloc`,
/// Tokio, or Zenoh never permanently grows the table mid-measurement.
///
/// All threads finish spawning before any enters `parking_lot`, and each
/// thread enters `parking_lot_core::park` serially under `std::sync::Mutex`
/// so `dhat::Alloc`'s global `parking_lot::Mutex` stays uncontended while
/// `grow_hashtable` holds all bucket locks.
fn warm_parking_lot() {
    let spawned = Barrier::new(PARKING_LOT_WARM_THREADS + 1);
    let done = Barrier::new(PARKING_LOT_WARM_THREADS);
    let turn = StdMutex::new(());
    let mutex = Mutex::new(());
    let condvar = Condvar::new();
    thread::scope(|scope| {
        for _ in 0..PARKING_LOT_WARM_THREADS {
            scope.spawn(|| {
                spawned.wait();
                let turn_guard = turn.lock().unwrap_or_else(PoisonError::into_inner);
                let mut guard = mutex.lock();
                condvar.wait_for(&mut guard, Duration::ZERO);
                drop(guard);
                drop(turn_guard);
                done.wait();
            });
        }
        spawned.wait();
    });
}

/// Descriptor and heap counts are process-wide, so each measurement owns a process.
pub(crate) async fn isolate(test: &'static str) -> IsolationRole {
    match env::var(ROLE) {
        Ok(value) if value == test => {
            task::spawn_blocking(warm_parking_lot)
                .await
                .expect("the parking_lot warm-up task joins");
            return IsolationRole::Isolated;
        }
        Err(VarError::NotPresent) => {}
        other => panic!("unexpected baseline process role for {test}: {other:?}"),
    }
    let executable = env::current_exe().expect("the owning test executable");
    let output = task::spawn_blocking(move || {
        Command::new(executable)
            .args([test, "--exact", "--test-threads=1", "--nocapture"])
            .env(ROLE, test)
            .output()
            .expect("the isolated measurement runs")
    })
    .await
    .expect("the isolated launcher task joins");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    print!("{stdout}");
    eprint!("{stderr}");
    assert!(output.status.success(), "{:?}", output.status);
    assert_eq!(stdout.matches("running 1 test").count(), 1);
    assert_eq!(stdout.matches(COMPLETED).count(), 1);
    IsolationRole::Launcher
}

macro_rules! isolated_baseline {
    ($name:ident, $body:expr) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() {
            match $crate::baseline::isolate(stringify!($name)).await {
                $crate::baseline::IsolationRole::Launcher => {}
                $crate::baseline::IsolationRole::Isolated => {
                    $body.await;
                    println!("{}", $crate::baseline::COMPLETED);
                }
            }
        }
    };
}

pub(crate) use isolated_baseline;
