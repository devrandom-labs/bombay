//! Any mix of outcomes gives every job the attempts, the end and the one effect
//! that a sequential model of it predicts.

use core::time::Duration;
use std::collections::BTreeMap;

use bombay::durable::Enqueued;
use bombay::ports::job::{
    DiscardReason, JobId, JobOutcome, JobPhase, PersistentClock, PriorAttempt,
};
use parking_lot::Mutex;
use proptest::collection::vec;
use proptest::prelude::{Just, ProptestConfig, Strategy, any};
use proptest::{prop_assert_eq, prop_oneof, proptest};
use tokio::runtime::Builder;

use super::support::{
    Hosting, SeenAttempt, Step, count, hosting, memory, quick_retry, timings, transfer, with_queue,
};

const MAX_ATTEMPTS: u32 = 3;
const MAX_DEFERRALS: u32 = 2;

/// How one run of a job ends.
#[derive(Clone, Copy, Debug)]
enum RunEnd {
    Done,
    Retry,
    Fail,
    Panic,
    Later,
    Discard,
}

/// One run: whether its transfer reached the payee, and how it ended.
#[derive(Clone, Copy, Debug)]
struct Run {
    delivers: Delivers,
    end: RunEnd,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Delivers {
    Yes,
    No,
}

fn runs() -> impl Strategy<Value = Vec<Run>> {
    let end = prop_oneof![
        Just(RunEnd::Done),
        Just(RunEnd::Retry),
        Just(RunEnd::Fail),
        Just(RunEnd::Panic),
        Just(RunEnd::Later),
        Just(RunEnd::Discard),
    ];
    let run = (any::<bool>(), end).prop_map(|(reaches, end)| Run {
        delivers: if reaches { Delivers::Yes } else { Delivers::No },
        end,
    });
    vec(run, 0..10)
}

/// A run past the end of a job's script delivers and succeeds.
const LAST: Run = Run {
    delivers: Delivers::Yes,
    end: RunEnd::Done,
};

fn run_at(script: &[Run], index: usize) -> Run {
    script.get(index).copied().unwrap_or(LAST)
}

#[derive(Debug, Eq, PartialEq)]
struct Expected {
    runs: Vec<(u32, PriorAttempt)>,
    phase: JobPhase,
    credited: u64,
}

/// What one job must do, decided without a queue.
fn expected(script: &[Run]) -> Expected {
    let mut runs = Vec::new();
    let mut spent = 0;
    let mut deferrals = 0;
    let mut prior = PriorAttempt::Resolved;
    let mut credited = 0;
    loop {
        let run = run_at(script, runs.len());
        let attempt = spent + 1;
        runs.push((attempt, prior));
        if run.delivers == Delivers::Yes {
            credited = 1;
        }
        let phase = match run.end {
            RunEnd::Done => Some(JobPhase::Done),
            RunEnd::Discard => Some(JobPhase::Discarded(DiscardReason::Undecodable)),
            RunEnd::Later if deferrals < MAX_DEFERRALS => {
                deferrals += 1;
                continue;
            }
            // A report about this run says nothing about an earlier lost one.
            RunEnd::Later | RunEnd::Retry => None,
            RunEnd::Fail | RunEnd::Panic => {
                prior = PriorAttempt::Unresolved;
                None
            }
        };
        spent = attempt;
        deferrals = 0;
        let exhausted = (spent == MAX_ATTEMPTS)
            .then_some(JobPhase::Discarded(DiscardReason::AttemptsExhausted));
        if let Some(phase) = phase.or(exhausted) {
            return Expected {
                runs,
                phase,
                credited,
            };
        }
    }
}

fn step(run: Run) -> Step {
    let end = match run.end {
        RunEnd::Done => Step::Report(JobOutcome::Done),
        RunEnd::Retry => Step::Report(JobOutcome::Retry),
        RunEnd::Fail => Step::Fail,
        RunEnd::Panic => Step::Panic,
        RunEnd::Later => Step::Report(JobOutcome::Later(Duration::from_millis(1))),
        RunEnd::Discard => Step::Report(JobOutcome::Discard(DiscardReason::Undecodable)),
    };
    match run.delivers {
        Delivers::Yes => Step::DeliverThen(Box::new(end)),
        Delivers::No => end,
    }
}

/// Run every script as one job and return what each did, with the payee's balance.
async fn observed(scripts: &[Vec<Run>]) -> (Vec<Expected>, u64) {
    let store = memory();
    let taken: Mutex<BTreeMap<JobId, usize>> = Mutex::new(BTreeMap::new());
    let owned = scripts.to_vec();
    let scripted = Hosting {
        timings: timings().with_max_deferrals(count(MAX_DEFERRALS)),
        retry: quick_retry(MAX_ATTEMPTS),
        ..hosting(PersistentClock::system(), move |seen: &SeenAttempt| {
            let mut taken = taken.lock();
            let runs = taken.entry(seen.id).or_insert(0);
            let index = *runs;
            *runs += 1;
            drop(taken);
            // A job's script is named by its amount: 1 for the first, 1000 for the second.
            let script = usize::try_from(seen.transfer.amount.ilog(1_000)).expect("few scripts");
            step(run_at(&owned[script], index))
        })
    };
    with_queue(&store, scripted, async |mut scene| {
        let mut jobs = Vec::new();
        let mut amount = 1;
        for script in scripts {
            let enqueued = scene.queue.enqueue(transfer(amount)).await;
            let Ok(Enqueued::Created(id)) = enqueued else {
                panic!("every job is new: {enqueued:?}");
            };
            jobs.push((id, expected(script).phase, amount));
            amount *= 1_000;
        }
        let mut ended = Vec::new();
        for (id, phase, amount) in &jobs {
            let status = scene
                .until(id, |fields| {
                    matches!(fields.phase, JobPhase::Done | JobPhase::Discarded(_))
                })
                .await;
            assert_eq!(status.payload().is_none(), *phase == JobPhase::Done);
            ended.push((*id, status.row().fields().phase.clone(), *amount));
        }
        let seen = scene.attempts.ready();
        let balance = scene.balance("payee").await.balance;
        let outcomes = ended
            .into_iter()
            .map(|(id, phase, amount)| Expected {
                runs: seen
                    .iter()
                    .filter(|seen| seen.id == id)
                    .map(SeenAttempt::run)
                    .collect(),
                phase,
                credited: balance / amount % 1_000,
            })
            .collect();
        (outcomes, balance)
    })
    .await
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 64,
        ..ProptestConfig::default()
    })]

    #[test]
    fn proptest_job_rows_linearizable_attempts_and_recipient_once_only(
        scripts in vec(runs(), 1..6),
    ) {
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("a runtime starts");
        let (observed, balance) = runtime.block_on(observed(&scripts));
        let expected: Vec<Expected> = scripts.iter().map(|script| expected(script)).collect();
        let credited: u64 = expected
            .iter()
            .zip(0_u32..)
            .map(|(job, index)| job.credited * 1_000_u64.pow(index))
            .sum();
        prop_assert_eq!(observed, expected);
        prop_assert_eq!(balance, credited);
    }
}
