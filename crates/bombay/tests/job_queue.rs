//! Laws of [`App::job_queue`](bombay::App::job_queue): which jobs exist, who
//! runs them, how often, and what a crash, a lost answer or a second runner
//! changes about that.
//!
//! The `out0N_*` laws carry the durability, fencing, bounding and retry laws of
//! the outbox this queue replaced; `rem0N_*` in `schedule` carry the reminders'.
#![cfg(feature = "durable")]

use core::future::pending;
use core::time::Duration;
use std::collections::BTreeSet;
use std::sync::Arc;

use bombay::durable::{Cancelled, Decision, Enqueued, Handled, JobQueueError};
use bombay::ports::job::{
    DiscardReason, JobOrigin, JobOutcome, JobPhase, JobQueueSchema, JobReach, JobSchedule,
    JobTimings, Occurrence, PersistentClock, PriorAttempt, UniquePolicy,
};
use bombay::{
    ActorFailureAssessment, FollowerEndKind, RetiredFollower, ShutdownError, ShutdownReport,
};
use tokio::sync::{Barrier, Semaphore};
use tokio::time::{Instant, sleep, timeout};

use scripted_store::{CallOrigin, Defect, WriteFault};
use support::{
    ChangeNothing, Credit, EmptyOrder, Hosting, OrderTransfers, PAST_RETRY, PATIENCE, START,
    SeenAttempt, SetTimer, Step, TimerPlan, Transfer, Transfers, advance, at, count,
    event_position, hang, hosting, idempotency, manual_clock, many, memory, outlast_lease,
    quick_retry, succeed, timings, transfer, unique, with_host, with_queue,
};

#[path = "job_queue/linearizable.rs"]
mod linearizable;
#[path = "job_queue/recipient.rs"]
mod recipient;
#[path = "job_queue/schedule.rs"]
mod schedule;
mod scripted_store;
#[path = "job_queue/start.rs"]
mod start;
#[path = "job_queue/support.rs"]
mod support;

const FAR: JobSchedule = JobSchedule::At(at(START + 500_000));

/// The follower ends of an application that survived a transient uncertain commit cleanly.
fn follower_ends(stopped: Result<ShutdownReport, ShutdownError>) -> Vec<FollowerEndKind> {
    let report = stopped.expect("the application is joined");
    assert_eq!(
        report.internal_failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    report
        .followers()
        .iter()
        .filter_map(RetiredFollower::end)
        .collect()
}

// =============================================================================
// OUT-01: Jobs Exist Exactly As Their Events and Callers Say
// =============================================================================

#[tokio::test]
async fn out01_one_event_creates_its_jobs_in_order_with_the_intakes_checkpoint() {
    let store = memory();
    with_queue(
        &store,
        hosting(manual_clock().clock(), hang),
        async |mut scene| {
            let payer = scene.ledger.get("payer");
            let command = payer.issue_command_id().await.expect("an id is issued");
            let order = || OrderTransfers {
                to: "payee",
                first: 7,
                second: 11,
            };
            let decided = payer
                .handle_with_id(command, b"order", order())
                .await
                .expect("the order commits");
            assert!(matches!(decided, Handled::Decided(Decision::Changed(_))));

            let mut seen = scene.attempts.take(2).await;
            seen.sort_by_key(|attempt| event_position(&attempt.origin));
            let created: Vec<_> = seen
                .iter()
                .map(|attempt| (event_position(&attempt.origin), attempt.transfer.amount))
                .collect();
            assert_eq!(created, [((1, 0), 7), ((1, 1), 11)]);
            assert_eq!(scene.rows().await.counts(), (2, 0));

            let from_intake: Vec<_> = scene
                .script
                .committed()
                .into_iter()
                .filter(|call| call.origin == CallOrigin::Checkpoint)
                .flat_map(|call| call.tables)
                .map(|table| table.batch.mutations().len())
                .collect();
            assert_eq!(from_intake, [2], "both rows commit with one checkpoint");

            let again = payer
                .handle_with_id(command, b"order", order())
                .await
                .expect("the repeated order is answered");
            assert!(matches!(again, Handled::Recorded(_)));
            assert_eq!(scene.attempts.drain().await.len(), 0);
            assert_eq!(scene.rows().await.counts(), (2, 0));
        },
    )
    .await;
}

#[tokio::test]
async fn out01_rejected_and_empty_commands_create_no_job() {
    let store = memory();
    with_queue(
        &store,
        hosting(manual_clock().clock(), succeed),
        async |mut scene| {
            let payer = scene.ledger.get("payer");
            let rejected = payer
                .handle(OrderTransfers {
                    to: "payee",
                    first: 0,
                    second: 0,
                })
                .await
                .expect("a refused command is an answer");
            assert_eq!(rejected, Decision::Rejected(EmptyOrder));
            let unchanged = payer
                .handle(ChangeNothing)
                .await
                .expect("an empty command is an answer");
            assert!(matches!(unchanged, Decision::NoOp(_)));
            let credited = payer.handle(Credit(3)).await.expect("the credit commits");
            assert!(matches!(credited, Decision::Changed(_)));

            assert_eq!(scene.attempts.drain().await.len(), 0);
            assert_eq!(scene.rows().await.counts(), (0, 0));
        },
    )
    .await;
}

#[tokio::test]
async fn out01_an_uncertain_enqueue_is_answered_by_its_idempotency_key() {
    let store = memory();
    with_queue(
        &store,
        hosting(manual_clock().clock(), hang),
        async |scene| {
            let draft = |key| transfer(5).scheduled(FAR).idempotent(idempotency(key));

            scene.script.fault_writes([WriteFault::LoseAnswer]);
            let lost_answer = scene.queue.enqueue(draft("written")).await;
            assert!(matches!(lost_answer, Err(JobQueueError::Uncertain(_))));
            let retried = scene.queue.enqueue(draft("written")).await;
            let [id] = scene.rows().await.ids()[..] else {
                panic!("one job was written");
            };
            assert_eq!(
                retried.expect("the retry is answered"),
                Enqueued::AlreadyQueued(id)
            );

            scene.script.fault_writes([WriteFault::LoseWrite]);
            let lost_write = scene.queue.enqueue(draft("unwritten")).await;
            assert!(matches!(lost_write, Err(JobQueueError::Uncertain(_))));
            assert_eq!(scene.rows().await.counts(), (1, 0));
            let retried = scene.queue.enqueue(draft("unwritten")).await;
            assert!(matches!(retried, Ok(Enqueued::Created(_))));

            scene.script.fault_writes([WriteFault::Refuse]);
            let refused = scene.queue.enqueue(draft("refused")).await;
            assert!(matches!(refused, Err(JobQueueError::NotApplied(_))));
            assert_eq!(scene.rows().await.counts(), (2, 0));
            assert_eq!(scene.script.faults_left(), 0);
        },
    )
    .await;
}

#[tokio::test]
async fn out01_equal_payloads_are_separate_jobs_and_equal_keys_are_one() {
    let store = memory();
    with_queue(
        &store,
        hosting(manual_clock().clock(), hang),
        async |scene| {
            let draft = |key| transfer(5).scheduled(FAR).idempotent(idempotency(key));
            let Ok(Enqueued::Created(first)) = scene.queue.enqueue(draft("a")).await else {
                panic!("the first key is new");
            };
            let Ok(Enqueued::Created(second)) = scene.queue.enqueue(draft("b")).await else {
                panic!("the second key is new");
            };
            let Ok(Enqueued::Created(unkeyed)) =
                scene.queue.enqueue(transfer(5).scheduled(FAR)).await
            else {
                panic!("a job without a key is always new");
            };
            assert_eq!(BTreeSet::from([first, second, unkeyed]).len(), 3);
            assert_eq!(
                scene.queue.enqueue(draft("a")).await.expect("answered"),
                Enqueued::AlreadyQueued(first)
            );
            assert_eq!(
                scene.status(&first).await.row().fields().origin,
                JobOrigin::Caller(idempotency("a"))
            );
            assert_eq!(scene.rows().await.counts(), (3, 0));
        },
    )
    .await;
}

#[tokio::test]
async fn reenqueue_of_a_due_job_changes_nothing() {
    let store = memory();
    let clock = manual_clock();
    let permits = Arc::new(Semaphore::new(0));
    let held = Arc::clone(&permits);
    let one_slot = Hosting {
        max_running: many(1),
        ..hosting(clock.clock(), move |_: &SeenAttempt| {
            Step::Admitted(Arc::clone(&held), JobOutcome::Done)
        })
    };
    with_queue(&store, one_slot, async |mut scene| {
        let blocking = scene.queue.enqueue(transfer(1)).await;
        assert!(matches!(blocking, Ok(Enqueued::Created(_))));
        assert_eq!(
            scene.attempts.next().await.transfer,
            Transfer::new("payee", 1)
        );

        let due_soon = || {
            transfer(2)
                .scheduled(JobSchedule::At(at(START + 10)))
                .idempotent(idempotency("due"))
        };
        let Ok(Enqueued::Created(id)) = scene.queue.enqueue(due_soon()).await else {
            panic!("the job is new");
        };
        advance(&clock, Duration::from_millis(20));
        let before = scene.rows().await;
        assert_eq!(
            scene.queue.enqueue(due_soon()).await.expect("answered"),
            Enqueued::AlreadyQueued(id)
        );
        assert_eq!(scene.rows().await.jobs, before.jobs);

        permits.add_permits(2);
        assert_eq!(
            scene.attempts.next().await.run(),
            (1, PriorAttempt::Resolved)
        );
        scene.until_phase(&id, &JobPhase::Done).await;
    })
    .await;
}

#[tokio::test]
async fn reenqueue_of_a_lapsed_claim_keeps_the_unresolved_attempt() {
    let store = memory();
    let clock = manual_clock();
    let keyed = || transfer(9).idempotent(idempotency("lapsed"));
    let id = with_queue(&store, hosting(clock.clock(), hang), async |mut scene| {
        let Ok(Enqueued::Created(id)) = scene.queue.enqueue(keyed()).await else {
            panic!("the job is new");
        };
        assert_eq!(scene.attempts.next().await.id, id);
        id
    })
    .await;

    let permits = Arc::new(Semaphore::new(0));
    let held = Arc::clone(&permits);
    let one_slot = Hosting {
        max_running: many(1),
        ..hosting(clock.clock(), move |_: &SeenAttempt| {
            Step::Admitted(Arc::clone(&held), JobOutcome::Done)
        })
    };
    with_queue(&store, one_slot, async |mut scene| {
        // The claim still holds, so the new job takes the only slot.
        let blocking = scene.queue.enqueue(transfer(1)).await;
        assert!(matches!(blocking, Ok(Enqueued::Created(_))));
        assert_eq!(scene.attempts.next().await.transfer.amount, 1);

        outlast_lease(&clock);
        assert_eq!(
            scene.queue.enqueue(keyed()).await.expect("answered"),
            Enqueued::AlreadyQueued(id)
        );
        permits.add_permits(2);
        let second = scene.attempts.next().await;
        assert_eq!(second.id, id);
        assert_eq!(second.run(), (2, PriorAttempt::Unresolved));
    })
    .await;
}

// =============================================================================
// OUT-02: Bounded Concurrency and Fair Paging
// =============================================================================

#[tokio::test]
async fn out02_running_jobs_never_exceed_the_limit() {
    let store = memory();
    let permits = Arc::new(Semaphore::new(0));
    let held = Arc::clone(&permits);
    let three_slots = Hosting {
        max_running: many(3),
        ..hosting(manual_clock().clock(), move |_: &SeenAttempt| {
            Step::Admitted(Arc::clone(&held), JobOutcome::Done)
        })
    };
    with_queue(&store, three_slots, async |mut scene| {
        for amount in 1..=12 {
            let created = scene.queue.enqueue(transfer(amount)).await;
            assert!(matches!(created, Ok(Enqueued::Created(_))));
        }
        let mut seen = scene.attempts.take(3).await;
        assert_eq!(scene.attempts.drain().await.len(), 0, "every slot is taken");
        permits.add_permits(12);
        seen.extend(scene.attempts.take(9).await);
        let amounts: BTreeSet<u64> = seen.iter().map(|seen| seen.transfer.amount).collect();
        assert_eq!(amounts, (1..=12).collect());
        assert_eq!(scene.peak_running(), 3);
    })
    .await;
}

#[tokio::test]
async fn out02_more_due_jobs_than_a_page_all_run_once() {
    let store = memory();
    let clock = manual_clock();
    with_queue(
        &store,
        hosting(clock.clock(), succeed),
        async |mut scene| {
            let soon = JobSchedule::At(at(START + 2_000));
            for amount in 1..=300 {
                let created = scene.queue.enqueue(transfer(amount).scheduled(soon)).await;
                assert!(matches!(created, Ok(Enqueued::Created(_))));
            }
            assert_eq!(scene.attempts.ready().len(), 0, "nothing is due yet");
            advance(&clock, Duration::from_secs(2));
            let seen = scene.attempts.take(300).await;
            let amounts: BTreeSet<u64> = seen.iter().map(|seen| seen.transfer.amount).collect();
            assert_eq!(amounts, (1..=300).collect());
            assert_eq!(scene.attempts.drain().await.len(), 0);
        },
    )
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn out02_a_burst_of_jobs_yields_to_other_entities() {
    let store = memory();
    let clock = manual_clock();
    with_queue(
        &store,
        hosting(clock.clock(), succeed),
        async |mut scene| {
            let soon = JobSchedule::At(at(START + 2_000));
            for amount in 1..=400 {
                let created = scene.queue.enqueue(transfer(amount).scheduled(soon)).await;
                assert!(matches!(created, Ok(Enqueued::Created(_))));
            }
            advance(&clock, Duration::from_secs(2));
            assert_eq!(scene.attempts.next().await.attempt, 1);
            let credited = scene.ledger.get("bystander").handle(Credit(1)).await;
            assert!(matches!(credited, Ok(Decision::Changed(_))));
            let overtaken = scene.attempts.ready().len();
            assert!(
                overtaken < 399,
                "the entity answered only after all {overtaken} other jobs"
            );
            assert_eq!(
                scene.attempts.take(399 - overtaken).await.len(),
                399 - overtaken
            );
        },
    )
    .await;
}

// =============================================================================
// OUT-04: A Claim Commits Before Its Effect
// =============================================================================

#[tokio::test]
async fn claim_store_error_never_runs_worker() {
    let store = memory();
    let clock = manual_clock();
    with_queue(
        &store,
        hosting(clock.clock(), succeed),
        async |mut scene| {
            let soon = JobSchedule::At(at(START + 10));
            let Ok(Enqueued::Created(id)) = scene.queue.enqueue(transfer(1).scheduled(soon)).await
            else {
                panic!("the job is new");
            };
            scene
                .script
                .fault_writes([WriteFault::Refuse, WriteFault::Refuse]);
            advance(&clock, Duration::from_millis(10));
            // Two refused claims, then one that is written: one run, counted once.
            assert_eq!(
                scene.attempts.next().await.run(),
                (1, PriorAttempt::Resolved)
            );
            assert_eq!(scene.script.faults_left(), 0);
            scene.until_phase(&id, &JobPhase::Done).await;
            assert_eq!(scene.attempts.drain().await.len(), 0);
        },
    )
    .await;
}

#[tokio::test]
async fn out04_an_uncertain_claim_never_runs_and_is_reclaimed_unresolved() {
    let store = memory();
    let clock = manual_clock();
    let (id, stopped) = with_host(
        &store,
        hosting(clock.clock(), succeed),
        async |mut scene| {
            let soon = JobSchedule::At(at(START + 10));
            let Ok(Enqueued::Created(id)) = scene.queue.enqueue(transfer(1).scheduled(soon)).await
            else {
                panic!("the job is new");
            };
            scene.script.fault_writes([WriteFault::LoseAnswer]);
            advance(&clock, Duration::from_millis(10));
            let claimed = scene
                .until(&id, |fields| {
                    matches!(fields.phase, JobPhase::Running { .. })
                })
                .await;
            assert_eq!(claimed.row().fields().attempt, 1);
            assert_eq!(
                scene.attempts.drain().await.len(),
                0,
                "an unconfirmed claim runs nothing"
            );
            id
        },
    )
    .await
    .expect("the application starts");
    assert_eq!(
        follower_ends(stopped),
        [
            FollowerEndKind::StopRequested,
            FollowerEndKind::StopRequested
        ]
    );

    outlast_lease(&clock);
    with_queue(
        &store,
        hosting(clock.clock(), succeed),
        async |mut scene| {
            let reclaimed = scene.attempts.next().await;
            assert_eq!(reclaimed.id, id);
            assert_eq!(reclaimed.run(), (2, PriorAttempt::Unresolved));
            scene.until_phase(&id, &JobPhase::Done).await;
        },
    )
    .await;
}

#[tokio::test]
async fn out04_a_lost_settlement_is_run_again_as_unresolved() {
    let store = memory();
    let clock = manual_clock();
    let permits = Arc::new(Semaphore::new(0));
    let held = Arc::clone(&permits);
    let gated = hosting(clock.clock(), move |_: &SeenAttempt| {
        Step::Admitted(Arc::clone(&held), JobOutcome::Done)
    });
    let (id, stopped) = with_host(&store, gated, async |mut scene| {
        let Ok(Enqueued::Created(id)) = scene.queue.enqueue(transfer(1)).await else {
            panic!("the job is new");
        };
        assert_eq!(scene.attempts.next().await.id, id);
        scene.script.fault_writes([WriteFault::LoseWrite]);
        permits.add_permits(1);
        assert_eq!(scene.attempts.drain().await.len(), 0);
        assert_eq!(scene.script.faults_left(), 0);
        assert!(matches!(
            scene.status(&id).await.row().fields().phase,
            JobPhase::Running { .. }
        ));
        id
    })
    .await
    .expect("the application starts");
    assert_eq!(
        follower_ends(stopped),
        [
            FollowerEndKind::StopRequested,
            FollowerEndKind::StopRequested
        ]
    );

    outlast_lease(&clock);
    with_queue(
        &store,
        hosting(clock.clock(), succeed),
        async |mut scene| {
            assert_eq!(
                scene.attempts.next().await.run(),
                (2, PriorAttempt::Unresolved)
            );
            scene.until_phase(&id, &JobPhase::Done).await;
        },
    )
    .await;
}

/// Let two runners read the same due job before either claims it, and return
/// how many of them ran it.
async fn runners_that_ran_one_job(defect: Defect) -> usize {
    let store = memory();
    let clock = manual_clock();
    let host = || Hosting {
        defect,
        ..hosting(clock.clock(), hang)
    };
    with_queue(&store, host(), async |mut first| {
        with_queue(&store, host(), async |mut second| {
            let soon = JobSchedule::At(at(START + 10));
            let created = first.queue.enqueue(transfer(1).scheduled(soon)).await;
            assert!(matches!(created, Ok(Enqueued::Created(_))));
            let offered = [first.script.table_writes(), second.script.table_writes()];
            first.script.hold_writes();
            second.script.hold_writes();
            advance(&clock, Duration::from_millis(10));
            timeout(PATIENCE, async {
                while first.script.table_writes() == offered[0]
                    || second.script.table_writes() == offered[1]
                {
                    sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("both runners offer a claim");
            first.script.release_writes();
            second.script.release_writes();
            let mut seen = first.attempts.drain().await;
            seen.extend(second.attempts.ready());
            seen.len()
        })
        .await
    })
    .await
}

#[tokio::test]
async fn out04_two_runners_claim_one_job_once() {
    assert_eq!(runners_that_ran_one_job(Defect::None).await, 1);
}

#[tokio::test]
async fn defect_inversion_ignoring_row_revisions_runs_one_job_twice() {
    assert_eq!(runners_that_ran_one_job(Defect::IgnoreRowRevision).await, 2);
}

#[tokio::test]
async fn two_runners_spend_at_most_two_commits_per_page() {
    let store = memory();
    let clock = manual_clock();
    let host = || Hosting {
        max_running: many(64),
        ..hosting(clock.clock(), hang)
    };
    with_queue(&store, host(), async |mut first| {
        with_queue(&store, host(), async |mut second| {
            let soon = JobSchedule::At(at(START + 10));
            for amount in 1..=64 {
                let created = first.queue.enqueue(transfer(amount).scheduled(soon)).await;
                assert!(matches!(created, Ok(Enqueued::Created(_))));
            }
            let offered = [first.script.table_writes(), second.script.table_writes()];
            advance(&clock, Duration::from_millis(10));
            let deadline = Instant::now() + PATIENCE;
            let mut seen = Vec::new();
            while seen.len() < 64 {
                assert!(Instant::now() < deadline, "only {} jobs ran", seen.len());
                seen.extend(first.attempts.ready());
                seen.extend(second.attempts.ready());
                sleep(Duration::from_millis(1)).await;
            }
            seen.extend(first.attempts.drain().await);
            seen.extend(second.attempts.ready());
            let distinct: BTreeSet<_> = seen.iter().map(|seen| seen.id).collect();
            assert_eq!((seen.len(), distinct.len()), (64, 64));
            let spent = [
                first.script.table_writes() - offered[0],
                second.script.table_writes() - offered[1],
            ];
            assert!(spent.iter().all(|writes| *writes <= 2), "spent {spent:?}");
        })
        .await;
    })
    .await;
}

// =============================================================================
// OUT-06: The Retry Budget Is Durable
// =============================================================================

#[tokio::test]
async fn out06_every_runner_spends_the_same_budget_and_the_discard_keeps_the_payload() {
    let store = memory();
    let clock = manual_clock();
    let mut runs = Vec::new();
    let mut job = None;
    for round in 1..=3 {
        let seen = with_queue(&store, hosting(clock.clock(), hang), async |mut scene| {
            if round == 1 {
                let created = scene.queue.enqueue(transfer(1)).await;
                assert!(matches!(created, Ok(Enqueued::Created(_))));
            }
            scene.attempts.next().await
        })
        .await;
        runs.push(seen.run());
        job = Some(seen);
        outlast_lease(&clock);
    }
    assert_eq!(
        runs,
        [
            (1, PriorAttempt::Resolved),
            (2, PriorAttempt::Unresolved),
            (3, PriorAttempt::Unresolved),
        ]
    );
    let job = job.expect("three rounds ran the job");
    with_queue(&store, hosting(clock.clock(), hang), async |mut scene| {
        let discarded = JobPhase::Discarded(DiscardReason::AttemptsExhausted);
        let status = scene.until_phase(&job.id, &discarded).await;
        assert_eq!(status.payload(), Some(&job.payload[..]));
        assert_eq!(status.row().fields().prior, PriorAttempt::Unresolved);
        assert_eq!(scene.attempts.drain().await.len(), 0);
    })
    .await;
}

#[tokio::test]
async fn out06_a_lost_attempt_stays_unresolved_across_later_reported_retries() {
    let store = memory();
    let script = |seen: &SeenAttempt| match seen.attempt {
        1 => Step::Fail,
        2 => Step::Panic,
        3 => Step::Report(JobOutcome::Retry),
        _ => Step::Report(JobOutcome::Done),
    };
    let patient = Hosting {
        retry: quick_retry(4),
        ..hosting(PersistentClock::system(), script)
    };
    with_queue(&store, patient, async |mut scene| {
        let Ok(Enqueued::Created(id)) = scene.queue.enqueue(transfer(1)).await else {
            panic!("the job is new");
        };
        let runs: Vec<_> = scene
            .attempts
            .take(4)
            .await
            .iter()
            .map(SeenAttempt::run)
            .collect();
        assert_eq!(
            runs,
            [
                (1, PriorAttempt::Resolved),
                (2, PriorAttempt::Unresolved),
                (3, PriorAttempt::Unresolved),
                (4, PriorAttempt::Unresolved),
            ]
        );
        scene.until_phase(&id, &JobPhase::Done).await;
    })
    .await;
}

#[tokio::test]
async fn done_row_has_no_payload_and_discarded_row_has() {
    let store = memory();
    let reason = DiscardReason::Rejected(Box::from("no such payee"));
    let rejection = reason.clone();
    let judge = move |seen: &SeenAttempt| {
        Step::Report(match seen.transfer.amount {
            1 => JobOutcome::Done,
            _ => JobOutcome::Discard(rejection.clone()),
        })
    };
    with_queue(
        &store,
        hosting(manual_clock().clock(), judge),
        async |mut scene| {
            let Ok(Enqueued::Created(good)) = scene.queue.enqueue(transfer(1)).await else {
                panic!("the first job is new");
            };
            let Ok(Enqueued::Created(poison)) = scene.queue.enqueue(transfer(2)).await else {
                panic!("the second job is new");
            };
            let seen = scene.attempts.take(2).await;
            let poisoned = seen
                .iter()
                .find(|seen| seen.id == poison)
                .expect("the poisoned job ran");

            let done = scene.until_phase(&good, &JobPhase::Done).await;
            assert_eq!(done.payload(), None);
            let discarded = scene
                .until_phase(&poison, &JobPhase::Discarded(reason))
                .await;
            assert_eq!(discarded.payload(), Some(&poisoned.payload[..]));
            assert_eq!(discarded.row().fields().attempt, 1);
            assert_eq!(scene.attempts.drain().await.len(), 0);
        },
    )
    .await;
}

#[tokio::test]
async fn later_gives_its_attempt_back_up_to_the_limit() {
    let store = memory();
    let snoozed = Hosting {
        timings: timings().with_max_deferrals(count(2)),
        ..hosting(PersistentClock::system(), |_: &SeenAttempt| {
            Step::Report(JobOutcome::Later(Duration::from_millis(1)))
        })
    };
    with_queue(&store, snoozed, async |mut scene| {
        let Ok(Enqueued::Created(id)) = scene.queue.enqueue(transfer(1)).await else {
            panic!("the job is new");
        };
        let discarded = JobPhase::Discarded(DiscardReason::AttemptsExhausted);
        scene.until_phase(&id, &discarded).await;
        let runs: Vec<u32> = scene
            .attempts
            .ready()
            .iter()
            .map(|seen| seen.attempt)
            .collect();
        // Every third snooze in a row spends its attempt.
        assert_eq!(runs, [1, 1, 1, 2, 2, 2, 3, 3, 3]);
    })
    .await;
}

// =============================================================================
// Deadlines, Leases and Slots
// =============================================================================

#[tokio::test]
async fn hung_attempt_is_abandoned_at_its_deadline() {
    let store = memory();
    let clock = manual_clock();
    let deadline = Duration::from_millis(100);
    let hung_once = Hosting {
        max_running: many(1),
        timings: JobTimings::standard(deadline).expect("valid timings"),
        ..hosting(clock.clock(), |seen: &SeenAttempt| match seen.attempt {
            1 => Step::Hang,
            _ => Step::Report(JobOutcome::Done),
        })
    };
    with_queue(&store, hung_once, async |mut scene| {
        let started = Instant::now();
        let Ok(Enqueued::Created(id)) = scene.queue.enqueue(transfer(1)).await else {
            panic!("the job is new");
        };
        assert_eq!(scene.attempts.next().await.attempt, 1);
        let waiting = scene.until_phase(&id, &JobPhase::Scheduled).await;
        assert!(started.elapsed() >= deadline);
        assert_eq!(waiting.row().fields().prior, PriorAttempt::Unresolved);

        advance(&clock, PAST_RETRY);
        assert_eq!(
            scene.attempts.next().await.run(),
            (2, PriorAttempt::Unresolved)
        );
        scene.until_phase(&id, &JobPhase::Done).await;
    })
    .await;
}

#[tokio::test]
async fn sixteen_hung_attempts_do_not_stop_the_queue() {
    let store = memory();
    let deadline = Duration::from_millis(300);
    let sixteen_slots = Hosting {
        max_running: many(16),
        timings: JobTimings::standard(deadline).expect("valid timings"),
        ..hosting(manual_clock().clock(), |seen: &SeenAttempt| {
            match seen.transfer.amount {
                99 => Step::Report(JobOutcome::Done),
                _ => Step::Hang,
            }
        })
    };
    with_queue(&store, sixteen_slots, async |mut scene| {
        for amount in 1..=16 {
            let created = scene.queue.enqueue(transfer(amount)).await;
            assert!(matches!(created, Ok(Enqueued::Created(_))));
        }
        let hung = scene.attempts.take(16).await;
        assert!(hung.iter().all(|seen| seen.transfer.amount <= 16));
        let Ok(Enqueued::Created(healthy)) = scene.queue.enqueue(transfer(99)).await else {
            panic!("the healthy job is new");
        };
        assert_eq!(scene.attempts.next().await.id, healthy);
        scene.until_phase(&healthy, &JobPhase::Done).await;
    })
    .await;
}

#[tokio::test]
async fn renewed_attempt_runs_past_its_first_lease() {
    let store = memory();
    let short_lease = timings()
        .with_max_clock_skew(Duration::from_millis(20))
        .and_then(|timings| timings.with_lease(Duration::from_millis(600)))
        .expect("the short lease outlasts the skew");
    let slow = Hosting {
        timings: short_lease,
        ..hosting(PersistentClock::system(), |_: &SeenAttempt| {
            Step::After(Duration::from_millis(1_500), JobOutcome::Done)
        })
    };
    // A second runner takes the job over as soon as its lease lapses.
    let rival = Hosting {
        timings: short_lease,
        ..hosting(PersistentClock::system(), hang)
    };
    with_queue(&store, slow, async |mut scene| {
        let Ok(Enqueued::Created(id)) = scene.queue.enqueue(transfer(1)).await else {
            panic!("the job is new");
        };
        assert_eq!(scene.attempts.next().await.attempt, 1);
        with_queue(&store, rival, async |mut waiting| {
            let done = scene.until_phase(&id, &JobPhase::Done).await;
            assert_eq!(done.row().fields().attempt, 1);
            assert_eq!(waiting.attempts.ready().len(), 0);
        })
        .await;
    })
    .await;
}

#[tokio::test]
async fn busy_runner_still_prunes() {
    let store = memory();
    let clock = manual_clock();
    let busy = Hosting {
        max_running: many(1),
        timings: timings()
            .with_retain_settled(Duration::from_secs(1))
            .expect("valid timings"),
        ..hosting(clock.clock(), |seen: &SeenAttempt| {
            match seen.transfer.amount {
                1 => Step::Report(JobOutcome::Done),
                _ => Step::Hang,
            }
        })
    };
    with_queue(&store, busy, async |mut scene| {
        let Ok(Enqueued::Created(settled)) = scene.queue.enqueue(transfer(1)).await else {
            panic!("the first job is new");
        };
        scene.until_phase(&settled, &JobPhase::Done).await;
        let Ok(Enqueued::Created(running)) = scene.queue.enqueue(transfer(2)).await else {
            panic!("the second job is new");
        };
        assert_eq!(scene.attempts.take(2).await.len(), 2);
        assert_eq!(scene.rows().await.counts(), (2, 0));

        advance(&clock, Duration::from_secs(1));
        assert_eq!(scene.until_rows(1, 0).await.ids(), [running]);
    })
    .await;
}

// =============================================================================
// Unique Keys and Races
// =============================================================================

#[tokio::test]
async fn unique_key_is_free_as_soon_as_its_job_settles() {
    let store = memory();
    let clock = manual_clock();
    with_queue(&store, hosting(clock.clock(), succeed), async |scene| {
        let owned = |amount| transfer(amount).unique(unique("only"));
        let Ok(Enqueued::Created(settled)) = scene.queue.enqueue(owned(1)).await else {
            panic!("the key is free");
        };
        scene.until_phase(&settled, &JobPhase::Done).await;
        assert_eq!(scene.rows().await.counts(), (1, 0));

        let Ok(Enqueued::Created(waiting)) = scene.queue.enqueue(owned(2).scheduled(FAR)).await
        else {
            panic!("a settled job no longer holds its key");
        };
        assert_eq!(scene.rows().await.counts(), (2, 1));
        assert_eq!(
            scene.status(&waiting).await.row().fields().unique,
            UniquePolicy::OnePerKey(unique("only"))
        );

        let Ok(Enqueued::Replaced { created, replaced }) =
            scene.queue.enqueue(owned(3).scheduled(FAR)).await
        else {
            panic!("a waiting job is replaced");
        };
        assert_eq!(replaced, waiting);
        assert_eq!(scene.rows().await.counts(), (2, 1));
        assert_eq!(
            scene.queue.cancel(&unique("only")).await.expect("answered"),
            Cancelled::Removed(created)
        );
        assert_eq!(
            scene.queue.cancel(&unique("only")).await.expect("answered"),
            Cancelled::NotQueued
        );
        assert_eq!(scene.rows().await.counts(), (1, 0));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn intake_and_enqueue_race_leaves_one_owner() {
    let store = memory();
    with_queue(
        &store,
        hosting(manual_clock().clock(), hang),
        async |scene| {
            // The event and the callers ask for the same unique key: the account's own stream.
            let far = TimerPlan::Once {
                due: START + 500_000,
            };
            let payer = scene.ledger.get("payer");
            let first = payer
                .handle(SetTimer {
                    to: "payee",
                    amount: 1,
                    plan: far,
                })
                .await;
            assert!(matches!(first, Ok(Decision::Changed(_))));
            let from_event = scene.until_rows(1, 1).await.ids()[0];
            let UniquePolicy::OnePerKey(key) = scene
                .status(&from_event)
                .await
                .row()
                .fields()
                .unique
                .clone()
            else {
                panic!("a timer owns its account's key");
            };

            for round in 0..20_u64 {
                let gate = Arc::new(Barrier::new(3));
                let set = tokio::spawn({
                    let (gate, payer) = (Arc::clone(&gate), payer.clone());
                    async move {
                        gate.wait().await;
                        payer
                            .handle(SetTimer {
                                to: "payee",
                                amount: round,
                                plan: far,
                            })
                            .await
                    }
                });
                let callers: Vec<_> = (0..2_u64)
                    .map(|caller| {
                        let (gate, queue, key) =
                            (Arc::clone(&gate), scene.queue.clone(), key.clone());
                        tokio::spawn(async move {
                            gate.wait().await;
                            queue
                                .enqueue(transfer(100 + caller).scheduled(FAR).unique(key))
                                .await
                        })
                    })
                    .collect();
                let set = set.await.expect("the setter ends");
                assert!(matches!(set, Ok(Decision::Changed(_))));
                for caller in callers {
                    let enqueued = caller.await.expect("the caller ends");
                    assert!(matches!(
                        enqueued,
                        Ok(Enqueued::Created(_) | Enqueued::Replaced { .. })
                    ));
                }
            }
            // One more event proves that the intake absorbed all the raced ones.
            let last = payer
                .handle(SetTimer {
                    to: "payee",
                    amount: 77,
                    plan: far,
                })
                .await;
            assert!(matches!(last, Ok(Decision::Changed(_))));
            timeout(PATIENCE, async {
                loop {
                    let rows = scene.rows().await;
                    assert_eq!(rows.counts(), (1, 1), "one key has one live job");
                    let owner = scene.queue.status(&rows.ids()[0]).await;
                    let settled = owner.expect("the row can be read").is_some_and(|status| {
                        match &status.row().fields().origin {
                            JobOrigin::Event(event) => event.version().get() == 22,
                            _ => false,
                        }
                    });
                    if settled {
                        break;
                    }
                    sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("the last timer wins");
        },
    )
    .await;
}

#[tokio::test]
async fn intake_conflict_backs_off_and_continues() {
    let store = memory();
    with_queue(
        &store,
        hosting(manual_clock().clock(), hang),
        async |scene| {
            let far = |amount| SetTimer {
                to: "payee",
                amount,
                plan: TimerPlan::Once {
                    due: START + 500_000,
                },
            };
            let payer = scene.ledger.get("payer");
            assert!(matches!(
                payer.handle(far(1)).await,
                Ok(Decision::Changed(_))
            ));
            let replaced = scene.until_rows(1, 1).await.ids();

            // The next timer replaces the first, so it depends on rows a rival rewrites.
            scene.script.fault_intake([WriteFault::LoseRace; 3]);
            assert!(matches!(
                payer.handle(far(2)).await,
                Ok(Decision::Changed(_))
            ));
            timeout(PATIENCE, async {
                while scene.rows().await.ids() == replaced {
                    sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("the intake outlasts three lost races");
            assert_eq!(scene.script.faults_left(), 0);
            assert_eq!(scene.rows().await.counts(), (1, 1));

            // Its checkpoint moved too: a later event is absorbed as usual.
            let other = scene.ledger.get("other").handle(far(3)).await;
            assert!(matches!(other, Ok(Decision::Changed(_))));
            scene.until_rows(2, 2).await;
        },
    )
    .await;
}

#[tokio::test]
async fn slow_commit_below_the_floor_is_found_by_the_rescan() {
    let store = memory();
    let clock = manual_clock();
    // This host's clock never reaches the job it writes, so it never runs it.
    let slow_clock = manual_clock();
    let scheduled = |amount, due| transfer(amount).scheduled(JobSchedule::At(at(due)));
    with_queue(
        &store,
        hosting(clock.clock(), succeed),
        async |mut scene| {
            let first = scene.queue.enqueue(scheduled(1, START + 10_000)).await;
            assert!(matches!(first, Ok(Enqueued::Created(_))));
            // More than the clock skew past the first job, so the floor moves up to it.
            advance(&clock, Duration::from_secs(20));
            assert_eq!(scene.attempts.next().await.transfer.amount, 1);
            // One more idle scan, which starts at the floor.
            sleep(Duration::from_millis(1_100)).await;

            with_queue(&store, hosting(slow_clock.clock(), hang), async |slow| {
                let late = slow.queue.enqueue(scheduled(2, START + 5_000)).await;
                let Ok(Enqueued::Created(late)) = late else {
                    panic!("the late job is new: {late:?}");
                };
                sleep(Duration::from_millis(1_300)).await;
                assert_eq!(scene.attempts.ready().len(), 0, "it lies below the floor");

                advance(&clock, Duration::from_secs(45));
                let found = scene.attempts.next().await;
                assert_eq!((found.id, found.attempt), (late, 1));
                scene.until_phase(&late, &JobPhase::Done).await;
            })
            .await;
        },
    )
    .await;
}

#[tokio::test]
async fn delivery_names_its_queue_and_reach() {
    let store = memory();
    with_queue(
        &store,
        hosting(manual_clock().clock(), succeed),
        async |mut scene| {
            let created = scene.queue.enqueue(transfer(4)).await;
            assert!(matches!(created, Ok(Enqueued::Created(_))));
            let seen = scene.attempts.next().await;
            assert_eq!(seen.queue.as_str(), Transfers::NAME);
            assert_eq!(seen.reach, JobReach::SameStore);
            assert_eq!(seen.occurrence, Occurrence::Single);
            assert_eq!(seen.received(&seen.payload).reach(), JobReach::OtherStore);
        },
    )
    .await;
}

// =============================================================================
// Dropped Applications
// =============================================================================

#[tokio::test]
async fn an_application_dropped_without_shutdown_stops_running_jobs() {
    let store = memory();
    // Only the queue's runner keeps the worker, and the worker keeps this.
    let answer = Arc::new(JobOutcome::Done);
    let runner = Arc::downgrade(&answer);
    let started = Semaphore::new(0);
    let hosting = hosting(manual_clock().clock(), move |_: &SeenAttempt| {
        Step::Report(JobOutcome::clone(&answer))
    });
    let host = with_host(&store, hosting, async |_scene| {
        started.add_permits(1);
        pending::<()>().await;
    });
    tokio::select! {
        _stopped = host => panic!("the host runs until it is dropped"),
        permit = started.acquire() => permit.expect("the permits stay open").forget(),
    }

    let gone = timeout(PATIENCE, async {
        while runner.strong_count() > 0 {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert_eq!(gone, Ok(()), "the runner outlived its application");
}
