//! Jobs an entity sets for itself: when they run, and that a cancelled or
//! replaced one never changes the entity again.

use core::num::{NonZeroU32, NonZeroU64};
use core::time::Duration;
use std::sync::Arc;

use bombay::durable::{
    Decision, DurableStoreBackend, Enqueued, EntityError, Handled, JobRefusal, Resolution,
};
use bombay::entity::RetirementMode;
use bombay::ports::job::{
    DiscardReason, JobId, JobOutcome, JobPhase, JobReach, JobSchedule, Occurrence, PriorAttempt,
};
use tokio::sync::{Barrier, Semaphore};
use tokio::time::{Instant, sleep};

use super::support::{
    Applied, ClearTimer, Credit, Hosting, LedgerState, Note, PAST_RETRY, PATIENCE, START, Scene,
    SeenAttempt, SetTimer, Step, TimerPlan, advance, applied_now, at, count, deliver, hang,
    hosting, manual_clock, many, memory, nth, quick_retry, succeed, timings, transfer, with_queue,
};

const ACCOUNT: &str = "saver";
const SOON: TimerPlan = TimerPlan::Once { due: START + 10 };
const FAR: TimerPlan = TimerPlan::Once {
    due: START + 500_000,
};

const fn own_timer(amount: u64, plan: TimerPlan) -> SetTimer {
    SetTimer {
        to: ACCOUNT,
        amount,
        plan,
    }
}

/// Set the account's timer and return the job it became.
async fn timer_set<Backend: DurableStoreBackend>(scene: &Scene<Backend>, timer: SetTimer) -> JobId {
    let set = scene.ledger.get(ACCOUNT).handle(timer).await;
    assert!(matches!(set, Ok(Decision::Changed(_))));
    scene.until_rows(1, 1).await.ids()[0]
}

fn refusal(answer: Applied) -> JobRefusal {
    let Err(EntityError::Store(stop)) = answer else {
        panic!("the entity did not refuse the job: {answer:?}");
    };
    let Resolution::JobRefused(refusal) = *stop else {
        panic!("the entity refused the job for another cause");
    };
    refusal
}

// =============================================================================
// REM-02: A Timer Is Set and Cleared With Its Event
// =============================================================================

#[tokio::test]
async fn rem02_a_timer_is_replaced_and_cleared_as_one_job() {
    let store = memory();
    with_queue(
        &store,
        hosting(manual_clock().clock(), hang),
        async |scene| {
            let first = timer_set(&scene, own_timer(1, FAR)).await;
            let status = scene.status(&first).await;
            assert_eq!(status.row().fields().due, at(START + 500_000));

            let account = scene.ledger.get(ACCOUNT);
            let replaced = account.handle(own_timer(2, FAR)).await;
            assert!(matches!(replaced, Ok(Decision::Changed(_))));
            let second = loop {
                let id = scene.until_rows(1, 1).await.ids()[0];
                if id != first {
                    break id;
                }
                sleep(Duration::from_millis(1)).await;
            };
            let gone = scene.queue.status(&first).await;
            assert_eq!(gone.expect("the row can be read"), None);
            assert_eq!(
                scene.status(&second).await.row().fields().phase,
                JobPhase::Scheduled
            );

            let cleared = account.handle(ClearTimer).await;
            assert!(matches!(cleared, Ok(Decision::Changed(_))));
            scene.until_rows(0, 0).await;
        },
    )
    .await;
}

#[tokio::test]
async fn rem02_timers_of_two_accounts_are_separate() {
    let store = memory();
    with_queue(
        &store,
        hosting(manual_clock().clock(), hang),
        async |scene| {
            timer_set(&scene, own_timer(1, FAR)).await;
            let other = scene.ledger.get("other");
            let set = other
                .handle(SetTimer {
                    to: "other",
                    amount: 2,
                    plan: FAR,
                })
                .await;
            assert!(matches!(set, Ok(Decision::Changed(_))));
            scene.until_rows(2, 2).await;
            let cleared = other.handle(ClearTimer).await;
            assert!(matches!(cleared, Ok(Decision::Changed(_))));
            let left = scene.until_rows(1, 1).await.ids()[0];
            assert_eq!(
                scene.status(&left).await.row().fields().phase,
                JobPhase::Scheduled
            );
        },
    )
    .await;
}

// =============================================================================
// REM-05: Due Times and Missed Occurrences
// =============================================================================

#[tokio::test]
async fn rem05_a_job_runs_at_its_due_instant_and_not_before() {
    let store = memory();
    let clock = manual_clock();
    with_queue(
        &store,
        hosting(clock.clock(), succeed),
        async |mut scene| {
            let due = JobSchedule::At(at(START + 10));
            let created = scene.queue.enqueue(transfer(1).scheduled(due)).await;
            assert!(matches!(created, Ok(Enqueued::Created(_))));
            advance(&clock, Duration::from_millis(9));
            assert_eq!(scene.attempts.drain().await.len(), 0);
            advance(&clock, Duration::from_millis(1));
            assert_eq!(scene.attempts.next().await.occurrence, Occurrence::Single);
        },
    )
    .await;
}

/// Run a repeating timer's first occurrence, stop for six more, and return the
/// occurrences the next owner ran with the row they left behind.
async fn occurrences_after_six_missed(plan: TimerPlan) -> (Vec<Occurrence>, Occurrence, u64) {
    let store = memory();
    let clock = manual_clock();
    with_queue(
        &store,
        hosting(clock.clock(), deliver),
        async |mut scene| {
            let timer = timer_set(&scene, own_timer(10, plan)).await;
            advance(&clock, Duration::from_secs(1));
            assert_eq!(
                scene.attempts.next().await.occurrence,
                Occurrence::Repeat(nth(1))
            );
            assert_eq!(applied_now(scene.applied.next().await).balance, 10);
            scene
                .until(&timer, |fields| {
                    fields.occurrence == Occurrence::Repeat(nth(2))
                })
                .await;
        },
    )
    .await;
    advance(&clock, Duration::from_millis(6_500));
    with_queue(
        &store,
        hosting(clock.clock(), deliver),
        async |mut scene| {
            let timer = scene.until_rows(1, 1).await.ids()[0];
            let next = scene
                .until(&timer, |fields| fields.due == at(START + 8_000))
                .await;
            let fields = next.row().fields();
            assert_eq!(fields.phase, JobPhase::Scheduled);
            let ran = scene.attempts.ready();
            assert!(
                ran.iter()
                    .all(|seen| seen.run() == (1, PriorAttempt::Resolved))
            );
            let ran: Vec<_> = ran.iter().map(|seen| seen.occurrence).collect();
            let balance = scene.balance(ACCOUNT).await.balance;
            (ran, fields.occurrence, balance)
        },
    )
    .await
}

const SECOND: NonZeroU64 = nth(1_000);

#[tokio::test]
async fn rem05_skipped_occurrences_run_once_across_a_restart() {
    let after = occurrences_after_six_missed(TimerPlan::Skipping {
        first: START + 1_000,
        period: SECOND,
    })
    .await;
    assert_eq!(
        after,
        (
            vec![Occurrence::Repeat(nth(2))],
            Occurrence::Repeat(nth(3)),
            20
        )
    );
}

#[tokio::test]
async fn rem05_replayed_occurrences_are_bounded_and_need_no_rescan() {
    // The clock stands still after the restart, so no full rescan can help.
    let limit: NonZeroU32 = count(3);
    let after = occurrences_after_six_missed(TimerPlan::Replaying {
        first: START + 1_000,
        period: SECOND,
        limit,
    })
    .await;
    assert_eq!(
        after,
        (
            [2, 3, 4]
                .map(|number| Occurrence::Repeat(nth(number)))
                .to_vec(),
            Occurrence::Repeat(nth(5)),
            40
        )
    );
}

#[tokio::test]
async fn repeating_job_outlives_its_attempt_budget() {
    let store = memory();
    let clock = manual_clock();
    let three_attempts = Hosting {
        retry: quick_retry(3),
        ..hosting(clock.clock(), succeed)
    };
    with_queue(&store, three_attempts, async |mut scene| {
        let plan = TimerPlan::Skipping {
            first: START + 100,
            period: nth(100),
        };
        let Ok(Enqueued::Created(id)) = scene
            .queue
            .enqueue(transfer(1).scheduled(plan.schedule()))
            .await
        else {
            panic!("the job is new");
        };
        for number in 1..=10 {
            advance(&clock, Duration::from_millis(100));
            let seen = scene.attempts.next().await;
            assert_eq!(seen.occurrence, Occurrence::Repeat(nth(number)));
            assert_eq!(seen.run(), (1, PriorAttempt::Resolved));
            scene
                .until(&id, |fields| {
                    fields.phase == JobPhase::Scheduled
                        && fields.occurrence == Occurrence::Repeat(nth(number + 1))
                })
                .await;
        }
    })
    .await;
}

// =============================================================================
// REM-06: An Entity Refuses Its Own Superseded Job
// =============================================================================

#[tokio::test]
async fn rejected_last_event_on_an_idle_log_still_fires() {
    let store = memory();
    let clock = manual_clock();
    with_queue(
        &store,
        hosting(clock.clock(), deliver),
        async |mut scene| {
            timer_set(&scene, own_timer(6, SOON)).await;
            // The queue's source refuses this event, and nothing follows it.
            let noted = scene.ledger.get(ACCOUNT).handle(Note).await;
            assert!(matches!(noted, Ok(Decision::Changed(_))));
            advance(&clock, Duration::from_millis(10));
            assert_eq!(
                applied_now(scene.applied.next().await),
                LedgerState {
                    balance: 6,
                    applied: 3
                }
            );
        },
    )
    .await;
}

#[tokio::test]
async fn self_job_waits_for_a_lagging_intake() {
    let store = memory();
    let clock = manual_clock();
    with_queue(
        &store,
        hosting(clock.clock(), deliver),
        async |mut scene| {
            timer_set(&scene, own_timer(6, SOON)).await;
            scene.script.hold_intake();
            let noted = scene.ledger.get(ACCOUNT).handle(Note).await;
            assert!(matches!(noted, Ok(Decision::Changed(_))));
            advance(&clock, Duration::from_millis(10));
            assert_eq!(scene.attempts.next().await.attempt, 1);
            sleep(Duration::from_millis(30)).await;
            assert_eq!(scene.applied.ready().len(), 0, "the delivery still waits");
            scene.script.release_intake();
            assert_eq!(applied_now(scene.applied.next().await).balance, 6);
            assert_eq!(scene.attempts.drain().await.len(), 0);
        },
    )
    .await;
}

#[tokio::test]
async fn held_readable_head_refuses_within_its_deadline() {
    let store = memory();
    let clock = manual_clock();
    with_queue(
        &store,
        hosting(clock.clock(), deliver),
        async |mut scene| {
            let timer = timer_set(&scene, own_timer(6, SOON)).await;
            scene.script.hold_head();
            advance(&clock, Duration::from_millis(10));
            assert_eq!(scene.attempts.next().await.id, timer);
            let delivered = Instant::now();
            assert_eq!(
                refusal(scene.applied.next().await),
                JobRefusal::IntakeBehind
            );
            assert!(delivered.elapsed() < Duration::from_secs(2));
            // The entity still answers, and the refusal spent no attempt.
            let credited = scene.ledger.get(ACCOUNT).handle(Credit(1)).await;
            assert!(matches!(credited, Ok(Decision::Changed(_))));
            let waiting = scene.until_phase(&timer, &JobPhase::Scheduled).await;
            let fields = waiting.row().fields();
            assert_eq!((fields.attempt, fields.deferrals), (0, 1));
            assert_eq!(fields.attention, at(START + 1_010));

            scene.script.release_head();
            advance(&clock, Duration::from_secs(1));
            assert_eq!(applied_now(scene.applied.next().await).balance, 7);
        },
    )
    .await;
}

#[tokio::test]
async fn intake_down_ends_in_a_kept_discard() {
    let store = memory();
    let clock = manual_clock();
    let impatient = Hosting {
        timings: timings().with_max_deferrals(count(1)),
        retry: quick_retry(2),
        ..hosting(clock.clock(), deliver)
    };
    with_queue(&store, impatient, async |mut scene| {
        let timer = timer_set(&scene, own_timer(6, SOON)).await;
        scene.script.hold_intake();
        let noted = scene.ledger.get(ACCOUNT).handle(Note).await;
        assert!(matches!(noted, Ok(Decision::Changed(_))));
        let mut runs = Vec::new();
        for _ in 0..4 {
            advance(&clock, Duration::from_secs(1));
            let seen = scene.attempts.next().await;
            runs.push(seen.attempt);
            assert_eq!(
                refusal(scene.applied.next().await),
                JobRefusal::IntakeBehind
            );
            scene
                .until(&timer, |fields| {
                    !matches!(fields.phase, JobPhase::Running { .. })
                })
                .await;
        }
        assert_eq!(runs, [1, 1, 2, 2]);
        let discarded = scene.status(&timer).await;
        assert_eq!(
            discarded.row().fields().phase,
            JobPhase::Discarded(DiscardReason::AttemptsExhausted)
        );
        assert!(
            discarded
                .payload()
                .is_some_and(|payload| !payload.is_empty())
        );
        assert_eq!(scene.balance(ACCOUNT).await.balance, 0);
    })
    .await;
}

#[tokio::test]
async fn cancel_before_delivery_is_exact() {
    let store = memory();
    let clock = manual_clock();
    let permits = Arc::new(Semaphore::new(0));
    let held = Arc::clone(&permits);
    let gated = hosting(clock.clock(), move |_: &SeenAttempt| {
        Step::AdmittedThen(Arc::clone(&held), Box::new(Step::Deliver))
    });
    with_queue(&store, gated, async |mut scene| {
        let timer = timer_set(&scene, own_timer(6, SOON)).await;
        advance(&clock, Duration::from_millis(10));
        assert_eq!(scene.attempts.next().await.id, timer);
        let cleared = scene.ledger.get(ACCOUNT).handle(ClearTimer).await;
        assert!(matches!(cleared, Ok(Decision::Changed(_))));
        permits.add_permits(1);
        assert_eq!(refusal(scene.applied.next().await), JobRefusal::Superseded);
        assert_eq!(
            scene.balance(ACCOUNT).await,
            LedgerState {
                balance: 0,
                applied: 2
            }
        );
        scene.until_rows(0, 0).await;
        assert_eq!(scene.attempts.drain().await.len(), 0);
    })
    .await;
}

#[tokio::test]
async fn rem06_a_replaced_timer_refuses_the_run_it_replaced() {
    let store = memory();
    let clock = manual_clock();
    let permits = Arc::new(Semaphore::new(0));
    let held = Arc::clone(&permits);
    let gated = hosting(clock.clock(), move |_: &SeenAttempt| {
        Step::AdmittedThen(Arc::clone(&held), Box::new(Step::Deliver))
    });
    with_queue(&store, gated, async |mut scene| {
        let first = timer_set(&scene, own_timer(6, SOON)).await;
        advance(&clock, Duration::from_millis(10));
        assert_eq!(scene.attempts.next().await.id, first);
        let later = TimerPlan::Once { due: START + 2_000 };
        let replaced = scene.ledger.get(ACCOUNT).handle(own_timer(9, later)).await;
        assert!(matches!(replaced, Ok(Decision::Changed(_))));
        permits.add_permits(2);
        assert_eq!(refusal(scene.applied.next().await), JobRefusal::Superseded);

        advance(&clock, Duration::from_secs(2));
        let second = scene.attempts.next().await;
        assert_ne!(second.id, first);
        assert_eq!(
            applied_now(scene.applied.next().await),
            LedgerState {
                balance: 9,
                applied: 3
            }
        );
    })
    .await;
}

#[tokio::test]
async fn delivery_from_another_store_skips_the_queue_check() {
    let store = memory();
    let clock = manual_clock();
    with_queue(&store, hosting(clock.clock(), hang), async |mut scene| {
        timer_set(&scene, own_timer(6, SOON)).await;
        advance(&clock, Duration::from_millis(10));
        let seen = scene.attempts.next().await;
        assert_eq!(seen.reach, JobReach::SameStore);
        // Neither the head nor the intake could answer for this store's queue.
        scene.script.hold_head();
        scene.script.hold_intake();
        let reads = scene.script.table_reads();
        let applied = scene
            .ledger
            .get(ACCOUNT)
            .handle_job(&seen.received(&seen.payload), Credit(6))
            .await;
        assert_eq!(applied_now(applied).balance, 6);
        assert_eq!(scene.script.table_reads(), reads);
    })
    .await;
}

#[tokio::test]
async fn due_job_rehydrates_passivated_entity() {
    let store = memory();
    let clock = manual_clock();
    with_queue(
        &store,
        hosting(clock.clock(), deliver),
        async |mut scene| {
            timer_set(&scene, own_timer(6, SOON)).await;
            let retired = scene.ledger.get(ACCOUNT).retire().await;
            assert!(matches!(retired, Ok(RetirementMode::Graceful)));
            advance(&clock, Duration::from_millis(10));
            assert_eq!(
                applied_now(scene.applied.next().await),
                LedgerState {
                    balance: 6,
                    applied: 2
                }
            );
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rem06_a_cancel_and_a_delivery_that_race_agree() {
    const ACCOUNTS: u64 = 32;
    let store = memory();
    let clock = manual_clock();
    let gate = Arc::new(Semaphore::new(0));
    let held = Arc::clone(&gate);
    let gated = hosting(clock.clock(), move |_: &SeenAttempt| {
        Step::AdmittedThen(Arc::clone(&held), Box::new(Step::Deliver))
    });
    let everyone_runs = Hosting {
        max_running: many(32),
        ..gated
    };
    with_queue(&store, everyone_runs, async |mut scene| {
        const NAMES: [&str; 4] = ["ada", "bob", "cyd", "dan"];
        let mut credited = 0;
        for round in 0..ACCOUNTS / 4 {
            for name in NAMES {
                let set = scene
                    .ledger
                    .get(name)
                    .handle(SetTimer {
                        to: name,
                        amount: 1,
                        plan: TimerPlan::Once { due: START },
                    })
                    .await;
                assert!(matches!(set, Ok(Decision::Changed(_))));
            }
            assert_eq!(scene.attempts.take(4).await.len(), 4);
            let start = Arc::new(Barrier::new(5));
            let cancels: Vec<_> = NAMES
                .map(|name| {
                    let (start, account) = (Arc::clone(&start), scene.ledger.get(name));
                    tokio::spawn(async move {
                        start.wait().await;
                        account.handle(ClearTimer).await
                    })
                })
                .into();
            start.wait().await;
            gate.add_permits(4);
            for cancel in cancels {
                let cleared = cancel.await.expect("the canceller ends");
                assert!(matches!(cleared, Ok(Decision::Changed(_))));
            }
            // A refusal for a lagging intake would leave its job waiting for the clock.
            for answer in scene.applied.take(4).await {
                match answer {
                    Ok(Handled::Decided(Decision::Changed(_))) => credited += 1,
                    other => assert!(matches!(
                        refusal(other),
                        JobRefusal::Superseded | JobRefusal::IntakeBehind
                    )),
                }
            }
            let rows = settled_rows(&scene).await;
            assert_eq!(rows, 0, "round {round} left a live timer");
        }
        let mut balance = 0;
        for name in NAMES {
            balance += scene.balance(name).await.balance;
        }
        assert_eq!(balance, credited, "each applied timer credited once");
    })
    .await;
}

/// Wait until no job owns a unique key any more.
async fn settled_rows<Backend: DurableStoreBackend>(scene: &Scene<Backend>) -> usize {
    let deadline = Instant::now() + PATIENCE;
    loop {
        let owners = scene.rows().await.owners.len();
        if owners == 0 || Instant::now() >= deadline {
            return owners;
        }
        sleep(Duration::from_millis(1)).await;
    }
}

#[tokio::test]
async fn a_failed_occurrence_is_retried_before_the_next_one() {
    let store = memory();
    let clock = manual_clock();
    let fail_once = hosting(clock.clock(), |seen: &SeenAttempt| match seen.attempt {
        1 => Step::Report(JobOutcome::Retry),
        _ => Step::Report(JobOutcome::Done),
    });
    with_queue(&store, fail_once, async |mut scene| {
        let plan = TimerPlan::Skipping {
            first: START,
            period: SECOND,
        };
        let Ok(Enqueued::Created(id)) = scene
            .queue
            .enqueue(transfer(1).scheduled(plan.schedule()))
            .await
        else {
            panic!("the job is new");
        };
        for number in 1..=2 {
            let first = scene.attempts.next().await;
            assert_eq!(first.occurrence, Occurrence::Repeat(nth(number)));
            assert_eq!(first.run(), (1, PriorAttempt::Resolved));
            scene.until_phase(&id, &JobPhase::Scheduled).await;
            advance(&clock, PAST_RETRY);
            let second = scene.attempts.next().await;
            assert_eq!(second.occurrence, Occurrence::Repeat(nth(number)));
            assert_eq!(second.run(), (2, PriorAttempt::Resolved));
            scene
                .until(&id, |fields| {
                    fields.occurrence == Occurrence::Repeat(nth(number + 1))
                })
                .await;
            let rest = Duration::from_millis(SECOND.get())
                .checked_sub(PAST_RETRY)
                .expect("a retry falls due within the period");
            advance(&clock, rest);
        }
    })
    .await;
}
