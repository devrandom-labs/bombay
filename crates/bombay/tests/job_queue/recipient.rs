//! What an entity does with a job delivered to it: apply it once, whatever the
//! queue, the network or a crash repeats.

use core::num::NonZeroU64;

use bombay::durable::{
    Accepted, Decision, DeduplicationStop, DurableStoreBackend, Enqueued, EntityError, Handled,
    Recorded, Resolution,
};
use bombay::ports::job::{
    JobOutcome, JobPhase, JobReach, Occurrence, PersistentClock, PriorAttempt,
};
use bombay_durable_drivers::fjall::FjallStore;
use bombay_durable_drivers::tempdir;
use mnesis::Version;
use mnesis_store::Store;

use super::scripted_store::{Defect, WriteFault};
use super::support::{
    Credit, Hosting, LedgerState, OrderTransfers, SeenAttempt, Step, applied_now, deliver, hang,
    hosting, manual_clock, memory, outlast_lease, recorded, transfer, with_queue,
};

fn first_record() -> Recorded {
    Recorded {
        accepted: Accepted::Changed(()),
        version: Some(Version::INITIAL),
    }
}

fn one_credit(amount: u64) -> LedgerState {
    LedgerState {
        balance: amount,
        applied: 1,
    }
}

#[tokio::test]
async fn out05_an_events_job_is_applied_to_its_payee_once() {
    let store = memory();
    // Every transfer is delivered, reported as failed, and delivered again.
    let twice = hosting(PersistentClock::system(), |seen: &SeenAttempt| {
        match seen.attempt {
            1 => Step::DeliverThen(Box::new(Step::Fail)),
            _ => Step::Deliver,
        }
    });
    with_queue(&store, twice, async |mut scene| {
        let ordered = scene
            .ledger
            .get("payer")
            .handle(OrderTransfers {
                to: "payee",
                first: 40,
                second: 2,
            })
            .await;
        assert!(matches!(ordered, Ok(Decision::Changed(_))));
        let seen = scene.attempts.take(4).await;
        assert!(seen.iter().all(|seen| seen.reach == JobReach::SameStore));
        for seen in seen.iter().filter(|seen| seen.attempt == 1) {
            scene.until_phase(&seen.id, &JobPhase::Done).await;
        }
        let answers = scene.applied.take(4).await;
        let applied = answers
            .iter()
            .filter(|answer| matches!(answer, Ok(Handled::Decided(_))))
            .count();
        assert_eq!(applied, 2);
        assert_eq!(
            scene.balance("payee").await,
            LedgerState {
                balance: 42,
                applied: 2
            }
        );
    })
    .await;
}

#[tokio::test]
async fn out05_a_repeated_delivery_is_recorded_and_an_altered_one_is_refused() {
    let store = memory();
    with_queue(
        &store,
        hosting(manual_clock().clock(), hang),
        async |mut scene| {
            let created = scene.queue.enqueue(transfer(30)).await;
            assert!(matches!(created, Ok(Enqueued::Created(_))));
            let seen = scene.attempts.next().await;
            let payee = scene.ledger.get("payee");
            let delivery = seen.received(&seen.payload);

            let unknown = payee.recover_job(&delivery).await;
            assert_eq!(unknown.expect("the record can be read"), None);
            let first = payee.handle_job(&delivery, Credit(30)).await;
            assert_eq!(applied_now(first), one_credit(30));
            let again = payee.handle_job(&delivery, Credit(30)).await;
            assert_eq!(recorded(again), first_record());
            let recovered = payee.recover_job(&delivery).await;
            assert_eq!(
                recovered.expect("the record can be read"),
                Some(first_record())
            );

            let altered = payee
                .handle_job(&seen.received(b"altered"), Credit(30))
                .await;
            let Err(EntityError::Store(stop)) = altered else {
                panic!("another payload under the same identity is refused: {altered:?}");
            };
            assert!(matches!(
                *stop,
                Resolution::Retention(DeduplicationStop::ConflictingPayload)
            ));
            assert_eq!(scene.balance("payee").await, one_credit(30));
        },
    )
    .await;
}

#[tokio::test]
async fn out05_every_occurrence_of_a_job_is_applied_once() {
    let store = memory();
    with_queue(
        &store,
        hosting(manual_clock().clock(), hang),
        async |mut scene| {
            let created = scene.queue.enqueue(transfer(5)).await;
            assert!(matches!(created, Ok(Enqueued::Created(_))));
            let seen = scene.attempts.next().await;
            let payee = scene.ledger.get("payee");
            for number in [1, 2, 1, u64::MAX, u64::MAX] {
                let tick = SeenAttempt {
                    occurrence: Occurrence::Repeat(
                        NonZeroU64::new(number).expect("occurrences count from one"),
                    ),
                    ..seen.clone()
                };
                let answer = payee
                    .handle_job(&tick.received(&tick.payload), Credit(5))
                    .await;
                answer.expect("every occurrence is answered");
            }
            assert_eq!(
                scene.balance("payee").await,
                LedgerState {
                    balance: 15,
                    applied: 3
                }
            );
        },
    )
    .await;
}

#[tokio::test]
async fn out05_an_uncertain_delivery_is_named_and_recovered() {
    let store = memory();
    with_queue(
        &store,
        hosting(manual_clock().clock(), hang),
        async |mut scene| {
            let created = scene.queue.enqueue(transfer(8)).await;
            assert!(matches!(created, Ok(Enqueued::Created(_))));
            let seen = scene.attempts.next().await;
            let payee = scene.ledger.get("payee");
            let delivery = seen.received(&seen.payload);

            scene.script.fault_commands([WriteFault::Refuse]);
            let refused = payee.handle_job(&delivery, Credit(8)).await;
            assert!(matches!(refused, Err(EntityError::NotApplied(_))));

            scene.script.fault_commands([WriteFault::LoseAnswer]);
            let uncertain = payee.handle_job(&delivery, Credit(8)).await;
            let Err(EntityError::UncertainJob { id, occurrence, .. }) = uncertain else {
                panic!("a lost answer leaves the delivery uncertain: {uncertain:?}");
            };
            assert_eq!((id, occurrence), (seen.id, Occurrence::Single));
            let recovered = payee.recover_job(&delivery).await;
            assert_eq!(
                recovered.expect("the record can be read"),
                Some(first_record())
            );
            let again = payee.handle_job(&delivery, Credit(8)).await;
            assert_eq!(recorded(again), first_record());
            assert_eq!(scene.balance("payee").await, one_credit(8));
        },
    )
    .await;
}

/// Apply a claimed job, stop before its settlement, and let a later owner of
/// the same store run it again.
async fn crash_after_the_effect<Backend: DurableStoreBackend>(store: &Store<Backend>) {
    let clock = manual_clock();
    let apply_then_hang = hosting(clock.clock(), |_: &SeenAttempt| {
        Step::DeliverThen(Box::new(Step::Hang))
    });
    let id = with_queue(store, apply_then_hang, async |mut scene| {
        let Ok(Enqueued::Created(id)) = scene.queue.enqueue(transfer(12)).await else {
            panic!("the job is new");
        };
        assert_eq!(applied_now(scene.applied.next().await), one_credit(12));
        assert_eq!(
            scene.attempts.next().await.run(),
            (1, PriorAttempt::Resolved)
        );
        id
    })
    .await;
    outlast_lease(&clock);
    with_queue(store, hosting(clock.clock(), deliver), async |mut scene| {
        let again = scene.attempts.next().await;
        assert_eq!((again.id, again.run()), (id, (2, PriorAttempt::Unresolved)));
        assert_eq!(recorded(scene.applied.next().await), first_record());
        scene.until_phase(&id, &JobPhase::Done).await;
        assert_eq!(scene.balance("payee").await, one_credit(12));
    })
    .await;
}

#[tokio::test]
async fn out05_a_crash_after_the_effect_is_recorded_for_the_next_owner() {
    crash_after_the_effect(&memory()).await;
}

#[tokio::test]
async fn out07_a_reopened_fjall_store_keeps_the_claim_and_the_record() {
    let directory = tempdir().expect("a temporary directory");
    let open = || {
        FjallStore::builder(directory.path())
            .open()
            .expect("the store opens")
    };
    let clock = manual_clock();
    let store = open();
    let id = with_queue(
        &Store::new(store.clone()),
        hosting(clock.clock(), |_: &SeenAttempt| {
            Step::DeliverThen(Box::new(Step::Hang))
        }),
        async |mut scene| {
            let Ok(Enqueued::Created(id)) = scene.queue.enqueue(transfer(12)).await else {
                panic!("the job is new");
            };
            assert_eq!(applied_now(scene.applied.next().await), one_credit(12));
            id
        },
    )
    .await;
    store.close().await.expect("the store closes");

    outlast_lease(&clock);
    let store = open();
    with_queue(
        &Store::new(store.clone()),
        hosting(clock.clock(), deliver),
        async |mut scene| {
            let again = scene.attempts.next().await;
            assert_eq!((again.id, again.run()), (id, (2, PriorAttempt::Unresolved)));
            assert_eq!(recorded(scene.applied.next().await), first_record());
            scene.until_phase(&id, &JobPhase::Done).await;
            assert_eq!(scene.balance("payee").await, one_credit(12));
        },
    )
    .await;
    store.close().await.expect("the store closes");
}

/// Deliver one job twice and return what the payee holds.
async fn balance_after_two_deliveries(defect: Defect) -> u64 {
    let store = memory();
    let twice = Hosting {
        defect,
        ..hosting(PersistentClock::system(), |seen: &SeenAttempt| {
            match seen.attempt {
                1 => Step::DeliverThen(Box::new(Step::Report(JobOutcome::Retry))),
                _ => Step::Deliver,
            }
        })
    };
    with_queue(&store, twice, async |mut scene| {
        let Ok(Enqueued::Created(id)) = scene.queue.enqueue(transfer(21)).await else {
            panic!("the job is new");
        };
        assert_eq!(scene.applied.take(2).await.len(), 2);
        scene.until_phase(&id, &JobPhase::Done).await;
        scene.balance("payee").await.balance
    })
    .await
}

#[tokio::test]
async fn out05_two_deliveries_credit_once() {
    assert_eq!(balance_after_two_deliveries(Defect::None).await, 21);
}

#[tokio::test]
async fn defect_inversion_skipping_delivery_dedup_credits_twice() {
    let balance = balance_after_two_deliveries(Defect::SkipJobDeliveryDedup).await;
    assert_eq!(balance, 42);
}
