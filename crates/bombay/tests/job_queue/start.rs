//! Where a queue's intake begins, and that it never begins there twice.

use bombay::durable::{Decision, DurableStoreBackend, Entities, IntakeStart};
use bombay::{App, JobQueueRefusal, StartupError};
use mnesis_store::Store;

use super::support::{
    Hosting, Ledger, OrderTransfers, event_position, hosting, manual_clock, memory, succeed,
    with_host, with_queue,
};

const EARLIER_ORDERS: u64 = 100;

async fn order(ledger: &Entities<Ledger>, orders: u64) {
    for amount in 1..=orders {
        let ordered = ledger
            .get("payer")
            .handle(OrderTransfers {
                to: "payee",
                first: amount,
                second: amount,
            })
            .await;
        assert!(matches!(ordered, Ok(Decision::Changed(_))));
    }
}

/// Commit orders into `store` from an application that hosts no queue.
async fn order_without_queue<Backend: DurableStoreBackend>(store: &Store<Backend>, orders: u64) {
    let mut app = App::begin()
        .store(store.clone())
        .open()
        .await
        .expect("the ledger starts alone");
    let ledgers = app.entity(Ledger).await.expect("the ledger starts alone");
    let app = app.ready().await.expect("the ledger starts alone");
    order(&ledgers.clone(), orders).await;
    app.shutdown().await.expect("the ledger stops cleanly");
}

#[tokio::test]
async fn first_start_on_a_non_empty_log_requires_a_choice() {
    let store = memory();
    order_without_queue(&store, 1).await;
    let undecided = hosting(manual_clock().clock(), succeed);
    let refused = with_host(&store, undecided, async |_scene| ()).await;
    let Err(StartupError::JobQueue { refusal, .. }) = refused else {
        panic!("a queue may not guess what to do about earlier events");
    };
    assert!(matches!(refusal, JobQueueRefusal::IntakeStartRequired));

    // Nothing was stored by the refusal, so the choice is still open.
    let from_beginning = Hosting {
        start: Some(IntakeStart::Beginning),
        ..hosting(manual_clock().clock(), succeed)
    };
    with_queue(&store, from_beginning, async |mut scene| {
        let mut ran: Vec<_> = scene
            .attempts
            .take(2)
            .await
            .iter()
            .map(|seen| event_position(&seen.origin))
            .collect();
        ran.sort_unstable();
        assert_eq!(ran, [(1, 0), (1, 1)]);
    })
    .await;
}

#[tokio::test]
async fn head_start_creates_no_job_for_an_earlier_event() {
    let store = memory();
    order_without_queue(&store, EARLIER_ORDERS).await;
    let from_head = Hosting {
        start: Some(IntakeStart::Head),
        ..hosting(manual_clock().clock(), succeed)
    };
    with_queue(&store, from_head, async |mut scene| {
        assert_eq!(scene.attempts.drain().await.len(), 0);
        assert_eq!(scene.rows().await.counts(), (0, 0));
        order(&scene.ledger, 1).await;
        let mut ran: Vec<_> = scene
            .attempts
            .take(2)
            .await
            .iter()
            .map(|seen| event_position(&seen.origin))
            .collect();
        ran.sort_unstable();
        assert_eq!(ran, [(EARLIER_ORDERS + 1, 0), (EARLIER_ORDERS + 1, 1)]);
        assert_eq!(scene.rows().await.counts(), (2, 0));
    })
    .await;
}

#[tokio::test]
async fn head_start_survives_a_crash_before_the_first_event() {
    let store = memory();
    order_without_queue(&store, EARLIER_ORDERS).await;
    let from_head = Hosting {
        start: Some(IntakeStart::Head),
        ..hosting(manual_clock().clock(), succeed)
    };
    with_queue(&store, from_head, async |_scene| ()).await;
    order_without_queue(&store, 1).await;

    // The stored checkpoint decides now, whatever the hosting says.
    let from_beginning = Hosting {
        start: Some(IntakeStart::Beginning),
        ..hosting(manual_clock().clock(), succeed)
    };
    with_queue(&store, from_beginning, async |mut scene| {
        let mut ran: Vec<_> = scene
            .attempts
            .take(2)
            .await
            .iter()
            .map(|seen| event_position(&seen.origin))
            .collect();
        ran.sort_unstable();
        assert_eq!(ran, [(EARLIER_ORDERS + 1, 0), (EARLIER_ORDERS + 1, 1)]);
        assert_eq!(scene.attempts.drain().await.len(), 0);
    })
    .await;
}

#[tokio::test]
async fn boot_does_not_rescan_the_log() {
    let store = memory();
    with_queue(
        &store,
        hosting(manual_clock().clock(), succeed),
        async |mut scene| {
            order(&scene.ledger, EARLIER_ORDERS).await;
            assert_eq!(scene.attempts.take(200).await.len(), 200);
            assert_eq!(scene.script.log_events_read(), 100);
        },
    )
    .await;
    with_queue(
        &store,
        hosting(manual_clock().clock(), succeed),
        async |mut scene| {
            order(&scene.ledger, 1).await;
            let again = scene.attempts.take(2).await;
            assert!(
                again
                    .iter()
                    .all(|seen| event_position(&seen.origin).0 == EARLIER_ORDERS + 1)
            );
            assert_eq!(scene.attempts.drain().await.len(), 0);
            assert_eq!(
                scene.script.log_events_read(),
                1,
                "the intake reads only what follows its checkpoint"
            );
        },
    )
    .await;
}
