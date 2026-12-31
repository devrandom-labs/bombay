//! Whitebox tests of a batching pool registration.

use core::num::NonZeroUsize;
use core::time::Duration;

use behavior_actors::routing::{Batch, BatchLimits, BatcherRejection};
use tokio::join;
use tokio::time::timeout;

use super::BatchedCall;
use crate::application::App;
use crate::application::actor::{ActorRef, LocalCallError, MethodCalls as _};

/// Longer than any passing test runs.
const HUNG: Duration = Duration::from_secs(10);
const FAILS: u64 = 13;
const FORGOTTEN: u64 = 17;

/// Answers each request with the size of the batch that carried it.
#[derive(Clone)]
struct Writer;

impl Writer {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "the batch attribute calls its key with a borrowed request"
    )]
    const fn table(row: &u64) -> u64 {
        *row / 100
    }
}

#[bombay::actor]
impl Writer {
    #[bombay(batch = Self::table)]
    fn write(&mut self, batch: Batch<u64, BatchedCall<u64, usize>>) {
        let size = batch.items.len();
        for call in batch.items {
            match *call.request() {
                FAILS => panic!("row {FAILS} fails its batch"),
                FORGOTTEN => drop(call),
                _ => call.reply(size),
            }
        }
    }

    const fn version(&self) -> u64 {
        3
    }
}

fn positive(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("a positive bound")
}

#[tokio::test(flavor = "current_thread")]
async fn a_burst_becomes_one_batch_per_partition() {
    let limits = BatchLimits {
        max_items: positive(3),
        linger: Some(HUNG),
        ..BatchLimits::standard()
    };
    let mut app = App::begin().open().await.expect("the application starts");
    let writer: ActorRef<Writer> = app
        .actor(Writer.workers(1).batch_workers(limits))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    // Neither batch lingers: each is sent once it holds three rows.
    let burst = async {
        join!(
            writer.write(1),
            writer.write(101),
            writer.write(2),
            writer.write(102),
            writer.write(3),
            writer.write(103),
        )
    };
    let (first, second, third, fourth, fifth, sixth) =
        timeout(HUNG / 2, burst).await.expect("full batches start");
    for size in [first, second, third, fourth, fifth, sixth] {
        assert_eq!(size.expect("the batch answers each caller"), 3);
    }
    assert_eq!(writer.version().await.expect("other methods run"), 3);
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "current_thread")]
async fn a_failed_batch_releases_its_partition() {
    let mut app = App::begin().open().await.expect("the application starts");
    let writer: ActorRef<Writer> = app
        .actor(Writer.workers(1).batch_workers(BatchLimits::standard()))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    assert!(matches!(
        writer.write(FAILS).await,
        Err(LocalCallError::Unanswered)
    ));
    let next = timeout(HUNG, writer.write(1))
        .await
        .expect("the next batch of the partition starts");
    assert_eq!(next.expect("the replacement worker answers"), 1);
    assert!(matches!(
        writer.write(FORGOTTEN).await,
        Err(LocalCallError::Unanswered)
    ));
    drop(app.shutdown().await);
}

#[tokio::test(flavor = "current_thread")]
async fn a_batch_the_pool_refuses_releases_its_partition() {
    let mut app = App::begin().open().await.expect("the application starts");
    let writer: ActorRef<Writer> = app
        .actor(
            Writer
                .workers(1)
                .max_queue_dwell(Duration::from_nanos(1))
                .batch_workers(BatchLimits::standard()),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    for _attempt in 0..3 {
        let outcome = timeout(HUNG, writer.write(1))
            .await
            .expect("each batch of the partition is released");
        // A free worker may still take a batch at once.
        assert!(
            matches!(&outcome, Ok(1)) || matches!(&outcome, Err(LocalCallError::Returned(_))),
            "the pool answers for its batch, got {outcome:?}"
        );
    }
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "current_thread")]
async fn a_call_held_at_shutdown_is_answered_unread() {
    let limits = BatchLimits {
        linger: Some(HUNG),
        max_partitions: positive(1),
        ..BatchLimits::standard()
    };
    let mut app = App::begin().open().await.expect("the application starts");
    let writer: ActorRef<Writer> = app
        .actor(Writer.workers(1).batch_workers(limits))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let (held, (refused, stopped)) = join!(writer.write(1), async {
        let refused = writer.write(101).await;
        (refused, app.shutdown().await)
    });
    assert!(matches!(held, Err(LocalCallError::Unread)));
    assert!(matches!(
        refused,
        Err(LocalCallError::BatchRefused(
            BatcherRejection::TooManyPartitions
        ))
    ));
    stopped.expect("the application retires");
}
