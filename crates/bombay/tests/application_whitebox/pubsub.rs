//! Whitebox tests of in-process publish and subscribe.

use core::hash::Hasher;
use core::num::{NonZeroU32, NonZeroU64};
use core::time::Duration;

use behavior_actors::discovery::SlowSubscriber;
use tokio::task::yield_now;
use tokio::time::timeout;

use super::*;

const DEADLINE: Duration = Duration::from_secs(10);

fn slots(buffer: usize) -> NonZeroUsize {
    NonZeroUsize::new(buffer).expect("a buffer has a slot")
}

fn limits(slow_subscriber: SlowSubscriber) -> PubSubLimits {
    PubSubLimits {
        slow_subscriber,
        ..PubSubLimits::standard()
    }
}

fn one_topic() -> PubSubLimits {
    PubSubLimits {
        topics: NonZeroUsize::MIN,
        ..PubSubLimits::standard()
    }
}

async fn running(
    limits: PubSubLimits,
) -> RunningApp<(HostedPubSub<&'static str, u32>, ()), (), ()> {
    App::new()
        .pubsub(PubSubHosting::new(limits))
        .start()
        .await
        .expect("the application starts")
}

async fn publish_each(hub: &PubSubRef<&'static str, u32>, values: core::ops::Range<u32>) {
    for value in values {
        let published = timeout(DEADLINE, hub.publish("jobs", value))
            .await
            .expect("a publisher never waits for a subscriber");
        assert!(published.is_ok(), "{published:?}");
    }
}

fn numbered(ordinal: u64, value: u32) -> Publication<&'static str, u32> {
    Publication {
        topic: "jobs",
        ordinal: NonZeroU64::new(ordinal).expect("ordinals start at one"),
        value,
    }
}

#[tokio::test(flavor = "current_thread")]
async fn slow_subscriber_does_not_delay_a_fast_one() {
    let app = running(limits(SlowSubscriber::Skip)).await;
    let hub: PubSubRef<&str, u32> = app.pubsub();
    let _slow = hub.subscribe("jobs", slots(2)).await.expect("subscribed");
    let mut fast = hub
        .subscribe("jobs", slots(1_024))
        .await
        .expect("subscribed");
    publish_each(&hub, 0..1_000).await;
    for value in 0..1_000 {
        assert_eq!(
            fast.recv().await,
            Some(numbered(u64::from(value) + 1, value))
        );
    }
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "current_thread")]
async fn evicted_subscription_ends() {
    let patience = NonZeroU32::new(8).expect("eight refusals");
    let app = running(limits(SlowSubscriber::EvictAfter(patience))).await;
    let hub: PubSubRef<&str, u32> = app.pubsub();
    let mut slow = hub.subscribe("jobs", slots(2)).await.expect("subscribed");
    publish_each(&hub, 0..10).await;
    timeout(DEADLINE, async {
        assert_eq!(slow.recv().await, Some(numbered(1, 0)));
        assert_eq!(slow.recv().await, Some(numbered(2, 1)));
        assert_eq!(slow.recv().await, None);
        assert_eq!(slow.recv().await, None);
    })
    .await
    .expect("an evicted subscription ends, and stays ended");
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "current_thread")]
async fn subscription_ends_when_the_hub_stops() {
    let app = running(PubSubLimits::standard()).await;
    let hub: PubSubRef<&str, u32> = app.pubsub();
    let mut jobs = hub.subscribe("jobs", slots(2)).await.expect("subscribed");
    let (received, retired) = tokio::join!(timeout(DEADLINE, jobs.recv()), app.shutdown());
    assert_eq!(received.expect("the wait ends with the hub"), None);
    retired.expect("the application retires");
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Topic {
    Sound,
    Poisoned,
}

impl Hash for Topic {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Sound => state.write_u8(0),
            Self::Poisoned => panic!("the hub cannot hash this topic"),
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn subscription_ends_when_the_hub_panics() {
    let app = App::new()
        .pubsub(PubSubHosting::<Topic, u32>::default())
        .start()
        .await
        .expect("the application starts");
    let hub: PubSubRef<Topic, u32> = app.pubsub();
    let mut sound = hub
        .subscribe(Topic::Sound, slots(2))
        .await
        .expect("subscribed");
    let (received, published) = tokio::join!(
        timeout(DEADLINE, sound.recv()),
        timeout(DEADLINE, hub.publish(Topic::Poisoned, 1)),
    );
    assert_eq!(received.expect("the wait ends with the hub"), None);
    assert!(matches!(
        published.expect("the publisher learns that the hub is gone"),
        Err(PubSubError::Stopped)
    ));
    app.shutdown()
        .await
        .expect_err("the hub's crash is reported");
}

#[tokio::test(flavor = "current_thread")]
async fn commands_unread_by_a_stopping_hub_end_as_stopped() {
    let app = running(PubSubLimits::standard()).await;
    let hub: PubSubRef<&str, u32> = app.pubsub();
    // One thread: both commands are queued before the hub runs again, and
    // it serves its shutdown request first.
    let (subscribed, published, retired) = tokio::join!(
        biased;
        timeout(DEADLINE, hub.subscribe("jobs", slots(2))),
        timeout(DEADLINE, hub.publish("jobs", 1)),
        app.shutdown(),
    );
    assert!(matches!(
        subscribed.expect("the subscriber learns that the hub is gone"),
        Err(PubSubError::Stopped)
    ));
    assert!(matches!(
        published.expect("the publisher learns that the hub is gone"),
        Err(PubSubError::Stopped)
    ));
    retired.expect("the application retires");
}

#[tokio::test(flavor = "current_thread")]
async fn dropped_subscription_is_removed() {
    let app = running(one_topic()).await;
    let hub: PubSubRef<&str, u32> = app.pubsub();
    let jobs = hub.subscribe("jobs", slots(2)).await.expect("subscribed");
    assert!(matches!(
        hub.subscribe("news", slots(2)).await,
        Err(PubSubError::Refused(PubSubLimit::Topics))
    ));
    drop(jobs);
    assert!(hub.subscribe("news", slots(2)).await.is_ok());
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "current_thread")]
async fn dropped_subscription_is_pruned_even_if_unsubscribe_is_lost() {
    let app = App::new()
        .mailbox_capacity(MailboxCapacity::new(2).expect("two slots"))
        .pubsub(PubSubHosting::<&str, u32>::new(one_topic()))
        .start()
        .await
        .expect("the application starts");
    let hub: PubSubRef<&str, u32> = app.pubsub();
    let jobs = hub.subscribe("jobs", slots(8)).await.expect("subscribed");
    // One thread: the two publications fill the hub's mailbox before the
    // drop, so its `Unsubscribe` finds no slot.
    let (first, second, ()) = tokio::join!(
        biased;
        hub.publish("jobs", 1),
        hub.publish("jobs", 2),
        async move { drop(jobs) },
    );
    assert!(first.is_ok() && second.is_ok());
    timeout(DEADLINE, async {
        while let Err(refused) = hub.subscribe("news", slots(2)).await {
            assert!(matches!(refused, PubSubError::Refused(PubSubLimit::Topics)));
            yield_now().await;
        }
    })
    .await
    .expect("the hub removes a terminated subscriber without a publication");
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "current_thread")]
async fn publish_allocates_no_address() {
    let app = running(PubSubLimits::standard()).await;
    let hub: PubSubRef<&str, u32> = app.pubsub();
    let before = hub.allocations.allocate().expect("an address is free");
    for value in 0..1_000 {
        assert_eq!(
            hub.publish("jobs", value).await.expect("the hub answers"),
            Published::NoSubscribers
        );
    }
    let after = hub.allocations.allocate().expect("an address is free");
    assert_eq!(after.0, before.0 + 1);
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "current_thread")]
async fn gap_is_visible_in_ordinals() {
    let app = running(limits(SlowSubscriber::Skip)).await;
    let hub: PubSubRef<&str, u32> = app.pubsub();
    let mut jobs = hub.subscribe("jobs", slots(2)).await.expect("subscribed");
    publish_each(&hub, 0..5).await;
    assert_eq!(jobs.recv().await, Some(numbered(1, 0)));
    assert_eq!(jobs.recv().await, Some(numbered(2, 1)));
    publish_each(&hub, 5..6).await;
    assert_eq!(jobs.recv().await, Some(numbered(6, 5)));
    app.shutdown().await.expect("the application retires");
}
