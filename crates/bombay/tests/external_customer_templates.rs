mod application_support;
#[path = "application_support/templates.rs"]
mod templates;

use application_support::{retired_clean, within};
use behavior_actors::{
    Barrier, BarrierGeneration, BarrierMembership, BarrierMessage, BarrierReleased, Cache,
    CacheConfiguration, CacheMessage, CacheResult, Latch, LatchMessage, LatchReleased,
};
use bombay::behavior::MessageProtocol;
use bombay::prelude::*;
use templates::admit;

type CacheReplies = MessageProtocol<MailAddr, CacheResult<u8, u16>>;

async fn started() -> RunningApp {
    let app = App::begin()
        .open()
        .await
        .expect("an application without registrations starts");
    app.ready()
        .await
        .expect("an application without registrations starts")
}

/// Retire the application and require its single launched template to retire clean.
async fn retired_template<P: Protocol<Addr = MailAddr>>(app: RunningApp, root: &ActorEndpoint<P>) {
    let report = retired_clean(app).await;
    let [template] = report.actors() else {
        panic!("the launched template is the application's only actor");
    };
    assert_eq!(template.address(), root.address());
}

#[tokio::test(flavor = "current_thread")]
async fn cache_preserves_an_exact_external_customer() {
    let configuration = CacheConfiguration::new(2).expect("the cache capacity is positive");
    let cache = Cache::<MailAddr, u8, u16, EstablishedRecipient<CacheReplies>>::new(configuration);
    let mut app = started().await;
    let root = app
        .launch(cache.stop_on_shutdown())
        .await
        .expect("the exact-customer cache starts");
    let target = root.established_recipient();
    let mut caller = app
        .external::<CacheReplies>()
        .expect("the cache customer is established");

    admit(
        &caller,
        &target,
        CacheMessage::Put {
            key: 7,
            value: 42,
            reply_to: caller.recipient(),
        },
    )
    .await;
    let stored = within(caller.receive()).await.map(|reply| reply.message);
    assert!(matches!(
        stored,
        Some(CacheResult::Stored {
            key: 7,
            replaced: None,
            evicted: None,
        })
    ));

    admit(
        &caller,
        &target,
        CacheMessage::Get {
            key: 7,
            reply_to: caller.recipient(),
        },
    )
    .await;
    let hit = within(caller.receive()).await.map(|reply| reply.message);
    assert_eq!(hit, Some(CacheResult::Hit { key: 7, value: 42 }));
    retired_template(app, &root).await;
}

type BarrierReplies = MessageProtocol<MailAddr, BarrierReleased>;

#[tokio::test(flavor = "current_thread")]
async fn barrier_releases_two_exact_external_participants() {
    let membership =
        BarrierMembership::new(vec![1, 2]).expect("the barrier membership is distinct");
    let barrier = Barrier::<MailAddr, u8, EstablishedRecipient<BarrierReplies>>::new(membership);
    let mut app = started().await;
    let root = app
        .launch(barrier.stop_on_shutdown())
        .await
        .expect("the exact-customer barrier starts");
    let target = root.established_recipient();
    let mut first = app
        .external::<BarrierReplies>()
        .expect("the first barrier participant is established");
    let mut second = app
        .external::<BarrierReplies>()
        .expect("the second barrier participant is established");

    admit(
        &first,
        &target,
        BarrierMessage {
            generation: BarrierGeneration(0),
            participant: 1,
            reply_to: first.recipient(),
        },
    )
    .await;
    admit(
        &second,
        &target,
        BarrierMessage {
            generation: BarrierGeneration(0),
            participant: 2,
            reply_to: second.recipient(),
        },
    )
    .await;

    let first_release = within(first.receive()).await.map(|reply| reply.message);
    assert_eq!(
        first_release,
        Some(BarrierReleased {
            generation: BarrierGeneration(0),
        })
    );
    let second_release = within(second.receive()).await.map(|reply| reply.message);
    assert_eq!(
        second_release,
        Some(BarrierReleased {
            generation: BarrierGeneration(0),
        })
    );
    retired_template(app, &root).await;
}

type LatchReplies = MessageProtocol<MailAddr, LatchReleased>;

#[tokio::test(flavor = "current_thread")]
async fn latch_releases_exact_external_participants() {
    let mut app = started().await;
    let root = app
        .launch(Latch::<MailAddr, EstablishedRecipient<LatchReplies>>::new(2).stop_on_shutdown())
        .await
        .expect("the exact-route latch starts");
    let target = root.established_recipient();
    let mut first = app
        .external::<LatchReplies>()
        .expect("the first latch participant is established");
    let mut second = app
        .external::<LatchReplies>()
        .expect("the second latch participant is established");

    admit(&first, &target, LatchMessage::arrive(first.recipient())).await;
    admit(&second, &target, LatchMessage::arrive(second.recipient())).await;

    let first_release = within(first.receive()).await.map(|reply| reply.message);
    assert_eq!(first_release, Some(LatchReleased));
    let second_release = within(second.receive()).await.map(|reply| reply.message);
    assert_eq!(second_release, Some(LatchReleased));
    retired_template(app, &root).await;
}
