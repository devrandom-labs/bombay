//! Live mTLS Zenoh integration suite for distributed pub/sub topics (`TOPIC-01..05`).
#![cfg(feature = "remote")]

mod network_support;

use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::num::{NonZeroU64, NonZeroUsize};
use core::time::Duration;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bombay::actors::external::{AsyncRequest, Outcome};
use bombay::behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EstablishedDelivery,
    EstablishedRecipient, EventLayer, InitializationTurn, InterpreterRequests, MessageProtocol,
    NoBirths, SendLayer, User,
};
use bombay::ports::identity::{
    ActorName, AuthorityTime, AuthorizationDenial, AuthorizationRefusal, DeploymentId,
    DiscoveryEpoch, InvalidEvidence, NodeAid, PrincipalAid, ProofEvidence, ProofSubject,
    ProtectionInput, RuntimeSessionId, ScopedActorId, TenantId, VerificationContext,
    VerificationFailure, VerificationInput,
};
use bombay::ports::topic::{
    PublishTopicEffect, SubscribeTopicEffect, SubscriberOverflowNotice, SubscriberOverflowPolicy,
    TopicCheckpoint, TopicCheckpointAdvance, TopicCheckpointError, TopicCheckpointExpectation,
    TopicCheckpointKey, TopicCheckpointPort, TopicCheckpointScope, TopicContract,
    TopicEffectDelivery, TopicEffectEvent, TopicName, TopicOperation, TopicPublicationBinding,
    TopicPublishReceipt, TopicPublishRefusal, TopicPublishUncertainty, TopicPublisherConfig,
    TopicPublisherId, TopicSequenceProvenance, TopicSubscribeRefusal, TopicSubscribeUncertainty,
    TopicSubscriberConfig, TopicSubscriptionEnd, TopicSubscriptionId, TopicSubscriptionReceipt,
    TopicUnsubscribeReceipt, TopicUnsubscribeUncertainty, UnsubscribeTopicEffect,
};
use bombay::prelude::*;
use bombay::remote::{
    InMemoryTopicCheckpoints, MeshTopics, NetworkLayout, TopicCheckpointCommitError,
    TopicMatchError, TopicPublishError, TopicPublisher, TopicRecv, TopicSubscribeError,
    TopicSubscriber, TopicSubscriberMatch, topic_wire,
};
use bombay::testing::{SimulatedMeshIdentity, SimulatedTopicAuthority};
use bombay::{MailboxCapacity, RunningApp, TrySendError};
use network_support::network::endpoints;
use network_support::network::{EndpointRole, configuration, network, reserve_localhost_addresses};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};

const PUBLISHER_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SUBSCRIBER_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const THIRD_AID: &str = "EHJvdXRlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: u64 = 0x5eed;
const BOUND: Duration = Duration::from_secs(15);
const SHORT_WAIT: Duration = Duration::from_millis(350);

#[derive(Clone, Debug, Default)]
struct TopicOwner {
    tag: u64,
}

#[bombay::actor]
impl TopicOwner {
    const fn ping(&self) -> u64 {
        self.tag
    }
}

#[derive(Clone, Debug, Default)]
struct RetiringOwner {
    tag: u64,
}

#[bombay::actor]
impl RetiringOwner {
    fn retire_by_fault(&self) -> u64 {
        panic!(
            "intentional actor retirement for live topic teardown witness (tag={})",
            self.tag
        );
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct OrderEvent {
    id: u64,
    label: String,
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("topic-test")).expect("valid deployment")
}

fn topic(name: &str) -> TopicName {
    TopicName::try_from(name).expect("valid topic")
}

fn actor_name(name: &str) -> ActorName {
    ActorName::try_from(Box::<str>::from(name)).expect("valid actor name")
}

fn node(aid: &str) -> NodeAid {
    aid.parse().expect("valid AID")
}

async fn within<T>(future: impl Future<Output = T>) -> T {
    timeout(BOUND, future)
        .await
        .expect("live mTLS topic test timed out")
}

async fn publish_order<Id: MeshIdentity>(
    publisher: &TopicPublisher<OrderEvent, Id>,
    id: u64,
    label: &str,
) -> TopicPublishReceipt {
    within(publisher.publish(&OrderEvent {
        id,
        label: label.to_owned(),
    }))
    .await
    .expect("order publish succeeds")
}

async fn expect_matched<Payload, Id: MeshIdentity>(publisher: &TopicPublisher<Payload, Id>) {
    let matched = within(publisher.wait_for_subscribers(Duration::from_secs(5)))
        .await
        .expect("wait_for_subscribers");
    assert_eq!(matched, TopicSubscriberMatch::Matched);
}

async fn wait_for_unmatched<Payload, Id: MeshIdentity>(publisher: &TopicPublisher<Payload, Id>) {
    let outcome = within(async {
        loop {
            match publisher
                .wait_for_subscribers(Duration::from_millis(40))
                .await
            {
                Ok(TopicSubscriberMatch::TimedOut) => return,
                Ok(TopicSubscriberMatch::Matched) => sleep(Duration::from_millis(20)).await,
                Err(error) => panic!("unexpected wait_for_subscribers error: {error:?}"),
            }
        }
    })
    .await;
    let () = outcome;
}

/// A running node and what its topic handles are opened with.
struct TopicNode {
    app: RunningApp,
    owner: ActorRef<TopicOwner>,
    topics: MeshTopics<SimulatedMeshIdentity>,
}

async fn start_topic_node(
    identity: SimulatedMeshIdentity,
    mailbox_capacity: MailboxCapacity,
) -> TopicNode {
    let mut app = within(
        App::begin()
            .mailbox_capacity(mailbox_capacity)
            .test_identity(identity)
            .open(),
    )
    .await
    .expect("the topic node opens");
    let owner = within(app.actor(TopicOwner::default()))
        .await
        .expect("the topic owner starts");
    let topics = app.topics();
    let app = within(app.ready()).await.expect("the topic node is ready");
    TopicNode { app, owner, topics }
}

struct MeshPair {
    address: String,
    publisher: TopicNode,
    subscriber: TopicNode,
}

impl MeshPair {
    async fn shutdown(self) {
        within(self.publisher.app.shutdown())
            .await
            .expect("publisher shutdown");
        within(self.subscriber.app.shutdown())
            .await
            .expect("subscriber shutdown");
    }
}

async fn start_mesh_pair(
    pub_authority: Option<SimulatedTopicAuthority>,
    sub_authority: Option<SimulatedTopicAuthority>,
    pub_epoch: DiscoveryEpoch,
) -> MeshPair {
    let [listen_addr] = reserve_localhost_addresses::<1>();
    let tls_addr = format!("tls/{listen_addr}");
    let mut sub_id = SimulatedMeshIdentity::new(
        node(SUBSCRIBER_AID),
        deployment(),
        configuration(&tls_addr, &EndpointRole::Receiver),
        SECRET,
    );
    if let Some(auth) = sub_authority {
        sub_id = sub_id.with_topic_authority(auth);
    }
    let subscriber_node = start_topic_node(sub_id, MailboxCapacity::default()).await;

    let mut pub_id = SimulatedMeshIdentity::new(
        node(PUBLISHER_AID),
        deployment(),
        configuration(&tls_addr, &EndpointRole::Caller),
        SECRET,
    )
    .with_discovery_epoch(pub_epoch);
    if let Some(auth) = pub_authority {
        pub_id = pub_id.with_topic_authority(auth);
    }
    let publisher_node = start_topic_node(pub_id, MailboxCapacity::default()).await;

    MeshPair {
        address: tls_addr,
        publisher: publisher_node,
        subscriber: subscriber_node,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ephemeral_and_replayable_contract_separation_and_live_delivery() {
    let pair = start_mesh_pair(None, None, DiscoveryEpoch::Volatile).await;
    let events_topic = topic("orders/created");

    let publisher = within(pair.publisher.topics.publisher::<TopicOwner, OrderEvent>(
        &pair.publisher.owner,
        events_topic.clone(),
        TopicPublisherConfig::ephemeral().with_actor_name(actor_name("order-pub")),
    ))
    .await
    .expect("ephemeral publisher opens");

    // No subscriber yet -> wait_for_subscribers times out cleanly without deadlocking.
    let initial_wait = within(publisher.wait_for_subscribers(Duration::from_millis(80)))
        .await
        .expect("wait completes");
    assert_eq!(initial_wait, TopicSubscriberMatch::TimedOut);

    let mut subscriber = within(pair.subscriber.topics.subscriber::<TopicOwner, OrderEvent>(
        &pair.subscriber.owner,
        events_topic.clone(),
        TopicSubscriberConfig::standard().with_actor_name(actor_name("order-sub")),
    ))
    .await
    .expect("ephemeral subscriber opens");
    expect_matched(&publisher).await;

    // Cross-contract (ReplayableHistory) and wrong schema_version publications MUST NOT deliver.
    let wrong_contract_pub = within(pair.publisher.topics.publisher::<TopicOwner, OrderEvent>(
        &pair.publisher.owner,
        events_topic.clone(),
        TopicPublisherConfig::replayable().with_actor_name(actor_name("wrong-contract")),
    ))
    .await
    .expect("replayable publisher opens");
    drop(publish_order(&wrong_contract_pub, 999, "wrong-contract").await);

    let wrong_schema_pub = within(
        pair.publisher.topics.publisher::<TopicOwner, OrderEvent>(
            &pair.publisher.owner,
            events_topic,
            TopicPublisherConfig::ephemeral()
                .with_schema_version(NonZeroU64::new(2).expect("non-zero"))
                .with_actor_name(actor_name("wrong-schema")),
        ),
    )
    .await
    .expect("v2 publisher opens");
    drop(publish_order(&wrong_schema_pub, 888, "wrong-schema").await);

    let r0 = publish_order(&publisher, 1, "first").await;
    let r1 = publish_order(&publisher, 2, "second").await;
    assert_eq!((r0.sequence, r1.sequence), (0, 1));

    let d0 = match within(subscriber.recv()).await {
        TopicRecv::Delivered(delivery) => delivery,
        other => panic!("expected first verified delivery, got {other:?}"),
    };
    assert_eq!(d0.payload().id, 1);
    assert_eq!(d0.binding().publisher.node, node(PUBLISHER_AID));
    assert_eq!(d0.binding().contract, TopicContract::Ephemeral);
    assert_eq!(
        *d0.provenance(),
        TopicSequenceProvenance::Initial { sequence: 0 }
    );

    let d1 = match within(subscriber.recv()).await {
        TopicRecv::Delivered(delivery) => delivery,
        other => panic!("expected second verified delivery, got {other:?}"),
    };
    assert_eq!(d1.payload().id, 2);
    assert_eq!(*d1.provenance(), TopicSequenceProvenance::InOrder);

    within(wrong_contract_pub.close()).await.expect("close");
    within(wrong_schema_pub.close()).await.expect("close");
    within(publisher.close()).await.expect("close");
    within(subscriber.close()).await.expect("close");
    pair.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn permission_gating_pre_open_refusal_and_remote_denial() {
    let pub_auth = SimulatedTopicAuthority::new();
    let sub_auth = SimulatedTopicAuthority::new();
    let gated_topic = topic("payments/pre-open");

    pub_auth.revoke_local(
        gated_topic.clone(),
        TopicOperation::Publish,
        AuthorizationRefusal::Hosting,
    );
    sub_auth.revoke_local(
        gated_topic.clone(),
        TopicOperation::Subscribe,
        AuthorizationRefusal::Hosting,
    );
    let pair = start_mesh_pair(
        Some(pub_auth.clone()),
        Some(sub_auth.clone()),
        DiscoveryEpoch::Volatile,
    )
    .await;

    let publish_err = within(pair.publisher.topics.publisher::<TopicOwner, OrderEvent>(
        &pair.publisher.owner,
        gated_topic.clone(),
        TopicPublisherConfig::ephemeral(),
    ))
    .await
    .expect_err("revoked publisher must be refused");
    assert!(matches!(
        publish_err,
        TopicPublishError::Revoked(AuthorizationRefusal::Hosting)
    ));

    let subscribe_err = within(pair.subscriber.topics.subscriber::<TopicOwner, OrderEvent>(
        &pair.subscriber.owner,
        gated_topic.clone(),
        TopicSubscriberConfig::standard(),
    ))
    .await
    .expect_err("revoked subscriber must be refused");
    assert!(matches!(
        subscribe_err,
        TopicSubscribeError::Revoked(AuthorizationRefusal::Hosting)
    ));

    pub_auth.grant_local(&gated_topic, TopicOperation::Publish);
    sub_auth.grant_local(&gated_topic, TopicOperation::Subscribe);
    let publisher = within(pair.publisher.topics.publisher::<TopicOwner, OrderEvent>(
        &pair.publisher.owner,
        gated_topic.clone(),
        TopicPublisherConfig::ephemeral().with_actor_name(actor_name("pay-pub")),
    ))
    .await
    .expect("granted publisher opens");
    let mut subscriber = within(pair.subscriber.topics.subscriber::<TopicOwner, OrderEvent>(
        &pair.subscriber.owner,
        gated_topic.clone(),
        TopicSubscriberConfig::standard().with_actor_name(actor_name("pay-sub")),
    ))
    .await
    .expect("granted subscriber opens");
    expect_matched(&publisher).await;

    // Remote-publisher denial drops denied node's messages without ending subscription.
    sub_auth.deny_remote_publisher(
        gated_topic.clone(),
        node(PUBLISHER_AID),
        AuthorizationDenial::Forbidden,
    );
    drop(publish_order(&publisher, 10, "denied").await);
    let denied_wait = timeout(SHORT_WAIT, subscriber.recv()).await;
    assert!(
        denied_wait.is_err(),
        "denied remote publisher must not be delivered"
    );
    sub_auth.allow_remote_publisher(&gated_topic, &node(PUBLISHER_AID));
    drop(publish_order(&publisher, 11, "re-allowed").await);
    let allowed = match within(subscriber.recv()).await {
        TopicRecv::Delivered(d) => d,
        other => panic!("expected delivery after allow, got {other:?}"),
    };
    assert_eq!(allowed.payload().id, 11);

    within(publisher.close()).await.expect("close");
    within(subscriber.close()).await.expect("close");
    pair.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_revocation_tears_down_slow_consumer_and_idle_publisher() {
    let pub_auth = SimulatedTopicAuthority::new();
    let sub_auth = SimulatedTopicAuthority::new();
    let gated_topic = topic("payments/settled");
    let pair = start_mesh_pair(
        Some(pub_auth.clone()),
        Some(sub_auth.clone()),
        DiscoveryEpoch::Volatile,
    )
    .await;

    let publisher = within(
        pair.publisher.topics.publisher::<TopicOwner, OrderEvent>(
            &pair.publisher.owner,
            gated_topic.clone(),
            TopicPublisherConfig::ephemeral()
                .with_actor_name(actor_name("pay-pub"))
                .with_authority_recheck_interval(Some(Duration::from_millis(25)))
                .expect("non-zero interval"),
        ),
    )
    .await
    .expect("publisher opens");
    let mut subscriber = within(
        pair.subscriber.topics.subscriber::<TopicOwner, OrderEvent>(
            &pair.subscriber.owner,
            gated_topic.clone(),
            TopicSubscriberConfig::standard()
                .with_capacity(NonZeroUsize::new(2).expect("non-zero"))
                .with_overflow_policy(SubscriberOverflowPolicy::DropNewest)
                .with_actor_name(actor_name("pay-sub"))
                .with_authority_recheck_interval(Some(Duration::from_millis(25)))
                .expect("non-zero interval"),
        ),
    )
    .await
    .expect("subscriber opens");
    expect_matched(&publisher).await;
    within(publisher.recheck_authority())
        .await
        .expect("publisher authority initially valid");
    within(subscriber.recheck_authority())
        .await
        .expect("subscriber authority initially valid");

    // Slow-consumer backpressure revocation: saturate and overflow the 2-slot
    // buffer without calling recv(), revoke Subscribe, wait for background Zenoh
    // undeclaration (TimedOut on peer publisher), then re-grant Subscribe and
    // assert recv() STILL reports Revoked (proves watchdog ran in background).
    for id in 10..14_u64 {
        drop(publish_order(&publisher, id, "buffered-before-revoke").await);
    }
    sub_auth.revoke_local(
        gated_topic.clone(),
        TopicOperation::Subscribe,
        AuthorizationRefusal::Hosting,
    );
    wait_for_unmatched(&publisher).await;
    sub_auth.grant_local(&gated_topic, TopicOperation::Subscribe);
    let sub_end = within(subscriber.recv()).await;
    assert!(matches!(
        sub_end,
        TopicRecv::Ended(TopicSubscriptionEnd::Revoked(AuthorizationRefusal::Hosting))
    ));

    // Idle publisher revocation: background monitor tears down without publish().
    // wait_for_subscribers inspects only lifecycle state (never calls authorize_topic),
    // and re-granting Publish before calling publish() proves the monitor latched Revoked.
    pub_auth.revoke_local(
        gated_topic.clone(),
        TopicOperation::Publish,
        AuthorizationRefusal::Hosting,
    );
    let match_err = within(publisher.wait_for_subscribers(Duration::from_secs(2)))
        .await
        .expect_err("background monitor must wake wait_for_subscribers with Revoked");
    assert!(matches!(
        match_err,
        TopicMatchError::Revoked(AuthorizationRefusal::Hosting)
    ));
    pub_auth.grant_local(&gated_topic, TopicOperation::Publish);
    let post_revoke = within(publisher.publish(&OrderEvent {
        id: 15,
        label: String::from("after-idle-revoke-regrant"),
    }))
    .await
    .expect_err("latched revoked publisher must remain revoked even after re-grant");
    assert!(matches!(
        post_revoke,
        TopicPublishError::Revoked(AuthorizationRefusal::Hosting)
    ));

    within(publisher.close()).await.expect("idempotent close");
    within(subscriber.close()).await.expect("idempotent close");
    pair.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actor_retirement_automatically_tears_down_publisher_and_subscriber() {
    let [listen_addr] = reserve_localhost_addresses::<1>();
    let tls_addr = format!("tls/{listen_addr}");
    let sub_id = SimulatedMeshIdentity::new(
        node(SUBSCRIBER_AID),
        deployment(),
        configuration(&tls_addr, &EndpointRole::Receiver),
        SECRET,
    );
    let mut subscriber_app = within(App::begin().test_identity(sub_id).open())
        .await
        .expect("subscriber app starts");
    let subscriber_sibling = within(subscriber_app.actor(TopicOwner::default()))
        .await
        .expect("subscriber app starts");
    let retiring_subscriber = within(subscriber_app.actor(RetiringOwner::default()))
        .await
        .expect("subscriber app starts");
    let subscriber_topics = subscriber_app.topics();
    let subscriber_app = within(subscriber_app.ready())
        .await
        .expect("subscriber app starts");

    let pub_id = SimulatedMeshIdentity::new(
        node(PUBLISHER_AID),
        deployment(),
        configuration(&tls_addr, &EndpointRole::Caller),
        SECRET,
    );
    let mut publisher_app = within(App::begin().test_identity(pub_id).open())
        .await
        .expect("publisher app starts");
    let publisher_sibling = within(publisher_app.actor(TopicOwner::default()))
        .await
        .expect("publisher app starts");
    let retiring_publisher = within(publisher_app.actor(RetiringOwner::default()))
        .await
        .expect("publisher app starts");
    let publisher_topics = publisher_app.topics();
    let publisher_app = within(publisher_app.ready())
        .await
        .expect("publisher app starts");

    let t = topic("lifecycle/retire");
    let publisher = within(publisher_topics.publisher::<RetiringOwner, OrderEvent>(
        &retiring_publisher,
        t.clone(),
        TopicPublisherConfig::ephemeral().with_actor_name(actor_name("retire-pub")),
    ))
    .await
    .expect("publisher opens");
    let mut subscriber = within(subscriber_topics.subscriber::<RetiringOwner, OrderEvent>(
        &retiring_subscriber,
        t,
        TopicSubscriberConfig::standard().with_actor_name(actor_name("retire-sub")),
    ))
    .await
    .expect("subscriber opens");
    expect_matched(&publisher).await;

    // Retire RetiringOwner on the LIVE subscriber_app while Mesh and TopicOwner stay open.
    let sub_retire_call = within(retiring_subscriber.retire_by_fault()).await;
    assert!(sub_retire_call.is_err());
    let sub_ping = within(subscriber_sibling.ping())
        .await
        .expect("sibling actor stays live");
    assert_eq!(sub_ping, 0);
    let sub_end = within(subscriber.recv()).await;
    assert!(matches!(
        sub_end,
        TopicRecv::Ended(TopicSubscriptionEnd::OwnerRetired)
    ));
    wait_for_unmatched(&publisher).await;

    // Retire RetiringOwner on the LIVE publisher_app while Mesh and TopicOwner stay open.
    let pub_retire_call = within(retiring_publisher.retire_by_fault()).await;
    assert!(pub_retire_call.is_err());
    let pub_ping = within(publisher_sibling.ping())
        .await
        .expect("sibling actor stays live");
    assert_eq!(pub_ping, 0);
    // The ask's Err does not happen-before the publisher observing the owner's
    // Termination, so await that observation before the refused publish.
    let pub_end = within(publisher.wait_for_subscribers(Duration::from_secs(10)))
        .await
        .expect_err("publisher must observe owner retirement");
    assert!(matches!(pub_end, TopicMatchError::OwnerRetired));
    let pub_err = within(publisher.publish(&OrderEvent {
        id: 1,
        label: String::from("after-actor-retirement"),
    }))
    .await
    .expect_err("retired publisher must reject");
    assert!(matches!(pub_err, TopicPublishError::OwnerRetired));

    within(publisher.close()).await.expect("idempotent close");
    within(subscriber.close()).await.expect("idempotent close");
    let pub_shutdown = within(publisher_app.shutdown()).await;
    assert!(
        pub_shutdown.is_err(),
        "intentional actor fault must be reported in shutdown report"
    );
    let sub_shutdown = within(subscriber_app.shutdown()).await;
    assert!(
        sub_shutdown.is_err(),
        "intentional actor fault must be reported in shutdown report"
    );
}

fn unwrap_delivery<E: std::error::Error + Send + Sync + 'static>(
    recv_result: TopicRecv<OrderEvent, E>,
) -> bombay::remote::TopicDelivery<OrderEvent> {
    match recv_result {
        TopicRecv::Delivered(d) => d,
        other => panic!("expected verified TopicRecv::Delivered, got {other:?}"),
    }
}

async fn assert_overflow_outcome<Id: MeshIdentity>(
    policy: SubscriberOverflowPolicy,
    subscriber: &mut TopicSubscriber<OrderEvent, Id>,
) {
    let expected_ids = match policy {
        SubscriberOverflowPolicy::DropNewest => (0_u64, 1_u64),
        SubscriberOverflowPolicy::DropOldest => (3_u64, 4_u64),
        SubscriberOverflowPolicy::FailSubscription => {
            let ended = within(subscriber.recv()).await;
            assert!(matches!(
                ended,
                TopicRecv::Ended(TopicSubscriptionEnd::Overflowed { dropped }) if dropped >= 1
            ));
            return;
        }
    };
    let first = unwrap_delivery(within(subscriber.recv()).await);
    assert_eq!(first.payload().id, expected_ids.0);
    assert_eq!(
        first.overflow(),
        Some(SubscriberOverflowNotice {
            policy,
            dropped_count: 3,
        })
    );
    let second = unwrap_delivery(within(subscriber.recv()).await);
    assert_eq!(
        (second.payload().id, second.overflow()),
        (expected_ids.1, None)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overflow_policies_drop_newest_drop_oldest_and_fail_subscription() {
    let pair = start_mesh_pair(None, None, DiscoveryEpoch::Volatile).await;
    let cap = NonZeroUsize::new(2).expect("non-zero");

    for (name, policy) in [
        ("overflow/newest", SubscriberOverflowPolicy::DropNewest),
        ("overflow/oldest", SubscriberOverflowPolicy::DropOldest),
        ("overflow/fail", SubscriberOverflowPolicy::FailSubscription),
    ] {
        let t = topic(name);
        let publisher = within(pair.publisher.topics.publisher::<TopicOwner, OrderEvent>(
            &pair.publisher.owner,
            t.clone(),
            TopicPublisherConfig::ephemeral().with_actor_name(actor_name("burst-pub")),
        ))
        .await
        .expect("publisher");
        let mut subscriber = within(
            pair.subscriber.topics.subscriber::<TopicOwner, OrderEvent>(
                &pair.subscriber.owner,
                t.clone(),
                TopicSubscriberConfig::standard()
                    .with_capacity(cap)
                    .with_overflow_policy(policy)
                    .with_actor_name(actor_name("burst-sub")),
            ),
        )
        .await
        .expect("subscriber");
        // Declared after `subscriber`: Zenoh runs same-key callbacks on one session
        // in declaration order, so a frame seen here was already offered to `subscriber`.
        let mut sentinel = within(pair.subscriber.topics.subscriber::<TopicOwner, OrderEvent>(
            &pair.subscriber.owner,
            t,
            TopicSubscriberConfig::standard().with_actor_name(actor_name("burst-sentinel")),
        ))
        .await
        .expect("sentinel");
        expect_matched(&publisher).await;

        for id in 0..5_u64 {
            drop(publish_order(&publisher, id, "burst").await);
        }
        for expected_id in 0..5_u64 {
            let observed = unwrap_delivery(within(sentinel.recv()).await);
            assert_eq!(observed.payload().id, expected_id);
        }
        within(sentinel.close()).await.expect("close sentinel");
        if policy == SubscriberOverflowPolicy::FailSubscription {
            // `FailSubscription` screens frames asynchronously in `screen_samples`
            // (so unverified forged packets cannot kill an honest subscription) and
            // undeclares its Zenoh subscriber once the 3rd verified frame trips
            // `Overflowed`. Closing `sentinel` first leaves `subscriber` as the sole
            // local registration on the shared wire declaration, so `wait_for_unmatched`
            // resolves strictly after `Overflowed` is latched.
            wait_for_unmatched(&publisher).await;
        }
        assert_overflow_outcome(policy, &mut subscriber).await;
        within(publisher.close()).await.expect("close publisher");
        within(subscriber.close()).await.expect("close subscriber");
    }
    pair.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn security_forgery_expiry_and_cross_topic_isolation() {
    let pub_auth = SimulatedTopicAuthority::new();
    let sub_auth = SimulatedTopicAuthority::new();
    sub_auth.set_authority_time(AuthorityTime(100));
    let pair = start_mesh_pair(
        Some(pub_auth.clone()),
        Some(sub_auth),
        DiscoveryEpoch::Volatile,
    )
    .await;

    let rogue_id = SimulatedMeshIdentity::new(
        node(THIRD_AID),
        deployment(),
        network(NetworkLayout::Peer {
            connect: Some(endpoints(vec![
                pair.address
                    .strip_prefix("tls/")
                    .expect("tls prefix")
                    .to_owned(),
            ])),
            listen: None,
        }),
        SECRET ^ 0xFFFF,
    );
    let rogue_node = start_topic_node(rogue_id, MailboxCapacity::default()).await;

    let t = topic("audit/events");
    let mut subscriber = within(pair.subscriber.topics.subscriber::<TopicOwner, OrderEvent>(
        &pair.subscriber.owner,
        t.clone(),
        TopicSubscriberConfig::standard().with_actor_name(actor_name("audit-sub")),
    ))
    .await
    .expect("subscriber");
    let honest_pub = within(pair.publisher.topics.publisher::<TopicOwner, OrderEvent>(
        &pair.publisher.owner,
        t.clone(),
        TopicPublisherConfig::ephemeral().with_actor_name(actor_name("audit-pub")),
    ))
    .await
    .expect("honest publisher");
    let other_topic_pub = within(pair.publisher.topics.publisher::<TopicOwner, OrderEvent>(
        &pair.publisher.owner,
        topic("audit/other"),
        TopicPublisherConfig::ephemeral().with_actor_name(actor_name("other-pub")),
    ))
    .await
    .expect("other topic publisher");
    let rogue_pub = within(rogue_node.topics.publisher::<TopicOwner, OrderEvent>(
        &rogue_node.owner,
        t.clone(),
        TopicPublisherConfig::ephemeral().with_actor_name(actor_name("rogue-pub")),
    ))
    .await
    .expect("rogue publisher");
    expect_matched(&honest_pub).await;
    expect_matched(&rogue_pub).await;

    // 1. Rogue wrong-secret, 2. expired honest, 3. other-topic publications MUST NOT deliver.
    drop(publish_order(&rogue_pub, 666, "forged").await);
    pub_auth.set_publication_expires_at(t.clone(), AuthorityTime(100));
    drop(publish_order(&honest_pub, 777, "expired").await);
    drop(publish_order(&other_topic_pub, 888, "other-topic").await);

    // 4. Fresh non-expired honest publication (`expires_at == 200 > 100`) arrives cleanly.
    pub_auth.set_publication_expires_at(t, AuthorityTime(200));
    drop(publish_order(&honest_pub, 42, "authentic").await);

    let delivery = match within(subscriber.recv()).await {
        TopicRecv::Delivered(d) => d,
        other => panic!("expected authentic delivery, got {other:?}"),
    };
    assert_eq!(delivery.payload().id, 42);
    assert_eq!(delivery.binding().sequence, 1);

    let bad_tenant = TenantId::try_from(Box::<str>::from("a/b")).expect("tenant allows slash");
    let alias_err = topic_wire::topic_key(&deployment(), &bad_tenant, &topic("c"))
        .expect_err("slash in tenant must be rejected");
    assert!(matches!(
        alias_err,
        topic_wire::TopicKeyError::SegmentSeparator { field: "tenant" }
    ));

    within(rogue_pub.close()).await.expect("close rogue");
    within(other_topic_pub.close()).await.expect("close other");
    within(honest_pub.close()).await.expect("close honest");
    within(subscriber.close()).await.expect("close sub");
    within(rogue_node.app.shutdown())
        .await
        .expect("rogue shutdown");
    pair.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delegated_publisher_binding_requires_explicit_authorization() {
    let [listen_addr] = reserve_localhost_addresses::<1>();
    let tls_addr = format!("tls/{listen_addr}");
    let delegated_auth = SimulatedTopicAuthority::new();
    let verifier_id = SimulatedMeshIdentity::new(
        node(SUBSCRIBER_AID),
        deployment(),
        configuration(&tls_addr, &EndpointRole::Caller),
        SECRET,
    )
    .with_topic_authority(delegated_auth.clone());
    let signer_id = SimulatedMeshIdentity::new(
        node(PUBLISHER_AID),
        deployment(),
        configuration(&tls_addr, &EndpointRole::Caller),
        SECRET,
    );
    let delegated_principal = PrincipalAid::from(node(THIRD_AID));
    let delegated_binding = TopicPublicationBinding {
        deployment: deployment(),
        tenant: TenantId::default(),
        topic: topic("audit/delegated"),
        contract: TopicContract::Ephemeral,
        schema_version: NonZeroU64::MIN,
        publisher: TopicPublisherId {
            node: node(PUBLISHER_AID),
            principal: delegated_principal.clone(),
            runtime: RuntimeSessionId::try_from(Box::<str>::from("rt-1")).expect("rt"),
            actor: ScopedActorId {
                controller: delegated_principal.clone(),
                name: actor_name("delegated-pub"),
            },
        },
        epoch: DiscoveryEpoch::Volatile,
        sequence: 0,
        grant_issuer: delegated_principal.clone(),
        authority_revision: 1,
        expires_at: AuthorityTime(u64::MAX),
    };
    let protected = topic_wire::encode_topic_publication(
        &delegated_binding,
        &OrderEvent {
            id: 1,
            label: String::from("del"),
        },
    )
    .expect("encode");
    let proof = within(signer_id.protect(ProtectionInput {
        protected: &protected,
        subject: ProofSubject::TopicPublication(&delegated_binding),
    }))
    .await
    .expect("protect");
    let context = VerificationContext::InboundTopicPublication {
        deployment: &delegated_binding.deployment,
        tenant: &delegated_binding.tenant,
        topic: &delegated_binding.topic,
    };

    let spoofed_err = within(verifier_id.verify(VerificationInput {
        protected: &protected,
        proof: &proof,
        context,
    }))
    .await
    .expect_err("unapproved principal/controller spoofing must be rejected");
    assert!(matches!(
        spoofed_err,
        VerificationFailure::Invalid(InvalidEvidence::Binding)
    ));

    delegated_auth.allow_delegated_publisher(
        node(PUBLISHER_AID),
        delegated_principal.clone(),
        delegated_principal,
    );
    let verified = within(verifier_id.verify(VerificationInput {
        protected: &protected,
        proof: &proof,
        context,
    }))
    .await
    .expect("explicitly delegated publisher verifies");
    assert!(matches!(
        verified.proof,
        ProofEvidence::TopicPublication(ref claimed) if claimed == &delegated_binding
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_reopen_monotonic_sequence_and_epoch_fencing_rejects_stale_epoch() {
    let pub_auth = SimulatedTopicAuthority::new();
    let epoch_2 = DiscoveryEpoch::Fenced(NonZeroU64::new(2).expect("non-zero"));
    let epoch_3 = DiscoveryEpoch::Fenced(NonZeroU64::new(3).expect("non-zero"));
    let epoch_1 = DiscoveryEpoch::Fenced(NonZeroU64::MIN);
    pub_auth.set_discovery_epoch(epoch_2);

    let pair = start_mesh_pair(Some(pub_auth.clone()), None, epoch_2).await;
    let t = topic("fencing/epochs");

    let mut subscriber = within(pair.subscriber.topics.subscriber::<TopicOwner, OrderEvent>(
        &pair.subscriber.owner,
        t.clone(),
        TopicSubscriberConfig::standard().with_actor_name(actor_name("fence-sub")),
    ))
    .await
    .expect("subscriber");

    let pub_a = within(pair.publisher.topics.publisher::<TopicOwner, OrderEvent>(
        &pair.publisher.owner,
        t.clone(),
        TopicPublisherConfig::ephemeral().with_actor_name(actor_name("fence-pub")),
    ))
    .await
    .expect("pub_a");
    expect_matched(&pub_a).await;
    let first_receipt = publish_order(&pub_a, 0, "s0").await;
    assert_eq!(first_receipt.sequence, 0);
    within(pub_a.close()).await.expect("close pub_a");

    // Reopen publisher for the same (actor, topic): sequence MUST continue at 1.
    let pub_b = within(pair.publisher.topics.publisher::<TopicOwner, OrderEvent>(
        &pair.publisher.owner,
        t,
        TopicPublisherConfig::ephemeral().with_actor_name(actor_name("fence-pub")),
    ))
    .await
    .expect("pub_b");
    expect_matched(&pub_b).await;
    let second_receipt = publish_order(&pub_b, 1, "s1").await;
    assert_eq!(second_receipt.sequence, 1);

    let d0 = match within(subscriber.recv()).await {
        TopicRecv::Delivered(d) => d,
        other => panic!("expected d0, got {other:?}"),
    };
    let d1 = match within(subscriber.recv()).await {
        TopicRecv::Delivered(d) => d,
        other => panic!("expected d1, got {other:?}"),
    };
    assert_eq!((d0.binding().sequence, d1.binding().sequence), (0, 1));
    assert_eq!(*d1.provenance(), TopicSequenceProvenance::InOrder);

    pub_auth.set_discovery_epoch(epoch_3);
    drop(publish_order(&pub_b, 2, "epoch-3").await);
    let d2 = match within(subscriber.recv()).await {
        TopicRecv::Delivered(d) => d,
        other => panic!("expected EpochReset delivery, got {other:?}"),
    };
    assert_eq!(
        *d2.provenance(),
        TopicSequenceProvenance::EpochReset {
            previous: epoch_2,
            current: epoch_3,
            sequence: 2,
        }
    );

    pub_auth.set_discovery_epoch(epoch_1);
    drop(publish_order(&pub_b, 3, "stale-epoch").await);
    let stale_outcome = within(subscriber.recv()).await;
    assert!(matches!(
        stale_outcome,
        TopicRecv::RejectedProvenance {
            provenance: TopicSequenceProvenance::StaleEpoch { observed, current },
            ..
        } if observed == epoch_1 && current == epoch_3
    ));

    within(pub_b.close()).await.expect("close pub_b");
    within(subscriber.close()).await.expect("close sub");
    pair.shutdown().await;
}

async fn start_second_runtime_publisher(address: &str) -> TopicNode {
    let peer_addr = address.strip_prefix("tls/").expect("tls prefix").to_owned();
    let second_runtime_id = SimulatedMeshIdentity::new(
        node(PUBLISHER_AID),
        deployment(),
        network(NetworkLayout::Peer {
            connect: Some(endpoints(vec![peer_addr])),
            listen: None,
        }),
        SECRET,
    );
    start_topic_node(second_runtime_id, MailboxCapacity::default()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_stale_session_and_undecodable_payload_preserves_gap() {
    let pair = start_mesh_pair(None, None, DiscoveryEpoch::Volatile).await;
    let t = topic("fencing/volatile-and-gap");
    let second_pub_node = start_second_runtime_publisher(&pair.address).await;

    let mut subscriber = within(pair.subscriber.topics.subscriber::<TopicOwner, OrderEvent>(
        &pair.subscriber.owner,
        t.clone(),
        TopicSubscriberConfig::standard().with_actor_name(actor_name("gap-sub")),
    ))
    .await
    .expect("subscriber");
    let pub_runtime_1 = within(
        pair.publisher
            .topics
            .publisher::<TopicOwner, serde_json::Value>(
                &pair.publisher.owner,
                t.clone(),
                TopicPublisherConfig::ephemeral().with_actor_name(actor_name("gap-pub")),
            ),
    )
    .await
    .expect("pub_runtime_1");
    let pub_runtime_2 = within(second_pub_node.topics.publisher::<TopicOwner, OrderEvent>(
        &second_pub_node.owner,
        t,
        TopicPublisherConfig::ephemeral().with_actor_name(actor_name("gap-pub")),
    ))
    .await
    .expect("pub_runtime_2");
    expect_matched(&pub_runtime_1).await;
    expect_matched(&pub_runtime_2).await;

    // 1. Valid OrderEvent at seq 0, undecodable JSON at seq 1, valid OrderEvent at seq 2:
    //    seq 1 MUST NOT advance provenance, so seq 2 reports Gap { expected: 1, observed: 2, missed: 1 }.
    let r0 = within(pub_runtime_1.publish(&serde_json::json!({"id": 10, "label": "ok-0"})))
        .await
        .expect("seq 0");
    let r1 = within(pub_runtime_1.publish(&serde_json::json!({"wrong_schema": true})))
        .await
        .expect("seq 1");
    let r2 = within(pub_runtime_1.publish(&serde_json::json!({"id": 12, "label": "ok-2"})))
        .await
        .expect("seq 2");
    assert_eq!((r0.sequence, r1.sequence, r2.sequence), (0, 1, 2));

    let d0 = unwrap_delivery(within(subscriber.recv()).await);
    assert_eq!(d0.payload().id, 10);
    assert_eq!(
        *d0.provenance(),
        TopicSequenceProvenance::Initial { sequence: 0 }
    );
    let d2 = unwrap_delivery(within(subscriber.recv()).await);
    assert_eq!(d2.payload().id, 12);
    assert_eq!(
        *d2.provenance(),
        TopicSequenceProvenance::Gap {
            expected: 1,
            observed: 2,
            missed: 1,
        }
    );

    // 2. Second runtime sharing PUBLISHER_AID triggers SessionReset; subsequent frame from
    //    retired runtime 1 MUST be rejected as StaleSession (never Delivered).
    drop(publish_order(&pub_runtime_2, 20, "new-session").await);
    let reset_delivery = unwrap_delivery(within(subscriber.recv()).await);
    assert_eq!(reset_delivery.payload().id, 20);
    assert!(matches!(
        reset_delivery.provenance(),
        TopicSequenceProvenance::SessionReset { sequence: 0, .. }
    ));

    let stale_receipt =
        within(pub_runtime_1.publish(&serde_json::json!({"id": 21, "label": "old-session"})))
            .await
            .expect("old runtime emits seq 3");
    assert_eq!(stale_receipt.sequence, 3);
    let stale_outcome = within(subscriber.recv()).await;
    assert!(matches!(
        stale_outcome,
        TopicRecv::RejectedProvenance {
            provenance: TopicSequenceProvenance::StaleSession { .. },
            ..
        }
    ));

    within(pub_runtime_1.close()).await.expect("close r1");
    within(pub_runtime_2.close()).await.expect("close r2");
    within(subscriber.close()).await.expect("close sub");
    within(second_pub_node.app.shutdown())
        .await
        .expect("shutdown second pub");
    pair.shutdown().await;
}

#[derive(Debug)]
struct FaultStoreError(&'static str);

impl fmt::Display for FaultStoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0)
    }
}

impl std::error::Error for FaultStoreError {}

struct FaultInjectingCheckpoints {
    inner: InMemoryTopicCheckpoints,
    fail_next_load: AtomicBool,
    corrupt_next_load_key: AtomicBool,
    pause_next_load: AtomicBool,
    load_entered: Notify,
    release_load: Notify,
    uncertain_after_commit: AtomicBool,
}

impl FaultInjectingCheckpoints {
    fn new() -> Self {
        Self {
            inner: InMemoryTopicCheckpoints::standard(),
            fail_next_load: AtomicBool::new(false),
            corrupt_next_load_key: AtomicBool::new(false),
            pause_next_load: AtomicBool::new(false),
            load_entered: Notify::new(),
            release_load: Notify::new(),
            uncertain_after_commit: AtomicBool::new(false),
        }
    }
}

fn map_infallible_err(
    err: &TopicCheckpointError<Infallible>,
) -> TopicCheckpointError<FaultStoreError> {
    match err {
        TopicCheckpointError::Conflict { expected, stored } => TopicCheckpointError::Conflict {
            expected: *expected,
            stored: *stored,
        },
        TopicCheckpointError::Regression => TopicCheckpointError::Regression,
        TopicCheckpointError::RevisionExhausted => TopicCheckpointError::RevisionExhausted,
        TopicCheckpointError::CapacityExhausted => TopicCheckpointError::CapacityExhausted,
        TopicCheckpointError::Unavailable(never) | TopicCheckpointError::Uncertain(never) => {
            match *never {}
        }
        TopicCheckpointError::TimedOut { within } => {
            TopicCheckpointError::TimedOut { within: *within }
        }
    }
}

impl TopicCheckpointPort for FaultInjectingCheckpoints {
    type Error = FaultStoreError;

    async fn load_topic<'a>(
        &'a self,
        scope: TopicCheckpointScope<'a>,
        limit: NonZeroUsize,
    ) -> Result<Vec<TopicCheckpoint>, TopicCheckpointError<Self::Error>> {
        self.inner
            .load_topic(scope, limit)
            .await
            .map_err(|err| map_infallible_err(&err))
    }

    async fn load<'a>(
        &'a self,
        key: &'a TopicCheckpointKey,
    ) -> Result<Option<TopicCheckpoint>, TopicCheckpointError<Self::Error>> {
        if self.pause_next_load.swap(false, Ordering::Relaxed) {
            self.load_entered.notify_one();
            self.release_load.notified().await;
        }
        if self.fail_next_load.swap(false, Ordering::Relaxed) {
            return Err(TopicCheckpointError::Unavailable(FaultStoreError(
                "injected checkpoint load failure",
            )));
        }
        if self.corrupt_next_load_key.swap(false, Ordering::Relaxed) {
            let mut foreign_key = key.clone();
            foreign_key.topic = topic("foreign/scope");
            return Ok(Some(TopicCheckpoint {
                key: foreign_key,
                epoch: DiscoveryEpoch::Volatile,
                publisher_runtime: RuntimeSessionId::try_from(Box::<str>::from("rt-foreign"))
                    .expect("runtime"),
                last_sequence: 0,
                revision: NonZeroU64::MIN,
            }));
        }
        self.inner
            .load(key)
            .await
            .map_err(|err| map_infallible_err(&err))
    }

    async fn commit(
        &self,
        expected: TopicCheckpointExpectation,
        advance: TopicCheckpointAdvance,
    ) -> Result<TopicCheckpoint, TopicCheckpointError<Self::Error>> {
        let committed = self
            .inner
            .commit(expected, advance)
            .await
            .map_err(|err| map_infallible_err(&err))?;
        if self.uncertain_after_commit.swap(false, Ordering::Relaxed) {
            return Err(TopicCheckpointError::Uncertain(FaultStoreError(
                "commit response lost after durable write",
            )));
        }
        Ok(committed)
    }
}

async fn verify_conflict_refresh(
    store: &FaultInjectingCheckpoints,
    publisher: &TopicPublisher<OrderEvent, SimulatedMeshIdentity>,
    sub: &mut TopicSubscriber<OrderEvent, SimulatedMeshIdentity, FaultInjectingCheckpoints>,
    reconciled: &TopicCheckpoint,
    fenced_1: DiscoveryEpoch,
) {
    let ext_advance = TopicCheckpointAdvance::new(
        reconciled.key.clone(),
        fenced_1,
        reconciled.publisher_runtime.clone(),
        4,
    )
    .expect("valid");
    let ext_cp = within(store.inner.commit(
        TopicCheckpointExpectation::Revision(reconciled.revision),
        ext_advance,
    ))
    .await
    .expect("external bump");
    assert_eq!(ext_cp.revision.get(), 3);

    drop(publish_order(publisher, 4, "seq-4").await);
    let _d4 = within(sub.recv()).await;
    drop(publish_order(publisher, 5, "seq-5").await);
    let d5 = unwrap_delivery(within(sub.recv()).await);
    let conflict = within(sub.commit_checkpoint(&d5))
        .await
        .expect_err("stale cached revision returns Conflict");
    assert!(matches!(
        conflict,
        TopicCheckpointCommitError::Store(TopicCheckpointError::Conflict {
            stored: Some(rev),
            ..
        }) if rev.get() == 3
    ));
    let cp5 = within(sub.commit_checkpoint(&d5))
        .await
        .expect("retry after conflict refresh succeeds");
    assert_eq!((cp5.revision.get(), cp5.last_sequence), (4, 5));
}

async fn bump_checkpoint_to_seq_six(
    store: &FaultInjectingCheckpoints,
    reconciled: &TopicCheckpoint,
    fenced_1: DiscoveryEpoch,
) {
    let dup_advance = TopicCheckpointAdvance::new(
        reconciled.key.clone(),
        fenced_1,
        reconciled.publisher_runtime.clone(),
        6,
    )
    .expect("valid");
    let dup_cp = within(store.inner.commit(
        TopicCheckpointExpectation::Revision(NonZeroU64::new(4).expect("non-zero")),
        dup_advance,
    ))
    .await
    .expect("bump checkpoint to seq 6");
    assert_eq!(dup_cp.last_sequence, 6);
}

async fn verify_restarted_duplicate_and_in_order(
    publisher: &TopicPublisher<OrderEvent, SimulatedMeshIdentity>,
    restarted_sub: &mut TopicSubscriber<
        OrderEvent,
        SimulatedMeshIdentity,
        FaultInjectingCheckpoints,
    >,
) {
    drop(publish_order(publisher, 6, "duplicate-after-restart").await);
    let d6 = unwrap_delivery(within(restarted_sub.recv()).await);
    assert_eq!(
        (d6.binding().sequence, d6.provenance()),
        (6, &TopicSequenceProvenance::Duplicate { sequence: 6 })
    );
    let non_advancing = within(restarted_sub.commit_checkpoint(&d6)).await;
    assert!(matches!(
        non_advancing,
        Err(TopicCheckpointCommitError::NonAdvancingProvenance)
    ));
    drop(publish_order(publisher, 7, "in-order-after-duplicate").await);
    let d7 = unwrap_delivery(within(restarted_sub.recv()).await);
    assert_eq!(
        (d7.binding().sequence, d7.provenance()),
        (7, &TopicSequenceProvenance::InOrder)
    );
}

async fn verify_conflict_and_restart_resume(
    pair: &MeshPair,
    t: TopicName,
    store: Arc<FaultInjectingCheckpoints>,
    publisher: &TopicPublisher<OrderEvent, SimulatedMeshIdentity>,
    mut sub: TopicSubscriber<OrderEvent, SimulatedMeshIdentity, FaultInjectingCheckpoints>,
    reconciled: &TopicCheckpoint,
    fenced_1: DiscoveryEpoch,
) {
    verify_conflict_refresh(&store, publisher, &mut sub, reconciled, fenced_1).await;
    within(sub.close()).await.expect("close first sub");
    wait_for_unmatched(publisher).await;
    bump_checkpoint_to_seq_six(&store, reconciled, fenced_1).await;

    let mut restarted_sub = within(
        pair.subscriber
            .topics
            .replayable_subscriber::<TopicOwner, OrderEvent, _>(
                &pair.subscriber.owner,
                t,
                TopicSubscriberConfig::standard().with_actor_name(actor_name("dur-sub")),
                store,
            ),
    )
    .await
    .expect("restarted sub");
    expect_matched(publisher).await;
    verify_restarted_duplicate_and_in_order(publisher, &mut restarted_sub).await;
    within(restarted_sub.close())
        .await
        .expect("close restarted");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replayable_checkpoint_resume_uncertain_recovery_conflict_and_fail_closed_load() {
    let fenced_1 = DiscoveryEpoch::Fenced(NonZeroU64::MIN);
    let pair = start_mesh_pair(None, None, fenced_1).await;
    let t = topic("durable/orders");
    let store = Arc::new(FaultInjectingCheckpoints::new());

    let publisher = within(pair.publisher.topics.publisher::<TopicOwner, OrderEvent>(
        &pair.publisher.owner,
        t.clone(),
        TopicPublisherConfig::replayable().with_actor_name(actor_name("dur-pub")),
    ))
    .await
    .expect("replayable pub");
    let mut sub = within(
        pair.subscriber
            .topics
            .replayable_subscriber::<TopicOwner, OrderEvent, _>(
                &pair.subscriber.owner,
                t.clone(),
                TopicSubscriberConfig::standard().with_actor_name(actor_name("dur-sub")),
                Arc::clone(&store),
            ),
    )
    .await
    .expect("replayable sub");
    let mut wrong_sub = within(
        pair.subscriber
            .topics
            .replayable_subscriber::<TopicOwner, OrderEvent, _>(
                &pair.subscriber.owner,
                topic("durable/other"),
                TopicSubscriberConfig::standard().with_actor_name(actor_name("dur-sub")),
                Arc::clone(&store),
            ),
    )
    .await
    .expect("wrong sub");
    expect_matched(&publisher).await;

    // 1. Fail-closed lazy load on cache miss + scope-mismatched checkpoint guard.
    store.fail_next_load.store(true, Ordering::Relaxed);
    drop(publish_order(&publisher, 0, "load-fail").await);
    let load_failed = within(sub.recv()).await;
    assert!(matches!(
        load_failed,
        TopicRecv::CheckpointLoadFailed {
            error: TopicCheckpointError::Unavailable(_),
            ..
        }
    ));
    store.corrupt_next_load_key.store(true, Ordering::Relaxed);
    drop(publish_order(&publisher, 0, "foreign-scope-cp").await);
    let foreign_failed = within(sub.recv()).await;
    assert!(matches!(
        foreign_failed,
        TopicRecv::CheckpointLoadFailed {
            error: TopicCheckpointError::Regression,
            ..
        }
    ));

    // 2. Normal delivery + WrongSubscriber guard + CAS commit.
    drop(publish_order(&publisher, 2, "commit-2").await);
    let d2 = match within(sub.recv()).await {
        TopicRecv::Delivered(d) => d,
        other => panic!("expected d2, got {other:?}"),
    };
    let wrong_commit = within(wrong_sub.commit_checkpoint(&d2)).await;
    assert!(matches!(
        wrong_commit,
        Err(TopicCheckpointCommitError::WrongSubscriber)
    ));
    let cp1 = within(sub.commit_checkpoint(&d2)).await.expect("cp1");
    assert_eq!((cp1.revision.get(), cp1.last_sequence), (1, 2));

    // 3. Inject Uncertain after durable write; retry reloads and returns Ok idempotently.
    drop(publish_order(&publisher, 3, "uncertain-3").await);
    let d3 = match within(sub.recv()).await {
        TopicRecv::Delivered(d) => d,
        other => panic!("expected d3, got {other:?}"),
    };
    store.uncertain_after_commit.store(true, Ordering::Relaxed);
    let uncertain_commit = within(sub.commit_checkpoint(&d3)).await;
    assert!(matches!(
        uncertain_commit,
        Err(TopicCheckpointCommitError::Store(
            TopicCheckpointError::Uncertain(_)
        ))
    ));
    let reconciled = within(sub.commit_checkpoint(&d3))
        .await
        .expect("post-Uncertain reload reconciles idempotently");
    assert_eq!(
        (reconciled.revision.get(), reconciled.last_sequence),
        (2, 3)
    );

    // 4 & 5. Conflict cache refresh + restart resume.
    verify_conflict_and_restart_resume(&pair, t, store, &publisher, sub, &reconciled, fenced_1)
        .await;
    within(wrong_sub.close()).await.expect("close wrong_sub");
    within(publisher.close()).await.expect("close publisher");
    pair.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscriber_revocation_during_async_checkpoint_load_never_delivers() {
    let sub_auth = SimulatedTopicAuthority::new();
    let fenced_1 = DiscoveryEpoch::Fenced(NonZeroU64::MIN);
    let pair = start_mesh_pair(None, Some(sub_auth.clone()), fenced_1).await;
    let t = topic("durable/toctou-revoke");
    let store = Arc::new(FaultInjectingCheckpoints::new());

    let publisher = within(pair.publisher.topics.publisher::<TopicOwner, OrderEvent>(
        &pair.publisher.owner,
        t.clone(),
        TopicPublisherConfig::replayable().with_actor_name(actor_name("toctou-pub")),
    ))
    .await
    .expect("pub");
    let mut subscriber = within(
        pair.subscriber
            .topics
            .replayable_subscriber::<TopicOwner, OrderEvent, _>(
                &pair.subscriber.owner,
                t.clone(),
                TopicSubscriberConfig::standard()
                    .with_actor_name(actor_name("toctou-sub"))
                    .with_authority_recheck_interval(None)
                    .expect("none ok"),
                Arc::clone(&store),
            ),
    )
    .await
    .expect("sub");
    expect_matched(&publisher).await;

    store.pause_next_load.store(true, Ordering::Relaxed);
    drop(publish_order(&publisher, 1, "in-flight-during-revoke").await);

    let recv_task = tokio::spawn(async move {
        let outcome = subscriber.recv().await;
        (outcome, subscriber)
    });
    within(store.load_entered.notified()).await;
    // Revoke Subscribe WHILE recv() is suspended inside checkpoints.load().await.
    sub_auth.revoke_local(t, TopicOperation::Subscribe, AuthorizationRefusal::Hosting);
    store.release_load.notify_one();

    let (outcome, subscriber) = within(recv_task).await.expect("recv task joins");
    assert!(matches!(
        outcome,
        TopicRecv::Ended(TopicSubscriptionEnd::Revoked(AuthorizationRefusal::Hosting))
    ));

    within(subscriber.close()).await.expect("close sub");
    within(publisher.close()).await.expect("close pub");
    pair.shutdown().await;
}

// --- Pure `Behavior` end-to-end `TopicCapabilityService` witnesses (`TOPIC-05`) ---

#[derive(Debug)]
enum TopicActorCommand {
    Publish {
        topic: TopicName,
        payload: Arc<[u8]>,
    },
    Subscribe {
        topic: TopicName,
        contract: TopicContract,
    },
    Unsubscribe(TopicSubscriptionId),
    TopicEvent(Box<TopicEffectEvent>),
}

impl From<TopicEffectEvent> for TopicActorCommand {
    fn from(event: TopicEffectEvent) -> Self {
        Self::TopicEvent(Box::new(event))
    }
}

type TopicActorProtocol = MessageProtocol<MailAddr, TopicActorCommand>;

#[derive(Debug)]
enum TopicActorReport {
    PublishCompleted(TopicPublishReceipt),
    PublishRejected(TopicPublishRefusal),
    SubscribeCompleted(TopicSubscriptionReceipt),
    SubscribeRejected(TopicSubscribeRefusal),
    UnsubscribeCompleted(TopicUnsubscribeReceipt),
    Delivered {
        subscription_id: TopicSubscriptionId,
        provenance: TopicSequenceProvenance,
        payload_json: Arc<[u8]>,
    },
    Ended {
        subscription_id: TopicSubscriptionId,
        reason: TopicSubscriptionEnd,
    },
}

type TopicReportProtocol = MessageProtocol<MailAddr, TopicActorReport>;

type TopicBehaviorEvent = EventLayer<
    Outcome<PublishTopicEffect, TopicPublishUncertainty>,
    EventLayer<
        Outcome<SubscribeTopicEffect, TopicSubscribeUncertainty>,
        EventLayer<
            Outcome<UnsubscribeTopicEffect, TopicUnsubscribeUncertainty>,
            User<MailAddr, TopicActorCommand>,
        >,
    >,
>;

type TopicBehaviorSends = SendLayer<
    InterpreterRequests<AsyncRequest<PublishTopicEffect, TopicPublishUncertainty>>,
    SendLayer<
        InterpreterRequests<AsyncRequest<SubscribeTopicEffect, TopicSubscribeUncertainty>>,
        SendLayer<
            InterpreterRequests<AsyncRequest<UnsubscribeTopicEffect, TopicUnsubscribeUncertainty>>,
            Vec<EstablishedDelivery<TopicReportProtocol>>,
        >,
    >,
>;

struct PureTopicActor {
    reports: EstablishedRecipient<TopicReportProtocol>,
}

impl BehaviorBase for PureTopicActor {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for PureTopicActor {
    type Protocol = TopicActorProtocol;
    type Event = TopicBehaviorEvent;
    type Sends = TopicBehaviorSends;
    type Ph = Never;
    type Birth = NoBirths;
    type Error = Never;

    fn init(&mut self, _ctx: InitializationTurn) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }

    fn transition(&mut self, _ctx: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Owned(outcome) => {
                let report = match outcome {
                    Outcome::Completed(receipt) => TopicActorReport::PublishCompleted(receipt),
                    Outcome::Rejected { reason, .. } => TopicActorReport::PublishRejected(reason),
                    Outcome::Uncertain { .. } => {
                        TopicActorReport::PublishRejected(TopicPublishRefusal::MeshClosed)
                    }
                };
                Ok(Actions::cont()
                    .with_send(EstablishedDelivery::new(self.reports.clone(), report)))
            }
            EventLayer::Inner(EventLayer::Owned(outcome)) => {
                let report = match outcome {
                    Outcome::Completed(receipt) => TopicActorReport::SubscribeCompleted(receipt),
                    Outcome::Rejected { reason, .. } => TopicActorReport::SubscribeRejected(reason),
                    Outcome::Uncertain { .. } => TopicActorReport::SubscribeRejected(
                        TopicSubscribeRefusal::TransportUnavailable,
                    ),
                };
                Ok(Actions::cont()
                    .with_send(EstablishedDelivery::new(self.reports.clone(), report)))
            }
            EventLayer::Inner(EventLayer::Inner(EventLayer::Owned(outcome))) => match outcome {
                Outcome::Completed(receipt) => {
                    Ok(Actions::cont().with_send(EstablishedDelivery::new(
                        self.reports.clone(),
                        TopicActorReport::UnsubscribeCompleted(receipt),
                    )))
                }
                Outcome::Rejected { .. } | Outcome::Uncertain { .. } => Ok(Actions::cont()),
            },
            EventLayer::Inner(EventLayer::Inner(EventLayer::Inner(User { message, .. }))) => {
                Ok(self.handle_command(message))
            }
        }
    }
}

impl PureTopicActor {
    fn handle_command(
        &self,
        message: TopicActorCommand,
    ) -> Actions<MailAddr, Never, TopicBehaviorSends, NoBirths> {
        match message {
            TopicActorCommand::Publish { topic, payload } => Actions::cont().with_send(
                AsyncRequest::<PublishTopicEffect, TopicPublishUncertainty>::new(
                    PublishTopicEffect {
                        topic,
                        config: TopicPublisherConfig::ephemeral()
                            .with_actor_name(actor_name("pure-pub"))
                            .with_authority_recheck_interval(Some(Duration::from_millis(25)))
                            .expect("non-zero interval"),
                        payload_json: payload,
                    },
                ),
            ),
            TopicActorCommand::Subscribe { topic, contract } => {
                Actions::cont().with_send(AsyncRequest::<
                    SubscribeTopicEffect,
                    TopicSubscribeUncertainty,
                >::new(SubscribeTopicEffect {
                    topic,
                    contract,
                    config: TopicSubscriberConfig::standard()
                        .with_actor_name(actor_name("pure-sub"))
                        .with_authority_recheck_interval(Some(Duration::from_millis(25)))
                        .expect("non-zero interval"),
                }))
            }
            TopicActorCommand::Unsubscribe(subscription_id) => {
                Actions::cont().with_send(AsyncRequest::<
                    UnsubscribeTopicEffect,
                    TopicUnsubscribeUncertainty,
                >::new(UnsubscribeTopicEffect {
                    subscription_id,
                }))
            }
            TopicActorCommand::TopicEvent(event) => match *event {
                TopicEffectEvent::Delivered(delivery) => {
                    Actions::cont().with_send(EstablishedDelivery::new(
                        self.reports.clone(),
                        TopicActorReport::Delivered {
                            subscription_id: delivery.subscription_id,
                            provenance: delivery.provenance,
                            payload_json: delivery.payload_json,
                        },
                    ))
                }
                TopicEffectEvent::Ended {
                    subscription_id,
                    reason,
                } => Actions::cont().with_send(EstablishedDelivery::new(
                    self.reports.clone(),
                    TopicActorReport::Ended {
                        subscription_id,
                        reason,
                    },
                )),
                TopicEffectEvent::RejectedProvenance { .. }
                | TopicEffectEvent::CheckpointLoadFailed { .. } => Actions::cont(),
            },
        }
    }
}

async fn send_cmd(
    sender: &ExternalActor<TopicActorProtocol>,
    target: &EstablishedRecipient<TopicActorProtocol>,
    command: TopicActorCommand,
) {
    within(sender.send(target, command))
        .await
        .expect("send command");
}

async fn next_report(reports: &mut ExternalActor<TopicReportProtocol>) -> TopicActorReport {
    within(reports.receive()).await.expect("report").message
}

struct LaunchedTopicActor {
    reports: ExternalActor<TopicReportProtocol>,
    cmd: ExternalActor<TopicActorProtocol>,
    sink: ExternalActor<TopicActorProtocol>,
    recipient: EstablishedRecipient<TopicActorProtocol>,
}

async fn launch_ephemeral_topic_actor(node: &mut TopicNode, name: &str) -> LaunchedTopicActor {
    let reports = node.app.external::<TopicReportProtocol>().expect("reports");
    let cmd = node.app.external::<TopicActorProtocol>().expect("cmd");
    let sink = node.app.external::<TopicActorProtocol>().expect("sink");
    let service = node
        .topics
        .capability_service::<TopicOwner, TopicActorProtocol>(
            &node.owner,
            sink.recipient(),
            Some(actor_name(name)),
        )
        .expect("service");
    let launched = within(
        node.app.launch(
            PureTopicActor {
                reports: reports.recipient(),
            }
            .stop_on_shutdown()
            .with_interpreter(move || service.clone()),
        ),
    )
    .await
    .expect("launches");
    LaunchedTopicActor {
        reports,
        cmd,
        sink,
        recipient: launched.established_recipient(),
    }
}

async fn launch_replayable_topic_actor(
    node: &mut TopicNode,
    name: &str,
    checkpoints: Arc<InMemoryTopicCheckpoints>,
) -> LaunchedTopicActor {
    let reports = node.app.external::<TopicReportProtocol>().expect("reports");
    let cmd = node.app.external::<TopicActorProtocol>().expect("cmd");
    let sink = node.app.external::<TopicActorProtocol>().expect("sink");
    let service = node
        .topics
        .replayable_capability_service::<TopicOwner, TopicActorProtocol, _>(
            &node.owner,
            sink.recipient(),
            Some(actor_name(name)),
            checkpoints,
        )
        .expect("replayable service");
    let launched = within(
        node.app.launch(
            PureTopicActor {
                reports: reports.recipient(),
            }
            .stop_on_shutdown()
            .with_interpreter(move || service.clone()),
        ),
    )
    .await
    .expect("replayable launches");
    LaunchedTopicActor {
        reports,
        cmd,
        sink,
        recipient: launched.established_recipient(),
    }
}

async fn start_bounded_mailbox_pair(
    pub_authority: Option<SimulatedTopicAuthority>,
    sub_authority: Option<SimulatedTopicAuthority>,
    sub_mailbox_capacity: MailboxCapacity,
) -> MeshPair {
    let [listen_addr] = reserve_localhost_addresses::<1>();
    let tls_addr = format!("tls/{listen_addr}");
    let mut sub_id = SimulatedMeshIdentity::new(
        node(SUBSCRIBER_AID),
        deployment(),
        configuration(&tls_addr, &EndpointRole::Receiver),
        SECRET,
    );
    if let Some(auth) = sub_authority {
        sub_id = sub_id.with_topic_authority(auth);
    }
    let subscriber_node = start_topic_node(sub_id, sub_mailbox_capacity).await;

    let mut pub_id = SimulatedMeshIdentity::new(
        node(PUBLISHER_AID),
        deployment(),
        configuration(&tls_addr, &EndpointRole::Caller),
        SECRET,
    );
    if let Some(auth) = pub_authority {
        pub_id = pub_id.with_topic_authority(auth);
    }
    let publisher_node = start_topic_node(pub_id, MailboxCapacity::default()).await;

    MeshPair {
        address: tls_addr,
        publisher: publisher_node,
        subscriber: subscriber_node,
    }
}

async fn verify_capability_regrant_and_payload_refusals(
    pub_auth: &SimulatedTopicAuthority,
    pub_actor: &mut LaunchedTopicActor,
    t: TopicName,
) {
    // Stale revoked cached publisher must be evicted and re-opened transparently on re-grant.
    pub_auth.revoke_local(
        t.clone(),
        TopicOperation::Publish,
        AuthorizationRefusal::Hosting,
    );
    sleep(Duration::from_millis(120)).await;
    pub_auth.grant_local(&t, TopicOperation::Publish);
    send_cmd(
        &pub_actor.cmd,
        &pub_actor.recipient,
        TopicActorCommand::Publish {
            topic: t.clone(),
            payload: Arc::from(&br#"{"id":8,"label":"after-regrant"}"#[..]),
        },
    )
    .await;
    let regrant_report = next_report(&mut pub_actor.reports).await;
    assert!(matches!(
        regrant_report,
        TopicActorReport::PublishCompleted(_)
    ));

    // Syntax error -> InvalidPayload; oversized JSON -> WireLimits (Law 2).
    send_cmd(
        &pub_actor.cmd,
        &pub_actor.recipient,
        TopicActorCommand::Publish {
            topic: t.clone(),
            payload: Arc::from(&b"{not-json"[..]),
        },
    )
    .await;
    let invalid_report = next_report(&mut pub_actor.reports).await;
    assert!(matches!(
        invalid_report,
        TopicActorReport::PublishRejected(TopicPublishRefusal::InvalidPayload)
    ));

    let oversized = format!(r#"{{"blob":"{}"}}"#, "x".repeat(70_000)).into_bytes();
    send_cmd(
        &pub_actor.cmd,
        &pub_actor.recipient,
        TopicActorCommand::Publish {
            topic: t,
            payload: Arc::from(oversized),
        },
    )
    .await;
    let limits_report = next_report(&mut pub_actor.reports).await;
    assert!(matches!(
        limits_report,
        TopicActorReport::PublishRejected(TopicPublishRefusal::WireLimits)
    ));
}

async fn publish_fill(pub_actor: &mut LaunchedTopicActor, t: &TopicName, fill: u64) {
    send_cmd(
        &pub_actor.cmd,
        &pub_actor.recipient,
        TopicActorCommand::Publish {
            topic: t.clone(),
            payload: Arc::from(format!(r#"{{"id":{fill},"label":"fill"}}"#).into_bytes()),
        },
    )
    .await;
    let receipt = next_report(&mut pub_actor.reports).await;
    assert!(
        matches!(receipt, TopicActorReport::PublishCompleted(_)),
        "fill publish {fill} must succeed, got {receipt:?}"
    );
}

async fn assert_sink_buffered_deliveries(
    sink: &mut ExternalActor<TopicActorProtocol>,
    expected_count: usize,
) {
    for slot in 0..expected_count {
        let buffered = within(sink.receive()).await.expect("buffered event");
        let is_delivered = matches!(
            buffered.message,
            TopicActorCommand::TopicEvent(event)
                if matches!(*event, TopicEffectEvent::Delivered(_))
        );
        assert!(
            is_delivered,
            "forwarded delivery must have occupied sink slot {slot}"
        );
    }
}

async fn saturate_sink_and_unsubscribe(
    sub: &mut LaunchedTopicActor,
    pub_actor: &mut LaunchedTopicActor,
    t: &TopicName,
    sub_id: TopicSubscriptionId,
) {
    // Saturate the 2-slot `sink` mailbox exclusively with forwarded deliveries
    // and PROVE it is full before issuing `UnsubscribeTopicEffect`, verifying
    // the forwarder does not deadlock on a full recipient mailbox.
    let mut next_fill = 0_u64;
    for _ in 0..8 {
        publish_fill(pub_actor, t, next_fill).await;
        next_fill += 1;
    }
    let sink_recipient = sub.sink.recipient();
    // Maintain the invariant that 0 probe messages remain in `sub.sink` before
    // every `try_send`. `TrySendError::Full` then proves all 2 mailbox slots
    // hold real forwarded deliveries rather than probe messages.
    within(async {
        loop {
            match sub
                .cmd
                .try_send(&sink_recipient, TopicActorCommand::Unsubscribe(sub_id))
            {
                Err(TrySendError::Full(_)) => return,
                Err(TrySendError::Closed(_)) => panic!("sink mailbox closed unexpectedly"),
                Ok(()) => {
                    loop {
                        let drained = sub.sink.receive().await.expect("sink open");
                        match drained.message {
                            TopicActorCommand::Unsubscribe(id) if id == sub_id => break,
                            TopicActorCommand::TopicEvent(event)
                                if matches!(*event, TopicEffectEvent::Delivered(_)) =>
                            {
                                publish_fill(pub_actor, t, next_fill).await;
                                next_fill += 1;
                            }
                            other => panic!("unexpected message while draining probe: {other:?}"),
                        }
                    }
                    sleep(Duration::from_millis(10)).await;
                }
            }
        }
    })
    .await;
    // Allow the forwarder to advance onto the blocked `send_from` for the next
    // queued delivery while `sink` stays full and unconsumed.
    sleep(Duration::from_millis(20)).await;
    let still_full = sub
        .cmd
        .try_send(&sink_recipient, TopicActorCommand::Unsubscribe(sub_id));
    assert!(
        matches!(still_full, Err(TrySendError::Full(_))),
        "sink mailbox must remain at full-backpressure boundary"
    );

    send_cmd(
        &sub.cmd,
        &sub.recipient,
        TopicActorCommand::Unsubscribe(sub_id),
    )
    .await;
    let unsub_report = next_report(&mut sub.reports).await;
    assert!(matches!(
        unsub_report,
        TopicActorReport::UnsubscribeCompleted(TopicUnsubscribeReceipt { subscription_id })
            if subscription_id == sub_id
    ));
    assert_sink_buffered_deliveries(&mut sub.sink, 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pure_behavior_ephemeral_capability_service_and_full_mailbox_unsubscribe() {
    let pub_auth = SimulatedTopicAuthority::new();
    let mut pair = start_bounded_mailbox_pair(
        Some(pub_auth.clone()),
        None,
        MailboxCapacity::new(2).expect("non-zero mailbox capacity"),
    )
    .await;
    let t = topic("effects/orders");
    let mut sub = launch_ephemeral_topic_actor(&mut pair.subscriber, "effect-sub").await;
    let mut pub_actor = launch_ephemeral_topic_actor(&mut pair.publisher, "effect-pub").await;

    send_cmd(
        &sub.cmd,
        &sub.recipient,
        TopicActorCommand::Subscribe {
            topic: t.clone(),
            contract: TopicContract::ReplayableHistory,
        },
    )
    .await;
    let rejected_replay = next_report(&mut sub.reports).await;
    assert!(matches!(
        rejected_replay,
        TopicActorReport::SubscribeRejected(TopicSubscribeRefusal::CheckpointsRequired)
    ));

    send_cmd(
        &sub.cmd,
        &sub.recipient,
        TopicActorCommand::Subscribe {
            topic: t.clone(),
            contract: TopicContract::Ephemeral,
        },
    )
    .await;
    let sub_id = match next_report(&mut sub.reports).await {
        TopicActorReport::SubscribeCompleted(r) => r.subscription_id,
        other => panic!("expected SubscribeCompleted, got {other:?}"),
    };
    let match_probe = within(pair.publisher.topics.publisher::<TopicOwner, OrderEvent>(
        &pair.publisher.owner,
        t.clone(),
        TopicPublisherConfig::ephemeral().with_actor_name(actor_name("match-probe")),
    ))
    .await
    .expect("match probe publisher opens");
    expect_matched(&match_probe).await;
    within(match_probe.close())
        .await
        .expect("match probe closes");

    send_cmd(
        &pub_actor.cmd,
        &pub_actor.recipient,
        TopicActorCommand::Publish {
            topic: t.clone(),
            payload: Arc::from(&br#"{"id":7,"label":"pure-effect"}"#[..]),
        },
    )
    .await;
    let pub_report = next_report(&mut pub_actor.reports).await;
    assert!(matches!(
        pub_report,
        TopicActorReport::PublishCompleted(TopicPublishReceipt { sequence: 0, .. })
    ));
    let TopicActorCommand::TopicEvent(event) =
        within(sub.sink.receive()).await.expect("del").message
    else {
        panic!("expected TopicEvent");
    };
    let TopicEffectEvent::Delivered(delivery) = *event else {
        panic!("expected Delivered");
    };
    assert_eq!(delivery.subscription_id, sub_id);
    let decoded_order = serde_json::from_slice::<OrderEvent>(&delivery.payload_json).expect("json");
    assert_eq!(decoded_order.id, 7);

    saturate_sink_and_unsubscribe(&mut sub, &mut pub_actor, &t, sub_id).await;
    verify_capability_regrant_and_payload_refusals(&pub_auth, &mut pub_actor, t).await;
    pair.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pure_behavior_replayable_capability_service_end_to_end() {
    let sub_auth = SimulatedTopicAuthority::new();
    let fenced_1 = DiscoveryEpoch::Fenced(NonZeroU64::MIN);
    let mut pair = start_mesh_pair(None, Some(sub_auth.clone()), fenced_1).await;
    let replay_topic = topic("effects/replayable");
    let checkpoints = Arc::new(InMemoryTopicCheckpoints::standard());

    // Open publisher first and capture its live RuntimeSessionId via a warmup probe
    // on a scratch topic? Even cleaner: seed the checkpoint using a first delivery
    // from `replay_pub`, close a bootstrap subscriber, then open `PureTopicActor`'s
    // replayable subscription seeded from that exact checkpoint!
    let replay_pub = within(pair.publisher.topics.publisher::<TopicOwner, OrderEvent>(
        &pair.publisher.owner,
        replay_topic.clone(),
        TopicPublisherConfig::replayable().with_actor_name(actor_name("replay-effect-pub")),
    ))
    .await
    .expect("replay pub");

    // Pre-seed `checkpoints` with sequence 0 for `replay-effect-pub` (runtime discovered via
    // an initial delivery on a direct replayable subscriber), then restart via TopicCapabilityService.
    let mut seed_sub = within(
        pair.subscriber
            .topics
            .replayable_subscriber::<TopicOwner, OrderEvent, _>(
                &pair.subscriber.owner,
                replay_topic.clone(),
                TopicSubscriberConfig::standard().with_actor_name(actor_name("replay-effect-sub")),
                Arc::clone(&checkpoints),
            ),
    )
    .await
    .expect("seed sub");
    expect_matched(&replay_pub).await;
    drop(publish_order(&replay_pub, 98, "seed-seq-0").await);
    let seeded_delivery = unwrap_delivery(within(seed_sub.recv()).await);
    let committed_seed = within(seed_sub.commit_checkpoint(&seeded_delivery))
        .await
        .expect("seed checkpoint commits");
    assert_eq!(committed_seed.last_sequence, 0);
    within(seed_sub.close()).await.expect("close seed sub");
    wait_for_unmatched(&replay_pub).await;

    // Now launch PureTopicActor using the pre-seeded `checkpoints` store!
    let mut replay = launch_replayable_topic_actor(
        &mut pair.subscriber,
        "replay-effect-sub",
        Arc::clone(&checkpoints),
    )
    .await;
    send_cmd(
        &replay.cmd,
        &replay.recipient,
        TopicActorCommand::Subscribe {
            topic: replay_topic.clone(),
            contract: TopicContract::ReplayableHistory,
        },
    )
    .await;
    let sub_id = match next_report(&mut replay.reports).await {
        TopicActorReport::SubscribeCompleted(receipt) => {
            assert_eq!(receipt.contract, TopicContract::ReplayableHistory);
            receipt.subscription_id
        }
        other => panic!("expected replayable SubscribeCompleted, got {other:?}"),
    };
    expect_matched(&replay_pub).await;
    drop(publish_order(&replay_pub, 99, "replay-seq-1").await);

    let event = within(replay.sink.receive()).await.expect("replay event");
    send_cmd(&replay.cmd, &replay.recipient, event.message).await;
    match next_report(&mut replay.reports).await {
        TopicActorReport::Delivered {
            subscription_id,
            provenance,
            payload_json,
        } => {
            assert_eq!(subscription_id, sub_id);
            // Proves TopicCapabilityService seeded from `checkpoints` (seq 0 -> seq 1 is InOrder, not Initial!).
            assert_eq!(provenance, TopicSequenceProvenance::InOrder);
            let order = serde_json::from_slice::<OrderEvent>(&payload_json).expect("json");
            assert_eq!(order.id, 99);
        }
        other => panic!("expected Delivered report, got {other:?}"),
    }

    // Revoke live Subscribe authority and observe the REAL TopicEffectEvent::Ended
    // forwarded by TopicCapabilityService (no synthetic event injection).
    sub_auth.revoke_local(
        replay_topic,
        TopicOperation::Subscribe,
        AuthorizationRefusal::Hosting,
    );
    let ended_event = within(replay.sink.receive()).await.expect("ended event");
    send_cmd(&replay.cmd, &replay.recipient, ended_event.message).await;
    let ended_report = next_report(&mut replay.reports).await;
    assert!(matches!(
        ended_report,
        TopicActorReport::Ended {
            subscription_id,
            reason: TopicSubscriptionEnd::Revoked(AuthorizationRefusal::Hosting),
        } if subscription_id == sub_id
    ));

    within(replay_pub.close()).await.expect("close replay_pub");
    pair.shutdown().await;
}

async fn subscribe_replayable(
    cmd: &ExternalActor<TopicActorProtocol>,
    target: &EstablishedRecipient<TopicActorProtocol>,
    reports: &mut ExternalActor<TopicReportProtocol>,
    topic: &TopicName,
) -> TopicSubscriptionId {
    send_cmd(
        cmd,
        target,
        TopicActorCommand::Subscribe {
            topic: topic.clone(),
            contract: TopicContract::ReplayableHistory,
        },
    )
    .await;
    match next_report(reports).await {
        TopicActorReport::SubscribeCompleted(receipt) => receipt.subscription_id,
        other => panic!("expected SubscribeCompleted, got {other:?}"),
    }
}

async fn unsubscribe(
    cmd: &ExternalActor<TopicActorProtocol>,
    target: &EstablishedRecipient<TopicActorProtocol>,
    reports: &mut ExternalActor<TopicReportProtocol>,
    subscription: TopicSubscriptionId,
) {
    send_cmd(cmd, target, TopicActorCommand::Unsubscribe(subscription)).await;
    assert!(matches!(
        next_report(reports).await,
        TopicActorReport::UnsubscribeCompleted(_)
    ));
}

async fn next_delivery(sink: &mut ExternalActor<TopicActorProtocol>) -> TopicEffectDelivery {
    let event = within(sink.receive()).await.expect("a topic event").message;
    let TopicActorCommand::TopicEvent(event) = event else {
        panic!("expected a topic event, got {event:?}");
    };
    let TopicEffectEvent::Delivered(delivery) = *event else {
        panic!("expected Delivered, got {event:?}");
    };
    delivery
}

fn topic_identity(aid: &str, tls_addr: &str, role: &EndpointRole) -> SimulatedMeshIdentity {
    SimulatedMeshIdentity::new(
        node(aid),
        deployment(),
        configuration(tls_addr, role),
        SECRET,
    )
}

/// Commit `delivery` as the first checkpoint of subscriber `startup-sub`.
async fn commit_first(
    checkpoints: &InMemoryTopicCheckpoints,
    delivery: &TopicEffectDelivery,
) -> TopicCheckpoint {
    let advance = TopicCheckpointAdvance::new(
        TopicCheckpointKey {
            deployment: delivery.binding.deployment.clone(),
            tenant: delivery.binding.tenant.clone(),
            subscriber: ScopedActorId {
                controller: PrincipalAid::from(node(SUBSCRIBER_AID)),
                name: actor_name("startup-sub"),
            },
            topic: delivery.binding.topic.clone(),
            publisher: delivery.binding.publisher.key(),
        },
        delivery.binding.epoch,
        delivery.binding.publisher.runtime.clone(),
        delivery.binding.sequence,
    )
    .expect("a finite sequence");
    within(checkpoints.commit(TopicCheckpointExpectation::Initial, advance))
        .await
        .expect("the consumer commits what it handled")
}

/// The service reads its checkpoints and the consumer commits them, so the store's effect
/// shows in the provenance of the first delivery after a new subscription.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replayable_service_built_during_startup_resumes_from_its_checkpoints() {
    let [listen_addr] = reserve_localhost_addresses::<1>();
    let tls_addr = format!("tls/{listen_addr}");
    let checkpoints = Arc::new(InMemoryTopicCheckpoints::standard());
    let mut subscriber = within(
        App::begin()
            .test_identity(topic_identity(
                SUBSCRIBER_AID,
                &tls_addr,
                &EndpointRole::Receiver,
            ))
            .open(),
    )
    .await
    .expect("subscriber app starts");
    let mut reports = subscriber
        .external::<TopicReportProtocol>()
        .expect("reports");
    let cmd = subscriber.external::<TopicActorProtocol>().expect("cmd");
    let mut sink = subscriber.external::<TopicActorProtocol>().expect("sink");
    let owner = within(subscriber.actor(TopicOwner::default()))
        .await
        .expect("subscriber app starts");
    let service = subscriber
        .topics()
        .replayable_capability_service::<TopicOwner, TopicActorProtocol, _>(
            &owner,
            sink.recipient(),
            Some(actor_name("startup-sub")),
            Arc::clone(&checkpoints),
        )
        .expect("a valid actor name");
    let effect_actor = within(
        subscriber.actor(
            PureTopicActor {
                reports: reports.recipient(),
            }
            .stop_on_shutdown()
            .with_interpreter(move || service.clone()),
        ),
    )
    .await
    .expect("subscriber app starts");
    let subscriber = within(subscriber.ready())
        .await
        .expect("subscriber app starts");
    let target = calls::endpoint(&effect_actor)
        .expect("a single actor has an endpoint")
        .into_recipient();
    let publisher_node = start_topic_node(
        topic_identity(PUBLISHER_AID, &tls_addr, &EndpointRole::Caller)
            .with_discovery_epoch(DiscoveryEpoch::Fenced(NonZeroU64::MIN)),
        MailboxCapacity::default(),
    )
    .await;
    let orders = topic("effects/startup");
    let publisher = within(publisher_node.topics.publisher::<TopicOwner, OrderEvent>(
        &publisher_node.owner,
        orders.clone(),
        TopicPublisherConfig::replayable().with_actor_name(actor_name("startup-pub")),
    ))
    .await
    .expect("publisher opens");

    let first_subscription = subscribe_replayable(&cmd, &target, &mut reports, &orders).await;
    expect_matched(&publisher).await;
    assert_eq!(publish_order(&publisher, 40, "first").await.sequence, 0);
    let first = next_delivery(&mut sink).await;
    assert_eq!(first.subscription_id, first_subscription);
    assert_eq!(
        first.provenance,
        TopicSequenceProvenance::Initial { sequence: 0 }
    );
    assert_eq!(
        serde_json::from_slice::<OrderEvent>(&first.payload_json).expect("json"),
        OrderEvent {
            id: 40,
            label: "first".to_owned()
        }
    );
    assert!(checkpoints.is_empty());

    let committed = commit_first(&checkpoints, &first).await;
    assert_eq!(
        (committed.revision, committed.last_sequence),
        (NonZeroU64::MIN, 0)
    );
    assert_eq!(checkpoints.len(), 1);

    unsubscribe(&cmd, &target, &mut reports, first_subscription).await;
    wait_for_unmatched(&publisher).await;
    let second_subscription = subscribe_replayable(&cmd, &target, &mut reports, &orders).await;
    expect_matched(&publisher).await;
    assert_eq!(publish_order(&publisher, 41, "second").await.sequence, 1);
    let second = next_delivery(&mut sink).await;
    assert_eq!(second.subscription_id, second_subscription);
    // Without the checkpoint a new subscription's first delivery is `Initial`.
    assert_eq!(second.provenance, TopicSequenceProvenance::InOrder);

    within(publisher.close()).await.expect("publisher closes");
    within(publisher_node.app.shutdown())
        .await
        .expect("publisher app retires");
    within(subscriber.shutdown())
        .await
        .expect("subscriber app retires");
}
