//! Whitebox tests of the in-memory topic checkpoint store.

use core::num::{NonZeroU64, NonZeroUsize};

use super::{InMemoryTopicCheckpoints, InMemoryTopicCheckpointsConfig};
use crate::ports::topic::{
    ActorName, DeploymentId, DiscoveryEpoch, PublisherKey, RuntimeSessionId, ScopedActorId,
    TenantId, TopicCheckpoint, TopicCheckpointAdvance, TopicCheckpointError,
    TopicCheckpointExpectation, TopicCheckpointKey, TopicCheckpointPort, TopicCheckpointScope,
    TopicName,
};

const NODE_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CONTROLLER_AID: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const OTHER_NODE_AID: &str = "EGdhdGV3YXktMQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn assert_boundary_traits<T: Send + Sync + Unpin + 'static>() {}

#[test]
fn in_memory_checkpoint_types_are_send_sync_unpin() {
    assert_boundary_traits::<InMemoryTopicCheckpointsConfig>();
    assert_boundary_traits::<InMemoryTopicCheckpoints>();
}

fn sample_key(actor: &str, topic: &str, node: &str) -> TopicCheckpointKey {
    TopicCheckpointKey {
        deployment: DeploymentId::try_from(Box::from("prod")).expect("valid deployment"),
        tenant: TenantId::try_from(Box::from("tenant-a")).expect("valid tenant"),
        subscriber: ScopedActorId {
            controller: CONTROLLER_AID.parse().expect("valid controller AID"),
            name: ActorName::try_from(Box::from("consumer")).expect("valid subscriber"),
        },
        topic: TopicName::try_from(topic).expect("valid topic"),
        publisher: PublisherKey {
            node: node.parse().expect("valid node AID"),
            actor: ScopedActorId {
                controller: CONTROLLER_AID.parse().expect("valid controller AID"),
                name: ActorName::try_from(Box::from(actor)).expect("valid actor"),
            },
        },
    }
}

#[tokio::test]
async fn in_memory_checkpoints_enforce_cas_and_regression() {
    let store = InMemoryTopicCheckpoints::default();
    let key_a = sample_key("pub-a", "orders/created", NODE_AID);
    let rt1 = RuntimeSessionId::try_from(Box::from("rt-1")).expect("valid runtime");

    let missing = store
        .commit(
            TopicCheckpointExpectation::Revision(NonZeroU64::MIN),
            TopicCheckpointAdvance::new(key_a.clone(), DiscoveryEpoch::Volatile, rt1.clone(), 1)
                .expect("valid"),
        )
        .await;
    assert!(matches!(
        missing,
        Err(TopicCheckpointError::Conflict {
            expected: TopicCheckpointExpectation::Revision(rev),
            stored: None,
        }) if rev == NonZeroU64::MIN
    ));

    let cp1 = store
        .commit(
            TopicCheckpointExpectation::Initial,
            TopicCheckpointAdvance::new(key_a.clone(), DiscoveryEpoch::Volatile, rt1.clone(), 5)
                .expect("valid"),
        )
        .await
        .expect("initial commit succeeds");
    assert_eq!(cp1.revision.get(), 1);
    assert_eq!(store.load(&key_a).await.expect("load"), Some(cp1.clone()));

    let dup_init = store
        .commit(
            TopicCheckpointExpectation::Initial,
            TopicCheckpointAdvance::new(key_a.clone(), DiscoveryEpoch::Volatile, rt1.clone(), 6)
                .expect("valid"),
        )
        .await;
    assert!(matches!(
        dup_init,
        Err(TopicCheckpointError::Conflict {
            expected: TopicCheckpointExpectation::Initial,
            stored: Some(rev),
        }) if rev.get() == 1
    ));

    let eq_seq = store
        .commit(
            TopicCheckpointExpectation::Revision(cp1.revision),
            TopicCheckpointAdvance::new(key_a.clone(), DiscoveryEpoch::Volatile, rt1.clone(), 5)
                .expect("valid"),
        )
        .await;
    assert!(matches!(eq_seq, Err(TopicCheckpointError::Regression)));

    // Non-Initial revision mismatch returns Conflict even when sequence also regresses
    // (CAS checked FIRST, regression checked SECOND).
    let wrong_rev = NonZeroU64::new(2).expect("non-zero");
    let stale_rev_and_regressed = store
        .commit(
            TopicCheckpointExpectation::Revision(wrong_rev),
            TopicCheckpointAdvance::new(key_a, DiscoveryEpoch::Volatile, rt1, 4).expect("valid"),
        )
        .await;
    assert!(matches!(
        stale_rev_and_regressed,
        Err(TopicCheckpointError::Conflict {
            expected: TopicCheckpointExpectation::Revision(rev),
            stored: Some(stored_rev),
        }) if rev == wrong_rev && stored_rev == cp1.revision
    ));
}

#[tokio::test]
async fn in_memory_checkpoints_load_topic_isolates_every_scope_field() {
    let store = InMemoryTopicCheckpoints::default();
    let rt1 = RuntimeSessionId::try_from(Box::from("rt-1")).expect("valid runtime");
    let base = sample_key("pub-a", "orders/created", NODE_AID);

    let mut diff_deployment = base.clone();
    diff_deployment.deployment = DeploymentId::try_from(Box::from("staging")).expect("valid");
    let mut diff_tenant = base.clone();
    diff_tenant.tenant = TenantId::try_from(Box::from("tenant-b")).expect("valid");
    let mut diff_subscriber = base.clone();
    diff_subscriber.subscriber.name = ActorName::try_from(Box::from("other-sub")).expect("ok");
    let mut diff_topic = base.clone();
    diff_topic.topic = TopicName::try_from("orders/cancelled").expect("valid");

    for key in [
        base.clone(),
        diff_deployment,
        diff_tenant,
        diff_subscriber,
        diff_topic,
    ] {
        store
            .commit(
                TopicCheckpointExpectation::Initial,
                TopicCheckpointAdvance::new(key, DiscoveryEpoch::Volatile, rt1.clone(), 1)
                    .expect("valid"),
            )
            .await
            .expect("seed distinct scope entry");
    }

    let scope = TopicCheckpointScope {
        deployment: &base.deployment,
        tenant: &base.tenant,
        subscriber: &base.subscriber,
        topic: &base.topic,
    };
    let loaded = store
        .load_topic(scope, NonZeroUsize::new(10).expect("non-zero"))
        .await
        .expect("load_topic");
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].key, base);
}

#[tokio::test]
async fn in_memory_checkpoints_enforce_capacity_and_scope_limits() {
    let cap = NonZeroUsize::new(2).expect("non-zero");
    let store = InMemoryTopicCheckpoints::new(
        InMemoryTopicCheckpointsConfig::standard().with_max_entries(cap),
    );
    let key_a = sample_key("pub-a", "orders/created", NODE_AID);
    let key_b = sample_key("pub-b", "orders/created", OTHER_NODE_AID);
    let key_c = sample_key("pub-c", "orders/other", NODE_AID);
    let rt1 = RuntimeSessionId::try_from(Box::from("rt-1")).expect("valid runtime");

    let cp1 = store
        .commit(
            TopicCheckpointExpectation::Initial,
            TopicCheckpointAdvance::new(key_a.clone(), DiscoveryEpoch::Volatile, rt1.clone(), 5)
                .expect("valid"),
        )
        .await
        .expect("first key fits");
    let cp_b = store
        .commit(
            TopicCheckpointExpectation::Initial,
            TopicCheckpointAdvance::new(key_b.clone(), DiscoveryEpoch::Volatile, rt1.clone(), 1)
                .expect("valid"),
        )
        .await
        .expect("second key fits");
    assert_eq!(cp_b.revision.get(), 1);
    assert_eq!(store.len(), 2);
    assert!(!store.is_empty());

    // Existing key update at len == max_entries MUST succeed.
    let cp2 = store
        .commit(
            TopicCheckpointExpectation::Revision(cp1.revision),
            TopicCheckpointAdvance::new(key_a.clone(), DiscoveryEpoch::Volatile, rt1.clone(), 6)
                .expect("valid"),
        )
        .await
        .expect("existing key update succeeds at capacity");
    assert_eq!(cp2.revision.get(), 2);

    // New third key at len == max_entries MUST fail with CapacityExhausted.
    let overflow = store
        .commit(
            TopicCheckpointExpectation::Initial,
            TopicCheckpointAdvance::new(key_c, DiscoveryEpoch::Volatile, rt1, 1).expect("valid"),
        )
        .await;
    assert!(matches!(
        overflow,
        Err(TopicCheckpointError::CapacityExhausted)
    ));

    let scope = TopicCheckpointScope {
        deployment: &key_a.deployment,
        tenant: &key_a.tenant,
        subscriber: &key_a.subscriber,
        topic: &key_a.topic,
    };
    assert_eq!(
        store
            .load_topic(scope, NonZeroUsize::MIN)
            .await
            .expect("load_topic")
            .len(),
        1
    );
    assert_eq!(
        store
            .load_topic(scope, NonZeroUsize::new(10).expect("non-zero"))
            .await
            .expect("load_topic")
            .len(),
        2
    );
}

#[tokio::test]
async fn in_memory_checkpoints_report_revision_exhausted() {
    let store = InMemoryTopicCheckpoints::default();
    let key = sample_key("pub-a", "orders/created", NODE_AID);
    let rt1 = RuntimeSessionId::try_from(Box::from("rt-1")).expect("valid runtime");
    let max_rev = NonZeroU64::new(u64::MAX).expect("u64::MAX is non-zero");
    {
        let mut entries = store.entries.lock();
        entries.insert(
            key.clone(),
            TopicCheckpoint {
                key: key.clone(),
                epoch: DiscoveryEpoch::Volatile,
                publisher_runtime: rt1.clone(),
                last_sequence: 1,
                revision: max_rev,
            },
        );
    }
    let exhausted = store
        .commit(
            TopicCheckpointExpectation::Revision(max_rev),
            TopicCheckpointAdvance::new(key, DiscoveryEpoch::Volatile, rt1, 2).expect("valid"),
        )
        .await;
    assert!(matches!(
        exhausted,
        Err(TopicCheckpointError::RevisionExhausted)
    ));
}
