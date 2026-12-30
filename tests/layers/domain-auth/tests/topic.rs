use core::num::{NonZeroU64, NonZeroUsize};

use bombay_domain_auth::{
    ActorName, AuthorityTime, AuthorizationRefusal, BoundedTopicIngress, ConcreteSegmentError,
    DeploymentId, DiscoveryEpoch, MAX_RETIRED_RUNTIMES_PER_NODE, MAX_TOPIC_NAME_BYTES, NodeAid,
    OperationPermission, PrincipalAid, PublisherKey, RecycledIngressItem, RequestSequence,
    RuntimeSessionId, ScopedActorId, SequenceExhausted, SubscriberOverflowNotice,
    SubscriberOverflowPolicy, TenantId, TopicAuthorityRequest, TopicCheckpointRevisionState,
    TopicContract, TopicIngressPush, TopicIngressState, TopicName, TopicOperation,
    TopicProvenanceConfig, TopicProvenanceTracker, TopicPublicationBinding, TopicPublisherId,
    TopicSequenceProvenance,
};
use proptest::prelude::*;

const NODE_A: &str = "EGhvc3QtYQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_B: &str = "EGhvc3QtYgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_C: &str = "EGhvc3QtYwAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CONTROLLER_AID: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn assert_boundary_traits<T: Send + Sync + Unpin + 'static>() {}

fn aid_node(text: &str) -> NodeAid {
    text.parse().expect("valid node AID")
}

fn aid_principal(text: &str) -> PrincipalAid {
    text.parse().expect("valid principal AID")
}

fn runtime(name: &str) -> RuntimeSessionId {
    RuntimeSessionId::try_from(Box::from(name)).expect("valid runtime")
}

fn actor(name: &str) -> ScopedActorId {
    ScopedActorId {
        controller: aid_principal(CONTROLLER_AID),
        name: ActorName::try_from(Box::from(name)).expect("valid actor name"),
    }
}

fn publisher(node: &str, actor_name: &str, rt: &str) -> TopicPublisherId {
    let node_aid = aid_node(node);
    TopicPublisherId {
        principal: PrincipalAid::from(node_aid.clone()),
        node: node_aid,
        runtime: runtime(rt),
        actor: actor(actor_name),
    }
}

fn fenced(value: u64) -> DiscoveryEpoch {
    DiscoveryEpoch::Fenced(NonZeroU64::new(value).expect("non-zero epoch"))
}

fn observe_ok(
    tracker: &mut TopicProvenanceTracker,
    pub_id: &TopicPublisherId,
    epoch: DiscoveryEpoch,
    sequence: u64,
) -> TopicSequenceProvenance {
    tracker
        .observe(pub_id, epoch, sequence)
        .expect("sequence < u64::MAX")
}

#[test]
fn topic_domain_types_satisfy_boundary_and_ordering_traits() {
    assert_boundary_traits::<TopicName>();
    assert_boundary_traits::<TopicContract>();
    assert_boundary_traits::<SubscriberOverflowPolicy>();
    assert_boundary_traits::<SubscriberOverflowNotice>();
    assert_boundary_traits::<TopicOperation>();
    assert_boundary_traits::<PublisherKey>();
    assert_boundary_traits::<TopicPublisherId>();
    assert_boundary_traits::<TopicPublicationBinding>();
    assert_boundary_traits::<TopicAuthorityRequest>();
    assert_boundary_traits::<TopicSequenceProvenance>();
    assert_boundary_traits::<TopicCheckpointRevisionState>();
    assert_boundary_traits::<TopicProvenanceConfig>();
    assert_boundary_traits::<TopicProvenanceTracker>();
    assert_boundary_traits::<TopicIngressState>();
    assert_boundary_traits::<RecycledIngressItem<u64, u64>>();
    assert_boundary_traits::<TopicIngressPush<u64>>();
    assert_boundary_traits::<BoundedTopicIngress<u64>>();

    let d1 = DeploymentId::try_from(Box::from("alpha")).expect("valid deployment");
    let d2 = DeploymentId::try_from(Box::from("beta")).expect("valid deployment");
    assert!(d1 < d2);

    let refusal: AuthorizationRefusal = AuthorizationRefusal::Hosting;
    let copied = refusal;
    assert_eq!(refusal, copied);
}

#[test]
fn topic_name_accepts_valid_paths_and_enforces_length_bounds() {
    let valid = TopicName::try_from("orders/v1/created").expect("valid topic");
    assert_eq!(valid.as_str(), "orders/v1/created");
    assert_eq!(valid.as_ref(), "orders/v1/created");
    assert_eq!(valid.to_string(), "orders/v1/created");
    assert_eq!(
        TopicName::try_from(String::from("orders/v1/created")).expect("string"),
        valid
    );
    assert_eq!(
        TopicName::try_from(Box::<str>::from("orders/v1/created")).expect("box"),
        valid
    );
    assert_eq!(
        "orders/v1/created".parse::<TopicName>().expect("from_str"),
        valid
    );

    let at_limit = "a".repeat(MAX_TOPIC_NAME_BYTES);
    assert!(TopicName::try_from(at_limit.as_str()).is_ok());
    let over_limit = "a".repeat(MAX_TOPIC_NAME_BYTES + 1);
    assert_eq!(
        TopicName::try_from(over_limit.as_str()),
        Err(ConcreteSegmentError::TooLong)
    );
    assert_eq!(
        TopicName::try_from(over_limit.clone()),
        Err(ConcreteSegmentError::TooLong)
    );
    assert_eq!(
        TopicName::try_from(over_limit.into_boxed_str()),
        Err(ConcreteSegmentError::TooLong)
    );
}

#[test]
fn topic_name_rejects_empty_traversal_wildcard_and_reserved_segments() {
    for empty in ["", "/orders", "orders/", "orders//created"] {
        assert_eq!(
            TopicName::try_from(empty),
            Err(ConcreteSegmentError::EmptySegment)
        );
    }
    for traversal in [".", "..", "orders/./a", "orders/../a"] {
        assert_eq!(
            TopicName::try_from(traversal),
            Err(ConcreteSegmentError::TraversalSegment)
        );
    }
    for wildcard in ["*", "orders/*", "orders/**"] {
        assert_eq!(
            TopicName::try_from(wildcard),
            Err(ConcreteSegmentError::Wildcard)
        );
    }
    for reserved in ["@admin", "orders/@x", "a$b", "a?b", "a#b", "a\nb"] {
        assert_eq!(
            TopicName::try_from(reserved),
            Err(ConcreteSegmentError::ReservedCharacter)
        );
    }
}

#[test]
fn topic_operation_maps_to_least_privilege_permissions_and_presets() {
    assert_eq!(
        TopicOperation::Publish.permission(),
        OperationPermission::Publish
    );
    assert_eq!(
        TopicOperation::Subscribe.permission(),
        OperationPermission::Subscribe
    );
    let config = TopicProvenanceConfig::default();
    assert_eq!(config, TopicProvenanceConfig::standard());
    assert_eq!(config.max_tracked_publishers.get(), 256);
    assert_eq!(config.max_actors_per_node.get(), 16);
    assert_eq!(TopicContract::default(), TopicContract::Ephemeral);
    assert_eq!(
        SubscriberOverflowPolicy::default(),
        SubscriberOverflowPolicy::DropNewest
    );
    assert_eq!(
        TopicCheckpointRevisionState::default(),
        TopicCheckpointRevisionState::Initial
    );
}

#[test]
fn provenance_predicates_match_every_variant() {
    let cases = [
        (
            TopicSequenceProvenance::Initial { sequence: 0 },
            false,
            true,
        ),
        (TopicSequenceProvenance::InOrder, false, true),
        (
            TopicSequenceProvenance::Gap {
                expected: 1,
                observed: 3,
                missed: 2,
            },
            false,
            true,
        ),
        (
            TopicSequenceProvenance::Duplicate { sequence: 1 },
            false,
            false,
        ),
        (
            TopicSequenceProvenance::OutOfOrder {
                sequence: 2,
                highest: 3,
            },
            false,
            false,
        ),
        (
            TopicSequenceProvenance::StaleOrDuplicate {
                sequence: 0,
                highest: 64,
            },
            false,
            false,
        ),
        (
            TopicSequenceProvenance::EpochReset {
                previous: DiscoveryEpoch::Volatile,
                current: fenced(1),
                sequence: 0,
            },
            false,
            true,
        ),
        (
            TopicSequenceProvenance::SessionReset {
                previous_runtime: runtime("rt-1"),
                current_runtime: runtime("rt-2"),
                sequence: 0,
            },
            false,
            true,
        ),
        (
            TopicSequenceProvenance::StaleSession {
                observed_runtime: runtime("rt-1"),
                current_runtime: runtime("rt-2"),
            },
            true,
            false,
        ),
        (
            TopicSequenceProvenance::StaleEpoch {
                observed: DiscoveryEpoch::Volatile,
                current: fenced(1),
            },
            true,
            false,
        ),
        (
            TopicSequenceProvenance::EpochConflict {
                epoch: fenced(1),
                tracked_runtime: runtime("rt-1"),
                observed_runtime: runtime("rt-2"),
            },
            true,
            false,
        ),
    ];
    for (provenance, expected_rejected, expected_advances) in cases {
        assert_eq!(provenance.is_rejected(), expected_rejected);
        assert_eq!(provenance.advances_high_water(), expected_advances);
    }
}

#[test]
fn provenance_tracker_rejects_u64_max_and_tracks_initial_state() {
    let mut tracker = TopicProvenanceTracker::new(TopicProvenanceConfig::standard());
    assert!(tracker.is_empty());
    assert_eq!(tracker.len(), 0);
    assert_eq!(tracker.evicted_publishers(), 0);

    let pub1 = publisher(NODE_A, "orders", "rt-1");
    let key = pub1.key();
    assert_eq!(
        tracker.observe(&pub1, DiscoveryEpoch::Volatile, u64::MAX),
        Err(SequenceExhausted)
    );
    assert!(tracker.is_empty());

    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 10);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::Initial { sequence: 10 }
    );
    assert!(tracker.contains_publisher(&key));
    assert_eq!(
        tracker.checkpoint_revision(&key),
        Some(TopicCheckpointRevisionState::Initial)
    );
    assert_eq!(tracker.len(), 1);
    assert!(!tracker.is_empty());
}

#[test]
fn provenance_tracker_classifies_same_session_sequences() {
    let mut tracker = TopicProvenanceTracker::new(TopicProvenanceConfig::standard());
    let pub1 = publisher(NODE_A, "orders", "rt-1");
    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 10);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::Initial { sequence: 10 }
    );
    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 11);
    assert_eq!(provenance, TopicSequenceProvenance::InOrder);
    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 11);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::Duplicate { sequence: 11 }
    );
    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 14);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::Gap {
            expected: 12,
            observed: 14,
            missed: 2,
        }
    );
    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 12);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::OutOfOrder {
            sequence: 12,
            highest: 14,
        }
    );
    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 12);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::Duplicate { sequence: 12 }
    );
}

#[test]
fn missing_before_names_exactly_the_gap_observe_reports_and_changes_nothing() {
    let mut tracker = TopicProvenanceTracker::new(TopicProvenanceConfig::standard());
    let pub1 = publisher(NODE_A, "orders", "rt-1");
    let initial = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 4);
    assert_eq!(initial, TopicSequenceProvenance::Initial { sequence: 4 });

    for not_ahead in [0, 3, 4, 5] {
        assert_eq!(
            tracker.missing_before(&pub1, DiscoveryEpoch::Volatile, not_ahead),
            None,
            "sequence {not_ahead} skips nothing after 4"
        );
    }
    assert_eq!(
        tracker.missing_before(&pub1, DiscoveryEpoch::Volatile, 6),
        Some(5..6)
    );
    assert_eq!(
        tracker.missing_before(&pub1, DiscoveryEpoch::Volatile, u64::MAX),
        Some(5..u64::MAX)
    );

    // The peeks above changed nothing: the gap is still reported in full.
    assert_eq!(
        tracker.missing_before(&pub1, DiscoveryEpoch::Volatile, 10),
        Some(5..10)
    );
    let gap = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 10);
    assert_eq!(
        gap,
        TopicSequenceProvenance::Gap {
            expected: 5,
            observed: 10,
            missed: 5,
        }
    );
    assert_eq!(
        tracker.missing_before(&pub1, DiscoveryEpoch::Volatile, 11),
        None
    );
}

#[test]
fn missing_before_an_untracked_publisher_is_everything_from_its_first_sequence() {
    let mut tracker = TopicProvenanceTracker::new(TopicProvenanceConfig::standard());
    let pub1 = publisher(NODE_A, "orders", "rt-1");
    let issued = RequestSequence::default().issue();
    assert_eq!(issued, Ok(RequestSequence::FIRST));

    assert_eq!(
        tracker.missing_before(&pub1, DiscoveryEpoch::Volatile, RequestSequence::FIRST),
        None,
        "nothing precedes a session's first sequence"
    );
    assert_eq!(
        tracker.missing_before(&pub1, DiscoveryEpoch::Volatile, 3),
        Some(RequestSequence::FIRST..3)
    );
    assert!(tracker.is_empty(), "the peeks tracked nobody");

    // Observed in that order, the first is the initial one and the rest follow it.
    let observed: Vec<_> = (RequestSequence::FIRST..=3)
        .map(|sequence| observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, sequence))
        .collect();
    assert_eq!(
        observed,
        [
            TopicSequenceProvenance::Initial {
                sequence: RequestSequence::FIRST
            },
            TopicSequenceProvenance::InOrder,
            TopicSequenceProvenance::InOrder,
            TopicSequenceProvenance::InOrder,
        ]
    );
}

#[test]
fn missing_before_a_session_observe_resets_to_starts_at_its_first_sequence() {
    let mut tracker = TopicProvenanceTracker::new(TopicProvenanceConfig::standard());
    let pub1 = publisher(NODE_A, "orders", "rt-1");
    let restarted = publisher(NODE_A, "orders", "rt-2");
    let initial = observe_ok(&mut tracker, &pub1, fenced(2), 7);
    assert_eq!(initial, TopicSequenceProvenance::Initial { sequence: 7 });

    // A higher epoch resets the track, whichever runtime carries it.
    for accepted in [&pub1, &restarted] {
        assert_eq!(
            tracker.missing_before(accepted, fenced(3), 2),
            Some(RequestSequence::FIRST..2)
        );
    }
    // A lower epoch, and another runtime claiming the tracked fenced epoch,
    // are rejected: nothing of theirs is missing.
    assert_eq!(tracker.missing_before(&pub1, fenced(1), 9), None);
    assert_eq!(tracker.missing_before(&restarted, fenced(2), 9), None);

    let mut volatile = TopicProvenanceTracker::new(TopicProvenanceConfig::standard());
    let initial = observe_ok(&mut volatile, &pub1, DiscoveryEpoch::Volatile, 7);
    assert_eq!(initial, TopicSequenceProvenance::Initial { sequence: 7 });
    assert_eq!(
        volatile.missing_before(&restarted, DiscoveryEpoch::Volatile, 2),
        Some(RequestSequence::FIRST..2),
        "a fresh volatile runtime restarts the session"
    );
    assert_eq!(
        volatile.missing_before(&restarted, DiscoveryEpoch::Volatile, RequestSequence::FIRST),
        None
    );
    let reset = observe_ok(&mut volatile, &restarted, DiscoveryEpoch::Volatile, 2);
    assert_eq!(
        reset,
        TopicSequenceProvenance::SessionReset {
            previous_runtime: runtime("rt-1"),
            current_runtime: runtime("rt-2"),
            sequence: 2,
        }
    );
    // The runtime the reset retired is rejected from then on.
    assert_eq!(
        volatile.missing_before(&pub1, DiscoveryEpoch::Volatile, 20),
        None
    );
    // Another node's publisher of the same name is its own, untracked one.
    assert_eq!(
        volatile.missing_before(
            &publisher(NODE_B, "orders", "rt-1"),
            DiscoveryEpoch::Volatile,
            10
        ),
        Some(RequestSequence::FIRST..10)
    );
}

#[test]
fn displaced_volatile_session_tracks_its_own_gap_resumes_in_order_and_retires_when_replaced() {
    let mut tracker = TopicProvenanceTracker::new(TopicProvenanceConfig::standard());
    let rt1 = publisher(NODE_A, "orders", "rt-1");
    let rt2 = publisher(NODE_A, "orders", "rt-2");
    let rt3 = publisher(NODE_A, "orders", "rt-3");

    assert_eq!(
        observe_ok(&mut tracker, &rt1, DiscoveryEpoch::Volatile, 5),
        TopicSequenceProvenance::Initial { sequence: 5 }
    );
    assert_eq!(
        observe_ok(&mut tracker, &rt2, DiscoveryEpoch::Volatile, 10),
        TopicSequenceProvenance::SessionReset {
            previous_runtime: runtime("rt-1"),
            current_runtime: runtime("rt-2"),
            sequence: 10,
        }
    );
    assert_eq!(
        tracker.missing_before(&rt1, DiscoveryEpoch::Volatile, 8),
        Some(6..8)
    );
    assert_eq!(
        observe_ok(&mut tracker, &rt1, DiscoveryEpoch::Volatile, 6),
        TopicSequenceProvenance::InOrder
    );
    assert_eq!(
        observe_ok(&mut tracker, &rt3, DiscoveryEpoch::Volatile, 20),
        TopicSequenceProvenance::SessionReset {
            previous_runtime: runtime("rt-1"),
            current_runtime: runtime("rt-3"),
            sequence: 20,
        }
    );
    assert_eq!(
        observe_ok(&mut tracker, &rt2, DiscoveryEpoch::Volatile, 11),
        TopicSequenceProvenance::StaleSession {
            observed_runtime: runtime("rt-2"),
            current_runtime: runtime("rt-3"),
        }
    );
}

#[test]
fn a_session_is_its_coordinates_and_not_the_authority_one_publication_carries() {
    let session = TopicPublicationBinding {
        deployment: DeploymentId::try_from(Box::from("prod")).expect("valid deployment"),
        tenant: TenantId::try_from(Box::from("tenant-a")).expect("valid tenant"),
        topic: TopicName::try_from("events/orders").expect("valid topic"),
        contract: TopicContract::ReplayableHistory,
        schema_version: NonZeroU64::MIN,
        publisher: publisher(NODE_A, "orders", "rt-1"),
        epoch: fenced(2),
        sequence: 4,
        grant_issuer: aid_principal(CONTROLLER_AID),
        authority_revision: 3,
        expires_at: AuthorityTime(900),
    };
    let renewed = TopicPublicationBinding {
        sequence: 9,
        grant_issuer: PrincipalAid::from(aid_node(NODE_B)),
        authority_revision: 4,
        expires_at: AuthorityTime(1_800),
        ..session.clone()
    };
    assert!(session.same_session(&session));
    assert!(session.same_session(&renewed));
    assert!(renewed.same_session(&session));

    let others = [
        TopicPublicationBinding {
            deployment: DeploymentId::try_from(Box::from("staging")).expect("valid deployment"),
            ..session.clone()
        },
        TopicPublicationBinding {
            tenant: TenantId::try_from(Box::from("tenant-b")).expect("valid tenant"),
            ..session.clone()
        },
        TopicPublicationBinding {
            topic: TopicName::try_from("events/refunds").expect("valid topic"),
            ..session.clone()
        },
        TopicPublicationBinding {
            contract: TopicContract::Ephemeral,
            ..session.clone()
        },
        TopicPublicationBinding {
            schema_version: NonZeroU64::new(2).expect("non-zero schema version"),
            ..session.clone()
        },
        TopicPublicationBinding {
            publisher: publisher(NODE_A, "orders", "rt-2"),
            ..session.clone()
        },
        TopicPublicationBinding {
            publisher: publisher(NODE_B, "orders", "rt-1"),
            ..session.clone()
        },
        TopicPublicationBinding {
            publisher: publisher(NODE_A, "refunds", "rt-1"),
            ..session.clone()
        },
        TopicPublicationBinding {
            publisher: TopicPublisherId {
                principal: aid_principal(CONTROLLER_AID),
                ..session.publisher.clone()
            },
            ..session.clone()
        },
        TopicPublicationBinding {
            epoch: fenced(3),
            ..session.clone()
        },
    ];
    for other in &others {
        assert!(!session.same_session(other), "{other:?} is another session");
    }
}

#[test]
fn frames_observed_in_the_order_missing_before_names_are_each_in_order() {
    let mut tracker = TopicProvenanceTracker::new(TopicProvenanceConfig::standard());
    let pub1 = publisher(NODE_A, "orders", "rt-1");
    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 4);
    assert_eq!(provenance, TopicSequenceProvenance::Initial { sequence: 4 });
    let missing = tracker
        .missing_before(&pub1, DiscoveryEpoch::Volatile, 10)
        .expect("sequences 5..10 are missing before 10");
    assert_eq!(missing, 5..10);

    for sequence in missing.chain(core::iter::once(10)) {
        let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, sequence);
        assert_eq!(provenance, TopicSequenceProvenance::InOrder);
        assert!(provenance.advances_high_water());
    }
}

#[test]
fn provenance_tracker_enforces_64_bit_window_boundaries() {
    let mut tracker = TopicProvenanceTracker::new(TopicProvenanceConfig::standard());
    let pub1 = publisher(NODE_A, "orders", "rt-1");

    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 14);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::Initial { sequence: 14 }
    );
    // Exact 64-sequence window boundary (offset 63 inside, 64 outside).
    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 77);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::Gap {
            expected: 15,
            observed: 77,
            missed: 62,
        }
    );
    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 14);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::Duplicate { sequence: 14 }
    );
    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 13);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::StaleOrDuplicate {
            sequence: 13,
            highest: 77,
        }
    );
    // Shift >= 64 resets bitmap to only bit 0.
    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 141);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::Gap {
            expected: 78,
            observed: 141,
            missed: 63,
        }
    );
    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 78);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::OutOfOrder {
            sequence: 78,
            highest: 141,
        }
    );
    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 77);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::StaleOrDuplicate {
            sequence: 77,
            highest: 141,
        }
    );
}

#[test]
fn provenance_tracker_classifies_sessions_epochs_and_fenced_conflicts() {
    let mut tracker = TopicProvenanceTracker::new(TopicProvenanceConfig::standard());
    let pub1 = publisher(NODE_A, "orders", "rt-1");
    let pub2 = publisher(NODE_A, "orders", "rt-2");
    let key = pub1.key();

    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 1);
    assert_eq!(provenance, TopicSequenceProvenance::Initial { sequence: 1 });
    let provenance = observe_ok(&mut tracker, &pub2, DiscoveryEpoch::Volatile, 0);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::SessionReset {
            previous_runtime: runtime("rt-1"),
            current_runtime: runtime("rt-2"),
            sequence: 0,
        }
    );
    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 999);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::StaleSession {
            observed_runtime: runtime("rt-1"),
            current_runtime: runtime("rt-2"),
        }
    );

    let rev = NonZeroU64::new(7).expect("non-zero");
    tracker.set_checkpoint_revision(&key, TopicCheckpointRevisionState::Known(rev));
    let provenance = observe_ok(&mut tracker, &pub1, fenced(1), 5);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::EpochReset {
            previous: DiscoveryEpoch::Volatile,
            current: fenced(1),
            sequence: 5,
        }
    );
    assert_eq!(
        tracker.checkpoint_revision(&key),
        Some(TopicCheckpointRevisionState::Known(rev))
    );
    let provenance = observe_ok(&mut tracker, &pub1, DiscoveryEpoch::Volatile, 100);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::StaleEpoch {
            observed: DiscoveryEpoch::Volatile,
            current: fenced(1),
        }
    );
    let provenance = observe_ok(&mut tracker, &pub2, fenced(1), 6);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::EpochConflict {
            epoch: fenced(1),
            tracked_runtime: runtime("rt-1"),
            observed_runtime: runtime("rt-2"),
        }
    );
}

#[test]
fn provenance_tracker_retired_runtimes_fifo_is_bounded() {
    let mut tracker = TopicProvenanceTracker::new(TopicProvenanceConfig::standard());
    let first = publisher(NODE_A, "orders", "rt-0");
    let provenance = observe_ok(&mut tracker, &first, DiscoveryEpoch::Volatile, 1);
    assert_eq!(provenance, TopicSequenceProvenance::Initial { sequence: 1 });
    for idx in 1..=MAX_RETIRED_RUNTIMES_PER_NODE {
        let next = publisher(NODE_A, "orders", &format!("rt-{idx}"));
        let provenance = observe_ok(&mut tracker, &next, DiscoveryEpoch::Volatile, 1);
        assert!(matches!(
            provenance,
            TopicSequenceProvenance::SessionReset { .. }
        ));
    }
    let provenance = observe_ok(&mut tracker, &first, DiscoveryEpoch::Volatile, 2);
    assert!(matches!(
        provenance,
        TopicSequenceProvenance::StaleSession { .. }
    ));
    let overflow = publisher(
        NODE_A,
        "orders",
        &format!("rt-{}", MAX_RETIRED_RUNTIMES_PER_NODE + 1),
    );
    let provenance = observe_ok(&mut tracker, &overflow, DiscoveryEpoch::Volatile, 1);
    assert!(matches!(
        provenance,
        TopicSequenceProvenance::SessionReset { .. }
    ));
    let provenance = observe_ok(&mut tracker, &first, DiscoveryEpoch::Volatile, 1);
    assert!(matches!(
        provenance,
        TopicSequenceProvenance::SessionReset { .. }
    ));
}

#[test]
fn provenance_tracker_enforces_per_node_sybil_cap_and_no_replay_pinning() {
    let config = TopicProvenanceConfig {
        max_tracked_publishers: NonZeroUsize::new(3).expect("non-zero"),
        max_actors_per_node: NonZeroUsize::new(2).expect("non-zero"),
    };
    let mut tracker = TopicProvenanceTracker::new(config);

    let honest = publisher(NODE_A, "honest", "rt-h");
    let atk1 = publisher(NODE_B, "atk-1", "rt-1");
    let atk2 = publisher(NODE_B, "atk-2", "rt-2");
    let atk3 = publisher(NODE_B, "atk-3", "rt-3");

    drop(observe_ok(
        &mut tracker,
        &honest,
        DiscoveryEpoch::Volatile,
        10,
    ));
    drop(observe_ok(&mut tracker, &atk1, DiscoveryEpoch::Volatile, 1));
    drop(observe_ok(&mut tracker, &atk2, DiscoveryEpoch::Volatile, 1));
    drop(observe_ok(&mut tracker, &atk3, DiscoveryEpoch::Volatile, 1));
    assert!(tracker.contains_publisher(&honest.key()));
    assert!(!tracker.contains_publisher(&atk1.key()));
    assert_eq!(tracker.evicted_publishers(), 1);

    // Duplicate replay MUST NOT pin `honest` in LRU.
    let provenance = observe_ok(&mut tracker, &honest, DiscoveryEpoch::Volatile, 10);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::Duplicate { sequence: 10 }
    );
    let peer_c = publisher(NODE_C, "peer-c", "rt-c");
    drop(observe_ok(
        &mut tracker,
        &peer_c,
        DiscoveryEpoch::Volatile,
        1,
    ));
    assert!(!tracker.contains_publisher(&honest.key()));
    assert!(tracker.contains_publisher(&peer_c.key()));
    assert_eq!(tracker.evicted_publishers(), 2);

    // Fresh OutOfOrder DOES touch LRU recency.
    drop(observe_ok(&mut tracker, &atk2, DiscoveryEpoch::Volatile, 5));
    drop(observe_ok(&mut tracker, &atk3, DiscoveryEpoch::Volatile, 5));
    drop(observe_ok(
        &mut tracker,
        &peer_c,
        DiscoveryEpoch::Volatile,
        2,
    ));
    let provenance = observe_ok(&mut tracker, &atk2, DiscoveryEpoch::Volatile, 3);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::OutOfOrder {
            sequence: 3,
            highest: 5,
        }
    );
    let honest2 = publisher(NODE_A, "honest-2", "rt-h2");
    drop(observe_ok(
        &mut tracker,
        &honest2,
        DiscoveryEpoch::Volatile,
        1,
    ));
    assert!(tracker.contains_publisher(&atk2.key()));
    assert!(!tracker.contains_publisher(&atk3.key()));
}

#[test]
fn seed_checkpoint_initializes_seen_bitmap_for_duplicates_and_gaps() {
    let mut tracker = TopicProvenanceTracker::new(TopicProvenanceConfig::standard());
    let pub1 = publisher(NODE_A, "orders", "rt-1");
    let key = pub1.key();
    let rev1 = NonZeroU64::new(1).expect("non-zero");

    assert_eq!(
        tracker.seed_checkpoint(
            key.clone(),
            fenced(2),
            runtime("rt-1"),
            u64::MAX,
            TopicCheckpointRevisionState::Known(rev1),
        ),
        Err(SequenceExhausted)
    );
    tracker
        .seed_checkpoint(
            key,
            fenced(2),
            runtime("rt-1"),
            10,
            TopicCheckpointRevisionState::Known(rev1),
        )
        .expect("seed succeeds");
    let provenance = observe_ok(&mut tracker, &pub1, fenced(2), 10);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::Duplicate { sequence: 10 }
    );
    let provenance = observe_ok(&mut tracker, &pub1, fenced(2), 5);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::Duplicate { sequence: 5 }
    );
    let provenance = observe_ok(&mut tracker, &pub1, fenced(2), 13);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::Gap {
            expected: 11,
            observed: 13,
            missed: 2,
        }
    );
    let provenance = observe_ok(&mut tracker, &pub1, fenced(2), 11);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::OutOfOrder {
            sequence: 11,
            highest: 13,
        }
    );
}

#[test]
fn seed_checkpoint_equal_sequence_preserves_unseen_window_holes() {
    let mut tracker = TopicProvenanceTracker::new(TopicProvenanceConfig::standard());
    let rev1 = NonZeroU64::new(1).expect("non-zero");
    let gap_pub = publisher(NODE_C, "hole", "rt-h");
    let gap_key = gap_pub.key();
    let provenance = observe_ok(&mut tracker, &gap_pub, fenced(1), 10);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::Initial { sequence: 10 }
    );
    let provenance = observe_ok(&mut tracker, &gap_pub, fenced(1), 12);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::Gap {
            expected: 11,
            observed: 12,
            missed: 1,
        }
    );
    tracker
        .seed_checkpoint(
            gap_key,
            fenced(1),
            runtime("rt-h"),
            12,
            TopicCheckpointRevisionState::Known(rev1),
        )
        .expect("equal-sequence seed preserves bitmap");
    let provenance = observe_ok(&mut tracker, &gap_pub, fenced(1), 11);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::OutOfOrder {
            sequence: 11,
            highest: 12,
        }
    );
}

#[test]
fn seed_checkpoint_guards_fenced_monotonicity_and_advances_higher_state() {
    let mut tracker = TopicProvenanceTracker::new(TopicProvenanceConfig::standard());
    let pub1 = publisher(NODE_A, "orders", "rt-1");
    let pub2 = publisher(NODE_A, "orders", "rt-2");
    let key = pub1.key();
    let rev1 = NonZeroU64::new(1).expect("non-zero");
    let rev2 = NonZeroU64::new(2).expect("non-zero");
    let rev3 = NonZeroU64::new(3).expect("non-zero");

    tracker
        .seed_checkpoint(
            key.clone(),
            fenced(2),
            runtime("rt-1"),
            13,
            TopicCheckpointRevisionState::Known(rev1),
        )
        .expect("initial seed");
    tracker
        .seed_checkpoint(
            key.clone(),
            fenced(1),
            runtime("rt-1"),
            999,
            TopicCheckpointRevisionState::Known(rev2),
        )
        .expect("lower epoch seed");
    assert_eq!(
        tracker.checkpoint_revision(&key),
        Some(TopicCheckpointRevisionState::Known(rev2))
    );
    tracker
        .seed_checkpoint(
            key.clone(),
            fenced(2),
            runtime("rt-2"),
            50,
            TopicCheckpointRevisionState::UncertainReloadRequired,
        )
        .expect("fenced conflict seed");
    let provenance = observe_ok(&mut tracker, &pub2, fenced(2), 51);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::EpochConflict {
            epoch: fenced(2),
            tracked_runtime: runtime("rt-1"),
            observed_runtime: runtime("rt-2"),
        }
    );
    tracker
        .seed_checkpoint(
            key.clone(),
            fenced(2),
            runtime("rt-1"),
            20,
            TopicCheckpointRevisionState::Known(rev3),
        )
        .expect("higher seq");
    let provenance = observe_ok(&mut tracker, &pub1, fenced(2), 21);
    assert_eq!(provenance, TopicSequenceProvenance::InOrder);
    tracker
        .seed_checkpoint(
            key,
            fenced(3),
            runtime("rt-2"),
            0,
            TopicCheckpointRevisionState::Known(rev3),
        )
        .expect("higher epoch");
    let provenance = observe_ok(&mut tracker, &pub2, fenced(3), 1);
    assert_eq!(provenance, TopicSequenceProvenance::InOrder);
}

#[test]
fn seed_checkpoint_respects_volatile_retired_runtimes() {
    let mut tracker = TopicProvenanceTracker::new(TopicProvenanceConfig::standard());
    let rev1 = NonZeroU64::new(1).expect("non-zero");
    let rev2 = NonZeroU64::new(2).expect("non-zero");
    let vpub1 = publisher(NODE_B, "vol", "vrt-1");
    let vpub2 = publisher(NODE_B, "vol", "vrt-2");
    let vkey = vpub1.key();

    drop(observe_ok(
        &mut tracker,
        &vpub1,
        DiscoveryEpoch::Volatile,
        5,
    ));
    drop(observe_ok(
        &mut tracker,
        &vpub2,
        DiscoveryEpoch::Volatile,
        1,
    ));
    tracker
        .seed_checkpoint(
            vkey.clone(),
            DiscoveryEpoch::Volatile,
            runtime("vrt-1"),
            100,
            TopicCheckpointRevisionState::Known(rev1),
        )
        .expect("retired vol seed");
    let provenance = observe_ok(&mut tracker, &vpub2, DiscoveryEpoch::Volatile, 2);
    assert_eq!(provenance, TopicSequenceProvenance::InOrder);
    tracker
        .seed_checkpoint(
            vkey,
            DiscoveryEpoch::Volatile,
            runtime("vrt-3"),
            4,
            TopicCheckpointRevisionState::Known(rev2),
        )
        .expect("fresh vol seed");
    let provenance = observe_ok(&mut tracker, &vpub2, DiscoveryEpoch::Volatile, 3);
    assert_eq!(
        provenance,
        TopicSequenceProvenance::StaleSession {
            observed_runtime: runtime("vrt-2"),
            current_runtime: runtime("vrt-3"),
        }
    );
}

#[test]
fn bounded_topic_ingress_tracks_capacity_policy_len_and_emptiness() {
    let cap = NonZeroUsize::new(2).expect("non-zero");
    let mut ingress = BoundedTopicIngress::new(cap, SubscriberOverflowPolicy::DropNewest);
    assert_eq!(ingress.capacity(), cap);
    assert_eq!(ingress.policy(), SubscriberOverflowPolicy::DropNewest);
    assert_eq!(ingress.state(), TopicIngressState::Active);
    assert!(ingress.is_empty());
    assert_eq!(ingress.len(), 0);
    assert_eq!(ingress.push(1_u64), TopicIngressPush::Admitted);
    assert!(!ingress.is_empty());
    assert_eq!(ingress.len(), 1);
    assert_eq!(ingress.push(2_u64), TopicIngressPush::Admitted);
    assert_eq!(ingress.len(), 2);
}

#[test]
fn bounded_topic_ingress_drop_newest_policy() {
    let cap = NonZeroUsize::new(2).expect("non-zero");
    let mut newest = BoundedTopicIngress::new(cap, SubscriberOverflowPolicy::DropNewest);
    assert_eq!(newest.take_overflow_notice(), None);
    assert_eq!(newest.push(1_u64), TopicIngressPush::Admitted);
    assert_eq!(newest.push(2_u64), TopicIngressPush::Admitted);
    assert_eq!(
        newest.push(3_u64),
        TopicIngressPush::DroppedNewest { dropped_total: 1 }
    );
    assert_eq!(
        newest.evict_oldest_and_replace(|old| RecycledIngressItem {
            admitted: 4,
            evicted: old,
        }),
        TopicIngressPush::DroppedNewest { dropped_total: 2 }
    );
    assert_eq!(
        newest.take_overflow_notice(),
        Some(SubscriberOverflowNotice {
            policy: SubscriberOverflowPolicy::DropNewest,
            dropped_count: 2,
        })
    );
    assert_eq!(newest.take_overflow_notice(), None);
    assert_eq!(newest.pop(), Some(1));
    assert_eq!(newest.pop(), Some(2));
    assert_eq!(newest.pop(), None);
}

#[test]
fn bounded_topic_ingress_drop_oldest_policy_and_permit_recycling() {
    let cap = NonZeroUsize::new(2).expect("non-zero");
    let mut oldest = BoundedTopicIngress::new(cap, SubscriberOverflowPolicy::DropOldest);
    assert_eq!(
        oldest.evict_oldest_and_replace(|old: u64| RecycledIngressItem {
            admitted: 99,
            evicted: old,
        }),
        TopicIngressPush::DroppedNewest { dropped_total: 1 }
    );
    assert_eq!(oldest.push(10), TopicIngressPush::Admitted);
    assert_eq!(oldest.push(20), TopicIngressPush::Admitted);
    assert_eq!(
        oldest.push(30),
        TopicIngressPush::EvictedOldest {
            evicted: 10,
            dropped_total: 2,
        }
    );
    assert_eq!(
        oldest.evict_oldest_and_replace(|old| RecycledIngressItem {
            admitted: 40,
            evicted: old,
        }),
        TopicIngressPush::EvictedOldest {
            evicted: 20,
            dropped_total: 3,
        }
    );
    assert_eq!(
        oldest.take_overflow_notice(),
        Some(SubscriberOverflowNotice {
            policy: SubscriberOverflowPolicy::DropOldest,
            dropped_count: 3,
        })
    );
    assert_eq!(
        oldest.push(50),
        TopicIngressPush::EvictedOldest {
            evicted: 30,
            dropped_total: 4,
        }
    );
    assert_eq!(
        oldest.take_overflow_notice(),
        Some(SubscriberOverflowNotice {
            policy: SubscriberOverflowPolicy::DropOldest,
            dropped_count: 1,
        })
    );
    assert_eq!(oldest.pop(), Some(40));
    assert_eq!(oldest.pop(), Some(50));
}

#[test]
fn bounded_topic_ingress_fail_subscription_policy() {
    let cap = NonZeroUsize::new(2).expect("non-zero");
    let mut fail = BoundedTopicIngress::new(cap, SubscriberOverflowPolicy::FailSubscription);
    assert_eq!(fail.push(100), TopicIngressPush::Admitted);
    assert_eq!(fail.push(200), TopicIngressPush::Admitted);
    assert_eq!(
        fail.push(300),
        TopicIngressPush::TrippedOverflow {
            dropped_total: 1,
            drained: vec![100, 200],
        }
    );
    assert_eq!(fail.state(), TopicIngressState::Overflowed { dropped: 1 });
    assert!(fail.is_empty());
    assert_eq!(
        fail.push(400),
        TopicIngressPush::RejectedTerminal(TopicIngressState::Overflowed { dropped: 1 })
    );
    assert_eq!(
        fail.record_overflow::<u64>(),
        TopicIngressPush::RejectedTerminal(TopicIngressState::Overflowed { dropped: 1 })
    );
    assert_eq!(
        fail.evict_oldest_and_replace(|old| RecycledIngressItem {
            admitted: 500,
            evicted: old,
        }),
        TopicIngressPush::RejectedTerminal(TopicIngressState::Overflowed { dropped: 1 })
    );
}

#[test]
fn bounded_topic_ingress_terminal_latching_drains_and_ignores_active() {
    let cap = NonZeroUsize::new(2).expect("non-zero");
    let mut term = BoundedTopicIngress::new(cap, SubscriberOverflowPolicy::DropNewest);
    assert_eq!(term.push(7_u64), TopicIngressPush::Admitted);
    assert_eq!(term.terminate(TopicIngressState::Active), Vec::<u64>::new());
    assert_eq!(term.state(), TopicIngressState::Active);
    let drained = term.terminate(TopicIngressState::Revoked(AuthorizationRefusal::Hosting));
    assert_eq!(drained, vec![7]);
    assert_eq!(term.terminate(TopicIngressState::Closed), Vec::<u64>::new());
    assert_eq!(
        term.state(),
        TopicIngressState::Revoked(AuthorizationRefusal::Hosting)
    );
    assert_eq!(
        term.push(8),
        TopicIngressPush::RejectedTerminal(TopicIngressState::Revoked(
            AuthorizationRefusal::Hosting
        ))
    );
}

#[derive(Clone, Debug)]
enum TrackerOp {
    Observe {
        node_idx: u8,
        actor_idx: u8,
        rt_idx: u8,
        epoch_kind: u8,
        sequence: u64,
    },
    Seed {
        node_idx: u8,
        actor_idx: u8,
        rt_idx: u8,
        epoch_kind: u8,
        sequence: u64,
        rev: u64,
    },
}

fn tracker_op_strategy() -> impl Strategy<Value = TrackerOp> {
    prop_oneof![
        (0_u8..3, 0_u8..4, 0_u8..4, 0_u8..3, 0_u64..150).prop_map(
            |(node_idx, actor_idx, rt_idx, epoch_kind, sequence)| TrackerOp::Observe {
                node_idx,
                actor_idx,
                rt_idx,
                epoch_kind,
                sequence,
            }
        ),
        (0_u8..3, 0_u8..4, 0_u8..4, 0_u8..3, 0_u64..150, 1_u64..10).prop_map(
            |(node_idx, actor_idx, rt_idx, epoch_kind, sequence, rev)| TrackerOp::Seed {
                node_idx,
                actor_idx,
                rt_idx,
                epoch_kind,
                sequence,
                rev,
            }
        ),
    ]
}

fn node_for(idx: u8) -> &'static str {
    match idx % 3 {
        0 => NODE_A,
        1 => NODE_B,
        _ => NODE_C,
    }
}

fn epoch_for(kind: u8) -> DiscoveryEpoch {
    match kind % 3 {
        0 => DiscoveryEpoch::Volatile,
        1 => fenced(1),
        _ => fenced(2),
    }
}

#[derive(Clone, Debug)]
enum IngressOp {
    Push(u32),
    Recycle(u32),
    RecordOverflow,
    Pop,
    TakeNotice,
    Terminate(u8),
}

fn ingress_op_strategy() -> impl Strategy<Value = IngressOp> {
    prop_oneof![
        any::<u32>().prop_map(IngressOp::Push),
        any::<u32>().prop_map(IngressOp::Recycle),
        Just(IngressOp::RecordOverflow),
        Just(IngressOp::Pop),
        Just(IngressOp::TakeNotice),
        (0_u8..4).prop_map(IngressOp::Terminate),
    ]
}

proptest! {
    #[test]
    fn provenance_tracker_fsm_preserves_bounds_and_dedup_invariants(
        max_global in 1_usize..6,
        max_per_node in 1_usize..4,
        ops in prop::collection::vec(tracker_op_strategy(), 1..80),
    ) {
        let config = TopicProvenanceConfig {
            max_tracked_publishers: NonZeroUsize::new(max_global).expect("non-zero"),
            max_actors_per_node: NonZeroUsize::new(max_per_node).expect("non-zero"),
        };
        let mut tracker = TopicProvenanceTracker::new(config);
        for op in ops {
            match op {
                TrackerOp::Observe {
                    node_idx,
                    actor_idx,
                    rt_idx,
                    epoch_kind,
                    sequence,
                } => {
                    let pub_id = publisher(
                        node_for(node_idx),
                        &format!("a-{actor_idx}"),
                        &format!("rt-{rt_idx}"),
                    );
                    let epoch = epoch_for(epoch_kind);
                    let evicted_before = tracker.evicted_publishers();
                    let prov = tracker
                        .observe(&pub_id, epoch, sequence)
                        .expect("sequence < u64::MAX");
                    prop_assert!(!(prov.is_rejected() && prov.advances_high_water()));
                    if prov.is_rejected() {
                        prop_assert_eq!(tracker.evicted_publishers(), evicted_before);
                    }
                    if prov.advances_high_water()
                        || matches!(prov, TopicSequenceProvenance::OutOfOrder { .. })
                    {
                        let repeat = tracker
                            .observe(&pub_id, epoch, sequence)
                            .expect("repeat valid");
                        prop_assert_eq!(repeat, TopicSequenceProvenance::Duplicate { sequence });
                    }
                }
                TrackerOp::Seed {
                    node_idx,
                    actor_idx,
                    rt_idx,
                    epoch_kind,
                    sequence,
                    rev,
                } => {
                    let pub_id = publisher(
                        node_for(node_idx),
                        &format!("a-{actor_idx}"),
                        &format!("rt-{rt_idx}"),
                    );
                    let key = pub_id.key();
                    let rev_state = TopicCheckpointRevisionState::Known(
                        NonZeroU64::new(rev).expect("non-zero"),
                    );
                    tracker
                        .seed_checkpoint(
                            key.clone(),
                            epoch_for(epoch_kind),
                            pub_id.runtime,
                            sequence,
                            rev_state,
                        )
                        .expect("sequence < u64::MAX");
                    prop_assert_eq!(tracker.checkpoint_revision(&key), Some(rev_state));
                }
            }
            prop_assert!(tracker.len() <= max_global);
            let effective_per_node = max_per_node.min(max_global);
            for node_idx in 0_u8..3 {
                let tracked_for_node = (0_u8..4)
                    .filter(|actor_idx| {
                        let key = PublisherKey {
                            node: aid_node(node_for(node_idx)),
                            actor: actor(&format!("a-{actor_idx}")),
                        };
                        tracker.contains_publisher(&key)
                    })
                    .count();
                prop_assert!(tracked_for_node <= effective_per_node);
            }
        }
    }

    #[test]
    fn bounded_topic_ingress_fsm_never_exceeds_capacity_or_revives_terminal(
        capacity in 1_usize..8,
        policy_idx in 0_u8..3,
        ops in prop::collection::vec(ingress_op_strategy(), 1..80),
    ) {
        let policy = match policy_idx {
            0 => SubscriberOverflowPolicy::DropNewest,
            1 => SubscriberOverflowPolicy::DropOldest,
            _ => SubscriberOverflowPolicy::FailSubscription,
        };
        let mut ingress = BoundedTopicIngress::new(
            NonZeroUsize::new(capacity).expect("non-zero"),
            policy,
        );
        let mut terminal_seen: Option<TopicIngressState> = None;

        for op in ops {
            match op {
                IngressOp::Push(item) => {
                    let result = ingress.push(item);
                    if let Some(state) = terminal_seen {
                        prop_assert_eq!(result, TopicIngressPush::RejectedTerminal(state));
                    } else if matches!(result, TopicIngressPush::TrippedOverflow { .. }) {
                        prop_assert_eq!(policy, SubscriberOverflowPolicy::FailSubscription);
                        terminal_seen = Some(ingress.state());
                    }
                }
                IngressOp::Recycle(item) => {
                    let result = ingress.evict_oldest_and_replace(|old| RecycledIngressItem {
                        admitted: item,
                        evicted: old,
                    });
                    if let Some(state) = terminal_seen {
                        prop_assert_eq!(result, TopicIngressPush::RejectedTerminal(state));
                    } else if matches!(result, TopicIngressPush::TrippedOverflow { .. }) {
                        prop_assert_eq!(policy, SubscriberOverflowPolicy::FailSubscription);
                        terminal_seen = Some(ingress.state());
                    }
                }
                IngressOp::RecordOverflow => {
                    let result = ingress.record_overflow::<u32>();
                    if let Some(state) = terminal_seen {
                        prop_assert_eq!(result, TopicIngressPush::RejectedTerminal(state));
                    } else if matches!(result, TopicIngressPush::TrippedOverflow { .. }) {
                        prop_assert_eq!(policy, SubscriberOverflowPolicy::FailSubscription);
                        terminal_seen = Some(ingress.state());
                    }
                }
                IngressOp::Pop => {
                    let popped = ingress.pop();
                    if terminal_seen.is_some() {
                        prop_assert_eq!(popped, None);
                    }
                }
                IngressOp::TakeNotice => {
                    let notice = ingress.take_overflow_notice();
                    if let Some(notice) = notice {
                        prop_assert_eq!(notice.policy, policy);
                        prop_assert!(notice.dropped_count >= 1);
                    }
                }
                IngressOp::Terminate(kind) => {
                    let next = match kind {
                        0 => TopicIngressState::Active,
                        1 => TopicIngressState::Closed,
                        2 => TopicIngressState::OwnerRetired,
                        _ => TopicIngressState::Revoked(AuthorizationRefusal::Hosting),
                    };
                    let drained = ingress.terminate(next);
                    if terminal_seen.is_some() || next == TopicIngressState::Active {
                        prop_assert!(drained.is_empty());
                    } else {
                        terminal_seen = Some(next);
                        prop_assert_eq!(ingress.state(), next);
                    }
                }
            }
            prop_assert!(ingress.len() <= capacity);
            if let Some(state) = terminal_seen {
                prop_assert_eq!(ingress.state(), state);
                prop_assert!(ingress.is_empty());
            }
        }
    }
}
