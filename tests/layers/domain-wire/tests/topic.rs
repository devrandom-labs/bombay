use core::num::{NonZeroU64, NonZeroUsize};
use std::error::Error as _;

use bombay_domain_auth::{
    ActorName, AuthorityTime, ConcreteSegmentError, DeploymentId, DiscoveryEpoch, NodeAid,
    PrincipalAid, RuntimeSessionId, ScopedActorId, TenantId, TopicContract, TopicName,
    TopicPublicationBinding, TopicPublisherId,
};
use bombay_domain_wire::json::{self, Limits};
use bombay_domain_wire::topic::{
    DecodedTopicPublication, TOPIC_ENVELOPE_VERSION, TOPIC_ROUTE_PREFIX, TopicCodecError,
    TopicKeyError, WireTopicPublication, decode_topic_publication, encode_topic_publication,
    topic_key,
};
use proptest::prelude::*;
use serde_json::{Value, json};

const NODE_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const PRINCIPAL_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CONTROLLER_AID: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ISSUER_AID: &str = "EGdhdGV3YXktMQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn assert_boundary_traits<T: Send + Sync + Unpin + 'static>() {}

#[test]
fn topic_wire_types_satisfy_boundary_traits() {
    assert_boundary_traits::<TopicKeyError>();
    assert_boundary_traits::<DecodedTopicPublication>();
    assert_boundary_traits::<TopicCodecError>();
}

fn sample_binding(contract: TopicContract, epoch: DiscoveryEpoch) -> TopicPublicationBinding {
    TopicPublicationBinding {
        deployment: DeploymentId::try_from(Box::from("prod")).expect("valid deployment"),
        tenant: TenantId::try_from(Box::from("tenant-1")).expect("valid tenant"),
        topic: TopicName::try_from("orders/v1/created").expect("valid topic"),
        contract,
        schema_version: NonZeroU64::new(2).expect("non-zero"),
        publisher: TopicPublisherId {
            node: NODE_AID.parse::<NodeAid>().expect("valid node AID"),
            principal: PRINCIPAL_AID
                .parse::<PrincipalAid>()
                .expect("valid principal AID"),
            runtime: RuntimeSessionId::try_from(Box::from("node-rt-7")).expect("valid runtime"),
            actor: ScopedActorId {
                controller: CONTROLLER_AID
                    .parse::<PrincipalAid>()
                    .expect("valid controller AID"),
                name: ActorName::try_from(Box::from("OrderPublisher")).expect("valid actor"),
            },
        },
        epoch,
        sequence: 42,
        grant_issuer: ISSUER_AID
            .parse::<PrincipalAid>()
            .expect("valid issuer AID"),
        authority_revision: 9,
        expires_at: AuthorityTime(1_000),
    }
}

#[test]
fn a_session_description_names_its_topic_and_validates_like_an_envelope() {
    let binding = sample_binding(TopicContract::ReplayableHistory, DiscoveryEpoch::Volatile);
    let session = WireTopicPublication::from(&binding);

    assert_eq!(session.topic(), "orders/v1/created");
    let validated = session
        .into_binding()
        .expect("the wire form of a binding is valid");
    assert_eq!(validated, binding);
}

fn base_wire_value() -> Value {
    let binding = sample_binding(
        TopicContract::ReplayableHistory,
        DiscoveryEpoch::Fenced(NonZeroU64::new(3).expect("non-zero")),
    );
    let encoded = encode_topic_publication(&binding, &json!(123)).expect("encode");
    serde_json::from_slice(&encoded).expect("valid json")
}

fn encode_json(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).expect("serialize test json")
}

#[test]
fn check_value_accepts_arbitrary_json_values() {
    let limits = Limits::standard();
    for valid in [
        &b"null"[..],
        b"true",
        b"false",
        b"0",
        b"-42.5",
        b"\"hello\"",
        b"[]",
        b"[1, true, {\"a\": [null]}]",
        b"{}",
        b"{\"k\":\"v\"}",
    ] {
        assert!(json::check_value(valid, &limits).is_ok());
    }
}

#[test]
fn check_value_rejects_empty_and_trailing_syntax() {
    let limits = Limits::standard();
    assert!(matches!(
        json::check_value(b"", &limits),
        Err(json::Error::Syntax(_))
    ));
    assert!(matches!(
        json::check_value(b"   ", &limits),
        Err(json::Error::Syntax(_))
    ));
    assert!(matches!(
        json::check_value(b"42 43", &limits),
        Err(json::Error::Syntax(_))
    ));
    assert!(matches!(
        json::check_value(b"{", &limits),
        Err(json::Error::Syntax(_))
    ));
}

#[test]
fn check_value_enforces_input_token_and_nesting_limits() {
    let tight = Limits {
        input_bytes: NonZeroUsize::new(8).expect("non-zero"),
        proof_bytes: NonZeroUsize::new(64).expect("non-zero"),
        token_bytes: NonZeroUsize::new(4).expect("non-zero"),
        nesting: NonZeroUsize::new(2).expect("non-zero"),
        parser_states: NonZeroUsize::new(8).expect("non-zero"),
    };
    // Exact input_bytes boundary (len == 8) passes; len == 9 fails.
    assert!(json::check_value(b"[1,2,34]", &tight).is_ok());
    assert!(matches!(
        json::check_value(b"[1,2,345]", &tight),
        Err(json::Error::InputBytes)
    ));
    // Sibling containers decrement depth on EndArray / EndObject.
    assert!(
        json::check_value(
            b"[[1],[2]]",
            &Limits {
                input_bytes: NonZeroUsize::new(16).expect("non-zero"),
                ..tight
            }
        )
        .is_ok()
    );
    assert!(matches!(
        json::check_value(b"[[[1]]]", &tight),
        Err(json::Error::Nesting)
    ));
    assert!(matches!(
        json::check_value(b"\"12345\"", &tight),
        Err(json::Error::TokenBytes)
    ));

    // Exact parser_states boundary: 2 states allows {"a":{}}, 1 state rejects it.
    let exact_states = Limits {
        nesting: NonZeroUsize::new(8).expect("non-zero"),
        parser_states: NonZeroUsize::new(2).expect("non-zero"),
        ..Limits::standard()
    };
    let smaller_states = Limits {
        parser_states: NonZeroUsize::MIN,
        ..exact_states
    };
    assert!(json::check_value(br#"{"a":{}}"#, &exact_states).is_ok());
    assert!(matches!(
        json::check_value(br#"{"a":{}}"#, &smaller_states),
        Err(json::Error::Syntax(_))
    ));
}

#[test]
fn topic_key_builds_canonical_key_and_blocks_cross_tenant_aliasing() {
    let deployment = DeploymentId::try_from(Box::from("prod")).expect("valid deployment");
    let tenant = TenantId::try_from(Box::from("acme")).expect("valid tenant");
    let topic = TopicName::try_from("orders/created").expect("valid topic");

    let key = topic_key(&deployment, &tenant, &topic).expect("valid topic key");
    assert_eq!(
        key.as_str(),
        format!("{TOPIC_ROUTE_PREFIX}/prod/acme/orders/created")
    );

    let slashed_deployment =
        DeploymentId::try_from(Box::from("prod/other")).expect("deployment allows slash");
    let err_dep = topic_key(&slashed_deployment, &tenant, &topic).expect_err("slash rejected");
    assert_eq!(
        err_dep,
        TopicKeyError::SegmentSeparator {
            field: "deployment"
        }
    );
    assert!(err_dep.to_string().contains("deployment"));
    assert!(err_dep.source().is_none());

    let slashed_tenant = TenantId::try_from(Box::from("a/b")).expect("tenant allows slash");
    let err_tenant = topic_key(&deployment, &slashed_tenant, &topic).expect_err("slash rejected");
    assert_eq!(
        err_tenant,
        TopicKeyError::SegmentSeparator { field: "tenant" }
    );
    assert!(err_tenant.to_string().contains("tenant"));

    let wildcard_tenant = TenantId::try_from(Box::from("acme*")).expect("tenant allows *");
    let err_wild = topic_key(&deployment, &wildcard_tenant, &topic).expect_err("wildcard rejected");
    assert_eq!(
        err_wild,
        TopicKeyError::InvalidSegment {
            field: "tenant",
            cause: ConcreteSegmentError::Wildcard,
        }
    );
    assert!(err_wild.to_string().contains("tenant"));
    assert!(err_wild.source().is_some());

    let traversal_deployment =
        DeploymentId::try_from(Box::from("..")).expect("deployment allows ..");
    assert_eq!(
        topic_key(&traversal_deployment, &tenant, &topic),
        Err(TopicKeyError::InvalidSegment {
            field: "deployment",
            cause: ConcreteSegmentError::TraversalSegment,
        })
    );
}

#[test]
fn encode_and_decode_round_trip_both_contracts_and_epochs() {
    let limits = Limits::standard();
    let proof = [0xaa_u8; 32];
    for (contract, epoch) in [
        (TopicContract::Ephemeral, DiscoveryEpoch::Volatile),
        (
            TopicContract::ReplayableHistory,
            DiscoveryEpoch::Fenced(NonZeroU64::new(5).expect("non-zero")),
        ),
    ] {
        let binding = sample_binding(contract, epoch);
        let payload = json!({ "order_id": 7, "items": ["a", "b"] });
        let bytes = encode_topic_publication(&binding, &payload).expect("encode succeeds");
        json::check(&bytes, &proof, &limits).expect("encoded envelope passes json::check");

        let decoded = decode_topic_publication(&bytes).expect("decode succeeds");
        assert_eq!(decoded.binding, binding);
        assert_eq!(decoded.payload, payload);
    }
}

#[test]
fn pinned_wire_vectors_reject_wrong_kind_and_version() {
    let base = base_wire_value();
    assert_eq!(base["bombay"]["kind"], "topic_publication");
    assert_eq!(base["bombay"]["version"], TOPIC_ENVELOPE_VERSION);
    assert_eq!(base["bombay"]["contract"], "replayable_history");
    assert_eq!(
        base["bombay"]["epoch"],
        json!({"kind": "fenced", "value": 3})
    );
    assert_eq!(base["payload"], 123);

    let discovery_like = br#"{"bombay":{"kind":"node_advertisement","version":1}}"#;
    let err = decode_topic_publication(discovery_like).expect_err("wrong kind");
    assert!(matches!(err, TopicCodecError::UnsupportedKind));
    assert!(err.source().is_none());
    assert_ne!(err.to_string(), "");

    let mut wrong_version = base;
    wrong_version["bombay"]["version"] = json!(2);
    let err = decode_topic_publication(&encode_json(&wrong_version)).expect_err("wrong version");
    assert!(matches!(err, TopicCodecError::Version { found: 2 }));
    assert!(err.to_string().contains('2'));
}

#[test]
fn pinned_wire_vectors_reject_unknown_fields() {
    let base = base_wire_value();

    let mut extra_top = base.clone();
    extra_top["extra"] = json!(true);
    let err = decode_topic_publication(&encode_json(&extra_top)).expect_err("extra top field");
    assert!(matches!(err, TopicCodecError::Malformed(_)));
    assert!(err.source().is_some());

    let mut extra_bombay = base.clone();
    extra_bombay["bombay"]["extra"] = json!(1);
    assert!(matches!(
        decode_topic_publication(&encode_json(&extra_bombay)),
        Err(TopicCodecError::Malformed(_))
    ));

    let mut extra_volatile = base.clone();
    extra_volatile["bombay"]["epoch"] = json!({"kind": "volatile", "extra": 1});
    assert!(matches!(
        decode_topic_publication(&encode_json(&extra_volatile)),
        Err(TopicCodecError::Malformed(_))
    ));

    // Missing `payload` fails closed as Malformed, whereas explicit `"payload": null` decodes.
    let mut missing_payload = base.clone();
    drop(
        missing_payload
            .as_object_mut()
            .expect("object")
            .remove("payload"),
    );
    assert!(matches!(
        decode_topic_publication(&encode_json(&missing_payload)),
        Err(TopicCodecError::Malformed(_))
    ));
    let mut null_payload = base;
    null_payload["payload"] = Value::Null;
    let decoded_null =
        decode_topic_publication(&encode_json(&null_payload)).expect("null payload allowed");
    assert_eq!(decoded_null.payload, Value::Null);
}

#[test]
fn pinned_wire_vectors_reject_zero_bounds_and_exhausted_sequence() {
    let base = base_wire_value();

    let mut zero_schema = base.clone();
    zero_schema["bombay"]["schema_version"] = json!(0);
    assert!(matches!(
        decode_topic_publication(&encode_json(&zero_schema)),
        Err(TopicCodecError::ZeroSchemaVersion)
    ));

    let mut zero_epoch = base.clone();
    zero_epoch["bombay"]["epoch"] = json!({"kind": "fenced", "value": 0});
    assert!(matches!(
        decode_topic_publication(&encode_json(&zero_epoch)),
        Err(TopicCodecError::ZeroEpoch)
    ));

    let mut max_seq = base;
    max_seq["bombay"]["sequence"] = json!(u64::MAX);
    assert!(matches!(
        decode_topic_publication(&encode_json(&max_seq)),
        Err(TopicCodecError::ExhaustedSequence)
    ));
}

#[test]
fn pinned_wire_vectors_reject_invalid_identifiers_and_names() {
    let base = base_wire_value();

    for field in [
        "publisher_node",
        "publisher_principal",
        "publisher_controller",
        "grant_issuer",
    ] {
        let mut bad = base.clone();
        bad["bombay"][field] = json!("not-a-cesr-aid");
        let err = decode_topic_publication(&encode_json(&bad)).expect_err("invalid identifier");
        assert!(matches!(err, TopicCodecError::Identifier { field: f, .. } if f == field));
        assert!(err.source().is_some());
        assert!(err.to_string().contains(field));
    }

    for field in [
        "deployment",
        "tenant",
        "publisher_runtime",
        "publisher_actor",
    ] {
        let mut bad = base.clone();
        bad["bombay"][field] = json!("");
        let err = decode_topic_publication(&encode_json(&bad)).expect_err("invalid name");
        assert!(matches!(err, TopicCodecError::Name { field: f, .. } if f == field));
        assert!(err.source().is_none());
        assert!(err.to_string().contains(field));
    }
}

#[test]
fn pinned_wire_vectors_reject_invalid_topics() {
    let base = base_wire_value();
    for invalid_topic in ["", "orders//created", "orders/*", "orders/../x"] {
        let mut bad = base.clone();
        bad["bombay"]["topic"] = json!(invalid_topic);
        let err = decode_topic_publication(&encode_json(&bad)).expect_err("invalid topic");
        assert!(matches!(err, TopicCodecError::Topic(_)));
        assert!(err.source().is_some());
    }
}

proptest! {
    #[test]
    fn topic_publication_codec_round_trips_valid_bindings_and_payloads(
        is_replayable in any::<bool>(),
        fenced_epoch in prop::option::of(1_u64..1_000_000),
        schema_version in 1_u64..100,
        sequence in 0_u64..u64::MAX,
        authority_revision in any::<u64>(),
        expires_at in any::<u64>(),
        payload_num in any::<i64>(),
    ) {
        let contract = if is_replayable {
            TopicContract::ReplayableHistory
        } else {
            TopicContract::Ephemeral
        };
        let epoch = match fenced_epoch {
            Some(v) => DiscoveryEpoch::Fenced(NonZeroU64::new(v).expect("non-zero")),
            None => DiscoveryEpoch::Volatile,
        };
        let mut binding = sample_binding(contract, epoch);
        binding.schema_version = NonZeroU64::new(schema_version).expect("non-zero");
        binding.sequence = sequence;
        binding.authority_revision = authority_revision;
        binding.expires_at = AuthorityTime(expires_at);

        let payload = json!({ "n": payload_num });
        let bytes = encode_topic_publication(&binding, &payload).expect("encode");
        json::check(&bytes, &[1_u8; 32], &Limits::standard()).expect("json::check");
        let decoded = decode_topic_publication(&bytes).expect("decode");
        prop_assert_eq!(decoded.binding, binding);
        prop_assert_eq!(decoded.payload, payload);
    }
}
