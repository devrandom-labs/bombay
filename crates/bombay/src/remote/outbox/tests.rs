use core::num::{NonZeroU64, NonZeroU128};
use std::sync::Arc;

use super::super::envelope::{self, EnvelopeError, request_binding};
use super::super::key;
use super::super::mesh::actor_key;
use super::wire::{
    WireDeliveryToken, WireOutboxReply, WireOutboxReplyKind, WireOutboxReplyOutcome,
    WireOutboxRequest, WireOutboxRequestKind, WirePublicationAck, WireStreamScope,
};
use super::{
    InboundOutboxDelivery, OutboxDeliveryOutcome, OutboxExposure, OutboxPeerResolver,
    OutboxRouteError, ResolvedOutboxPeer, ZenohOutboxError, ZenohOutboxTransport, outbox_key,
    outbox_protocol_name,
};
use crate::ports::identity::{
    ActorHost, ActorName, CallerSession, DeploymentId, NodeAid, Operation, OperationName,
    OperationPermission, PrincipalAid, RequestBinding, RequestScope, RuntimeSessionId,
    ScopedActorId, TenantId,
};
use crate::ports::outbox::{
    CommandGeneration, CommandId, HostingEpoch, OwnedDeliveryToken, OwnedOutboxStamp,
    OwnedStreamScope, PublicationAck,
};

const NODE: &str = "EBfdlu8R27Fbx-ehrqwImnK-8Cm79sqbAQ4MmvEAYqao";
const CALLER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("outbox-unit")).expect("valid deployment")
}

fn node_aid() -> NodeAid {
    NODE.parse().expect("valid node AID")
}

fn sample_binding(family: &str) -> RequestBinding {
    let protocol = outbox_protocol_name(family).expect("valid protocol");
    let node = node_aid();
    RequestBinding {
        caller: CallerSession {
            principal: CALLER.parse::<PrincipalAid>().expect("valid caller"),
            runtime: RuntimeSessionId::try_from(Box::from("caller-rt")).expect("valid rt"),
        },
        deployment: deployment(),
        scope: RequestScope {
            tenant: TenantId::try_from(Box::from("default")).expect("valid tenant"),
            actor: ScopedActorId {
                controller: PrincipalAid::from(node.clone()),
                name: ActorName::try_from(Box::from(protocol.as_str())).expect("valid actor"),
            },
            protocol,
            operation: Operation {
                name: OperationName::try_from(Box::from("deliver")).expect("valid op"),
                permission: OperationPermission::Send,
            },
        },
        target: ActorHost {
            node,
            runtime: RuntimeSessionId::try_from(Box::from("target-rt")).expect("valid rt"),
            generation: 0,
        },
        sequence: 7,
        grant_issuer: CALLER.parse::<PrincipalAid>().expect("valid issuer"),
        authority_revision: 0,
        forwarding: None,
    }
}

fn sample_wire_request(discriminator: &str) -> WireOutboxRequest {
    WireOutboxRequest {
        version: 1,
        kind: WireOutboxRequestKind::DeliverV1,
        token: WireDeliveryToken {
            origin: WireStreamScope {
                deployment: "outbox-unit".into(),
                family: "orders".into(),
                entity_id: vec![0x00, 0xff, 0x10, 0xfe],
            },
            generation: 2,
            discriminator: discriminator.into(),
            ordinal: 3,
        },
        attempt_epoch: 5,
        attempt_revision: 1,
        recipient: WireStreamScope {
            deployment: "outbox-unit".into(),
            family: "ledger".into(),
            entity_id: vec![0xde, 0xad, 0xbe, 0xef],
        },
        acknowledgement: WirePublicationAck::RecipientCommitted,
        payload: vec![0x01, 0x02, 0x80, 0xff],
    }
}

#[test]
fn outbox_route_validation() {
    let dep = deployment();
    let node = node_aid();

    assert_eq!(
        outbox_protocol_name("ledger").expect("valid").as_str(),
        "outbox/ledger"
    );
    let key = outbox_key(&dep, &node, "ledger").expect("valid outbox key");
    assert_eq!(
        key.as_str(),
        format!("bombay/v1/outbox-unit/{NODE}/outbox/ledger")
    );

    let max_family = "f".repeat(249);
    assert!(outbox_protocol_name(&max_family).is_ok());
    let too_long_family = "f".repeat(250);
    assert!(matches!(
        outbox_protocol_name(&too_long_family),
        Err(OutboxRouteError::InvalidFamily { .. })
    ));

    for invalid in [
        "",
        "a/b",
        "orders/*",
        "*",
        ".",
        "..",
        "@admin",
        "a$b",
        "a?b",
        "a#b",
        "bad\nfamily",
    ] {
        assert!(
            matches!(
                outbox_protocol_name(invalid),
                Err(OutboxRouteError::InvalidFamily { .. })
            ),
            "outbox_protocol_name must refuse `{invalid:?}`"
        );
        assert!(
            matches!(
                outbox_key(&dep, &node, invalid),
                Err(OutboxRouteError::InvalidFamily { .. })
            ),
            "outbox_key must refuse `{invalid:?}`"
        );
    }
}

#[test]
fn actor_key_enforces_single_segment_and_preserves_refusal_variants() {
    let dep = deployment();
    let node = node_aid();
    assert_eq!(
        actor_key(&dep, &node, "outbox/ledger"),
        Err(key::Error::ReservedCharacter)
    );
    assert_eq!(
        actor_key(&dep, &node, "a//b"),
        Err(key::Error::EmptySegment)
    );
    assert_eq!(
        actor_key(&dep, &node, "a/../b"),
        Err(key::Error::TraversalSegment)
    );
    assert_eq!(actor_key(&dep, &node, "a/*/b"), Err(key::Error::Wildcard));
    assert_eq!(
        actor_key(&dep, &node, "a/b?c"),
        Err(key::Error::ReservedCharacter)
    );
    assert!(actor_key(&dep, &node, "Counter").is_ok());
}

#[test]
fn wire_request_and_reply_round_trip() {
    let binding = sample_binding("ledger");
    let big_discriminator = (u128::from(u64::MAX) + 42).to_string();
    let request = sample_wire_request(&big_discriminator);
    let encoded = envelope::encode_request(&binding, &request).expect("encode request");

    let parsed_binding = request_binding(&encoded).expect("request_binding succeeds");
    assert_eq!(parsed_binding, binding);

    let decoded = envelope::decode_request_as::<WireOutboxRequest>(&encoded)
        .expect("decode_request_as succeeds");
    assert_eq!(decoded.binding, binding);
    let validated = decoded
        .arguments
        .into_validated()
        .expect("valid wire payload");
    assert_eq!(
        validated.stamp.token().origin_command().discriminator(),
        NonZeroU128::new(u128::from(u64::MAX) + 42).expect("non-zero")
    );
    assert_eq!(
        validated.stamp.epoch().get(),
        NonZeroU64::new(5).expect("non-zero")
    );
    assert_eq!(validated.stamp.revision(), 1);
    assert_eq!(
        validated.stamp.token().origin_scope().entity_id(),
        &[0x00, 0xff, 0x10, 0xfe]
    );
    assert_eq!(validated.recipient.entity_id(), &[0xde, 0xad, 0xbe, 0xef]);
    assert_eq!(validated.payload.as_ref(), &[0x01, 0x02, 0x80, 0xff]);
    assert_eq!(
        validated.acknowledgement,
        PublicationAck::RecipientCommitted
    );

    let reply = WireOutboxReply::new(
        HostingEpoch::new(NonZeroU64::new(5).expect("non-zero")),
        1,
        OutboxDeliveryOutcome::Recorded,
    );
    let reply_bytes = envelope::encode_reply(&binding, &reply).expect("encode reply");
    let decoded_reply =
        envelope::decode_reply::<WireOutboxReply>(&reply_bytes, &binding).expect("decode reply");
    assert_eq!(decoded_reply.version, 1);
    assert_eq!(decoded_reply.kind, WireOutboxReplyKind::ReplyV1);
    assert_eq!(decoded_reply.attempt_epoch, 5);
    assert_eq!(decoded_reply.attempt_revision, 1);
    assert_eq!(decoded_reply.outcome, WireOutboxReplyOutcome::Recorded);
}

#[test]
fn wire_request_negative_cases_are_refused() {
    let binding = sample_binding("ledger");
    let encoded =
        envelope::encode_request(&binding, &sample_wire_request("42")).expect("encode request");

    let mut invalid_utf8 = encoded.clone();
    let marker = b"\"payload\":[";
    let pos = invalid_utf8
        .windows(marker.len())
        .position(|window| window == marker)
        .expect("payload field present");
    invalid_utf8.splice(pos..pos, [0xff, 0xfe]);
    assert!(matches!(
        request_binding(&invalid_utf8),
        Err(EnvelopeError::Malformed(_))
    ));

    let dup_json = String::from_utf8(encoded.clone()).expect("utf8").replacen(
        "\"version\":1,",
        "\"version\":1,\"version\":1,",
        1,
    );
    assert!(matches!(
        envelope::decode_request_as::<WireOutboxRequest>(dup_json.as_bytes()),
        Err(EnvelopeError::Malformed(_))
    ));

    let unknown_field = String::from_utf8(encoded).expect("utf8").replacen(
        "\"version\":1,",
        "\"version\":1,\"extra\":true,",
        1,
    );
    assert!(matches!(
        envelope::decode_request_as::<WireOutboxRequest>(unknown_field.as_bytes()),
        Err(EnvelopeError::Malformed(_))
    ));
}

#[test]
fn wire_request_semantic_bounds_are_refused() {
    for bad_disc in ["0", "01", "+1", " 1", "1 ", "not-a-number"] {
        assert!(
            sample_wire_request(bad_disc).into_validated().is_none(),
            "must refuse non-canonical discriminator `{bad_disc}`"
        );
    }
    let mut zero_gen = sample_wire_request("1");
    zero_gen.token.generation = 0;
    assert!(zero_gen.into_validated().is_none());

    let mut zero_epoch = sample_wire_request("1");
    zero_epoch.attempt_epoch = 0;
    assert!(zero_epoch.into_validated().is_none());

    let mut zero_rev = sample_wire_request("1");
    zero_rev.attempt_revision = 0;
    assert!(zero_rev.into_validated().is_none());

    let mut wrong_version = sample_wire_request("1");
    wrong_version.version = 2;
    assert!(wrong_version.into_validated().is_none());
}

#[test]
fn inbound_delivery_debug_redacts_payload_and_entity_bytes_and_types_are_send_sync_unpin() {
    fn assert_send_sync_unpin<T: Send + Sync + Unpin>() {}

    #[expect(
        dead_code,
        reason = "compile-time Send + Sync + Unpin proof for generic public types"
    )]
    fn assert_generic_send_sync_unpin<Id: super::MeshIdentity, R: OutboxPeerResolver + Unpin>() {
        assert_send_sync_unpin::<OutboxExposure<Id>>();
        assert_send_sync_unpin::<ZenohOutboxTransport<Id, R>>();
    }

    assert_send_sync_unpin::<InboundOutboxDelivery>();
    assert_send_sync_unpin::<ResolvedOutboxPeer>();
    assert_send_sync_unpin::<OutboxRouteError>();
    assert_send_sync_unpin::<OutboxDeliveryOutcome>();
    assert_send_sync_unpin::<ZenohOutboxError<std::io::Error, std::io::Error>>();

    let binding = sample_binding("ledger");
    let secret_payload = b"TOP_SECRET_OUTBOX_PAYLOAD_987654321";
    let secret_entity = b"SECRET_ENTITY_ID_12345";
    let token = OwnedDeliveryToken::new(
        OwnedStreamScope::new("outbox-unit", "orders", secret_entity.as_slice()),
        CommandId::new(CommandGeneration::new(NonZeroU64::MIN), NonZeroU128::MIN),
        0,
    );
    let delivery = InboundOutboxDelivery {
        caller: binding.caller,
        scope: binding.scope,
        stamp: OwnedOutboxStamp::new(token, HostingEpoch::new(NonZeroU64::MIN), 1),
        recipient: OwnedStreamScope::new("outbox-unit", "ledger", secret_entity.as_slice()),
        acknowledgement: PublicationAck::RecipientCommitted,
        payload: Arc::from(secret_payload.as_slice()),
    };
    let rendered = format!("{delivery:?}");
    assert!(
        !rendered.contains("TOP_SECRET_OUTBOX_PAYLOAD"),
        "Debug output must redact raw payload bytes: {rendered}"
    );
    assert!(
        !rendered.contains("SECRET_ENTITY_ID"),
        "Debug output must redact raw entity_id bytes: {rendered}"
    );
    assert!(rendered.contains("payload_len"));
}
