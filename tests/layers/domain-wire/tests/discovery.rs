use std::error::Error as StdError;
use std::num::{NonZeroU64, NonZeroUsize};

use bombay_domain_auth::{
    AuthorityTime, DeploymentId, IdentityNameError, NodeAid, ProtocolName, RuntimeSessionId,
    TenantId,
};
use bombay_domain_wire::discovery::{
    AdvertisedProtocol, AdvertisementEndpoint, AdvertisementError, AdvertisementLimits,
    AdvertisementRouteInput, AdvertisementVersion, AdvertisementWithdrawal, ConcreteSegmentError,
    DEFAULT_RPC_WIRE_VERSION, DISCOVERY_ENVELOPE_VERSION, DiscoveryCodecError, DiscoveryEpoch,
    DiscoveryMessage, ForwardingSupport, NodeAdvertisement, NodeAdvertisementInput,
    decode_advertisement, decode_discovery_message, decode_withdrawal, encode_advertisement,
    encode_withdrawal,
};
use bombay_domain_wire::json;
use proptest::prelude::*;

const NODE_A: &str = "EG5vZGUtYQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_B: &str = "EG5vZGUtYgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn aid(text: &str) -> NodeAid {
    text.parse().expect("valid test node AID")
}

fn dep(text: &str) -> DeploymentId {
    DeploymentId::try_from(Box::from(text)).expect("valid deployment")
}

fn tenant(text: &str) -> TenantId {
    TenantId::try_from(Box::from(text)).expect("valid tenant")
}

fn rt(text: &str) -> RuntimeSessionId {
    RuntimeSessionId::try_from(Box::from(text)).expect("valid runtime")
}

fn proto(text: &str) -> ProtocolName {
    ProtocolName::try_from(Box::from(text)).expect("valid protocol")
}

fn ep(text: &str) -> AdvertisementEndpoint {
    AdvertisementEndpoint::try_from(text).expect("valid endpoint")
}

fn nz64(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).expect("non-zero u64")
}

fn nzu(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("non-zero usize")
}

#[test]
fn pinned_direct_advertisement_wire_vectors_round_trip_and_pass_json_bounds() {
    assert_eq!(DISCOVERY_ENVELOPE_VERSION, 1);
    assert_eq!(DEFAULT_RPC_WIRE_VERSION, nz64(1));

    let wire_json = format!(
        r#"{{"bombay":{{"version":1,"kind":"node_advertisement","wire_version":2,"deployment":"dep-prod","tenant":"tenant-a","node":"{NODE_A}","runtime":"rt-1","epoch":{{"kind":"fenced","value":7}},"sequence":42,"route":{{"kind":"direct","endpoints":["bombay/v1/dep-prod/{NODE_A}"],"protocols":[{{"protocol":"Counter","schema_version":3}}],"forwarding":"enabled"}},"ttl_millis":30000,"expires_at":18446744073709551615}}}}"#
    );
    let limits = AdvertisementLimits::standard();
    let json_limits = json::Limits::standard();
    json::check(wire_json.as_bytes(), b"proof", &json_limits)
        .expect("pinned direct advertisement passes standard JSON depth and size limits");

    let decoded = decode_advertisement(wire_json.as_bytes(), limits).expect("decodes direct adv");
    assert_eq!(decoded.wire_version(), nz64(2));
    assert_eq!(
        decoded.version(),
        AdvertisementVersion {
            epoch: DiscoveryEpoch::Fenced(nz64(7)),
            sequence: 42,
        }
    );
    assert_eq!(decoded.ttl_millis(), nz64(30_000));
    assert_eq!(decoded.expires_at(), AuthorityTime(u64::MAX));

    let reencoded = encode_advertisement(&decoded).expect("encodes direct adv");
    assert_eq!(reencoded, wire_json.as_bytes());
    json::check(&reencoded, b"proof", &json_limits).expect("reencoded passes json::check");
    assert_eq!(
        decode_discovery_message(&reencoded, limits).expect("decodes via generic dispatcher"),
        DiscoveryMessage::Advertisement(decoded)
    );
}

#[test]
fn pinned_redirect_and_withdrawal_wire_vectors_round_trip_and_pass_json_bounds() {
    let limits = AdvertisementLimits::standard();
    let json_limits = json::Limits::standard();

    let redirect_json = format!(
        r#"{{"bombay":{{"version":1,"kind":"node_advertisement","wire_version":1,"deployment":"dep-prod","tenant":"default","node":"{NODE_A}","runtime":"rt-1","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"redirect","target":"{NODE_B}"}},"ttl_millis":5000,"expires_at":999}}}}"#
    );
    json::check(redirect_json.as_bytes(), b"proof", &json_limits)
        .expect("redirect passes json::check");
    let decoded_redirect =
        decode_advertisement(redirect_json.as_bytes(), limits).expect("decodes redirect");
    assert_eq!(
        encode_advertisement(&decoded_redirect).expect("encodes redirect"),
        redirect_json.as_bytes()
    );

    let withdrawal_json = format!(
        r#"{{"bombay":{{"version":1,"kind":"advertisement_withdrawal","deployment":"dep-prod","tenant":"default","node":"{NODE_A}","runtime":"rt-1","epoch":{{"kind":"volatile"}},"sequence":1,"expires_at":999}}}}"#
    );
    json::check(withdrawal_json.as_bytes(), b"proof", &json_limits)
        .expect("withdrawal passes json::check");
    let decoded_withdrawal =
        decode_withdrawal(withdrawal_json.as_bytes()).expect("decodes withdrawal");
    assert_eq!(
        encode_withdrawal(&decoded_withdrawal).expect("encodes withdrawal"),
        withdrawal_json.as_bytes()
    );
    assert_eq!(
        decode_discovery_message(withdrawal_json.as_bytes(), limits)
            .expect("decodes withdrawal via generic dispatcher"),
        DiscoveryMessage::Withdrawal(decoded_withdrawal)
    );

    // Fenced withdrawal round-trip.
    let fenced_wd = AdvertisementWithdrawal {
        deployment: dep("dep-prod"),
        tenant: tenant("default"),
        node: aid(NODE_A),
        runtime: rt("rt-1"),
        version: AdvertisementVersion {
            epoch: DiscoveryEpoch::Fenced(nz64(3)),
            sequence: 9,
        },
        expires_at: AuthorityTime(1_000),
    };
    let encoded_fenced_wd = encode_withdrawal(&fenced_wd).expect("encodes fenced withdrawal");
    assert_eq!(
        decode_withdrawal(&encoded_fenced_wd).expect("decodes fenced withdrawal"),
        fenced_wd
    );
}

#[test]
fn codec_rejects_unknown_fields_disjoint_call_envelopes_and_wrong_kinds() {
    let limits = AdvertisementLimits::standard();
    let adv_json = format!(
        r#"{{"bombay":{{"version":1,"kind":"node_advertisement","wire_version":1,"deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"direct","endpoints":["a/b"],"protocols":[],"forwarding":"disabled"}},"ttl_millis":1000,"expires_at":100}}}}"#
    );
    let wd_json = format!(
        r#"{{"bombay":{{"version":1,"kind":"advertisement_withdrawal","deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":1,"expires_at":100}}}}"#
    );

    // Cross-kind rejection.
    assert!(matches!(
        decode_advertisement(wd_json.as_bytes(), limits),
        Err(DiscoveryCodecError::UnsupportedKind)
    ));
    assert!(matches!(
        decode_withdrawal(adv_json.as_bytes()),
        Err(DiscoveryCodecError::UnsupportedKind)
    ));
    let unknown_kind = br#"{"bombay":{"kind":"future_kind","version":1}}"#;
    assert!(matches!(
        decode_discovery_message(unknown_kind, limits),
        Err(DiscoveryCodecError::UnsupportedKind)
    ));
    assert!(matches!(
        decode_advertisement(unknown_kind, limits),
        Err(DiscoveryCodecError::UnsupportedKind)
    ));
    assert!(matches!(
        decode_withdrawal(unknown_kind),
        Err(DiscoveryCodecError::UnsupportedKind)
    ));

    // Disjoint from CallRequest / Reply / Denial and unknown fields at every nesting level.
    let call_envelope = format!(
        r#"{{"bombay":{{"version":1,"kind":"node_advertisement","wire_version":1,"deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"direct","endpoints":["a/b"],"protocols":[],"forwarding":"disabled"}},"ttl_millis":1000,"expires_at":100}},"arguments":[]}}"#
    );
    let unknown_inner = format!(
        r#"{{"bombay":{{"version":1,"kind":"node_advertisement","extra":1,"wire_version":1,"deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"direct","endpoints":["a/b"],"protocols":[],"forwarding":"disabled"}},"ttl_millis":1000,"expires_at":100}}}}"#
    );
    let unknown_epoch_field = format!(
        r#"{{"bombay":{{"version":1,"kind":"advertisement_withdrawal","deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile","extra":1}},"sequence":1,"expires_at":100}}}}"#
    );
    let unknown_route_field = format!(
        r#"{{"bombay":{{"version":1,"kind":"node_advertisement","wire_version":1,"deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"redirect","target":"{NODE_B}","extra":1}},"ttl_millis":1000,"expires_at":100}}}}"#
    );
    let unknown_proto_field = format!(
        r#"{{"bombay":{{"version":1,"kind":"node_advertisement","wire_version":1,"deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"direct","endpoints":["a/b"],"protocols":[{{"protocol":"Counter","schema_version":1,"extra":true}}],"forwarding":"disabled"}},"ttl_millis":1000,"expires_at":100}}}}"#
    );
    for malformed in [
        call_envelope.as_bytes(),
        unknown_inner.as_bytes(),
        unknown_epoch_field.as_bytes(),
        unknown_route_field.as_bytes(),
        unknown_proto_field.as_bytes(),
        br#"{"bombay_denial":{"version":1,"code":"forbidden"}}"#,
        b"not json",
    ] {
        assert!(matches!(
            decode_discovery_message(malformed, limits),
            Err(DiscoveryCodecError::Malformed(_))
        ));
    }
}

#[test]
fn codec_validates_versions_non_zero_fields_identifiers_names_endpoints_and_bounds() {
    let limits = AdvertisementLimits {
        max_protocols: nzu(1),
        max_endpoints: nzu(1),
    };

    let bad_adv_version = format!(
        r#"{{"bombay":{{"version":2,"kind":"node_advertisement","wire_version":1,"deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"direct","endpoints":["a/b"],"protocols":[],"forwarding":"disabled"}},"ttl_millis":1000,"expires_at":100}}}}"#
    );
    assert!(matches!(
        decode_advertisement(bad_adv_version.as_bytes(), limits),
        Err(DiscoveryCodecError::Version { found: 2 })
    ));

    let bad_wd_version = format!(
        r#"{{"bombay":{{"version":9,"kind":"advertisement_withdrawal","deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":1,"expires_at":100}}}}"#
    );
    assert!(matches!(
        decode_withdrawal(bad_wd_version.as_bytes()),
        Err(DiscoveryCodecError::Version { found: 9 })
    ));

    let zero_wire = format!(
        r#"{{"bombay":{{"version":1,"kind":"node_advertisement","wire_version":0,"deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"direct","endpoints":["a/b"],"protocols":[],"forwarding":"disabled"}},"ttl_millis":1000,"expires_at":100}}}}"#
    );
    assert!(matches!(
        decode_advertisement(zero_wire.as_bytes(), limits),
        Err(DiscoveryCodecError::ZeroWireVersion)
    ));

    let zero_ttl = format!(
        r#"{{"bombay":{{"version":1,"kind":"node_advertisement","wire_version":1,"deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"direct","endpoints":["a/b"],"protocols":[],"forwarding":"disabled"}},"ttl_millis":0,"expires_at":100}}}}"#
    );
    assert!(matches!(
        decode_advertisement(zero_ttl.as_bytes(), limits),
        Err(DiscoveryCodecError::ZeroTtl)
    ));

    let zero_epoch = format!(
        r#"{{"bombay":{{"version":1,"kind":"advertisement_withdrawal","deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"fenced","value":0}},"sequence":1,"expires_at":100}}}}"#
    );
    assert!(matches!(
        decode_withdrawal(zero_epoch.as_bytes()),
        Err(DiscoveryCodecError::ZeroEpoch)
    ));

    let zero_schema = format!(
        r#"{{"bombay":{{"version":1,"kind":"node_advertisement","wire_version":1,"deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"direct","endpoints":["a/b"],"protocols":[{{"protocol":"Counter","schema_version":0}}],"forwarding":"disabled"}},"ttl_millis":1000,"expires_at":100}}}}"#
    );
    assert!(matches!(
        decode_advertisement(zero_schema.as_bytes(), limits),
        Err(DiscoveryCodecError::ZeroSchemaVersion)
    ));
}

#[test]
fn codec_validates_identifiers_names_endpoints_and_preallocation_bounds() {
    let limits = AdvertisementLimits {
        max_protocols: nzu(1),
        max_endpoints: nzu(1),
    };

    let bad_node = r#"{"bombay":{"version":1,"kind":"advertisement_withdrawal","deployment":"dep","tenant":"t","node":"not-a-cesr-aid","runtime":"r","epoch":{"kind":"volatile"},"sequence":1,"expires_at":100}}"#;
    assert!(matches!(
        decode_withdrawal(bad_node.as_bytes()),
        Err(DiscoveryCodecError::Identifier { field: "node", .. })
    ));

    let bad_redirect_target = format!(
        r#"{{"bombay":{{"version":1,"kind":"node_advertisement","wire_version":1,"deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"redirect","target":"bad/aid"}},"ttl_millis":1000,"expires_at":100}}}}"#
    );
    assert!(matches!(
        decode_advertisement(bad_redirect_target.as_bytes(), limits),
        Err(DiscoveryCodecError::Identifier {
            field: "route.target",
            ..
        })
    ));

    let empty_deployment = format!(
        r#"{{"bombay":{{"version":1,"kind":"advertisement_withdrawal","deployment":"","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":1,"expires_at":100}}}}"#
    );
    assert!(matches!(
        decode_withdrawal(empty_deployment.as_bytes()),
        Err(DiscoveryCodecError::Name {
            field: "deployment",
            cause: IdentityNameError::Empty,
        })
    ));

    let bad_endpoint = format!(
        r#"{{"bombay":{{"version":1,"kind":"node_advertisement","wire_version":1,"deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"direct","endpoints":["a/*/b"],"protocols":[],"forwarding":"disabled"}},"ttl_millis":1000,"expires_at":100}}}}"#
    );
    assert!(matches!(
        decode_advertisement(bad_endpoint.as_bytes(), limits),
        Err(DiscoveryCodecError::Endpoint(
            ConcreteSegmentError::Wildcard
        ))
    ));
}

#[test]
fn codec_enforces_preallocation_bounds_and_self_redirect_before_element_parsing() {
    let limits = AdvertisementLimits {
        max_protocols: nzu(1),
        max_endpoints: nzu(1),
    };

    // Pre-allocation bound precedence: empty endpoints beats zero schema_version;
    // too many endpoints beats wildcard endpoint; too many protocols beats zero schema_version.
    let empty_ep_with_zero_schema = format!(
        r#"{{"bombay":{{"version":1,"kind":"node_advertisement","wire_version":1,"deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"direct","endpoints":[],"protocols":[{{"protocol":"Counter","schema_version":0}}],"forwarding":"disabled"}},"ttl_millis":1000,"expires_at":100}}}}"#
    );
    assert!(matches!(
        decode_advertisement(empty_ep_with_zero_schema.as_bytes(), limits),
        Err(DiscoveryCodecError::Advertisement(
            AdvertisementError::EmptyEndpoints
        ))
    ));

    let too_many_ep_with_wildcard = format!(
        r#"{{"bombay":{{"version":1,"kind":"node_advertisement","wire_version":1,"deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"direct","endpoints":["a/b","bad/*"],"protocols":[],"forwarding":"disabled"}},"ttl_millis":1000,"expires_at":100}}}}"#
    );
    assert!(matches!(
        decode_advertisement(too_many_ep_with_wildcard.as_bytes(), limits),
        Err(DiscoveryCodecError::Advertisement(
            AdvertisementError::TooManyEndpoints
        ))
    ));

    let too_many_proto_with_zero_schema = format!(
        r#"{{"bombay":{{"version":1,"kind":"node_advertisement","wire_version":1,"deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"direct","endpoints":["a/b"],"protocols":[{{"protocol":"A","schema_version":0}},{{"protocol":"B","schema_version":0}}],"forwarding":"disabled"}},"ttl_millis":1000,"expires_at":100}}}}"#
    );
    assert!(matches!(
        decode_advertisement(too_many_proto_with_zero_schema.as_bytes(), limits),
        Err(DiscoveryCodecError::Advertisement(
            AdvertisementError::TooManyProtocols
        ))
    ));

    let self_redirect = format!(
        r#"{{"bombay":{{"version":1,"kind":"node_advertisement","wire_version":1,"deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"redirect","target":"{NODE_A}"}},"ttl_millis":1000,"expires_at":100}}}}"#
    );
    assert!(matches!(
        decode_advertisement(self_redirect.as_bytes(), limits),
        Err(DiscoveryCodecError::Advertisement(
            AdvertisementError::SelfRedirect
        ))
    ));
}

#[test]
fn codec_error_display_is_static_and_preserves_sources_without_echoing_untrusted_text() {
    let secret = "untrusted-secret-marker";
    let malformed = decode_withdrawal(secret.as_bytes()).expect_err("malformed json");
    assert!(!malformed.to_string().contains(secret));
    assert!(malformed.source().is_some());

    let bad_id_json = format!(
        r#"{{"bombay":{{"version":1,"kind":"advertisement_withdrawal","deployment":"dep","tenant":"t","node":"{secret}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":1,"expires_at":100}}}}"#
    );
    let bad_id = decode_withdrawal(bad_id_json.as_bytes()).expect_err("bad id");
    assert!(!bad_id.to_string().contains(secret));
    assert!(bad_id.source().is_some());

    let bad_ep_json = format!(
        r#"{{"bombay":{{"version":1,"kind":"node_advertisement","wire_version":1,"deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"direct","endpoints":["{secret}/*"],"protocols":[],"forwarding":"disabled"}},"ttl_millis":1000,"expires_at":100}}}}"#
    );
    let bad_ep = decode_advertisement(bad_ep_json.as_bytes(), AdvertisementLimits::standard())
        .expect_err("bad ep");
    assert!(!bad_ep.to_string().contains(secret));
    assert!(bad_ep.source().is_some());

    let bad_adv = decode_advertisement(
        format!(
            r#"{{"bombay":{{"version":1,"kind":"node_advertisement","wire_version":1,"deployment":"dep","tenant":"t","node":"{NODE_A}","runtime":"r","epoch":{{"kind":"volatile"}},"sequence":0,"route":{{"kind":"redirect","target":"{NODE_A}"}},"ttl_millis":1000,"expires_at":100}}}}"#
        )
        .as_bytes(),
        AdvertisementLimits::standard(),
    )
    .expect_err("self redirect");
    assert!(bad_adv.source().is_some());

    for simple in [
        DiscoveryCodecError::UnsupportedKind,
        DiscoveryCodecError::Version { found: 2 },
        DiscoveryCodecError::ZeroWireVersion,
        DiscoveryCodecError::ZeroSchemaVersion,
        DiscoveryCodecError::ZeroEpoch,
        DiscoveryCodecError::ZeroTtl,
        DiscoveryCodecError::Name {
            field: "deployment",
            cause: IdentityNameError::Empty,
        },
    ] {
        assert_ne!(simple.to_string(), "");
        assert!(simple.source().is_none());
    }
}

proptest! {
    #[test]
    fn discovery_messages_round_trip_and_respect_standard_json_limits(
        fenced_epoch in prop::option::of(1u64..1000),
        sequence in any::<u64>(),
        wire_version in 1u64..10,
        schema_version in 1u64..10,
        ttl_millis in 1u64..100_000,
        expires_at in any::<u64>(),
        forwarding in any::<bool>(),
        is_redirect in any::<bool>(),
    ) {
        let epoch = match fenced_epoch {
            None => DiscoveryEpoch::Volatile,
            Some(value) => DiscoveryEpoch::Fenced(nz64(value)),
        };
        let route = if is_redirect {
            AdvertisementRouteInput::Redirect { target: aid(NODE_B) }
        } else {
            AdvertisementRouteInput::Direct {
                endpoints: vec![ep("bombay/v1/dep-prop/node-a")],
                protocols: vec![AdvertisedProtocol {
                    protocol: proto("Counter"),
                    schema_version: nz64(schema_version),
                }],
                forwarding: if forwarding {
                    ForwardingSupport::Enabled
                } else {
                    ForwardingSupport::Disabled
                },
            }
        };
        let adv = NodeAdvertisement::new(
            NodeAdvertisementInput {
                deployment: dep("dep-prop"),
                tenant: tenant("tenant-prop"),
                node: aid(NODE_A),
                runtime: rt("rt-prop"),
                version: AdvertisementVersion { epoch, sequence },
                wire_version: nz64(wire_version),
                route,
                ttl_millis: nz64(ttl_millis),
                expires_at: AuthorityTime(expires_at),
            },
            AdvertisementLimits::standard(),
        )
        .expect("valid generated advertisement");
        let encoded_adv = encode_advertisement(&adv).expect("encodes adv");
        prop_assert!(json::check(&encoded_adv, b"p", &json::Limits::standard()).is_ok());
        prop_assert_eq!(
            decode_advertisement(&encoded_adv, AdvertisementLimits::standard()).expect("decodes adv"),
            adv.clone()
        );
        prop_assert_eq!(
            decode_discovery_message(&encoded_adv, AdvertisementLimits::standard()).expect("dispatches adv"),
            DiscoveryMessage::Advertisement(adv)
        );

        let wd = AdvertisementWithdrawal {
            deployment: dep("dep-prop"),
            tenant: tenant("tenant-prop"),
            node: aid(NODE_A),
            runtime: rt("rt-prop"),
            version: AdvertisementVersion { epoch, sequence },
            expires_at: AuthorityTime(expires_at),
        };
        let encoded_wd = encode_withdrawal(&wd).expect("encodes wd");
        prop_assert!(json::check(&encoded_wd, b"p", &json::Limits::standard()).is_ok());
        prop_assert_eq!(decode_withdrawal(&encoded_wd).expect("decodes wd"), wd.clone());
        prop_assert_eq!(
            decode_discovery_message(&encoded_wd, AdvertisementLimits::standard()).expect("dispatches wd"),
            DiscoveryMessage::Withdrawal(wd)
        );
    }
}
