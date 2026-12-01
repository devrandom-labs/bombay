use bombay_domain_wire::Metadata;
use proptest::prelude::*;

#[test]
fn metadata_rejects_an_unknown_field() {
    let mut wire = serde_json::json!({
        "wire_version": 1,
        "schema_version": 1,
        "provider_profile": "signed",
        "deployment": "test",
        "caller": "caller",
        "caller_session": "caller-session",
        "controller": "owner",
        "actor": "counter",
        "host": "host",
        "protocol": "counter",
        "grant_issuer": "issuer",
        "runtime_generation": "runtime",
        "actor_generation": 2,
        "authority_generation": 3,
        "request_sequence": 4
    });
    serde_json::from_value::<Metadata>(wire.clone()).expect("known fields decode");
    wire["unexpected"] = serde_json::Value::Null;
    let refusal = serde_json::from_value::<Metadata>(wire).expect_err("unknown field must fail");
    assert!(refusal.to_string().contains("unknown field `unexpected`"));
}

proptest! {
    #[test]
    fn metadata_roundtrips_through_json(
        numbers in any::<[u64; 5]>(),
        strings in prop::array::uniform10(any::<Box<str>>()),
    ) {
        let [wire_version, schema_version, actor_generation, authority_generation, request_sequence] = numbers;
        let [provider_profile, deployment, caller, caller_session, controller, actor, host, protocol, grant_issuer, runtime_generation] = strings;
        let original = Metadata {
            wire_version,
            schema_version,
            provider_profile,
            deployment,
            caller,
            caller_session,
            controller,
            actor,
            host,
            protocol,
            grant_issuer,
            runtime_generation,
            actor_generation,
            authority_generation,
            request_sequence,
        };
        let wire = serde_json::to_vec(&original).expect("encode metadata");
        let decoded: Metadata = serde_json::from_slice(&wire).expect("decode metadata");
        prop_assert_eq!(decoded, original);
    }
}
