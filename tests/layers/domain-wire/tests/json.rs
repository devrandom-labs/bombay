use bombay_domain_wire::json::{Error, Limits, check};
use proptest::prelude::*;
use std::error::Error as _;
use std::num::NonZeroUsize;

const LIMITS: Limits = Limits {
    input_bytes: NonZeroUsize::new(512).unwrap(),
    proof_bytes: NonZeroUsize::new(64).unwrap(),
    token_bytes: NonZeroUsize::new(32).unwrap(),
    nesting: NonZeroUsize::new(4).unwrap(),
    parser_states: NonZeroUsize::new(64).unwrap(),
};

#[test]
fn standard_limits_accept_their_exact_bounds() {
    let limits = Limits::standard();
    assert_eq!(Limits::default(), limits);
    assert_eq!(limits.input_bytes.get(), 8_192);
    assert_eq!(limits.proof_bytes.get(), 64);
    assert_eq!(limits.token_bytes.get(), 1_024);
    assert_eq!(limits.nesting.get(), 8);
    assert_eq!(limits.parser_states.get(), 32);

    let nested = br#"{"payload":[[[[[[[]]]]]]]}"#;
    let mut protected = nested.to_vec();
    protected.resize(8_192, b' ');
    check(&protected, &[0; 64], &limits).expect("exact input, proof and nesting fit");
    protected.push(b' ');
    assert!(matches!(
        check(&protected, &[], &limits),
        Err(Error::InputBytes)
    ));
    assert!(matches!(
        check(nested, &[0; 65], &limits),
        Err(Error::ProofBytes)
    ));
    let deeper = br#"{"payload":[[[[[[[[]]]]]]]]}"#;
    assert!(matches!(check(deeper, &[], &limits), Err(Error::Nesting)));
}

#[test]
fn only_top_level_bombay_keys_require_object_values() {
    for protected in [
        br#"{"bombay":{}}"#.as_slice(),
        br#"{"bom\u0062ay":{}}"#,
        br#"{"payload":{"bombay":[]}}"#,
        b"{}",
    ] {
        check(protected, b"", &LIMITS).expect("valid protected object");
    }
    for protected in [
        br#"{"bombay":[]}"#.as_slice(),
        br#"{"bom\u0062ay":null}"#,
        br#"{"bombay":{},"bombay":0}"#,
    ] {
        let result = check(protected, b"", &LIMITS);
        assert!(matches!(result, Err(Error::MetadataObject)), "{result:?}");
    }
    let result = check(b"[]", b"", &LIMITS);
    assert!(matches!(result, Err(Error::OuterObject)), "{result:?}");
}

#[test]
fn syntax_refusal_preserves_the_parser_diagnostic() {
    let refusal = check(b"{]", b"", &LIMITS).expect_err("malformed JSON must be refused");
    let Error::Syntax(ref cause) = refusal else {
        panic!("expected a syntax refusal, got {refusal:?}");
    };
    let source = refusal.source().expect("syntax error retains its cause");
    assert_eq!(source.to_string(), cause.to_string());
    assert_eq!(
        refusal.to_string(),
        format!("JSON syntax was refused: {cause}")
    );
}

#[test]
fn parser_state_limit_counts_the_pending_parent_and_child() {
    let protected = br#"{"payload":{}}"#;
    let exact = Limits {
        parser_states: NonZeroUsize::new(2).unwrap(),
        ..LIMITS
    };
    let smaller = Limits {
        parser_states: NonZeroUsize::MIN,
        ..exact
    };
    check(protected, b"", &exact).expect("two parser states are sufficient");
    let refusal = check(protected, b"", &smaller);
    assert!(matches!(refusal, Err(Error::Syntax(_))), "{refusal:?}");
}

#[test]
fn decoded_token_limit_includes_keys_strings_and_numbers() {
    let limits = Limits {
        token_bytes: NonZeroUsize::new(2).unwrap(),
        ..LIMITS
    };
    for (exact, longer) in [
        (br#"{"ab":0}"#.as_slice(), br#"{"abc":0}"#.as_slice()),
        (
            br#"{"v":"a\u0062"}"#.as_slice(),
            br#"{"v":"a\u0062c"}"#.as_slice(),
        ),
        (br#"{"v":12}"#.as_slice(), br#"{"v":123}"#.as_slice()),
        (r#"{"é":0}"#.as_bytes(), r#"{"éa":0}"#.as_bytes()),
        (br#"{"\u00e9":0}"#, br#"{"\u00e9a":0}"#),
        (r#"{"v":"é"}"#.as_bytes(), r#"{"v":"éa"}"#.as_bytes()),
        (br#"{"v":"\u00e9"}"#, br#"{"v":"\u00e9a"}"#),
    ] {
        check(exact, b"", &limits).expect("a two-byte token fits");
        let refusal = check(longer, b"", &limits);
        assert!(matches!(refusal, Err(Error::TokenBytes)), "{refusal:?}");
    }
}

proptest! {
    #[test]
    fn size_limits_apply_independently_before_parsing(
        padding in 0..256_usize,
        proof in prop::collection::vec(any::<u8>(), 2..64),
    ) {
        let mut protected = b"{}".to_vec();
        protected.extend(std::iter::repeat_n(b' ', padding));
        let exact = Limits {
            input_bytes: NonZeroUsize::new(protected.len()).unwrap(),
            proof_bytes: NonZeroUsize::new(proof.len()).unwrap(),
            ..LIMITS
        };
        let smaller_input = Limits {
            input_bytes: NonZeroUsize::new(protected.len() - 1).unwrap(),
            ..exact
        };
        let smaller_proof = Limits {
            proof_bytes: NonZeroUsize::new(proof.len() - 1).unwrap(),
            ..exact
        };
        let accepted = check(&protected, &proof, &exact);
        let input_refusal = check(&protected, &proof, &smaller_input);
        let proof_refusal = check(&protected, &proof, &smaller_proof);
        prop_assert!(accepted.is_ok(), "{accepted:?}");
        prop_assert!(matches!(input_refusal, Err(Error::InputBytes)), "{input_refusal:?}");
        prop_assert!(matches!(proof_refusal, Err(Error::ProofBytes)), "{proof_refusal:?}");

        protected[0] = b'!';
        let input_refusal = check(&protected, &proof, &smaller_input);
        let proof_refusal = check(&protected, &proof, &smaller_proof);
        prop_assert!(matches!(input_refusal, Err(Error::InputBytes)), "{input_refusal:?}");
        prop_assert!(matches!(proof_refusal, Err(Error::ProofBytes)), "{proof_refusal:?}");
    }

    #[test]
    fn nesting_counts_the_envelope_metadata_and_inner_arrays(arrays in 0..16_usize) {
        let protected = format!(
            r#"{{"bombay":{{"payload":{}null{}}}}}"#,
            "[".repeat(arrays),
            "]".repeat(arrays),
        );
        let depth = arrays + 2;
        let exact = Limits {
            nesting: NonZeroUsize::new(depth).unwrap(),
            ..LIMITS
        };
        let shallower = Limits {
            nesting: NonZeroUsize::new(depth - 1).unwrap(),
            ..exact
        };
        let accepted = check(protected.as_bytes(), b"", &exact);
        let refused = check(protected.as_bytes(), b"", &shallower);
        prop_assert!(accepted.is_ok(), "{accepted:?}");
        prop_assert!(matches!(refused, Err(Error::Nesting)), "{refused:?}");
    }
}
