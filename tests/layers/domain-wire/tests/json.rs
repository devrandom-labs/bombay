use bombay_domain_wire::json::{Error, Limits, check};
use proptest::prelude::*;
use std::num::NonZeroUsize;

const LIMITS: Limits = Limits {
    input_bytes: NonZeroUsize::new(512).unwrap(),
    proof_bytes: NonZeroUsize::new(64).unwrap(),
    token_bytes: NonZeroUsize::new(32).unwrap(),
    nesting: NonZeroUsize::new(4).unwrap(),
    parser_states: NonZeroUsize::new(64).unwrap(),
};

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
