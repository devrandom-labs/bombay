use bombay_domain_auth::{PayloadMatch, compare_protected_bytes};
use proptest::prelude::*;
use proptest::sample::Index;

#[test]
fn empty_payloads_match() {
    assert_eq!(
        compare_protected_bytes(&[], &[]),
        PayloadMatch::IdenticalBytes
    );
}

#[test]
fn different_bytes_with_the_same_checksum_conflict() {
    // This 64-bit polynomial checksum collides for Aa and BB.
    let checksum = |bytes: &[u8]| {
        bytes.iter().fold(0_u64, |hash, &byte| {
            hash.wrapping_mul(31).wrapping_add(u64::from(byte))
        })
    };
    let original = b"Aa";
    let candidate = b"BB";
    assert_eq!(checksum(original), checksum(candidate));
    assert_eq!(
        compare_protected_bytes(original, candidate),
        PayloadMatch::ConflictingBytes
    );
}

proptest! {
    #[test]
    fn equal_payloads_in_separate_buffers_match(original in prop::collection::vec(any::<u8>(), 1..256)) {
        let candidate = original.clone();
        prop_assert_eq!(compare_protected_bytes(&original, &candidate), PayloadMatch::IdenticalBytes);
    }

    #[test]
    fn changing_one_bit_conflicts(
        original in prop::collection::vec(any::<u8>(), 1..256),
        position in any::<Index>(),
        bit in 0..8_u32,
    ) {
        let mut candidate = original.clone();
        candidate[position.index(original.len())] ^= 1 << bit;
        prop_assert_eq!(compare_protected_bytes(&original, &candidate), PayloadMatch::ConflictingBytes);
    }

    #[test]
    fn proper_prefix_and_suffix_conflict(
        original in prop::collection::vec(any::<u8>(), 1..256),
        position in any::<Index>(),
    ) {
        let split = position.index(original.len());
        let prefix = &original[..split];
        let suffix = &original[split + 1..];
        for shortened in [prefix, suffix] {
            prop_assert_eq!(compare_protected_bytes(&original, shortened), PayloadMatch::ConflictingBytes);
            prop_assert_eq!(compare_protected_bytes(shortened, &original), PayloadMatch::ConflictingBytes);
        }
    }
}
