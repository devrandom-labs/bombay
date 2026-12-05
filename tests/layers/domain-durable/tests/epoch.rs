use std::num::NonZeroU64;

use bombay_domain_durable::{
    CommitPosition, CommitReceipt, HostingEpoch, StreamHead, StreamVersion, WriteFence,
    WriteRefusalReason,
};
use proptest::prelude::*;

fn epoch(value: u64) -> HostingEpoch {
    HostingEpoch::new(NonZeroU64::new(value).expect("nonzero hosting epoch"))
}

fn head(current: Option<HostingEpoch>, version: u64) -> StreamHead {
    StreamHead::new(current, StreamVersion::new(version))
}

#[test]
fn stream_head_exposes_the_observed_epoch_and_version_independently() {
    let recovered = head(Some(epoch(3)), 11);
    assert_eq!(recovered.epoch(), Some(epoch(3)));
    assert_eq!(recovered.version(), StreamVersion::new(11));

    let empty_authority = head(None, 7);
    assert_eq!(empty_authority.epoch(), None);
    assert_eq!(empty_authority.version(), StreamVersion::new(7));
}

#[test]
fn successor_stops_at_the_last_epoch() {
    assert_eq!(epoch(1).get().get(), 1);
    let last = epoch(u64::MAX - 1).checked_next().expect("last epoch");
    assert_eq!(last.get().get(), u64::MAX);
    let exhausted = last.checked_next();
    assert_eq!(exhausted, None);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn transaction_check_matches_authoritative_head(
        offered in 2u64..u64::MAX,
        authority in 0usize..=3,
        expected in any::<u64>(),
        candidate in any::<u64>(),
        version in 0usize..=1,
    ) {
        let matched = epoch(offered);
        let current = [None, Some(epoch(offered - 1)), Some(matched), Some(epoch(offered + 1))][authority];
        let observed = [expected, candidate][version];
        let fence = WriteFence::new(matched, StreamVersion::new(expected));
        prop_assert_eq!(fence.epoch(), matched);
        prop_assert_eq!(fence.expected().get(), expected);
        let checked = fence.check(head(current, observed));
        let distance = i128::from(observed) - i128::from(expected);
        match (authority, distance) {
            (2, 0) => prop_assert_eq!(checked, Ok(())),
            (2, _) => {
                let refusal = checked.expect_err("different version");
                let (mismatch, direction) = match refusal.reason() {
                    WriteRefusalReason::Conflict(mismatch) => (mismatch, 1),
                    WriteRefusalReason::VersionRegressed(mismatch) => (mismatch, -1),
                    other @ WriteRefusalReason::EpochFenced(_) => {
                        panic!("unexpected refusal: {other:?}");
                    }
                };
                prop_assert_eq!(i128::from(direction), distance.signum());
                prop_assert_eq!(mismatch.expected().get(), expected);
                prop_assert_eq!(mismatch.observed().get(), observed);
            }
            _ => {
                let refusal = checked.expect_err("nonmatching authority");
                let WriteRefusalReason::EpochFenced(mismatch) = refusal.reason() else {
                    panic!("epoch must take priority");
                };
                prop_assert_eq!(mismatch.offered(), matched);
                prop_assert_eq!(mismatch.current(), current);
            }
        }
    }

    #[test]
    fn retained_receipt_exposes_both_native_observations(
        version in any::<u64>(),
        position in any::<u64>(),
    ) {
        let receipt = CommitReceipt::new(StreamVersion::new(version), CommitPosition::new(position));
        prop_assert_eq!(receipt.version().get(), version);
        prop_assert_eq!(receipt.position().get(), position);
    }
}
