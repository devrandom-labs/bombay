use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;

use bombay_domain_auth::{
    AuthorityFloor, AuthorityRevision, AuthorizationRefusal, CallerSession, PayloadMatch,
    PrincipalAid, ReplayRefusal, ReplayWindow, RequestSequence, RevocationFloorState,
    RevocationFloors, RuntimeSessionId, compare_protected_bytes,
};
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
    /// However many keys are revoked, no key is accepted below its highest floor,
    /// permanent revocation refuses even `u64::MAX`, and until a floor is displaced
    /// no key is refused at or above its finite floor.
    #[test]
    fn revocation_floors_never_accept_a_revoked_revision(
        capacity in 1..4_usize,
        revocations in prop::collection::vec(
            (
                0..8_u8,
                prop_oneof![
                    (0..6_u64).prop_map(|v| AuthorityFloor::AtLeast(AuthorityRevision::new(v))),
                    (u64::MAX - 1..=u64::MAX).prop_map(|v| AuthorityFloor::AtLeast(AuthorityRevision::new(v))),
                    Just(AuthorityFloor::Revoked),
                ],
            ),
            0..40,
        ),
    ) {
        let mut floors = RevocationFloors::new(NonZeroUsize::new(capacity).unwrap());
        let mut reference = BTreeMap::<u8, AuthorityFloor>::new();
        for (key, minimum) in revocations {
            let highest = reference.entry(key).or_insert(AuthorityFloor::OPEN);
            *highest = minimum.max(*highest);
            let raised = floors.raise(key, minimum);
            // A displaced key is recorded again at the request; the overflow floor covers the rest.
            prop_assert!(raised >= minimum);
            // The returned floor is exactly the one that every later check applies.
            match raised {
                AuthorityFloor::AtLeast(rev) => {
                    prop_assert_eq!(floors.check(&key, rev), Ok(()));
                    if let Some(below) = rev.get().checked_sub(1) {
                        let refused = floors.check(&key, AuthorityRevision::new(below));
                        prop_assert_eq!(refused, Err(AuthorizationRefusal::Stale));
                    }
                }
                AuthorityFloor::Revoked => {
                    prop_assert_eq!(
                        floors.check(&key, AuthorityRevision::new(u64::MAX)),
                        Err(AuthorizationRefusal::Stale)
                    );
                }
            }

            reference.retain(|_, floor| !floor.is_open());
            let state = floors.state();
            prop_assert_eq!(state == RevocationFloorState::Exact, reference.len() <= capacity);
            for key in 0..8_u8 {
                let floor = reference.get(&key).copied().unwrap_or(AuthorityFloor::OPEN);
                match floor {
                    AuthorityFloor::AtLeast(rev) => {
                        if let Some(below) = rev.get().checked_sub(1) {
                            let refused = floors.check(&key, AuthorityRevision::new(below));
                            prop_assert_eq!(refused, Err(AuthorizationRefusal::Stale));
                            prop_assert!(floors.is_evicted(&key));
                        }
                        if state == RevocationFloorState::Exact {
                            prop_assert_eq!(floors.check(&key, rev), Ok(()));
                            prop_assert_eq!(floors.is_evicted(&key), !rev.is_zero());
                        }
                    }
                    AuthorityFloor::Revoked => {
                        prop_assert_eq!(
                            floors.check(&key, AuthorityRevision::new(u64::MAX)),
                            Err(AuthorizationRefusal::Stale)
                        );
                        prop_assert!(floors.is_evicted(&key));
                    }
                }
            }
        }
    }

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

const CALLER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const OTHER_CALLER: &str = "DG90aGVyLWNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn caller(principal: &str, runtime: &str) -> CallerSession {
    CallerSession {
        principal: principal
            .parse::<PrincipalAid>()
            .expect("valid caller identity"),
        runtime: RuntimeSessionId::try_from(Box::from(runtime)).expect("valid caller identity"),
    }
}

#[test]
fn an_authority_revision_keeps_its_exact_value() {
    for value in [0, 1, u64::MAX] {
        let revision = AuthorityRevision::from(value);
        assert_eq!(revision, AuthorityRevision::new(value));
        assert_eq!(revision.get(), value);
        assert_eq!(revision.to_string(), value.to_string());
        assert_eq!(revision.is_zero(), value == 0);
    }
}

#[test]
fn a_session_stays_tracked_when_capacity_is_exhausted() {
    let mut window = ReplayWindow::new(NonZeroUsize::new(3).unwrap());
    let first = caller(CALLER, "old-runtime");
    let second = caller(CALLER, "new-runtime");
    let third = caller(OTHER_CALLER, "old-runtime");
    let fourth = caller(OTHER_CALLER, "new-runtime");
    let mut sequence = RequestSequence::default();
    let zero = sequence.issue();
    let one = sequence.issue();
    assert_eq!(zero, Ok(0));
    assert_eq!(one, Ok(1));

    let exhausted = window.reserve(&fourth, u64::MAX);
    assert_eq!(exhausted, Err(ReplayRefusal::Exhausted));
    for session in [&first, &second, &third] {
        assert_eq!(window.inspect(session, 0), Ok(()));
        assert_eq!(window.inspect(session, 0), Ok(()));
        let first = window.reserve(session, 0);
        assert_eq!(first, Ok(()));
    }
    assert_eq!(
        window.inspect(&fourth, 0),
        Err(ReplayRefusal::SessionCapacity)
    );
    let full = window.reserve(&fourth, 0);
    assert_eq!(full, Err(ReplayRefusal::SessionCapacity));
    for session in [&first, &second, &third] {
        let duplicate = window.reserve(session, 0);
        let next = window.reserve(session, 1);
        assert_eq!(duplicate, Err(ReplayRefusal::Replayed));
        assert_eq!(next, Ok(()));
    }
}

#[test]
fn the_window_keeps_63_older_positions_and_handles_large_jumps() {
    let mut window = ReplayWindow::new(NonZeroUsize::MIN);
    let session = caller(CALLER, "runtime");
    let original = window.reserve(&session, 2);
    let high = window.reserve(&session, 65);
    let duplicate = window.reserve(&session, 2);
    let too_old = window.reserve(&session, 1);
    let reordered = window.reserve(&session, 3);
    let duplicate_reordered = window.reserve(&session, 3);
    let boundary_jump = window.reserve(&session, 129);
    let jump = window.reserve(&session, u64::MAX - 1);
    assert_eq!(original, Ok(()));
    assert_eq!(high, Ok(()));
    assert_eq!(duplicate, Err(ReplayRefusal::Replayed));
    assert_eq!(too_old, Err(ReplayRefusal::TooOld));
    assert_eq!(reordered, Ok(()));
    assert_eq!(duplicate_reordered, Err(ReplayRefusal::Replayed));
    assert_eq!(boundary_jump, Ok(()));
    assert_eq!(jump, Ok(()));
    assert_eq!(window.inspect(&session, 129), Err(ReplayRefusal::TooOld));
    assert_eq!(
        window.inspect(&session, u64::MAX - 1),
        Err(ReplayRefusal::Replayed)
    );
    assert_eq!(
        window.inspect(&session, u64::MAX),
        Err(ReplayRefusal::Exhausted)
    );
}

proptest! {
    #[test]
    fn replay_admission_matches_a_reference_set(
        observations in prop::collection::vec(
            (0..3_usize, prop_oneof![0..130_u64, u64::MAX - 130..=u64::MAX]), 1..100,
        ),
    ) {
        let callers = [caller(CALLER, "first"), caller(CALLER, "second"), caller(OTHER_CALLER, "first")];
        let mut reference = callers.each_ref().map(|_| BTreeSet::new());
        let mut window = ReplayWindow::new(NonZeroUsize::new(callers.len()).unwrap());
        for (index, sequence) in observations {
            let seen = &mut reference[index];
            let oldest = seen.last().copied().unwrap_or(0_u64).saturating_sub(63);
            let expected = if sequence == u64::MAX {
                Err(ReplayRefusal::Exhausted)
            } else if sequence < oldest {
                Err(ReplayRefusal::TooOld)
            } else if seen.contains(&sequence) {
                Err(ReplayRefusal::Replayed)
            } else {
                seen.insert(sequence);
                Ok(())
            };
            prop_assert_eq!(window.inspect(&callers[index], sequence), expected);
            let reserved = window.reserve(&callers[index], sequence);
            prop_assert_eq!(reserved, expected);
        }
    }
}
