//! Whitebox tests of the publisher replay ring.

use super::*;

const UNBOUNDED: usize = usize::MAX;

fn ring(capacity: usize) -> ReplayRing {
    ReplayRing::new(NonZeroUsize::new(capacity).expect("positive capacity"))
}

fn issued(ring: &ReplayRing, sequence: u64) -> IssuedSequence {
    ring.issue(|| Ok(sequence)).expect("sequence issued")
}

fn stored(capacity: usize, completions: impl IntoIterator<Item = u64>) -> ReplayRing {
    let ring = ring(capacity);
    for sequence in completions {
        issued(&ring, sequence).store(Box::from("null"));
    }
    ring
}

fn after(ring: &ReplayRing, after: Option<u64>) -> Result<Vec<u64>, ReplayTruncated> {
    ring.page(after, UNBOUNDED)
        .map(|frames| frames.iter().map(|frame| frame.sequence).collect())
}

#[test]
fn frames_completing_out_of_order_are_held_in_sequence_order() {
    assert_eq!(after(&stored(8, [2, 1, 3]), None), Ok(vec![1, 2, 3]));
    assert_eq!(
        after(&stored(8, [1, 4, 2, 5, 3]), None),
        Ok(vec![1, 2, 3, 4, 5])
    );
}

#[test]
fn a_full_history_keeps_its_highest_sequences_and_reports_its_floor() {
    for completions in [[5, 7, 6], [6, 7, 5]] {
        let ring = stored(2, completions);
        assert_eq!(after(&ring, None), Ok(vec![6, 7]));
        assert_eq!(after(&ring, Some(5)), Ok(vec![6, 7]));
        assert_eq!(after(&ring, Some(4)), Err(ReplayTruncated { floor: 6 }));
    }
}

#[test]
fn a_request_below_the_floor_is_truncated_and_not_empty() {
    let ring = stored(4, 1..=6);
    assert_eq!(after(&ring, Some(1)), Err(ReplayTruncated { floor: 3 }));
    assert_eq!(after(&ring, Some(2)), Ok(vec![3, 4, 5, 6]));
    assert_eq!(after(&ring, Some(6)), Ok(Vec::new()));
    assert_eq!(after(&ring, Some(u64::MAX)), Ok(Vec::new()));
}

#[test]
fn a_burst_loses_nothing_silently() {
    assert_eq!(
        after(&stored(2_000, 1..=2_000), Some(0)),
        Ok((1..=2_000).collect())
    );
    let overrun = stored(256, 1..=2_000);
    assert_eq!(
        after(&overrun, Some(0)),
        Err(ReplayTruncated { floor: 1_745 })
    );
    assert_eq!(after(&overrun, Some(1_744)), Ok((1_745..=2_000).collect()));
}

#[test]
fn a_page_stops_below_a_sequence_still_being_published() {
    let ring = stored(8, [4]);
    let fifth = issued(&ring, 5);
    issued(&ring, 6).store(Box::from("null"));
    assert_eq!(after(&ring, None), Ok(vec![4]));
    assert_eq!(after(&ring, Some(4)), Ok(Vec::new()));
    fifth.store(Box::from("null"));
    assert_eq!(after(&ring, Some(4)), Ok(vec![5, 6]));
}

#[test]
fn a_failed_publication_gives_its_sequence_up() {
    let ring = stored(8, [4]);
    let fifth = issued(&ring, 5);
    issued(&ring, 6).store(Box::from("null"));
    drop(fifth);
    assert_eq!(after(&ring, Some(4)), Ok(vec![6]));
}

#[test]
fn an_exhausted_sequence_space_leaves_nothing_in_flight() {
    let ring = stored(8, [4]);
    assert!(ring.issue(|| Err(SequenceExhausted)).is_err());
    assert_eq!(after(&ring, None), Ok(vec![4]));
}

#[test]
fn a_page_carries_one_frame_past_its_budget() {
    // Each stored payload is the four bytes `null`.
    let ring = stored(8, 1..=5);
    let sequences = |budget| {
        ring.page(None, budget).map(|frames| {
            frames
                .iter()
                .map(|frame| frame.sequence)
                .collect::<Vec<_>>()
        })
    };
    assert_eq!(sequences(0), Ok(vec![1]));
    assert_eq!(sequences(4), Ok(vec![1, 2]));
    assert_eq!(sequences(9), Ok(vec![1, 2, 3]));
}
