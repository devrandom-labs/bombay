//! Bounded, sequence-ordered history a [`TopicPublisher`](super::TopicPublisher)
//! answers replay queries from.

use core::num::NonZeroUsize;
use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;

use parking_lot::Mutex;

use super::super::admission::TopicReplayedFrame;
use crate::ports::topic::SequenceExhausted;

/// The frames after a requested sequence are no longer all held.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("replay history starts at sequence {floor}")]
pub(in super::super) struct ReplayTruncated {
    /// Every frame below this sequence has left the history.
    pub(in super::super) floor: u64,
}

struct ReplayHistory {
    /// Ascending by sequence.
    frames: VecDeque<TopicReplayedFrame>,
    capacity: NonZeroUsize,
    /// One past the highest sequence that left the history; `None` while
    /// nothing has.
    floor: Option<u64>,
    /// Sequences issued and neither stored nor given up.
    in_flight: BTreeSet<u64>,
}

impl ReplayHistory {
    /// Insert `frame` at its place by sequence. A full history keeps its
    /// highest sequences.
    fn insert(&mut self, frame: TopicReplayedFrame) {
        let position = self
            .frames
            .partition_point(|held| held.sequence < frame.sequence);
        let full = self.frames.len() >= self.capacity.get();
        if full && position == 0 {
            self.forget(frame.sequence);
            return;
        }
        self.frames.insert(position, frame);
        if full && let Some(evicted) = self.frames.pop_front() {
            self.forget(evicted.sequence);
        }
    }

    fn forget(&mut self, sequence: u64) {
        // A mesh never issues `u64::MAX`, so the successor always exists.
        self.floor = self.floor.max(sequence.checked_add(1));
    }

    fn page(
        &self,
        after: Option<u64>,
        budget_bytes: usize,
    ) -> Result<Vec<TopicReplayedFrame>, ReplayTruncated> {
        if let (Some(after), Some(floor)) = (after, self.floor)
            && after.checked_add(1).is_some_and(|next| next < floor)
        {
            return Err(ReplayTruncated { floor });
        }
        let start = after.map_or(0, |after| {
            self.frames.partition_point(|held| held.sequence <= after)
        });
        let watermark = self.in_flight.first().copied();
        let mut remaining = Some(budget_bytes);
        Ok(self
            .frames
            .range(start..)
            .take_while(|held| watermark.is_none_or(|lowest| held.sequence < lowest))
            .take_while(|held| {
                let within = remaining.is_some();
                remaining = remaining.and_then(|left| left.checked_sub(held.payload_json.len()));
                within
            })
            .cloned()
            .collect())
    }
}

/// The replay history a publisher's concurrent publications and its admission
/// gate share.
#[derive(Clone)]
pub(in super::super) struct ReplayRing {
    history: Arc<Mutex<ReplayHistory>>,
}

impl ReplayRing {
    pub(super) fn new(capacity: NonZeroUsize) -> Self {
        Self {
            history: Arc::new(Mutex::new(ReplayHistory {
                frames: VecDeque::new(),
                capacity,
                floor: None,
                in_flight: BTreeSet::new(),
            })),
        }
    }

    /// Issue the next sequence with `issue` and hold replay below it until
    /// its frame is stored or given up.
    ///
    /// The sequence is issued under the history's lock: a later sequence
    /// stored between issuing and recording this one would otherwise be
    /// readable, and a subscriber resuming after it would never see this one.
    pub(super) fn issue(
        &self,
        issue: impl FnOnce() -> Result<u64, SequenceExhausted>,
    ) -> Result<IssuedSequence, SequenceExhausted> {
        let mut history = self.history.lock();
        let sequence = issue()?;
        let _newly_issued = history.in_flight.insert(sequence);
        drop(history);
        Ok(IssuedSequence {
            ring: self.clone(),
            sequence,
        })
    }

    /// Frames strictly after `after`, ascending, stopping below the lowest
    /// sequence still being published and one frame past `budget_bytes` of
    /// payload, so a caller that fills its reply sees that more remain.
    ///
    /// `after: None` asks for whatever is held, which is never truncated.
    ///
    /// # Errors
    /// Returns [`ReplayTruncated`] when a frame after `after` was evicted.
    pub(in super::super) fn page(
        &self,
        after: Option<u64>,
        budget_bytes: usize,
    ) -> Result<Vec<TopicReplayedFrame>, ReplayTruncated> {
        self.history.lock().page(after, budget_bytes)
    }
}

/// One issued sequence replay waits for, until its frame is
/// [stored](Self::store) or this is dropped.
#[must_use = "dropping an issued sequence gives it up"]
pub(super) struct IssuedSequence {
    ring: ReplayRing,
    sequence: u64,
}

impl IssuedSequence {
    pub(super) const fn sequence(&self) -> u64 {
        self.sequence
    }

    /// Make this sequence's frame replayable.
    pub(super) fn store(self, payload_json: Box<str>) {
        self.ring.history.lock().insert(TopicReplayedFrame {
            sequence: self.sequence,
            payload_json,
        });
    }
}

impl Drop for IssuedSequence {
    fn drop(&mut self) {
        let _was_in_flight = self.ring.history.lock().in_flight.remove(&self.sequence);
    }
}

#[cfg(test)]
#[path = "../../../../tests/remote_topic_publisher_whitebox/replay.rs"]
mod tests;
