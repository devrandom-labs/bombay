//! Cross-peer fan-out aggregation over the per-peer outcomes the
//! [`ReplyCollector`](super::ReplyCollector) settles.

use core::num::NonZeroUsize;
use std::collections::BTreeMap;

use super::collector::{
    CollectionCompleteness, ResponderDenial, ResponderReply, StreamTermination,
};
use super::{QueryLimits, ReadConsolidation, ResponderKey};

/// Settled per-peer verified outcome fed into cross-peer [`FanOutCollector`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PeerFanOutOutcome<Output> {
    Replied(Vec<ResponderReply<Output>>),
    Denied(ResponderDenial),
}

/// Step directive returned by [`FanOutCollector::ingest`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FanOutDecision {
    /// Keep collecting from remaining peer tasks.
    Continue,
    /// Cross-peer bound or `FirstVerified` satisfied; abort remaining peer tasks without recording
    /// cancelled peers as failures.
    SettleNow,
}

/// Aggregated pure `sans-IO` fan-out outcome produced by [`FanOutCollector::finish`].
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CollectedFanOut<Output> {
    pub replies: Vec<ResponderReply<Output>>,
    pub denials: Vec<ResponderDenial>,
    pub completeness: CollectionCompleteness,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FanOutProgress {
    Collecting,
    BoundReached,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BoundedReadMode {
    PreserveAll,
    LatestByResponder,
}

#[derive(Debug)]
enum RepliedSlot<Output> {
    PreserveAll(Vec<ResponderReply<Output>>),
    Latest(ResponderReply<Output>),
}

#[derive(Debug)]
enum FanOutSlot<Output> {
    Replied(RepliedSlot<Output>),
    Denied(ResponderDenial),
}

#[derive(Debug)]
enum FanOutState<Output> {
    FirstVerified {
        first_reply: Option<ResponderReply<Output>>,
        denials: BTreeMap<ResponderKey, ResponderDenial>,
    },
    Bounded {
        mode: BoundedReadMode,
        slots: BTreeMap<ResponderKey, FanOutSlot<Output>>,
    },
}

/// Cross-peer pure `sans-IO` fan-out aggregator isolating per-peer faults and enforcing
/// `max_responders` and [`ReadConsolidation`] across peers (`QUERY-01..05`).
#[derive(Debug)]
pub struct FanOutCollector<Output> {
    effective_cap: usize,
    limits: QueryLimits,
    progress: FanOutProgress,
    state: FanOutState<Output>,
}

impl<Output> FanOutCollector<Output> {
    /// Construct a new cross-peer fan-out collector bounded by `min(max_responders, limits.max_fan_out_responders)`.
    #[must_use]
    pub fn new(
        consolidation: ReadConsolidation,
        max_responders: NonZeroUsize,
        limits: QueryLimits,
    ) -> Self {
        let state = match consolidation {
            ReadConsolidation::FirstVerified => FanOutState::FirstVerified {
                first_reply: None,
                denials: BTreeMap::new(),
            },
            ReadConsolidation::None => FanOutState::Bounded {
                mode: BoundedReadMode::PreserveAll,
                slots: BTreeMap::new(),
            },
            ReadConsolidation::LatestByResponder => FanOutState::Bounded {
                mode: BoundedReadMode::LatestByResponder,
                slots: BTreeMap::new(),
            },
        };
        Self {
            effective_cap: max_responders
                .get()
                .min(limits.max_fan_out_responders.get()),
            limits,
            progress: FanOutProgress::Collecting,
            state,
        }
    }

    /// Ingest one settled peer's verified outcome; `remaining_peers` is the count of peer tasks
    /// still in flight so [`CollectionCompleteness::ResponderBoundReached`] vs
    /// [`CollectionCompleteness::Complete`] is classified accurately.
    pub fn ingest(
        &mut self,
        outcome: PeerFanOutOutcome<Output>,
        remaining_peers: usize,
    ) -> FanOutDecision {
        let bounds = FanOutBounds {
            effective_cap: self.effective_cap,
            max_fan_out: self.limits.max_fan_out_responders.get(),
            max_replies: self.limits.max_replies_per_query.get(),
            remaining_peers,
        };
        match &mut self.state {
            FanOutState::FirstVerified {
                first_reply,
                denials,
            } => ingest_first_verified(first_reply, denials, &mut self.progress, bounds, outcome),
            FanOutState::Bounded { mode, slots } => {
                ingest_bounded(*mode, slots, &mut self.progress, bounds, outcome)
            }
        }
    }

    /// Finalize the fan-out aggregation into replies, denials, and completeness status.
    pub fn finish(self, termination: StreamTermination) -> CollectedFanOut<Output> {
        let completeness = match (self.progress, termination) {
            (FanOutProgress::BoundReached, _) => CollectionCompleteness::ResponderBoundReached,
            (FanOutProgress::Collecting, StreamTermination::DeadlineExpired) => {
                CollectionCompleteness::DeadlineExpired
            }
            (FanOutProgress::Collecting, StreamTermination::Closed) => {
                CollectionCompleteness::Complete
            }
        };
        match self.state {
            FanOutState::FirstVerified {
                first_reply,
                denials,
            } => CollectedFanOut {
                replies: first_reply.into_iter().collect(),
                denials: denials.into_values().collect(),
                completeness,
            },
            FanOutState::Bounded { slots, .. } => {
                let mut replies = Vec::new();
                let mut denials = Vec::new();
                for slot in slots.into_values() {
                    match slot {
                        FanOutSlot::Replied(RepliedSlot::PreserveAll(mut items)) => {
                            replies.append(&mut items);
                        }
                        FanOutSlot::Replied(RepliedSlot::Latest(item)) => {
                            replies.push(item);
                        }
                        FanOutSlot::Denied(denial) => denials.push(denial),
                    }
                }
                CollectedFanOut {
                    replies,
                    denials,
                    completeness,
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
struct FanOutBounds {
    effective_cap: usize,
    max_fan_out: usize,
    max_replies: usize,
    remaining_peers: usize,
}

fn ingest_first_verified<Output>(
    first_reply: &mut Option<ResponderReply<Output>>,
    denials: &mut BTreeMap<ResponderKey, ResponderDenial>,
    progress: &mut FanOutProgress,
    bounds: FanOutBounds,
    outcome: PeerFanOutOutcome<Output>,
) -> FanOutDecision {
    if first_reply.is_some() {
        *progress = FanOutProgress::BoundReached;
        return FanOutDecision::SettleNow;
    }
    match outcome {
        PeerFanOutOutcome::Replied(replies) => {
            let mut iter = replies.into_iter();
            if let Some(first) = iter.next() {
                denials.remove(&first.responder.key());
                *first_reply = Some(first);
                if bounds.remaining_peers > 0 || iter.next().is_some() {
                    *progress = FanOutProgress::BoundReached;
                }
                FanOutDecision::SettleNow
            } else {
                FanOutDecision::Continue
            }
        }
        PeerFanOutOutcome::Denied(denial) => {
            let key = denial.responder.key();
            if !denials.contains_key(&key) {
                if denials.len() == bounds.max_fan_out {
                    *progress = FanOutProgress::BoundReached;
                } else {
                    denials.insert(key, denial);
                }
            }
            FanOutDecision::Continue
        }
    }
}

fn ingest_bounded<Output>(
    mode: BoundedReadMode,
    slots: &mut BTreeMap<ResponderKey, FanOutSlot<Output>>,
    progress: &mut FanOutProgress,
    bounds: FanOutBounds,
    outcome: PeerFanOutOutcome<Output>,
) -> FanOutDecision {
    if *progress == FanOutProgress::BoundReached {
        return FanOutDecision::SettleNow;
    }
    match outcome {
        PeerFanOutOutcome::Replied(incoming) => {
            for reply in incoming {
                let key = reply.responder.key();
                if let Some(slot) = slots.get_mut(&key) {
                    update_bounded_slot(slot, reply, bounds.max_replies);
                } else {
                    if slots.len() == bounds.effective_cap {
                        *progress = FanOutProgress::BoundReached;
                        return FanOutDecision::SettleNow;
                    }
                    let new_slot = match mode {
                        BoundedReadMode::PreserveAll => {
                            FanOutSlot::Replied(RepliedSlot::PreserveAll(vec![reply]))
                        }
                        BoundedReadMode::LatestByResponder => {
                            FanOutSlot::Replied(RepliedSlot::Latest(reply))
                        }
                    };
                    slots.insert(key, new_slot);
                }
            }
        }
        PeerFanOutOutcome::Denied(denial) => {
            let key = denial.responder.key();
            if !slots.contains_key(&key) {
                if slots.len() == bounds.effective_cap {
                    *progress = FanOutProgress::BoundReached;
                    return FanOutDecision::SettleNow;
                }
                slots.insert(key, FanOutSlot::Denied(denial));
            }
        }
    }
    if slots.len() == bounds.effective_cap && bounds.remaining_peers > 0 {
        *progress = FanOutProgress::BoundReached;
        FanOutDecision::SettleNow
    } else {
        FanOutDecision::Continue
    }
}

fn update_bounded_slot<Output>(
    slot: &mut FanOutSlot<Output>,
    reply: ResponderReply<Output>,
    max_replies: usize,
) {
    match slot {
        FanOutSlot::Replied(RepliedSlot::PreserveAll(existing)) => {
            if existing.len() < max_replies {
                existing.push(reply);
            }
        }
        FanOutSlot::Replied(RepliedSlot::Latest(existing)) => {
            if reply.responder.epoch >= existing.responder.epoch {
                *existing = reply;
            }
        }
        FanOutSlot::Denied(_) => {}
    }
}
