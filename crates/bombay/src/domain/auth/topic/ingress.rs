//! The bounded subscriber ingress buffer and its overflow policies
//! (`TOPIC-03`).

use core::num::NonZeroUsize;
use std::collections::VecDeque;

use super::super::AuthorizationRefusal;
use super::{SubscriberOverflowNotice, SubscriberOverflowPolicy};

/// Terminal or active lifecycle state of a bounded topic subscriber ingress
/// buffer (`TOPIC-03`).
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TopicIngressState {
    Active,
    Overflowed { dropped: u64 },
    Revoked(AuthorizationRefusal),
    OwnerRetired,
    Closed,
}

/// Pair returned by [`BoundedTopicIngress::evict_oldest_and_replace`]
/// separating the newly admitted permit-bearing item from the evicted payload
/// dropped outside the lock.
#[must_use]
#[derive(Debug, Eq, PartialEq)]
pub struct RecycledIngressItem<Item, Evicted> {
    pub admitted: Item,
    pub evicted: Evicted,
}

/// Exact outcome of attempting one nonwaiting ingress admission.
#[must_use]
#[derive(Debug, Eq, PartialEq)]
pub enum TopicIngressPush<Item, Evicted = Item> {
    Admitted,
    EvictedOldest {
        evicted: Evicted,
        dropped_total: u64,
    },
    DroppedNewest {
        dropped_total: u64,
    },
    TrippedOverflow {
        dropped_total: u64,
        drained: Vec<Item>,
    },
    RejectedTerminal(TopicIngressState),
}

/// Pure single-queue bounded FIFO ring implementing all three
/// [`SubscriberOverflowPolicy`] modes atomically (`TOPIC-03`).
///
/// Layer 3 wraps ONE `BoundedTopicIngress<Charged<Sample>>` inside a short
/// `parking_lot::Mutex` (never held across `.await`) paired with
/// `Arc<Semaphore>` (`capacity + 1` permits) and separate `data_notify` +
/// `terminal_notify` `tokio::sync::Notify` handles.
#[derive(Debug)]
pub struct BoundedTopicIngress<Item> {
    queue: VecDeque<Item>,
    capacity: NonZeroUsize,
    policy: SubscriberOverflowPolicy,
    state: TopicIngressState,
    pending_dropped: u64,
    total_dropped: u64,
}

impl<Item> BoundedTopicIngress<Item> {
    /// Construct an empty active bounded ingress buffer.
    #[must_use]
    pub fn new(capacity: NonZeroUsize, policy: SubscriberOverflowPolicy) -> Self {
        Self {
            queue: VecDeque::new(),
            capacity,
            policy,
            state: TopicIngressState::Active,
            pending_dropped: 0,
            total_dropped: 0,
        }
    }

    /// Read the current lifecycle state of this ingress buffer.
    pub const fn state(&self) -> TopicIngressState {
        self.state
    }

    /// Read the configured bounded buffer capacity.
    #[must_use]
    pub const fn capacity(&self) -> NonZeroUsize {
        self.capacity
    }

    /// Read the configured overflow policy.
    #[must_use]
    pub const fn policy(&self) -> SubscriberOverflowPolicy {
        self.policy
    }

    /// Admit `item` directly (for pure tests and when the caller already holds
    /// a fresh permit).
    pub fn push(&mut self, item: Item) -> TopicIngressPush<Item> {
        if self.state != TopicIngressState::Active {
            return TopicIngressPush::RejectedTerminal(self.state);
        }
        if self.queue.len() < self.capacity.get() {
            self.queue.push_back(item);
            return TopicIngressPush::Admitted;
        }
        match self.policy {
            SubscriberOverflowPolicy::DropNewest | SubscriberOverflowPolicy::FailSubscription => {
                self.record_overflow()
            }
            SubscriberOverflowPolicy::DropOldest => {
                let Some(evicted) = self.queue.pop_front() else {
                    self.queue.push_back(item);
                    return TopicIngressPush::Admitted;
                };
                self.queue.push_back(item);
                let dropped_total = self.increment_dropped();
                TopicIngressPush::EvictedOldest {
                    evicted,
                    dropped_total,
                }
            }
        }
    }

    /// Atomic `DropOldest` eviction + permit-recycling admission in ONE
    /// state-machine step: checks `state == Active`, pops the oldest buffered
    /// item, invokes `recycle(oldest)` which returns
    /// `RecycledIngressItem { admitted, evicted }`, pushes `admitted`,
    /// increments dropped counters, and returns
    /// `EvictedOldest { evicted, dropped_total }` so the caller drops `evicted`
    /// strictly **outside** the mutex. If the queue is empty (all permits held
    /// in-flight) or policy is not `DropOldest`, delegates cleanly to
    /// [`Self::record_overflow`].
    pub fn evict_oldest_and_replace<Evicted, Recycle>(
        &mut self,
        recycle: Recycle,
    ) -> TopicIngressPush<Item, Evicted>
    where
        Recycle: FnOnce(Item) -> RecycledIngressItem<Item, Evicted>,
    {
        if self.state != TopicIngressState::Active {
            return TopicIngressPush::RejectedTerminal(self.state);
        }
        if self.policy != SubscriberOverflowPolicy::DropOldest {
            return self.record_overflow();
        }
        let Some(oldest) = self.queue.pop_front() else {
            return self.record_overflow();
        };
        let RecycledIngressItem { admitted, evicted } = recycle(oldest);
        self.queue.push_back(admitted);
        let dropped_total = self.increment_dropped();
        TopicIngressPush::EvictedOldest {
            evicted,
            dropped_total,
        }
    }

    /// Record a capacity overflow when no fresh slot is available (handles
    /// `DropNewest`, `DropOldest` when queue is empty, and `FailSubscription`
    /// which latches `Overflowed` and returns all buffered items to drop
    /// outside the mutex).
    pub fn record_overflow<Evicted>(&mut self) -> TopicIngressPush<Item, Evicted> {
        if self.state != TopicIngressState::Active {
            return TopicIngressPush::RejectedTerminal(self.state);
        }
        let dropped_total = self.increment_dropped();
        match self.policy {
            SubscriberOverflowPolicy::DropNewest | SubscriberOverflowPolicy::DropOldest => {
                TopicIngressPush::DroppedNewest { dropped_total }
            }
            SubscriberOverflowPolicy::FailSubscription => {
                let drained = self.queue.drain(..).collect();
                self.state = TopicIngressState::Overflowed {
                    dropped: dropped_total,
                };
                TopicIngressPush::TrippedOverflow {
                    dropped_total,
                    drained,
                }
            }
        }
    }

    /// Pop the next buffered item in FIFO order.
    #[must_use]
    pub fn pop(&mut self) -> Option<Item> {
        self.queue.pop_front()
    }

    /// Take and reset any accumulated overflow notice (only called when
    /// delivering a verified message, so notices persist across rejected/forged
    /// samples).
    #[must_use]
    pub fn take_overflow_notice(&mut self) -> Option<SubscriberOverflowNotice> {
        if self.pending_dropped == 0 {
            return None;
        }
        let dropped_count = core::mem::take(&mut self.pending_dropped);
        Some(SubscriberOverflowNotice {
            policy: self.policy,
            dropped_count,
        })
    }

    /// Latch a terminal state (`Closed`, `OwnerRetired`, `Revoked`, or
    /// `Overflowed`) if still `Active`, returning all buffered items so the
    /// caller drops them outside the mutex.
    #[must_use]
    pub fn terminate(&mut self, terminal: TopicIngressState) -> Vec<Item> {
        if terminal == TopicIngressState::Active || self.state != TopicIngressState::Active {
            return Vec::new();
        }
        self.state = terminal;
        self.queue.drain(..).collect()
    }

    /// Number of currently buffered items.
    #[must_use]
    pub fn len(&self) -> usize {
        self.queue.len()
    }

    /// Return whether no items are currently buffered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    const fn increment_dropped(&mut self) -> u64 {
        self.pending_dropped = self.pending_dropped.saturating_add(1);
        self.total_dropped = self.total_dropped.saturating_add(1);
        self.total_dropped
    }
}
