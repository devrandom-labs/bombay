//! Single-queue bounded ingress and pre-charge header filtering for
//! [`TopicSubscriber`](super::TopicSubscriber) (`TOPIC-03`).

use core::num::NonZeroUsize;
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::{Notify, Semaphore};
use zenoh::sample::{Sample, SampleKind};

use super::super::ingress::{Charged, IngressError, try_charge};
use crate::domain::wire::json;
use crate::ports::topic::{
    BoundedTopicIngress, RecycledIngressItem, SubscriberOverflowPolicy, TopicIngressPush,
    TopicIngressState, TopicSubscriptionEnd,
};

pub(super) struct TopicIngressShared {
    pub(super) ingress: Mutex<BoundedTopicIngress<Charged<Sample>>>,
    capacity: NonZeroUsize,
    policy: SubscriberOverflowPolicy,
    permits: Arc<Semaphore>,
    pub(super) data_notify: Notify,
    pub(super) terminal_notify: Notify,
}

impl TopicIngressShared {
    pub(super) fn new(capacity: NonZeroUsize, policy: SubscriberOverflowPolicy) -> Self {
        // `capacity` permits for queued samples plus `1` for `&mut self` `recv()` in-flight verification.
        let total_permits = capacity.get().saturating_add(1).min(Semaphore::MAX_PERMITS);
        Self {
            ingress: Mutex::new(BoundedTopicIngress::new(capacity, policy)),
            capacity,
            policy,
            permits: Arc::new(Semaphore::new(total_permits)),
            data_notify: Notify::new(),
            terminal_notify: Notify::new(),
        }
    }

    pub(super) fn latch_terminal(&self, terminal: TopicIngressState) -> TopicSubscriptionEnd {
        let (final_state, drained) = {
            let mut ingress = self.ingress.lock();
            let drained = ingress.terminate(terminal);
            (ingress.state(), drained)
        };
        // Drop drained `Charged<Sample>` values strictly outside the mutex.
        drop(drained);
        self.terminal_notify.notify_one();
        self.data_notify.notify_one();
        ingress_state_to_end(final_state).unwrap_or(TopicSubscriptionEnd::Closed)
    }

    pub(super) fn current_terminal(&self) -> Option<TopicSubscriptionEnd> {
        let state = {
            let ingress = self.ingress.lock();
            ingress.state()
        };
        ingress_state_to_end(state)
    }

    pub(super) fn admit_sample(&self, sample: Sample) {
        let mut dropped_sample = None;
        let mut evicted_sample = None;
        let mut drained_items = Vec::new();
        let mut wake_data = false;
        let mut wake_terminal = false;
        {
            let mut ingress = self.ingress.lock();
            if ingress.state() != TopicIngressState::Active {
                dropped_sample = Some(sample);
            } else if ingress.len() < self.capacity.get() {
                match try_charge(&self.permits, sample) {
                    Ok(charged) => match ingress.push(charged) {
                        TopicIngressPush::Admitted => {
                            wake_data = true;
                        }
                        TopicIngressPush::EvictedOldest { evicted, .. } => {
                            drained_items.push(evicted);
                            wake_data = true;
                        }
                        TopicIngressPush::DroppedNewest { .. }
                        | TopicIngressPush::RejectedTerminal(_) => {}
                        TopicIngressPush::TrippedOverflow { drained, .. } => {
                            drained_items = drained;
                            wake_terminal = true;
                            wake_data = true;
                        }
                    },
                    Err(IngressError::Capacity { original, .. }) => {
                        dropped_sample = Some(original);
                        if let TopicIngressPush::TrippedOverflow { drained, .. } =
                            ingress.record_overflow::<Sample>()
                        {
                            drained_items = drained;
                            wake_terminal = true;
                            wake_data = true;
                        }
                    }
                    Err(IngressError::Queue { .. }) => {}
                }
            } else if self.policy == SubscriberOverflowPolicy::DropOldest {
                match ingress.evict_oldest_and_replace(|oldest| RecycledIngressItem {
                    admitted: Charged {
                        original: sample,
                        permit: oldest.permit,
                    },
                    evicted: oldest.original,
                }) {
                    TopicIngressPush::EvictedOldest { evicted, .. } => {
                        evicted_sample = Some(evicted);
                        wake_data = true;
                    }
                    TopicIngressPush::TrippedOverflow { drained, .. } => {
                        drained_items = drained;
                        wake_terminal = true;
                        wake_data = true;
                    }
                    TopicIngressPush::Admitted
                    | TopicIngressPush::DroppedNewest { .. }
                    | TopicIngressPush::RejectedTerminal(_) => {}
                }
            } else {
                dropped_sample = Some(sample);
                if let TopicIngressPush::TrippedOverflow { drained, .. } =
                    ingress.record_overflow::<Sample>()
                {
                    drained_items = drained;
                    wake_terminal = true;
                    wake_data = true;
                }
            }
        }
        // Dispose rejected/evicted/drained samples strictly outside the mutex.
        drop(dropped_sample);
        drop(evicted_sample);
        drop(drained_items);
        if wake_terminal {
            self.terminal_notify.notify_one();
        }
        if wake_data {
            self.data_notify.notify_one();
        }
    }
}

pub(super) const fn ingress_state_to_end(state: TopicIngressState) -> Option<TopicSubscriptionEnd> {
    match state {
        TopicIngressState::Active => None,
        TopicIngressState::Closed => Some(TopicSubscriptionEnd::Closed),
        TopicIngressState::OwnerRetired => Some(TopicSubscriptionEnd::OwnerRetired),
        TopicIngressState::Revoked(refusal) => Some(TopicSubscriptionEnd::Revoked(refusal)),
        TopicIngressState::Overflowed { dropped } => {
            Some(TopicSubscriptionEnd::Overflowed { dropped })
        }
    }
}

fn sample_header_admissible(
    sample: &Sample,
    expected_route_key: &str,
    limits: &json::Limits,
) -> bool {
    if sample.kind() != SampleKind::Put {
        return false;
    }
    // Reject mismatched/wildcard key expressions before inspecting payload or charging permits.
    if sample.key_expr().as_str() != expected_route_key {
        return false;
    }
    let Some(attachment) = sample.attachment() else {
        return false;
    };
    sample.payload().len() <= limits.input_bytes.get()
        && attachment.len() <= limits.proof_bytes.get()
}

pub(super) fn admit_filtered_sample(
    shared: &TopicIngressShared,
    sample: Sample,
    expected_route_key: &str,
    limits: &json::Limits,
) {
    if !sample_header_admissible(&sample, expected_route_key, limits) {
        return;
    }
    shared.admit_sample(sample);
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroUsize;

    use zenoh::key_expr::KeyExpr;
    use zenoh::sample::SampleBuilder;

    use super::*;

    #[test]
    fn filtered_ingress_rejects_wildcard_key_and_delete_without_charging_permits() {
        let expected_key = "bombay/v1-topic/dep-a/tenant-a/orders/created";
        let limits = json::Limits::default();
        let shared = TopicIngressShared::new(
            NonZeroUsize::new(1).expect("non-zero capacity"),
            SubscriberOverflowPolicy::FailSubscription,
        );

        let wildcard_sample = SampleBuilder::put(
            KeyExpr::try_from("bombay/v1-topic/**").expect("valid wildcard keyexpr"),
            b"{}".as_slice(),
        )
        .attachment(b"proof".as_slice())
        .into();
        admit_filtered_sample(&shared, wildcard_sample, expected_key, &limits);
        let state_after_wildcard = shared.current_terminal();
        assert_eq!(state_after_wildcard, None);
        assert_eq!(shared.permits.available_permits(), 2);

        let delete_sample =
            SampleBuilder::delete(KeyExpr::try_from(expected_key).expect("valid concrete keyexpr"))
                .attachment(b"proof".as_slice())
                .into();
        admit_filtered_sample(&shared, delete_sample, expected_key, &limits);
        let state_after_delete = shared.current_terminal();
        assert_eq!(state_after_delete, None);
        assert_eq!(shared.permits.available_permits(), 2);

        let valid_sample = SampleBuilder::put(
            KeyExpr::try_from(expected_key).expect("valid concrete keyexpr"),
            b"{}".as_slice(),
        )
        .attachment(b"proof".as_slice())
        .into();
        admit_filtered_sample(&shared, valid_sample, expected_key, &limits);
        assert_eq!(shared.permits.available_permits(), 1);
        assert_eq!(shared.current_terminal(), None);

        // Even with the 1-slot capacity saturated, another wildcard/delete frame
        // must NOT trip FailSubscription.
        let second_wildcard = SampleBuilder::put(
            KeyExpr::try_from("bombay/v1-topic/**").expect("valid wildcard keyexpr"),
            b"{}".as_slice(),
        )
        .attachment(b"proof".as_slice())
        .into();
        admit_filtered_sample(&shared, second_wildcard, expected_key, &limits);
        let second_delete =
            SampleBuilder::delete(KeyExpr::try_from(expected_key).expect("valid concrete keyexpr"))
                .attachment(b"proof".as_slice())
                .into();
        admit_filtered_sample(&shared, second_delete, expected_key, &limits);
        assert_eq!(shared.current_terminal(), None);
        assert_eq!(shared.permits.available_permits(), 1);
    }
}
