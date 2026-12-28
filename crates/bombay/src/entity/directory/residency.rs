//! Which represented slots could make room for a new entity.

use core::hash::{BuildHasher, Hash};
use core::iter;
use std::sync::PoisonError;

use tokio::time::Instant;

use super::super::lifecycle::ReservationCount;
use super::super::{ActivationId, EntityId, EntitySlot, Residency};
use super::{LocalDirectory, Slot, SlotState};

/// Whether one slot could make room for a new entity.
pub(in crate::entity) enum SlotResidency {
    /// No incarnation admits work, so there is none to evict.
    NotActive,
    /// The active incarnation has commands on their way to it, queued or running.
    Busy(ActivationId),
    /// The active incarnation waits with nothing to do.
    Idle(IdleActivation),
}

pub(in crate::entity) struct IdleActivation {
    activation: ActivationId,
    since: Instant,
}

/// The resident a capacity scan chose, which can change before it is drained.
pub(in crate::entity) struct IdleResident<Id> {
    pub(in crate::entity) id: EntityId<Id>,
    pub(in crate::entity) activation: ActivationId,
}

impl<C, E: Clone, L> Slot<C, E, L> {
    fn residency(&self, measure: impl Fn(&L) -> Residency) -> SlotResidency {
        let execution = self
            .execution
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let SlotState::Ready(EntitySlot::Active(active)) = &execution.state else {
            return SlotResidency::NotActive;
        };
        let activation = active.activation_id();
        match (active.reservations(), measure(active.lease())) {
            (ReservationCount::Drained, Residency::Idle { since }) => {
                SlotResidency::Idle(IdleActivation { activation, since })
            }
            (ReservationCount::Pending(_), _) | (_, Residency::Busy) => {
                SlotResidency::Busy(activation)
            }
        }
    }
}

impl<I, C, E, L, S> LocalDirectory<I, C, E, L, S>
where
    I: Eq + Hash + Clone,
    E: Clone,
    S: BuildHasher,
{
    /// Whether the slot of `entity_id` could be evicted now; an absent slot is not active.
    pub(in crate::entity) fn residency(
        &self,
        entity_id: &EntityId<I>,
        measure: impl Fn(&L) -> Residency,
    ) -> SlotResidency {
        let slot = self.shards[self.shard_index(entity_id)]
            .lock()
            .expect("directory shard lock poisoned")
            .get(entity_id)
            .cloned();
        slot.map_or(SlotResidency::NotActive, |slot| slot.residency(measure))
    }

    /// Every shard index once: the shard of `entity_id`, then the others in order.
    pub(in crate::entity) fn shards_from(
        &self,
        entity_id: &EntityId<I>,
    ) -> impl Iterator<Item = usize> {
        let first = self.shard_index(entity_id);
        iter::once(first).chain((0..self.shards.len()).filter(move |shard| *shard != first))
    }

    /// The resident of `shard` that has been idle longest.
    pub(in crate::entity) fn longest_idle(
        &self,
        shard: usize,
        measure: impl Fn(&L) -> Residency,
    ) -> Option<IdleResident<I>> {
        // No path locks a shard while it holds a slot, so slots can be read here.
        let entries = self.shards[shard]
            .lock()
            .expect("directory shard lock poisoned");
        entries
            .iter()
            .filter_map(|(id, slot)| match slot.residency(&measure) {
                SlotResidency::Idle(idle) => Some((id, idle)),
                SlotResidency::Busy(_) | SlotResidency::NotActive => None,
            })
            .min_by_key(|(_, idle)| idle.since)
            .map(|(id, idle)| IdleResident {
                id: id.clone(),
                activation: idle.activation,
            })
    }
}
