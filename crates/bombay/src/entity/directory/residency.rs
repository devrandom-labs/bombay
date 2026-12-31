//! Which represented slots could make room for a new entity.

use core::hash::{BuildHasher, Hash};
use core::iter;
use std::sync::PoisonError;

use tokio::time::Instant;

use super::super::lifecycle::{DrainProgress, ReservationCount};
use super::super::{ActivationId, EntityId, EntitySlot, Residency};
use super::{LocalDirectory, Slot, SlotState};

/// Whether one slot could make room for a new entity.
pub(in crate::entity) enum SlotResidency {
    /// No active or departing incarnation occupies this slot; an activation may still be in flight.
    NotActive,
    /// An incarnation is retiring or draining with no busy work holding up its fence.
    LeavingPrompt,
    /// An incarnation is draining behind unfinished deliveries or a busy running turn.
    LeavingBusy,
    /// The active incarnation has commands on their way to it, queued or running.
    Busy(ActivationId),
    /// The active incarnation already published its reply and is completing its turn epilogue.
    CompletingTurn(ActivationId),
    /// The active incarnation waits with nothing to do.
    Idle(IdleActivation),
}

/// Counts of represented slots and shard-ordered longest-idle candidates from a
/// single pass across directory shards.
pub(in crate::entity) struct EvictionScan<Id> {
    pub(in crate::entity) leaving_prompt: usize,
    pub(in crate::entity) leaving_busy: usize,
    pub(in crate::entity) completing_turn: usize,
    pub(in crate::entity) candidates: Vec<IdleResident<Id>>,
}

impl<Id> EvictionScan<Id> {
    pub(in crate::entity) const fn has_transient(&self) -> bool {
        self.leaving_prompt > 0 || self.leaving_busy > 0 || self.completing_turn > 0
    }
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

struct ShardCandidate<'a, Id> {
    id: &'a EntityId<Id>,
    activation: ActivationId,
    since: Instant,
}

impl<C, E: Clone, L> Slot<C, E, L> {
    fn residency(&self, measure: impl Fn(&L) -> Residency) -> SlotResidency {
        let execution = self
            .execution
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let active = match &execution.state {
            SlotState::Ready(EntitySlot::Active(active)) => active,
            SlotState::Ready(EntitySlot::Retiring { .. }) => {
                return SlotResidency::LeavingPrompt;
            }
            SlotState::Ready(EntitySlot::Draining(draining)) => {
                return match (draining.progress(), measure(draining.lease())) {
                    (
                        DrainProgress::FenceAcknowledgement,
                        Residency::Idle { .. } | Residency::CompletingTurn,
                    ) => SlotResidency::LeavingPrompt,
                    (DrainProgress::Reservations(_), _) | (_, Residency::Busy) => {
                        SlotResidency::LeavingBusy
                    }
                };
            }
            SlotState::Poisoned
            | SlotState::Ready(EntitySlot::Inactive | EntitySlot::Activating(_)) => {
                return SlotResidency::NotActive;
            }
        };
        let activation = active.activation_id();
        match (active.reservations(), measure(active.lease())) {
            (ReservationCount::Drained, Residency::Idle { since }) => {
                SlotResidency::Idle(IdleActivation { activation, since })
            }
            (ReservationCount::Drained, Residency::CompletingTurn) => {
                SlotResidency::CompletingTurn(activation)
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

    /// Scan every shard once from `entity_id`, counting transient states and
    /// collecting up to the two longest-idle eviction candidates per shard.
    pub(in crate::entity) fn eviction_scan(
        &self,
        entity_id: &EntityId<I>,
        measure: impl Fn(&L) -> Residency,
    ) -> EvictionScan<I> {
        let mut leaving_prompt = 0_usize;
        let mut leaving_busy = 0_usize;
        let mut completing_turn = 0_usize;
        let mut candidates = Vec::new();
        for shard in self.shards_from(entity_id) {
            // No path locks a shard while it holds a slot, so slots can be read here.
            let entries = self.shards[shard]
                .lock()
                .expect("directory shard lock poisoned");
            let mut first: Option<ShardCandidate<'_, I>> = None;
            let mut second: Option<ShardCandidate<'_, I>> = None;
            for (id, slot) in entries.iter() {
                match slot.residency(&measure) {
                    SlotResidency::LeavingPrompt => leaving_prompt += 1,
                    SlotResidency::LeavingBusy => leaving_busy += 1,
                    SlotResidency::CompletingTurn(_) => completing_turn += 1,
                    SlotResidency::Idle(idle) => {
                        let candidate = ShardCandidate {
                            id,
                            activation: idle.activation,
                            since: idle.since,
                        };
                        if first
                            .as_ref()
                            .is_none_or(|best| candidate.since < best.since)
                        {
                            second = first.replace(candidate);
                        } else if second
                            .as_ref()
                            .is_none_or(|next| candidate.since < next.since)
                        {
                            second = Some(candidate);
                        }
                    }
                    SlotResidency::NotActive | SlotResidency::Busy(_) => {}
                }
            }
            let first = first.map(|best| IdleResident {
                id: best.id.clone(),
                activation: best.activation,
            });
            let second = second.map(|next| IdleResident {
                id: next.id.clone(),
                activation: next.activation,
            });
            drop(entries);
            if let Some(best) = first {
                candidates.push(best);
            }
            if let Some(next) = second {
                candidates.push(next);
            }
        }
        EvictionScan {
            leaving_prompt,
            leaving_busy,
            completing_turn,
            candidates,
        }
    }

    /// Return `true` as soon as any represented resident is departing, completing
    /// its final turn epilogue, or idle.
    pub(in crate::entity) fn has_transient_or_idle(
        &self,
        entity_id: &EntityId<I>,
        measure: impl Fn(&L) -> Residency,
    ) -> bool {
        for shard in self.shards_from(entity_id) {
            let entries = self.shards[shard]
                .lock()
                .expect("directory shard lock poisoned");
            for slot in entries.values() {
                match slot.residency(&measure) {
                    SlotResidency::LeavingPrompt
                    | SlotResidency::LeavingBusy
                    | SlotResidency::CompletingTurn(_)
                    | SlotResidency::Idle(_) => return true,
                    SlotResidency::NotActive | SlotResidency::Busy(_) => {}
                }
            }
        }
        false
    }
}
