//! Passivation on request, and eviction of an idle resident for a new entity.

use core::hash::Hash;
use std::sync::{Arc, PoisonError};

use super::super::directory::SlotResidency;
use super::super::{ActivationId, EntityId, LifecycleEdge, LifecyclePhase, TransitionEvidence};
#[cfg(feature = "durable")]
use super::EntityReceptionist;
use super::{EntityAdmission, EntityRuntime, LocalEntityRuntime, Passivation, Runtime};

/// How often one shard is searched before the next one: a chosen resident can
/// receive work, or end, before it is drained.
const LOOKS_PER_SHARD: usize = 2;

/// Whether some resident is on its way out for a new entity.
#[must_use = "an eviction decides whether waiting for a resident slot can succeed"]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::entity) enum Eviction {
    /// This call began passivating an idle resident.
    Begun,
    /// The idle resident found was already being passivated.
    Underway,
    /// Every resident has work, or the family is shutting down.
    NoneIdle,
}

impl<Id, Command, Port> Runtime<Id, Command, Port>
where
    Id: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Id, Command>,
{
    /// Drain exactly `activation`, while the caller holds the admission lock.
    fn begin_passivation(
        self: &Arc<Self>,
        id: &EntityId<Id>,
        activation: ActivationId,
    ) -> Passivation {
        let decision = self.directory.begin_drain(id, activation);
        let passivation = match decision.evidence {
            TransitionEvidence::Traversed(LifecycleEdge::BeginDrain) => Passivation::Begun,
            TransitionEvidence::Traversed(_)
            | TransitionEvidence::SelfLoop
            | TransitionEvidence::Ignored => match decision.phase {
                LifecyclePhase::Active => Passivation::Superseded,
                LifecyclePhase::Draining | LifecyclePhase::Retiring => {
                    Passivation::AlreadyPassivating
                }
                LifecyclePhase::Inactive | LifecyclePhase::Activating => Passivation::NotActive,
            },
        };
        self.interpret(decision);
        passivation
    }

    /// Begin passivating `id` only if it is still `activation` and has no work.
    ///
    /// Every command is dispatched or offered under the admission lock held
    /// here, so "no work" and "admission closed" are one decision: a command
    /// either makes this [`Passivation::Busy`] or finds the resident draining.
    pub(super) fn passivate_if_idle(
        self: &Arc<Self>,
        id: &EntityId<Id>,
        activation: ActivationId,
    ) -> Passivation {
        let admission = self
            .admission
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if matches!(*admission, EntityAdmission::Closed) {
            return Passivation::ShuttingDown;
        }
        match self.directory.residency(id, Port::residency) {
            SlotResidency::Busy(current) if current == activation => Passivation::Busy,
            SlotResidency::Busy(_) | SlotResidency::Idle(_) | SlotResidency::NotActive => {
                self.begin_passivation(id, activation)
            }
        }
    }

    /// Passivate the longest idle resident of the first shard that has one,
    /// starting with the shard of `newcomer`. One shard is locked at a time.
    pub(super) fn evict_idle(self: &Arc<Self>, newcomer: &EntityId<Id>) -> Eviction {
        for shard in self.directory.shards_from(newcomer) {
            for _look in 0..LOOKS_PER_SHARD {
                let Some(victim) = self.directory.longest_idle(shard, Port::residency) else {
                    break;
                };
                match self.passivate_if_idle(&victim.id, victim.activation) {
                    Passivation::Begun => return Eviction::Begun,
                    Passivation::AlreadyPassivating => return Eviction::Underway,
                    Passivation::ShuttingDown => return Eviction::NoneIdle,
                    Passivation::Busy | Passivation::NotActive | Passivation::Superseded => {}
                }
            }
        }
        Eviction::NoneIdle
    }
}

impl<Id, Command, Port> EntityRuntime<Id, Command, Port>
where
    Id: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Id, Command>,
{
    /// Begin graceful passivation if the entity currently has an active incarnation.
    ///
    /// Admission closes at this call's lifecycle linearization point. Fence and
    /// retirement work continues in directory-owned tasks.
    ///
    /// # Panics
    ///
    /// Panics if directory synchronization was poisoned.
    pub fn passivate(&self, entity_id: &EntityId<Id>) -> Passivation {
        let admission = self
            .inner
            .admission
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if matches!(*admission, EntityAdmission::Closed) {
            return Passivation::ShuttingDown;
        }
        self.inner
            .directory
            .current_activation(entity_id)
            .map_or(Passivation::NotActive, |activation| {
                self.inner.begin_passivation(entity_id, activation)
            })
    }

    /// As [`Self::passivate`], for `activation` alone. A later incarnation is left as it is.
    pub(crate) fn passivate_activation(
        &self,
        entity_id: &EntityId<Id>,
        activation: ActivationId,
    ) -> Passivation {
        let admission = self
            .inner
            .admission
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if matches!(*admission, EntityAdmission::Closed) {
            return Passivation::ShuttingDown;
        }
        self.inner.begin_passivation(entity_id, activation)
    }

    #[cfg(not(feature = "durable"))]
    pub(in crate::entity) fn evict_idle(&self, newcomer: &EntityId<Id>) -> Eviction {
        self.inner.evict_idle(newcomer)
    }
}

#[cfg(feature = "durable")]
impl<Id, Command, Port> EntityReceptionist<Id, Command, Port>
where
    Id: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Id, Command>,
{
    pub(in crate::entity) fn evict_idle(&self, newcomer: &EntityId<Id>) -> Eviction {
        self.inner.evict_idle(newcomer)
    }
}
