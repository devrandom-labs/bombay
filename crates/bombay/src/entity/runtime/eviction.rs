//! Passivation on request, and eviction of an idle resident for a new entity.

use core::hash::Hash;
use std::sync::{Arc, PoisonError};

use super::super::directory::SlotResidency;
use super::super::{ActivationId, EntityId, LifecycleEdge, LifecyclePhase, TransitionEvidence};
#[cfg(feature = "durable")]
use super::EntityReceptionist;
use super::{EntityAdmission, EntityRuntime, LocalEntityRuntime, Passivation, Runtime};

/// Whether already-departing prompt slots satisfy waiter demand without
/// evicting another idle resident yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::entity) enum DepartureShield {
    /// Count prompt departures toward `waiters` during the initial grace window.
    ShieldPrompt,
    /// A departure has not freed a slot within the grace window; evict an idle
    /// sibling directly if one exists.
    EvictUnshielded,
}

/// Whether some resident is on its way out for a new entity.
#[must_use = "an eviction decides whether waiting for a resident slot can succeed"]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::entity) enum Eviction {
    /// This call began passivating an idle resident.
    Begun,
    /// Enough residents are already draining/retiring, or at least one slot is turning over.
    Underway,
    /// Every resident has work and none is departing.
    NoneIdle,
    /// Family admission is closed for shutdown.
    ShuttingDown,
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
            SlotResidency::Busy(current) | SlotResidency::CompletingTurn(current)
                if current == activation =>
            {
                Passivation::Busy
            }
            SlotResidency::Busy(_)
            | SlotResidency::CompletingTurn(_)
            | SlotResidency::Idle(_)
            | SlotResidency::LeavingPrompt
            | SlotResidency::LeavingBusy
            | SlotResidency::NotActive => self.begin_passivation(id, activation),
        }
    }

    /// Ensure at least `waiters` residents are departing when idle slots exist,
    /// bypassing the `leaving_prompt` shield when `shield` is [`DepartureShield::EvictUnshielded`].
    pub(super) fn evict_idle_for_waiters(
        self: &Arc<Self>,
        newcomer: &EntityId<Id>,
        waiters: usize,
        shield: DepartureShield,
    ) -> Eviction {
        const MAX_RACE_RESCANS: usize = 4;
        let required = waiters.max(1);
        for _attempt in 0..MAX_RACE_RESCANS {
            {
                let admission = self
                    .admission
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if matches!(*admission, EntityAdmission::Closed) {
                    return Eviction::ShuttingDown;
                }
            }
            let scan = self.directory.eviction_scan(newcomer, Port::residency);
            if shield == DepartureShield::ShieldPrompt && scan.leaving_prompt >= required {
                return Eviction::Underway;
            }
            if scan.candidates.is_empty() {
                return if scan.has_transient() {
                    Eviction::Underway
                } else {
                    Eviction::NoneIdle
                };
            }
            let mut leaving_prompt = scan.leaving_prompt;
            for victim in scan.candidates {
                match self.passivate_if_idle(&victim.id, victim.activation) {
                    Passivation::Begun => return Eviction::Begun,
                    Passivation::AlreadyPassivating => {
                        leaving_prompt += 1;
                        if shield == DepartureShield::ShieldPrompt && leaving_prompt >= required {
                            return Eviction::Underway;
                        }
                    }
                    Passivation::ShuttingDown => return Eviction::ShuttingDown,
                    Passivation::Busy | Passivation::NotActive | Passivation::Superseded => {}
                }
            }
        }
        if self
            .directory
            .has_transient_or_idle(newcomer, Port::residency)
        {
            Eviction::Underway
        } else {
            Eviction::NoneIdle
        }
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
    pub(in crate::entity) fn evict_idle_for_waiters(
        &self,
        newcomer: &EntityId<Id>,
        waiters: usize,
        shield: DepartureShield,
    ) -> Eviction {
        self.inner.evict_idle_for_waiters(newcomer, waiters, shield)
    }
}

#[cfg(feature = "durable")]
impl<Id, Command, Port> EntityReceptionist<Id, Command, Port>
where
    Id: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Id, Command>,
{
    pub(in crate::entity) fn evict_idle_for_waiters(
        &self,
        newcomer: &EntityId<Id>,
        waiters: usize,
        shield: DepartureShield,
    ) -> Eviction {
        self.inner.evict_idle_for_waiters(newcomer, waiters, shield)
    }
}
