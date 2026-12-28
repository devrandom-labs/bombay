//! Named shutdown and retirement outcomes for local entity families.

use std::any::Any;

use tokio::task::JoinError;

use super::{ActivationId, EntityId, EntityMetrics, EntityRetirementFailure, RetirementMode};

/// Final slot state observed for one entity during family shutdown.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EntityShutdownDisposition {
    /// The slot reached `EntitySlot::Inactive`.
    Inactive,
    /// The slot still held an unretired activation.
    Unretired(ActivationId),
    /// The slot state was poisoned by an earlier panic.
    Poisoned,
}

impl EntityShutdownDisposition {
    /// Return `true` when the slot reached `EntitySlot::Inactive`.
    #[must_use]
    pub const fn is_inactive(self) -> bool {
        matches!(self, Self::Inactive)
    }
}

/// One retained retirement failure recorded for a specific entity activation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedRetirement<RetirementFailure> {
    /// Activation whose retirement reported this failure.
    pub activation: ActivationId,
    /// Graceful or forced mode under which retirement ran.
    pub mode: RetirementMode,
    /// Authoritative retirement failure returned by the runtime port.
    pub failure: RetirementFailure,
}

/// Shutdown record for one entity row when family shutdown did not settle cleanly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsettledEntity<Id, RetirementFailure> {
    /// Logical entity identifier for this row.
    pub id: EntityId<Id>,
    /// Final slot disposition observed after shutdown tasks finished.
    pub disposition: EntityShutdownDisposition,
    /// Retained retirement failures observed for activations of this entity.
    pub retirement_failures: Vec<FailedRetirement<RetirementFailure>>,
}

/// Exact result of one family shutdown request.
#[must_use = "family shutdown failures and unsettled rows must be consumed"]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntityShutdown<TaskFailure, RetirementFailure, Id> {
    /// All owned task joins completed; every original represented slot is inactive.
    Settled {
        /// Number of represented slots captured at shutdown start.
        represented: usize,
        /// Original represented entity identifiers that settled cleanly.
        entities: Vec<EntityId<Id>>,
    },
    /// Another caller owns or already received this affine shutdown result.
    AlreadyClaimed,
    /// Available rows and actual failures; no destroyed state is reconstructed.
    Unsettled {
        /// Number of represented slots captured at shutdown start.
        represented: usize,
        /// Per-entity shutdown disposition and retained retirement failures.
        entities: Vec<UnsettledEntity<Id, RetirementFailure>>,
        /// Retained lifecycle and durable task join failures.
        failures: Vec<TaskFailure>,
    },
    /// The shutdown deadline passed. What the aborted tasks had finished is not known.
    Abandoned {
        /// Lifecycle and durable tasks aborted without being joined.
        aborted: usize,
    },
}

/// Complete shutdown, metrics and original disposal failure of one Entity family.
#[derive(Debug)]
#[must_use = "family shutdown and independent disposal custody require explicit consumption"]
pub struct FamilyRetirement<Id> {
    shutdown: EntityShutdown<JoinError, EntityRetirementFailure, Id>,
    metrics: EntityMetrics,
    disposal_failure: Option<Box<dyn Any + Send>>,
}

/// Owned components returned by [`FamilyRetirement::into_parts`].
#[derive(Debug)]
#[must_use = "family shutdown and independent disposal custody require explicit consumption"]
pub struct FamilyRetirementParts<Id> {
    /// Final shutdown outcome for the entity family.
    pub shutdown: EntityShutdown<JoinError, EntityRetirementFailure, Id>,
    /// Metrics snapshot captured when family shutdown completed.
    pub metrics: EntityMetrics,
    /// Original native panic payload from family disposal, if any.
    pub disposal_failure: Option<Box<dyn Any + Send>>,
}

impl<Id> FamilyRetirement<Id> {
    pub(crate) fn new(
        shutdown: EntityShutdown<JoinError, EntityRetirementFailure, Id>,
        metrics: EntityMetrics,
        disposal_failure: Option<Box<dyn Any + Send>>,
    ) -> Self {
        Self {
            shutdown,
            metrics,
            disposal_failure,
        }
    }

    /// Borrow every shutdown failure retained by this family.
    #[must_use]
    pub fn shutdown(&self) -> &EntityShutdown<JoinError, EntityRetirementFailure, Id> {
        &self.shutdown
    }

    /// Borrow the metrics captured at family shutdown.
    #[must_use]
    pub fn metrics(&self) -> &EntityMetrics {
        &self.metrics
    }

    /// Borrow the original native panic payload from family disposal, if any.
    #[must_use]
    pub fn disposal_failure(&self) -> Option<&Box<dyn Any + Send>> {
        self.disposal_failure.as_ref()
    }

    /// Consume this family report without discarding any independent result.
    pub fn into_parts(self) -> FamilyRetirementParts<Id> {
        FamilyRetirementParts {
            shutdown: self.shutdown,
            metrics: self.metrics,
            disposal_failure: self.disposal_failure,
        }
    }
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroU64;

    use super::EntityShutdownDisposition;
    use crate::entity::ActivationId;

    #[test]
    fn shutdown_disposition_reports_inactive_only_for_inactive_variant() {
        assert!(EntityShutdownDisposition::Inactive.is_inactive());
        assert!(
            !EntityShutdownDisposition::Unretired(ActivationId::new(NonZeroU64::MIN)).is_inactive()
        );
        assert!(!EntityShutdownDisposition::Poisoned.is_inactive());
    }
}
