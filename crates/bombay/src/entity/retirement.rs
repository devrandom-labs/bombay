use std::any::Any;

use super::{EntityMetrics, EntityRetirementFailure, EntityShutdown};
use tokio::task::JoinError;

/// Complete shutdown, metrics and original disposal failure of one Entity family.
#[must_use = "family shutdown and independent disposal custody require explicit consumption"]
pub struct FamilyRetirement<Id> {
    shutdown: EntityShutdown<JoinError, EntityRetirementFailure, Id>,
    metrics: EntityMetrics,
    disposal_failure: Option<Box<dyn Any + Send>>,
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
    #[expect(
        clippy::type_complexity,
        reason = "owned family consumption returns its complete shutdown, metrics and original native disposal failure without another alias"
    )]
    #[must_use]
    pub fn into_parts(
        self,
    ) -> (
        EntityShutdown<JoinError, EntityRetirementFailure, Id>,
        EntityMetrics,
        Option<Box<dyn Any + Send>>,
    ) {
        (self.shutdown, self.metrics, self.disposal_failure)
    }
}
