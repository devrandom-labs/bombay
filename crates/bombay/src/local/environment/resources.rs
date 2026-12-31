//! What an ended actor still owned, before its task owner destroys it.

use std::any::Any;

use communication::Drained;
use tokio::task::JoinError;

use crate::address::MailAddr;
use crate::local::execution::ActivationTasks;
use crate::local::settlement::CapabilityRetirement;
use crate::termination::{
    ActorFailureAssessment, ActorRetirementReport, RetirementAssessment, Termination,
};

// Field order keeps ingress, tasks, descendants, and the original failures in their
// established drop order when a residual is abandoned.
pub(crate) struct RetirementResources<Event, User, Descendants> {
    pub(crate) ingress: Drained<Event, User>,
    pub(crate) activation_tasks: ActivationTasks<Event>,
    pub(crate) descendants: Descendants,
    pub(crate) operation_failures: ActorFailureAssessment,
    pub(crate) descendant_report: ActorRetirementReport,
    pub(crate) capability_failures: Vec<JoinError>,
    pub(crate) terminal_report: Option<Result<(), Termination<MailAddr>>>,
    pub(crate) retirement_failures: Vec<Box<dyn Any + Send>>,
    pub(crate) unread_owner_cancellation: Option<()>,
}

impl<Event, User, Descendants> RetirementResources<Event, User, Descendants> {
    pub(super) fn new(
        ingress: Drained<Event, User>,
        capabilities: CapabilityRetirement<Event, Descendants>,
        unread_owner_cancellation: Option<()>,
    ) -> Self {
        let CapabilityRetirement {
            activation_tasks,
            descendants,
            operation_failures,
            descendant_report,
            terminal_report,
            retirement_failures,
        } = capabilities;
        Self {
            ingress,
            activation_tasks,
            descendants,
            operation_failures,
            descendant_report,
            capability_failures: Vec::new(),
            terminal_report,
            retirement_failures,
            unread_owner_cancellation,
        }
    }

    pub(super) fn retirement_report(
        &self,
        progress: ActorFailureAssessment,
    ) -> ActorRetirementReport {
        let retirement = if self.activation_tasks.is_empty() {
            RetirementAssessment::Established
        } else {
            RetirementAssessment::NotEstablished
        };
        let native_failures = if !self.capability_failures.is_empty()
            || !self.retirement_failures.is_empty()
            || matches!(self.terminal_report, Some(Err(_)))
        {
            ActorFailureAssessment::FailuresFound
        } else if !self.activation_tasks.is_empty() {
            ActorFailureAssessment::Incomplete
        } else {
            ActorFailureAssessment::NoFailuresFound
        };
        ActorRetirementReport::new(
            retirement,
            self.operation_failures
                .combine(progress)
                .combine(native_failures),
        )
        .combine(self.descendant_report)
    }
}
