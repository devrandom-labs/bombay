//! Publication of one exact actor termination.

use behavior_actors::{Crash, Exit};
use bombay_engine::Completion;
use tokio::sync::oneshot;
use tokio::sync::oneshot::error::TryRecvError;

use crate::ActorExecutionOutcome;
use crate::local::execution::{LocalRetirementRequest, OwnerCancellation};
use crate::observe::Publisher;

#[derive(Clone, Copy)]
pub(crate) enum TerminalReportDisposition {
    Retain,
    Discard,
}

/// Action-scoped terminal outcome selected by an interpreted report.
pub(crate) enum TerminationSelection<A: behavior::Address> {
    Unselected,
    Selected(Termination<A>),
}

impl<A: behavior::Address> TerminationSelection<A> {
    pub(crate) const fn new() -> Self {
        Self::Unselected
    }

    pub(crate) fn begin(&mut self) {
        *self = Self::Unselected;
    }

    pub(crate) fn select(&mut self, outcome: Termination<A>) {
        if let Self::Unselected = self {
            *self = Self::Selected(outcome);
        }
    }

    pub(crate) fn finish(&mut self, disposition: TerminalReportDisposition) {
        match disposition {
            TerminalReportDisposition::Retain => {}
            TerminalReportDisposition::Discard => self.begin(),
        }
    }
}

pub(crate) struct TerminationPublication<A: behavior::Address> {
    publisher: Publisher<Termination<A>>,
    selected_report: oneshot::Receiver<Termination<A>>,
}

impl<A: behavior::Address> TerminationPublication<A> {
    pub(crate) const fn new(
        publisher: Publisher<Termination<A>>,
        selected_report: oneshot::Receiver<Termination<A>>,
    ) -> Self {
        Self {
            publisher,
            selected_report,
        }
    }

    pub(crate) fn publish<B, Residual, BehaviorError, Activation>(
        mut self,
        outcome: &ActorExecutionOutcome<
            B,
            Residual,
            BehaviorError,
            Activation,
            LocalRetirementRequest,
        >,
    ) {
        let termination = match outcome {
            ActorExecutionOutcome::Completed {
                completion: Completion::Stopped,
                ..
            } => match self.selected_report.try_recv() {
                Ok(selected) => selected,
                Err(TryRecvError::Closed | TryRecvError::Empty) => Ok(Exit::Normal),
            },
            ActorExecutionOutcome::Completed {
                completion: Completion::Exhausted,
                ..
            } => Ok(Exit::Collected),
            ActorExecutionOutcome::Completed {
                completion:
                    Completion::RetirementRequested(LocalRetirementRequest::CapabilityFailed(_)),
                ..
            } => Err(Crash::CapabilityFailed),
            ActorExecutionOutcome::BehaviorFailed { .. } => Err(Crash::Failed),
            ActorExecutionOutcome::InitializationPanicked { .. }
            | ActorExecutionOutcome::TransitionPanicked { .. }
            | ActorExecutionOutcome::HostExecutionPanicked { .. }
            | ActorExecutionOutcome::ActivationPanicked { .. }
            | ActorExecutionOutcome::Panicked => Err(Crash::Panicked),
            ActorExecutionOutcome::ActivationFailed { .. }
            | ActorExecutionOutcome::InterpreterContractFailed { .. }
            | ActorExecutionOutcome::SettlementFailed { .. } => Err(Crash::EnvironmentFailed),
            ActorExecutionOutcome::Completed {
                completion:
                    Completion::RetirementRequested(LocalRetirementRequest::OwnerCancellation(
                        OwnerCancellation,
                    )),
                ..
            }
            | ActorExecutionOutcome::Cancelled => Err(Crash::Cancelled),
        };
        self.publisher.complete(termination);
    }
}

pub(crate) type Termination<A> = Result<Exit<A>, behavior_actors::Crash>;

/// Whether `termination` ended in an actor or supervisor failure rather than
/// normal exit, collection, or owner cancellation.
pub(crate) const fn termination_failed<A: behavior::Address>(termination: &Termination<A>) -> bool {
    !matches!(
        termination,
        Ok(Exit::Normal | Exit::Collected) | Err(Crash::Cancelled)
    )
}

/// Whether the actor and its owned subtree finished retiring.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetirementAssessment {
    /// Actual joined owners established complete retirement of the subtree.
    Established,
    /// Available evidence does not establish complete subtree retirement.
    NotEstablished,
}

/// Failure evidence preserved by the actor's runtime owners.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ActorFailureAssessment {
    /// At least one recorded actor or runtime failure was found.
    FailuresFound,
    /// Complete checking found no recorded actor or runtime failure.
    NoFailuresFound,
    /// Checking was incomplete and no failure has yet been established.
    Incomplete,
}

impl ActorFailureAssessment {
    pub(crate) const fn combine(self, later: Self) -> Self {
        match (self, later) {
            (Self::FailuresFound, _) | (_, Self::FailuresFound) => Self::FailuresFound,
            (Self::Incomplete, _) | (_, Self::Incomplete) => Self::Incomplete,
            (Self::NoFailuresFound, Self::NoFailuresFound) => Self::NoFailuresFound,
        }
    }
}

/// A runtime-issued assessment of one joined actor's owned subtree.
///
/// Retirement and failure evidence are independent: an actor can finish all
/// retirement while retaining an execution or cleanup failure. Original state
/// and errors remain in the native result; this snapshot owns no stop authority.
/// Later report-notification or parent-conversion failures do not rewrite it.
#[must_use = "the actor retirement assessment must be inspected or explicitly discharged"]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ActorRetirementReport {
    retirement: RetirementAssessment,
    failures: ActorFailureAssessment,
    unrecovered_failures: ActorFailureAssessment,
}

impl ActorRetirementReport {
    /// Return whether complete retirement of the owned subtree was established.
    #[must_use]
    pub const fn retirement(&self) -> RetirementAssessment {
        self.retirement
    }

    /// Return the independently retained failure assessment.
    #[must_use]
    pub const fn failures(&self) -> ActorFailureAssessment {
        self.failures
    }

    /// Return descendant or disposal failures that were not recovered by an
    /// established replacement child before retirement: child startup rejections
    /// without a subsequent established replacement, failed children that were
    /// stopped or retired without replacement, child-binding disposal panics,
    /// notification publication failures, or unjoined task custody.
    #[must_use]
    pub const fn unrecovered_failures(&self) -> ActorFailureAssessment {
        self.unrecovered_failures
    }

    pub(crate) const fn new(
        retirement: RetirementAssessment,
        failures: ActorFailureAssessment,
    ) -> Self {
        Self {
            retirement,
            failures,
            unrecovered_failures: ActorFailureAssessment::NoFailuresFound,
        }
    }

    pub(crate) const fn combine(self, later: Self) -> Self {
        let retirement = match (self.retirement, later.retirement) {
            (RetirementAssessment::Established, RetirementAssessment::Established) => {
                RetirementAssessment::Established
            }
            (RetirementAssessment::NotEstablished, _)
            | (_, RetirementAssessment::NotEstablished) => RetirementAssessment::NotEstablished,
        };
        Self {
            retirement,
            failures: self.failures.combine(later.failures),
            unrecovered_failures: self
                .unrecovered_failures
                .combine(later.unrecovered_failures),
        }
    }

    pub(crate) const fn with_failures(self, failures: ActorFailureAssessment) -> Self {
        Self {
            retirement: self.retirement,
            failures: self.failures.combine(failures),
            unrecovered_failures: self.unrecovered_failures,
        }
    }

    pub(crate) const fn with_unrecovered_failures(self, failures: ActorFailureAssessment) -> Self {
        Self {
            retirement: self.retirement,
            failures: self.failures.combine(failures),
            unrecovered_failures: self.unrecovered_failures.combine(failures),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MailAddr;
    use crate::observe;

    fn published_termination(
        outcome: &ActorExecutionOutcome<(), (), (), (), LocalRetirementRequest>,
    ) -> Termination<MailAddr> {
        let (publisher, observed) = observe::pair();
        let (report, selected) = oneshot::channel();
        match report.send(Ok(Exit::LinkDied(MailAddr(19)))) {
            Ok(()) => {}
            Err(outcome) => panic!("retirement must own the report receiver: {outcome:?}"),
        }
        TerminationPublication::new(publisher, selected).publish(outcome);
        observed.wait()
    }

    #[test]
    fn selected_report_applies_only_to_stopped_completion() {
        let termination = published_termination(&ActorExecutionOutcome::Completed {
            behavior: (),
            residual: (),
            additional_failures: Vec::new(),
            retirement_panics: Vec::new(),
            completion: Completion::Stopped,
        });
        assert_eq!(termination, Ok(Exit::LinkDied(MailAddr(19))));
        let termination = published_termination(&ActorExecutionOutcome::Completed {
            behavior: (),
            residual: (),
            additional_failures: Vec::new(),
            retirement_panics: Vec::new(),
            completion: Completion::Exhausted,
        });
        assert_eq!(termination, Ok(Exit::Collected));
        let termination = published_termination(&ActorExecutionOutcome::ActivationFailed {
            behavior: (),
            residual: (),
            additional_failures: Vec::new(),
            retirement_panics: Vec::new(),
            error: (),
        });
        assert_eq!(termination, Err(Crash::EnvironmentFailed));
        let termination = published_termination(&ActorExecutionOutcome::Panicked);
        assert_eq!(termination, Err(Crash::Panicked));
        let termination = published_termination(&ActorExecutionOutcome::Cancelled);
        assert_eq!(termination, Err(Crash::Cancelled));
    }

    #[test]
    fn owner_cancellation_discards_an_earlier_selected_report() {
        let (publisher, observed) = observe::pair();
        let (report, selected) = oneshot::channel();
        match report.send(Ok(Exit::LinkDied(MailAddr(19)))) {
            Ok(()) => {}
            Err(outcome) => panic!("retirement must own the report receiver: {outcome:?}"),
        }
        TerminationPublication::new(publisher, selected).publish(&ActorExecutionOutcome::<
            (),
            (),
            (),
            (),
            LocalRetirementRequest,
        >::Completed {
            behavior: (),
            residual: (),
            additional_failures: Vec::new(),
            retirement_panics: Vec::new(),
            completion: Completion::RetirementRequested(LocalRetirementRequest::OwnerCancellation(
                OwnerCancellation,
            )),
        });
        let termination = observed.wait();
        assert_eq!(termination, Err(Crash::Cancelled));
    }

    #[test]
    fn retirement_trait_publishes_the_selected_terminal_report() {
        let (publisher, observed) = observe::pair();
        let (report, selected) = oneshot::channel();
        let selected_termination = Ok(Exit::LinkDied(MailAddr(23)));
        match report.send(selected_termination) {
            Ok(()) => {}
            Err(termination) => panic!("retirement must own the report receiver: {termination:?}"),
        }

        TerminationPublication::new(publisher, selected).publish(&ActorExecutionOutcome::<
            (),
            (),
            (),
            (),
            LocalRetirementRequest,
        >::Completed {
            behavior: (),
            residual: (),
            additional_failures: Vec::new(),
            retirement_panics: Vec::new(),
            completion: Completion::Stopped,
        });

        let termination = observed.wait();
        assert_eq!(termination, selected_termination);
    }

    #[test]
    fn ended_children_termination_failed_classifies_orderly_and_faulted_exits() {
        assert!(!super::termination_failed::<MailAddr>(&Ok(Exit::Normal)));
        assert!(!super::termination_failed::<MailAddr>(&Ok(Exit::Collected)));
        assert!(!super::termination_failed::<MailAddr>(&Err(
            Crash::Cancelled
        )));
        assert!(super::termination_failed::<MailAddr>(&Ok(Exit::LinkDied(
            MailAddr(7)
        ))));
        assert!(super::termination_failed::<MailAddr>(&Err(Crash::Panicked)));
    }
}
