use crate::address::MailAddr;
use crate::observe::{Observation, pair};
use crate::termination::Termination;
use crate::{ActorFailureAssessment, ActorRetirementReport, RetirementAssessment};
use behavior::{CreationId, CreationKind};
use std::collections::{HashMap, HashSet};

/// What a creator may still ask about a child whose task it already joined.
pub(crate) struct EndedChild {
    kind: CreationKind,
    address: MailAddr,
    termination: Termination<MailAddr>,
}

impl EndedChild {
    pub(crate) const fn new(
        kind: CreationKind,
        address: MailAddr,
        termination: Termination<MailAddr>,
    ) -> Self {
        Self {
            kind,
            address,
            termination,
        }
    }

    pub(crate) const fn kind(&self) -> CreationKind {
        self.kind
    }

    pub(crate) const fn address(&self) -> MailAddr {
        self.address
    }

    pub(crate) fn termination_observation(&self) -> Observation<Termination<MailAddr>> {
        let (publisher, observation) = pair();
        publisher.complete(self.termination);
        observation
    }
}

/// Whether a retiring child recorded an actor, termination, or unrecovered descendant failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ChildFailureStanding {
    NoFailure,
    Failed,
}

/// Whether a child's stop was delivered to its creator's active behavior
/// before the creator itself began retiring.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ChildStopVisibility {
    UnobservedByCreator,
    ObservedByCreator,
}

/// The cleanly joined children of one occurrence, their combined report, and
/// the authoritative replacement ledger proving whether failed children were
/// later replaced by an established `CreationKind::Replacement` successor.
pub(crate) struct EndedChildren {
    children: HashMap<CreationId, EndedChild>,
    report: ActorRetirementReport,
    unrecovered_failures: HashMap<CreationId, Option<CreationId>>,
    established_replacements: HashSet<CreationId>,
}

impl EndedChildren {
    pub(crate) fn contains(&self, id: CreationId) -> bool {
        self.children.contains_key(&id)
    }

    pub(crate) fn get(&self, id: CreationId) -> Option<&EndedChild> {
        self.children.get(&id)
    }

    pub(crate) fn record_ended(&mut self, id: CreationId, child: EndedChild) {
        self.children.insert(id, child);
    }

    pub(crate) const fn report(&self) -> ActorRetirementReport {
        self.report
    }

    pub(crate) const fn set_report(&mut self, report: ActorRetirementReport) {
        self.report = report;
    }

    pub(crate) fn note_established(&mut self, kind: CreationKind) {
        if let CreationKind::Replacement { previous } = kind {
            self.unrecovered_failures.remove(&previous);
            self.unrecovered_failures
                .retain(|_, target| *target != Some(previous));
            if !self.children.contains_key(&previous) {
                self.established_replacements.insert(previous);
            }
        }
    }

    pub(crate) fn note_startup_failed(&mut self, id: CreationId, kind: CreationKind) {
        let target = match kind {
            CreationKind::Birth => None,
            CreationKind::Replacement { previous } => Some(previous),
        };
        self.unrecovered_failures.insert(id, target);
    }

    pub(crate) fn note_retired(
        &mut self,
        id: CreationId,
        visibility: ChildStopVisibility,
        standing: ChildFailureStanding,
    ) {
        if matches!(standing, ChildFailureStanding::Failed)
            && !(visibility == ChildStopVisibility::ObservedByCreator
                && self.established_replacements.contains(&id))
        {
            self.unrecovered_failures.entry(id).or_insert(None);
        }
    }

    pub(crate) fn forget_row(&mut self, id: CreationId) {
        self.established_replacements.remove(&id);
    }

    pub(crate) fn has_unrecovered_failures(&self) -> bool {
        !self.unrecovered_failures.is_empty()
    }
}

impl Default for EndedChildren {
    fn default() -> Self {
        Self {
            children: HashMap::new(),
            report: ActorRetirementReport::new(
                RetirementAssessment::Established,
                ActorFailureAssessment::NoFailuresFound,
            ),
            unrecovered_failures: HashMap::new(),
            established_replacements: HashSet::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ChildFailureStanding, ChildStopVisibility, CreationKind, EndedChild, EndedChildren,
    };
    use crate::address::MailAddr;
    use behavior::CreationSequence;

    #[test]
    fn ended_children_prunes_replacements_and_recovers_failed_startup_attempts() {
        let mut sequence = CreationSequence::new();
        let first = sequence.issue().expect("first");
        let failed_replace = sequence.issue().expect("failed replace");
        let already_folded = sequence.issue().expect("already folded");
        let after_folded = sequence.issue().expect("after folded");

        let mut ended = EndedChildren::default();
        ended.note_startup_failed(failed_replace, CreationKind::replacement(first));
        assert!(ended.has_unrecovered_failures());

        ended.note_established(CreationKind::replacement(first));
        assert!(!ended.has_unrecovered_failures());
        assert!(ended.established_replacements.contains(&first));

        ended.note_retired(
            first,
            ChildStopVisibility::ObservedByCreator,
            ChildFailureStanding::Failed,
        );
        assert!(!ended.has_unrecovered_failures());

        ended.forget_row(first);
        assert!(!ended.established_replacements.contains(&first));

        ended.record_ended(
            already_folded,
            EndedChild::new(
                CreationKind::Birth,
                MailAddr::APPLICATION_ROOT,
                Ok(behavior_actors::Exit::Normal),
            ),
        );
        ended.note_established(CreationKind::replacement(already_folded));
        assert!(!ended.established_replacements.contains(&already_folded));
        assert!(ended.contains(already_folded));
        assert!(!ended.contains(after_folded));
    }
}
