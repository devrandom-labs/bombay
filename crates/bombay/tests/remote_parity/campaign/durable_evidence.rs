//! What the durable cases C-05 and C-06 observed beyond the shared transcript, and the checks of
//! it. SIM and live runs pass the same checks. A live transcript carries its evidence, so
//! [`judge`](super::law::judge) reproduces each of these violations from a stored artifact.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::law::{
    Barrier, CallId, CallerOutcome, CampaignLaw, CampaignTranscript, HostRefusal, LawViolation,
    TimelineEvent, TimelineEventKind, WakeSubject, violate,
};
use super::{CampaignCase, LiveStep, OsIsolation};

/// The evidence of the one durable case that a live run executed.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum DurableEvidence {
    /// C-05.
    Relay(RelayBacklog),
    /// C-06.
    Quarantine(QuarantineEvidence),
}

/// A live C-05 or C-06 transcript carries the evidence of its own case, which passes its checks. No
/// other case carries any.
pub(super) fn check_live_durable_evidence(
    transcript: &CampaignTranscript,
    iso: &OsIsolation,
) -> Result<(), LawViolation> {
    let evidence = iso.durable.as_deref();
    match (transcript.seed.case, evidence) {
        (CampaignCase::CrashBetweenCommitAndRelay, Some(DurableEvidence::Relay(backlog))) => {
            backlog.verify(transcript)?;
            check_commits_acknowledged(transcript, iso)
        }
        (
            CampaignCase::IncompatiblePersistedStateAndMissedWake,
            Some(DurableEvidence::Quarantine(quarantine)),
        ) => quarantine.verify(transcript),
        (
            CampaignCase::CrashBetweenCommitAndRelay
            | CampaignCase::IncompatiblePersistedStateAndMissedWake,
            _,
        )
        | (_, Some(_)) => Err(violate(
            transcript.seed,
            CampaignLaw::FaultsExercised,
            format!("the live transcript carries the wrong durable evidence: {evidence:?}"),
        )),
        (_, None) => Ok(()),
    }
}

/// An empty backlog means that an acknowledgement settled every committed row, also a row that a
/// crashed caller generation left behind.
fn check_commits_acknowledged(
    transcript: &CampaignTranscript,
    iso: &OsIsolation,
) -> Result<(), LawViolation> {
    let unacknowledged = transcript
        .attempts
        .iter()
        .chain([&transcript.recovery_probe])
        .map(|attempt| attempt.call)
        .find(|call| !iso.schedule.contains(&LiveStep::DurableAcknowledged(*call)));
    unacknowledged.map_or(Ok(()), |call| {
        Err(violate(
            transcript.seed,
            CampaignLaw::FaultsExercised,
            format!(
                "C-05 left no backlog, but the schedule records no DurableAcknowledged({call:?})"
            ),
        ))
    })
}

/// One credit; its JSON form is the outbox payload.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Credit {
    pub(super) call: CallId,
    pub(super) by: u64,
}

/// What one completed relay cycle left behind.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct DrainedOutbox {
    pub(super) remaining: usize,
    pub(super) quarantined: usize,
    pub(super) dead_lettered: usize,
    pub(super) fenced: usize,
}

/// Every relay cycle of a C-05 run and the calls that it left open.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct RelayBacklog {
    pub(super) drains: Vec<DrainedOutbox>,
    /// Calls that no relay cycle and no read after the heal could settle.
    pub(super) open_after_heal: Vec<CallId>,
}

impl RelayBacklog {
    /// Every relay cycle settled each row without a quarantine or a fence, the last one left no
    /// backlog, every call settled after the heal, and the recipient recovered every committed call.
    pub(super) fn verify(&self, transcript: &CampaignTranscript) -> Result<(), LawViolation> {
        let law = CampaignLaw::AcknowledgedSurvivesRestart;
        if let Some(stuck) = self
            .drains
            .iter()
            .find(|drained| drained.quarantined != 0 || drained.fenced != 0)
        {
            return Err(violate(
                transcript.seed,
                law,
                format!("C-05 relay cycle quarantined or fenced a row: {stuck:?}"),
            ));
        }
        // A dead-lettered row leaves the actionable backlog without a publication.
        if let Some(dead) = self
            .drains
            .iter()
            .find(|drained| drained.dead_lettered != 0)
        {
            return Err(violate(
                transcript.seed,
                law,
                format!("C-05 relay cycle dead-lettered a row: {dead:?}"),
            ));
        }
        let last = self.drains.last();
        if last.map(|drained| drained.remaining) != Some(0) {
            return Err(violate(
                transcript.seed,
                law,
                format!("C-05 left an outbox backlog: {last:?}"),
            ));
        }
        if !self.open_after_heal.is_empty() {
            return Err(violate(
                transcript.seed,
                CampaignLaw::RecoversAfterHeal,
                format!(
                    "C-05 calls {:?} did not settle after the heal",
                    self.open_after_heal
                ),
            ));
        }
        let committed: BTreeSet<CallId> = transcript
            .attempts
            .iter()
            .map(|attempt| attempt.call)
            .collect();
        let recovered: BTreeSet<CallId> =
            transcript.durable_after_recovery.iter().copied().collect();
        if committed != recovered {
            return Err(violate(
                transcript.seed,
                law,
                format!("C-05 committed {committed:?} but the recipient recovered {recovered:?}"),
            ));
        }
        Ok(())
    }
}

/// One credit that the caller sends to a ledger without the outbox.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct DirectCredit {
    pub(super) credit: Credit,
    pub(super) subject: WakeSubject,
}

/// A credit that anything but a campaign quarantine stopped. Its caller gets no answer, and no
/// healthy run records one.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct StoppedCredit {
    pub(super) direct: DirectCredit,
    pub(super) error: String,
}

/// Why the runtime refused to replay a ledger.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum QuarantineCause {
    FutureSchema,
    Decode,
}

/// The claim that one reminder cycle committed.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum CommittedClaim {
    First,
    /// The claim of an earlier hosting epoch, taken over.
    Adopted,
}

/// How the delivery of one reminder cycle ended.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum ReminderSettlement {
    /// The ledger is quarantined; the claim stays open.
    Refused(QuarantineCause),
    /// The tick is consumed and another missed tick is still to be replayed.
    ConsumedBeforeReplay,
    Consumed,
    /// Any other end, with its report or error. No campaign run expects one.
    Unexpected(String),
}

/// What one production reminder cycle did with the one reminder of its subject.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct DrainedReminders {
    pub(super) subject: WakeSubject,
    /// `None` when the claim of this epoch was already committed, or nothing was due.
    pub(super) claim: Option<CommittedClaim>,
    /// `None` when nothing was due.
    pub(super) settlement: Option<ReminderSettlement>,
}

pub(super) const SUBJECTS: [WakeSubject; 2] = [
    WakeSubject::CorruptRecovered,
    WakeSubject::FutureSchemaQuarantined,
];
/// Most reminder cycles of one subject after the heal; one cycle delivers one tick.
pub(super) const RECOVERY_CYCLES: usize = 8;

const fn seeded_cause(subject: WakeSubject) -> QuarantineCause {
    match subject {
        WakeSubject::CorruptRecovered => QuarantineCause::Decode,
        WakeSubject::FutureSchemaQuarantined => QuarantineCause::FutureSchema,
    }
}

/// The one cycle before the recovery claims the first tick and leaves the claim open.
fn cycles_before_recovery(subject: WakeSubject) -> Vec<DrainedReminders> {
    vec![DrainedReminders {
        subject,
        claim: Some(CommittedClaim::First),
        settlement: Some(ReminderSettlement::Refused(seeded_cause(subject))),
    }]
}

/// The new hosting epoch adopts the open claim. A recovered ledger consumes its two ticks and is
/// then idle; a quarantined one refuses in each cycle.
fn cycles_after_recovery(subject: WakeSubject) -> Vec<DrainedReminders> {
    let cycle = |claim, settlement| DrainedReminders {
        subject,
        claim,
        settlement,
    };
    match subject {
        WakeSubject::CorruptRecovered => vec![
            cycle(
                Some(CommittedClaim::Adopted),
                Some(ReminderSettlement::ConsumedBeforeReplay),
            ),
            cycle(
                Some(CommittedClaim::First),
                Some(ReminderSettlement::Consumed),
            ),
            cycle(None, None),
        ],
        WakeSubject::FutureSchemaQuarantined => {
            let refused = Some(ReminderSettlement::Refused(seeded_cause(subject)));
            let mut cycles = vec![cycle(None, refused); RECOVERY_CYCLES];
            cycles[0].claim = Some(CommittedClaim::Adopted);
            cycles
        }
    }
}

/// A call that the ledger itself refused.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct RefusedCredit {
    pub(super) barrier: Barrier,
    pub(super) call: CallId,
    pub(super) subject: WakeSubject,
    pub(super) cause: QuarantineCause,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct ReminderCycle {
    pub(super) barrier: Barrier,
    pub(super) drained: DrainedReminders,
}

/// How the two C-06 ledgers answered each credit and each reminder cycle.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct QuarantineEvidence {
    pub(super) sent: BTreeMap<CallId, WakeSubject>,
    pub(super) refused: Vec<RefusedCredit>,
    pub(super) stopped: Vec<StoppedCredit>,
    /// The cause that the caller read from each signed refusal.
    pub(super) denials: BTreeMap<CallId, QuarantineCause>,
    pub(super) cycles: Vec<ReminderCycle>,
    /// Barrier of the first restart, which deploys the corrected release.
    pub(super) corrected_at: Option<Barrier>,
}

impl QuarantineEvidence {
    pub(super) fn verify(&self, transcript: &CampaignTranscript) -> Result<(), LawViolation> {
        QuarantineCheck {
            transcript,
            evidence: self,
        }
        .verify()
    }
}

struct QuarantineCheck<'run> {
    transcript: &'run CampaignTranscript,
    evidence: &'run QuarantineEvidence,
}

impl QuarantineCheck<'_> {
    fn verify(&self) -> Result<(), LawViolation> {
        let Some(corrected_at) = self.evidence.corrected_at else {
            return Err(self.violated(
                CampaignLaw::FaultsExercised,
                "C-06 never deployed the corrected release".to_owned(),
            ));
        };
        self.verify_refusals(corrected_at)?;
        self.verify_refusals_complete()?;
        self.verify_reminder_cycles(corrected_at)
    }

    const fn violated(&self, law: CampaignLaw, detail: String) -> LawViolation {
        LawViolation {
            law,
            seed: self.transcript.seed,
            detail,
        }
    }

    /// Whether the caller received the refusal of `subject` that `refused` recorded.
    fn denied(&self, subject: WakeSubject, during: impl Fn(Barrier) -> bool) -> bool {
        self.evidence.refused.iter().any(|refused| {
            refused.subject == subject
                && during(refused.barrier)
                && self.evidence.denials.get(&refused.call) == Some(&refused.cause)
        })
    }

    fn applies_in_quarantine(&self, event: &TimelineEvent, corrected_at: Barrier) -> bool {
        let TimelineEventKind::EffectApplied(effect) = &event.kind else {
            return false;
        };
        match self.evidence.sent.get(&effect.call) {
            Some(WakeSubject::CorruptRecovered) => event.barrier < corrected_at,
            // No ledger may apply a call that the caller never sent.
            Some(WakeSubject::FutureSchemaQuarantined) | None => true,
        }
    }

    fn verify_refusals(&self, corrected_at: Barrier) -> Result<(), LawViolation> {
        let law = CampaignLaw::CaseRefusalsTyped;
        if let Some(stopped) = self.evidence.stopped.first() {
            return Err(self.violated(law, format!("C-06 credit stopped untyped: {stopped:?}")));
        }
        if let Some(refused) = self
            .evidence
            .refused
            .iter()
            .find(|refused| refused.cause != seeded_cause(refused.subject))
        {
            return Err(self.violated(law, format!("C-06 refused with a wrong cause: {refused:?}")));
        }
        if let Some(refused) = self.evidence.refused.iter().find(|refused| {
            refused.subject == WakeSubject::CorruptRecovered && refused.barrier >= corrected_at
        }) {
            return Err(self.violated(
                law,
                format!("C-06 corrected release still refused {refused:?}"),
            ));
        }
        if let Some(denial) = self.evidence.denials.iter().find(|(call, cause)| {
            self.evidence.sent.get(call).copied().map(seeded_cause) != Some(**cause)
        }) {
            return Err(self.violated(law, format!("C-06 caller read a wrong cause: {denial:?}")));
        }
        if let Some(attempt) = self
            .transcript
            .attempts
            .iter()
            .chain([&self.transcript.recovery_probe])
            .find(|attempt| {
                (attempt.outcome == CallerOutcome::Denied)
                    != self.evidence.denials.contains_key(&attempt.call)
            })
        {
            return Err(self.violated(
                law,
                format!("C-06 outcome disagrees with the signed reply: {attempt:?}"),
            ));
        }
        if let Some(event) = self
            .transcript
            .timeline
            .iter()
            .find(|event| self.applies_in_quarantine(event, corrected_at))
        {
            return Err(self.violated(
                law,
                format!("C-06 quarantined ledger applied a call: {event:?}"),
            ));
        }
        for subject in SUBJECTS {
            if !self.denied(subject, |barrier| barrier < corrected_at) {
                return Err(self.violated(
                    law,
                    format!("C-06 caller saw no refusal of {subject:?} before the recovery"),
                ));
            }
        }
        if !self.denied(WakeSubject::FutureSchemaQuarantined, |barrier| {
            barrier >= corrected_at
        }) {
            return Err(self.violated(
                law,
                "C-06 caller saw no refusal of the future schema after the recovery".to_owned(),
            ));
        }
        Ok(())
    }

    /// The refusal evidence is complete: it names each call that the host refused as quarantined
    /// exactly once, with the ledger that the call was sent to, and each denial that the caller read.
    fn verify_refusals_complete(&self) -> Result<(), LawViolation> {
        let law = CampaignLaw::CaseRefusalsTyped;
        let evidence = self.evidence;
        let recorded: BTreeSet<CallId> = self
            .transcript
            .refusals
            .iter()
            .filter(|refusal| refusal.kind == HostRefusal::Quarantined)
            .map(|refusal| refusal.call)
            .collect();
        let refused: BTreeMap<CallId, &RefusedCredit> = evidence
            .refused
            .iter()
            .map(|refused| (refused.call, refused))
            .collect();
        // The map keeps one entry of a call, so a repeated call would hide the others.
        if refused.len() != evidence.refused.len() || !recorded.iter().eq(refused.keys()) {
            return Err(self.violated(
                law,
                format!(
                    "C-06 host refused {recorded:?}, but the evidence names {:?}",
                    evidence.refused
                ),
            ));
        }
        if let Some(refused) = refused
            .values()
            .find(|refused| evidence.sent.get(&refused.call) != Some(&refused.subject))
        {
            return Err(self.violated(
                law,
                format!("C-06 refusal names a ledger that its call was not sent to: {refused:?}"),
            ));
        }
        if let Some(denial) = evidence
            .denials
            .iter()
            .find(|(call, cause)| refused.get(call).map(|refused| refused.cause) != Some(**cause))
        {
            return Err(self.violated(
                law,
                format!("C-06 caller read a refusal that no ledger recorded: {denial:?}"),
            ));
        }
        Ok(())
    }

    fn verify_reminder_cycles(&self, corrected_at: Barrier) -> Result<(), LawViolation> {
        for subject in SUBJECTS {
            let (before, after): (Vec<ReminderCycle>, Vec<ReminderCycle>) = self
                .evidence
                .cycles
                .iter()
                .filter(|cycle| cycle.drained.subject == subject)
                .cloned()
                .partition(|cycle| cycle.barrier < corrected_at);
            for (cycles, expected) in [
                (before, cycles_before_recovery(subject)),
                (after, cycles_after_recovery(subject)),
            ] {
                if !cycles
                    .iter()
                    .map(|cycle| &cycle.drained)
                    .eq(expected.iter())
                {
                    return Err(self.violated(
                        CampaignLaw::WakeFollowsPolicy,
                        format!("C-06 reminder cycles {cycles:?} differ from {expected:?}"),
                    ));
                }
            }
        }
        Ok(())
    }
}
