//! C-06 on SIM: the recipient holds persisted state that its codec cannot replay. A corrected
//! release recovers one ledger and the reminder ticks that it missed; the other stays quarantined.

use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::sim::{PacketId, ScenarioEvent};

use super::super::sim_runner::CALL_DEADLINE;
use super::durable_ledger::{CodecRelease, Credit};
use super::durable_sim::{
    DirectCredit, DrainedReminders, DurableSimConfig, DurableSimHost, DurableSimInput,
    DurableSimObservation, DurableSimRole, LedgerReply, QuarantineCause, RecipientDedup,
    seed_subjects,
};
use super::fault::{Fault, FaultPlan, Peer, PlacedFault};
use super::law::{
    AppliedEffect, Attempt, AttemptOrigin, Barrier, C06_RECOVERED_AT_MS, CallId, CallerOutcome,
    CampaignLaw, CampaignMethod, CampaignTranscript, ExercisedFault, ExpectedEpochSpec,
    FaultEvidence, HostRefusal, LawViolation, Refusal, TimelineEvent, TimelineEventKind, WakeFired,
    WakePhase, WakeSubject,
};
use super::sim_runner::step_delta;
use super::sim_topology::{SimTopology, host_id_peer};
use super::{CampaignSeed, Substrate};

const SUBJECTS: [WakeSubject; 2] = [
    WakeSubject::CorruptRecovered,
    WakeSubject::FutureSchemaQuarantined,
];
/// Reminder cycles of one subject after the heal; one cycle delivers one tick.
const RECOVERY_CYCLES: u32 = 8;

const fn seeded_cause(subject: WakeSubject) -> QuarantineCause {
    match subject {
        WakeSubject::CorruptRecovered => QuarantineCause::Decode,
        WakeSubject::FutureSchemaQuarantined => QuarantineCause::FutureSchema,
    }
}

/// A call that the ledger itself refused.
#[derive(Clone, Copy, Debug)]
struct RefusedCredit {
    barrier: Barrier,
    call: CallId,
    subject: WakeSubject,
    cause: QuarantineCause,
}

#[derive(Clone, Copy, Debug)]
struct ReminderCycle {
    barrier: Barrier,
    drained: DrainedReminders,
}

/// Quarantine evidence that the transcript does not carry.
#[derive(Clone, Debug, Default)]
struct QuarantineEvidence {
    refused: Vec<RefusedCredit>,
    cycles: Vec<ReminderCycle>,
    /// Barrier of the first restart, which deploys the corrected release.
    corrected_at: Option<Barrier>,
}

struct SentCredit {
    call: CallId,
    by: u64,
    request: PacketId,
}

struct QuarantineCluster {
    seed: CampaignSeed,
    topology: SimTopology<DurableSimHost>,
    codec: Arc<Mutex<CodecRelease>>,
    barrier: Barrier,
    next_call: u32,
    answers: BTreeMap<CallId, LedgerReply>,
    replay_rejections: u32,
    attempts: Vec<Attempt>,
    timeline: Vec<TimelineEvent>,
    refusals: Vec<Refusal>,
    wakes: Vec<WakeFired>,
    exercised_plan: Vec<ExercisedFault>,
    evidence: QuarantineEvidence,
}

impl QuarantineCluster {
    fn boot(seed: CampaignSeed, release: CodecRelease) -> Self {
        let codec = Arc::new(Mutex::new(release));
        let recipient = DurableSimConfig::new(DurableSimRole::Recipient {
            dedup: RecipientDedup::Token,
            codec: Arc::clone(&codec),
        });
        let store = recipient.store();
        let topology = SimTopology::boot(DurableSimConfig::new(DurableSimRole::Origin), recipient);
        // The host reads a ledger only when a call or a reminder cycle names it.
        seed_subjects(store, topology.endpoint(Peer::Host)).expect("the seeding runtime starts");
        Self {
            seed,
            topology,
            codec,
            barrier: Barrier(0),
            next_call: 1,
            answers: BTreeMap::new(),
            replay_rejections: 0,
            attempts: Vec::new(),
            timeline: Vec::new(),
            refusals: Vec::new(),
            wakes: Vec::new(),
            exercised_plan: Vec::new(),
            evidence: QuarantineEvidence::default(),
        }
    }

    fn next_barrier(&mut self) {
        self.barrier = Barrier(self.barrier.0.checked_add(1).expect("barrier fits"));
    }

    fn record(&mut self, events: &[ScenarioEvent<DurableSimObservation>]) {
        for event in events {
            if let ScenarioEvent::Observed {
                host, observation, ..
            } = event
            {
                self.record_observation(host_id_peer(*host), observation);
            }
        }
    }

    fn record_observation(&mut self, observer: Peer, observation: &DurableSimObservation) {
        match *observation {
            DurableSimObservation::Applied { call, value } => self.timeline.push(TimelineEvent {
                barrier: self.barrier,
                kind: TimelineEventKind::EffectApplied(AppliedEffect {
                    call,
                    writer: observer,
                    session: u64::from(self.topology.generation(observer)),
                    epoch: 0,
                    value,
                }),
            }),
            DurableSimObservation::Quarantined {
                call,
                subject,
                cause,
            } => {
                self.refusals.push(Refusal {
                    call,
                    observer,
                    kind: HostRefusal::Quarantined,
                });
                self.evidence.refused.push(RefusedCredit {
                    barrier: self.barrier,
                    call,
                    subject,
                    cause,
                });
            }
            DurableSimObservation::Answered { call, reply } => {
                let earlier = self.answers.insert(call, reply);
                assert_eq!(earlier, None, "one call has one answer");
            }
            DurableSimObservation::Woke { subject, wake } => self.wakes.push(WakeFired {
                reminder: wake.reminder,
                due: wake.due,
                fired_at: C06_RECOVERED_AT_MS,
                subject,
                phase: match self.evidence.corrected_at {
                    None => WakePhase::WhileQuarantined,
                    Some(_) => WakePhase::AfterRecovery,
                },
            }),
            DurableSimObservation::RemindersDrained(drained) => {
                self.evidence.cycles.push(ReminderCycle {
                    barrier: self.barrier,
                    drained,
                });
            }
            DurableSimObservation::ReplayRejected => {
                self.replay_rejections = self
                    .replay_rejections
                    .checked_add(1)
                    .expect("evidence count fits");
            }
            DurableSimObservation::Committed(_)
            | DurableSimObservation::Dispatched(_)
            | DurableSimObservation::Published(_)
            | DurableSimObservation::Deduplicated(_)
            | DurableSimObservation::Settled { .. }
            | DurableSimObservation::Ledger(_)
            | DurableSimObservation::ReceiptLost
            | DurableSimObservation::OutboxDrained(_) => {
                panic!("C-06 uses no outbox and loses no receipt, got {observation:?}")
            }
        }
    }

    fn send(&mut self, subject: WakeSubject, by: u64) -> SentCredit {
        let call = CallId(self.next_call);
        self.next_call = self.next_call.checked_add(1).expect("call id fits");
        let recipient = self.topology.endpoint(Peer::Host).clone();
        let direct = DirectCredit {
            credit: Credit { call, by },
            subject,
        };
        let events = self.topology.local(
            Peer::Caller,
            DurableSimInput::CallDirect { direct, recipient },
        );
        self.record(&events);
        let request = events
            .iter()
            .find_map(|event| match event {
                ScenarioEvent::Enqueued { packet, .. } => Some(*packet),
                _ => None,
            })
            .expect("a direct call sends one request");
        SentCredit { call, by, request }
    }

    fn deliver_all_due(&mut self) -> Vec<PacketId> {
        let events = self.topology.deliver_all_due();
        self.record(&events);
        events
            .into_iter()
            .filter_map(|event| match event {
                ScenarioEvent::Delivered { packet, .. } => Some(packet),
                _ => None,
            })
            .collect()
    }

    fn advance_clock_by(&mut self, elapsed: Duration) {
        let events = self
            .topology
            .advance_clock_to(self.topology.now() + elapsed);
        self.record(&events);
    }

    /// Deliver what is due and settle the call. A call without an answer is uncertain at its
    /// deadline.
    fn settle(&mut self, sent: &SentCredit) -> Vec<PacketId> {
        let delivered = self.deliver_all_due();
        let outcome = match self.answers.remove(&sent.call) {
            Some(LedgerReply::Applied(value)) => CallerOutcome::Completed(value),
            Some(LedgerReply::Quarantined(_)) => CallerOutcome::Denied,
            Some(reply @ LedgerReply::Settled(_)) => {
                panic!("a direct credit does not read, got {reply:?}")
            }
            None => {
                self.advance_clock_by(CALL_DEADLINE + Duration::from_secs(1));
                CallerOutcome::Uncertain
            }
        };
        self.attempts.push(Attempt {
            call: sent.call,
            target: Peer::Host,
            expected_epoch: ExpectedEpochSpec::Any,
            method: CampaignMethod::DurableIncrement(sent.by),
            origin: AttemptOrigin::Authorized,
            outcome,
        });
        delivered
    }

    fn credit(&mut self, subject: WakeSubject, by: u64) {
        let sent = self.send(subject, by);
        let _delivered = self.settle(&sent);
    }

    fn drain_reminders(&mut self, subject: WakeSubject) -> DrainedReminders {
        let events = self
            .topology
            .local(Peer::Host, DurableSimInput::DrainReminders(subject));
        self.record(&events);
        self.evidence
            .cycles
            .last()
            .expect("a reminder cycle reports its result")
            .drained
    }

    /// Prove that both ledgers are quarantined before any fault. The cycle claims the ticks that
    /// the recovery must deliver, because the dispatcher commits a claim before it delivers.
    fn refuse_both_subjects(&mut self, by: u64) {
        for subject in SUBJECTS {
            self.credit(subject, by);
            let _drained = self.drain_reminders(subject);
        }
    }

    fn execute_fault(&mut self, placed: PlacedFault, by: u64) {
        self.next_barrier();
        let evidence = match placed.fault {
            link @ (Fault::Partition(_) | Fault::Cut(_) | Fault::Heal(_) | Fault::HealAll) => self
                .topology
                .execute_link_fault(link)
                .expect("a link fault toggles links"),
            Fault::Restart(Peer::Host) => self.restart_host(),
            Fault::DelayNext { seconds } => {
                self.delay_request(Duration::from_secs(u64::from(seconds.get())), by)
            }
            Fault::DuplicateNext => self.duplicate_request(by),
            other @ (Fault::Restart(_)
            | Fault::SimultaneousRestart(_)
            | Fault::LoseNextReceipt(_)) => panic!("no C-06 plan contains {other:?}"),
        };
        for subject in SUBJECTS {
            self.credit(subject, by);
        }
        self.exercised_plan.push(ExercisedFault {
            planned: placed,
            evidence,
        });
    }

    fn restart_host(&mut self) -> FaultEvidence {
        self.topology.crash(Peer::Host);
        *self.codec.lock() = CodecRelease::Corrected;
        self.evidence.corrected_at.get_or_insert(self.barrier);
        FaultEvidence::SimCrashed {
            peers: vec![self.topology.start(Peer::Host)],
        }
    }

    fn delay_request(&mut self, delay: Duration, by: u64) -> FaultEvidence {
        let sent = self.send(WakeSubject::CorruptRecovered, by);
        self.topology
            .delay(sent.request, self.topology.now() + delay);
        self.advance_clock_by(delay);
        let delivered = self.settle(&sent);
        FaultEvidence::SimPacketFault {
            packets: u32::from(delivered.contains(&sent.request)),
        }
    }

    fn duplicate_request(&mut self, by: u64) -> FaultEvidence {
        let rejected = self.replay_rejections;
        let sent = self.send(WakeSubject::CorruptRecovered, by);
        let copy = self.topology.duplicate(sent.request);
        let delivered = self.settle(&sent);
        let duplicated = delivered.contains(&sent.request)
            && delivered.contains(&copy)
            && self.replay_rejections > rejected;
        FaultEvidence::SimPacketFault {
            packets: u32::from(duplicated),
        }
    }

    /// Run reminder cycles until the subject has no failed delivery and no tick left to replay.
    /// A subject that stays quarantined uses every cycle.
    fn recover_reminders(&mut self, subject: WakeSubject) {
        for _ in 0..RECOVERY_CYCLES {
            if is_recovered(self.drain_reminders(subject)) {
                return;
            }
        }
    }

    fn finish(mut self) -> C06SimReport {
        for subject in SUBJECTS {
            self.recover_reminders(subject);
        }
        self.next_barrier();
        self.credit(WakeSubject::CorruptRecovered, 1 + (self.seed.value % 7));
        let recovery_probe = self.attempts.pop().expect("the recovery probe settles");
        C06SimReport {
            evidence: self.evidence,
            transcript: CampaignTranscript {
                seed: self.seed,
                substrate: Substrate::DeterministicSim,
                attempts: self.attempts,
                timeline: self.timeline,
                refusals: self.refusals,
                durable_after_recovery: Vec::new(),
                wakes: self.wakes,
                exercised_plan: self.exercised_plan,
                sim_only_skipped: Vec::new(),
                recovery_probe,
            },
        }
    }
}

const fn is_recovered(drained: DrainedReminders) -> bool {
    drained.refused.is_none() && drained.replay_pending == 0
}

pub(super) struct C06SimReport {
    pub(super) transcript: CampaignTranscript,
    evidence: QuarantineEvidence,
}

impl C06SimReport {
    pub(super) fn verify(&self) -> Result<(), LawViolation> {
        let Some(corrected_at) = self.evidence.corrected_at else {
            return Err(self.violated(
                CampaignLaw::FaultsExercised,
                "C-06 never deployed the corrected release".to_owned(),
            ));
        };
        self.verify_refusals(corrected_at)?;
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
                && self.transcript.attempts.iter().any(|attempt| {
                    attempt.call == refused.call && attempt.outcome == CallerOutcome::Denied
                })
        })
    }

    fn verify_refusals(&self, corrected_at: Barrier) -> Result<(), LawViolation> {
        let law = CampaignLaw::CaseRefusalsTyped;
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

    fn verify_reminder_cycles(&self, corrected_at: Barrier) -> Result<(), LawViolation> {
        let law = CampaignLaw::WakeFollowsPolicy;
        for subject in SUBJECTS {
            let (before, after): (Vec<ReminderCycle>, Vec<ReminderCycle>) = self
                .evidence
                .cycles
                .iter()
                .filter(|cycle| cycle.drained.subject == subject)
                .partition(|cycle| cycle.barrier < corrected_at);
            let refuses =
                |cycle: &ReminderCycle| cycle.drained.refused == Some(seeded_cause(subject));
            if before.is_empty() || !before.iter().all(refuses) {
                return Err(self.violated(
                    law,
                    format!("C-06 {subject:?} did not refuse its reminder before the recovery: {before:?}"),
                ));
            }
            let settled = match subject {
                WakeSubject::CorruptRecovered => {
                    after.last().is_some_and(|last| is_recovered(last.drained))
                }
                WakeSubject::FutureSchemaQuarantined => {
                    !after.is_empty() && after.iter().all(refuses)
                }
            };
            if !settled {
                return Err(self.violated(
                    law,
                    format!("C-06 {subject:?} ended its reminder cycles with {after:?}"),
                ));
            }
        }
        Ok(())
    }
}

/// Run C-06. `release` is the codec before the first restart.
pub(super) fn run_c06_sim(
    seed: CampaignSeed,
    plan: &FaultPlan,
    release: CodecRelease,
) -> C06SimReport {
    let mut cluster = QuarantineCluster::boot(seed, release);
    cluster.refuse_both_subjects(step_delta(seed, 0));
    for placed in plan.faults() {
        cluster.execute_fault(*placed, step_delta(seed, placed.at.0));
    }
    cluster.finish()
}

#[cfg(test)]
mod tests {
    use super::super::CampaignCase;
    use super::super::fault::plan_for;
    use super::super::law::{ExpectedSubstrate, judge};
    use super::*;

    fn seed(value: u64) -> CampaignSeed {
        CampaignSeed {
            value,
            case: CampaignCase::IncompatiblePersistedStateAndMissedWake,
        }
    }

    fn healthy_report(seed: CampaignSeed) -> C06SimReport {
        let plan = plan_for(seed);
        let report = run_c06_sim(seed, &plan, CodecRelease::Defective);
        judge(&plan, ExpectedSubstrate::Sim, &report.transcript)
            .and_then(|()| report.verify())
            .unwrap_or_else(|violation| panic!("healthy C-06 must pass for {seed:?}: {violation}"));
        report
    }

    #[test]
    fn sim_lenient_codec_inversion_violates_wake_follows_policy() {
        for offset in 0_u64..8 {
            let seed = seed(0x0486_0006_u64.wrapping_add(offset));
            let _healthy = healthy_report(seed);
            let plan = plan_for(seed);
            let inverted = run_c06_sim(seed, &plan, CodecRelease::Lenient);
            let violation = judge(&plan, ExpectedSubstrate::Sim, &inverted.transcript)
                .expect_err("a codec that hides the corrupt event must fail the campaign");
            assert_eq!(
                violation.law,
                CampaignLaw::WakeFollowsPolicy,
                "unexpected violation for {seed:?}: {violation}"
            );
        }
    }

    #[test]
    fn sim_c06_scenario_checks_reject_inverted_reports() {
        let seed = seed(0x0486_0006);
        let rejected = |invert: fn(&mut C06SimReport)| {
            let mut report = healthy_report(seed);
            invert(&mut report);
            report
                .verify()
                .expect_err("the inverted report must be rejected")
                .law
        };

        assert_eq!(
            rejected(|report| report.evidence.corrected_at = None),
            CampaignLaw::FaultsExercised
        );
        assert_eq!(
            rejected(|report| report.evidence.refused[0].cause = QuarantineCause::FutureSchema),
            CampaignLaw::CaseRefusalsTyped
        );
        assert_eq!(
            rejected(|report| {
                let mut late = report.evidence.refused[0];
                late.barrier = report.evidence.corrected_at.expect("a corrected release");
                report.evidence.refused.push(late);
            }),
            CampaignLaw::CaseRefusalsTyped
        );
        for subject in SUBJECTS {
            let mut report = healthy_report(seed);
            let corrected_at = report.evidence.corrected_at.expect("a corrected release");
            report
                .evidence
                .refused
                .retain(|refused| refused.subject != subject || refused.barrier >= corrected_at);
            let violation = report
                .verify()
                .expect_err("a subject without an early refusal must be rejected");
            assert_eq!(violation.law, CampaignLaw::CaseRefusalsTyped);
        }
        assert_eq!(
            rejected(|report| {
                let corrected_at = report.evidence.corrected_at.expect("a corrected release");
                report
                    .evidence
                    .refused
                    .retain(|refused| refused.barrier < corrected_at);
            }),
            CampaignLaw::CaseRefusalsTyped
        );
        assert_eq!(
            rejected(|report| {
                for attempt in &mut report.transcript.attempts {
                    attempt.outcome = CallerOutcome::Uncertain;
                }
            }),
            CampaignLaw::CaseRefusalsTyped
        );
        assert_eq!(
            rejected(|report| report.evidence.cycles[0].drained.refused = None),
            CampaignLaw::WakeFollowsPolicy
        );
        assert_eq!(
            rejected(|report| {
                let _first = report.evidence.cycles.remove(0);
            }),
            CampaignLaw::WakeFollowsPolicy
        );
        for subject in SUBJECTS {
            let mut report = healthy_report(seed);
            let last = report
                .evidence
                .cycles
                .iter_mut()
                .rfind(|cycle| cycle.drained.subject == subject)
                .expect("a reminder cycle");
            last.drained.refused = match last.drained.refused {
                None => Some(seeded_cause(subject)),
                Some(_) => None,
            };
            let violation = report
                .verify()
                .expect_err("a wrong final reminder cycle must be rejected");
            assert_eq!(violation.law, CampaignLaw::WakeFollowsPolicy);
        }
        assert_eq!(
            rejected(|report| {
                let last = report
                    .evidence
                    .cycles
                    .iter_mut()
                    .rfind(|cycle| cycle.drained.subject == WakeSubject::CorruptRecovered)
                    .expect("a reminder cycle");
                last.drained.replay_pending = 1;
            }),
            CampaignLaw::WakeFollowsPolicy
        );
    }
}
