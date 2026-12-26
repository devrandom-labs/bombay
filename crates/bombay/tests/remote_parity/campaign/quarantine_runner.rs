//! C-06: the recipient holds persisted state that its codec cannot replay. A corrected release
//! recovers one ledger and the reminder ticks that it missed; the other stays quarantined. This
//! module runs the case on SIM and checks the evidence of both substrates.

use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::sim::{PacketId, ScenarioEvent};

use super::super::sim_runner::CALL_DEADLINE;
use super::durable_ledger::{CodecRelease, Credit, Wake};
use super::durable_sim::{
    DurableSimConfig, DurableSimHost, DurableSimInput, DurableSimObservation, DurableSimRole,
    LedgerReply, RecipientDedup, seed_sim_subjects,
};
use super::fault::{Fault, FaultPlan, Peer, PlacedFault};
use super::law::{
    AppliedEffect, Attempt, AttemptOrigin, Barrier, C06_RECOVERED_AT_MS, CallId, CallerOutcome,
    CampaignLaw, CampaignMethod, CampaignTranscript, ExercisedFault, ExpectedEpochSpec,
    FaultEvidence, HostRefusal, LawViolation, Refusal, TimelineEvent, TimelineEventKind, WakeFired,
    WakePhase, WakeSubject,
};
use super::sim_runner::step_delta;
use super::sim_topology::{SimTopology, delivered_packets, host_id_peer};
use super::wake_subjects::{
    CommittedClaim, DirectCredit, DrainedReminders, QuarantineCause, ReminderSettlement,
    StoppedCredit,
};
use super::{CampaignSeed, Substrate};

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
#[derive(Clone, Copy, Debug)]
pub(super) struct RefusedCredit {
    pub(super) barrier: Barrier,
    pub(super) call: CallId,
    pub(super) subject: WakeSubject,
    pub(super) cause: QuarantineCause,
}

#[derive(Clone, Debug)]
pub(super) struct ReminderCycle {
    pub(super) barrier: Barrier,
    pub(super) drained: DrainedReminders,
}

/// Quarantine evidence that the transcript does not carry.
#[derive(Clone, Debug, Default)]
pub(super) struct QuarantineEvidence {
    pub(super) sent: BTreeMap<CallId, WakeSubject>,
    pub(super) refused: Vec<RefusedCredit>,
    pub(super) stopped: Vec<StoppedCredit>,
    /// The cause that the caller read from each signed refusal.
    denials: BTreeMap<CallId, QuarantineCause>,
    pub(super) cycles: Vec<ReminderCycle>,
    /// Barrier of the first restart, which deploys the corrected release.
    pub(super) corrected_at: Option<Barrier>,
}

impl QuarantineEvidence {
    /// The outcome of a call that its ledger answered with `reply`.
    pub(super) fn answered(&mut self, call: CallId, reply: LedgerReply) -> CallerOutcome {
        match reply {
            LedgerReply::Applied(value) => CallerOutcome::Completed(value),
            LedgerReply::Quarantined(cause) => {
                self.denials.insert(call, cause);
                CallerOutcome::Denied
            }
            LedgerReply::Settled(_) => panic!("a direct credit does not read, got {reply:?}"),
        }
    }

    pub(super) const fn fired(&self, subject: WakeSubject, wake: Wake) -> WakeFired {
        WakeFired {
            reminder: wake.reminder,
            due: wake.due,
            fired_at: C06_RECOVERED_AT_MS,
            subject,
            phase: match self.corrected_at {
                None => WakePhase::WhileQuarantined,
                Some(_) => WakePhase::AfterRecovery,
            },
        }
    }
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
        seed_sim_subjects(store, topology.endpoint(Peer::Host))
            .expect("the seeding runtime starts");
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
        match observation {
            &DurableSimObservation::Applied { call, value } => self.timeline.push(TimelineEvent {
                barrier: self.barrier,
                kind: TimelineEventKind::EffectApplied(AppliedEffect {
                    call,
                    writer: observer,
                    session: u64::from(self.topology.generation(observer)),
                    epoch: 0,
                    value,
                }),
            }),
            &DurableSimObservation::Quarantined {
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
            DurableSimObservation::CreditStopped(stopped) => {
                self.evidence.stopped.push(stopped.clone());
            }
            &DurableSimObservation::Answered { call, reply } => {
                let earlier = self.answers.insert(call, reply);
                assert_eq!(earlier, None, "one call has one answer");
            }
            &DurableSimObservation::Woke { subject, wake } => {
                self.wakes.push(self.evidence.fired(subject, wake));
            }
            DurableSimObservation::RemindersDrained(drained) => {
                self.evidence.cycles.push(ReminderCycle {
                    barrier: self.barrier,
                    drained: drained.clone(),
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
        self.evidence.sent.insert(call, subject);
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
        delivered_packets(events)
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
        let outcome = if let Some(reply) = self.answers.remove(&sent.call) {
            self.evidence.answered(sent.call, reply)
        } else {
            self.advance_clock_by(CALL_DEADLINE + Duration::from_secs(1));
            CallerOutcome::Uncertain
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
            .clone()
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

    /// Run reminder cycles until nothing is due. A subject that stays quarantined uses every cycle.
    fn recover_reminders(&mut self, subject: WakeSubject) {
        for _ in 0..RECOVERY_CYCLES {
            if self.drain_reminders(subject).settlement.is_none() {
                return;
            }
        }
    }

    fn finish(mut self) -> C06Report {
        for subject in SUBJECTS {
            self.recover_reminders(subject);
        }
        self.next_barrier();
        self.credit(WakeSubject::CorruptRecovered, 1 + (self.seed.value % 7));
        let recovery_probe = self.attempts.pop().expect("the recovery probe settles");
        C06Report {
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

pub(super) struct C06Report {
    pub(super) transcript: CampaignTranscript,
    pub(super) evidence: QuarantineEvidence,
}

impl C06Report {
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
                && self.evidence.denials.get(&refused.call) == Some(&refused.cause)
        })
    }

    fn applies_in_quarantine(&self, event: &TimelineEvent, corrected_at: Barrier) -> bool {
        let TimelineEventKind::EffectApplied(effect) = &event.kind else {
            return false;
        };
        match self.evidence.sent[&effect.call] {
            WakeSubject::CorruptRecovered => event.barrier < corrected_at,
            WakeSubject::FutureSchemaQuarantined => true,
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
        if let Some(denial) = self
            .evidence
            .denials
            .iter()
            .find(|(call, cause)| **cause != seeded_cause(self.evidence.sent[call]))
        {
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

/// Run C-06. `release` is the codec before the first restart.
pub(super) fn run_c06_sim(
    seed: CampaignSeed,
    plan: &FaultPlan,
    release: CodecRelease,
) -> C06Report {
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

    fn healthy_report(seed: CampaignSeed) -> C06Report {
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
        let rejected = |invert: fn(&mut C06Report)| {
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
                report.evidence.denials.clear();
                for attempt in &mut report.transcript.attempts {
                    attempt.outcome = CallerOutcome::Uncertain;
                }
            }),
            CampaignLaw::CaseRefusalsTyped
        );
        assert_eq!(
            rejected(|report| report.transcript.recovery_probe.outcome = CallerOutcome::Denied),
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
            rejected(|report| {
                for cause in report.evidence.denials.values_mut() {
                    *cause = QuarantineCause::Decode;
                }
            }),
            CampaignLaw::CaseRefusalsTyped
        );
        for subject in SUBJECTS {
            let mut report = healthy_report(seed);
            let refused = *report
                .evidence
                .refused
                .iter()
                .rfind(|refused| refused.subject == subject)
                .expect("a refused call");
            report.transcript.timeline.push(TimelineEvent {
                barrier: refused.barrier,
                kind: TimelineEventKind::EffectApplied(AppliedEffect {
                    call: refused.call,
                    writer: Peer::Host,
                    session: 1,
                    epoch: 0,
                    value: 1,
                }),
            });
            let violation = report
                .verify()
                .expect_err("an apply on a quarantined ledger must be rejected");
            assert_eq!(violation.law, CampaignLaw::CaseRefusalsTyped);
        }
    }

    #[test]
    fn sim_c06_rejects_a_credit_that_stopped_without_a_typed_cause() {
        let mut report = healthy_report(seed(0x0486_0006));
        report.evidence.stopped.push(StoppedCredit {
            direct: DirectCredit {
                credit: Credit {
                    call: CallId(1),
                    by: 1,
                },
                subject: WakeSubject::CorruptRecovered,
            },
            error: "a store failure".to_owned(),
        });

        let violation = report
            .verify()
            .expect_err("a credit that stopped untyped must be rejected");
        assert_eq!(violation.law, CampaignLaw::CaseRefusalsTyped);
    }

    #[test]
    fn sim_c06_reminder_checks_reject_each_changed_cycle() {
        let seed = seed(0x0486_0006);
        let cycles = healthy_report(seed).evidence.cycles.len();
        for index in 0..cycles {
            let mut missing = healthy_report(seed);
            let removed = missing.evidence.cycles.remove(index);
            let mut unclaimed = healthy_report(seed);
            unclaimed.evidence.cycles[index].drained.claim = match removed.drained.claim {
                Some(CommittedClaim::Adopted) => Some(CommittedClaim::First),
                Some(CommittedClaim::First) | None => Some(CommittedClaim::Adopted),
            };
            let mut unsettled = healthy_report(seed);
            unsettled.evidence.cycles[index].drained.settlement = match removed.drained.settlement {
                Some(ReminderSettlement::Refused(QuarantineCause::Decode)) => {
                    Some(ReminderSettlement::Refused(QuarantineCause::FutureSchema))
                }
                Some(ReminderSettlement::Refused(QuarantineCause::FutureSchema)) => {
                    Some(ReminderSettlement::Refused(QuarantineCause::Decode))
                }
                Some(ReminderSettlement::ConsumedBeforeReplay) | None => {
                    Some(ReminderSettlement::Consumed)
                }
                Some(ReminderSettlement::Consumed | ReminderSettlement::Unexpected(_)) => None,
            };
            let mut unexpected = healthy_report(seed);
            unexpected.evidence.cycles[index].drained.settlement =
                Some(ReminderSettlement::Unexpected("a store failure".to_owned()));
            for inverted in [missing, unclaimed, unsettled, unexpected] {
                let violation = inverted
                    .verify()
                    .expect_err("a changed reminder cycle must be rejected");
                assert_eq!(violation.law, CampaignLaw::WakeFollowsPolicy);
            }
        }
    }
}
