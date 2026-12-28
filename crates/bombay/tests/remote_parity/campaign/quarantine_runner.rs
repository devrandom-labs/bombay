//! C-06: the recipient holds persisted state that its codec cannot replay. A corrected release
//! recovers one ledger and the wakes that it missed; the other stays quarantined. This
//! module runs the case on SIM.

use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::sim::{PacketId, ScenarioEvent};

use super::super::sim_runner::CALL_DEADLINE;
use super::durable_evidence::{
    Credit, DirectCredit, DrainedWakes, QuarantineEvidence, RECOVERY_CYCLES, RefusedCredit,
    SUBJECTS, WakeCycle,
};
use super::durable_ledger::{CodecRelease, Wake};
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
use super::{CampaignSeed, Substrate};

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
            timer: wake.timer,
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
            dedup: RecipientDedup::Job,
            codec: Arc::clone(&codec),
        });
        let store = recipient.store();
        let topology = SimTopology::boot(DurableSimConfig::new(DurableSimRole::Origin), recipient);
        // The host reads a ledger only when a call or a wake cycle names it.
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
            DurableSimObservation::WakesDrained(drained) => {
                self.evidence.cycles.push(WakeCycle {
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
            | DurableSimObservation::JobsDrained(_) => {
                panic!("C-06 relays no credit and loses no receipt, got {observation:?}")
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

    fn drain_wakes(&mut self, subject: WakeSubject) -> DrainedWakes {
        let events = self
            .topology
            .local(Peer::Host, DurableSimInput::DrainWakes(subject));
        self.record(&events);
        self.evidence
            .cycles
            .last()
            .expect("a wake cycle reports its result")
            .drained
            .clone()
    }

    /// Prove that both ledgers are quarantined before any fault. The cycle spends the first
    /// attempt of each wake, which the recovery must continue and not repeat.
    fn refuse_both_subjects(&mut self, by: u64) {
        for subject in SUBJECTS {
            self.credit(subject, by);
            let _drained = self.drain_wakes(subject);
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

    /// Run wake cycles until nothing is due. A subject that stays quarantined uses every cycle.
    fn recover_wakes(&mut self, subject: WakeSubject) {
        for _ in 0..RECOVERY_CYCLES {
            if self.drain_wakes(subject).runs.is_empty() {
                return;
            }
        }
    }

    fn finish(mut self) -> C06Report {
        for subject in SUBJECTS {
            self.recover_wakes(subject);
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

#[derive(Clone)]
pub(super) struct C06Report {
    pub(super) transcript: CampaignTranscript,
    pub(super) evidence: QuarantineEvidence,
}

impl C06Report {
    pub(super) fn verify(&self) -> Result<(), LawViolation> {
        self.evidence.verify(&self.transcript)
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
    use core::num::{NonZeroU32, NonZeroU64};

    use super::super::CampaignCase;
    use super::super::durable_evidence::{QuarantineCause, StoppedCredit, WakeRun, WakeSettlement};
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
    fn sim_c06_rejects_an_apply_and_a_denial_of_a_call_that_was_never_sent() {
        let unsent = CallId(u32::MAX);
        let mut applied = healthy_report(seed(0x0486_0006));
        applied.transcript.timeline.push(TimelineEvent {
            barrier: applied.evidence.corrected_at.expect("a corrected release"),
            kind: TimelineEventKind::EffectApplied(AppliedEffect {
                call: unsent,
                writer: Peer::Host,
                session: 1,
                epoch: 0,
                value: 1,
            }),
        });
        let mut denied = healthy_report(seed(0x0486_0006));
        denied
            .evidence
            .denials
            .insert(unsent, QuarantineCause::Decode);

        for report in [applied, denied] {
            let violation = report
                .verify()
                .expect_err("an answer to an unsent call must be rejected");
            assert_eq!(violation.law, CampaignLaw::CaseRefusalsTyped);
        }
    }

    /// One edit to healthy C-06 evidence and a part of the detail that must reject it.
    struct RefusalEdit {
        edit: fn(&mut C06Report),
        detail: &'static str,
    }

    /// The remaining refusals still satisfy every other check, so only the comparison with the
    /// transcript, the sent calls and the denials can see each edit.
    #[test]
    fn sim_c06_rejects_refusal_evidence_that_omits_repeats_or_misplaces_a_call() {
        let edits = [
            RefusalEdit {
                edit: |report| {
                    let _omitted = report.evidence.refused.pop();
                },
                detail: "but the evidence names",
            },
            RefusalEdit {
                edit: |report| {
                    let mut repeated = report.evidence.refused[0];
                    repeated.barrier = report.evidence.corrected_at.expect("a corrected release");
                    repeated.subject = WakeSubject::FutureSchemaQuarantined;
                    repeated.cause = QuarantineCause::FutureSchema;
                    report.evidence.refused.insert(0, repeated);
                },
                detail: "but the evidence names",
            },
            RefusalEdit {
                edit: |report| {
                    let call = report.transcript.recovery_probe.call;
                    assert_eq!(
                        report.evidence.sent.get(&call),
                        Some(&WakeSubject::CorruptRecovered),
                        "the probe reaches the recovered ledger"
                    );
                    report.transcript.refusals.push(Refusal {
                        call,
                        observer: Peer::Host,
                        kind: HostRefusal::Quarantined,
                    });
                    report.evidence.refused.push(RefusedCredit {
                        barrier: report.evidence.corrected_at.expect("a corrected release"),
                        call,
                        subject: WakeSubject::FutureSchemaQuarantined,
                        cause: QuarantineCause::FutureSchema,
                    });
                },
                detail: "was not sent to",
            },
            RefusalEdit {
                edit: |report| {
                    let omitted = report.evidence.refused.pop().expect("a refused call");
                    report
                        .transcript
                        .refusals
                        .retain(|refusal| refusal.call != omitted.call);
                },
                detail: "that no ledger recorded",
            },
        ];
        for RefusalEdit { edit, detail } in edits {
            let mut report = healthy_report(seed(0x0486_0006));
            edit(&mut report);
            let violation = report
                .verify()
                .expect_err("incomplete refusal evidence must be rejected");
            assert_eq!(violation.law, CampaignLaw::CaseRefusalsTyped);
            assert!(violation.detail.contains(detail), "{violation}");
        }
    }

    /// Any settlement other than `settlement`.
    fn other_settlement(settlement: &WakeSettlement) -> WakeSettlement {
        match settlement {
            WakeSettlement::Refused(QuarantineCause::Decode) => {
                WakeSettlement::Refused(QuarantineCause::FutureSchema)
            }
            WakeSettlement::Refused(QuarantineCause::FutureSchema) => {
                WakeSettlement::Refused(QuarantineCause::Decode)
            }
            WakeSettlement::Consumed => WakeSettlement::Refused(QuarantineCause::Decode),
            WakeSettlement::Unexpected(_) => WakeSettlement::Consumed,
        }
    }

    /// Every single change of `runs`: one run fewer, another occurrence, another attempt and
    /// another settlement of each run, and one run more.
    fn changed_runs(runs: &[WakeRun]) -> Vec<Vec<WakeRun>> {
        let edited = |index: usize, edit: &dyn Fn(&mut WakeRun)| {
            let mut changed = runs.to_vec();
            edit(&mut changed[index]);
            changed
        };
        let mut changes: Vec<Vec<WakeRun>> = (0..runs.len())
            .flat_map(|index| {
                let mut fewer = runs.to_vec();
                fewer.remove(index);
                [
                    fewer,
                    edited(index, &|run| {
                        run.occurrence = run.occurrence.checked_add(1).expect("few occurrences");
                    }),
                    edited(index, &|run| {
                        run.attempt = run.attempt.checked_add(1).expect("few attempts");
                    }),
                    edited(index, &|run| {
                        run.settlement = other_settlement(&run.settlement);
                    }),
                    edited(index, &|run| {
                        run.settlement = WakeSettlement::Unexpected("a store failure".to_owned());
                    }),
                ]
            })
            .collect();
        let mut more = runs.to_vec();
        more.push(WakeRun {
            occurrence: NonZeroU64::MIN,
            attempt: NonZeroU32::MIN,
            settlement: WakeSettlement::Consumed,
        });
        changes.push(more);
        changes
    }

    #[test]
    fn sim_c06_wake_checks_reject_each_changed_cycle() {
        let healthy = healthy_report(seed(0x0486_0006));
        let rejected = |change: &dyn Fn(&mut Vec<WakeCycle>)| {
            let mut report = healthy.clone();
            change(&mut report.evidence.cycles);
            report
                .verify()
                .expect_err("a changed wake cycle must be rejected")
                .law
        };
        for (index, cycle) in healthy.evidence.cycles.iter().enumerate() {
            assert_eq!(
                rejected(&|cycles| {
                    cycles.remove(index);
                }),
                CampaignLaw::WakeFollowsPolicy
            );
            for runs in changed_runs(&cycle.drained.runs) {
                assert_eq!(
                    rejected(&|cycles| cycles[index].drained.runs.clone_from(&runs)),
                    CampaignLaw::WakeFollowsPolicy,
                    "cycle {index} with the runs {runs:?}"
                );
            }
        }
    }
}
