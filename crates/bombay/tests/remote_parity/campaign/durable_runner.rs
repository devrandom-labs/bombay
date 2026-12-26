//! C-05 on SIM: the origin crashes between its durable commit and the relay of the outbox intent.

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parking_lot::Mutex;

use crate::ports::transport::Endpoint;
use crate::sim::{PacketId, ScenarioEvent};

use super::super::sim_runner::CALL_DEADLINE;
use super::durable_ledger::{CodecRelease, Credit};
use super::durable_sim::{
    DrainedOutbox, DurableSimConfig, DurableSimHost, DurableSimInput, DurableSimObservation,
    DurableSimRole, RecipientDedup,
};
use super::fault::{DirectedLink, DistinctPair, Fault, FaultPlan, Peer, PlacedFault};
use super::law::{
    AppliedEffect, Attempt, AttemptOrigin, Barrier, CallId, CallerOutcome, CampaignLaw,
    CampaignMethod, CampaignTranscript, ExercisedFault, ExpectedEpochSpec, FaultEvidence,
    LawViolation, TimelineEvent, TimelineEventKind,
};
use super::sim_runner::step_delta;
use super::sim_topology::{SimTopology, delivered_packets, host_id_peer};
use super::{CampaignSeed, PeerGeneration, Substrate};

/// Relay cycles after the heal; each one starts one second after the previous one.
const BACKLOG_CYCLES: u32 = 32;
/// Deadlines that one relay cycle can need: a cycle sends the next page only after a settled one.
const CYCLE_DEADLINES: u32 = 8;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CallProgress {
    AwaitingRelay,
    /// The recipient confirmed its commit; the caller still reads the value.
    AwaitingRead,
}

#[derive(Clone, Copy, Debug)]
struct OpenCall {
    by: u64,
    progress: CallProgress,
}

/// A call that was committed directly before its caller crashed.
///
/// `dispatched_before_crash` guards the shape of the scenario: a relay cycle between the commit and
/// the crash would make it a different case.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct CrashedCommit {
    call: CallId,
    crashed_at: Barrier,
    dispatched_before_crash: u32,
}

/// Relay evidence that the transcript does not carry.
#[derive(Clone, Debug, Default)]
struct RelayEvidence {
    dispatched: BTreeMap<CallId, u32>,
    deduplicated: BTreeMap<CallId, u32>,
    drains: Vec<DrainedOutbox>,
    /// Calls that no relay cycle and no read after the heal could settle.
    open_after_heal: Vec<CallId>,
    crashed_commits: Vec<CrashedCommit>,
    replay_rejections: u32,
    receipt_losses: u32,
}

fn count(counter: &mut u32) {
    *counter = counter.checked_add(1).expect("evidence count fits");
}

struct DurableSimCluster {
    seed: CampaignSeed,
    topology: SimTopology<DurableSimHost>,
    barrier: u32,
    next_call: u32,
    open: BTreeMap<CallId, OpenCall>,
    attempts: Vec<Attempt>,
    timeline: Vec<TimelineEvent>,
    exercised_plan: Vec<ExercisedFault>,
    durable_after_recovery: Vec<CallId>,
    evidence: RelayEvidence,
}

impl DurableSimCluster {
    fn boot(seed: CampaignSeed, dedup: RecipientDedup) -> Self {
        Self {
            seed,
            topology: SimTopology::boot(
                DurableSimConfig::new(DurableSimRole::Origin),
                DurableSimConfig::new(DurableSimRole::Recipient {
                    dedup,
                    codec: Arc::new(Mutex::new(CodecRelease::Corrected)),
                }),
            ),
            barrier: 0,
            next_call: 1,
            open: BTreeMap::new(),
            attempts: Vec::new(),
            timeline: Vec::new(),
            exercised_plan: Vec::new(),
            durable_after_recovery: Vec::new(),
            evidence: RelayEvidence::default(),
        }
    }

    fn next_barrier(&mut self) {
        self.barrier = self.barrier.checked_add(1).expect("barrier fits");
    }

    fn recipient(&self) -> Endpoint {
        self.topology.endpoint(Peer::Host).clone()
    }

    fn settle(&mut self, call: CallId, outcome: CallerOutcome) {
        let open = self.open.remove(&call).expect("only an open call settles");
        self.attempts.push(Attempt {
            call,
            target: Peer::Host,
            expected_epoch: ExpectedEpochSpec::Any,
            method: CampaignMethod::DurableIncrement(open.by),
            origin: AttemptOrigin::Authorized,
            outcome,
        });
    }

    /// The process that saw a confirmation is gone, so each call it left open is uncertain.
    fn settle_open_as_uncertain(&mut self) {
        let open: Vec<CallId> = self.open.keys().copied().collect();
        for call in open {
            self.settle(call, CallerOutcome::Uncertain);
        }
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
            DurableSimObservation::Committed(call) => {
                assert!(
                    self.open.contains_key(call),
                    "a commit opens its call first"
                );
            }
            DurableSimObservation::Dispatched(call) => {
                count(self.evidence.dispatched.entry(*call).or_default());
            }
            DurableSimObservation::Published(call) => {
                // A later caller generation also relays the calls of a crashed one.
                if let Some(open) = self.open.get_mut(call) {
                    open.progress = CallProgress::AwaitingRead;
                }
            }
            DurableSimObservation::Applied { call, value } => self.timeline.push(TimelineEvent {
                barrier: Barrier(self.barrier),
                kind: TimelineEventKind::EffectApplied(AppliedEffect {
                    call: *call,
                    writer: observer,
                    session: u64::from(self.topology.generation(observer)),
                    epoch: 0,
                    value: *value,
                }),
            }),
            DurableSimObservation::Deduplicated(call) => {
                count(self.evidence.deduplicated.entry(*call).or_default());
            }
            // A confirmed call without a value stays open, so it can never complete.
            DurableSimObservation::Settled { value: None, .. } => {}
            DurableSimObservation::Settled {
                call,
                value: Some(value),
            } => self.settle(*call, CallerOutcome::Completed(*value)),
            DurableSimObservation::Ledger(ledger) => {
                self.durable_after_recovery = ledger.settled.keys().copied().collect();
            }
            DurableSimObservation::ReceiptLost => count(&mut self.evidence.receipt_losses),
            DurableSimObservation::ReplayRejected => count(&mut self.evidence.replay_rejections),
            DurableSimObservation::OutboxDrained(drained) => self.evidence.drains.push(*drained),
            DurableSimObservation::Quarantined { .. }
            | DurableSimObservation::CreditStopped(_)
            | DurableSimObservation::Answered { .. }
            | DurableSimObservation::Woke { .. }
            | DurableSimObservation::RemindersDrained(_) => {
                panic!("C-05 sends no direct call and has no reminder, got {observation:?}")
            }
        }
    }

    fn commit(&mut self, by: u64) -> CallId {
        let call = CallId(self.next_call);
        self.next_call = self.next_call.checked_add(1).expect("call id fits");
        self.open.insert(
            call,
            OpenCall {
                by,
                progress: CallProgress::AwaitingRelay,
            },
        );
        let events = self
            .topology
            .local(Peer::Caller, DurableSimInput::Commit(Credit { call, by }));
        self.record(&events);
        call
    }

    /// Start one relay cycle and return the requests that it sent.
    fn start_drain(&mut self) -> Vec<PacketId> {
        let recipient = self.recipient();
        let events = self
            .topology
            .local(Peer::Caller, DurableSimInput::DrainOutbox { recipient });
        self.record(&events);
        events
            .into_iter()
            .filter_map(|event| match event {
                ScenarioEvent::Enqueued { packet, .. } => Some(packet),
                _ => None,
            })
            .collect()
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

    fn advance_past_deadline(&mut self) {
        self.advance_clock_by(CALL_DEADLINE + Duration::from_secs(1));
    }

    /// Deliver until the started cycle, the `cycle`th of the run, has settled each publication.
    fn finish_drain(&mut self, cycle: usize) -> Vec<PacketId> {
        let mut delivered = self.deliver_all_due();
        for _ in 0..CYCLE_DEADLINES {
            if self.evidence.drains.len() == cycle {
                return delivered;
            }
            self.advance_past_deadline();
            delivered.extend(self.deliver_all_due());
        }
        panic!("relay cycle {cycle} did not settle for {:?}", self.seed)
    }

    fn next_cycle(&self) -> usize {
        self.evidence.drains.len() + 1
    }

    fn awaiting_read(&self) -> Vec<CallId> {
        self.open
            .iter()
            .filter(|(_, open)| open.progress == CallProgress::AwaitingRead)
            .map(|(call, _)| *call)
            .collect()
    }

    fn read_confirmed(&mut self) {
        for call in self.awaiting_read() {
            let recipient = self.recipient();
            let events = self.topology.local(
                Peer::Caller,
                DurableSimInput::ReadSettled { call, recipient },
            );
            self.record(&events);
        }
        let _delivered = self.deliver_all_due();
        if !self.awaiting_read().is_empty() {
            self.advance_past_deadline();
        }
    }

    fn relay_and_read(&mut self) {
        let cycle = self.next_cycle();
        let _sent = self.start_drain();
        let _delivered = self.finish_drain(cycle);
        self.read_confirmed();
    }

    /// Outbox deduplication needs a relay retry with a new attempt and a new sequence, which a
    /// copied datagram does not have. Apply the first call, lose its acknowledgement, and retry.
    fn retry_first_call_after_lost_acknowledgement(&mut self, by: u64) -> CallId {
        let call = self.commit(by);
        let cycle = self.next_cycle();
        for request in self.start_drain() {
            let events = self.topology.deliver(request);
            self.record(&events);
        }
        for acknowledgement in self.topology.deliverable() {
            self.topology.drop_packet(acknowledgement);
        }
        let _delivered = self.finish_drain(cycle);
        self.relay_and_read();
        call
    }

    fn execute_fault(&mut self, placed: PlacedFault, by: u64) {
        self.next_barrier();
        let evidence = match placed.fault {
            link @ (Fault::Partition(_) | Fault::Cut(_) | Fault::Heal(_) | Fault::HealAll) => {
                let toggled = self
                    .topology
                    .execute_link_fault(link)
                    .expect("a link fault toggles links");
                let _call = self.commit(by);
                toggled
            }
            Fault::Restart(Peer::Caller) => {
                self.commit_and_crash_caller(by);
                FaultEvidence::SimCrashed {
                    peers: vec![self.topology.start(Peer::Caller)],
                }
            }
            Fault::Restart(peer) => FaultEvidence::SimCrashed {
                peers: vec![self.restart_during_relay(peer, by)],
            },
            Fault::SimultaneousRestart(pair) => self.restart_both(pair, by),
            Fault::DelayNext { seconds } => {
                self.delay_first_request(Duration::from_secs(u64::from(seconds.get())), by)
            }
            Fault::DuplicateNext => self.duplicate_first_request(by),
            Fault::LoseNextReceipt(link) => self.lose_next_receipt(link, by),
        };
        self.relay_and_read();
        self.exercised_plan.push(ExercisedFault {
            planned: placed,
            evidence,
        });
    }

    /// Crash the caller after its commit and before any relay cycle.
    fn commit_and_crash_caller(&mut self, by: u64) {
        let call = self.commit(by);
        self.evidence.crashed_commits.push(CrashedCommit {
            call,
            crashed_at: Barrier(self.barrier),
            dispatched_before_crash: self
                .evidence
                .dispatched
                .get(&call)
                .copied()
                .unwrap_or_default(),
        });
        self.topology.crash(Peer::Caller);
        self.settle_open_as_uncertain();
        // An apply before the crash and one after it must not share a barrier.
        self.next_barrier();
    }

    fn restart_both(&mut self, pair: DistinctPair, by: u64) -> FaultEvidence {
        self.commit_and_crash_caller(by);
        self.topology.crash(Peer::Host);
        FaultEvidence::SimCrashed {
            peers: vec![
                self.topology.start(pair.left()),
                self.topology.start(pair.right()),
            ],
        }
    }

    /// Restart the recipient while requests to its old session are in flight.
    fn restart_during_relay(&mut self, peer: Peer, by: u64) -> PeerGeneration {
        let _call = self.commit(by);
        let cycle = self.next_cycle();
        let _in_flight = self.start_drain();
        self.topology.crash(peer);
        let restarted = self.topology.start(peer);
        let _delivered = self.finish_drain(cycle);
        restarted
    }

    fn delay_first_request(&mut self, delay: Duration, by: u64) -> FaultEvidence {
        let _call = self.commit(by);
        let cycle = self.next_cycle();
        let request = first_request(&self.start_drain());
        self.topology.delay(request, self.topology.now() + delay);
        self.advance_clock_by(delay);
        let delivered = self.finish_drain(cycle);
        FaultEvidence::SimPacketFault {
            packets: u32::from(delivered.contains(&request)),
        }
    }

    fn duplicate_first_request(&mut self, by: u64) -> FaultEvidence {
        let _call = self.commit(by);
        let rejected = self.evidence.replay_rejections;
        let cycle = self.next_cycle();
        let request = first_request(&self.start_drain());
        let copy = self.topology.duplicate(request);
        let delivered = self.finish_drain(cycle);
        let duplicated = delivered.contains(&request)
            && delivered.contains(&copy)
            && self.evidence.replay_rejections > rejected;
        FaultEvidence::SimPacketFault {
            packets: u32::from(duplicated),
        }
    }

    fn lose_next_receipt(&mut self, link: DirectedLink, by: u64) -> FaultEvidence {
        let lost = self.evidence.receipt_losses;
        self.topology.lose_next_receipt(link);
        let _call = self.commit(by);
        self.relay_and_read();
        FaultEvidence::SimPacketFault {
            packets: self
                .evidence
                .receipt_losses
                .checked_sub(lost)
                .expect("receipt losses only grow"),
        }
    }

    /// Relay after the heal until no row and no read is open.
    fn drain_backlog(&mut self) {
        for _ in 0..BACKLOG_CYCLES {
            let remaining = self.evidence.drains.last().map(|last| last.remaining);
            if remaining == Some(0) && self.open.is_empty() {
                return;
            }
            self.advance_clock_by(Duration::from_secs(1));
            self.relay_and_read();
        }
    }

    fn finish(mut self, retried: CallId) -> C05SimReport {
        self.drain_backlog();
        self.evidence.open_after_heal = self.open.keys().copied().collect();
        let events = self
            .topology
            .local(Peer::Host, DurableSimInput::ReportLedger);
        self.record(&events);
        self.settle_open_as_uncertain();
        self.next_barrier();
        let probe = self.commit(1 + (self.seed.value % 7));
        self.relay_and_read();
        self.settle_open_as_uncertain();
        let recovery_probe = self.attempts.pop().expect("the recovery probe settles");
        assert_eq!(
            recovery_probe.call, probe,
            "the recovery probe settles last"
        );
        C05SimReport {
            retried,
            evidence: self.evidence,
            transcript: CampaignTranscript {
                seed: self.seed,
                substrate: Substrate::DeterministicSim,
                attempts: self.attempts,
                timeline: self.timeline,
                refusals: Vec::new(),
                durable_after_recovery: self.durable_after_recovery,
                wakes: Vec::new(),
                exercised_plan: self.exercised_plan,
                sim_only_skipped: Vec::new(),
                recovery_probe,
            },
        }
    }
}

fn first_request(sent: &[PacketId]) -> PacketId {
    *sent.first().expect("a committed call sends a request")
}

pub(super) struct C05SimReport {
    pub(super) transcript: CampaignTranscript,
    retried: CallId,
    evidence: RelayEvidence,
}

impl C05SimReport {
    pub(super) fn verify(&self, seed: CampaignSeed) -> Result<(), LawViolation> {
        self.verify_retried_call()
            .and_then(|()| self.verify_crashed_commits())
            .and_then(|()| {
                verify_relay_backlog(
                    &self.evidence.drains,
                    &self.evidence.open_after_heal,
                    &self.transcript,
                )
            })
            .map_err(|broken| broken.bind(seed))
    }

    fn applied_at(&self, wanted: CallId) -> Vec<Barrier> {
        self.transcript
            .timeline
            .iter()
            .filter_map(|event| match event.kind {
                TimelineEventKind::EffectApplied(effect) if effect.call == wanted => {
                    Some(event.barrier)
                }
                _ => None,
            })
            .collect()
    }

    fn outcome(&self, wanted: CallId) -> Option<CallerOutcome> {
        self.transcript
            .attempts
            .iter()
            .find(|attempt| attempt.call == wanted)
            .map(|attempt| attempt.outcome)
    }

    fn verify_retried_call(&self) -> Result<(), BrokenScenario> {
        let applied = self.applied_at(self.retried).len();
        let deduplicated = self.evidence.deduplicated.get(&self.retried).copied();
        let outcome = self.outcome(self.retried);
        if applied == 1
            && deduplicated.is_some()
            && matches!(outcome, Some(CallerOutcome::Completed(_)))
        {
            return Ok(());
        }
        Err(BrokenScenario {
            law: CampaignLaw::AtMostOnceApply,
            detail: format!(
                "C-05 call {:?} with a lost acknowledgement applied {applied} times, deduplicated {deduplicated:?}, outcome {outcome:?}",
                self.retried
            ),
        })
    }

    fn verify_crashed_commits(&self) -> Result<(), BrokenScenario> {
        if self.evidence.crashed_commits.is_empty() {
            return Err(BrokenScenario {
                law: CampaignLaw::FaultsExercised,
                detail: "C-05 never crashed the caller between a commit and its relay".to_owned(),
            });
        }
        for crashed in &self.evidence.crashed_commits {
            let applied = self.applied_at(crashed.call);
            let outcome = self.outcome(crashed.call);
            let relayed_after_crash = matches!(applied[..], [at] if at > crashed.crashed_at);
            if crashed.dispatched_before_crash != 0
                || !relayed_after_crash
                || outcome != Some(CallerOutcome::Uncertain)
            {
                return Err(BrokenScenario {
                    law: CampaignLaw::UncertainIsHonest,
                    detail: format!(
                        "C-05 {crashed:?} must apply once after the crash and stay Uncertain, applied at {applied:?}, outcome {outcome:?}"
                    ),
                });
            }
        }
        Ok(())
    }
}

/// Every relay cycle settled each row without a quarantine or a fence, the last one left no
/// backlog, every call settled after the heal, and the recipient recovered every committed call.
pub(super) fn verify_relay_backlog(
    drains: &[DrainedOutbox],
    open_after_heal: &[CallId],
    transcript: &CampaignTranscript,
) -> Result<(), BrokenScenario> {
    let law = CampaignLaw::AcknowledgedSurvivesRestart;
    if let Some(stuck) = drains
        .iter()
        .find(|drained| drained.quarantined != 0 || drained.fenced != 0)
    {
        return Err(BrokenScenario {
            law,
            detail: format!("C-05 relay cycle quarantined or fenced a row: {stuck:?}"),
        });
    }
    // A dead-lettered row leaves the actionable backlog without a publication.
    if let Some(dead) = drains.iter().find(|drained| drained.dead_lettered != 0) {
        return Err(BrokenScenario {
            law,
            detail: format!("C-05 relay cycle dead-lettered a row: {dead:?}"),
        });
    }
    let last = drains.last();
    if last.map(|drained| drained.remaining) != Some(0) {
        return Err(BrokenScenario {
            law,
            detail: format!("C-05 left an outbox backlog: {last:?}"),
        });
    }
    if !open_after_heal.is_empty() {
        return Err(BrokenScenario {
            law: CampaignLaw::RecoversAfterHeal,
            detail: format!("C-05 calls {open_after_heal:?} did not settle after the heal"),
        });
    }
    let committed: BTreeSet<CallId> = transcript
        .attempts
        .iter()
        .map(|attempt| attempt.call)
        .collect();
    let recovered: BTreeSet<CallId> = transcript.durable_after_recovery.iter().copied().collect();
    if committed != recovered {
        return Err(BrokenScenario {
            law,
            detail: format!(
                "C-05 committed {committed:?} but the recipient recovered {recovered:?}"
            ),
        });
    }
    Ok(())
}

/// A failed scenario check, before it is bound to its seed.
pub(super) struct BrokenScenario {
    law: CampaignLaw,
    detail: String,
}

impl BrokenScenario {
    pub(super) fn bind(self, seed: CampaignSeed) -> LawViolation {
        LawViolation {
            law: self.law,
            seed,
            detail: self.detail,
        }
    }
}

pub(super) fn run_c05_sim(
    seed: CampaignSeed,
    plan: &FaultPlan,
    dedup: RecipientDedup,
) -> C05SimReport {
    let mut cluster = DurableSimCluster::boot(seed, dedup);
    let retried = cluster.retry_first_call_after_lost_acknowledgement(step_delta(seed, 0));
    for placed in plan.faults() {
        cluster.execute_fault(*placed, step_delta(seed, placed.at.0));
    }
    cluster.finish(retried)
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
            case: CampaignCase::CrashBetweenCommitAndRelay,
        }
    }

    fn healthy_report(seed: CampaignSeed) -> C05SimReport {
        let plan = plan_for(seed);
        let report = run_c05_sim(seed, &plan, RecipientDedup::Token);
        judge(&plan, ExpectedSubstrate::Sim, &report.transcript)
            .and_then(|()| report.verify(seed))
            .unwrap_or_else(|violation| panic!("healthy C-05 must pass for {seed:?}: {violation}"));
        report
    }

    #[test]
    fn sim_recipient_dedup_inversion_violates_at_most_once_apply() {
        for offset in 0_u64..8 {
            let seed = seed(0x0486_0005_u64.wrapping_add(offset));
            let _healthy = healthy_report(seed);
            let plan = plan_for(seed);
            let inverted = run_c05_sim(seed, &plan, RecipientDedup::Bypassed);
            let violation = judge(&plan, ExpectedSubstrate::Sim, &inverted.transcript)
                .expect_err("a bypassed recipient deduplication must fail the campaign");
            assert_eq!(
                violation.law,
                CampaignLaw::AtMostOnceApply,
                "unexpected violation for {seed:?}: {violation}"
            );
        }
    }

    #[test]
    fn sim_c05_scenario_checks_reject_inverted_reports() {
        let seed = seed(0x0486_0005);
        let rejected = |invert: fn(&mut C05SimReport)| {
            let mut report = healthy_report(seed);
            invert(&mut report);
            report
                .verify(seed)
                .expect_err("the inverted report must be rejected")
                .law
        };

        assert_eq!(
            rejected(|report| report.evidence.deduplicated.clear()),
            CampaignLaw::AtMostOnceApply
        );
        assert_eq!(
            rejected(|report| {
                let retried = report.retried;
                for attempt in &mut report.transcript.attempts {
                    if attempt.call == retried {
                        attempt.outcome = CallerOutcome::Uncertain;
                    }
                }
            }),
            CampaignLaw::AtMostOnceApply
        );
        assert_eq!(
            rejected(|report| {
                let first_apply = report.transcript.timeline[0];
                report.transcript.timeline.push(first_apply);
            }),
            CampaignLaw::AtMostOnceApply
        );
        assert_eq!(
            rejected(|report| {
                let retried = report.retried;
                report.transcript.timeline.retain(|event| {
                    !matches!(event.kind, TimelineEventKind::EffectApplied(effect) if effect.call == retried)
                });
            }),
            CampaignLaw::AtMostOnceApply
        );
        assert_eq!(
            rejected(|report| report.evidence.crashed_commits.clear()),
            CampaignLaw::FaultsExercised
        );
        assert_eq!(
            rejected(|report| report.evidence.crashed_commits[0].dispatched_before_crash = 1),
            CampaignLaw::UncertainIsHonest
        );
        assert_eq!(
            rejected(|report| {
                let crashed = report.evidence.crashed_commits[0].call;
                report.evidence.crashed_commits[0].crashed_at = report.applied_at(crashed)[0];
            }),
            CampaignLaw::UncertainIsHonest
        );
        assert_eq!(
            rejected(|report| {
                let crashed = report.evidence.crashed_commits[0].call;
                for attempt in &mut report.transcript.attempts {
                    if attempt.call == crashed {
                        attempt.outcome = CallerOutcome::Completed(1);
                    }
                }
            }),
            CampaignLaw::UncertainIsHonest
        );
        assert_eq!(
            rejected(|report| report.evidence.drains[0].quarantined = 1),
            CampaignLaw::AcknowledgedSurvivesRestart
        );
        assert_eq!(
            rejected(|report| report.evidence.drains[0].dead_lettered = 1),
            CampaignLaw::AcknowledgedSurvivesRestart
        );
        assert_eq!(
            rejected(|report| report.evidence.drains[0].fenced = 1),
            CampaignLaw::AcknowledgedSurvivesRestart
        );
        assert_eq!(
            rejected(|report| {
                let last = report.evidence.drains.last_mut().expect("a relay cycle");
                last.remaining = 1;
            }),
            CampaignLaw::AcknowledgedSurvivesRestart
        );
        assert_eq!(
            rejected(|report| report.evidence.open_after_heal.push(report.retried)),
            CampaignLaw::RecoversAfterHeal
        );
        assert_eq!(
            rejected(|report| {
                let _lost = report.transcript.durable_after_recovery.pop();
            }),
            CampaignLaw::AcknowledgedSurvivesRestart
        );
    }
}
