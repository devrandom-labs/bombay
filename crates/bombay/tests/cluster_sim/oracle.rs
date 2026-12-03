use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::actor::AttemptId;
use super::runner::LEASE;
use super::script::{
    Action, ActionId, Attempt, HORIZON, Link, NetworkAction, PacketLabel, Scenario, ScheduledAction,
};
use super::trace::{
    AdmissionRow, Boot, CallerOutcome, ControlRow, Disposition, DropCause, EffectRow, LinkCause,
    Mailbox, Observation, PacketEvent, PacketRow, ReadbackRow, Refusal, Role, Stage, SubmissionRow,
    Trace, TraceRow, Verification,
};

/// Laws in declared order; a tie at one action reports the earliest law.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum Law {
    HistoryCompleteness,
    HostOwnership,
    PacketAccounting,
    NoDoubleEffect,
    ReplayLifetime,
    OutcomeEvidence,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum Cut {
    BeforeAdmission,
    EffectBeforeReply,
    AfterReply,
    Loss,
    Delay,
    Reorder,
    Duplicate,
    Partition,
    Route,
    Grant,
    Key,
    Timer,
    AuthorityExpiry,
    Restart,
    ReceiptLoss,
}

impl Cut {
    pub(super) const ALL: [Self; 15] = [
        Self::BeforeAdmission,
        Self::EffectBeforeReply,
        Self::AfterReply,
        Self::Loss,
        Self::Delay,
        Self::Reorder,
        Self::Duplicate,
        Self::Partition,
        Self::Route,
        Self::Grant,
        Self::Key,
        Self::Timer,
        Self::AuthorityExpiry,
        Self::Restart,
        Self::ReceiptLoss,
    ];
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Milestone {
    Row,
    Boot,
    Enqueue,
    Terminal,
    Delivery,
    Delay,
    Copy,
    Submission,
    Reservation,
    Admission,
    Effect,
    Publication,
    Verification,
    Outcome,
    Readback,
    Timer,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Mismatch {
    Missing(Milestone),
    Repeated(Milestone),
    Conflicting(Milestone),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Subject {
    Host(u32),
    Packet(PacketLabel),
    Attempt(AttemptId),
}

/// The failure key: shrinking keeps a candidate only if this exact value recurs.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Failure {
    pub(super) law: Law,
    pub(super) cut: Cut,
    pub(super) action: ActionId,
    pub(super) subject: Subject,
    pub(super) mismatch: Mismatch,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Violation {
    pub(super) failure: Failure,
    pub(super) rows: Vec<TraceRow>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum Assessment {
    Passed { exercised: BTreeSet<Cut> },
    Incomplete { missing: BTreeSet<Cut> },
    Violated(Box<Violation>),
}

/// Check a complete external history against the authored schedule alone.
pub(super) fn check(scenario: &Scenario, trace: &Trace) -> Assessment {
    let history = History::new(scenario, trace);
    let mut failures = Vec::new();
    history.ownership(&mut failures);
    history.packets(&mut failures);
    history.effects(&mut failures);
    history.replay(&mut failures);
    history.outcomes(&mut failures);
    history.completeness(&mut failures);
    if let Some(failure) = history.first(failures) {
        let rows = trace
            .rows
            .iter()
            .filter(|row| row.action == failure.action)
            .cloned()
            .collect();
        return Assessment::Violated(Box::new(Violation { failure, rows }));
    }
    let exercised = history.exercised();
    let missing: BTreeSet<Cut> = history
        .inapplicable()
        .filter_map(|action| intent(&action.action))
        .filter(|cut| !exercised.contains(cut))
        .collect();
    if missing.is_empty() {
        Assessment::Passed { exercised }
    } else {
        Assessment::Incomplete { missing }
    }
}

struct Span {
    started: usize,
    started_by: ActionId,
    crashed: Option<usize>,
    at: Duration,
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Position {
    action: usize,
    law: Law,
}

struct History<'a> {
    scenario: &'a Scenario,
    trace: &'a Trace,
    attempts: BTreeMap<AttemptId, Attempt>,
    boots: BTreeMap<Boot, Span>,
    starts: BTreeMap<ActionId, Boot>,
    carried: BTreeMap<PacketLabel, Carried>,
}

#[derive(Clone, Copy)]
struct Carried {
    attempt: AttemptId,
    role: Role,
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct Sequence {
    caller: String,
    sequence: u64,
}

#[derive(Clone, Copy)]
struct Finding {
    law: Law,
    cut: Cut,
    subject: Subject,
    mismatch: Mismatch,
}

fn fail(failures: &mut Vec<Failure>, action: ActionId, finding: Finding) {
    failures.push(Failure {
        law: finding.law,
        cut: finding.cut,
        action,
        subject: finding.subject,
        mismatch: finding.mismatch,
    });
}

impl<'a> History<'a> {
    fn new(scenario: &'a Scenario, trace: &'a Trace) -> Self {
        let mut boots = BTreeMap::new();
        let mut starts = BTreeMap::new();
        let mut carried = BTreeMap::new();
        let mut now = Duration::ZERO;
        for (index, row) in trace.rows.iter().enumerate() {
            match &row.observation {
                Observation::Started(boot) => {
                    starts.insert(row.action, boot.clone());
                    boots.entry(boot.clone()).or_insert(Span {
                        started: index,
                        started_by: row.action,
                        crashed: None,
                        at: now,
                    });
                }
                Observation::Crashed(boot) => {
                    if let Some(span) = boots.get_mut(boot) {
                        span.crashed.get_or_insert(index);
                    }
                }
                Observation::Control(ControlRow::Tick(tick)) => now = *tick,
                Observation::Submission(sent) | Observation::Publication(sent) => {
                    if let Some(packet) = sent.packet {
                        carried.insert(
                            packet,
                            Carried {
                                attempt: sent.attempt,
                                role: sent.role,
                            },
                        );
                    }
                }
                Observation::Packet(PacketRow {
                    packet,
                    event: PacketEvent::Copied { original },
                    ..
                }) => {
                    if let Some(source) = carried.get(original).copied() {
                        carried.insert(*packet, source);
                    }
                }
                _ => {}
            }
        }
        Self {
            scenario,
            trace,
            attempts: scenario.attempts(),
            boots,
            starts,
            carried,
        }
    }

    fn rows(&self) -> impl Iterator<Item = (usize, &'a TraceRow)> + 'a {
        self.trace.rows.iter().enumerate()
    }

    fn live(&self, boot: &Boot, index: usize) -> bool {
        self.boots
            .get(boot)
            .is_some_and(|span| span.started < index && span.crashed.is_none_or(|end| index < end))
    }

    fn first(&self, failures: Vec<Failure>) -> Option<Failure> {
        let explained: BTreeSet<ActionId> = failures
            .iter()
            .filter(|failure| failure.law != Law::HistoryCompleteness)
            .map(|failure| failure.action)
            .collect();
        failures
            .into_iter()
            .filter(|failure| {
                failure.law != Law::HistoryCompleteness
                    || failure.mismatch != Mismatch::Missing(Milestone::Row)
                    || !explained.contains(&failure.action)
            })
            .enumerate()
            .min_by_key(|(order, failure)| {
                (
                    Position {
                        action: self.position(failure.action),
                        law: failure.law,
                    },
                    *order,
                )
            })
            .map(|(_, failure)| failure)
    }

    fn position(&self, action: ActionId) -> usize {
        if action.authored() {
            self.scenario.position(action)
        } else {
            let offset = usize::try_from(action.0 - HORIZON).expect("horizon offsets fit in usize");
            self.scenario
                .actions
                .len()
                .checked_add(offset)
                .expect("finite horizon")
        }
    }

    fn inapplicable(&self) -> impl Iterator<Item = &'a ScheduledAction> + 'a {
        let rows = &self.trace.rows;
        self.scenario.actions.iter().filter(move |scheduled| {
            rows.iter().any(|row| {
                row.action == scheduled.id
                    && matches!(
                        row.observation,
                        Observation::Control(ControlRow::Inapplicable(_))
                    )
            })
        })
    }

    fn acting_boot(row: &TraceRow) -> Option<&Boot> {
        match &row.observation {
            Observation::Submission(sent) | Observation::Publication(sent) => Some(&sent.boot),
            Observation::Admission(admission) => Some(&admission.boot),
            Observation::Effect(effect) => Some(&effect.boot),
            Observation::Outcome(outcome) => Some(&outcome.boot),
            Observation::Readback(readback) => Some(&readback.boot),
            Observation::Packet(
                PacketRow {
                    event: PacketEvent::Delivered(boot),
                    ..
                }
                | PacketRow {
                    to: boot,
                    event: PacketEvent::Staged | PacketEvent::InboxFull,
                    ..
                },
            )
            | Observation::Control(
                ControlRow::Hosted { boot, .. }
                | ControlRow::Revoked(boot)
                | ControlRow::Rotated(boot)
                | ControlRow::Timer { boot, .. },
            ) => Some(boot),
            _ => None,
        }
    }

    fn ownership(&self, failures: &mut Vec<Failure>) {
        let mut running: BTreeMap<u32, Boot> = BTreeMap::new();
        let mut hosted: BTreeMap<Boot, u64> = BTreeMap::new();
        for (index, row) in self.rows() {
            let finding = |milestone| Finding {
                law: Law::HostOwnership,
                cut: Cut::Restart,
                subject: Subject::Host(row_host(row)),
                mismatch: Mismatch::Conflicting(milestone),
            };
            match &row.observation {
                Observation::Started(boot) => {
                    let fresh = self
                        .boots
                        .get(boot)
                        .is_some_and(|span| span.started == index);
                    if !fresh || running.contains_key(&boot.host) {
                        fail(failures, row.action, finding(Milestone::Boot));
                    }
                    running.insert(boot.host, boot.clone());
                }
                Observation::Crashed(boot) => {
                    if running.get(&boot.host) != Some(boot) {
                        fail(failures, row.action, finding(Milestone::Boot));
                    }
                    running.remove(&boot.host);
                }
                Observation::Control(ControlRow::Hosted {
                    boot, generation, ..
                }) => {
                    hosted.insert(boot.clone(), *generation);
                }
                Observation::Effect(EffectRow {
                    boot, generation, ..
                })
                | Observation::Readback(ReadbackRow {
                    boot, generation, ..
                }) if hosted.get(boot).is_some_and(|actual| actual != generation) => {
                    fail(failures, row.action, finding(Milestone::Effect));
                }
                _ => {}
            }
            if let Some(boot) = Self::acting_boot(row)
                && !self.live(boot, index)
            {
                fail(failures, row.action, finding(Milestone::Boot));
            }
        }
    }

    fn packets(&self, failures: &mut Vec<Failure>) {
        let ledger = PacketLedger::new(self, failures);
        ledger.authored(self, failures);
        ledger.unterminated(self, failures);
        self.claimed(failures);
    }

    fn claimed(&self, failures: &mut Vec<Failure>) {
        for row in &self.trace.rows {
            match &row.observation {
                Observation::Packet(PacketRow {
                    packet,
                    event: PacketEvent::Enqueued,
                    ..
                }) if !self.carried.contains_key(packet) => fail(
                    failures,
                    row.action,
                    Finding {
                        law: Law::PacketAccounting,
                        cut: Cut::ReceiptLoss,
                        subject: Subject::Packet(*packet),
                        mismatch: Mismatch::Missing(Milestone::Submission),
                    },
                ),
                Observation::Submission(sent) | Observation::Publication(sent) => {
                    self.custody(row.action, sent, failures);
                }
                _ => {}
            }
        }
    }

    fn custody(&self, action: ActionId, sent: &SubmissionRow, failures: &mut Vec<Failure>) {
        let taken = matches!(
            sent.disposition,
            Disposition::Enqueued | Disposition::Uncertain(_)
        );
        let enqueued = sent.packet.is_some_and(|packet| {
            self.trace.rows.iter().any(|row| {
                row.action == action
                    && matches!(&row.observation, Observation::Packet(PacketRow {
                        packet: actual, event: PacketEvent::Enqueued, ..
                    }) if *actual == packet)
            })
        });
        if taken != enqueued {
            fail(
                failures,
                action,
                Finding {
                    law: Law::PacketAccounting,
                    cut: Cut::ReceiptLoss,
                    subject: Subject::Attempt(sent.attempt),
                    mismatch: Mismatch::Conflicting(Milestone::Enqueue),
                },
            );
        }
    }

    fn effects(&self, failures: &mut Vec<Failure>) {
        let mut seen: BTreeMap<Boot, BTreeSet<Sequence>> = BTreeMap::new();
        let mut admitted: BTreeMap<Boot, BTreeMap<AttemptId, usize>> = BTreeMap::new();
        let mut observed: BTreeMap<Boot, Vec<&EffectRow>> = BTreeMap::new();
        for row in &self.trace.rows {
            match &row.observation {
                Observation::Admission(AdmissionRow {
                    attempt,
                    boot,
                    stage: Stage::Mailbox(Mailbox::Admitted),
                    ..
                }) => {
                    let count = admitted
                        .entry(boot.clone())
                        .or_default()
                        .entry(*attempt)
                        .or_default();
                    *count = count.checked_add(1).expect("finite admissions");
                }
                Observation::Effect(effect) => {
                    let finding = |mismatch| Finding {
                        law: Law::NoDoubleEffect,
                        cut: Cut::Duplicate,
                        subject: Subject::Attempt(effect.attempt),
                        mismatch,
                    };
                    let key = Sequence {
                        caller: effect.caller.clone(),
                        sequence: effect.sequence,
                    };
                    if !seen.entry(effect.boot.clone()).or_default().insert(key) {
                        fail(
                            failures,
                            row.action,
                            finding(Mismatch::Repeated(Milestone::Effect)),
                        );
                    }
                    let remaining = admitted
                        .get_mut(&effect.boot)
                        .and_then(|attempts| attempts.get_mut(&effect.attempt))
                        .and_then(|count| {
                            *count = count.checked_sub(1)?;
                            Some(())
                        });
                    if remaining.is_none() {
                        fail(
                            failures,
                            row.action,
                            finding(Mismatch::Missing(Milestone::Admission)),
                        );
                    }
                    observed
                        .entry(effect.boot.clone())
                        .or_default()
                        .push(effect);
                }
                Observation::Readback(readback) => {
                    let expected = observed.get(&readback.boot).map_or(&[][..], Vec::as_slice);
                    let matches = expected.len() == readback.ledger.len()
                        && expected
                            .iter()
                            .zip(&readback.ledger)
                            .all(|(effect, entry)| {
                                effect.attempt == entry.attempt
                                    && effect.caller == entry.caller
                                    && effect.sequence == entry.sequence
                            });
                    if !matches {
                        fail(
                            failures,
                            row.action,
                            Finding {
                                law: Law::NoDoubleEffect,
                                cut: Cut::Restart,
                                subject: Subject::Host(readback.boot.host),
                                mismatch: Mismatch::Conflicting(Milestone::Readback),
                            },
                        );
                    }
                }
                _ => {}
            }
        }
    }

    fn replay(&self, failures: &mut Vec<Failure>) {
        let mut reserved: BTreeMap<Boot, BTreeSet<Sequence>> = BTreeMap::new();
        let mut verified: BTreeMap<AttemptId, Sequence> = BTreeMap::new();
        let mut held: BTreeSet<AttemptId> = BTreeSet::new();
        let mut action = None;
        for row in &self.trace.rows {
            if action != Some(row.action) {
                verified.clear();
                held.clear();
                action = Some(row.action);
            }
            let Observation::Admission(admission) = &row.observation else {
                continue;
            };
            let finding = |cut, mismatch| Finding {
                law: Law::ReplayLifetime,
                cut,
                subject: Subject::Attempt(admission.attempt),
                mismatch,
            };
            let key = verified.get(&admission.attempt).cloned();
            match (&admission.stage, key) {
                (Stage::Verified(binding), _) => {
                    verified.insert(
                        admission.attempt,
                        Sequence {
                            caller: binding.caller.clone(),
                            sequence: binding.sequence,
                        },
                    );
                }
                (Stage::Reserved, Some(key)) => {
                    held.insert(admission.attempt);
                    if !reserved
                        .entry(admission.boot.clone())
                        .or_default()
                        .insert(key)
                    {
                        fail(
                            failures,
                            row.action,
                            finding(Cut::Duplicate, Mismatch::Repeated(Milestone::Reservation)),
                        );
                    }
                }
                (Stage::Refused(Refusal::Replayed), Some(key)) => {
                    if !reserved
                        .get(&admission.boot)
                        .is_some_and(|keys| keys.contains(&key))
                    {
                        fail(
                            failures,
                            row.action,
                            finding(Cut::Restart, Mismatch::Missing(Milestone::Reservation)),
                        );
                    }
                }
                (Stage::Reserved | Stage::Refused(Refusal::Replayed), None) => {
                    fail(
                        failures,
                        row.action,
                        finding(Cut::Restart, Mismatch::Missing(Milestone::Verification)),
                    );
                }
                (Stage::Mailbox(_), _) if !held.contains(&admission.attempt) => {
                    fail(
                        failures,
                        row.action,
                        finding(Cut::Restart, Mismatch::Missing(Milestone::Reservation)),
                    );
                }
                _ => {}
            }
        }
    }

    fn outcomes(&self, failures: &mut Vec<Failure>) {
        let mut settled: BTreeSet<AttemptId> = BTreeSet::new();
        for (index, row) in self.rows() {
            let Observation::Outcome(outcome) = &row.observation else {
                continue;
            };
            let Some(attempt) = self.attempts.get(&outcome.attempt) else {
                continue;
            };
            let finding = |cut, mismatch| Finding {
                law: Law::OutcomeEvidence,
                cut,
                subject: Subject::Attempt(outcome.attempt),
                mismatch,
            };
            if self.starts.get(&attempt.from.started_by) != Some(&outcome.boot) {
                fail(
                    failures,
                    row.action,
                    finding(Cut::Restart, Mismatch::Conflicting(Milestone::Outcome)),
                );
            }
            let terminal = !matches!(
                outcome.outcome,
                CallerOutcome::Verified { .. } | CallerOutcome::VerificationRefused(_)
            );
            if terminal && !settled.insert(outcome.attempt) {
                fail(
                    failures,
                    row.action,
                    finding(Cut::AfterReply, Mismatch::Repeated(Milestone::Outcome)),
                );
            }
            let missing = match &outcome.outcome {
                CallerOutcome::Completed => self.completion(attempt, &outcome.boot, index),
                CallerOutcome::Denied => (!self.verified(attempt, Role::Denial, index))
                    .then_some(Milestone::Verification),
                CallerOutcome::Refused(cause) => {
                    (!self.refused(attempt, *cause, index)).then_some(Milestone::Submission)
                }
                _ => None,
            };
            if let Some(milestone) = missing {
                fail(
                    failures,
                    row.action,
                    finding(Cut::AfterReply, Mismatch::Missing(milestone)),
                );
            }
        }
    }

    fn completion(&self, attempt: &Attempt, caller: &Boot, index: usize) -> Option<Milestone> {
        let before = || self.trace.rows.iter().take(index);
        let target = self.starts.get(&attempt.target.started_by)?;
        if !self.verified(attempt, Role::Reply, index) {
            return Some(Milestone::Verification);
        }
        let effect = before().any(|row| {
            matches!(&row.observation, Observation::Effect(effect)
                if effect.attempt == attempt.id && effect.boot == *target)
        });
        if !effect {
            return Some(Milestone::Effect);
        }
        let delivered = before().any(|row| match &row.observation {
            Observation::Packet(PacketRow {
                packet,
                event: PacketEvent::Delivered(boot),
                ..
            }) => {
                boot == caller
                    && self.carried.get(packet).is_some_and(|carried| {
                        carried.attempt == attempt.id && carried.role == Role::Reply
                    })
            }
            _ => false,
        });
        (!delivered).then_some(Milestone::Delivery)
    }

    fn verified(&self, attempt: &Attempt, role: Role, index: usize) -> bool {
        let caller = self.starts.get(&attempt.from.started_by);
        self.trace.rows.iter().take(index).any(|row| {
            matches!(&row.observation, Observation::Outcome(outcome)
                if outcome.attempt == attempt.id
                && matches!(&outcome.outcome, CallerOutcome::Verified { role: actual, binding }
                    if *actual == role
                    && binding.sequence == attempt.sequence
                    && caller.is_some_and(|boot| boot.session == binding.caller)))
        })
    }

    fn refused(&self, attempt: &Attempt, cause: LinkCause, index: usize) -> bool {
        self.trace.rows.iter().take(index).any(|row| {
            matches!(&row.observation, Observation::Submission(sent)
                if sent.attempt == attempt.id && sent.disposition == Disposition::Refused(cause))
        })
    }

    fn completeness(&self, failures: &mut Vec<Failure>) {
        for scheduled in &self.scenario.actions {
            if !self.trace.rows.iter().any(|row| row.action == scheduled.id) {
                fail(
                    failures,
                    scheduled.id,
                    Finding {
                        law: Law::HistoryCompleteness,
                        cut: cut_of(&scheduled.action),
                        subject: subject_of(&scheduled.action),
                        mismatch: Mismatch::Missing(Milestone::Row),
                    },
                );
            }
        }
        let end = self.trace.rows.len();
        for (boot, span) in &self.boots {
            let open = span.crashed.is_none();
            let read = self.trace.rows.iter().any(|row| {
                !row.action.authored()
                    && matches!(&row.observation, Observation::Readback(readback) if readback.boot == *boot)
            });
            if open && span.started < end && !read {
                fail(
                    failures,
                    span.started_by,
                    Finding {
                        law: Law::HistoryCompleteness,
                        cut: Cut::Restart,
                        subject: Subject::Host(boot.host),
                        mismatch: Mismatch::Missing(Milestone::Readback),
                    },
                );
            }
        }
        self.timers(failures);
    }

    fn timers(&self, failures: &mut Vec<Failure>) {
        let mut fired: BTreeSet<Boot> = BTreeSet::new();
        for (index, row) in self.rows() {
            match &row.observation {
                Observation::Control(ControlRow::Tick(now)) => {
                    for (boot, span) in &self.boots {
                        let due = span
                            .at
                            .checked_add(LEASE)
                            .is_some_and(|deadline| deadline <= *now);
                        let expired = self.trace.rows.iter().any(|other| {
                            other.action == row.action
                                && matches!(&other.observation, Observation::Control(ControlRow::Timer { boot: actual, .. }) if actual == boot)
                        });
                        if due && self.live(boot, index) && !fired.contains(boot) && !expired {
                            fail(
                                failures,
                                row.action,
                                Finding {
                                    law: Law::HistoryCompleteness,
                                    cut: Cut::Timer,
                                    subject: Subject::Host(boot.host),
                                    mismatch: Mismatch::Missing(Milestone::Timer),
                                },
                            );
                        }
                    }
                }
                Observation::Control(ControlRow::Timer { boot, at, .. }) => {
                    let deadline = self
                        .boots
                        .get(boot)
                        .and_then(|span| span.at.checked_add(LEASE));
                    if !fired.insert(boot.clone()) || deadline != Some(*at) {
                        fail(
                            failures,
                            row.action,
                            Finding {
                                law: Law::HistoryCompleteness,
                                cut: Cut::Timer,
                                subject: Subject::Host(boot.host),
                                mismatch: Mismatch::Conflicting(Milestone::Timer),
                            },
                        );
                    }
                }
                _ => {}
            }
        }
    }

    fn exercised(&self) -> BTreeSet<Cut> {
        let mut cuts: BTreeSet<Cut> = self.trace.rows.iter().filter_map(row_cut).collect();
        cuts.extend(self.reordered());
        cuts.extend(self.crash_cuts());
        cuts
    }

    fn reordered(&self) -> Option<Cut> {
        let mut enqueued: BTreeMap<PacketLabel, usize> = BTreeMap::new();
        let mut latest: BTreeMap<Direction, usize> = BTreeMap::new();
        for (index, row) in self.rows() {
            let Observation::Packet(packet) = &row.observation else {
                continue;
            };
            match packet.event {
                PacketEvent::Enqueued | PacketEvent::Copied { .. } => {
                    enqueued.insert(packet.packet, index);
                }
                PacketEvent::Delivered(_) => {
                    let link = Direction {
                        from: packet.from.host,
                        to: packet.to.host,
                    };
                    let Some(order) = enqueued.get(&packet.packet).copied() else {
                        continue;
                    };
                    if latest.get(&link).is_some_and(|last| order < *last) {
                        return Some(Cut::Reorder);
                    }
                    latest.insert(link, order);
                }
                _ => {}
            }
        }
        None
    }

    fn crash_cuts(&self) -> BTreeSet<Cut> {
        let mut cuts = BTreeSet::new();
        for (boot, span) in &self.boots {
            let Some(crashed) = span.crashed else {
                continue;
            };
            let window = &self.trace.rows[span.started..crashed];
            let admitted: BTreeSet<PacketLabel> = window
                .iter()
                .filter_map(|row| match &row.observation {
                    Observation::Admission(admission) if admission.boot == *boot => {
                        admission.packet
                    }
                    _ => None,
                })
                .collect();
            let published: BTreeSet<AttemptId> = window
                .iter()
                .filter_map(|row| match &row.observation {
                    Observation::Publication(sent)
                        if sent.boot == *boot && sent.disposition == Disposition::Enqueued =>
                    {
                        Some(sent.attempt)
                    }
                    _ => None,
                })
                .collect();
            for row in window {
                match &row.observation {
                    Observation::Packet(PacketRow {
                        packet,
                        to,
                        event: PacketEvent::Staged,
                        ..
                    }) if to == boot
                        && !admitted.contains(packet)
                        && self
                            .carried
                            .get(packet)
                            .is_some_and(|carried| carried.role == Role::Request) =>
                    {
                        cuts.insert(Cut::BeforeAdmission);
                    }
                    Observation::Effect(effect)
                        if effect.boot == *boot && !published.contains(&effect.attempt) =>
                    {
                        cuts.insert(Cut::EffectBeforeReply);
                    }
                    _ => {}
                }
            }
            if !published.is_empty() {
                cuts.insert(Cut::AfterReply);
            }
        }
        if self.restarted() {
            cuts.insert(Cut::Restart);
        }
        cuts
    }

    fn restarted(&self) -> bool {
        let mut earlier: BTreeMap<u32, BTreeMap<String, BTreeSet<Sequence>>> = BTreeMap::new();
        let mut verified: BTreeMap<AttemptId, Sequence> = BTreeMap::new();
        for row in &self.trace.rows {
            let Observation::Admission(admission) = &row.observation else {
                continue;
            };
            match &admission.stage {
                Stage::Verified(binding) => {
                    verified.insert(
                        admission.attempt,
                        Sequence {
                            caller: binding.caller.clone(),
                            sequence: binding.sequence,
                        },
                    );
                }
                Stage::Reserved => {
                    let Some(key) = verified.get(&admission.attempt) else {
                        continue;
                    };
                    let sessions = earlier.entry(admission.boot.host).or_default();
                    let repeated = sessions.iter().any(|(session, keys)| {
                        *session != admission.boot.session && keys.contains(key)
                    });
                    if repeated {
                        return true;
                    }
                    sessions
                        .entry(admission.boot.session.clone())
                        .or_default()
                        .insert(key.clone());
                }
                _ => {}
            }
        }
        false
    }
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Direction {
    from: u32,
    to: u32,
}

struct Life {
    enqueued: usize,
    to: Boot,
    terminal: Option<usize>,
}

struct PacketLedger {
    lives: BTreeMap<PacketLabel, Life>,
}

impl PacketLedger {
    fn new(history: &History<'_>, failures: &mut Vec<Failure>) -> Self {
        let mut lives: BTreeMap<PacketLabel, Life> = BTreeMap::new();
        for (index, row) in history.rows() {
            let Observation::Packet(packet) = &row.observation else {
                continue;
            };
            let finding = |cut, mismatch| Finding {
                law: Law::PacketAccounting,
                cut,
                subject: Subject::Packet(packet.packet),
                mismatch,
            };
            match &packet.event {
                PacketEvent::Enqueued | PacketEvent::Copied { .. } => {
                    let source = match packet.event {
                        PacketEvent::Copied { original } => lives.contains_key(&original),
                        _ => true,
                    };
                    if !source {
                        fail(
                            failures,
                            row.action,
                            finding(Cut::Duplicate, Mismatch::Missing(Milestone::Enqueue)),
                        );
                    }
                    if lives.contains_key(&packet.packet) {
                        fail(
                            failures,
                            row.action,
                            finding(Cut::Duplicate, Mismatch::Repeated(Milestone::Enqueue)),
                        );
                    }
                    lives.insert(
                        packet.packet,
                        Life {
                            enqueued: index,
                            to: packet.to.clone(),
                            terminal: None,
                        },
                    );
                }
                event => {
                    let cut = event_cut(event);
                    let Some(life) = lives.get_mut(&packet.packet) else {
                        fail(
                            failures,
                            row.action,
                            finding(cut, Mismatch::Missing(Milestone::Enqueue)),
                        );
                        continue;
                    };
                    if let PacketEvent::Delivered(boot) = event
                        && *boot != life.to
                    {
                        fail(
                            failures,
                            row.action,
                            finding(Cut::Route, Mismatch::Conflicting(Milestone::Delivery)),
                        );
                    }
                    if matches!(event, PacketEvent::Delivered(_) | PacketEvent::Dropped(_)) {
                        if life.terminal.is_some() {
                            fail(
                                failures,
                                row.action,
                                finding(cut, Mismatch::Repeated(Milestone::Terminal)),
                            );
                        }
                        life.terminal = Some(index);
                    }
                }
            }
        }
        for packet in &history.trace.pending {
            let terminated = lives.get(packet).map(|life| life.terminal.is_some());
            let mismatch = match terminated {
                None => Some(Mismatch::Missing(Milestone::Enqueue)),
                Some(true) => Some(Mismatch::Conflicting(Milestone::Terminal)),
                Some(false) => None,
            };
            if let Some(mismatch) = mismatch {
                let action = lives
                    .get(packet)
                    .map_or(packet.send, |life| history.trace.rows[life.enqueued].action);
                fail(
                    failures,
                    action,
                    Finding {
                        law: Law::PacketAccounting,
                        cut: Cut::Loss,
                        subject: Subject::Packet(*packet),
                        mismatch,
                    },
                );
            }
        }
        Self { lives }
    }

    fn authored(&self, history: &History<'_>, failures: &mut Vec<Failure>) {
        let mut links: BTreeMap<Direction, Link> = BTreeMap::new();
        for scheduled in &history.scenario.actions {
            let first = history
                .trace
                .rows
                .iter()
                .position(|row| row.action == scheduled.id)
                .unwrap_or(history.trace.rows.len());
            let explained = history.trace.rows.iter().any(|row| {
                row.action == scheduled.id
                    && matches!(
                        row.observation,
                        Observation::Control(ControlRow::Inapplicable(_))
                    )
            });
            let (label, expected) = match scheduled.action {
                Action::Link { from, to, state } => {
                    links.insert(Direction { from, to }, state);
                    continue;
                }
                Action::Network { packet, operation } => (packet, Expected::Network(operation)),
                Action::Copy {
                    original,
                    duplicate,
                } => (duplicate, Expected::Copy(original)),
                _ => continue,
            };
            let anchor = match expected {
                Expected::Copy(original) => original,
                Expected::Network(_) => label,
            };
            let Some(life) = self.lives.get(&anchor) else {
                continue;
            };
            let open = life.enqueued < first && life.terminal.is_none_or(|end| end >= first);
            if !open || explained {
                continue;
            }
            let rows: Vec<&PacketRow> = history
                .trace
                .rows
                .iter()
                .filter(|row| row.action == scheduled.id)
                .filter_map(|row| match &row.observation {
                    Observation::Packet(packet) if packet.packet == label => Some(packet),
                    _ => None,
                })
                .collect();
            if let Some(breach) = judge(&rows, expected, &links) {
                fail(
                    failures,
                    scheduled.id,
                    Finding {
                        law: Law::PacketAccounting,
                        cut: breach.cut,
                        subject: Subject::Packet(label),
                        mismatch: breach.mismatch,
                    },
                );
            }
        }
    }

    fn unterminated(&self, history: &History<'_>, failures: &mut Vec<Failure>) {
        for (label, life) in &self.lives {
            if life.terminal.is_some() || history.trace.pending.contains(label) {
                continue;
            }
            let anchor = history
                .scenario
                .actions
                .iter()
                .rev()
                .find(|scheduled| {
                    matches!(scheduled.action, Action::Network { packet, operation: NetworkAction::Drop | NetworkAction::Deliver } if packet == *label)
                })
                .map_or(history.trace.rows[life.enqueued].action, |scheduled| scheduled.id);
            fail(
                failures,
                anchor,
                Finding {
                    law: Law::PacketAccounting,
                    cut: Cut::Loss,
                    subject: Subject::Packet(*label),
                    mismatch: Mismatch::Missing(Milestone::Terminal),
                },
            );
        }
    }
}

struct Breach {
    cut: Cut,
    mismatch: Mismatch,
}

/// Compare the authored network control with the rows it produced for its packet.
fn judge(
    rows: &[&PacketRow],
    expected: Expected,
    links: &BTreeMap<Direction, Link>,
) -> Option<Breach> {
    let breach = |cut, mismatch| Some(Breach { cut, mismatch });
    let any = |event: &PacketEvent| rows.iter().any(|row| row.event == *event);
    match expected {
        Expected::Network(NetworkAction::Drop) => {
            (!any(&PacketEvent::Dropped(DropCause::Scheduled))).then_some(Breach {
                cut: Cut::Loss,
                mismatch: Mismatch::Missing(Milestone::Terminal),
            })
        }
        Expected::Network(NetworkAction::Delay { until }) => {
            (!any(&PacketEvent::Delayed { until })).then_some(Breach {
                cut: Cut::Delay,
                mismatch: Mismatch::Missing(Milestone::Delay),
            })
        }
        Expected::Copy(original) => (!any(&PacketEvent::Copied { original })).then_some(Breach {
            cut: Cut::Duplicate,
            mismatch: Mismatch::Missing(Milestone::Copy),
        }),
        Expected::Network(NetworkAction::Deliver) => {
            let terminal = rows.iter().find(|row| {
                matches!(
                    row.event,
                    PacketEvent::Delivered(_) | PacketEvent::Dropped(_)
                )
            });
            let Some(row) = terminal else {
                return breach(Cut::Route, Mismatch::Missing(Milestone::Terminal));
            };
            let direction = Direction {
                from: row.from.host,
                to: row.to.host,
            };
            let partitioned = links.get(&direction) == Some(&Link::Partitioned);
            if partitioned && row.event != PacketEvent::Dropped(DropCause::Partitioned) {
                return breach(Cut::Partition, Mismatch::Conflicting(Milestone::Delivery));
            }
            None
        }
    }
}

#[derive(Clone, Copy)]
enum Expected {
    Network(NetworkAction),
    Copy(PacketLabel),
}

fn row_host(row: &TraceRow) -> u32 {
    match &row.observation {
        Observation::Started(boot) | Observation::Crashed(boot) => boot.host,
        _ => History::acting_boot(row).map_or(0, |boot| boot.host),
    }
}

const fn event_cut(event: &PacketEvent) -> Cut {
    match event {
        PacketEvent::Delayed { .. } => Cut::Delay,
        PacketEvent::Dropped(DropCause::Scheduled) => Cut::Loss,
        PacketEvent::Dropped(DropCause::Partitioned) => Cut::Partition,
        PacketEvent::Copied { .. } => Cut::Duplicate,
        _ => Cut::Route,
    }
}

fn row_cut(row: &TraceRow) -> Option<Cut> {
    match &row.observation {
        Observation::Packet(packet) => match packet.event {
            PacketEvent::Dropped(DropCause::Scheduled) => Some(Cut::Loss),
            PacketEvent::Dropped(DropCause::Partitioned) => Some(Cut::Partition),
            PacketEvent::Dropped(DropCause::StaleDestination | DropCause::DestinationDown) => {
                Some(Cut::Route)
            }
            PacketEvent::Delayed { .. } => Some(Cut::Delay),
            PacketEvent::Copied { .. } => Some(Cut::Duplicate),
            _ => None,
        },
        Observation::Admission(admission) => match &admission.stage {
            Stage::Target => Some(Cut::Route),
            Stage::Refused(Refusal::GrantRevoked) => Some(Cut::Grant),
            Stage::Refused(Refusal::GrantExpired) => Some(Cut::AuthorityExpiry),
            Stage::VerificationRefused(Verification::KeyRevision) => Some(Cut::Key),
            _ => None,
        },
        Observation::Submission(sent) => (sent.disposition
            == Disposition::Uncertain(LinkCause::ReceiptLost))
        .then_some(Cut::ReceiptLoss),
        Observation::Control(ControlRow::Timer { .. }) => Some(Cut::Timer),
        _ => None,
    }
}

/// The cut an authored control can explain when it was inapplicable.
const fn intent(action: &Action) -> Option<Cut> {
    match action {
        Action::Network {
            operation: NetworkAction::Drop,
            ..
        } => Some(Cut::Loss),
        Action::Network {
            operation: NetworkAction::Delay { .. },
            ..
        } => Some(Cut::Delay),
        Action::Copy { .. } => Some(Cut::Duplicate),
        Action::Link {
            state: Link::Partitioned,
            ..
        } => Some(Cut::Partition),
        Action::ReceiptLoss { .. } => Some(Cut::ReceiptLoss),
        Action::Revoke(_) => Some(Cut::Grant),
        Action::Rotate(_) => Some(Cut::Key),
        _ => None,
    }
}

const fn cut_of(action: &Action) -> Cut {
    if let Some(cut) = intent(action) {
        return cut;
    }
    match action {
        Action::Time(_) => Cut::Timer,
        Action::Authority(_) => Cut::AuthorityExpiry,
        Action::Link { .. } => Cut::Partition,
        Action::Admit(_) | Action::Expire(_) => Cut::BeforeAdmission,
        Action::ObserveEffect(_) => Cut::EffectBeforeReply,
        Action::Publish(_) | Action::AcceptReply(_) => Cut::AfterReply,
        Action::Network { .. } | Action::Submit(_) => Cut::Route,
        _ => Cut::Restart,
    }
}

const fn subject_of(action: &Action) -> Subject {
    match action {
        Action::Start(host)
        | Action::Crash(host)
        | Action::Rehost(host)
        | Action::Read(host)
        | Action::Revoke(host)
        | Action::Rotate(host)
        | Action::Link { from: host, .. }
        | Action::ReceiptLoss { from: host, .. } => Subject::Host(*host),
        Action::Network { packet, .. }
        | Action::Copy {
            duplicate: packet, ..
        } => Subject::Packet(*packet),
        Action::Submit(attempt) => Subject::Attempt(attempt.id),
        Action::Admit(attempt)
        | Action::ObserveEffect(attempt)
        | Action::Publish(attempt)
        | Action::AcceptReply(attempt)
        | Action::Expire(attempt) => Subject::Attempt(*attempt),
        Action::Time(_) | Action::Authority(_) => Subject::Host(0),
    }
}
