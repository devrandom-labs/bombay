//! One forward walk of the externally visible caller/receiver contract.
//!
//! The walk keeps only what the rows establish: deliveries awaiting staging,
//! staged copies per boot, admitted bindings awaiting an actor effect,
//! publications the receiver owes, and requests outstanding at their caller
//! boot. Each definitive outcome and each typed precondition is checked
//! against that state.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use super::super::actor::AttemptId;
use super::super::host::INBOX_CAPACITY;
use super::super::script::{Action, ActionId, BootRef, PacketLabel};
use super::super::trace::{
    AdmissionRow, BindingRow, Boot, CallerOutcome, ControlRow, Disposition, EffectRow,
    Inapplicable, Mailbox, Observation, OutcomeRow, PacketEvent, PacketRow, Refusal, Role, Stage,
    SubmissionRow, TraceRow,
};
use super::{
    Cut, Failure, Finding, History, Law, Milestone, Mismatch, Sequence, Subject, cut_of, fail,
    subject_of,
};

struct Staged {
    attempt: AttemptId,
    packet: PacketLabel,
}

#[derive(Default)]
struct Receiving {
    requests: VecDeque<Staged>,
    responses: VecDeque<PacketLabel>,
    admitted: BTreeMap<AttemptId, VecDeque<Sequence>>,
    owed: BTreeMap<AttemptId, Role>,
}

/// Whether this action has already taken its staged copy, and which one.
#[derive(Clone, Copy, Default)]
enum Taken {
    #[default]
    Pending,
    Copy(Option<PacketLabel>),
}

/// Whether the verified request names the actor running at the receiving boot.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Addressed {
    Here,
    Elsewhere,
}

/// The response a caller verified on this turn.
#[derive(Clone)]
struct Verified {
    attempt: AttemptId,
    role: Role,
    boot: Boot,
}

/// The receiving boot and attempt every admission stage of one turn must name.
#[derive(Clone, Eq, PartialEq)]
struct Admitting {
    boot: Boot,
    attempt: AttemptId,
}

/// One admission turn follows the receiver's stages in order for one copy:
/// absent; or verified, then refused, retargeted or reserved, then mailboxed.
#[derive(Clone, Default)]
enum AdmissionTurn {
    #[default]
    Open,
    Absent,
    Verified(Admitting, Addressed),
    Reserved(Admitting),
    Done,
}

/// One acceptance turn verifies at most one consumed response.
#[derive(Clone, Default)]
enum ResponseTurn {
    #[default]
    Open,
    Refused,
    Verified(Verified),
}

/// What one action's rows have established so far.
#[derive(Default)]
struct Turn {
    action: Option<ActionId>,
    admission: AdmissionTurn,
    finals: usize,
    delivered: Option<PacketLabel>,
    paired: Taken,
    binding: Option<Sequence>,
    response: Taken,
    reply: ResponseTurn,
    refused: Option<Disposition>,
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct Effected {
    boot: Boot,
    attempt: AttemptId,
}

struct Contract<'h, 'a> {
    history: &'h History<'a>,
    effected: BTreeSet<Effected>,
    boots: BTreeMap<Boot, Receiving>,
    live: BTreeMap<u32, Boot>,
    hosted: BTreeMap<Boot, u64>,
    outstanding: BTreeMap<AttemptId, Boot>,
    submitted: BTreeSet<AttemptId>,
    now: Duration,
    authority: u64,
    turn: Turn,
    failures: &'h mut Vec<Failure>,
}

pub(super) fn walk(history: &History<'_>, failures: &mut Vec<Failure>) {
    let mut contract = Contract {
        history,
        effected: BTreeSet::new(),
        boots: BTreeMap::new(),
        live: BTreeMap::new(),
        hosted: BTreeMap::new(),
        outstanding: BTreeMap::new(),
        submitted: BTreeSet::new(),
        now: Duration::ZERO,
        authority: 0,
        turn: Turn::default(),
        failures,
    };
    for row in &history.trace.rows {
        if contract.turn.action != Some(row.action) {
            contract.end_turn();
            contract.turn = Turn {
                action: Some(row.action),
                ..Turn::default()
            };
        }
        contract.row(row);
    }
    contract.end_turn();
}

impl Contract<'_, '_> {
    fn fail(&mut self, action: ActionId, finding: Finding) {
        fail(self.failures, action, finding);
    }

    /// Each delivery is staged on its own turn, and each verified response
    /// produces exactly one final caller outcome on that turn.
    fn end_turn(&mut self) {
        let Some(action) = self.turn.action else {
            return;
        };
        if let Some(packet) = self.turn.delivered.take() {
            self.fail(
                action,
                delivery(packet, Mismatch::Missing(Milestone::Delivery)),
            );
        }
        if let AdmissionTurn::Verified(admitting, _) | AdmissionTurn::Reserved(admitting) =
            &self.turn.admission
        {
            let finding = Finding {
                law: Law::HostOwnership,
                cut: Cut::BeforeAdmission,
                subject: Subject::Attempt(admitting.attempt),
                mismatch: Mismatch::Missing(Milestone::Admission),
            };
            self.fail(action, finding);
        }
        if let ResponseTurn::Verified(verified) = &self.turn.reply
            && self.turn.finals != 1
        {
            let mismatch = if self.turn.finals == 0 {
                Mismatch::Missing(Milestone::Outcome)
            } else {
                Mismatch::Repeated(Milestone::Outcome)
            };
            let finding = Finding {
                law: Law::OutcomeEvidence,
                cut: Cut::AfterReply,
                subject: Subject::Attempt(verified.attempt),
                mismatch,
            };
            self.fail(action, finding);
        }
    }

    fn row(&mut self, row: &TraceRow) {
        match &row.observation {
            Observation::Started(boot) => {
                self.boots.insert(boot.clone(), Receiving::default());
                self.live.insert(boot.host, boot.clone());
            }
            Observation::Crashed(boot) => {
                self.boots.remove(boot);
                self.live.remove(&boot.host);
                self.outstanding.retain(|_, caller| caller != boot);
            }
            Observation::Control(ControlRow::Hosted {
                boot, generation, ..
            }) => {
                self.hosted.insert(boot.clone(), *generation);
            }
            Observation::Control(ControlRow::Tick(now)) => self.now = *now,
            Observation::Control(ControlRow::Authority(now)) => self.authority = *now,
            Observation::Control(ControlRow::Inapplicable(cause)) => {
                self.precondition(row.action, cause);
            }
            Observation::Packet(packet) => self.packet(row.action, packet),
            Observation::Submission(sent) => self.submitted(sent),
            Observation::Publication(sent) => self.published(row.action, sent),
            Observation::Admission(admission) => self.admission(row.action, admission),
            Observation::Effect(effect) => self.effect(row.action, effect),
            Observation::Outcome(outcome) => self.outcome(row.action, outcome),
            _ => {}
        }
    }

    fn packet(&mut self, action: ActionId, packet: &PacketRow) {
        match &packet.event {
            PacketEvent::Delivered(_) => self.turn.delivered = Some(packet.packet),
            PacketEvent::Staged { from } | PacketEvent::InboxFull { from } => {
                if self.turn.delivered.take() != Some(packet.packet) {
                    self.fail(
                        action,
                        delivery(packet.packet, Mismatch::Missing(Milestone::Delivery)),
                    );
                    return;
                }
                let held = self.boots.get(&packet.to).map_or(0, |receiving| {
                    receiving.requests.len() + receiving.responses.len()
                });
                let full = held >= INBOX_CAPACITY;
                if *from != packet.from
                    || full != matches!(packet.event, PacketEvent::InboxFull { .. })
                {
                    self.fail(
                        action,
                        delivery(packet.packet, Mismatch::Conflicting(Milestone::Delivery)),
                    );
                }
                if matches!(packet.event, PacketEvent::Staged { .. }) {
                    self.stage(packet);
                }
            }
            _ => {}
        }
    }

    fn stage(&mut self, packet: &PacketRow) {
        let Some(carried) = self.history.carried.get(&packet.packet).copied() else {
            return;
        };
        let Some(receiving) = self.boots.get_mut(&packet.to) else {
            return;
        };
        match carried.role {
            Role::Request => receiving.requests.push_back(Staged {
                attempt: carried.attempt,
                packet: packet.packet,
            }),
            Role::Reply | Role::Denial => receiving.responses.push_back(packet.packet),
        }
    }

    fn submitted(&mut self, sent: &SubmissionRow) {
        self.submitted.insert(sent.attempt);
        match &sent.disposition {
            Disposition::Enqueued | Disposition::Uncertain(_) => {
                self.outstanding.insert(sent.attempt, sent.boot.clone());
            }
            refused @ Disposition::Refused(_) => self.turn.refused = Some(refused.clone()),
            Disposition::Unprotected(_) | Disposition::Withheld(_) => {}
        }
    }

    /// Every publication attempt discharges the exact publication the receiver owes.
    fn published(&mut self, action: ActionId, sent: &SubmissionRow) {
        let owed = self
            .boots
            .get_mut(&sent.boot)
            .and_then(|receiving| receiving.owed.remove(&sent.attempt));
        if owed != Some(sent.role) {
            let finding = Finding {
                law: Law::OutcomeEvidence,
                cut: Cut::AfterReply,
                subject: Subject::Attempt(sent.attempt),
                mismatch: Mismatch::Missing(Milestone::Publication),
            };
            self.fail(action, finding);
        }
    }

    /// An admission row answers the authored `Admit` at the live boot of its route.
    fn selects(&self, action: ActionId, admitting: &Admitting) -> bool {
        let scripted = matches!(
            self.history.scripted.get(&action),
            Some(Action::Admit(attempt)) if *attempt == admitting.attempt
        );
        let receiver = self
            .history
            .attempts
            .get(&admitting.attempt)
            .and_then(|authored| self.live.get(&authored.route.host));
        scripted && receiver == Some(&admitting.boot)
    }

    fn admission(&mut self, action: ActionId, admission: &AdmissionRow) {
        let finding = |cut, mismatch| Finding {
            law: Law::HostOwnership,
            cut,
            subject: Subject::Attempt(admission.attempt),
            mismatch,
        };
        let admitting = Admitting {
            boot: admission.boot.clone(),
            attempt: admission.attempt,
        };
        let next = if self.selects(action, &admitting) {
            self.next_admission(admission, admitting)
        } else {
            None
        };
        let Some(next) = next else {
            self.fail(
                action,
                finding(
                    Cut::BeforeAdmission,
                    Mismatch::Conflicting(Milestone::Admission),
                ),
            );
            return;
        };
        self.turn.admission = next;
        let Some(receiving) = self.boots.get_mut(&admission.boot) else {
            return;
        };
        let staged = receiving
            .requests
            .iter()
            .position(|staged| staged.attempt == admission.attempt);
        if admission.stage == Stage::NotStaged {
            if staged.is_some() || admission.packet.is_some() {
                self.fail(
                    action,
                    finding(
                        Cut::BeforeAdmission,
                        Mismatch::Conflicting(Milestone::Delivery),
                    ),
                );
            }
            return;
        }
        let paired = match self.turn.paired {
            Taken::Copy(paired) => paired,
            Taken::Pending => {
                let oldest = staged
                    .and_then(|index| receiving.requests.remove(index))
                    .map(|staged| staged.packet);
                self.turn.paired = Taken::Copy(oldest);
                if oldest.is_none() {
                    self.fail(
                        action,
                        finding(Cut::BeforeAdmission, Mismatch::Missing(Milestone::Delivery)),
                    );
                }
                oldest
            }
        };
        if paired.is_some() && admission.packet != paired {
            self.fail(
                action,
                finding(
                    Cut::BeforeAdmission,
                    Mismatch::Conflicting(Milestone::Delivery),
                ),
            );
        }
        self.stage_admission(action, admission);
    }

    /// The next admission state, or `None` when this stage cannot follow the last.
    fn next_admission(
        &self,
        admission: &AdmissionRow,
        admitting: Admitting,
    ) -> Option<AdmissionTurn> {
        let same = |first: &Admitting| *first == admitting;
        match (&self.turn.admission, &admission.stage) {
            (AdmissionTurn::Open, Stage::NotStaged) => Some(AdmissionTurn::Absent),
            (AdmissionTurn::Open, Stage::VerificationRefused(_)) => Some(AdmissionTurn::Done),
            (AdmissionTurn::Open, Stage::Verified(binding)) => {
                let here = binding.target == admission.boot.session
                    && self.hosted.get(&admission.boot) == Some(&binding.generation);
                let addressed = if here {
                    Addressed::Here
                } else {
                    Addressed::Elsewhere
                };
                Some(AdmissionTurn::Verified(admitting, addressed))
            }
            (AdmissionTurn::Verified(first, Addressed::Elsewhere), Stage::Target)
            | (AdmissionTurn::Verified(first, Addressed::Here), Stage::Refused(_))
            | (AdmissionTurn::Reserved(first), Stage::Mailbox(_))
                if same(first) =>
            {
                Some(AdmissionTurn::Done)
            }
            (AdmissionTurn::Verified(first, Addressed::Here), Stage::Reserved) if same(first) => {
                Some(AdmissionTurn::Reserved(admitting))
            }
            _ => None,
        }
    }

    fn stage_admission(&mut self, action: ActionId, admission: &AdmissionRow) {
        match &admission.stage {
            Stage::Verified(binding) => {
                if !self.expected(admission.attempt, binding) {
                    let finding = Finding {
                        law: Law::HostOwnership,
                        cut: Cut::Route,
                        subject: Subject::Attempt(admission.attempt),
                        mismatch: Mismatch::Conflicting(Milestone::Verification),
                    };
                    self.fail(action, finding);
                }
                self.turn.binding = Some(Sequence {
                    caller: binding.caller.clone(),
                    sequence: binding.sequence,
                });
            }
            Stage::Mailbox(Mailbox::Admitted) => {
                if let Some(binding) = self.turn.binding.clone()
                    && let Some(receiving) = self.boots.get_mut(&admission.boot)
                {
                    receiving
                        .admitted
                        .entry(admission.attempt)
                        .or_default()
                        .push_back(binding);
                }
            }
            Stage::Refused(Refusal::Replayed | Refusal::Replay(_)) => {}
            Stage::Refused(_) => {
                // The conformance fixture owes a denial publication after an authority refusal.
                if cfg!(feature = "conformance")
                    && let Some(receiving) = self.boots.get_mut(&admission.boot)
                {
                    receiving.owed.insert(admission.attempt, Role::Denial);
                }
            }
            _ => {}
        }
    }

    fn effect(&mut self, action: ActionId, effect: &EffectRow) {
        let admitted = self
            .boots
            .get_mut(&effect.boot)
            .and_then(|receiving| receiving.admitted.get_mut(&effect.attempt))
            .and_then(VecDeque::pop_front);
        let finding = |mismatch| Finding {
            law: Law::NoDoubleEffect,
            cut: Cut::Duplicate,
            subject: Subject::Attempt(effect.attempt),
            mismatch,
        };
        match admitted {
            None => self.fail(action, finding(Mismatch::Missing(Milestone::Admission))),
            Some(binding)
                if binding.caller != effect.caller || binding.sequence != effect.sequence =>
            {
                self.fail(action, finding(Mismatch::Conflicting(Milestone::Effect)));
            }
            Some(_) => {
                self.effected.insert(Effected {
                    boot: effect.boot.clone(),
                    attempt: effect.attempt,
                });
                if let Some(receiving) = self.boots.get_mut(&effect.boot) {
                    receiving.owed.insert(effect.attempt, Role::Reply);
                }
            }
        }
    }

    fn outcome(&mut self, action: ActionId, outcome: &OutcomeRow) {
        let finding = |cut, mismatch| Finding {
            law: Law::OutcomeEvidence,
            cut,
            subject: Subject::Attempt(outcome.attempt),
            mismatch,
        };
        match &outcome.outcome {
            CallerOutcome::Verified { role, binding } => {
                self.verified(action, outcome, *role, binding);
            }
            CallerOutcome::VerificationRefused(_) => {
                if self.accepting(action, outcome) && self.consume(&outcome.boot).is_none() {
                    self.fail(
                        action,
                        finding(Cut::AfterReply, Mismatch::Missing(Milestone::Delivery)),
                    );
                }
            }
            CallerOutcome::Completed
            | CallerOutcome::Denied
            | CallerOutcome::Authorization(_)
            | CallerOutcome::Payload => self.settle(action, outcome),
            CallerOutcome::Uncertain => {
                let expired = matches!(
                    self.history.scripted.get(&action),
                    Some(Action::Expire(attempt)) if *attempt == outcome.attempt
                );
                if expired {
                    self.close(action, outcome);
                } else {
                    self.fail(
                        action,
                        finding(
                            Cut::BeforeAdmission,
                            Mismatch::Conflicting(Milestone::Outcome),
                        ),
                    );
                }
            }
            CallerOutcome::Refused(cause) => {
                if self.turn.refused != Some(Disposition::Refused(*cause)) {
                    self.fail(
                        action,
                        finding(Cut::ReceiptLoss, Mismatch::Missing(Milestone::Submission)),
                    );
                }
            }
        }
    }

    /// A final outcome follows the response verified on this turn, for the attempt
    /// the authored acceptance selected. A completion needs that attempt's own reply
    /// marker; a denial carries no marker, so the verified binding correlates it.
    fn settle(&mut self, action: ActionId, outcome: &OutcomeRow) {
        let finding = |cut, mismatch| Finding {
            law: Law::OutcomeEvidence,
            cut,
            subject: Subject::Attempt(outcome.attempt),
            mismatch,
        };
        self.turn.finals = self.turn.finals.checked_add(1).expect("finite outcomes");
        let selected = match self.history.scripted.get(&action) {
            Some(Action::AcceptReply(attempt)) => *attempt == outcome.attempt,
            _ => false,
        };
        if !selected {
            self.fail(
                action,
                finding(Cut::AfterReply, Mismatch::Conflicting(Milestone::Outcome)),
            );
            return;
        }
        let verified = match &self.turn.reply {
            ResponseTurn::Verified(verified) if verified.boot == outcome.boot => {
                Some(verified.clone())
            }
            _ => None,
        };
        let Some(verified) = verified else {
            self.fail(
                action,
                finding(Cut::AfterReply, Mismatch::Missing(Milestone::Verification)),
            );
            return;
        };
        let own = verified.attempt == outcome.attempt;
        let compatible = match outcome.outcome {
            CallerOutcome::Completed => verified.role == Role::Reply && own,
            CallerOutcome::Denied => verified.role == Role::Denial,
            CallerOutcome::Payload => verified.role == Role::Reply && !own,
            // Authority is checked only after the payload matched its role.
            CallerOutcome::Authorization(_) => verified.role == Role::Denial || own,
            _ => true,
        };
        if !compatible {
            self.fail(
                action,
                finding(Cut::AfterReply, Mismatch::Conflicting(Milestone::Outcome)),
            );
            return;
        }
        if outcome.outcome == CallerOutcome::Completed && !self.effected(outcome.attempt) {
            self.fail(
                action,
                finding(Cut::EffectBeforeReply, Mismatch::Missing(Milestone::Effect)),
            );
        }
        if matches!(
            outcome.outcome,
            CallerOutcome::Completed | CallerOutcome::Denied
        ) {
            self.close(action, outcome);
        }
    }

    /// A verified response must be the one consumed on this turn, and must name
    /// the caller's original binding, including the authored target boot.
    fn verified(
        &mut self,
        action: ActionId,
        outcome: &OutcomeRow,
        role: Role,
        binding: &BindingRow,
    ) {
        let finding = |cut, mismatch| Finding {
            law: Law::OutcomeEvidence,
            cut,
            subject: Subject::Attempt(outcome.attempt),
            mismatch,
        };
        if !self.accepting(action, outcome) {
            return;
        }
        let carried = self
            .consume(&outcome.boot)
            .and_then(|packet| self.history.carried.get(&packet).copied());
        let Some(carried) = carried else {
            self.fail(
                action,
                finding(Cut::AfterReply, Mismatch::Missing(Milestone::Delivery)),
            );
            return;
        };
        if carried.role != role {
            self.fail(
                action,
                finding(Cut::AfterReply, Mismatch::Conflicting(Milestone::Delivery)),
            );
            return;
        }
        if !self.expected(outcome.attempt, binding) || !self.expected(carried.attempt, binding) {
            self.fail(
                action,
                finding(Cut::Restart, Mismatch::Conflicting(Milestone::Verification)),
            );
            return;
        }
        self.turn.reply = ResponseTurn::Verified(Verified {
            attempt: carried.attempt,
            role,
            boot: outcome.boot.clone(),
        });
    }

    /// One verification result per acceptance, for the selected attempt while it
    /// is still outstanding at this caller boot.
    fn accepting(&mut self, action: ActionId, outcome: &OutcomeRow) -> bool {
        let selected = matches!(
            self.history.scripted.get(&action),
            Some(Action::AcceptReply(attempt)) if *attempt == outcome.attempt
        );
        let open = matches!(self.turn.reply, ResponseTurn::Open);
        let outstanding = self.outstanding.get(&outcome.attempt) == Some(&outcome.boot);
        self.turn.reply = ResponseTurn::Refused;
        if selected && open && outstanding {
            return true;
        }
        let finding = Finding {
            law: Law::OutcomeEvidence,
            cut: Cut::AfterReply,
            subject: Subject::Attempt(outcome.attempt),
            mismatch: Mismatch::Conflicting(Milestone::Verification),
        };
        self.fail(action, finding);
        false
    }

    /// A completed reply needs an actor effect in the authored target boot.
    fn effected(&self, attempt: AttemptId) -> bool {
        self.history
            .attempts
            .get(&attempt)
            .and_then(|authored| self.history.starts.get(&authored.target.started_by))
            .is_some_and(|boot| {
                self.effected.contains(&Effected {
                    boot: boot.clone(),
                    attempt,
                })
            })
    }

    fn consume(&mut self, caller: &Boot) -> Option<PacketLabel> {
        if let Taken::Copy(response) = self.turn.response {
            return response;
        }
        let response = self
            .boots
            .get_mut(caller)
            .and_then(|receiving| receiving.responses.pop_front());
        self.turn.response = Taken::Copy(response);
        response
    }

    fn close(&mut self, action: ActionId, outcome: &OutcomeRow) {
        if self.outstanding.get(&outcome.attempt) == Some(&outcome.boot) {
            self.outstanding.remove(&outcome.attempt);
            return;
        }
        self.fail(
            action,
            Finding {
                law: Law::OutcomeEvidence,
                cut: Cut::AfterReply,
                subject: Subject::Attempt(outcome.attempt),
                mismatch: Mismatch::Conflicting(Milestone::Outcome),
            },
        );
    }

    /// The verified binding must be the original authored request, including its target boot.
    fn expected(&self, attempt: AttemptId, binding: &BindingRow) -> bool {
        let Some(authored) = self.history.attempts.get(&attempt) else {
            return false;
        };
        let caller = self.history.starts.get(&authored.from.started_by);
        let target = self.history.starts.get(&authored.target.started_by);
        caller.is_some_and(|boot| boot.session == binding.caller)
            && target.is_some_and(|boot| {
                boot.session == binding.target && self.hosted.get(boot) == Some(&binding.generation)
            })
            && authored.sequence == binding.sequence
    }

    fn boot_of(&self, boot: BootRef) -> Option<&Boot> {
        self.history.starts.get(&boot.started_by)
    }

    /// A typed precondition or simulator refusal is valid only when earlier rows agree.
    fn precondition(&mut self, action: ActionId, cause: &Inapplicable) {
        let Some(scripted) = self.history.scripted.get(&action).copied() else {
            return;
        };
        if !self.excused(&scripted, cause) {
            self.fail(
                action,
                Finding {
                    law: Law::HistoryCompleteness,
                    cut: cut_of(&scripted),
                    subject: subject_of(&scripted),
                    mismatch: Mismatch::Conflicting(Milestone::Row),
                },
            );
        }
    }

    fn excused(&self, scripted: &Action, cause: &Inapplicable) -> bool {
        let authored = attempt_of(scripted).and_then(|attempt| self.history.attempts.get(&attempt));
        let caller = authored.and_then(|authored| self.live.get(&authored.from.host));
        let receiver = authored
            .and_then(|authored| self.live.get(&authored.route.host))
            .and_then(|boot| self.boots.get(boot));
        match cause {
            Inapplicable::NotOutstanding(attempt) => {
                caller.is_none_or(|boot| self.outstanding.get(attempt) != Some(boot))
            }
            Inapplicable::NoReply(_) => caller
                .and_then(|boot| self.boots.get(boot))
                .is_none_or(|receiving| receiving.responses.is_empty()),
            Inapplicable::NoPublication(attempt) => {
                receiver.is_none_or(|receiving| !receiving.owed.contains_key(attempt))
            }
            Inapplicable::NoEffect => {
                receiver.is_none_or(|receiving| receiving.admitted.values().all(VecDeque::is_empty))
            }
            // Only an admitted effect can still be pending at the selected boot.
            Inapplicable::EffectPending => match scripted {
                Action::Read(host) => self
                    .live
                    .get(host)
                    .and_then(|boot| self.boots.get(boot))
                    .is_some_and(|receiving| {
                        receiving.admitted.values().any(|queue| !queue.is_empty())
                    }),
                _ => false,
            },
            Inapplicable::UnknownCopy(packet) => !self.history.enqueued(*packet),
            Inapplicable::UnknownAttempt(attempt) => !self.submitted.contains(attempt),
            Inapplicable::UnknownBoot(boot) => self.boot_of(*boot).is_none(),
            Inapplicable::NotHosted(boot) => self
                .boot_of(*boot)
                .is_none_or(|boot| !self.hosted.contains_key(boot)),
            Inapplicable::StaleCaller(boot) => self.boot_of(*boot) != self.live.get(&boot.host),
            Inapplicable::Rejected(_) => self.rejected(scripted),
        }
    }

    /// The simulator refuses a controller action only for a state the rows show.
    fn rejected(&self, scripted: &Action) -> bool {
        let down = |host: &u32| !self.live.contains_key(host);
        match scripted {
            Action::Start(host) => !down(host),
            Action::Crash(host)
            | Action::Rehost(host)
            | Action::Read(host)
            | Action::Revoke(host)
            | Action::Rotate(host) => down(host),
            Action::Time(now) => *now < self.now,
            Action::Authority(now) => *now < self.authority,
            Action::Link { .. } | Action::ReceiptLoss { .. } => false,
            Action::Network { .. } | Action::Copy { .. } => true,
            Action::Submit(attempt) => down(&attempt.from.host),
            Action::Admit(attempt) | Action::ObserveEffect(attempt) | Action::Publish(attempt) => {
                self.history
                    .attempts
                    .get(attempt)
                    .is_some_and(|authored| down(&authored.route.host))
            }
            Action::AcceptReply(attempt) | Action::Expire(attempt) => self
                .history
                .attempts
                .get(attempt)
                .is_some_and(|authored| down(&authored.from.host)),
        }
    }
}

const fn attempt_of(action: &Action) -> Option<AttemptId> {
    match action {
        Action::Admit(attempt)
        | Action::ObserveEffect(attempt)
        | Action::Publish(attempt)
        | Action::AcceptReply(attempt)
        | Action::Expire(attempt) => Some(*attempt),
        Action::Submit(attempt) => Some(attempt.id),
        _ => None,
    }
}

const fn delivery(packet: PacketLabel, mismatch: Mismatch) -> Finding {
    Finding {
        law: Law::PacketAccounting,
        cut: Cut::Route,
        subject: Subject::Packet(packet),
        mismatch,
    }
}
