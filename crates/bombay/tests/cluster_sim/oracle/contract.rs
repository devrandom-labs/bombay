//! One forward walk of the externally visible caller/receiver contract.
//!
//! The walk keeps only what the rows establish: staged copies per boot, admitted
//! bindings awaiting an actor effect, effects awaiting publication, and requests
//! outstanding at their caller boot. Each definitive outcome and each typed
//! precondition is checked against that state.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use super::super::actor::AttemptId;
use super::super::script::{Action, ActionId, PacketLabel};
use super::super::trace::{
    AdmissionRow, BindingRow, Boot, CallerOutcome, ControlRow, Disposition, EffectRow,
    Inapplicable, Mailbox, Observation, OutcomeRow, PacketEvent, PacketRow, Role, Stage,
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
    unpublished: BTreeSet<AttemptId>,
}

/// Whether this action has already taken its staged copy, and which one.
#[derive(Clone, Copy, Default)]
enum Taken {
    #[default]
    Pending,
    Copy(Option<PacketLabel>),
}

/// What one action's rows have established so far.
#[derive(Default)]
struct Turn {
    action: Option<ActionId>,
    paired: Taken,
    binding: Option<Sequence>,
    response: Taken,
    verified: Option<Role>,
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
        turn: Turn::default(),
        failures,
    };
    for row in &history.trace.rows {
        if contract.turn.action != Some(row.action) {
            contract.turn = Turn {
                action: Some(row.action),
                ..Turn::default()
            };
        }
        contract.row(row);
    }
}

impl Contract<'_, '_> {
    fn fail(&mut self, action: ActionId, finding: Finding) {
        fail(self.failures, action, finding);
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
            Observation::Control(ControlRow::Inapplicable(cause)) => {
                self.precondition(row.action, cause);
            }
            Observation::Packet(packet) => self.packet(row.action, packet),
            Observation::Submission(sent) => self.submitted(sent),
            Observation::Publication(sent) => {
                let taken = matches!(
                    sent.disposition,
                    Disposition::Enqueued | Disposition::Uncertain(_)
                );
                if taken && let Some(receiving) = self.boots.get_mut(&sent.boot) {
                    receiving.unpublished.remove(&sent.attempt);
                }
            }
            Observation::Admission(admission) => self.admission(row.action, admission),
            Observation::Effect(effect) => self.effect(row.action, effect),
            Observation::Outcome(outcome) => self.outcome(row.action, outcome),
            _ => {}
        }
    }

    fn packet(&mut self, action: ActionId, packet: &PacketRow) {
        let PacketEvent::Staged { from } = &packet.event else {
            return;
        };
        if *from != packet.from {
            self.fail(
                action,
                delivery(packet.packet, Mismatch::Conflicting(Milestone::Delivery)),
            );
        }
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
        match &sent.disposition {
            Disposition::Enqueued | Disposition::Uncertain(_) => {
                self.outstanding.insert(sent.attempt, sent.boot.clone());
            }
            refused @ Disposition::Refused(_) => self.turn.refused = Some(refused.clone()),
            Disposition::Unprotected(_) | Disposition::Withheld(_) => {}
        }
    }

    fn admission(&mut self, action: ActionId, admission: &AdmissionRow) {
        let Some(receiving) = self.boots.get_mut(&admission.boot) else {
            return;
        };
        let staged = receiving
            .requests
            .iter()
            .position(|staged| staged.attempt == admission.attempt);
        let finding = |mismatch| Finding {
            law: Law::HostOwnership,
            cut: Cut::BeforeAdmission,
            subject: Subject::Attempt(admission.attempt),
            mismatch,
        };
        if admission.stage == Stage::NotStaged {
            if staged.is_some() {
                self.fail(action, finding(Mismatch::Conflicting(Milestone::Delivery)));
            }
            return;
        }
        if let Taken::Pending = self.turn.paired {
            let oldest = staged
                .and_then(|index| receiving.requests.remove(index))
                .map(|staged| staged.packet);
            self.turn.paired = Taken::Copy(oldest);
            match oldest {
                None => self.fail(action, finding(Mismatch::Missing(Milestone::Delivery))),
                Some(packet) if Some(packet) != admission.packet => {
                    self.fail(action, finding(Mismatch::Conflicting(Milestone::Delivery)));
                }
                Some(_) => {}
            }
        }
        match &admission.stage {
            Stage::Verified(binding) => {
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
                    receiving.unpublished.insert(effect.attempt);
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
                let response = self.consume(&outcome.boot);
                let carried = response.and_then(|packet| self.history.carried.get(&packet));
                let delivered = carried.is_some_and(|carried| {
                    carried.attempt == outcome.attempt && carried.role == *role
                });
                if !delivered {
                    self.fail(
                        action,
                        finding(Cut::AfterReply, Mismatch::Missing(Milestone::Delivery)),
                    );
                } else if !self.expected(outcome.attempt, binding) {
                    self.fail(
                        action,
                        finding(Cut::Restart, Mismatch::Conflicting(Milestone::Verification)),
                    );
                } else {
                    self.turn.verified = Some(*role);
                }
            }
            CallerOutcome::VerificationRefused(_) => {
                self.consume(&outcome.boot);
            }
            CallerOutcome::Completed | CallerOutcome::Denied => {
                let role = match outcome.outcome {
                    CallerOutcome::Completed => Role::Reply,
                    _ => Role::Denial,
                };
                if self.turn.verified != Some(role) {
                    self.fail(
                        action,
                        finding(Cut::AfterReply, Mismatch::Missing(Milestone::Verification)),
                    );
                } else if role == Role::Reply && !self.effected(outcome.attempt) {
                    self.fail(
                        action,
                        finding(Cut::EffectBeforeReply, Mismatch::Missing(Milestone::Effect)),
                    );
                }
                self.close(action, outcome);
            }
            CallerOutcome::Uncertain => self.close(action, outcome),
            CallerOutcome::Refused(cause) => {
                if self.turn.refused != Some(Disposition::Refused(*cause)) {
                    self.fail(
                        action,
                        finding(Cut::ReceiptLoss, Mismatch::Missing(Milestone::Submission)),
                    );
                }
            }
            CallerOutcome::Authorization(_) | CallerOutcome::Payload => {}
        }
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

    /// A typed precondition is valid only when the earlier rows agree with it.
    fn precondition(&mut self, action: ActionId, cause: &Inapplicable) {
        let Some(scripted) = self.history.scripted.get(&action).copied() else {
            return;
        };
        let authored =
            attempt_of(&scripted).and_then(|attempt| self.history.attempts.get(&attempt));
        let caller = authored.and_then(|authored| self.live.get(&authored.from.host));
        let receiver = authored
            .and_then(|authored| self.live.get(&authored.route.host))
            .and_then(|boot| self.boots.get(boot));
        let contradicted = match cause {
            Inapplicable::NotOutstanding(attempt) => {
                caller.is_some_and(|boot| self.outstanding.get(attempt) == Some(boot))
            }
            Inapplicable::NoReply(_) => caller
                .and_then(|boot| self.boots.get(boot))
                .is_some_and(|receiving| !receiving.responses.is_empty()),
            Inapplicable::NoPublication(attempt) => {
                receiver.is_some_and(|receiving| receiving.unpublished.contains(attempt))
            }
            Inapplicable::NoEffect => receiver.is_some_and(|receiving| {
                receiving.admitted.values().any(|queue| !queue.is_empty())
            }),
            Inapplicable::UnknownCopy(packet) => self.history.enqueued(*packet),
            _ => false,
        };
        if contradicted {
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
