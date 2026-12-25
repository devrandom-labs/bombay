use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::time::Duration;

use communication::TrySendError;
use serde::{Deserialize, Serialize};

use crate::ports::identity::{
    ActorHost, AuthorityTime, AuthorizationRefusal, GrantRefusal, InvalidEvidence, NodeAid,
    ProofPurpose, ReplayRefusal, RequestBinding, RuntimeSessionId, VerificationFailure,
};
use crate::ports::transport::{Endpoint, Handoff};
use crate::testing::sim::{
    ClusterSimulator, DropReason, HostId, LinkError, LinkState, PacketAction, PacketId,
    ScenarioEvent, ScenarioInput,
};

use super::actor::{AttemptId, Effect};
use super::host::{self, Admission, Config, Defect, Host, Local, Outcome, Precondition};
use super::identity::{Authority, ProofError, binding, caller, issuer};
use super::script::{
    Action, ActionId, Attempt, BootRef, HORIZON, Link, NetworkAction, PacketLabel, Scenario,
    ScheduledAction, ScriptError,
};
use super::trace::{
    AdmissionRow, BindingRow, Boot, CallerOutcome, ControlRow, Disposition, DropCause, EffectRow,
    Inapplicable, LedgerRow, LinkCause, Mailbox, Marker, Observation as Row, OutcomeRow,
    PacketEvent, PacketRow, ReadbackRow, Refusal, Role, Stage, SubmissionRow, Trace, TraceRow,
    Verification,
};

/// Each boot arms one native lease timer at this virtual offset.
pub(super) const LEASE: Duration = Duration::from_secs(5);
pub(super) const PACKET_LIMIT: NonZeroUsize =
    NonZeroUsize::new(16).expect("finite transport capacity");
const HORIZON_TURNS: usize = 16;

type Cluster = ClusterSimulator<Host>;
type Event = ScenarioEvent<host::Observation>;

/// The executable fixture, including any injected test-only defect.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Fixture {
    Healthy,
    RetainReplay,
    DoubleEffect,
    OmitDropRow,
}

impl Fixture {
    fn defect(self, host: u32) -> Defect {
        match self {
            _ if host == 0 => Defect::None,
            Self::RetainReplay => Defect::retain_replay(),
            Self::DoubleEffect => Defect::DoubleEffect,
            Self::Healthy | Self::OmitDropRow => Defect::None,
        }
    }
}

/// Execute a validated script on a fresh topology and collect its external history.
pub(super) fn run(fixture: Fixture, scenario: &Scenario) -> Result<Trace, ScriptError> {
    scenario.validate()?;
    let mut collector = Collector::new(fixture, scenario.host_count);
    for scheduled in &scenario.actions {
        collector.act(scheduled);
    }
    Ok(collector.horizon())
}

struct Live {
    endpoint: Endpoint,
    actor: Option<ActorHost>,
}

struct Route {
    caller: u32,
    receiver: u32,
}

#[derive(Clone, Copy)]
struct Carried {
    attempt: AttemptId,
    role: Role,
}

struct Ends {
    from: Boot,
    to: Boot,
}

struct Staged {
    attempt: AttemptId,
    packet: PacketLabel,
}

enum Pairing {
    Unpaired,
    Paired(Option<PacketLabel>),
}

struct Turn {
    id: ActionId,
    action: Action,
    enqueued: Option<PacketLabel>,
    delivered: Option<PacketLabel>,
    pairing: Pairing,
}

struct Collector {
    fixture: Fixture,
    sim: Cluster,
    host_count: u32,
    nodes: BTreeMap<u32, NodeAid>,
    boots: BTreeMap<BootRef, Live>,
    current: BTreeMap<u32, BootRef>,
    attempts: BTreeMap<AttemptId, Route>,
    packets: BTreeMap<PacketLabel, PacketId>,
    labels: BTreeMap<PacketId, PacketLabel>,
    ends: BTreeMap<PacketLabel, Ends>,
    carried: BTreeMap<PacketLabel, Carried>,
    staged: BTreeMap<Boot, VecDeque<Staged>>,
    rows: Vec<TraceRow>,
    horizon: u32,
}

impl Collector {
    fn new(fixture: Fixture, host_count: u32) -> Self {
        let directory = Rc::new(RefCell::new(Authority::new()));
        let configs = (0..host_count)
            .map(|host| Config {
                directory: directory.clone(),
                defect: fixture.defect(host),
                lease: Some(LEASE),
            })
            .collect();
        Self {
            fixture,
            sim: Cluster::new(configs, PACKET_LIMIT).expect("validated topology size"),
            host_count,
            nodes: BTreeMap::new(),
            boots: BTreeMap::new(),
            current: BTreeMap::new(),
            attempts: BTreeMap::new(),
            packets: BTreeMap::new(),
            labels: BTreeMap::new(),
            ends: BTreeMap::new(),
            carried: BTreeMap::new(),
            staged: BTreeMap::new(),
            rows: Vec::new(),
            horizon: HORIZON,
        }
    }

    fn act(&mut self, scheduled: &ScheduledAction) {
        match self.input(scheduled.id, scheduled.action) {
            Ok(input) => self.apply(scheduled.id, scheduled.action, input),
            Err(cause) => self.control(scheduled.id, ControlRow::Inapplicable(cause)),
        }
    }

    fn apply(&mut self, id: ActionId, action: Action, input: ScenarioInput<Local>) {
        match self.sim.advance(input) {
            Ok(events) => {
                let mut turn = Turn {
                    id,
                    action,
                    enqueued: None,
                    delivered: None,
                    pairing: Pairing::Unpaired,
                };
                for event in events {
                    self.record(&mut turn, event);
                }
            }
            Err(error) => self.control(
                id,
                ControlRow::Inapplicable(Inapplicable::Rejected(error.to_string())),
            ),
        }
    }

    fn input(
        &mut self,
        id: ActionId,
        action: Action,
    ) -> Result<ScenarioInput<Local>, Inapplicable> {
        let local = |host: u32, input: Local| ScenarioInput::Local {
            host: HostId::new(host),
            input,
        };
        Ok(match action {
            Action::Start(host) => ScenarioInput::Start(HostId::new(host)),
            Action::Crash(host) => ScenarioInput::Crash(HostId::new(host)),
            Action::Rehost(host) => local(host, Local::Rehost),
            Action::Time(now) => ScenarioInput::AdvanceMonotonic(now),
            Action::Authority(now) => ScenarioInput::AdvanceAuthority(AuthorityTime(now)),
            Action::Link { from, to, state } => ScenarioInput::SetLink {
                from: HostId::new(from),
                to: HostId::new(to),
                state: state.into(),
            },
            Action::ReceiptLoss { from, to } => ScenarioInput::LoseNextReceipt {
                from: HostId::new(from),
                to: HostId::new(to),
            },
            Action::Network { packet, operation } => ScenarioInput::Packet {
                id: self.packet(packet)?,
                action: match operation {
                    NetworkAction::Deliver => PacketAction::Deliver,
                    NetworkAction::Delay { until } => PacketAction::Delay { until },
                    NetworkAction::Drop => PacketAction::Drop,
                },
            },
            Action::Copy { original, .. } => ScenarioInput::Packet {
                id: self.packet(original)?,
                action: PacketAction::Duplicate,
            },
            Action::Submit(attempt) => self.submit(attempt)?,
            Action::Admit(attempt) => local(self.route(attempt)?.receiver, Local::Admit(attempt)),
            Action::ObserveEffect(attempt) => {
                local(self.route(attempt)?.receiver, Local::ObserveEffect)
            }
            Action::Publish(attempt) => {
                local(self.route(attempt)?.receiver, Local::Publish(attempt))
            }
            Action::AcceptReply(attempt) => {
                local(self.route(attempt)?.caller, Local::AcceptReply(attempt))
            }
            Action::Expire(attempt) => local(self.route(attempt)?.caller, Local::Expire(attempt)),
            Action::Read(host) => local(host, Local::Read),
            Action::Revoke(host) => local(host, Local::Revoke(issuer())),
            Action::Rotate(host) => {
                let live = self
                    .current
                    .get(&host)
                    .and_then(|boot| self.boots.get(boot))
                    .ok_or(Inapplicable::UnknownBoot(BootRef {
                        host,
                        started_by: id,
                    }))?;
                local(host, Local::Rotate(caller(&live.endpoint).principal))
            }
        })
    }

    fn packet(&self, label: PacketLabel) -> Result<PacketId, Inapplicable> {
        self.packets
            .get(&label)
            .copied()
            .ok_or(Inapplicable::UnknownCopy(label))
    }

    fn route(&self, attempt: AttemptId) -> Result<&Route, Inapplicable> {
        self.attempts
            .get(&attempt)
            .ok_or(Inapplicable::UnknownAttempt(attempt))
    }

    fn submit(&mut self, attempt: Attempt) -> Result<ScenarioInput<Local>, Inapplicable> {
        let live = |boot: BootRef| self.boots.get(&boot).ok_or(Inapplicable::UnknownBoot(boot));
        let from = live(attempt.from)?;
        if self.current.get(&attempt.from.host) != Some(&attempt.from) {
            return Err(Inapplicable::StaleCaller(attempt.from));
        }
        let route = live(attempt.route)?.endpoint.clone();
        let target = live(attempt.target)?
            .actor
            .clone()
            .ok_or(Inapplicable::NotHosted(attempt.target))?;
        let request = binding(&from.endpoint, target, attempt.sequence);
        self.attempts.insert(
            attempt.id,
            Route {
                caller: attempt.from.host,
                receiver: attempt.route.host,
            },
        );
        Ok(ScenarioInput::Local {
            host: HostId::new(attempt.from.host),
            input: Local::Submit(Box::new(host::Attempt {
                id: attempt.id,
                route,
                binding: request,
            })),
        })
    }

    fn push(&mut self, action: ActionId, observation: Row) {
        self.rows.push(TraceRow {
            action,
            observation,
        });
    }

    fn control(&mut self, action: ActionId, row: ControlRow) {
        self.push(action, Row::Control(row));
    }

    fn boot(&self, endpoint: &Endpoint) -> Boot {
        let host = self
            .nodes
            .iter()
            .find(|(_, node)| *node == endpoint.node())
            .map(|(host, _)| *host)
            .expect("the fixture routes only to observed simulator nodes");
        Boot {
            host,
            session: endpoint.session().as_str().to_owned(),
        }
    }

    fn record(&mut self, turn: &mut Turn, event: Event) {
        match event {
            ScenarioEvent::Started { host, endpoint } => self.started(turn.id, host, endpoint),
            ScenarioEvent::Crashed { host, session } => {
                let boot = session_boot(host, &session);
                self.current.remove(&host.get());
                self.staged.remove(&boot);
                self.push(turn.id, Row::Crashed(boot));
            }
            ScenarioEvent::TickAdvanced(now) => self.control(turn.id, ControlRow::Tick(now)),
            ScenarioEvent::AuthorityAdvanced(now) => {
                self.control(turn.id, ControlRow::Authority(now.0));
            }
            ScenarioEvent::LinkChanged { from, to, state } => {
                let state = match state {
                    LinkState::Connected => Link::Connected,
                    LinkState::Partitioned => Link::Partitioned,
                };
                self.control(
                    turn.id,
                    ControlRow::Link {
                        from: from.get(),
                        to: to.get(),
                        state,
                    },
                );
            }
            ScenarioEvent::ReceiptLossArmed { from, to } => self.control(
                turn.id,
                ControlRow::ReceiptLossArmed {
                    from: from.get(),
                    to: to.get(),
                },
            ),
            ScenarioEvent::Enqueued {
                packet,
                from,
                to,
                datagram,
            } => {
                let marker = match datagram.protected() {
                    [host::REQUEST, attempt] => Marker::Request(AttemptId(*attempt)),
                    [host::REPLY, attempt] => Marker::Reply(AttemptId(*attempt)),
                    _ => Marker::Opaque,
                };
                drop(datagram);
                self.enqueued(turn, packet, &from, &to, marker);
            }
            ScenarioEvent::Delayed { packet, until } => {
                self.packet_row(turn.id, packet, PacketEvent::Delayed { until });
            }
            ScenarioEvent::Duplicated { original, copy } => self.duplicated(turn, original, copy),
            ScenarioEvent::Dropped { packet, reason } => self.dropped(turn.id, packet, reason),
            ScenarioEvent::Delivered {
                packet,
                host,
                session,
            } => {
                turn.delivered = self.labels.get(&packet).copied();
                let boot = session_boot(host, &session);
                self.packet_row(turn.id, packet, PacketEvent::Delivered(boot));
            }
            ScenarioEvent::Observed {
                host,
                session,
                observation,
            } => self.observed(turn, session_boot(host, &session), observation),
        }
    }

    fn started(&mut self, id: ActionId, host: HostId, endpoint: Endpoint) {
        let reference = BootRef {
            host: host.get(),
            started_by: id,
        };
        self.nodes.insert(host.get(), endpoint.node().clone());
        let boot = session_boot(host, endpoint.session());
        self.boots.insert(
            reference,
            Live {
                endpoint,
                actor: None,
            },
        );
        self.current.insert(host.get(), reference);
        self.push(id, Row::Started(boot));
    }

    fn enqueued(
        &mut self,
        turn: &mut Turn,
        packet: PacketId,
        from: &Endpoint,
        to: &Endpoint,
        marker: Marker,
    ) {
        let label = PacketLabel {
            send: turn.id,
            copy: 0,
        };
        let ends = Ends {
            from: self.boot(from),
            to: self.boot(to),
        };
        self.packets.insert(label, packet);
        self.labels.insert(packet, label);
        self.ends.insert(label, ends);
        turn.enqueued = Some(label);
        self.packet_row(turn.id, packet, PacketEvent::Enqueued { marker });
    }

    fn duplicated(&mut self, turn: &Turn, original: PacketId, copy: PacketId) {
        let Action::Copy { duplicate, .. } = turn.action else {
            panic!("only an authored copy duplicates a packet");
        };
        let source = self.labels[&original];
        let ends = &self.ends[&source];
        let ends = Ends {
            from: ends.from.clone(),
            to: ends.to.clone(),
        };
        if let Some(carried) = self.carried.get(&source).copied() {
            self.carried.insert(duplicate, carried);
        }
        self.packets.insert(duplicate, copy);
        self.labels.insert(copy, duplicate);
        self.ends.insert(duplicate, ends);
        self.packet_row(turn.id, copy, PacketEvent::Copied { original: source });
    }

    fn dropped(&mut self, id: ActionId, packet: PacketId, reason: DropReason) {
        let cause = match reason {
            DropReason::Scheduled => DropCause::Scheduled,
            DropReason::Partitioned => DropCause::Partitioned,
            DropReason::DestinationDown => DropCause::DestinationDown,
            DropReason::StaleDestination => DropCause::StaleDestination,
        };
        if self.fixture == Fixture::OmitDropRow && cause == DropCause::Scheduled {
            return;
        }
        self.packet_row(id, packet, PacketEvent::Dropped(cause));
    }

    fn packet_row(&mut self, action: ActionId, packet: PacketId, event: PacketEvent) {
        let label = self.labels[&packet];
        let ends = &self.ends[&label];
        let row = PacketRow {
            packet: label,
            from: ends.from.clone(),
            to: ends.to.clone(),
            event,
        };
        self.push(action, Row::Packet(row));
    }

    fn observed(&mut self, turn: &mut Turn, boot: Boot, observation: host::Observation) {
        let row = match observation {
            host::Observation::Hosted { actor, booted_at } => {
                let generation = actor.generation;
                if let Some(live) = self
                    .current
                    .get(&boot.host)
                    .and_then(|reference| self.boots.get_mut(reference))
                {
                    live.actor = Some(actor);
                }
                Row::Control(ControlRow::Hosted {
                    boot,
                    generation,
                    booted_at,
                })
            }
            host::Observation::Staged { from } => {
                let from = self.boot(&from);
                return self.staged(turn, boot, PacketEvent::Staged { from });
            }
            host::Observation::InboxFull { from, .. } => {
                let from = self.boot(&from);
                return self.staged(turn, boot, PacketEvent::InboxFull { from });
            }
            host::Observation::Submission {
                attempt,
                purpose,
                handoff,
            } => self.submission(turn, boot, attempt, purpose, &handoff),
            host::Observation::ProtectionRefused {
                attempt,
                purpose,
                cause,
            } => sent(SubmissionRow {
                attempt,
                boot,
                role: role(purpose),
                disposition: Disposition::Unprotected(cause.to_string()),
                packet: None,
            }),
            observation => return self.admitted(turn, boot, observation),
        };
        self.push(turn.id, row);
    }

    fn staged(&mut self, turn: &Turn, boot: Boot, event: PacketEvent) {
        let label = turn
            .delivered
            .expect("a host stages only the packet delivered on this turn");
        if matches!(event, PacketEvent::Staged { .. })
            && let Some(carried) = self.carried.get(&label).copied()
            && carried.role == Role::Request
        {
            self.staged
                .entry(boot.clone())
                .or_default()
                .push_back(Staged {
                    attempt: carried.attempt,
                    packet: label,
                });
        }
        // The row names the boot that actually staged the copy, not the enqueued route.
        let row = PacketRow {
            packet: label,
            from: self.ends[&label].from.clone(),
            to: boot,
            event,
        };
        self.push(turn.id, Row::Packet(row));
    }

    fn submission(
        &mut self,
        turn: &mut Turn,
        boot: Boot,
        attempt: AttemptId,
        purpose: ProofPurpose,
        handoff: &Handoff<LinkError>,
    ) -> Row {
        let role = role(purpose);
        let (disposition, packet) = match handoff {
            Handoff::Enqueued => (Disposition::Enqueued, turn.enqueued.take()),
            Handoff::Uncertain { cause } => (
                Disposition::Uncertain(link_cause(*cause)),
                turn.enqueued.take(),
            ),
            Handoff::Refused { cause, .. } => (Disposition::Refused(link_cause(*cause)), None),
        };
        if let Some(label) = packet {
            self.carried.insert(label, Carried { attempt, role });
        }
        sent(SubmissionRow {
            attempt,
            boot,
            role,
            disposition,
            packet,
        })
    }

    fn pair(&mut self, turn: &mut Turn, boot: &Boot, attempt: AttemptId) -> Option<PacketLabel> {
        if let Pairing::Paired(packet) = turn.pairing {
            return packet;
        }
        let packet = self.staged.get_mut(boot).and_then(|queue| {
            let index = queue.iter().position(|staged| staged.attempt == attempt)?;
            queue.remove(index).map(|staged| staged.packet)
        });
        turn.pairing = Pairing::Paired(packet);
        packet
    }

    fn admitted(&mut self, turn: &mut Turn, boot: Boot, observation: host::Observation) {
        let accepting = matches!(turn.action, Action::AcceptReply(_));
        let row = match observation {
            host::Observation::Verified {
                attempt,
                purpose: ProofPurpose::Request,
                binding,
            } => self.admission(turn, boot, attempt, Stage::Verified(binding_row(&binding))),
            host::Observation::Verified {
                attempt,
                purpose,
                binding,
            } => Row::Outcome(OutcomeRow {
                attempt,
                boot,
                outcome: CallerOutcome::Verified {
                    role: role(purpose),
                    binding: binding_row(&binding),
                },
            }),
            host::Observation::VerificationRefused { attempt, cause } if accepting => {
                Row::Outcome(OutcomeRow {
                    attempt,
                    boot,
                    outcome: CallerOutcome::VerificationRefused(verification(&cause)),
                })
            }
            host::Observation::VerificationRefused { attempt, cause } => self.admission(
                turn,
                boot,
                attempt,
                Stage::VerificationRefused(verification(&cause)),
            ),
            host::Observation::Admission { attempt, admission } => {
                self.admission(turn, boot, attempt, stage(&admission))
            }
            observation => return self.native(turn.id, boot, observation),
        };
        self.push(turn.id, row);
    }

    fn admission(&mut self, turn: &mut Turn, boot: Boot, attempt: AttemptId, stage: Stage) -> Row {
        let packet = match stage {
            Stage::NotStaged => None,
            _ => self.pair(turn, &boot, attempt),
        };
        Row::Admission(AdmissionRow {
            attempt,
            boot,
            packet,
            stage,
        })
    }

    fn native(&mut self, id: ActionId, boot: Boot, observation: host::Observation) {
        let row = match observation {
            host::Observation::Effect(effect) => Row::Effect(EffectRow {
                attempt: effect.message.attempt,
                generation: effect.from.0,
                caller: effect.message.caller.runtime.as_str().to_owned(),
                sequence: effect.message.sequence,
                boot,
            }),
            host::Observation::Ledger(ledger) => Row::Readback(ReadbackRow {
                boot,
                generation: ledger.from.0,
                ledger: ledger.message.iter().map(ledger_row).collect(),
            }),
            host::Observation::Outcome { attempt, outcome } => Row::Outcome(OutcomeRow {
                attempt,
                boot,
                outcome: caller_outcome(outcome),
            }),
            host::Observation::Revoked(_) => Row::Control(ControlRow::Revoked(boot)),
            host::Observation::Rotated(_) => Row::Control(ControlRow::Rotated(boot)),
            host::Observation::TimerExpired(expired) => Row::Control(ControlRow::Timer {
                generation: expired.from.0,
                at: expired.message.at,
                boot,
            }),
            host::Observation::Inapplicable(precondition) => {
                Row::Control(ControlRow::Inapplicable(inapplicable(precondition)))
            }
            #[cfg(feature = "conformance")]
            host::Observation::PublicationRefused { attempt, cause } => sent(SubmissionRow {
                attempt,
                boot,
                role: Role::Denial,
                disposition: Disposition::Withheld(format!("{cause:?}")),
                packet: None,
            }),
            other => panic!("the scenario runner never selects {other:?}"),
        };
        self.push(id, row);
    }

    fn horizon(mut self) -> Trace {
        for host in 0..self.host_count {
            if !self.current.contains_key(&host) {
                continue;
            }
            for _ in 0..HORIZON_TURNS {
                let read = self.next_horizon();
                self.apply(
                    read,
                    Action::Read(host),
                    ScenarioInput::Local {
                        host: HostId::new(host),
                        input: Local::Read,
                    },
                );
                let pending = matches!(
                    self.rows.last(),
                    Some(TraceRow {
                        observation: Row::Control(ControlRow::Inapplicable(
                            Inapplicable::EffectPending
                        )),
                        ..
                    })
                );
                if !pending {
                    break;
                }
                let observe = self.next_horizon();
                self.apply(
                    observe,
                    Action::Read(host),
                    ScenarioInput::Local {
                        host: HostId::new(host),
                        input: Local::ObserveEffect,
                    },
                );
            }
        }
        let pending = self.sim.pending().map(|id| self.labels[&id]).collect();
        Trace {
            rows: self.rows,
            pending,
        }
    }

    fn next_horizon(&mut self) -> ActionId {
        let id = ActionId(self.horizon);
        self.horizon = self.horizon.checked_add(1).expect("finite horizon labels");
        id
    }
}

fn sent(row: SubmissionRow) -> Row {
    match row.role {
        Role::Request => Row::Submission(row),
        Role::Reply | Role::Denial => Row::Publication(row),
    }
}

fn session_boot(host: HostId, session: &RuntimeSessionId) -> Boot {
    Boot {
        host: host.get(),
        session: session.as_str().to_owned(),
    }
}

fn role(purpose: ProofPurpose) -> Role {
    match purpose {
        ProofPurpose::Request => Role::Request,
        ProofPurpose::Reply => Role::Reply,
        ProofPurpose::Denial => Role::Denial,
        ProofPurpose::Forward
        | ProofPurpose::NodeAdvertisement
        | ProofPurpose::AdvertisementWithdrawal
        | ProofPurpose::TopicPublication => {
            panic!("cluster_sim does not emit forwarding, discovery, or topic proofs")
        }
    }
}

const fn link_cause(cause: LinkError) -> LinkCause {
    match cause {
        LinkError::UnknownDestination => LinkCause::UnknownDestination,
        LinkError::PacketCapacity => LinkCause::PacketCapacity,
        LinkError::PacketIdExhausted => LinkCause::PacketIdExhausted,
        LinkError::ReceiptLost => LinkCause::ReceiptLost,
    }
}

fn binding_row(binding: &RequestBinding) -> BindingRow {
    BindingRow {
        caller: binding.caller.runtime.as_str().to_owned(),
        target: binding.target.runtime.as_str().to_owned(),
        generation: binding.target.generation,
        sequence: binding.sequence,
    }
}

fn verification(cause: &VerificationFailure<ProofError>) -> Verification {
    match cause {
        VerificationFailure::Stale(Some(ProofError::KeyRevision)) => Verification::KeyRevision,
        VerificationFailure::Invalid(InvalidEvidence::Binding) => Verification::Binding,
        other => Verification::Other(format!("{other:?}")),
    }
}

fn refusal(cause: AuthorizationRefusal) -> Refusal {
    match cause {
        AuthorizationRefusal::Replay(ReplayRefusal::Replayed) => Refusal::Replayed,
        AuthorizationRefusal::Replay(other) => Refusal::Replay(format!("{other:?}")),
        AuthorizationRefusal::Delegation(GrantRefusal::Revoked) => Refusal::GrantRevoked,
        AuthorizationRefusal::Delegation(GrantRefusal::Expired) => Refusal::GrantExpired,
        other => Refusal::Authority(format!("{other:?}")),
    }
}

fn stage(admission: &Admission) -> Stage {
    match admission {
        Admission::NotStaged => Stage::NotStaged,
        Admission::Target => Stage::Target,
        Admission::Refused(cause) => Stage::Refused(refusal(*cause)),
        Admission::Reserved => Stage::Reserved,
        Admission::Mailbox(Ok(())) => Stage::Mailbox(Mailbox::Admitted),
        Admission::Mailbox(Err(TrySendError::Full(_))) => Stage::Mailbox(Mailbox::Full),
        Admission::Mailbox(Err(TrySendError::Closed(_))) => Stage::Mailbox(Mailbox::Closed),
    }
}

fn ledger_row(effect: &Effect) -> LedgerRow {
    LedgerRow {
        attempt: effect.attempt,
        caller: effect.caller.runtime.as_str().to_owned(),
        sequence: effect.sequence,
    }
}

fn caller_outcome(outcome: Outcome) -> CallerOutcome {
    match outcome {
        Outcome::Uncertain => CallerOutcome::Uncertain,
        Outcome::Completed => CallerOutcome::Completed,
        #[cfg(feature = "conformance")]
        Outcome::Denied(_) => CallerOutcome::Denied,
        Outcome::Refused(cause) => CallerOutcome::Refused(link_cause(cause)),
        Outcome::Authorization(cause) => CallerOutcome::Authorization(format!("{cause:?}")),
        Outcome::Payload => CallerOutcome::Payload,
    }
}

const fn inapplicable(precondition: Precondition) -> Inapplicable {
    match precondition {
        Precondition::NotOutstanding(attempt) => Inapplicable::NotOutstanding(attempt),
        Precondition::NoReply(attempt) => Inapplicable::NoReply(attempt),
        Precondition::NoPublication(attempt) => Inapplicable::NoPublication(attempt),
        Precondition::NoEffect => Inapplicable::NoEffect,
        Precondition::EffectPending => Inapplicable::EffectPending,
    }
}
