//! Deterministic Layer 2b `ClusterSimulator` witnesses for `QUERY-01..06` (zero Tokio runtime).
//!
//! Exercises multi-host packet reordering, duplication, loss, deadline advancement,
//! overlapping responder conflicts, reply floods, and responder-grant / epoch enforcement
//! over real [`ClusterSimulator`], [`envelope`], and [`crate::domain::wire::query`] state machines.
#![allow(
    clippy::unwrap_used,
    reason = "deterministic simulator witnesses assert exact setup and protocol states"
)]

use core::convert::Infallible;
use core::num::{NonZeroU64, NonZeroUsize};
use core::time::Duration;
use std::collections::VecDeque;
use std::sync::Arc;

use serde_json::Value;

use crate::domain::wire::query::{
    AcceptedMilestone, CollectedCommand, CollectedQuery, CollectionCompleteness, CollectorDecision,
    CommandExpectedEpoch, CommittedFraming, DuplicateResponderPolicy, ExpectedEpoch,
    FanOutCollector, FanOutDecision, MilestoneMode, OperationMutability, OwnershipEpoch,
    PeerFanOutOutcome, QueryCollectionError, QueryFinishError, QueryLimits, QueryRefusal,
    QueryWireDirective, ReadConsolidation, ReplyCollector, ReplyObservation,
    ResponderGrantAuthority, ResponderGrantRefusal, ResponderIdentity, ResponderReply,
    StreamTermination, VerifiedReplyFrame, verify_responder_grant,
};
use crate::ports::identity::{
    ActorHost, ActorName, AuthorityTime, CallerSession, DeploymentId, HostedActor, HostingGrant,
    IssuerAuthority, Operation, OperationName, OperationPermission, PrincipalAid, ProtocolName,
    RequestBinding, RequestScope, ScopedActorId, TenantId,
};
use crate::ports::transport::{Datagram, Endpoint, Handoff, TransportPort};
use crate::remote_adapter::envelope::{self, DecodedReply};
use crate::sim::{
    ClusterSimulator, HostId, HostInput, HostStep, PacketAction, PacketId, ScenarioEvent,
    ScenarioInput, SimHost,
};

const CALLER_HOST: HostId = HostId::new(0);
const SERVER_A: HostId = HostId::new(1);
const SERVER_B: HostId = HostId::new(2);
const PACKET_LIMIT: NonZeroUsize = NonZeroUsize::new(64).expect("positive packet limit");

fn nz(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("positive non-zero usize")
}

fn epoch(value: u64) -> OwnershipEpoch {
    OwnershipEpoch::new(NonZeroU64::new(value).expect("positive epoch"))
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("sim-query")).unwrap()
}

fn build_binding(
    caller: &Endpoint,
    target: &Endpoint,
    method: &'static str,
    permission: OperationPermission,
    sequence: u64,
) -> RequestBinding {
    RequestBinding {
        caller: CallerSession {
            principal: PrincipalAid::from(caller.node().clone()),
            runtime: caller.session().clone(),
        },
        deployment: deployment(),
        scope: RequestScope {
            tenant: TenantId::default(),
            actor: ScopedActorId {
                controller: PrincipalAid::from(target.node().clone()),
                name: ActorName::try_from(Box::from("Counter")).unwrap(),
            },
            protocol: ProtocolName::try_from(Box::from("Counter")).unwrap(),
            operation: Operation {
                name: OperationName::try_from(Box::from(method)).unwrap(),
                permission,
            },
        },
        target: ActorHost {
            node: target.node().clone(),
            runtime: target.session().clone(),
            generation: 0,
        },
        sequence,
        grant_issuer: PrincipalAid::from(caller.node().clone()),
        authority_revision: 1,
        forwarding: None,
    }
}

fn active_grant(
    binding: &RequestBinding,
    controller_revision: u64,
    expires_at: AuthorityTime,
) -> HostingGrant {
    HostingGrant {
        deployment: binding.deployment.clone(),
        target: HostedActor {
            actor: binding.scope.actor.clone(),
            placement: binding.target.clone(),
        },
        controller_revision,
        expires_at,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CommitTiming {
    Immediate,
    Deferred,
}

#[derive(Clone, Debug)]
struct SimQueryConfig {
    hosting_epoch: Option<OwnershipEpoch>,
    commit_timing: CommitTiming,
}

#[derive(Debug)]
enum SimInput {
    StartCommand {
        target: Endpoint,
        method: &'static str,
        permission: OperationPermission,
        directive: QueryWireDirective,
        limits: QueryLimits,
        authority_epoch: Option<OwnershipEpoch>,
        grant_expires_at: AuthorityTime,
        evidence_expires_at: AuthorityTime,
        controller: IssuerAuthority,
        deadline: Duration,
    },
    FlushPendingCommit,
    FinishClosed,
    SendRawReply {
        to: Endpoint,
        protected: Vec<u8>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum SimObservation {
    ServerAdmitRefused(QueryRefusal),
    ServerAccepted { sequence: u64 },
    ServerCommitted { value: u64 },
    CallerSettled(Result<CollectedQuery<u64>, QueryFinishError<ResponderGrantRefusal>>),
}

struct PendingCommit {
    from: Endpoint,
    binding: RequestBinding,
    responder: ResponderIdentity,
    delta: u64,
}

struct ActiveCaller {
    binding: RequestBinding,
    expected_epoch: ExpectedEpoch,
    authority_epoch: Option<OwnershipEpoch>,
    grant: HostingGrant,
    controller: IssuerAuthority,
    evidence_expires_at: AuthorityTime,
    deadline: Duration,
    collector: ReplyCollector<u64, ResponderGrantRefusal>,
}

struct SimQueryHost {
    endpoint: Endpoint,
    config: SimQueryConfig,
    counter: u64,
    next_sequence: u64,
    pending_commits: VecDeque<PendingCommit>,
    active_caller: Option<ActiveCaller>,
}

impl SimQueryHost {
    fn handle_local(&mut self, input: SimInput, step: &mut HostStep<'_, SimObservation>) {
        match input {
            SimInput::StartCommand {
                target,
                method,
                permission,
                directive,
                limits,
                authority_epoch,
                grant_expires_at,
                evidence_expires_at,
                controller,
                deadline,
            } => {
                let seq = self.next_sequence;
                self.next_sequence += 1;
                let binding = build_binding(&self.endpoint, &target, method, permission, seq);
                let protected =
                    envelope::encode_request_with_directive(&binding, directive, &(1_u64,))
                        .unwrap();
                let collector = match directive {
                    QueryWireDirective::Command {
                        milestones,
                        duplicates,
                        ..
                    } => ReplyCollector::command(milestones, duplicates, limits),
                    QueryWireDirective::Read { .. } | QueryWireDirective::FanOutRead { .. } => {
                        ReplyCollector::read(ReadConsolidation::LatestByResponder, limits)
                    }
                };
                let grant = active_grant(&binding, 1, grant_expires_at);
                self.active_caller = Some(ActiveCaller {
                    binding,
                    expected_epoch: directive.expected_epoch(),
                    authority_epoch,
                    grant,
                    controller,
                    evidence_expires_at,
                    deadline,
                    collector,
                });
                let handoff = step.try_send(
                    &target,
                    Datagram::new(Arc::from(protected), Arc::from(&b"sig"[..])),
                );
                assert!(matches!(handoff, Handoff::Enqueued));
            }
            SimInput::FlushPendingCommit => {
                if let Some(pending) = self.pending_commits.pop_front() {
                    self.counter += pending.delta;
                    step.observe(SimObservation::ServerCommitted {
                        value: self.counter,
                    });
                    let committed = envelope::encode_committed_reply(
                        &pending.binding,
                        &pending.responder,
                        CommittedFraming::Explicit,
                        &Value::from(self.counter),
                    )
                    .unwrap();
                    let _handoff = step.try_send(
                        &pending.from,
                        Datagram::new(Arc::from(committed), Arc::from(&b"sig"[..])),
                    );
                }
            }
            SimInput::FinishClosed => {
                if let Some(active) = self.active_caller.take() {
                    step.observe(SimObservation::CallerSettled(
                        active.collector.finish(StreamTermination::Closed),
                    ));
                }
            }
            SimInput::SendRawReply { to, protected } => {
                let _handoff = step.try_send(
                    &to,
                    Datagram::new(Arc::from(protected), Arc::from(&b"sig"[..])),
                );
            }
        }
    }

    fn handle_request_packet(
        &mut self,
        from: Endpoint,
        req: envelope::DecodedRequest,
        step: &mut HostStep<'_, SimObservation>,
    ) {
        let mutability = if req.binding.scope.operation.name.as_str() == "value" {
            OperationMutability::ReadOnly
        } else {
            OperationMutability::Mutating
        };
        if let Err(refusal) = req
            .directive
            .kind()
            .check_operation(mutability, req.binding.scope.operation.permission)
        {
            step.observe(SimObservation::ServerAdmitRefused(refusal));
            return;
        }
        let responder = ResponderIdentity {
            host: ActorHost {
                node: self.endpoint.node().clone(),
                runtime: self.endpoint.session().clone(),
                generation: 0,
            },
            epoch: self.config.hosting_epoch,
        };
        if matches!(
            req.directive,
            QueryWireDirective::Command {
                milestones: MilestoneMode::AcceptedAndCommitted,
                ..
            }
        ) {
            let accepted = envelope::encode_accepted_reply(&req.binding, &responder).unwrap();
            step.observe(SimObservation::ServerAccepted {
                sequence: req.binding.sequence,
            });
            let _handoff = step.try_send(
                &from,
                Datagram::new(Arc::from(accepted), Arc::from(&b"sig"[..])),
            );
        }
        let delta = req
            .arguments
            .as_json()
            .and_then(Value::as_array)
            .and_then(|arr| arr[0].as_u64())
            .unwrap_or(1);
        if self.config.commit_timing == CommitTiming::Deferred {
            self.pending_commits.push_back(PendingCommit {
                from,
                binding: req.binding,
                responder,
                delta,
            });
        } else {
            self.counter += delta;
            step.observe(SimObservation::ServerCommitted {
                value: self.counter,
            });
            let committed = envelope::encode_committed_reply(
                &req.binding,
                &responder,
                CommittedFraming::Explicit,
                &Value::from(self.counter),
            )
            .unwrap();
            let _handoff = step.try_send(
                &from,
                Datagram::new(Arc::from(committed), Arc::from(&b"sig"[..])),
            );
        }
    }

    fn handle_reply_packet(&mut self, protected: &[u8], step: &mut HostStep<'_, SimObservation>) {
        let Some(mut active) = self.active_caller.take() else {
            return;
        };
        let observation = match envelope::decode_reply_frame::<u64>(protected, &active.binding) {
            Ok(decoded) => {
                let responder = decoded.responder().clone();
                let authority = ResponderGrantAuthority {
                    hosting: &active.grant,
                    controller: active.controller,
                    now: step.authority(),
                    evidence_expires_at: active.evidence_expires_at,
                    authoritative_epoch: active.authority_epoch,
                    expected_epoch: active.expected_epoch,
                };
                match verify_responder_grant(&active.binding, &responder, &authority) {
                    Ok(()) => match decoded {
                        DecodedReply::Accepted { responder } => {
                            ReplyObservation::Verified(VerifiedReplyFrame::Accepted { responder })
                        }
                        DecodedReply::Committed { responder, output } => {
                            ReplyObservation::Verified(VerifiedReplyFrame::Committed {
                                responder,
                                output,
                            })
                        }
                        DecodedReply::Overloaded { responder } => {
                            ReplyObservation::Verified(VerifiedReplyFrame::Overloaded { responder })
                        }
                    },
                    Err(refusal) => match refusal {
                        ResponderGrantRefusal::WrongResponder
                        | ResponderGrantRefusal::EpochMismatch { .. }
                        | ResponderGrantRefusal::MissingEpoch => {
                            ReplyObservation::ConflictingVerifiedResponder {
                                responder,
                                cause: refusal,
                            }
                        }
                        other => ReplyObservation::Refused(other),
                    },
                }
            }
            Err(_) => ReplyObservation::Refused(ResponderGrantRefusal::UnauthorizedHost),
        };
        match active.collector.observe(observation) {
            CollectorDecision::Continue => {
                self.active_caller = Some(active);
            }
            CollectorDecision::SettleNow | CollectorDecision::Abort(_) => {
                step.observe(SimObservation::CallerSettled(
                    active.collector.finish(StreamTermination::Closed),
                ));
            }
        }
    }
}

impl SimHost for SimQueryHost {
    type Config = SimQueryConfig;
    type Input = SimInput;
    type Observation = SimObservation;
    type StartupError = Infallible;

    fn boot(
        config: &Self::Config,
        endpoint: &Endpoint,
        _now: Duration,
    ) -> Result<Self, Self::StartupError> {
        Ok(Self {
            endpoint: endpoint.clone(),
            config: config.clone(),
            counter: 0,
            next_sequence: 1,
            pending_commits: VecDeque::new(),
            active_caller: None,
        })
    }

    fn advance(
        &mut self,
        input: HostInput<Self::Input>,
        step: &mut HostStep<'_, Self::Observation>,
    ) {
        match input {
            HostInput::Local(local) => self.handle_local(local, step),
            HostInput::Tick(now) => {
                if let Some(active) = self.active_caller.as_ref()
                    && now >= active.deadline
                    && let Some(expired) = self.active_caller.take()
                {
                    step.observe(SimObservation::CallerSettled(
                        expired.collector.finish(StreamTermination::DeadlineExpired),
                    ));
                }
            }
            HostInput::Packet { from, datagram } => {
                if let Ok(req) = envelope::decode_request(datagram.protected()) {
                    self.handle_request_packet(from, req, step);
                } else {
                    self.handle_reply_packet(datagram.protected(), step);
                }
            }
        }
    }
}

struct BootedSim {
    sim: ClusterSimulator<SimQueryHost>,
    endpoints: Vec<Endpoint>,
}

impl BootedSim {
    fn endpoint(&self, host: HostId) -> Option<&Endpoint> {
        self.endpoints.get(host.get() as usize)
    }

    fn advance(
        &mut self,
        input: ScenarioInput<SimInput>,
    ) -> Result<Vec<ScenarioEvent<SimObservation>>, crate::sim::ScenarioError<Infallible>> {
        self.sim.advance(input)
    }
}

fn new_sim(hosts: Vec<SimQueryConfig>) -> BootedSim {
    let count = u32::try_from(hosts.len()).expect("small host count");
    let mut sim = ClusterSimulator::new(hosts, PACKET_LIMIT).unwrap();
    let mut endpoints = Vec::with_capacity(count as usize);
    for idx in 0..count {
        let events = sim.advance(ScenarioInput::Start(HostId::new(idx))).unwrap();
        let endpoint = events
            .into_iter()
            .find_map(|event| match event {
                ScenarioEvent::Started { endpoint, .. } => Some(endpoint),
                _ => None,
            })
            .expect("start event includes endpoint");
        endpoints.push(endpoint);
    }
    BootedSim { sim, endpoints }
}

fn observations(events: &[ScenarioEvent<SimObservation>]) -> Vec<(HostId, SimObservation)> {
    events
        .iter()
        .filter_map(|event| match event {
            ScenarioEvent::Observed {
                host, observation, ..
            } => Some((*host, observation.clone())),
            _ => None,
        })
        .collect()
}

fn enqueued_packets(events: &[ScenarioEvent<SimObservation>]) -> Vec<PacketId> {
    events
        .iter()
        .filter_map(|event| match event {
            ScenarioEvent::Enqueued { packet, .. } => Some(*packet),
            _ => None,
        })
        .collect()
}

#[test]
fn sim_query01_mutating_read_and_fan_out_are_refused_at_admission() {
    let mut sim = new_sim(vec![
        SimQueryConfig {
            hosting_epoch: None,
            commit_timing: CommitTiming::Immediate,
        },
        SimQueryConfig {
            hosting_epoch: None,
            commit_timing: CommitTiming::Immediate,
        },
    ]);
    let target = sim.endpoint(SERVER_A).unwrap().clone();
    let sent = sim
        .advance(ScenarioInput::Local {
            host: CALLER_HOST,
            input: SimInput::StartCommand {
                target: target.clone(),
                method: "increment",
                permission: OperationPermission::Send,
                directive: QueryWireDirective::FanOutRead {
                    expected_epoch: ExpectedEpoch::Any,
                },
                limits: QueryLimits::standard(),
                authority_epoch: None,
                grant_expires_at: AuthorityTime(1_000),
                evidence_expires_at: AuthorityTime(1_000),
                controller: IssuerAuthority::Active { revision: 1 },
                deadline: Duration::from_secs(5),
            },
        })
        .unwrap();
    let pkt = enqueued_packets(&sent)[0];
    let delivered = sim
        .advance(ScenarioInput::Packet {
            id: pkt,
            action: PacketAction::Deliver,
        })
        .unwrap();
    assert_eq!(
        observations(&delivered),
        vec![(
            SERVER_A,
            SimObservation::ServerAdmitRefused(QueryRefusal::MutatingFanOutForbidden)
        )]
    );

    // Forged `Read` on `Stop` permission is also refused fail-closed.
    let sent_stop = sim
        .advance(ScenarioInput::Local {
            host: CALLER_HOST,
            input: SimInput::StartCommand {
                target,
                method: "value",
                permission: OperationPermission::Stop,
                directive: QueryWireDirective::Read {
                    expected_epoch: ExpectedEpoch::Any,
                },
                limits: QueryLimits::standard(),
                authority_epoch: None,
                grant_expires_at: AuthorityTime(1_000),
                evidence_expires_at: AuthorityTime(1_000),
                controller: IssuerAuthority::Active { revision: 1 },
                deadline: Duration::from_secs(5),
            },
        })
        .unwrap();
    let pkt2 = enqueued_packets(&sent_stop)[0];
    let delivered2 = sim
        .advance(ScenarioInput::Packet {
            id: pkt2,
            action: PacketAction::Deliver,
        })
        .unwrap();
    assert_eq!(
        observations(&delivered2),
        vec![(
            SERVER_A,
            SimObservation::ServerAdmitRefused(QueryRefusal::MutatingReadForbidden)
        )]
    );
}

#[test]
fn sim_query02_overlapping_command_responders_and_single_stale_law2() {
    let mut sim = new_sim(vec![
        SimQueryConfig {
            hosting_epoch: None,
            commit_timing: CommitTiming::Immediate,
        },
        SimQueryConfig {
            hosting_epoch: Some(epoch(5)),
            commit_timing: CommitTiming::Immediate,
        },
        SimQueryConfig {
            hosting_epoch: Some(epoch(4)),
            commit_timing: CommitTiming::Immediate,
        },
    ]);
    let caller_ep = sim.endpoint(CALLER_HOST).unwrap().clone();
    let server_a = sim.endpoint(SERVER_A).unwrap().clone();
    let server_b = sim.endpoint(SERVER_B).unwrap().clone();

    // Case 1: Single stale responder under RefuseConflict preserves exact EpochMismatch (Law 2).
    let sent = sim
        .advance(ScenarioInput::Local {
            host: CALLER_HOST,
            input: SimInput::StartCommand {
                target: server_a.clone(),
                method: "increment",
                permission: OperationPermission::Send,
                directive: QueryWireDirective::Command {
                    milestones: MilestoneMode::FinalOnly,
                    duplicates: DuplicateResponderPolicy::RefuseConflict,
                    expected_epoch: CommandExpectedEpoch::Exact(epoch(5)),
                },
                limits: QueryLimits::standard(),
                authority_epoch: Some(epoch(5)),
                grant_expires_at: AuthorityTime(1_000),
                evidence_expires_at: AuthorityTime(1_000),
                controller: IssuerAuthority::Active { revision: 1 },
                deadline: Duration::from_secs(5),
            },
        })
        .unwrap();
    let req_pkt = enqueued_packets(&sent)[0];
    let _dropped = sim
        .advance(ScenarioInput::Packet {
            id: req_pkt,
            action: PacketAction::Drop,
        })
        .unwrap();
    // Stale reply carrying epoch 4 from server_a arrives alone.
    let binding = build_binding(
        &caller_ep,
        &server_a,
        "increment",
        OperationPermission::Send,
        1,
    );
    let stale_responder = ResponderIdentity {
        host: binding.target.clone(),
        epoch: Some(epoch(4)),
    };
    let stale_reply = envelope::encode_committed_reply(
        &binding,
        &stale_responder,
        CommittedFraming::Explicit,
        &Value::from(10_u64),
    )
    .unwrap();
    let sent_stale = sim
        .advance(ScenarioInput::Local {
            host: SERVER_A,
            input: SimInput::SendRawReply {
                to: caller_ep.clone(),
                protected: stale_reply,
            },
        })
        .unwrap();
    let stale_pkt = enqueued_packets(&sent_stale)[0];
    sim.advance(ScenarioInput::Packet {
        id: stale_pkt,
        action: PacketAction::Deliver,
    })
    .unwrap();
    let closed = sim
        .advance(ScenarioInput::Local {
            host: CALLER_HOST,
            input: SimInput::FinishClosed,
        })
        .unwrap();
    assert_eq!(
        observations(&closed),
        vec![(
            CALLER_HOST,
            SimObservation::CallerSettled(Err(QueryFinishError::NoVerifiedReply {
                first_refusal: Some(ResponderGrantRefusal::EpochMismatch {
                    expected: ExpectedEpoch::Exact(epoch(5)),
                    offered: epoch(4),
                }),
                termination: StreamTermination::Closed,
                unverified_count: 1,
            }))
        )]
    );

    // Case 2: Overlapping valid responder + second distinct responder under RefuseConflict -> DuplicateResponder.
    assert_overlapping_command_responders(&mut sim, &caller_ep, &server_a, &server_b);
}

fn assert_overlapping_command_responders(
    sim: &mut BootedSim,
    caller_ep: &Endpoint,
    server_a: &Endpoint,
    server_b: &Endpoint,
) {
    let sent2 = sim
        .advance(ScenarioInput::Local {
            host: CALLER_HOST,
            input: SimInput::StartCommand {
                target: server_a.clone(),
                method: "increment",
                permission: OperationPermission::Send,
                directive: QueryWireDirective::Command {
                    milestones: MilestoneMode::FinalOnly,
                    duplicates: DuplicateResponderPolicy::RefuseConflict,
                    expected_epoch: CommandExpectedEpoch::Exact(epoch(5)),
                },
                limits: QueryLimits::standard(),
                authority_epoch: Some(epoch(5)),
                grant_expires_at: AuthorityTime(1_000),
                evidence_expires_at: AuthorityTime(1_000),
                controller: IssuerAuthority::Active { revision: 1 },
                deadline: Duration::from_secs(5),
            },
        })
        .unwrap();
    let req2 = enqueued_packets(&sent2)[0];
    let server_a_replies = sim
        .advance(ScenarioInput::Packet {
            id: req2,
            action: PacketAction::Deliver,
        })
        .unwrap();
    let reply_a_pkt = enqueued_packets(&server_a_replies)[0];
    sim.advance(ScenarioInput::Packet {
        id: reply_a_pkt,
        action: PacketAction::Deliver,
    })
    .unwrap();
    let binding2 = build_binding(
        caller_ep,
        server_a,
        "increment",
        OperationPermission::Send,
        2,
    );
    let overlap_responder = ResponderIdentity {
        host: ActorHost {
            node: server_b.node().clone(),
            runtime: server_b.session().clone(),
            generation: 0,
        },
        epoch: Some(epoch(5)),
    };
    let overlap_reply = envelope::encode_committed_reply(
        &binding2,
        &overlap_responder,
        CommittedFraming::Explicit,
        &Value::from(99_u64),
    )
    .unwrap();
    let sent_overlap = sim
        .advance(ScenarioInput::Local {
            host: SERVER_B,
            input: SimInput::SendRawReply {
                to: caller_ep.clone(),
                protected: overlap_reply,
            },
        })
        .unwrap();
    let overlap_pkt = enqueued_packets(&sent_overlap)[0];
    let conflict = sim
        .advance(ScenarioInput::Packet {
            id: overlap_pkt,
            action: PacketAction::Deliver,
        })
        .unwrap();
    assert_eq!(
        observations(&conflict),
        vec![(
            CALLER_HOST,
            SimObservation::CallerSettled(Err(QueryFinishError::Conflict(
                QueryCollectionError::DuplicateResponder
            )))
        )]
    );
}

#[test]
fn sim_query03_and_05_milestones_reorder_duplication_and_caller_deadline_vs_server_commit() {
    let mut sim = new_sim(vec![
        SimQueryConfig {
            hosting_epoch: None,
            commit_timing: CommitTiming::Immediate,
        },
        SimQueryConfig {
            hosting_epoch: Some(epoch(7)),
            commit_timing: CommitTiming::Deferred,
        },
    ]);
    let target = sim.endpoint(SERVER_A).unwrap().clone();

    // 1. Caller sends AcceptedAndCommitted command; server emits Accepted immediately and delays Commit.
    let sent = sim
        .advance(ScenarioInput::Local {
            host: CALLER_HOST,
            input: SimInput::StartCommand {
                target: target.clone(),
                method: "increment",
                permission: OperationPermission::Send,
                directive: QueryWireDirective::Command {
                    milestones: MilestoneMode::AcceptedAndCommitted,
                    duplicates: DuplicateResponderPolicy::FirstAuthoritative,
                    expected_epoch: CommandExpectedEpoch::Exact(epoch(7)),
                },
                limits: QueryLimits::standard(),
                authority_epoch: Some(epoch(7)),
                grant_expires_at: AuthorityTime(1_000),
                evidence_expires_at: AuthorityTime(1_000),
                controller: IssuerAuthority::Active { revision: 1 },
                deadline: Duration::from_secs(2),
            },
        })
        .unwrap();
    let req_pkt = enqueued_packets(&sent)[0];
    let server_events = sim
        .advance(ScenarioInput::Packet {
            id: req_pkt,
            action: PacketAction::Deliver,
        })
        .unwrap();
    let accepted_pkt = enqueued_packets(&server_events)[0];
    // Deliver Accepted to caller.
    sim.advance(ScenarioInput::Packet {
        id: accepted_pkt,
        action: PacketAction::Deliver,
    })
    .unwrap();
    // Caller deadline expires BEFORE server flushes Commit -> IncompleteStream(DeadlineExpired)!
    let timed_out = sim
        .advance(ScenarioInput::AdvanceMonotonic(Duration::from_secs(3)))
        .unwrap();
    let expected_responder = ResponderIdentity {
        host: ActorHost {
            node: target.node().clone(),
            runtime: target.session().clone(),
            generation: 0,
        },
        epoch: Some(epoch(7)),
    };
    assert_eq!(
        observations(&timed_out),
        vec![(
            CALLER_HOST,
            SimObservation::CallerSettled(Err(QueryFinishError::IncompleteStream {
                accepted: AcceptedMilestone {
                    responder: expected_responder.clone(),
                },
                termination: StreamTermination::DeadlineExpired,
            }))
        )]
    );
    // Server STILL commits independently of caller deadline (QUERY-05)!
    let committed = sim
        .advance(ScenarioInput::Local {
            host: SERVER_A,
            input: SimInput::FlushPendingCommit,
        })
        .unwrap();
    assert_eq!(
        observations(&committed),
        vec![(SERVER_A, SimObservation::ServerCommitted { value: 1 })]
    );

    assert_milestone_reorder(&mut sim, &target);
    assert_milestone_duplication(&mut sim, target);
    assert_clean_accepted_then_committed();
}

fn assert_milestone_reorder(sim: &mut BootedSim, target: &Endpoint) {
    // 2. Packet reorder (Committed arrives before Accepted) under RefuseConflict -> MilestoneOutOfOrder!
    let sent2 = sim
        .advance(ScenarioInput::Local {
            host: CALLER_HOST,
            input: SimInput::StartCommand {
                target: target.clone(),
                method: "increment",
                permission: OperationPermission::Send,
                directive: QueryWireDirective::Command {
                    milestones: MilestoneMode::AcceptedAndCommitted,
                    duplicates: DuplicateResponderPolicy::RefuseConflict,
                    expected_epoch: CommandExpectedEpoch::Exact(epoch(7)),
                },
                limits: QueryLimits::standard(),
                authority_epoch: Some(epoch(7)),
                grant_expires_at: AuthorityTime(1_000),
                evidence_expires_at: AuthorityTime(1_000),
                controller: IssuerAuthority::Active { revision: 1 },
                deadline: Duration::from_secs(10),
            },
        })
        .unwrap();
    let req2 = enqueued_packets(&sent2)[0];
    let acc2_events = sim
        .advance(ScenarioInput::Packet {
            id: req2,
            action: PacketAction::Deliver,
        })
        .unwrap();
    let acc2_pkt = enqueued_packets(&acc2_events)[0];
    let com2_events = sim
        .advance(ScenarioInput::Local {
            host: SERVER_A,
            input: SimInput::FlushPendingCommit,
        })
        .unwrap();
    let com2_pkt = enqueued_packets(&com2_events)[0];
    sim.advance(ScenarioInput::Packet {
        id: com2_pkt,
        action: PacketAction::Deliver,
    })
    .unwrap();
    let reordered = sim
        .advance(ScenarioInput::Packet {
            id: acc2_pkt,
            action: PacketAction::Deliver,
        })
        .unwrap();
    assert_eq!(
        observations(&reordered),
        vec![(
            CALLER_HOST,
            SimObservation::CallerSettled(Err(QueryFinishError::Conflict(
                QueryCollectionError::MilestoneOutOfOrder
            )))
        )]
    );
}

fn assert_milestone_duplication(sim: &mut BootedSim, target: Endpoint) {
    // 3. Packet duplication of Accepted -> DuplicateMilestone!
    let sent3 = sim
        .advance(ScenarioInput::Local {
            host: CALLER_HOST,
            input: SimInput::StartCommand {
                target,
                method: "increment",
                permission: OperationPermission::Send,
                directive: QueryWireDirective::Command {
                    milestones: MilestoneMode::AcceptedAndCommitted,
                    duplicates: DuplicateResponderPolicy::FirstAuthoritative,
                    expected_epoch: CommandExpectedEpoch::Exact(epoch(7)),
                },
                limits: QueryLimits::standard(),
                authority_epoch: Some(epoch(7)),
                grant_expires_at: AuthorityTime(1_000),
                evidence_expires_at: AuthorityTime(1_000),
                controller: IssuerAuthority::Active { revision: 1 },
                deadline: Duration::from_secs(20),
            },
        })
        .unwrap();
    let req3 = enqueued_packets(&sent3)[0];
    let acc3_events = sim
        .advance(ScenarioInput::Packet {
            id: req3,
            action: PacketAction::Deliver,
        })
        .unwrap();
    let acc3_pkt = enqueued_packets(&acc3_events)[0];
    let dup_events = sim
        .advance(ScenarioInput::Packet {
            id: acc3_pkt,
            action: PacketAction::Duplicate,
        })
        .unwrap();
    let acc3_dup = dup_events
        .iter()
        .find_map(|event| match event {
            ScenarioEvent::Duplicated { copy, .. } => Some(*copy),
            _ => None,
        })
        .unwrap();
    sim.advance(ScenarioInput::Packet {
        id: acc3_pkt,
        action: PacketAction::Deliver,
    })
    .unwrap();
    let dup_obs = sim
        .advance(ScenarioInput::Packet {
            id: acc3_dup,
            action: PacketAction::Deliver,
        })
        .unwrap();
    assert_eq!(
        observations(&dup_obs),
        vec![(
            CALLER_HOST,
            SimObservation::CallerSettled(Err(QueryFinishError::Conflict(
                QueryCollectionError::DuplicateMilestone
            )))
        )]
    );
}

fn assert_clean_accepted_then_committed() {
    // 4. Clean Accepted -> Committed delivers both without consolidation loss!
    let mut sim_clean = new_sim(vec![
        SimQueryConfig {
            hosting_epoch: None,
            commit_timing: CommitTiming::Immediate,
        },
        SimQueryConfig {
            hosting_epoch: Some(epoch(7)),
            commit_timing: CommitTiming::Immediate,
        },
    ]);
    let target_clean = sim_clean.endpoint(SERVER_A).unwrap().clone();
    let sent4 = sim_clean
        .advance(ScenarioInput::Local {
            host: CALLER_HOST,
            input: SimInput::StartCommand {
                target: target_clean.clone(),
                method: "increment",
                permission: OperationPermission::Send,
                directive: QueryWireDirective::Command {
                    milestones: MilestoneMode::AcceptedAndCommitted,
                    duplicates: DuplicateResponderPolicy::FirstAuthoritative,
                    expected_epoch: CommandExpectedEpoch::Exact(epoch(7)),
                },
                limits: QueryLimits::standard(),
                authority_epoch: Some(epoch(7)),
                grant_expires_at: AuthorityTime(1_000),
                evidence_expires_at: AuthorityTime(1_000),
                controller: IssuerAuthority::Active { revision: 1 },
                deadline: Duration::from_secs(5),
            },
        })
        .unwrap();
    let req4 = enqueued_packets(&sent4)[0];
    let replies4 = sim_clean
        .advance(ScenarioInput::Packet {
            id: req4,
            action: PacketAction::Deliver,
        })
        .unwrap();
    let pkts4 = enqueued_packets(&replies4);
    assert_eq!(pkts4.len(), 2);
    sim_clean
        .advance(ScenarioInput::Packet {
            id: pkts4[0],
            action: PacketAction::Deliver,
        })
        .unwrap();
    let settled4 = sim_clean
        .advance(ScenarioInput::Packet {
            id: pkts4[1],
            action: PacketAction::Deliver,
        })
        .unwrap();
    let clean_responder = ResponderIdentity {
        host: ActorHost {
            node: target_clean.node().clone(),
            runtime: target_clean.session().clone(),
            generation: 0,
        },
        epoch: Some(epoch(7)),
    };
    assert_eq!(
        observations(&settled4),
        vec![(
            CALLER_HOST,
            SimObservation::CallerSettled(Ok(CollectedQuery::Command(CollectedCommand {
                accepted: Some(AcceptedMilestone {
                    responder: clean_responder.clone(),
                }),
                responder: clean_responder,
                output: 1,
            })))
        )]
    );
}

#[test]
fn sim_query04_and_06_reply_flood_fan_out_bounds_and_responder_grant_refusals() {
    let mut sim = new_sim(vec![
        SimQueryConfig {
            hosting_epoch: None,
            commit_timing: CommitTiming::Immediate,
        },
        SimQueryConfig {
            hosting_epoch: Some(epoch(3)),
            commit_timing: CommitTiming::Immediate,
        },
    ]);
    let caller_ep = sim.endpoint(CALLER_HOST).unwrap().clone();
    let server_ep = sim.endpoint(SERVER_A).unwrap().clone();

    // 1. Reply flood exceeding max_replies_per_query = 2 aborts on 3rd raw reply.
    let small_limits = QueryLimits {
        max_concurrent_queries: nz(4),
        max_replies_per_query: nz(2),
        max_fan_out_responders: nz(2),
    };
    let sent = sim
        .advance(ScenarioInput::Local {
            host: CALLER_HOST,
            input: SimInput::StartCommand {
                target: server_ep.clone(),
                method: "increment",
                permission: OperationPermission::Send,
                directive: QueryWireDirective::Command {
                    milestones: MilestoneMode::FinalOnly,
                    duplicates: DuplicateResponderPolicy::FirstAuthoritative,
                    expected_epoch: CommandExpectedEpoch::Exact(epoch(3)),
                },
                limits: small_limits,
                authority_epoch: Some(epoch(3)),
                grant_expires_at: AuthorityTime(1_000),
                evidence_expires_at: AuthorityTime(1_000),
                controller: IssuerAuthority::Active { revision: 1 },
                deadline: Duration::from_secs(5),
            },
        })
        .unwrap();
    sim.advance(ScenarioInput::Packet {
        id: enqueued_packets(&sent)[0],
        action: PacketAction::Drop,
    })
    .unwrap();
    for attempt in 1..=3_u32 {
        let flood = sim
            .advance(ScenarioInput::Local {
                host: SERVER_A,
                input: SimInput::SendRawReply {
                    to: caller_ep.clone(),
                    protected: b"{not-json".to_vec(),
                },
            })
            .unwrap();
        let delivered = sim
            .advance(ScenarioInput::Packet {
                id: enqueued_packets(&flood)[0],
                action: PacketAction::Deliver,
            })
            .unwrap();
        if attempt < 3 {
            assert_eq!(observations(&delivered).len(), 0);
        } else {
            assert_eq!(
                observations(&delivered),
                vec![(
                    CALLER_HOST,
                    SimObservation::CallerSettled(Err(QueryFinishError::Conflict(
                        QueryCollectionError::ReplyLimitExceeded
                    )))
                )]
            );
        }
    }

    assert_responder_grant_refusals_and_fan_out_bounds(
        &mut sim,
        &caller_ep,
        &server_ep,
        small_limits,
    );
}

fn assert_responder_grant_refusals_and_fan_out_bounds(
    sim: &mut BootedSim,
    caller_ep: &Endpoint,
    server_ep: &Endpoint,
    small_limits: QueryLimits,
) {
    // 2. Expired evidence and revoked controller grant are rejected deterministically (QUERY-06).
    sim.advance(ScenarioInput::AdvanceAuthority(AuthorityTime(500)))
        .unwrap();
    for (controller, grant_exp, evidence_exp, expected_refusal) in [
        (
            IssuerAuthority::Revoked,
            AuthorityTime(1_000),
            AuthorityTime(1_000),
            ResponderGrantRefusal::UnauthorizedHost,
        ),
        (
            IssuerAuthority::Active { revision: 1 },
            AuthorityTime(500),
            AuthorityTime(1_000),
            ResponderGrantRefusal::GrantExpired,
        ),
        (
            IssuerAuthority::Active { revision: 1 },
            AuthorityTime(1_000),
            AuthorityTime(500),
            ResponderGrantRefusal::EvidenceExpired,
        ),
        (
            IssuerAuthority::Active { revision: 2 },
            AuthorityTime(1_000),
            AuthorityTime(1_000),
            ResponderGrantRefusal::StaleControllerRevision,
        ),
    ] {
        let req = sim
            .advance(ScenarioInput::Local {
                host: CALLER_HOST,
                input: SimInput::StartCommand {
                    target: server_ep.clone(),
                    method: "increment",
                    permission: OperationPermission::Send,
                    directive: QueryWireDirective::Command {
                        milestones: MilestoneMode::FinalOnly,
                        duplicates: DuplicateResponderPolicy::FirstAuthoritative,
                        expected_epoch: CommandExpectedEpoch::Exact(epoch(3)),
                    },
                    limits: QueryLimits::standard(),
                    authority_epoch: Some(epoch(3)),
                    grant_expires_at: grant_exp,
                    evidence_expires_at: evidence_exp,
                    controller,
                    deadline: Duration::from_secs(10),
                },
            })
            .unwrap();
        let reply_ev = sim
            .advance(ScenarioInput::Packet {
                id: enqueued_packets(&req)[0],
                action: PacketAction::Deliver,
            })
            .unwrap();
        sim.advance(ScenarioInput::Packet {
            id: enqueued_packets(&reply_ev)[0],
            action: PacketAction::Deliver,
        })
        .unwrap();
        let finished = sim
            .advance(ScenarioInput::Local {
                host: CALLER_HOST,
                input: SimInput::FinishClosed,
            })
            .unwrap();
        assert_eq!(
            observations(&finished),
            vec![(
                CALLER_HOST,
                SimObservation::CallerSettled(Err(QueryFinishError::NoVerifiedReply {
                    first_refusal: Some(expected_refusal),
                    termination: StreamTermination::Closed,
                    unverified_count: 1,
                }))
            )]
        );
    }

    assert_fan_out_collector_bounds(caller_ep, server_ep, small_limits);
}

fn assert_fan_out_collector_bounds(
    caller_ep: &Endpoint,
    server_ep: &Endpoint,
    small_limits: QueryLimits,
) {
    // 3. Cross-peer FanOutCollector distinguishes ResponderBoundReached vs Complete cleanly.
    let mut fan_out =
        FanOutCollector::new(ReadConsolidation::LatestByResponder, nz(2), small_limits);
    let r1 = ResponderReply {
        responder: ResponderIdentity {
            host: ActorHost {
                node: caller_ep.node().clone(),
                runtime: caller_ep.session().clone(),
                generation: 0,
            },
            epoch: Some(epoch(1)),
        },
        output: 10_u64,
    };
    let r2 = ResponderReply {
        responder: ResponderIdentity {
            host: ActorHost {
                node: server_ep.node().clone(),
                runtime: server_ep.session().clone(),
                generation: 0,
            },
            epoch: Some(epoch(2)),
        },
        output: 20_u64,
    };
    assert_eq!(
        fan_out.ingest(PeerFanOutOutcome::Replied(vec![r1]), 2),
        FanOutDecision::Continue
    );
    assert_eq!(
        fan_out.ingest(PeerFanOutOutcome::Replied(vec![r2]), 1),
        FanOutDecision::SettleNow
    );
    let settled = fan_out.finish(StreamTermination::Closed);
    assert_eq!(settled.replies.len(), 2);
    assert_eq!(
        settled.completeness,
        CollectionCompleteness::ResponderBoundReached
    );
}
