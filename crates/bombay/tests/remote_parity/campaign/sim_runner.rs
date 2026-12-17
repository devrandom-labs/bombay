//! Deterministic [`ClusterSimulator`] backend for the `C-01..C-10` campaign suite.
//!
//! Reuses [`SimActorSlot`] (real [`bombay_engine::Driver`]), [`SimulatedMeshIdentity`],
//! [`ReplayWindow`], [`RequestSequence`], wire `envelope`, and
//! [`check_compatibility`] over [`NodeAdvertisement`] with zero Tokio runtime.

use core::convert::Infallible;
use core::num::NonZeroU64;
use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::auth::{ReplayWindow, RequestSequence};
use crate::ports::identity::{
    ActorHost, AdvertisedProtocol, AdvertisementEndpoint, AdvertisementLimits,
    AdvertisementRouteInput, AdvertisementVersion, AuthorityTime, CallerSession,
    CompatibilityRequirement, DiscoveryEpoch, EvidenceClaims, ForwardingSupport, NodeAdvertisement,
    NodeAdvertisementInput, Operation, OperationPermission, PrincipalAid, ProofSubject,
    ProtectionInput, RequestBinding, RequestScope, ScopedActorId, TenantId, VerificationContext,
    VerificationInput, check_compatibility,
};
use crate::ports::transport::{Datagram, Endpoint, Handoff, TransportPort};
use crate::remote::{MeshIdentity, RemoteCallError, RemoteRefusal};
use crate::remote_adapter::envelope;
use crate::sim::{
    ClusterSimulator, HostId, HostInput, HostStep, LinkState, PacketAction, PacketId,
    ScenarioEvent, ScenarioInput, SimHost,
};
use crate::testing::SimulatedMeshIdentity;

use super::super::sim_runner::{
    CALL_DEADLINE, FORGED_SECRET, GateState, PACKET_LIMIT, PRIMARY_PROTOCOL, QueuedRequest,
    REPLAY_CAPACITY, SECRET, SimActorCommand, SimActorSlot, actor_name, operation_name,
    poll_immediate, protocol_name, sim_deployment, sim_network,
};
use super::fault::{Fault, FaultPlan, HEAL_ALL_STEP, Peer, PlacedFault, SkeletonStep};
use super::law::{
    AppliedEffect, Attempt, AttemptOrigin, Barrier, CallId, CallerOutcome, CampaignMethod,
    CampaignTranscript, ExercisedFault, ExpectedEpochSpec, FaultEvidence, HostRefusal,
    PreSendRefusal, Refusal, TimelineEvent, TimelineEventKind, classify_remote_call,
};
use super::{CampaignCase, CampaignRunner, CampaignSeed, PeerGeneration, Substrate};

const CALLER_HOST_ID: HostId = HostId::new(0);
const PRIMARY_HOST_ID: HostId = HostId::new(1);
const ABSENT_PROTOCOL: &str = "AbsentActor";
const DEFAULT_DISCOVERY_TTL_MS: NonZeroU64 =
    NonZeroU64::new(60_000).expect("positive discovery ttl");

/// Deterministic simulator implementation of [`CampaignRunner`].
pub(super) struct CampaignSimRunner;

impl CampaignRunner for CampaignSimRunner {
    fn run(&self, seed: CampaignSeed, plan: &FaultPlan) -> CampaignTranscript {
        match seed.case {
            CampaignCase::InvalidIdentityAndAbsentActorFlood => run_c10_sim(seed, plan),
            other => {
                panic!(
                    "CampaignSimRunner does not yet implement {other:?} in Step 1a (lands in Steps 1b-5)"
                )
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
struct WireCallArgs {
    call_id: u32,
    delta: u64,
}

#[derive(Clone, Debug)]
struct CampaignHostConfig {
    peer: Peer,
}

#[derive(Clone, Debug)]
struct SimCallRequest {
    call: CallId,
    target_peer: Peer,
    target_endpoint: Endpoint,
    target_advertisement: NodeAdvertisement,
    expected_epoch: ExpectedEpochSpec,
    method: CampaignMethod,
    origin: AttemptOrigin,
}

#[derive(Debug)]
enum CampaignHostInput {
    SendCall(SimCallRequest),
}

#[derive(Debug)]
enum CampaignHostObservation {
    AttemptSettled(Attempt),
    EffectApplied(AppliedEffect),
    HostRefused(Refusal),
    StaleOrReplayDropped,
}

struct PendingSimCall {
    call: CallId,
    target: Peer,
    expected_epoch: ExpectedEpochSpec,
    method: CampaignMethod,
    origin: AttemptOrigin,
    binding: RequestBinding,
    deadline: Duration,
}

struct CampaignSimHost {
    peer: Peer,
    endpoint: Endpoint,
    session_number: u64,
    now: Duration,
    identity: SimulatedMeshIdentity,
    forged_identity: SimulatedMeshIdentity,
    sequence: RequestSequence,
    replay: ReplayWindow,
    primary: SimActorSlot,
    outstanding: BTreeMap<u64, PendingSimCall>,
}

fn parse_session_generation(endpoint: &Endpoint) -> u64 {
    endpoint
        .session()
        .as_str()
        .rsplit('-')
        .next()
        .and_then(|suffix| suffix.parse::<u64>().ok())
        .unwrap_or(1)
}

fn host_advertisement(endpoint: &Endpoint, generation: u8) -> NodeAdvertisement {
    let ep_name = format!(
        "bombay/v1/{}/{}",
        sim_deployment().as_str(),
        endpoint.node()
    );
    let advertised_ep =
        AdvertisementEndpoint::try_from(Box::<str>::from(ep_name)).expect("valid sim endpoint");
    NodeAdvertisement::new(
        NodeAdvertisementInput {
            deployment: sim_deployment(),
            tenant: TenantId::default(),
            node: endpoint.node().clone(),
            runtime: endpoint.session().clone(),
            version: AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: u64::from(generation),
            },
            wire_version: NonZeroU64::MIN,
            route: AdvertisementRouteInput::Direct {
                endpoints: vec![advertised_ep],
                protocols: vec![AdvertisedProtocol {
                    protocol: protocol_name(PRIMARY_PROTOCOL),
                    schema_version: NonZeroU64::MIN,
                }],
                forwarding: ForwardingSupport::Disabled,
            },
            ttl_millis: DEFAULT_DISCOVERY_TTL_MS,
            expires_at: AuthorityTime(u64::MAX / 2),
        },
        AdvertisementLimits::standard(),
    )
    .expect("valid SIM host advertisement")
}

impl CampaignSimHost {
    fn build_binding(&mut self, req: &SimCallRequest) -> RequestBinding {
        let sequence = self
            .sequence
            .issue()
            .expect("simulator sequence never exhausts");
        let op_name = match req.method {
            CampaignMethod::Increment(_) | CampaignMethod::DurableIncrement(_) => "increment",
            CampaignMethod::Read => "value",
        };
        RequestBinding {
            caller: CallerSession {
                principal: PrincipalAid::from(self.endpoint.node().clone()),
                runtime: self.endpoint.session().clone(),
            },
            deployment: sim_deployment(),
            scope: RequestScope {
                tenant: TenantId::default(),
                actor: ScopedActorId {
                    controller: PrincipalAid::from(req.target_endpoint.node().clone()),
                    name: actor_name(PRIMARY_PROTOCOL),
                },
                protocol: protocol_name(PRIMARY_PROTOCOL),
                operation: Operation {
                    name: operation_name(op_name),
                    permission: OperationPermission::Send,
                },
            },
            target: ActorHost {
                node: req.target_endpoint.node().clone(),
                runtime: req.target_endpoint.session().clone(),
                generation: 0,
            },
            sequence,
            grant_issuer: PrincipalAid::from(req.target_endpoint.node().clone()),
            authority_revision: 0,
            forwarding: None,
        }
    }

    fn send_call(
        &mut self,
        req: &SimCallRequest,
        step: &mut HostStep<'_, CampaignHostObservation>,
    ) {
        let required_protocol = match req.origin {
            AttemptOrigin::AbsentActor => protocol_name(ABSENT_PROTOCOL),
            AttemptOrigin::Authorized | AttemptOrigin::ForgedIdentity => {
                protocol_name(PRIMARY_PROTOCOL)
            }
        };
        let deployment = sim_deployment();
        let tenant = TenantId::default();
        let requirement = CompatibilityRequirement {
            deployment: &deployment,
            tenant: &tenant,
            wire_version: NonZeroU64::MIN,
            protocol: &required_protocol,
            schema_version: NonZeroU64::MIN,
        };
        if let Err(compat) = check_compatibility(&req.target_advertisement, &requirement) {
            let outcome = classify_remote_call::<Infallible>(Err(RemoteCallError::Refused(
                RemoteRefusal::Incompatible(compat),
            )));
            step.observe(CampaignHostObservation::AttemptSettled(Attempt {
                call: req.call,
                target: req.target_peer,
                expected_epoch: req.expected_epoch,
                method: req.method,
                origin: req.origin,
                outcome,
            }));
            return;
        }

        let binding = self.build_binding(req);
        let wire_args = WireCallArgs {
            call_id: req.call.0,
            delta: req.method.mutation_delta().unwrap_or(0),
        };
        let args = serde_json::to_value(wire_args).expect("encode wire call args");
        let protected = envelope::encode_request(&binding, &args).expect("encode request");
        let signer = match req.origin {
            AttemptOrigin::ForgedIdentity => &self.forged_identity,
            AttemptOrigin::Authorized | AttemptOrigin::AbsentActor => &self.identity,
        };
        let proof = poll_immediate(signer.protect(ProtectionInput {
            protected: &protected,
            subject: ProofSubject::Request(&binding),
        }))
        .expect("protect request");
        let datagram = Datagram::new(Arc::from(protected), Arc::from(proof));

        match step.try_send(&req.target_endpoint, datagram) {
            Handoff::Enqueued | Handoff::Uncertain { .. } => {
                self.outstanding.insert(
                    binding.sequence,
                    PendingSimCall {
                        call: req.call,
                        target: req.target_peer,
                        expected_epoch: req.expected_epoch,
                        method: req.method,
                        origin: req.origin,
                        binding,
                        deadline: self.now + CALL_DEADLINE,
                    },
                );
            }
            Handoff::Refused { .. } => {
                step.observe(CampaignHostObservation::AttemptSettled(Attempt {
                    call: req.call,
                    target: req.target_peer,
                    expected_epoch: req.expected_epoch,
                    method: req.method,
                    origin: req.origin,
                    outcome: CallerOutcome::RefusedPreSend(PreSendRefusal::Transport),
                }));
            }
        }
    }

    fn send_reply(
        &self,
        to: &Endpoint,
        binding: &RequestBinding,
        value: u64,
        step: &mut HostStep<'_, CampaignHostObservation>,
    ) {
        let output = Value::from(value);
        let protected = envelope::encode_reply(binding, &output).expect("encode reply");
        let proof = poll_immediate(self.identity.protect(ProtectionInput {
            protected: &protected,
            subject: ProofSubject::Reply(binding),
        }))
        .expect("protect reply");
        let _handoff = step.try_send(to, Datagram::new(Arc::from(protected), Arc::from(proof)));
    }

    fn try_settle_outstanding(
        &mut self,
        datagram: &Datagram,
        step: &mut HostStep<'_, CampaignHostObservation>,
    ) -> bool {
        if self.outstanding.is_empty() {
            return false;
        }
        let matched = self.outstanding.iter().find_map(|(seq, pending)| {
            let verified = poll_immediate(self.identity.verify(VerificationInput {
                protected: datagram.protected(),
                proof: datagram.proof(),
                context: VerificationContext::Expected(ProofSubject::Reply(&pending.binding)),
            }))
            .ok()?;
            if verified.request_binding() != Some(&pending.binding) {
                return None;
            }
            let value: u64 = envelope::decode_reply(datagram.protected(), &pending.binding).ok()?;
            Some((*seq, value))
        });
        if let Some((sequence, value)) = matched {
            let pending = self
                .outstanding
                .remove(&sequence)
                .expect("matched sequence must exist");
            step.observe(CampaignHostObservation::AttemptSettled(Attempt {
                call: pending.call,
                target: pending.target,
                expected_epoch: pending.expected_epoch,
                method: pending.method,
                origin: pending.origin,
                outcome: CallerOutcome::Completed(value),
            }));
            return true;
        }
        false
    }

    fn handle_inbound_packet(
        &mut self,
        from: &Endpoint,
        datagram: &Datagram,
        step: &mut HostStep<'_, CampaignHostObservation>,
    ) {
        if self.try_settle_outstanding(datagram, step) {
            return;
        }
        let Ok(decoded) = envelope::decode_request(datagram.protected()) else {
            step.observe(CampaignHostObservation::StaleOrReplayDropped);
            return;
        };
        let Ok(wire_args) = serde_json::from_value::<WireCallArgs>(decoded.arguments) else {
            step.observe(CampaignHostObservation::StaleOrReplayDropped);
            return;
        };
        let binding = decoded.binding;
        if binding.deployment != sim_deployment()
            || binding.target.node != *self.endpoint.node()
            || binding.target.runtime != *self.endpoint.session()
            || binding.target.generation != 0
        {
            step.observe(CampaignHostObservation::StaleOrReplayDropped);
            return;
        }
        let deployment = sim_deployment();
        let verified: Result<Arc<EvidenceClaims>, _> =
            poll_immediate(self.identity.verify(VerificationInput {
                protected: datagram.protected(),
                proof: datagram.proof(),
                context: VerificationContext::InboundRequest {
                    deployment: &deployment,
                },
            }));
        let Ok(claims) = verified else {
            step.observe(CampaignHostObservation::HostRefused(Refusal {
                call: CallId(wire_args.call_id),
                observer: self.peer,
                kind: HostRefusal::Unverified,
            }));
            return;
        };
        if claims.request_binding() != Some(&binding) {
            step.observe(CampaignHostObservation::HostRefused(Refusal {
                call: CallId(wire_args.call_id),
                observer: self.peer,
                kind: HostRefusal::Unverified,
            }));
            return;
        }
        if self
            .replay
            .inspect(&binding.caller, binding.sequence)
            .is_err()
            || self
                .replay
                .reserve(&binding.caller, binding.sequence)
                .is_err()
        {
            step.observe(CampaignHostObservation::StaleOrReplayDropped);
            return;
        }
        let command = if binding.scope.operation.name.as_str() == "increment" {
            SimActorCommand::Increment(wire_args.delta)
        } else {
            SimActorCommand::ReadValue
        };
        let request = QueuedRequest {
            from: from.clone(),
            binding,
            command,
        };
        if let Some((reply_to, reply_binding, value)) = self.primary.admit(request) {
            if matches!(command, SimActorCommand::Increment(_)) {
                step.observe(CampaignHostObservation::EffectApplied(AppliedEffect {
                    call: CallId(wire_args.call_id),
                    writer: self.peer,
                    session: self.session_number,
                    epoch: 0,
                    value,
                }));
            }
            self.send_reply(&reply_to, &reply_binding, value, step);
        }
    }

    fn expire_timeouts(&mut self, now: Duration, step: &mut HostStep<'_, CampaignHostObservation>) {
        self.now = now;
        let expired: Vec<u64> = self
            .outstanding
            .iter()
            .filter(|(_, pending)| pending.deadline <= now)
            .map(|(seq, _)| *seq)
            .collect();
        for sequence in expired {
            let pending = self
                .outstanding
                .remove(&sequence)
                .expect("expired sequence must exist");
            step.observe(CampaignHostObservation::AttemptSettled(Attempt {
                call: pending.call,
                target: pending.target,
                expected_epoch: pending.expected_epoch,
                method: pending.method,
                origin: pending.origin,
                outcome: CallerOutcome::Uncertain,
            }));
        }
    }
}

impl SimHost for CampaignSimHost {
    type Config = CampaignHostConfig;
    type Input = CampaignHostInput;
    type Observation = CampaignHostObservation;
    type StartupError = Infallible;

    fn boot(config: &Self::Config, endpoint: &Endpoint, now: Duration) -> Result<Self, Infallible> {
        let identity = SimulatedMeshIdentity::new(
            endpoint.node().clone(),
            sim_deployment(),
            sim_network(),
            SECRET,
        );
        let forged_identity = SimulatedMeshIdentity::new(
            endpoint.node().clone(),
            sim_deployment(),
            sim_network(),
            FORGED_SECRET,
        );
        Ok(Self {
            peer: config.peer,
            endpoint: endpoint.clone(),
            session_number: parse_session_generation(endpoint),
            now,
            identity,
            forged_identity,
            sequence: RequestSequence::default(),
            replay: ReplayWindow::new(REPLAY_CAPACITY),
            primary: SimActorSlot::boot(16, GateState::Open),
            outstanding: BTreeMap::new(),
        })
    }

    fn advance(
        &mut self,
        input: HostInput<Self::Input>,
        step: &mut HostStep<'_, Self::Observation>,
    ) {
        match input {
            HostInput::Local(CampaignHostInput::SendCall(req)) => self.send_call(&req, step),
            HostInput::Packet { from, datagram } => {
                self.handle_inbound_packet(&from, &datagram, step);
            }
            HostInput::Tick(now) => self.expire_timeouts(now, step),
        }
    }
}

fn peer_host_id(peer: Peer) -> HostId {
    match peer {
        Peer::Caller => CALLER_HOST_ID,
        Peer::Host => PRIMARY_HOST_ID,
        Peer::Standby | Peer::Authority => {
            panic!("2-peer SIM cluster has no HostId for {peer:?}")
        }
    }
}

fn start_sim_host(sim: &mut ClusterSimulator<CampaignSimHost>, host: HostId) -> Endpoint {
    let events = sim
        .advance(ScenarioInput::Start(host))
        .expect("SIM host starts");
    for event in events {
        if let ScenarioEvent::Started { endpoint, .. } = event {
            return endpoint;
        }
    }
    panic!("Start must emit Started event")
}

struct TwoPeerSimCluster {
    sim: ClusterSimulator<CampaignSimHost>,
    now: Duration,
    endpoints: BTreeMap<Peer, Endpoint>,
    generations: BTreeMap<Peer, u8>,
    host_adv: NodeAdvertisement,
    next_call_id: u32,
    barrier: u32,
    attempts: Vec<Attempt>,
    timeline: Vec<TimelineEvent>,
    refusals: Vec<Refusal>,
    exercised_plan: Vec<ExercisedFault>,
}

impl TwoPeerSimCluster {
    fn boot() -> Self {
        let mut sim = ClusterSimulator::new(
            vec![
                CampaignHostConfig { peer: Peer::Caller },
                CampaignHostConfig { peer: Peer::Host },
            ],
            PACKET_LIMIT,
        )
        .expect("2-peer SIM boots");
        let caller_ep = start_sim_host(&mut sim, CALLER_HOST_ID);
        let host_ep = start_sim_host(&mut sim, PRIMARY_HOST_ID);
        let host_adv = host_advertisement(&host_ep, 1);

        let mut endpoints = BTreeMap::new();
        endpoints.insert(Peer::Caller, caller_ep);
        endpoints.insert(Peer::Host, host_ep);

        let mut generations = BTreeMap::new();
        generations.insert(Peer::Caller, 1);
        generations.insert(Peer::Host, 1);

        Self {
            sim,
            now: Duration::ZERO,
            endpoints,
            generations,
            host_adv,
            next_call_id: 1,
            barrier: 0,
            attempts: Vec::new(),
            timeline: Vec::new(),
            refusals: Vec::new(),
            exercised_plan: Vec::new(),
        }
    }

    fn alloc_call_id(&mut self) -> CallId {
        let id = CallId(self.next_call_id);
        self.next_call_id = self.next_call_id.checked_add(1).expect("call id fits");
        id
    }

    fn record_events(&mut self, events: &[ScenarioEvent<CampaignHostObservation>]) {
        for event in events {
            let ScenarioEvent::Observed { observation, .. } = event else {
                continue;
            };
            match *observation {
                CampaignHostObservation::AttemptSettled(attempt) => {
                    self.attempts.push(attempt);
                }
                CampaignHostObservation::EffectApplied(effect) => {
                    self.timeline.push(TimelineEvent {
                        barrier: Barrier(self.barrier),
                        kind: TimelineEventKind::EffectApplied(effect),
                    });
                }
                CampaignHostObservation::HostRefused(refusal) => {
                    self.refusals.push(refusal);
                }
                CampaignHostObservation::StaleOrReplayDropped => {}
            }
        }
    }

    fn submit_call(&mut self, origin: AttemptOrigin, delta: u64) -> Vec<PacketId> {
        let call = self.alloc_call_id();
        let host_ep = self
            .endpoints
            .get(&Peer::Host)
            .expect("host endpoint")
            .clone();
        let req = SimCallRequest {
            call,
            target_peer: Peer::Host,
            target_endpoint: host_ep,
            target_advertisement: self.host_adv.clone(),
            expected_epoch: ExpectedEpochSpec::Any,
            method: CampaignMethod::Increment(delta),
            origin,
        };
        let events = self
            .sim
            .advance(ScenarioInput::Local {
                host: CALLER_HOST_ID,
                input: CampaignHostInput::SendCall(req),
            })
            .expect("caller accepts SendCall");
        self.record_events(&events);
        events
            .into_iter()
            .filter_map(|event| match event {
                ScenarioEvent::Enqueued { packet, .. } => Some(packet),
                _ => None,
            })
            .collect()
    }

    fn deliver_all_due(&mut self) {
        loop {
            let pending: Vec<PacketId> = self.sim.pending().collect();
            if pending.is_empty() {
                break;
            }
            for id in pending {
                let events = self
                    .sim
                    .advance(ScenarioInput::Packet {
                        id,
                        action: PacketAction::Deliver,
                    })
                    .expect("deliver pending packet");
                self.record_events(&events);
            }
        }
    }

    fn advance_past_deadline(&mut self) {
        self.now += CALL_DEADLINE + Duration::from_secs(1);
        let events = self
            .sim
            .advance(ScenarioInput::AdvanceMonotonic(self.now))
            .expect("monotonic clock advances");
        self.record_events(&events);
    }

    fn call_and_settle(&mut self, origin: AttemptOrigin, delta: u64) -> Attempt {
        let before = self.attempts.len();
        let _packets = self.submit_call(origin, delta);
        self.deliver_all_due();
        if self.attempts.len() == before {
            self.advance_past_deadline();
        }
        assert_eq!(
            self.attempts.len(),
            before + 1,
            "single call must settle exactly once"
        );
        self.attempts[before]
    }

    fn set_link(&mut self, from: Peer, to: Peer, state: LinkState) {
        let events = self
            .sim
            .advance(ScenarioInput::SetLink {
                from: peer_host_id(from),
                to: peer_host_id(to),
                state,
            })
            .expect("toggle link state");
        self.record_events(&events);
    }

    fn restart_peer(&mut self, peer: Peer) -> PeerGeneration {
        let host_id = peer_host_id(peer);
        let crashed = self
            .sim
            .advance(ScenarioInput::Crash(host_id))
            .expect("crash peer");
        self.record_events(&crashed);
        let new_ep = start_sim_host(&mut self.sim, host_id);
        self.record_reboot(peer, new_ep)
    }

    fn execute_fault(&mut self, placed: PlacedFault, delta: u64) {
        self.barrier = self.barrier.checked_add(1).expect("barrier fits");
        let evidence = match placed.fault {
            Fault::Partition(pair) => {
                self.set_link(pair.left(), pair.right(), LinkState::Partitioned);
                self.set_link(pair.right(), pair.left(), LinkState::Partitioned);
                FaultEvidence::SimLinkToggled { links: 2 }
            }
            Fault::Cut(link) => {
                self.set_link(link.from(), link.to(), LinkState::Partitioned);
                FaultEvidence::SimLinkToggled { links: 1 }
            }
            Fault::Heal(pair) => {
                self.set_link(pair.left(), pair.right(), LinkState::Connected);
                self.set_link(pair.right(), pair.left(), LinkState::Connected);
                FaultEvidence::SimLinkToggled { links: 2 }
            }
            Fault::HealAll => {
                self.set_link(Peer::Caller, Peer::Host, LinkState::Connected);
                self.set_link(Peer::Host, Peer::Caller, LinkState::Connected);
                FaultEvidence::SimLinkToggled { links: 2 }
            }
            Fault::Restart(peer) => {
                let in_flight = if peer == Peer::Host {
                    let before = self.attempts.len();
                    let _packets = self.submit_call(AttemptOrigin::Authorized, delta);
                    Some(before)
                } else {
                    None
                };
                let restarted = self.restart_peer(peer);
                if let Some(before) = in_flight {
                    self.deliver_all_due();
                    if self.attempts.len() == before {
                        self.advance_past_deadline();
                    }
                }
                FaultEvidence::SimCrashed {
                    peers: vec![restarted],
                }
            }
            Fault::SimultaneousRestart(pair) => {
                let left_id = peer_host_id(pair.left());
                let right_id = peer_host_id(pair.right());
                let c1 = self
                    .sim
                    .advance(ScenarioInput::Crash(left_id))
                    .expect("crash left");
                let c2 = self
                    .sim
                    .advance(ScenarioInput::Crash(right_id))
                    .expect("crash right");
                self.record_events(&c1);
                self.record_events(&c2);
                let left_ep = start_sim_host(&mut self.sim, left_id);
                let right_ep = start_sim_host(&mut self.sim, right_id);
                let left_gen = self.record_reboot(pair.left(), left_ep);
                let right_gen = self.record_reboot(pair.right(), right_ep);
                FaultEvidence::SimCrashed {
                    peers: vec![left_gen, right_gen],
                }
            }
            Fault::DelayNext { seconds } => self.execute_delay_fault(seconds.get(), delta),
            Fault::DuplicateNext => self.execute_duplicate_fault(delta),
            Fault::LoseNextReceipt(link) => {
                let _events = self
                    .sim
                    .advance(ScenarioInput::LoseNextReceipt {
                        from: peer_host_id(link.from()),
                        to: peer_host_id(link.to()),
                    })
                    .expect("arm LoseNextReceipt");
                let _attempt = self.call_and_settle(AttemptOrigin::Authorized, delta);
                FaultEvidence::SimPacketFault { packets: 1 }
            }
        };
        self.exercised_plan.push(ExercisedFault {
            planned: placed,
            evidence,
        });
    }

    fn record_reboot(&mut self, peer: Peer, endpoint: Endpoint) -> PeerGeneration {
        let gen_entry = self.generations.entry(peer).or_insert(1);
        *gen_entry = gen_entry.checked_add(1).expect("generation fits in u8");
        let generation = *gen_entry;
        if peer == Peer::Host {
            self.host_adv = host_advertisement(&endpoint, generation);
        }
        self.endpoints.insert(peer, endpoint);
        PeerGeneration {
            peer,
            generation,
            pid: 0,
        }
    }

    fn execute_delay_fault(&mut self, seconds: u8, delta: u64) -> FaultEvidence {
        let before = self.attempts.len();
        let packets = self.submit_call(AttemptOrigin::Authorized, delta);
        let packet_id = *packets.first().expect("authorized call enqueues a request");
        let until = self.now + Duration::from_secs(u64::from(seconds));
        let delayed = self
            .sim
            .advance(ScenarioInput::Packet {
                id: packet_id,
                action: PacketAction::Delay { until },
            })
            .expect("delay packet");
        self.record_events(&delayed);
        self.now = until;
        let ticked = self
            .sim
            .advance(ScenarioInput::AdvanceMonotonic(self.now))
            .expect("advance to delayed delivery time");
        self.record_events(&ticked);
        self.deliver_all_due();
        if self.attempts.len() == before {
            self.advance_past_deadline();
        }
        FaultEvidence::SimPacketFault { packets: 1 }
    }

    fn execute_duplicate_fault(&mut self, delta: u64) -> FaultEvidence {
        let before = self.attempts.len();
        let packets = self.submit_call(AttemptOrigin::Authorized, delta);
        let packet_id = *packets.first().expect("authorized call enqueues a request");
        let duplicated = self
            .sim
            .advance(ScenarioInput::Packet {
                id: packet_id,
                action: PacketAction::Duplicate,
            })
            .expect("duplicate packet");
        self.record_events(&duplicated);
        self.deliver_all_due();
        if self.attempts.len() == before {
            self.advance_past_deadline();
        }
        FaultEvidence::SimPacketFault { packets: 1 }
    }

    fn run_c10_flood_burst(&mut self, delta: u64) {
        let _forged = self.call_and_settle(AttemptOrigin::ForgedIdentity, delta);
        let _absent = self.call_and_settle(AttemptOrigin::AbsentActor, delta);
        let _authorized = self.call_and_settle(AttemptOrigin::Authorized, delta);
    }
}

fn step_delta(seed: CampaignSeed, step_index: u8) -> u64 {
    1 + (seed.value.wrapping_add(u64::from(step_index)) % 5)
}

fn run_c10_sim(seed: CampaignSeed, plan: &FaultPlan) -> CampaignTranscript {
    let mut cluster = TwoPeerSimCluster::boot();

    // Baseline connected flood guarantees ForgedIdentity reaches Host (HostRefusal::Unverified)
    // and AbsentActor fails discovery pre-send (PreSendRefusal::Incompatible).
    cluster.run_c10_flood_burst(step_delta(seed, 0));

    let mut next_fault = 0_usize;
    let faults = plan.faults();
    for step_idx in 0..HEAL_ALL_STEP.0 {
        while next_fault < faults.len() && faults[next_fault].at == SkeletonStep(step_idx) {
            let delta = step_delta(seed, step_idx.wrapping_add(1));
            cluster.execute_fault(faults[next_fault], delta);
            next_fault += 1;
        }
        let burst_delta = step_delta(seed, step_idx.wrapping_add(2));
        cluster.run_c10_flood_burst(burst_delta);
    }

    // Execute the trailing HealAll (and any remaining scheduled faults).
    while next_fault < faults.len() {
        let delta = step_delta(seed, HEAL_ALL_STEP.0);
        cluster.execute_fault(faults[next_fault], delta);
        next_fault += 1;
    }

    // Fresh post-heal recovery probe (stored in recovery_probe, disjoint from attempts).
    cluster.barrier = cluster.barrier.checked_add(1).expect("barrier fits");
    let probe_delta = 1 + (seed.value % 7);
    let recovery_probe = cluster.call_and_settle(AttemptOrigin::Authorized, probe_delta);
    let popped = cluster.attempts.pop().expect("recovery probe settled");
    assert_eq!(popped, recovery_probe);

    CampaignTranscript {
        seed,
        substrate: Substrate::DeterministicSim,
        attempts: cluster.attempts,
        timeline: cluster.timeline,
        refusals: cluster.refusals,
        durable_after_recovery: Vec::new(),
        wakes: Vec::new(),
        exercised_plan: cluster.exercised_plan,
        sim_only_skipped: Vec::new(),
        recovery_probe,
    }
}
