//! Deterministic [`ClusterSimulator`] backend for the `C-01..C-10` campaign suite.
//!
//! Directly reuses [`ParitySimHost`] (`SimActorSlot`/`bombay_engine::Driver`,
//! [`SimulatedMeshIdentity`], [`ReplayWindow`], [`RequestSequence`], wire `envelope`,
//! and [`check_compatibility`] over [`NodeAdvertisement`]) with zero Tokio runtime.

use core::convert::Infallible;
use core::num::NonZeroU64;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};

use crate::ports::identity::{
    AdvertisedProtocol, AdvertisementEndpoint, AdvertisementLimits, AdvertisementRouteInput,
    AdvertisementVersion, AuthorityTime, CompatibilityRefusal, DiscoveryEpoch, ForwardingSupport,
    NodeAdvertisement, NodeAdvertisementInput, RuntimeSessionId, TenantId,
};
use crate::ports::transport::Endpoint;
use crate::remote::{RemoteCallError, RemoteRefusal};
use crate::sim::{
    ClusterSimulator, DropReason, HostId, LinkState, PacketAction, PacketId, ScenarioEvent,
    ScenarioInput,
};

use super::super::scenario::CallSettlement;
use super::super::sim_runner::{
    CALL_DEADLINE, CallMethod, CallTargetActor, CallerGrantState, CompatibilityProbe,
    OutboundCallSpec, PACKET_LIMIT, PRIMARY_PROTOCOL, ParitySimConfig, ParitySimHost,
    ParitySimInput, ParitySimObservation, ProofAuthenticity, ReplayEnforcement, protocol_name,
    sim_deployment, start_host,
};
use super::fault::{
    DirectedLink, Fault, FaultPlan, HEAL_ALL_STEP, Peer, PlacedFault, SkeletonStep,
};
use super::law::{
    AppliedEffect, Attempt, AttemptOrigin, Barrier, CallId, CallerOutcome, CampaignMethod,
    CampaignTranscript, ExercisedFault, ExpectedEpochSpec, FaultEvidence, HostRefusal, Refusal,
    TimelineEvent, TimelineEventKind, classify_remote_call,
};
use super::{CampaignCase, CampaignRunner, CampaignSeed, PeerGeneration, Substrate};

const CALLER_HOST_ID: HostId = HostId::new(0);
const PRIMARY_HOST_ID: HostId = HostId::new(1);
const ABSENT_PROTOCOL: &str = "AbsentActor";
const DEFAULT_DISCOVERY_TTL_MS: NonZeroU64 =
    NonZeroU64::new(60_000).expect("positive discovery ttl");
const VERSION_V1: NonZeroU64 = NonZeroU64::MIN;
const VERSION_V2: NonZeroU64 = NonZeroU64::new(2).expect("nonzero version 2");
const C04_DEFERRED_HORIZON: Duration = Duration::from_secs(600);

/// Returns whether [`CampaignSimRunner`] implements `case` in the current step.
#[must_use]
pub(super) const fn supports_case(case: CampaignCase) -> bool {
    matches!(
        case,
        CampaignCase::RevocationDuringSaturatedWait
            | CampaignCase::ShutdownDuringPendingRemoteAndDurable
            | CampaignCase::RollingVersionSkew
            | CampaignCase::InvalidIdentityAndAbsentActorFlood
    )
}

/// Deterministic simulator implementation of [`CampaignRunner`].
pub(super) struct CampaignSimRunner;

impl CampaignRunner for CampaignSimRunner {
    fn run(&self, seed: CampaignSeed, plan: &FaultPlan) -> CampaignTranscript {
        match seed.case {
            CampaignCase::RevocationDuringSaturatedWait => run_c03_sim(seed, plan),
            CampaignCase::ShutdownDuringPendingRemoteAndDurable => {
                run_c04_sim(seed, plan, ReplayEnforcement::Enforced).transcript
            }
            CampaignCase::RollingVersionSkew => run_c08_sim(seed, plan).transcript,
            CampaignCase::InvalidIdentityAndAbsentActorFlood => run_c10_sim(seed, plan),
            other => {
                panic!(
                    "CampaignSimRunner does not yet implement {other:?} in Step 1b (lands in Steps 3-5)"
                )
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("SIM transport handoff refused")]
struct SimTransportRefusal;

fn host_advertisement(
    endpoint: &Endpoint,
    generation: u8,
    wire_version: NonZeroU64,
    schema_version: NonZeroU64,
) -> NodeAdvertisement {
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
            wire_version,
            route: AdvertisementRouteInput::Direct {
                endpoints: vec![advertised_ep],
                protocols: vec![AdvertisedProtocol {
                    protocol: protocol_name(PRIMARY_PROTOCOL),
                    schema_version,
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

fn peer_host_id(peer: Peer) -> HostId {
    match peer {
        Peer::Caller => CALLER_HOST_ID,
        Peer::Host => PRIMARY_HOST_ID,
        Peer::Standby | Peer::Authority => {
            panic!("2-peer SIM cluster has no HostId for {peer:?}")
        }
    }
}

fn host_id_peer(host: HostId) -> Peer {
    if host == CALLER_HOST_ID {
        Peer::Caller
    } else if host == PRIMARY_HOST_ID {
        Peer::Host
    } else {
        panic!("unknown 2-peer HostId {host:?}")
    }
}

fn settlement_to_outcome(settlement: CallSettlement) -> CallerOutcome {
    match settlement {
        CallSettlement::Completed(value) => CallerOutcome::Completed(value),
        CallSettlement::Denied => CallerOutcome::Denied,
        CallSettlement::RefusedPreSend => classify_remote_call::<Infallible>(Err(
            RemoteCallError::Refused(RemoteRefusal::Transport(Box::new(SimTransportRefusal))),
        )),
        CallSettlement::Uncertain => CallerOutcome::Uncertain,
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum StopAfterApply {
    Continue,
    Stop,
}

struct SimCallRequest {
    origin: AttemptOrigin,
    method: CampaignMethod,
    wire_version: NonZeroU64,
    schema_version: NonZeroU64,
    binding_runtime_override: Option<RuntimeSessionId>,
    stop_primary_after: StopAfterApply,
}

#[derive(Clone, Copy)]
struct PendingAttemptMeta {
    target: Peer,
    expected_epoch: ExpectedEpochSpec,
    method: CampaignMethod,
    origin: AttemptOrigin,
}

struct TwoPeerSimCluster {
    case: CampaignCase,
    sim: ClusterSimulator<ParitySimHost>,
    now: Duration,
    endpoints: BTreeMap<Peer, Endpoint>,
    generations: BTreeMap<Peer, u8>,
    link_states: BTreeMap<DirectedLink, LinkState>,
    deferred_packets: BTreeSet<PacketId>,
    host_wire_version: NonZeroU64,
    host_schema_version: NonZeroU64,
    host_adv: NodeAdvertisement,
    next_call_id: u32,
    barrier: u32,
    pending_meta: BTreeMap<CallId, PendingAttemptMeta>,
    attempts: Vec<Attempt>,
    timeline: Vec<TimelineEvent>,
    refusals: Vec<Refusal>,
    exercised_plan: Vec<ExercisedFault>,
    replay_rejections: u32,
    receipt_losses: u32,
    incompatibilities: Vec<CompatibilityRefusal>,
    timers_fired: u32,
    stale_drops: u32,
}

impl TwoPeerSimCluster {
    fn boot(case: CampaignCase) -> Self {
        Self::boot_with_replay(case, ReplayEnforcement::Enforced)
    }

    fn boot_with_replay(case: CampaignCase, replay_enforcement: ReplayEnforcement) -> Self {
        let mut sim = ClusterSimulator::new(
            vec![
                ParitySimConfig::standard(),
                ParitySimConfig {
                    replay_enforcement,
                    ..ParitySimConfig::standard()
                },
            ],
            PACKET_LIMIT,
        )
        .expect("2-peer ParitySimHost cluster boots");
        let caller_ep = start_host(&mut sim, CALLER_HOST_ID);
        let host_ep = start_host(&mut sim, PRIMARY_HOST_ID);
        let host_adv = host_advertisement(&host_ep, 1, VERSION_V1, VERSION_V1);

        let mut endpoints = BTreeMap::new();
        endpoints.insert(Peer::Caller, caller_ep);
        endpoints.insert(Peer::Host, host_ep);

        let mut generations = BTreeMap::new();
        generations.insert(Peer::Caller, 1);
        generations.insert(Peer::Host, 1);

        let mut link_states = BTreeMap::new();
        link_states.insert(
            DirectedLink::new(Peer::Caller, Peer::Host).expect("distinct"),
            LinkState::Connected,
        );
        link_states.insert(
            DirectedLink::new(Peer::Host, Peer::Caller).expect("distinct"),
            LinkState::Connected,
        );

        Self {
            case,
            sim,
            now: Duration::ZERO,
            endpoints,
            generations,
            link_states,
            deferred_packets: BTreeSet::new(),
            host_wire_version: VERSION_V1,
            host_schema_version: VERSION_V1,
            host_adv,
            next_call_id: 1,
            barrier: 0,
            pending_meta: BTreeMap::new(),
            attempts: Vec::new(),
            timeline: Vec::new(),
            refusals: Vec::new(),
            exercised_plan: Vec::new(),
            replay_rejections: 0,
            receipt_losses: 0,
            incompatibilities: Vec::new(),
            timers_fired: 0,
            stale_drops: 0,
        }
    }

    fn is_connected(&self, from: Peer, to: Peer) -> bool {
        DirectedLink::new(from, to)
            .ok()
            .and_then(|link| self.link_states.get(&link))
            == Some(&LinkState::Connected)
    }

    fn set_host_versions(&mut self, wire_version: NonZeroU64, schema_version: NonZeroU64) {
        self.host_wire_version = wire_version;
        self.host_schema_version = schema_version;
        let host_ep = self.endpoints.get(&Peer::Host).expect("host endpoint");
        let generation = *self.generations.get(&Peer::Host).expect("host generation");
        self.host_adv = host_advertisement(host_ep, generation, wire_version, schema_version);
    }

    fn hold_primary_gate(&mut self, capacity: usize) {
        let events = self
            .sim
            .advance(ScenarioInput::Local {
                host: PRIMARY_HOST_ID,
                input: ParitySimInput::HoldPrimaryGate { capacity },
            })
            .expect("host holds primary gate");
        self.record_events(&events);
    }

    fn release_primary_gate(&mut self) -> Vec<PacketId> {
        let events = self
            .sim
            .advance(ScenarioInput::Local {
                host: PRIMARY_HOST_ID,
                input: ParitySimInput::ReleasePrimaryGate,
            })
            .expect("host releases primary gate");
        self.record_events(&events);
        events
            .into_iter()
            .filter_map(|event| match event {
                ScenarioEvent::Enqueued { packet, .. } => Some(packet),
                _ => None,
            })
            .collect()
    }

    fn set_caller_grant(&mut self, grant: CallerGrantState) {
        let events = self
            .sim
            .advance(ScenarioInput::Local {
                host: PRIMARY_HOST_ID,
                input: ParitySimInput::SetCallerGrant(grant),
            })
            .expect("host updates caller grant");
        self.record_events(&events);
    }

    fn schedule_host_timer(&mut self, id: u8, at: Duration) {
        let events = self
            .sim
            .advance(ScenarioInput::Local {
                host: PRIMARY_HOST_ID,
                input: ParitySimInput::ScheduleTimer { id, at },
            })
            .expect("host schedules timer");
        self.record_events(&events);
    }

    fn duplicate_and_defer(&mut self, packet: PacketId, until: Duration) -> PacketId {
        let dup_events = self
            .sim
            .advance(ScenarioInput::Packet {
                id: packet,
                action: PacketAction::Duplicate,
            })
            .expect("duplicate packet for deferred delivery");
        let copy = dup_events
            .iter()
            .find_map(|event| match event {
                ScenarioEvent::Duplicated { copy, .. } => Some(*copy),
                _ => None,
            })
            .expect("duplicated packet id");
        self.record_events(&dup_events);
        let delayed = self
            .sim
            .advance(ScenarioInput::Packet {
                id: copy,
                action: PacketAction::Delay { until },
            })
            .expect("delay deferred packet");
        self.record_events(&delayed);
        self.deferred_packets.insert(copy);
        copy
    }

    fn advance_clock_to(&mut self, target: Duration) {
        if target <= self.now {
            return;
        }
        self.now = target;
        let events = self
            .sim
            .advance(ScenarioInput::AdvanceMonotonic(self.now))
            .expect("monotonic clock advances to target");
        self.record_events(&events);
    }

    fn alloc_call_id(&mut self) -> CallId {
        let id = CallId(self.next_call_id);
        self.next_call_id = self.next_call_id.checked_add(1).expect("call id fits");
        id
    }

    fn record_events(&mut self, events: &[ScenarioEvent<ParitySimObservation>]) {
        for event in events {
            let ScenarioEvent::Observed {
                host, observation, ..
            } = event
            else {
                continue;
            };
            self.record_observation(host_id_peer(*host), observation);
        }
    }

    fn record_observation(&mut self, observer: Peer, observation: &ParitySimObservation) {
        match observation {
            ParitySimObservation::CampaignCallSettled {
                call_id,
                settlement,
            } => {
                let call = CallId(*call_id);
                let meta = self
                    .pending_meta
                    .remove(&call)
                    .expect("settled campaign call must have pending metadata");
                self.attempts.push(Attempt {
                    call,
                    target: meta.target,
                    expected_epoch: meta.expected_epoch,
                    method: meta.method,
                    origin: meta.origin,
                    outcome: settlement_to_outcome(*settlement),
                });
            }
            ParitySimObservation::CallIncompatible { call_id, refusal } => {
                let call = CallId(*call_id);
                let meta = self
                    .pending_meta
                    .remove(&call)
                    .expect("incompatible campaign call must have pending metadata");
                self.incompatibilities.push(*refusal);
                let outcome = classify_remote_call::<Infallible>(Err(RemoteCallError::Refused(
                    RemoteRefusal::Incompatible(*refusal),
                )));
                self.attempts.push(Attempt {
                    call,
                    target: meta.target,
                    expected_epoch: meta.expected_epoch,
                    method: meta.method,
                    origin: meta.origin,
                    outcome,
                });
            }
            ParitySimObservation::UnverifiedInbound { call_id } => {
                self.refusals.push(Refusal {
                    call: CallId(*call_id),
                    observer,
                    kind: HostRefusal::Unverified,
                });
            }
            ParitySimObservation::MailboxSaturated { call_id } => {
                self.refusals.push(Refusal {
                    call: CallId(*call_id),
                    observer,
                    kind: HostRefusal::Saturated,
                });
            }
            ParitySimObservation::EffectApplied { call_id, value } => {
                let session = u64::from(*self.generations.get(&observer).expect("peer generation"));
                self.timeline.push(TimelineEvent {
                    barrier: Barrier(self.barrier),
                    kind: TimelineEventKind::EffectApplied(AppliedEffect {
                        call: CallId(*call_id),
                        writer: observer,
                        session,
                        epoch: 0,
                        value: *value,
                    }),
                });
            }
            ParitySimObservation::ReplayRejected => {
                self.replay_rejections = self.replay_rejections.saturating_add(1);
            }
            ParitySimObservation::ReceiptLost { .. } => {
                self.receipt_losses = self.receipt_losses.saturating_add(1);
            }
            ParitySimObservation::TimerFired(_) => {
                self.timers_fired = self.timers_fired.saturating_add(1);
            }
            ParitySimObservation::StaleOrInvalidDropped => {
                self.stale_drops = self.stale_drops.saturating_add(1);
            }
            ParitySimObservation::CallSettled { .. } | ParitySimObservation::HostState { .. } => {}
        }
    }

    fn matched_request(&self, origin: AttemptOrigin, delta: u64) -> SimCallRequest {
        SimCallRequest {
            origin,
            method: CampaignMethod::Increment(delta),
            wire_version: self.host_wire_version,
            schema_version: self.host_schema_version,
            binding_runtime_override: None,
            stop_primary_after: StopAfterApply::Continue,
        }
    }

    fn submit_request(&mut self, request: SimCallRequest) -> Vec<PacketId> {
        let call = self.alloc_call_id();
        self.pending_meta.insert(
            call,
            PendingAttemptMeta {
                target: Peer::Host,
                expected_epoch: ExpectedEpochSpec::Any,
                method: request.method,
                origin: request.origin,
            },
        );
        let host_ep = self
            .endpoints
            .get(&Peer::Host)
            .expect("host endpoint")
            .clone();
        let required_protocol = match request.origin {
            AttemptOrigin::AbsentActor => protocol_name(ABSENT_PROTOCOL),
            AttemptOrigin::Authorized | AttemptOrigin::ForgedIdentity => {
                protocol_name(PRIMARY_PROTOCOL)
            }
        };
        let authenticity = match request.origin {
            AttemptOrigin::ForgedIdentity => ProofAuthenticity::Forged,
            AttemptOrigin::Authorized | AttemptOrigin::AbsentActor => ProofAuthenticity::Authentic,
        };
        let call_method = match (request.method, request.stop_primary_after) {
            (CampaignMethod::Increment(delta), StopAfterApply::Continue) => {
                CallMethod::Increment(delta)
            }
            (CampaignMethod::Increment(delta), StopAfterApply::Stop) => {
                CallMethod::IncrementAndStop(delta)
            }
            (CampaignMethod::Read, StopAfterApply::Continue) => CallMethod::Value,
            (CampaignMethod::Read, StopAfterApply::Stop) => {
                panic!("read-only call cannot stop primary actor")
            }
            (CampaignMethod::DurableIncrement(_), _) => {
                panic!("2-peer volatile ParitySimHost does not handle DurableIncrement")
            }
        };
        let spec = OutboundCallSpec {
            authenticity,
            binding_runtime_override: request.binding_runtime_override,
            call_id: Some(call.0),
            compatibility: Some(Box::new(CompatibilityProbe {
                call_id: call.0,
                advertisement: self.host_adv.clone(),
                required_protocol,
                wire_version: request.wire_version,
                schema_version: request.schema_version,
            })),
            ..OutboundCallSpec::authentic(host_ep, CallTargetActor::Primary, call_method)
        };
        let events = self
            .sim
            .advance(ScenarioInput::Local {
                host: CALLER_HOST_ID,
                input: ParitySimInput::SendCall(spec),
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

    fn submit_call(&mut self, origin: AttemptOrigin, delta: u64) -> Vec<PacketId> {
        let request = self.matched_request(origin, delta);
        self.submit_request(request)
    }

    fn deliver_all_due(&mut self) -> Vec<PacketId> {
        let mut delivered = Vec::new();
        loop {
            let pending: Vec<PacketId> = self
                .sim
                .pending()
                .filter(|id| !self.deferred_packets.contains(id))
                .collect();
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
                for event in &events {
                    if let ScenarioEvent::Delivered { packet, .. } = event {
                        delivered.push(*packet);
                    }
                }
                self.record_events(&events);
            }
        }
        delivered
    }

    fn advance_past_deadline(&mut self) {
        self.now += CALL_DEADLINE + Duration::from_secs(1);
        let events = self
            .sim
            .advance(ScenarioInput::AdvanceMonotonic(self.now))
            .expect("monotonic clock advances");
        self.record_events(&events);
    }

    fn call_request_and_settle(&mut self, request: SimCallRequest) -> Attempt {
        let before = self.attempts.len();
        let _packets = self.submit_request(request);
        let _delivered = self.deliver_all_due();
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

    fn call_and_settle(&mut self, origin: AttemptOrigin, delta: u64) -> Attempt {
        let request = self.matched_request(origin, delta);
        self.call_request_and_settle(request)
    }

    /// Toggle a directed link and return `1` iff the tracked link state changed
    /// (simulator crashes preserve link state per `src/sim/mod.rs:501-519`).
    fn toggle_link(&mut self, from: Peer, to: Peer, desired: LinkState) -> u8 {
        let link = DirectedLink::new(from, to).expect("distinct peers");
        let prev = self
            .link_states
            .get(&link)
            .copied()
            .unwrap_or(LinkState::Connected);
        let events = self
            .sim
            .advance(ScenarioInput::SetLink {
                from: peer_host_id(from),
                to: peer_host_id(to),
                state: desired,
            })
            .expect("toggle link state");
        self.record_events(&events);
        self.link_states.insert(link, desired);
        u8::from(prev != desired)
    }

    fn record_reboot(&mut self, peer: Peer, endpoint: Endpoint) -> PeerGeneration {
        let gen_entry = self.generations.entry(peer).or_insert(1);
        *gen_entry = gen_entry.checked_add(1).expect("generation fits in u8");
        let generation = *gen_entry;
        if peer == Peer::Host {
            self.host_adv = host_advertisement(
                &endpoint,
                generation,
                self.host_wire_version,
                self.host_schema_version,
            );
        }
        self.endpoints.insert(peer, endpoint);
        PeerGeneration {
            peer,
            generation,
            pid: 0,
        }
    }

    fn restart_peer(&mut self, peer: Peer) -> PeerGeneration {
        let host_id = peer_host_id(peer);
        let crashed = self
            .sim
            .advance(ScenarioInput::Crash(host_id))
            .expect("crash peer");
        self.record_events(&crashed);
        let new_ep = start_host(&mut self.sim, host_id);
        self.record_reboot(peer, new_ep)
    }

    fn execute_fault(&mut self, placed: PlacedFault, delta: u64) {
        self.barrier = self.barrier.checked_add(1).expect("barrier fits");
        let evidence = match placed.fault {
            Fault::Partition(pair) => {
                let a = self.toggle_link(pair.left(), pair.right(), LinkState::Partitioned);
                let b = self.toggle_link(pair.right(), pair.left(), LinkState::Partitioned);
                FaultEvidence::SimLinkToggled { links: a + b }
            }
            Fault::Cut(link) => {
                let toggled = self.toggle_link(link.from(), link.to(), LinkState::Partitioned);
                FaultEvidence::SimLinkToggled { links: toggled }
            }
            Fault::Heal(pair) => {
                let a = self.toggle_link(pair.left(), pair.right(), LinkState::Connected);
                let b = self.toggle_link(pair.right(), pair.left(), LinkState::Connected);
                FaultEvidence::SimLinkToggled { links: a + b }
            }
            Fault::HealAll => {
                let a = self.toggle_link(Peer::Caller, Peer::Host, LinkState::Connected);
                let b = self.toggle_link(Peer::Host, Peer::Caller, LinkState::Connected);
                FaultEvidence::SimLinkToggled { links: a + b }
            }
            Fault::Restart(peer) => self.execute_restart_fault(peer, delta),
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
                let left_ep = start_host(&mut self.sim, left_id);
                let right_ep = start_host(&mut self.sim, right_id);
                let left_gen = self.record_reboot(pair.left(), left_ep);
                let right_gen = self.record_reboot(pair.right(), right_ep);
                FaultEvidence::SimCrashed {
                    peers: vec![left_gen, right_gen],
                }
            }
            Fault::DelayNext { seconds } => self.execute_delay_fault(seconds.get(), delta),
            Fault::DuplicateNext => self.execute_duplicate_fault(delta),
            Fault::LoseNextReceipt(link) => self.execute_receipt_loss_fault(link, delta),
        };
        self.exercised_plan.push(ExercisedFault {
            planned: placed,
            evidence,
        });
    }

    fn execute_restart_fault(&mut self, peer: Peer, delta: u64) -> FaultEvidence {
        let in_flight = if peer == Peer::Host {
            let before = self.attempts.len();
            let _packets = self.submit_call(AttemptOrigin::Authorized, delta);
            Some(before)
        } else {
            None
        };
        let restarted = self.restart_peer(peer);
        if let Some(before) = in_flight {
            let _delivered = self.deliver_all_due();
            if self.attempts.len() == before {
                self.advance_past_deadline();
            }
        }
        FaultEvidence::SimCrashed {
            peers: vec![restarted],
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
        let saw_delay = delayed.iter().any(
            |event| matches!(event, ScenarioEvent::Delayed { packet, .. } if *packet == packet_id),
        );
        self.record_events(&delayed);
        self.now = until;
        let ticked = self
            .sim
            .advance(ScenarioInput::AdvanceMonotonic(self.now))
            .expect("advance to delayed delivery time");
        self.record_events(&ticked);
        let delivered = self.deliver_all_due();
        if self.attempts.len() == before {
            self.advance_past_deadline();
        }
        let delivered_delayed = u32::from(saw_delay && delivered.contains(&packet_id));
        FaultEvidence::SimPacketFault {
            packets: delivered_delayed,
        }
    }

    fn execute_duplicate_fault(&mut self, delta: u64) -> FaultEvidence {
        let before_attempts = self.attempts.len();
        let packets = self.submit_call(AttemptOrigin::Authorized, delta);
        let packet_id = *packets.first().expect("authorized call enqueues a request");
        let duplicated = self
            .sim
            .advance(ScenarioInput::Packet {
                id: packet_id,
                action: PacketAction::Duplicate,
            })
            .expect("duplicate packet");
        let copy_id = duplicated.iter().find_map(|event| match event {
            ScenarioEvent::Duplicated { copy, .. } => Some(*copy),
            _ => None,
        });
        self.record_events(&duplicated);
        let delivered = self.deliver_all_due();
        if self.attempts.len() == before_attempts {
            self.advance_past_deadline();
        }
        let orig_delivered = delivered.contains(&packet_id);
        let copy_delivered = copy_id.is_some_and(|copy| delivered.contains(&copy));

        if self.case == CampaignCase::InvalidIdentityAndAbsentActorFlood {
            // Also duplicate a forged request to prove forged duplicates are rejected too.
            let before_forged = self.attempts.len();
            let forged_packets = self.submit_call(AttemptOrigin::ForgedIdentity, delta);
            if let Some(&forged_id) = forged_packets.first() {
                let _dup = self
                    .sim
                    .advance(ScenarioInput::Packet {
                        id: forged_id,
                        action: PacketAction::Duplicate,
                    })
                    .expect("duplicate forged packet");
            }
            let _delivered = self.deliver_all_due();
            if self.attempts.len() == before_forged {
                self.advance_past_deadline();
            }
        }

        FaultEvidence::SimPacketFault {
            packets: u32::from(orig_delivered && copy_delivered),
        }
    }

    fn execute_receipt_loss_fault(&mut self, link: DirectedLink, delta: u64) -> FaultEvidence {
        let before_losses = self.receipt_losses;
        let _events = self
            .sim
            .advance(ScenarioInput::LoseNextReceipt {
                from: peer_host_id(link.from()),
                to: peer_host_id(link.to()),
            })
            .expect("arm LoseNextReceipt");
        let _attempt = self.call_and_settle(AttemptOrigin::Authorized, delta);
        let observed = self.receipt_losses.saturating_sub(before_losses);
        FaultEvidence::SimPacketFault { packets: observed }
    }

    fn finish_with_recovery_probe(mut self, seed: CampaignSeed) -> CampaignTranscript {
        self.barrier = self.barrier.checked_add(1).expect("barrier fits");
        let probe_delta = 1 + (seed.value % 7);
        let recovery_probe = self.call_and_settle(AttemptOrigin::Authorized, probe_delta);
        let popped = self.attempts.pop().expect("recovery probe settled");
        assert_eq!(popped, recovery_probe);

        CampaignTranscript {
            seed,
            substrate: Substrate::DeterministicSim,
            attempts: self.attempts,
            timeline: self.timeline,
            refusals: self.refusals,
            durable_after_recovery: Vec::new(),
            wakes: Vec::new(),
            exercised_plan: self.exercised_plan,
            sim_only_skipped: Vec::new(),
            recovery_probe,
        }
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

fn run_c03_sim(seed: CampaignSeed, plan: &FaultPlan) -> CampaignTranscript {
    let mut cluster = TwoPeerSimCluster::boot(seed.case);

    // Boot-time saturated wait + revocation while admitted requests wait in the mailbox:
    // 1 held active + 1 queued + 1 overflow (HostRefusal::Saturated), then caller revoked
    // so a 4th call receives an authenticated Denial before the held calls time out as
    // Uncertain and subsequently apply on gate release (witnessing UncertainIsHonest).
    cluster.hold_primary_gate(1);
    let _p1 = cluster.submit_call(AttemptOrigin::Authorized, step_delta(seed, 1));
    let _p2 = cluster.submit_call(AttemptOrigin::Authorized, step_delta(seed, 2));
    let _p3 = cluster.submit_call(AttemptOrigin::Authorized, step_delta(seed, 3));
    let _delivered = cluster.deliver_all_due();

    cluster.set_caller_grant(CallerGrantState::Revoked);
    let denied = cluster.call_and_settle(AttemptOrigin::Authorized, step_delta(seed, 4));
    assert_eq!(
        denied.outcome,
        CallerOutcome::Denied,
        "revoked caller must receive an authenticated denial while mailbox is saturated"
    );

    cluster.advance_past_deadline();
    let _late_replies = cluster.release_primary_gate();
    let _drained = cluster.deliver_all_due();
    cluster.set_caller_grant(CallerGrantState::Authorized);

    let mut next_fault = 0_usize;
    let faults = plan.faults();
    for step_idx in 0..HEAL_ALL_STEP.0 {
        while next_fault < faults.len() && faults[next_fault].at == SkeletonStep(step_idx) {
            let delta = step_delta(seed, step_idx.wrapping_add(1));
            cluster.execute_fault(faults[next_fault], delta);
            next_fault += 1;
        }
        let traffic_delta = step_delta(seed, step_idx.wrapping_add(3));
        let _authorized = cluster.call_and_settle(AttemptOrigin::Authorized, traffic_delta);
        if step_idx == 2 {
            cluster.set_caller_grant(CallerGrantState::Revoked);
            let _mid_revoked = cluster.call_and_settle(AttemptOrigin::Authorized, 1);
            cluster.set_caller_grant(CallerGrantState::Authorized);
        }
    }

    while next_fault < faults.len() {
        let delta = step_delta(seed, HEAL_ALL_STEP.0);
        cluster.execute_fault(faults[next_fault], delta);
        next_fault += 1;
    }

    cluster.finish_with_recovery_probe(seed)
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum PrimaryStopPhase {
    Pending,
    Done,
}

struct C04SimReport {
    transcript: CampaignTranscript,
    timers_fired: u32,
    stale_drops: u32,
    retired_before_crash: PrimaryStopPhase,
}

struct C04StaleArtifacts {
    gen1_host_runtime: RuntimeSessionId,
    delayed_stale_req: PacketId,
    delayed_stale_reply: PacketId,
    delayed_until: Duration,
}

fn prepare_c04_saturated_phase(
    cluster: &mut TwoPeerSimCluster,
    seed: CampaignSeed,
) -> C04StaleArtifacts {
    let delayed_until = cluster.now + C04_DEFERRED_HORIZON;
    let gen1_host_runtime = cluster
        .endpoints
        .get(&Peer::Host)
        .expect("gen-1 host endpoint")
        .session()
        .clone();
    cluster.schedule_host_timer(1, delayed_until);
    cluster.hold_primary_gate(1);

    let p1 = cluster.submit_call(AttemptOrigin::Authorized, step_delta(seed, 1));
    let delayed_stale_req = cluster.duplicate_and_defer(
        *p1.first().expect("first C-04 request enqueued"),
        delayed_until,
    );
    let _p2 = cluster.submit_call(AttemptOrigin::Authorized, step_delta(seed, 2));
    let _p3 = cluster.submit_call(AttemptOrigin::Authorized, step_delta(seed, 3));
    let _delivered = cluster.deliver_all_due();

    // Expire caller deadlines while held in the saturated mailbox so the admitted calls
    // settle as Uncertain before executing on gate release (UncertainIsHonest), while the
    // 3rd call overflows (HostRefusal::Saturated) and never applies.
    cluster.advance_past_deadline();
    let gate_replies = cluster.release_primary_gate();
    let delayed_stale_reply = cluster.duplicate_and_defer(
        *gate_replies.first().expect("held C-04 call enqueues reply"),
        delayed_until,
    );
    let _drained = cluster.deliver_all_due();

    let _live = cluster.call_and_settle(AttemptOrigin::Authorized, step_delta(seed, 4));
    C04StaleArtifacts {
        gen1_host_runtime,
        delayed_stale_req,
        delayed_stale_reply,
        delayed_until,
    }
}

fn verify_c04_stale_reply_isolation(
    cluster: &mut TwoPeerSimCluster,
    delayed_stale_reply: PacketId,
) {
    let read_before = cluster.attempts.len();
    let read_packets = cluster.submit_request(SimCallRequest {
        origin: AttemptOrigin::Authorized,
        method: CampaignMethod::Read,
        wire_version: cluster.host_wire_version,
        schema_version: cluster.host_schema_version,
        binding_runtime_override: None,
        stop_primary_after: StopAfterApply::Continue,
    });
    let read_req = *read_packets.first().expect("fresh Read request enqueued");
    let host_reply_events = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: read_req,
            action: PacketAction::Deliver,
        })
        .expect("deliver fresh Read request");
    cluster.record_events(&host_reply_events);
    let read_reply = host_reply_events
        .iter()
        .find_map(|event| match event {
            ScenarioEvent::Enqueued { packet, .. } => Some(*packet),
            _ => None,
        })
        .expect("fresh Read reply enqueued");

    cluster.deferred_packets.remove(&delayed_stale_reply);
    let stale_reply_events = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: delayed_stale_reply,
            action: PacketAction::Deliver,
        })
        .expect("deliver delayed stale gen-1 reply");
    cluster.record_events(&stale_reply_events);
    assert_eq!(
        cluster.attempts.len(),
        read_before,
        "stale gen-1 reply must not settle the active gen-N Read"
    );
    assert!(
        stale_reply_events.iter().any(|event| matches!(
            event,
            ScenarioEvent::Dropped {
                reason: DropReason::StaleDestination,
                ..
            } | ScenarioEvent::Observed {
                observation: ParitySimObservation::StaleOrInvalidDropped,
                ..
            }
        )),
        "stale gen-1 reply must be dropped as StaleDestination or StaleOrInvalidDropped"
    );

    let deliver_read_reply = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: read_reply,
            action: PacketAction::Deliver,
        })
        .expect("deliver genuine gen-N Read reply");
    cluster.record_events(&deliver_read_reply);
    assert_eq!(cluster.attempts.len(), read_before + 1);
    assert!(
        matches!(
            cluster.attempts[read_before].outcome,
            CallerOutcome::Completed(_)
        ),
        "fresh gen-N Read must complete with genuine reply"
    );
}

fn verify_c04_post_heal_isolation(cluster: &mut TwoPeerSimCluster, stale: &C04StaleArtifacts) {
    cluster.barrier = cluster.barrier.checked_add(1).expect("barrier fits");
    cluster.advance_clock_to(stale.delayed_until);
    assert_eq!(
        cluster.timers_fired, 0,
        "gen-1 volatile host timer must not fire after host restart"
    );

    // 1. Stale gen-1 request packet targeting the crashed session drops as StaleDestination.
    cluster.deferred_packets.remove(&stale.delayed_stale_req);
    let effects_before = cluster.timeline.len();
    let stale_req_events = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: stale.delayed_stale_req,
            action: PacketAction::Deliver,
        })
        .expect("deliver delayed stale gen-1 request");
    cluster.record_events(&stale_req_events);
    assert!(
        stale_req_events.iter().any(|event| matches!(
            event,
            ScenarioEvent::Dropped {
                reason: DropReason::StaleDestination,
                ..
            }
        )),
        "delayed gen-1 request must drop as StaleDestination after restart"
    );
    assert_eq!(
        cluster.timeline.len(),
        effects_before,
        "stale gen-1 request must not apply any effect"
    );

    // 2. Call routed to current host endpoint but bound to stale gen-1 runtime is fenced.
    let stale_drops_before = cluster.stale_drops;
    let stale_bound = cluster.call_request_and_settle(SimCallRequest {
        origin: AttemptOrigin::Authorized,
        method: CampaignMethod::Increment(50),
        wire_version: cluster.host_wire_version,
        schema_version: cluster.host_schema_version,
        binding_runtime_override: Some(stale.gen1_host_runtime.clone()),
        stop_primary_after: StopAfterApply::Continue,
    });
    assert_eq!(stale_bound.outcome, CallerOutcome::Uncertain);
    assert!(
        cluster.stale_drops > stale_drops_before,
        "host must fence call bound to stale gen-1 runtime as StaleOrInvalidDropped"
    );
    assert_eq!(
        cluster.timeline.len(),
        effects_before,
        "stale-runtime call must not apply any effect"
    );

    // 3. Stale gen-1 reply delivered while a fresh Read is outstanding cannot settle it.
    verify_c04_stale_reply_isolation(cluster, stale.delayed_stale_reply);
}

fn run_c04_sim(
    seed: CampaignSeed,
    plan: &FaultPlan,
    replay_enforcement: ReplayEnforcement,
) -> C04SimReport {
    let mut cluster = TwoPeerSimCluster::boot_with_replay(seed.case, replay_enforcement);
    let stale = prepare_c04_saturated_phase(&mut cluster, seed);
    let mut retired_before_crash = PrimaryStopPhase::Pending;

    let mut next_fault = 0_usize;
    let faults = plan.faults();
    for step_idx in 0..HEAL_ALL_STEP.0 {
        while next_fault < faults.len() && faults[next_fault].at == SkeletonStep(step_idx) {
            let placed = faults[next_fault];
            let crashes_host = matches!(
                placed.fault,
                Fault::Restart(Peer::Host) | Fault::SimultaneousRestart(_)
            );
            if crashes_host
                && retired_before_crash == PrimaryStopPhase::Pending
                && cluster.is_connected(Peer::Caller, Peer::Host)
            {
                let stop_delta = step_delta(seed, step_idx.wrapping_add(5));
                let _stopped = cluster.call_request_and_settle(SimCallRequest {
                    origin: AttemptOrigin::Authorized,
                    method: CampaignMethod::Increment(stop_delta),
                    wire_version: cluster.host_wire_version,
                    schema_version: cluster.host_schema_version,
                    binding_runtime_override: None,
                    stop_primary_after: StopAfterApply::Stop,
                });
                retired_before_crash = PrimaryStopPhase::Done;
            }
            let delta = step_delta(seed, step_idx.wrapping_add(1));
            cluster.execute_fault(placed, delta);
            next_fault += 1;
        }
        let burst_delta = step_delta(seed, step_idx.wrapping_add(2));
        let _authorized = cluster.call_and_settle(AttemptOrigin::Authorized, burst_delta);
    }

    while next_fault < faults.len() {
        let delta = step_delta(seed, HEAL_ALL_STEP.0);
        cluster.execute_fault(faults[next_fault], delta);
        next_fault += 1;
    }

    verify_c04_post_heal_isolation(&mut cluster, &stale);
    let timers_fired = cluster.timers_fired;
    let stale_drops = cluster.stale_drops;
    let transcript = cluster.finish_with_recovery_probe(seed);
    C04SimReport {
        transcript,
        timers_fired,
        stale_drops,
        retired_before_crash,
    }
}

struct C08SimReport {
    transcript: CampaignTranscript,
    incompatibilities: Vec<CompatibilityRefusal>,
}

fn send_version_probe(
    cluster: &mut TwoPeerSimCluster,
    wire_version: NonZeroU64,
    schema_version: NonZeroU64,
    delta: u64,
) -> Attempt {
    cluster.call_request_and_settle(SimCallRequest {
        origin: AttemptOrigin::Authorized,
        method: CampaignMethod::Increment(delta),
        wire_version,
        schema_version,
        binding_runtime_override: None,
        stop_primary_after: StopAfterApply::Continue,
    })
}

fn run_c08_sim(seed: CampaignSeed, plan: &FaultPlan) -> C08SimReport {
    let mut cluster = TwoPeerSimCluster::boot(seed.case);

    let mut next_fault = 0_usize;
    let faults = plan.faults();
    for step_idx in 0..HEAL_ALL_STEP.0 {
        if step_idx == 2 {
            cluster.set_host_versions(VERSION_V1, VERSION_V2);
        } else if step_idx == 4 {
            cluster.set_host_versions(VERSION_V2, VERSION_V2);
        }

        while next_fault < faults.len() && faults[next_fault].at == SkeletonStep(step_idx) {
            let delta = step_delta(seed, step_idx.wrapping_add(1));
            cluster.execute_fault(faults[next_fault], delta);
            next_fault += 1;
        }

        let delta = step_delta(seed, step_idx.wrapping_add(2));
        match step_idx {
            0 => {
                let wire_skew = send_version_probe(&mut cluster, VERSION_V2, VERSION_V1, delta);
                assert_eq!(
                    wire_skew.outcome,
                    CallerOutcome::RefusedPreSend(super::law::PreSendRefusal::Incompatible)
                );
                let schema_skew = send_version_probe(&mut cluster, VERSION_V1, VERSION_V2, delta);
                assert_eq!(
                    schema_skew.outcome,
                    CallerOutcome::RefusedPreSend(super::law::PreSendRefusal::Incompatible)
                );
                let _matched = send_version_probe(&mut cluster, VERSION_V1, VERSION_V1, delta);
            }
            2 => {
                let old_schema = send_version_probe(&mut cluster, VERSION_V1, VERSION_V1, delta);
                assert_eq!(
                    old_schema.outcome,
                    CallerOutcome::RefusedPreSend(super::law::PreSendRefusal::Incompatible)
                );
                let wire_skew = send_version_probe(&mut cluster, VERSION_V2, VERSION_V2, delta);
                assert_eq!(
                    wire_skew.outcome,
                    CallerOutcome::RefusedPreSend(super::law::PreSendRefusal::Incompatible)
                );
                let _matched = send_version_probe(&mut cluster, VERSION_V1, VERSION_V2, delta);
            }
            4 => {
                let old_wire = send_version_probe(&mut cluster, VERSION_V1, VERSION_V2, delta);
                assert_eq!(
                    old_wire.outcome,
                    CallerOutcome::RefusedPreSend(super::law::PreSendRefusal::Incompatible)
                );
                let old_schema = send_version_probe(&mut cluster, VERSION_V2, VERSION_V1, delta);
                assert_eq!(
                    old_schema.outcome,
                    CallerOutcome::RefusedPreSend(super::law::PreSendRefusal::Incompatible)
                );
                let _matched = send_version_probe(&mut cluster, VERSION_V2, VERSION_V2, delta);
            }
            _ => {
                let _matched = cluster.call_and_settle(AttemptOrigin::Authorized, delta);
            }
        }
    }

    while next_fault < faults.len() {
        let delta = step_delta(seed, HEAL_ALL_STEP.0);
        cluster.execute_fault(faults[next_fault], delta);
        next_fault += 1;
    }

    let incompatibilities = cluster.incompatibilities.clone();
    let transcript = cluster.finish_with_recovery_probe(seed);
    C08SimReport {
        transcript,
        incompatibilities,
    }
}

fn run_c10_sim(seed: CampaignSeed, plan: &FaultPlan) -> CampaignTranscript {
    let mut cluster = TwoPeerSimCluster::boot(seed.case);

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

    // Post-heal flood burst ensures forged and absent-actor traffic also runs after HealAll,
    // followed by the fresh Authorized recovery probe.
    cluster.barrier = cluster.barrier.checked_add(1).expect("barrier fits");
    let _post_heal_forged = cluster.call_and_settle(AttemptOrigin::ForgedIdentity, 1);
    let _post_heal_absent = cluster.call_and_settle(AttemptOrigin::AbsentActor, 1);
    cluster.finish_with_recovery_probe(seed)
}

#[cfg(test)]
mod tests {
    use super::super::fault::{DistinctPair, plan_for};
    use super::super::law::{CampaignLaw, ExpectedSubstrate, PreSendRefusal, judge};
    use super::*;

    #[test]
    fn sim_runner_reports_zero_evidence_for_unexercisable_faults() {
        let seed = CampaignSeed {
            value: 0x0486_0001,
            case: CampaignCase::InvalidIdentityAndAbsentActorFlood,
        };
        let pair = DistinctPair::new(Peer::Caller, Peer::Host).expect("distinct");

        // DuplicateNext while partitioned cannot deliver to Host, so packets == 0 and judge rejects.
        let partitioned_dup = FaultPlan::new(vec![
            PlacedFault {
                at: SkeletonStep(0),
                fault: Fault::Partition(pair),
            },
            PlacedFault {
                at: SkeletonStep(0),
                fault: Fault::DuplicateNext,
            },
            PlacedFault {
                at: HEAL_ALL_STEP,
                fault: Fault::HealAll,
            },
        ])
        .expect("valid plan");
        let tx_dup = CampaignSimRunner.run(seed, &partitioned_dup);
        assert_eq!(
            tx_dup.exercised_plan[1].evidence,
            FaultEvidence::SimPacketFault { packets: 0 }
        );
        let err_dup = judge(&partitioned_dup, ExpectedSubstrate::Sim, &tx_dup)
            .expect_err("judge must reject zero packet fault evidence");
        assert_eq!(err_dup.law, CampaignLaw::FaultsExercised);

        // Heal on an already-connected pair toggles 0 links, so links == 0 and judge rejects.
        let noop_heal = FaultPlan::new(vec![
            PlacedFault {
                at: SkeletonStep(0),
                fault: Fault::Heal(pair),
            },
            PlacedFault {
                at: HEAL_ALL_STEP,
                fault: Fault::HealAll,
            },
        ])
        .expect("valid plan");
        let tx_heal = CampaignSimRunner.run(seed, &noop_heal);
        assert_eq!(
            tx_heal.exercised_plan[0].evidence,
            FaultEvidence::SimLinkToggled { links: 0 }
        );
        let err_heal = judge(&noop_heal, ExpectedSubstrate::Sim, &tx_heal)
            .expect_err("judge must reject zero link toggle evidence");
        assert_eq!(err_heal.law, CampaignLaw::FaultsExercised);
    }

    #[test]
    fn sim_c03_exercises_revocation_denial_and_saturated_wait() {
        let seed = CampaignSeed {
            value: 0x0486_0003,
            case: CampaignCase::RevocationDuringSaturatedWait,
        };
        let plan = plan_for(seed);
        let transcript = CampaignSimRunner.run(seed, &plan);
        judge(&plan, ExpectedSubstrate::Sim, &transcript).expect("C-03 satisfies all laws");
        assert!(
            transcript
                .attempts
                .iter()
                .any(|attempt| attempt.outcome == CallerOutcome::Denied),
            "C-03 must witness an authenticated Denied outcome under revocation"
        );
        assert!(
            transcript
                .refusals
                .iter()
                .any(|refusal| refusal.kind == HostRefusal::Saturated),
            "C-03 must witness HostRefusal::Saturated on mailbox overflow"
        );
    }

    #[test]
    fn sim_c04_exercises_stale_session_fencing_and_timer_discard() {
        let mut saw_pre_crash_retirement = false;
        for offset in 0_u64..16 {
            let seed = CampaignSeed {
                value: 0x0486_0004_u64.wrapping_add(offset),
                case: CampaignCase::ShutdownDuringPendingRemoteAndDurable,
            };
            let plan = plan_for(seed);
            let report = run_c04_sim(seed, &plan, ReplayEnforcement::Enforced);
            judge(&plan, ExpectedSubstrate::Sim, &report.transcript)
                .expect("C-04 satisfies all laws");
            assert_eq!(report.timers_fired, 0);
            assert!(report.stale_drops >= 1);
            if report.retired_before_crash == PrimaryStopPhase::Done {
                saw_pre_crash_retirement = true;
            }
        }
        assert!(
            saw_pre_crash_retirement,
            "C-04 must witness pre-crash IncrementAndStop actor retirement"
        );
    }

    #[test]
    fn sim_c08_exercises_both_wire_and_schema_version_skew() {
        let seed = CampaignSeed {
            value: 0x0486_0008,
            case: CampaignCase::RollingVersionSkew,
        };
        let plan = plan_for(seed);
        let report = run_c08_sim(seed, &plan);
        judge(&plan, ExpectedSubstrate::Sim, &report.transcript).expect("C-08 satisfies all laws");
        assert!(
            report
                .incompatibilities
                .iter()
                .any(|refusal| matches!(refusal, CompatibilityRefusal::WireVersionMismatch { .. })),
            "C-08 SIM must witness WireVersionMismatch"
        );
        assert!(
            report.incompatibilities.iter().any(|refusal| matches!(
                refusal,
                CompatibilityRefusal::SchemaVersionMismatch { .. }
            )),
            "C-08 SIM must witness SchemaVersionMismatch"
        );
        assert!(report.transcript.attempts.iter().any(|attempt| {
            attempt.outcome == CallerOutcome::RefusedPreSend(PreSendRefusal::Incompatible)
        }));
    }

    #[test]
    fn sim_replay_window_inversion_violates_at_most_once_apply() {
        let seed = CampaignSeed {
            value: 0x0486_0004,
            case: CampaignCase::ShutdownDuringPendingRemoteAndDurable,
        };
        let plan = plan_for(seed);
        let healthy = run_c04_sim(seed, &plan, ReplayEnforcement::Enforced);
        judge(&plan, ExpectedSubstrate::Sim, &healthy.transcript)
            .expect("enforced replay window must pass C-04");

        let inverted = run_c04_sim(seed, &plan, ReplayEnforcement::BypassedForInversion);
        let violation = judge(&plan, ExpectedSubstrate::Sim, &inverted.transcript)
            .expect_err("bypassing replay window must fail campaign oracle");
        assert_eq!(
            violation.law,
            CampaignLaw::AtMostOnceApply,
            "replay-window acceptance inversion must violate AtMostOnceApply, got {violation}"
        );
    }
}
