//! Deterministic [`ClusterSimulator`] backend for the `C-01..C-10` campaign suite.
//!
//! Directly reuses [`ParitySimHost`] (`SimActorSlot`/`bombay_engine::Driver`,
//! [`SimulatedMeshIdentity`], [`ReplayWindow`], [`RequestSequence`], wire `envelope`,
//! and [`check_compatibility`] over [`NodeAdvertisement`]) with zero Tokio runtime.

use core::convert::Infallible;
use core::num::NonZeroU64;
use core::time::Duration;
use std::collections::BTreeMap;

use crate::ports::identity::{
    AdvertisedProtocol, AdvertisementEndpoint, AdvertisementLimits, AdvertisementRouteInput,
    AdvertisementVersion, AuthorityTime, DiscoveryEpoch, ForwardingSupport, NodeAdvertisement,
    NodeAdvertisementInput, TenantId,
};
use crate::ports::transport::Endpoint;
use crate::remote::{RemoteCallError, RemoteRefusal};
use crate::sim::{
    ClusterSimulator, HostId, LinkState, PacketAction, PacketId, ScenarioEvent, ScenarioInput,
};

use super::super::scenario::CallSettlement;
use super::super::sim_runner::{
    CALL_DEADLINE, CallMethod, CallTargetActor, CompatibilityProbe, OutboundCallSpec, PACKET_LIMIT,
    PRIMARY_PROTOCOL, ParitySimConfig, ParitySimHost, ParitySimInput, ParitySimObservation,
    ProofAuthenticity, SimHostPolicy, protocol_name, sim_deployment, start_host,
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

#[derive(Debug, thiserror::Error)]
#[error("SIM transport handoff refused")]
struct SimTransportRefusal;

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

#[derive(Clone, Copy)]
struct PendingAttemptMeta {
    target: Peer,
    expected_epoch: ExpectedEpochSpec,
    method: CampaignMethod,
    origin: AttemptOrigin,
}

struct TwoPeerSimCluster {
    sim: ClusterSimulator<ParitySimHost>,
    now: Duration,
    endpoints: BTreeMap<Peer, Endpoint>,
    generations: BTreeMap<Peer, u8>,
    link_states: BTreeMap<DirectedLink, LinkState>,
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
}

impl TwoPeerSimCluster {
    fn boot() -> Self {
        let mut sim = ClusterSimulator::new(
            vec![
                ParitySimConfig {
                    policy: SimHostPolicy::Standard,
                    admin_principal: None,
                },
                ParitySimConfig {
                    policy: SimHostPolicy::Standard,
                    admin_principal: None,
                },
            ],
            PACKET_LIMIT,
        )
        .expect("2-peer ParitySimHost cluster boots");
        let caller_ep = start_host(&mut sim, CALLER_HOST_ID);
        let host_ep = start_host(&mut sim, PRIMARY_HOST_ID);
        let host_adv = host_advertisement(&host_ep, 1);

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
            sim,
            now: Duration::ZERO,
            endpoints,
            generations,
            link_states,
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
        }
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
            ParitySimObservation::CallSettled { .. }
            | ParitySimObservation::HostState { .. }
            | ParitySimObservation::TimerFired(_)
            | ParitySimObservation::StaleOrInvalidDropped => {}
        }
    }

    fn submit_call(&mut self, origin: AttemptOrigin, delta: u64) -> Vec<PacketId> {
        let call = self.alloc_call_id();
        self.pending_meta.insert(
            call,
            PendingAttemptMeta {
                target: Peer::Host,
                expected_epoch: ExpectedEpochSpec::Any,
                method: CampaignMethod::Increment(delta),
                origin,
            },
        );
        let host_ep = self
            .endpoints
            .get(&Peer::Host)
            .expect("host endpoint")
            .clone();
        let required_protocol = match origin {
            AttemptOrigin::AbsentActor => protocol_name(ABSENT_PROTOCOL),
            AttemptOrigin::Authorized | AttemptOrigin::ForgedIdentity => {
                protocol_name(PRIMARY_PROTOCOL)
            }
        };
        let authenticity = match origin {
            AttemptOrigin::ForgedIdentity => ProofAuthenticity::Forged,
            AttemptOrigin::Authorized | AttemptOrigin::AbsentActor => ProofAuthenticity::Authentic,
        };
        let spec = OutboundCallSpec {
            authenticity,
            call_id: Some(call.0),
            compatibility: Some(Box::new(CompatibilityProbe {
                call_id: call.0,
                advertisement: self.host_adv.clone(),
                required_protocol,
                wire_version: NonZeroU64::MIN,
                schema_version: NonZeroU64::MIN,
            })),
            ..OutboundCallSpec::authentic(
                host_ep,
                CallTargetActor::Primary,
                CallMethod::Increment(delta),
            )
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

    fn deliver_all_due(&mut self) -> Vec<PacketId> {
        let mut delivered = Vec::new();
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

    fn call_and_settle(&mut self, origin: AttemptOrigin, delta: u64) -> Attempt {
        let before = self.attempts.len();
        let _packets = self.submit_call(origin, delta);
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
            self.host_adv = host_advertisement(&endpoint, generation);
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
        let before_replays = self.replay_rejections;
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
        let copy_delivered = copy_id.is_some_and(|copy| delivered.contains(&copy));
        let replay_hit = self.replay_rejections > before_replays;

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

        FaultEvidence::SimPacketFault {
            packets: u32::from(copy_delivered && replay_hit),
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

#[cfg(test)]
mod tests {
    use super::super::fault::DistinctPair;
    use super::super::law::{CampaignLaw, ExpectedSubstrate, judge};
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
}
