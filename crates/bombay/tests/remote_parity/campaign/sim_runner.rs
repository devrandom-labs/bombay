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
    DirectedLink, DistinctPair, Fault, FaultPlan, HEAL_ALL_STEP, Peer, PlacedFault, SkeletonStep,
};
use super::law::{
    AppliedEffect, Attempt, AttemptOrigin, Barrier, CallId, CallerOutcome, CampaignLaw,
    CampaignMethod, CampaignTranscript, ExercisedFault, ExpectedEpochSpec, FaultEvidence,
    HostRefusal, LawViolation, PreSendRefusal, Refusal, TimelineEvent, TimelineEventKind,
    classify_remote_call,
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct VersionPair {
    wire: NonZeroU64,
    schema: NonZeroU64,
}

impl VersionPair {
    const V1_V1: Self = Self {
        wire: VERSION_V1,
        schema: VERSION_V1,
    };
    const V1_V2: Self = Self {
        wire: VERSION_V1,
        schema: VERSION_V2,
    };
    const V2_V1: Self = Self {
        wire: VERSION_V2,
        schema: VERSION_V1,
    };
    const V2_V2: Self = Self {
        wire: VERSION_V2,
        schema: VERSION_V2,
    };
}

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

/// Output of one deterministic SIM campaign run, pairing its [`CampaignTranscript`]
/// with any case-specific invariant check so every failure produces a [`CampaignReplay`].
pub(super) struct SimRunOutcome {
    pub(super) transcript: CampaignTranscript,
    pub(super) scenario_check: Result<(), LawViolation>,
}

/// Deterministic simulator implementation of [`CampaignRunner`].
pub(super) struct CampaignSimRunner;

impl CampaignSimRunner {
    pub(super) fn run_checked(seed: CampaignSeed, plan: &FaultPlan) -> SimRunOutcome {
        match seed.case {
            CampaignCase::RevocationDuringSaturatedWait => {
                let report = run_c03_sim(seed, plan);
                let scenario_check = report.verify(seed);
                SimRunOutcome {
                    transcript: report.transcript,
                    scenario_check,
                }
            }
            CampaignCase::ShutdownDuringPendingRemoteAndDurable => {
                let report = run_c04_sim(seed, plan, ReplayEnforcement::Enforced);
                let scenario_check = report.verify(seed);
                SimRunOutcome {
                    transcript: report.transcript,
                    scenario_check,
                }
            }
            CampaignCase::RollingVersionSkew => {
                let report = run_c08_sim(seed, plan);
                let scenario_check = report.verify(seed);
                SimRunOutcome {
                    transcript: report.transcript,
                    scenario_check,
                }
            }
            CampaignCase::InvalidIdentityAndAbsentActorFlood => SimRunOutcome {
                transcript: run_c10_sim(seed, plan),
                scenario_check: Ok(()),
            },
            other => {
                panic!(
                    "CampaignSimRunner does not yet implement {other:?} in Step 1b (lands in Steps 3-5)"
                )
            }
        }
    }
}

impl CampaignRunner for CampaignSimRunner {
    fn run(&self, seed: CampaignSeed, plan: &FaultPlan) -> CampaignTranscript {
        Self::run_checked(seed, plan).transcript
    }
}

#[derive(Debug, thiserror::Error)]
#[error("SIM transport handoff refused")]
struct SimTransportRefusal;

fn host_advertisement(
    endpoint: &Endpoint,
    sequence: u64,
    versions: VersionPair,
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
                sequence,
            },
            wire_version: versions.wire,
            route: AdvertisementRouteInput::Direct {
                endpoints: vec![advertised_ep],
                protocols: vec![AdvertisedProtocol {
                    protocol: protocol_name(PRIMARY_PROTOCOL),
                    schema_version: versions.schema,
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
    versions: VersionPair,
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
    seed: CampaignSeed,
    sim: ClusterSimulator<ParitySimHost>,
    now: Duration,
    endpoints: BTreeMap<Peer, Endpoint>,
    generations: BTreeMap<Peer, u8>,
    link_states: BTreeMap<DirectedLink, LinkState>,
    deferred_packets: BTreeSet<PacketId>,
    host_versions: VersionPair,
    adv_sequence: u64,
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
    last_unread_on_stop: usize,
}

impl TwoPeerSimCluster {
    fn boot(seed: CampaignSeed) -> Self {
        Self::boot_with_replay(seed, ReplayEnforcement::Enforced)
    }

    fn boot_with_replay(seed: CampaignSeed, replay_enforcement: ReplayEnforcement) -> Self {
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
        let host_adv = host_advertisement(&host_ep, 1, VersionPair::V1_V1);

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
            seed,
            sim,
            now: Duration::ZERO,
            endpoints,
            generations,
            link_states,
            deferred_packets: BTreeSet::new(),
            host_versions: VersionPair::V1_V1,
            adv_sequence: 1,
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
            last_unread_on_stop: 0,
        }
    }

    fn is_connected(&self, from: Peer, to: Peer) -> bool {
        DirectedLink::new(from, to)
            .ok()
            .and_then(|link| self.link_states.get(&link))
            == Some(&LinkState::Connected)
    }

    fn set_host_versions(&mut self, versions: VersionPair) {
        self.host_versions = versions;
        self.adv_sequence = self.adv_sequence.checked_add(1).expect("adv sequence fits");
        let host_ep = self.endpoints.get(&Peer::Host).expect("host endpoint");
        self.host_adv = host_advertisement(host_ep, self.adv_sequence, versions);
    }

    fn read_host_unread_on_stop(&mut self) -> usize {
        let events = self
            .sim
            .advance(ScenarioInput::Local {
                host: PRIMARY_HOST_ID,
                input: ParitySimInput::ReadState,
            })
            .expect("host reads state");
        self.record_events(&events);
        self.last_unread_on_stop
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

    /// Deterministic C-04 scenario-level packet capture used to produce delayed stale
    /// gen-1 artifacts across restarts; distinct from `FaultPlan` perturbations.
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
            ParitySimObservation::HostState { unread_on_stop, .. } => {
                self.last_unread_on_stop = *unread_on_stop;
            }
            ParitySimObservation::CallSettled { .. } => {}
        }
    }

    fn settle_crashed_caller_pending(&mut self) {
        let orphaned: Vec<(CallId, PendingAttemptMeta)> =
            std::mem::take(&mut self.pending_meta).into_iter().collect();
        for (call, meta) in orphaned {
            self.attempts.push(Attempt {
                call,
                target: meta.target,
                expected_epoch: meta.expected_epoch,
                method: meta.method,
                origin: meta.origin,
                outcome: CallerOutcome::Uncertain,
            });
        }
    }

    fn matched_request(&self, origin: AttemptOrigin, delta: u64) -> SimCallRequest {
        SimCallRequest {
            origin,
            method: CampaignMethod::Increment(delta),
            versions: self.host_versions,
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
                wire_version: request.versions.wire,
                schema_version: request.versions.schema,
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
            "single call must settle exactly once for {:?}",
            self.seed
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
            self.adv_sequence = self.adv_sequence.checked_add(1).expect("adv sequence fits");
            self.host_adv = host_advertisement(&endpoint, self.adv_sequence, self.host_versions);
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
                self.execute_simultaneous_restart_fault(pair, delta)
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

    fn execute_simultaneous_restart_fault(
        &mut self,
        pair: DistinctPair,
        delta: u64,
    ) -> FaultEvidence {
        // In C-04, submit pending calls immediately before simultaneous crash so both
        // a pre-crash delivered call (applied if primary is still active, or rejected as
        // retired if pre-crash stop already ran) and an in-flight wire request experience
        // consecutive Caller+Host crashes.
        if self.seed.case == CampaignCase::ShutdownDuringPendingRemoteAndDurable {
            if self.is_connected(Peer::Caller, Peer::Host) {
                let pre_crash_packets = self.submit_call(AttemptOrigin::Authorized, delta);
                if let Some(&req_id) = pre_crash_packets.first() {
                    let events = self
                        .sim
                        .advance(ScenarioInput::Packet {
                            id: req_id,
                            action: PacketAction::Deliver,
                        })
                        .expect("deliver request right before simultaneous crash");
                    self.record_events(&events);
                }
            }
            let _in_flight = self.submit_call(AttemptOrigin::Authorized, delta);
        }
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
        // Any call that was still outstanding on Caller when Caller crashed has no
        // observed completion or denial; settle it honestly as Uncertain.
        if pair.left() == Peer::Caller || pair.right() == Peer::Caller {
            self.settle_crashed_caller_pending();
        }
        let left_ep = start_host(&mut self.sim, left_id);
        let right_ep = start_host(&mut self.sim, right_id);
        let left_gen = self.record_reboot(pair.left(), left_ep);
        let right_gen = self.record_reboot(pair.right(), right_ep);
        let _drained = self.deliver_all_due();
        FaultEvidence::SimCrashed {
            peers: vec![left_gen, right_gen],
        }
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

        if self.seed.case == CampaignCase::InvalidIdentityAndAbsentActorFlood {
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
        let popped = self
            .attempts
            .pop()
            .unwrap_or_else(|| panic!("recovery probe must settle for {seed:?}"));
        assert_eq!(
            popped, recovery_probe,
            "recovery probe must be the last settled attempt for {seed:?}"
        );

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

struct C03SimReport {
    transcript: CampaignTranscript,
    revoked_while_saturated: CallerOutcome,
    overlapped_link_fault: ObservationCheck,
}

impl C03SimReport {
    fn verify(&self, seed: CampaignSeed) -> Result<(), LawViolation> {
        if self.revoked_while_saturated != CallerOutcome::Denied {
            return Err(LawViolation {
                law: CampaignLaw::CaseRefusalsTyped,
                seed,
                detail: format!(
                    "C-03 revoked caller during saturated wait must settle Denied, got {:?}",
                    self.revoked_while_saturated
                ),
            });
        }
        Ok(())
    }
}

fn run_c03_sim(seed: CampaignSeed, plan: &FaultPlan) -> C03SimReport {
    let mut cluster = TwoPeerSimCluster::boot(seed);
    let faults = plan.faults();
    let mut next_fault = 0_usize;

    // Saturated wait + revocation while admitted requests wait in the mailbox:
    // 1 held active + 1 queued + 1 overflow (HostRefusal::Saturated), then caller revoked
    // so a 4th call receives an authenticated Denial. When step 0 starts with a link fault
    // (Partition/Cut), execute that link fault while the mailbox is still held so network
    // and saturation faults genuinely overlap before timeout + release (UncertainIsHonest).
    cluster.hold_primary_gate(1);
    let _p1 = cluster.submit_call(AttemptOrigin::Authorized, step_delta(seed, 1));
    let _p2 = cluster.submit_call(AttemptOrigin::Authorized, step_delta(seed, 2));
    let _p3 = cluster.submit_call(AttemptOrigin::Authorized, step_delta(seed, 3));
    let _delivered = cluster.deliver_all_due();

    cluster.set_caller_grant(CallerGrantState::Revoked);
    let denied = cluster.call_and_settle(AttemptOrigin::Authorized, step_delta(seed, 4));

    let overlapped_link_fault = if next_fault < faults.len()
        && faults[next_fault].at == SkeletonStep(0)
        && matches!(
            faults[next_fault].fault,
            Fault::Partition(_) | Fault::Cut(_)
        ) {
        let delta = step_delta(seed, 1);
        cluster.execute_fault(faults[next_fault], delta);
        next_fault += 1;
        ObservationCheck::Witnessed
    } else {
        ObservationCheck::Missed
    };

    cluster.advance_past_deadline();
    let _late_replies = cluster.release_primary_gate();
    let _drained = cluster.deliver_all_due();
    cluster.set_caller_grant(CallerGrantState::Authorized);

    let mid_revoke_step = u8::try_from(1 + (seed.value % 5)).expect("1..=5 fits in u8");
    for step_idx in 0..HEAL_ALL_STEP.0 {
        while next_fault < faults.len() && faults[next_fault].at == SkeletonStep(step_idx) {
            let delta = step_delta(seed, step_idx.wrapping_add(1));
            cluster.execute_fault(faults[next_fault], delta);
            next_fault += 1;
        }
        let traffic_delta = step_delta(seed, step_idx.wrapping_add(3));
        let _authorized = cluster.call_and_settle(AttemptOrigin::Authorized, traffic_delta);
        if step_idx == mid_revoke_step {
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

    C03SimReport {
        transcript: cluster.finish_with_recovery_probe(seed),
        revoked_while_saturated: denied.outcome,
        overlapped_link_fault,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PrimaryStopPhase {
    Pending,
    Done,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ObservationCheck {
    Witnessed,
    Missed,
}

struct C04IsolationSummary {
    stale_req_dropped: ObservationCheck,
    stale_runtime_fenced: ObservationCheck,
    cross_restart_reply_dropped: ObservationCheck,
    live_stale_reply_rejected: ObservationCheck,
    live_read_completed: ObservationCheck,
}

struct C04SimReport {
    transcript: CampaignTranscript,
    timers_fired: u32,
    replay_rejections: u32,
    unread_on_stop: usize,
    retired_before_crash: PrimaryStopPhase,
    isolation: C04IsolationSummary,
}

impl C04SimReport {
    fn verify(&self, seed: CampaignSeed) -> Result<(), LawViolation> {
        if self.timers_fired != 0 {
            return Err(LawViolation {
                law: CampaignLaw::FaultsExercised,
                seed,
                detail: format!(
                    "C-04 volatile gen-1 timer fired {} times after host restart",
                    self.timers_fired
                ),
            });
        }
        if self.isolation.stale_req_dropped != ObservationCheck::Witnessed {
            return Err(LawViolation {
                law: CampaignLaw::RefusedNeverApplied,
                seed,
                detail: String::from(
                    "C-04 delayed gen-1 request did not drop cleanly as StaleDestination",
                ),
            });
        }
        if self.isolation.stale_runtime_fenced != ObservationCheck::Witnessed {
            return Err(LawViolation {
                law: CampaignLaw::RefusedNeverApplied,
                seed,
                detail: String::from(
                    "C-04 call bound to stale gen-1 runtime was not fenced on rebooted host",
                ),
            });
        }
        if self.isolation.cross_restart_reply_dropped != ObservationCheck::Witnessed {
            return Err(LawViolation {
                law: CampaignLaw::RefusedNeverApplied,
                seed,
                detail: String::from(
                    "C-04 cross-restart delayed gen-1 reply was not dropped after restart",
                ),
            });
        }
        if self.isolation.live_stale_reply_rejected != ObservationCheck::Witnessed {
            return Err(LawViolation {
                law: CampaignLaw::RefusedNeverApplied,
                seed,
                detail: String::from(
                    "C-04 live caller did not reject duplicate reply while Read #2 was outstanding",
                ),
            });
        }
        if self.isolation.live_read_completed != ObservationCheck::Witnessed {
            return Err(LawViolation {
                law: CampaignLaw::RecoversAfterHeal,
                seed,
                detail: String::from(
                    "C-04 post-heal Read #2 did not complete after stale reply rejection",
                ),
            });
        }
        if self.retired_before_crash == PrimaryStopPhase::Done && self.unread_on_stop == 0 {
            return Err(LawViolation {
                law: CampaignLaw::RefusedNeverApplied,
                seed,
                detail: String::from(
                    "C-04 pre-crash saturated IncrementAndStop failed to leave queued call unread",
                ),
            });
        }
        Ok(())
    }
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

/// Saturate the primary mailbox with `IncrementAndStop` (active), one queued `Increment`
/// (discarded unread on actor retirement), and one overflowing `Increment` (`Saturated`)
/// immediately before a host-crashing fault.
fn run_c04_saturated_stop_before_crash(
    cluster: &mut TwoPeerSimCluster,
    seed: CampaignSeed,
    step_idx: u8,
) -> usize {
    cluster.hold_primary_gate(1);
    let stop_delta = step_delta(seed, step_idx.wrapping_add(5));
    let _active = cluster.submit_request(SimCallRequest {
        origin: AttemptOrigin::Authorized,
        method: CampaignMethod::Increment(stop_delta),
        versions: cluster.host_versions,
        binding_runtime_override: None,
        stop_primary_after: StopAfterApply::Stop,
    });
    let _queued_unread = cluster.submit_call(AttemptOrigin::Authorized, step_delta(seed, 6));
    let _overflow = cluster.submit_call(AttemptOrigin::Authorized, step_delta(seed, 7));
    let _delivered = cluster.deliver_all_due();

    let _replies = cluster.release_primary_gate();
    let _drained = cluster.deliver_all_due();
    let unread = cluster.read_host_unread_on_stop();
    if !cluster.pending_meta.is_empty() {
        cluster.advance_past_deadline();
    }
    unread
}

struct LiveStaleReplyCheck {
    stale_rejected: ObservationCheck,
    read_completed: ObservationCheck,
}

fn send_read_and_deliver_to_host(cluster: &mut TwoPeerSimCluster) -> PacketId {
    let req_packets = cluster.submit_request(SimCallRequest {
        origin: AttemptOrigin::Authorized,
        method: CampaignMethod::Read,
        versions: cluster.host_versions,
        binding_runtime_override: None,
        stop_primary_after: StopAfterApply::Continue,
    });
    let req_id = *req_packets.first().expect("Read request enqueued");
    let host_events = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: req_id,
            action: PacketAction::Deliver,
        })
        .expect("deliver Read request to host");
    cluster.record_events(&host_events);
    host_events
        .iter()
        .find_map(|event| match event {
            ScenarioEvent::Enqueued { packet, .. } => Some(*packet),
            _ => None,
        })
        .expect("Read reply enqueued")
}

fn verify_c04_live_caller_stale_reply_rejection(
    cluster: &mut TwoPeerSimCluster,
) -> LiveStaleReplyCheck {
    // Capture a genuine reply from the current live host to the current live caller,
    // duplicate it before settling Read #1, then deliver the duplicate while Read #2 is
    // outstanding on the SAME caller session. `ParitySimHost::try_settle_outstanding`
    // declines the mismatched reply against Read #2's binding, leaving Read #2 unsettled
    // and letting request-decode fallback emit `StaleOrInvalidDropped`.
    let read1_reply = send_read_and_deliver_to_host(cluster);
    let dup_events = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: read1_reply,
            action: PacketAction::Duplicate,
        })
        .expect("duplicate Read #1 reply for live-caller stale check");
    let stale_live_reply = dup_events
        .iter()
        .find_map(|event| match event {
            ScenarioEvent::Duplicated { copy, .. } => Some(*copy),
            _ => None,
        })
        .expect("duplicated live reply id");
    cluster.record_events(&dup_events);

    let settle_read1 = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: read1_reply,
            action: PacketAction::Deliver,
        })
        .expect("deliver genuine Read #1 reply");
    cluster.record_events(&settle_read1);

    let read2_before = cluster.attempts.len();
    let read2_reply = send_read_and_deliver_to_host(cluster);

    let stale_delivery = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: stale_live_reply,
            action: PacketAction::Deliver,
        })
        .expect("deliver stale reply to live Caller");
    cluster.record_events(&stale_delivery);
    let delivered_to_caller = stale_delivery
        .iter()
        .any(|event| matches!(event, ScenarioEvent::Delivered { .. }));
    let dropped_by_verifier = stale_delivery.iter().any(|event| {
        matches!(
            event,
            ScenarioEvent::Observed {
                observation: ParitySimObservation::StaleOrInvalidDropped,
                ..
            }
        )
    });
    let stale_rejected =
        if delivered_to_caller && dropped_by_verifier && cluster.attempts.len() == read2_before {
            ObservationCheck::Witnessed
        } else {
            ObservationCheck::Missed
        };

    let deliver_read2 = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: read2_reply,
            action: PacketAction::Deliver,
        })
        .expect("deliver genuine Read #2 reply");
    cluster.record_events(&deliver_read2);
    let read_completed = if cluster.attempts.len() == read2_before + 1
        && matches!(
            cluster.attempts[read2_before].outcome,
            CallerOutcome::Completed(_)
        ) {
        ObservationCheck::Witnessed
    } else {
        ObservationCheck::Missed
    };

    LiveStaleReplyCheck {
        stale_rejected,
        read_completed,
    }
}

fn verify_c04_post_heal_isolation(
    cluster: &mut TwoPeerSimCluster,
    stale: &C04StaleArtifacts,
) -> C04IsolationSummary {
    cluster.barrier = cluster.barrier.checked_add(1).expect("barrier fits");
    cluster.advance_clock_to(stale.delayed_until);

    // 1. Stale gen-1 request packet targeting the crashed session drops as StaleDestination.
    cluster.deferred_packets.remove(&stale.delayed_stale_req);
    let effects_before_req = cluster.timeline.len();
    let stale_req_events = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: stale.delayed_stale_req,
            action: PacketAction::Deliver,
        })
        .expect("deliver delayed stale gen-1 request");
    cluster.record_events(&stale_req_events);
    let stale_req_dropped = if cluster.timeline.len() == effects_before_req
        && stale_req_events.iter().any(|event| {
            matches!(
                event,
                ScenarioEvent::Dropped {
                    reason: DropReason::StaleDestination,
                    ..
                }
            )
        }) {
        ObservationCheck::Witnessed
    } else {
        ObservationCheck::Missed
    };

    // 2. Call routed to current host endpoint but bound to stale gen-1 runtime is fenced.
    let stale_drops_before = cluster.stale_drops;
    let effects_before_bound = cluster.timeline.len();
    let stale_bound = cluster.call_request_and_settle(SimCallRequest {
        origin: AttemptOrigin::Authorized,
        method: CampaignMethod::Increment(50),
        versions: cluster.host_versions,
        binding_runtime_override: Some(stale.gen1_host_runtime.clone()),
        stop_primary_after: StopAfterApply::Continue,
    });
    let stale_runtime_fenced = if stale_bound.outcome == CallerOutcome::Uncertain
        && cluster.stale_drops > stale_drops_before
        && cluster.timeline.len() == effects_before_bound
    {
        ObservationCheck::Witnessed
    } else {
        ObservationCheck::Missed
    };

    // 3. Cross-restart delayed gen-1 reply drops as StaleDestination (or StaleOrInvalidDropped).
    cluster.deferred_packets.remove(&stale.delayed_stale_reply);
    let cross_restart_events = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: stale.delayed_stale_reply,
            action: PacketAction::Deliver,
        })
        .expect("deliver cross-restart delayed gen-1 reply");
    cluster.record_events(&cross_restart_events);
    let cross_restart_reply_dropped = if cross_restart_events.iter().any(|event| {
        matches!(
            event,
            ScenarioEvent::Dropped {
                reason: DropReason::StaleDestination,
                ..
            } | ScenarioEvent::Observed {
                observation: ParitySimObservation::StaleOrInvalidDropped,
                ..
            }
        )
    }) {
        ObservationCheck::Witnessed
    } else {
        ObservationCheck::Missed
    };

    // 4. Live-caller stale reply rejection through ParitySimHost::try_settle_outstanding.
    let live_reply_check = verify_c04_live_caller_stale_reply_rejection(cluster);

    C04IsolationSummary {
        stale_req_dropped,
        stale_runtime_fenced,
        cross_restart_reply_dropped,
        live_stale_reply_rejected: live_reply_check.stale_rejected,
        live_read_completed: live_reply_check.read_completed,
    }
}

fn run_c04_sim(
    seed: CampaignSeed,
    plan: &FaultPlan,
    replay_enforcement: ReplayEnforcement,
) -> C04SimReport {
    let mut cluster = TwoPeerSimCluster::boot_with_replay(seed, replay_enforcement);
    let stale = prepare_c04_saturated_phase(&mut cluster, seed);
    let mut retired_before_crash = PrimaryStopPhase::Pending;
    let mut unread_on_stop = 0_usize;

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
                unread_on_stop = run_c04_saturated_stop_before_crash(&mut cluster, seed, step_idx);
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

    let isolation = verify_c04_post_heal_isolation(&mut cluster, &stale);
    let timers_fired = cluster.timers_fired;
    let replay_rejections = cluster.replay_rejections;
    let transcript = cluster.finish_with_recovery_probe(seed);
    C04SimReport {
        transcript,
        timers_fired,
        replay_rejections,
        unread_on_stop,
        retired_before_crash,
        isolation,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct VersionProbeOutcome {
    requested: VersionPair,
    advertised: VersionPair,
    outcome: CallerOutcome,
    refusal: Option<CompatibilityRefusal>,
}

struct C08SimReport {
    transcript: CampaignTranscript,
    incompatibilities: Vec<CompatibilityRefusal>,
    probes: Vec<VersionProbeOutcome>,
    adv_sequence: u64,
    host_restarts: u64,
}

impl C08SimReport {
    fn verify(&self, seed: CampaignSeed) -> Result<(), LawViolation> {
        for probe in &self.probes {
            if probe.requested.wire != probe.advertised.wire {
                if probe.outcome != CallerOutcome::RefusedPreSend(PreSendRefusal::Incompatible)
                    || !matches!(
                        probe.refusal,
                        Some(CompatibilityRefusal::WireVersionMismatch { .. })
                    )
                {
                    return Err(LawViolation {
                        law: CampaignLaw::CaseRefusalsTyped,
                        seed,
                        detail: format!(
                            "C-08 wire-skewed probe requested {:?} against advertised {:?} must refuse WireVersionMismatch, got outcome {:?} refusal {:?}",
                            probe.requested, probe.advertised, probe.outcome, probe.refusal
                        ),
                    });
                }
            } else if probe.requested.schema != probe.advertised.schema {
                if probe.outcome != CallerOutcome::RefusedPreSend(PreSendRefusal::Incompatible)
                    || !matches!(
                        probe.refusal,
                        Some(CompatibilityRefusal::SchemaVersionMismatch { .. })
                    )
                {
                    return Err(LawViolation {
                        law: CampaignLaw::CaseRefusalsTyped,
                        seed,
                        detail: format!(
                            "C-08 schema-skewed probe requested {:?} against advertised {:?} must refuse SchemaVersionMismatch, got outcome {:?} refusal {:?}",
                            probe.requested, probe.advertised, probe.outcome, probe.refusal
                        ),
                    });
                }
            } else if probe.outcome == CallerOutcome::RefusedPreSend(PreSendRefusal::Incompatible)
                || probe.refusal.is_some()
            {
                return Err(LawViolation {
                    law: CampaignLaw::CaseRefusalsTyped,
                    seed,
                    detail: format!(
                        "C-08 matched probe {:?} was wrongly refused as Incompatible ({:?})",
                        probe.requested, probe.refusal
                    ),
                });
            }
        }
        let expected_sequence = 1 + 2 + self.host_restarts;
        if self.adv_sequence != expected_sequence {
            return Err(LawViolation {
                law: CampaignLaw::FaultsExercised,
                seed,
                detail: format!(
                    "C-08 advertisement sequence {} did not match expected {expected_sequence}",
                    self.adv_sequence
                ),
            });
        }
        Ok(())
    }
}

fn send_version_probe(
    cluster: &mut TwoPeerSimCluster,
    probes: &mut Vec<VersionProbeOutcome>,
    versions: VersionPair,
    delta: u64,
) -> Attempt {
    let advertised = cluster.host_versions;
    let before_incompat = cluster.incompatibilities.len();
    let attempt = cluster.call_request_and_settle(SimCallRequest {
        origin: AttemptOrigin::Authorized,
        method: CampaignMethod::Increment(delta),
        versions,
        binding_runtime_override: None,
        stop_primary_after: StopAfterApply::Continue,
    });
    let refusal = if cluster.incompatibilities.len() > before_incompat {
        cluster.incompatibilities.last().copied()
    } else {
        None
    };
    probes.push(VersionProbeOutcome {
        requested: versions,
        advertised,
        outcome: attempt.outcome,
        refusal,
    });
    attempt
}

fn run_c08_sim(seed: CampaignSeed, plan: &FaultPlan) -> C08SimReport {
    let mut cluster = TwoPeerSimCluster::boot(seed);
    let mut probes = Vec::new();
    let roll_schema_step = u8::try_from(1 + (seed.value % 3)).expect("1..=3 fits in u8");
    let roll_wire_step = u8::try_from(
        u64::from(roll_schema_step) + 1 + ((seed.value / 3) % u64::from(5 - roll_schema_step)),
    )
    .expect("2..=5 fits in u8");

    let mut next_fault = 0_usize;
    let faults = plan.faults();
    for step_idx in 0..HEAL_ALL_STEP.0 {
        if step_idx == roll_schema_step {
            cluster.set_host_versions(VersionPair::V1_V2);
        } else if step_idx == roll_wire_step {
            cluster.set_host_versions(VersionPair::V2_V2);
        }

        while next_fault < faults.len() && faults[next_fault].at == SkeletonStep(step_idx) {
            let delta = step_delta(seed, step_idx.wrapping_add(1));
            cluster.execute_fault(faults[next_fault], delta);
            next_fault += 1;
        }

        let delta = step_delta(seed, step_idx.wrapping_add(2));
        if step_idx == 0 {
            let _wire_skew =
                send_version_probe(&mut cluster, &mut probes, VersionPair::V2_V1, delta);
            let _schema_skew =
                send_version_probe(&mut cluster, &mut probes, VersionPair::V1_V2, delta);
            let _matched = send_version_probe(&mut cluster, &mut probes, VersionPair::V1_V1, delta);
        } else if step_idx == roll_schema_step {
            let _old_schema =
                send_version_probe(&mut cluster, &mut probes, VersionPair::V1_V1, delta);
            let _wire_skew =
                send_version_probe(&mut cluster, &mut probes, VersionPair::V2_V2, delta);
            let _matched = send_version_probe(&mut cluster, &mut probes, VersionPair::V1_V2, delta);
        } else if step_idx == roll_wire_step {
            let _old_wire =
                send_version_probe(&mut cluster, &mut probes, VersionPair::V1_V2, delta);
            let _old_schema =
                send_version_probe(&mut cluster, &mut probes, VersionPair::V2_V1, delta);
            let _matched = send_version_probe(&mut cluster, &mut probes, VersionPair::V2_V2, delta);
        } else {
            let current = cluster.host_versions;
            let _matched = send_version_probe(&mut cluster, &mut probes, current, delta);
        }
    }

    while next_fault < faults.len() {
        let delta = step_delta(seed, HEAL_ALL_STEP.0);
        cluster.execute_fault(faults[next_fault], delta);
        next_fault += 1;
    }

    let incompatibilities = cluster.incompatibilities.clone();
    let adv_sequence = cluster.adv_sequence;
    let host_restarts = u64::from(
        cluster
            .generations
            .get(&Peer::Host)
            .copied()
            .unwrap_or(1)
            .saturating_sub(1),
    );
    let transcript = cluster.finish_with_recovery_probe(seed);
    C08SimReport {
        transcript,
        incompatibilities,
        probes,
        adv_sequence,
        host_restarts,
    }
}

fn run_c10_sim(seed: CampaignSeed, plan: &FaultPlan) -> CampaignTranscript {
    let mut cluster = TwoPeerSimCluster::boot(seed);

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
    use super::super::fault::plan_for;
    use super::super::law::{ExpectedSubstrate, judge};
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
        let mut saw_overlap = false;
        for offset in 0_u64..16 {
            let seed = CampaignSeed {
                value: 0x0486_0003_u64.wrapping_add(offset),
                case: CampaignCase::RevocationDuringSaturatedWait,
            };
            let plan = plan_for(seed);
            let report = run_c03_sim(seed, &plan);
            judge(&plan, ExpectedSubstrate::Sim, &report.transcript)
                .unwrap_or_else(|err| panic!("C-03 law violation for {seed:?}: {err}"));
            report
                .verify(seed)
                .unwrap_or_else(|err| panic!("C-03 scenario violation for {seed:?}: {err}"));
            assert!(
                report
                    .transcript
                    .attempts
                    .iter()
                    .any(|attempt| attempt.outcome == CallerOutcome::Denied),
                "C-03 must witness an authenticated Denied outcome under revocation for {seed:?}"
            );
            assert!(
                report
                    .transcript
                    .refusals
                    .iter()
                    .any(|refusal| refusal.kind == HostRefusal::Saturated),
                "C-03 must witness HostRefusal::Saturated on mailbox overflow for {seed:?}"
            );
            if report.overlapped_link_fault == ObservationCheck::Witnessed {
                saw_overlap = true;
            }
        }
        assert!(
            saw_overlap,
            "C-03 must witness at least one seed where a step-0 Partition/Cut overlaps held mailbox saturation"
        );
    }

    #[test]
    fn sim_c04_exercises_stale_session_fencing_and_timer_discard() {
        let mut saw_pre_crash_retirement_with_unread = false;
        for offset in 0_u64..16 {
            let seed = CampaignSeed {
                value: 0x0486_0004_u64.wrapping_add(offset),
                case: CampaignCase::ShutdownDuringPendingRemoteAndDurable,
            };
            let plan = plan_for(seed);
            let report = run_c04_sim(seed, &plan, ReplayEnforcement::Enforced);
            judge(&plan, ExpectedSubstrate::Sim, &report.transcript)
                .unwrap_or_else(|err| panic!("C-04 law violation for {seed:?}: {err}"));
            report
                .verify(seed)
                .unwrap_or_else(|err| panic!("C-04 scenario violation for {seed:?}: {err}"));
            assert_eq!(
                report.timers_fired, 0,
                "gen-1 volatile timer must not fire for {seed:?}"
            );
            assert_eq!(
                report.isolation.stale_req_dropped,
                ObservationCheck::Witnessed,
                "delayed gen-1 request must drop as StaleDestination for {seed:?}"
            );
            assert_eq!(
                report.isolation.stale_runtime_fenced,
                ObservationCheck::Witnessed,
                "stale gen-1 runtime call must be fenced for {seed:?}"
            );
            assert_eq!(
                report.isolation.cross_restart_reply_dropped,
                ObservationCheck::Witnessed,
                "cross-restart delayed gen-1 reply must be dropped for {seed:?}"
            );
            assert_eq!(
                report.isolation.live_stale_reply_rejected,
                ObservationCheck::Witnessed,
                "live Caller must reject duplicate reply while Read #2 is outstanding for {seed:?}"
            );
            assert_eq!(
                report.isolation.live_read_completed,
                ObservationCheck::Witnessed,
                "post-heal Read #2 must complete for {seed:?}"
            );
            if report.retired_before_crash == PrimaryStopPhase::Done && report.unread_on_stop >= 1 {
                saw_pre_crash_retirement_with_unread = true;
            }
        }
        assert!(
            saw_pre_crash_retirement_with_unread,
            "C-04 must witness saturated IncrementAndStop retirement discarding >= 1 unread queued call"
        );
    }

    #[test]
    fn sim_c08_exercises_both_wire_and_schema_version_skew() {
        let mut saw_matched_probe_completed = false;
        for offset in 0_u64..8 {
            let seed = CampaignSeed {
                value: 0x0486_0008_u64.wrapping_add(offset),
                case: CampaignCase::RollingVersionSkew,
            };
            let plan = plan_for(seed);
            let report = run_c08_sim(seed, &plan);
            judge(&plan, ExpectedSubstrate::Sim, &report.transcript)
                .unwrap_or_else(|err| panic!("C-08 law violation for {seed:?}: {err}"));
            report
                .verify(seed)
                .unwrap_or_else(|err| panic!("C-08 scenario violation for {seed:?}: {err}"));
            assert!(
                report.incompatibilities.iter().any(|refusal| matches!(
                    refusal,
                    CompatibilityRefusal::WireVersionMismatch { .. }
                )),
                "C-08 SIM must witness WireVersionMismatch for {seed:?}"
            );
            assert!(
                report.incompatibilities.iter().any(|refusal| matches!(
                    refusal,
                    CompatibilityRefusal::SchemaVersionMismatch { .. }
                )),
                "C-08 SIM must witness SchemaVersionMismatch for {seed:?}"
            );
            if report.probes.iter().any(|probe| {
                probe.requested == probe.advertised
                    && matches!(probe.outcome, CallerOutcome::Completed(_))
            }) {
                saw_matched_probe_completed = true;
            }
        }
        assert!(
            saw_matched_probe_completed,
            "C-08 must complete matched-version probes during the rolling upgrade"
        );
    }

    #[test]
    fn sim_replay_window_inversion_violates_at_most_once_apply() {
        // Automated SIM-host ReplayWindow inversion across multiple seeds proving that
        // bypassing ReplayWindow::inspect/reserve produces duplicate applies caught by
        // CampaignLaw::AtMostOnceApply (complementing live replay.rs mutation checks).
        for offset in 0_u64..8 {
            let seed = CampaignSeed {
                value: 0x0486_0004_u64.wrapping_add(offset),
                case: CampaignCase::ShutdownDuringPendingRemoteAndDurable,
            };
            let plan = plan_for(seed);
            let healthy = run_c04_sim(seed, &plan, ReplayEnforcement::Enforced);
            judge(&plan, ExpectedSubstrate::Sim, &healthy.transcript).unwrap_or_else(|err| {
                panic!("enforced replay window must pass C-04 for {seed:?}: {err}")
            });
            assert!(
                healthy.replay_rejections >= 1,
                "healthy C-04 run must record >= 1 ReplayRejected for {seed:?}"
            );

            let inverted = run_c04_sim(seed, &plan, ReplayEnforcement::BypassedForInversion);
            assert_eq!(
                inverted.replay_rejections, 0,
                "bypassed C-04 run must record 0 ReplayRejected for {seed:?}"
            );
            let Err(violation) = judge(&plan, ExpectedSubstrate::Sim, &inverted.transcript) else {
                panic!("bypassing replay window must fail campaign oracle for {seed:?}");
            };
            assert_eq!(
                violation.law,
                CampaignLaw::AtMostOnceApply,
                "replay-window acceptance inversion must violate AtMostOnceApply for {seed:?}, got {violation}"
            );
        }
    }

    #[test]
    fn sim_c03_c04_scenario_checks_reject_inverted_reports() {
        // C-03: verify rejects a revoked call that did not settle as Denied.
        let c03_seed = CampaignSeed {
            value: 0x0486_0003,
            case: CampaignCase::RevocationDuringSaturatedWait,
        };
        let mut c03_bad = run_c03_sim(c03_seed, &plan_for(c03_seed));
        c03_bad.revoked_while_saturated = CallerOutcome::Uncertain;
        assert_eq!(
            c03_bad
                .verify(c03_seed)
                .expect_err("C-03 verify must reject non-Denied revoked outcome")
                .law,
            CampaignLaw::CaseRefusalsTyped
        );

        // C-04: verify rejects timer leakage, missed isolation checks, and zero unread on stop.
        let c04_seed = CampaignSeed {
            value: 0x0486_0004,
            case: CampaignCase::ShutdownDuringPendingRemoteAndDurable,
        };
        let c04_base = run_c04_sim(c04_seed, &plan_for(c04_seed), ReplayEnforcement::Enforced);
        let mut c04_timer = C04SimReport {
            timers_fired: 1,
            transcript: c04_base.transcript.clone(),
            ..c04_base
        };
        assert_eq!(
            c04_timer
                .verify(c04_seed)
                .expect_err("C-04 verify must reject fired gen-1 timer")
                .law,
            CampaignLaw::FaultsExercised
        );
        c04_timer.timers_fired = 0;
        c04_timer.isolation.live_stale_reply_rejected = ObservationCheck::Missed;
        assert_eq!(
            c04_timer
                .verify(c04_seed)
                .expect_err("C-04 verify must reject missed live stale reply check")
                .law,
            CampaignLaw::RefusedNeverApplied
        );
        c04_timer.isolation.live_stale_reply_rejected = ObservationCheck::Witnessed;
        c04_timer.retired_before_crash = PrimaryStopPhase::Done;
        c04_timer.unread_on_stop = 0;
        assert_eq!(
            c04_timer
                .verify(c04_seed)
                .expect_err("C-04 verify must reject zero unread_on_stop after saturated stop")
                .law,
            CampaignLaw::RefusedNeverApplied
        );
    }

    #[test]
    fn sim_c08_scenario_check_rejects_inverted_reports() {
        // C-08: verify rejects accepted skew, wrong mismatch variant, refused match, and sequence drift.
        let c08_seed = CampaignSeed {
            value: 0x0486_0008,
            case: CampaignCase::RollingVersionSkew,
        };
        let mut c08_bad = run_c08_sim(c08_seed, &plan_for(c08_seed));
        let wire_idx = c08_bad
            .probes
            .iter()
            .position(|probe| probe.requested.wire != probe.advertised.wire)
            .expect("C-08 report includes wire-skewed probe");
        let saved_wire = c08_bad.probes[wire_idx];
        c08_bad.probes[wire_idx].outcome = CallerOutcome::Completed(1);
        assert_eq!(
            c08_bad
                .verify(c08_seed)
                .expect_err("C-08 verify must reject accepted wire-skewed probe")
                .law,
            CampaignLaw::CaseRefusalsTyped
        );
        c08_bad.probes[wire_idx].outcome =
            CallerOutcome::RefusedPreSend(PreSendRefusal::Incompatible);
        c08_bad.probes[wire_idx].refusal = Some(CompatibilityRefusal::SchemaVersionMismatch {
            expected: VERSION_V2,
            advertised: VERSION_V1,
        });
        assert_eq!(
            c08_bad
                .verify(c08_seed)
                .expect_err("C-08 verify must reject wrong refusal variant for wire skew")
                .law,
            CampaignLaw::CaseRefusalsTyped
        );
        c08_bad.probes[wire_idx] = saved_wire;

        let matched_idx = c08_bad
            .probes
            .iter()
            .position(|probe| probe.requested == probe.advertised)
            .expect("C-08 report includes matched probe");
        let saved_matched = c08_bad.probes[matched_idx];
        c08_bad.probes[matched_idx].outcome =
            CallerOutcome::RefusedPreSend(PreSendRefusal::Incompatible);
        assert_eq!(
            c08_bad
                .verify(c08_seed)
                .expect_err("C-08 verify must reject refused matched-version probe")
                .law,
            CampaignLaw::CaseRefusalsTyped
        );
        c08_bad.probes[matched_idx] = saved_matched;

        c08_bad.adv_sequence = c08_bad.adv_sequence.saturating_sub(1);
        assert_eq!(
            c08_bad
                .verify(c08_seed)
                .expect_err("C-08 verify must reject advertisement sequence drift")
                .law,
            CampaignLaw::FaultsExercised
        );
    }
}
