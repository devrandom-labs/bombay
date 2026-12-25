//! Two-peer [`ClusterSimulator`] topology shared by every deterministic campaign cluster:
//! the clock, link states, peer sessions and deferred packets that outlive a host crash.

use core::fmt::Debug;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};

use crate::ports::transport::Endpoint;
use crate::sim::{
    ClusterSimulator, HostId, LinkState, PacketAction, PacketId, ScenarioEvent, ScenarioInput,
    SimHost,
};

use super::super::sim_runner::{PACKET_LIMIT, start_host};
use super::PeerGeneration;
use super::fault::{DirectedLink, Fault, Peer};
use super::law::FaultEvidence;

const CALLER_HOST_ID: HostId = HostId::new(0);
const PRIMARY_HOST_ID: HostId = HostId::new(1);

fn peer_host_id(peer: Peer) -> HostId {
    match peer {
        Peer::Caller => CALLER_HOST_ID,
        Peer::Host => PRIMARY_HOST_ID,
        Peer::Standby | Peer::Authority => {
            panic!("2-peer SIM cluster has no HostId for {peer:?}")
        }
    }
}

pub(super) fn host_id_peer(host: HostId) -> Peer {
    if host == CALLER_HOST_ID {
        Peer::Caller
    } else if host == PRIMARY_HOST_ID {
        Peer::Host
    } else {
        panic!("unknown 2-peer HostId {host:?}")
    }
}

pub(super) fn delivered_packets<Observation>(
    events: Vec<ScenarioEvent<Observation>>,
) -> Vec<PacketId> {
    events
        .into_iter()
        .filter_map(|event| match event {
            ScenarioEvent::Delivered { packet, .. } => Some(packet),
            _ => None,
        })
        .collect()
}

pub(super) struct SimTopology<Host: SimHost> {
    sim: ClusterSimulator<Host>,
    now: Duration,
    endpoints: BTreeMap<Peer, Endpoint>,
    generations: BTreeMap<Peer, u8>,
    link_states: BTreeMap<DirectedLink, LinkState>,
    deferred_packets: BTreeSet<PacketId>,
}

impl<Host: SimHost> SimTopology<Host>
where
    Host::StartupError: Debug,
{
    pub(super) fn boot(caller: Host::Config, host: Host::Config) -> Self {
        let sim = ClusterSimulator::new(vec![caller, host], PACKET_LIMIT)
            .expect("2-peer campaign cluster boots");
        let link_states = [(Peer::Caller, Peer::Host), (Peer::Host, Peer::Caller)]
            .into_iter()
            .map(|(from, to)| {
                let link = DirectedLink::new(from, to).expect("distinct");
                (link, LinkState::Connected)
            })
            .collect();
        let mut topology = Self {
            sim,
            now: Duration::ZERO,
            endpoints: BTreeMap::new(),
            generations: BTreeMap::new(),
            link_states,
            deferred_packets: BTreeSet::new(),
        };
        topology.start(Peer::Caller);
        topology.start(Peer::Host);
        topology
    }

    pub(super) const fn now(&self) -> Duration {
        self.now
    }

    pub(super) fn endpoint(&self, peer: Peer) -> &Endpoint {
        self.endpoints.get(&peer).expect("peer endpoint")
    }

    pub(super) fn generation(&self, peer: Peer) -> u8 {
        *self.generations.get(&peer).expect("peer generation")
    }

    pub(super) fn is_connected(&self, from: Peer, to: Peer) -> bool {
        DirectedLink::new(from, to)
            .ok()
            .and_then(|link| self.link_states.get(&link))
            == Some(&LinkState::Connected)
    }

    #[track_caller]
    fn advance(
        &mut self,
        input: ScenarioInput<Host::Input>,
    ) -> Vec<ScenarioEvent<Host::Observation>> {
        self.sim
            .advance(input)
            .expect("campaign topology accepts the scenario input")
    }

    #[track_caller]
    pub(super) fn local(
        &mut self,
        peer: Peer,
        input: Host::Input,
    ) -> Vec<ScenarioEvent<Host::Observation>> {
        self.advance(ScenarioInput::Local {
            host: peer_host_id(peer),
            input,
        })
    }

    /// Advance the monotonic clock; a `target` that is not in the future does not tick the hosts.
    #[track_caller]
    pub(super) fn advance_clock_to(
        &mut self,
        target: Duration,
    ) -> Vec<ScenarioEvent<Host::Observation>> {
        if target <= self.now {
            return Vec::new();
        }
        self.now = target;
        self.advance(ScenarioInput::AdvanceMonotonic(target))
    }

    /// Pending packets in ordinal order, without the ones held by [`Self::defer`].
    pub(super) fn deliverable(&self) -> Vec<PacketId> {
        self.sim
            .pending()
            .filter(|id| !self.deferred_packets.contains(id))
            .collect()
    }

    /// Deliver one packet, also one that [`Self::defer`] holds.
    #[track_caller]
    pub(super) fn deliver(&mut self, id: PacketId) -> Vec<ScenarioEvent<Host::Observation>> {
        self.deferred_packets.remove(&id);
        self.advance(ScenarioInput::Packet {
            id,
            action: PacketAction::Deliver,
        })
    }

    /// Deliver every deliverable packet, and the packets that those deliveries send, until none is
    /// left.
    pub(super) fn deliver_all_due(&mut self) -> Vec<ScenarioEvent<Host::Observation>> {
        let mut events = Vec::new();
        loop {
            let pending = self.deliverable();
            if pending.is_empty() {
                return events;
            }
            for id in pending {
                events.extend(self.deliver(id));
            }
        }
    }

    #[track_caller]
    pub(super) fn duplicate(&mut self, id: PacketId) -> PacketId {
        self.advance(ScenarioInput::Packet {
            id,
            action: PacketAction::Duplicate,
        })
        .into_iter()
        .find_map(|event| match event {
            ScenarioEvent::Duplicated { copy, .. } => Some(copy),
            _ => None,
        })
        .expect("duplicated packet id")
    }

    #[cfg(feature = "durable")]
    #[track_caller]
    pub(super) fn drop_packet(&mut self, id: PacketId) {
        let _dropped = self.advance(ScenarioInput::Packet {
            id,
            action: PacketAction::Drop,
        });
    }

    #[track_caller]
    pub(super) fn delay(&mut self, id: PacketId, until: Duration) {
        let _delayed = self.advance(ScenarioInput::Packet {
            id,
            action: PacketAction::Delay { until },
        });
    }

    /// Delay a packet and keep it out of [`Self::deliverable`], also after it is due.
    #[track_caller]
    pub(super) fn defer(&mut self, id: PacketId, until: Duration) {
        self.delay(id, until);
        self.deferred_packets.insert(id);
    }

    #[track_caller]
    pub(super) fn lose_next_receipt(&mut self, link: DirectedLink) {
        let _armed = self.advance(ScenarioInput::LoseNextReceipt {
            from: peer_host_id(link.from()),
            to: peer_host_id(link.to()),
        });
    }

    /// Set a directed link and return `1` iff the tracked link state changed
    /// (simulator crashes preserve link state).
    #[track_caller]
    pub(super) fn toggle_link(&mut self, from: Peer, to: Peer, desired: LinkState) -> u8 {
        let link = DirectedLink::new(from, to).expect("distinct peers");
        let _changed = self.advance(ScenarioInput::SetLink {
            from: peer_host_id(from),
            to: peer_host_id(to),
            state: desired,
        });
        let previous = self.link_states.insert(link, desired);
        u8::from(previous != Some(desired))
    }

    fn toggle_pair(&mut self, left: Peer, right: Peer, desired: LinkState) -> FaultEvidence {
        let outbound = self.toggle_link(left, right, desired);
        let inbound = self.toggle_link(right, left, desired);
        FaultEvidence::SimLinkToggled {
            links: outbound + inbound,
        }
    }

    /// Execute a fault that only changes links; `None` for every other fault.
    pub(super) fn execute_link_fault(&mut self, fault: Fault) -> Option<FaultEvidence> {
        match fault {
            Fault::Partition(pair) => {
                Some(self.toggle_pair(pair.left(), pair.right(), LinkState::Partitioned))
            }
            Fault::Cut(link) => Some(FaultEvidence::SimLinkToggled {
                links: self.toggle_link(link.from(), link.to(), LinkState::Partitioned),
            }),
            Fault::Heal(pair) => {
                Some(self.toggle_pair(pair.left(), pair.right(), LinkState::Connected))
            }
            Fault::HealAll => {
                Some(self.toggle_pair(Peer::Caller, Peer::Host, LinkState::Connected))
            }
            Fault::Restart(_)
            | Fault::SimultaneousRestart(_)
            | Fault::DelayNext { .. }
            | Fault::DuplicateNext
            | Fault::LoseNextReceipt(_) => None,
        }
    }

    #[track_caller]
    pub(super) fn crash(&mut self, peer: Peer) {
        let _crashed = self.advance(ScenarioInput::Crash(peer_host_id(peer)));
    }

    /// Start an offline peer in a fresh session and count its new generation.
    pub(super) fn start(&mut self, peer: Peer) -> PeerGeneration {
        let endpoint = start_host(&mut self.sim, peer_host_id(peer));
        self.endpoints.insert(peer, endpoint);
        let counter = self.generations.entry(peer).or_insert(0);
        *counter = counter.checked_add(1).expect("generation fits in u8");
        PeerGeneration {
            peer,
            generation: *counter,
            pid: 0,
        }
    }
}
