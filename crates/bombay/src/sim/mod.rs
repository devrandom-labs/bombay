//! Deterministic multi-host simulation (ADR 0001 Layer 2b).

use std::num::NonZeroUsize;
use std::time::Duration;

use cesr::core::matter::builder::MatterBuilder;
use cesr::core::matter::code::DigestCode;
use keri_events::{Identifier, Said};

use crate::ports::identity::{AuthorityTime, NodeAid, RuntimeSessionId};
use crate::ports::transport::{Datagram, Endpoint, Handoff, TransportPort};

mod network;

use self::network::{Enqueue, Link, Network, QueueError, Receipt};

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/cluster_sim/mod.rs"]
mod tests;

/// The stable index of a host in the scenario topology.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct HostId(u32);

impl HostId {
    /// Select a host by its zero-based configuration index.
    #[must_use]
    pub const fn new(index: u32) -> Self {
        Self(index)
    }

    /// Return the zero-based configuration index.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }

    fn index(self) -> usize {
        self.0 as usize
    }

    fn node(self) -> NodeAid {
        // A fixed simulator namespace and host index form a synthetic node address.
        let mut raw = [0; 32];
        raw[..16].copy_from_slice(b"bombay:sim:host:");
        raw[28..].copy_from_slice(&self.0.to_be_bytes());
        let digest = MatterBuilder::new()
            .with_code(DigestCode::Blake3_256)
            .with_raw(Vec::from(raw))
            .expect("the synthetic node digest is nonempty")
            .build()
            .expect("the synthetic node digest has exactly 32 bytes");
        NodeAid::try_from(Identifier::SelfAddressing(Said::from_matter(digest)))
            .expect("the synthetic node digest has the required CESR size")
    }
}

/// The simulator's unique ordinal for one physical packet copy.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct PacketId(u64);

impl PacketId {
    /// Return the ordinal allocated at enqueue or duplication.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// The one input that can make progress at the host on this turn.
#[derive(Debug)]
pub enum HostInput<Input> {
    /// Inbound bytes and the sender's routing address. Verify the sender through the proof.
    Packet { from: Endpoint, datagram: Datagram },
    /// Explicit work selected by the scenario controller.
    Local(Input),
    /// The new absolute virtual monotonic time.
    Tick(Duration),
}

/// The live host's nonwaiting transport and observation sink for one turn.
pub struct HostStep<'a, Observation> {
    host: HostId,
    endpoint: &'a Endpoint,
    authority: AuthorityTime,
    network: &'a mut Network,
    events: &'a mut Vec<ScenarioEvent<Observation>>,
}

impl<Observation> HostStep<'_, Observation> {
    /// Sample the simulator's current authority clock.
    #[must_use]
    pub fn authority(&self) -> AuthorityTime {
        self.authority
    }

    /// Record evidence produced by the current host session on this turn.
    pub fn observe(&mut self, observation: Observation) {
        self.events.push(ScenarioEvent::Observed {
            host: self.host,
            session: self.endpoint.session().clone(),
            observation,
        });
    }
}

impl<Observation> TransportPort for HostStep<'_, Observation> {
    type Error = LinkError;

    fn try_send(&mut self, to: &Endpoint, datagram: Datagram) -> Handoff<Self::Error> {
        let Enqueue {
            id: packet,
            receipt,
        } = match self
            .network
            .enqueue(self.host, self.endpoint, to, &datagram)
        {
            Ok(packet) => packet,
            Err(cause) => return Handoff::Refused { datagram, cause },
        };
        self.events.push(ScenarioEvent::Enqueued {
            packet,
            from: self.endpoint.clone(),
            to: to.clone(),
            datagram,
        });
        match receipt {
            Receipt::Lost => Handoff::Uncertain {
                cause: LinkError::ReceiptLost,
            },
            Receipt::Received => Handoff::Enqueued,
        }
    }
}

/// A fresh volatile host and its synchronous, explicitly driven turns.
///
/// Keep volatile actor state, admission state and tasks in this value so the
/// simulator can finish discarding them at a crash. Each turn must return
/// without waiting for an unscheduled input, clock advance or outside service.
pub trait SimHost: Sized {
    /// Configuration available again on each boot.
    type Config;
    /// Controller-selected work for a running host.
    type Input;
    /// Evidence emitted at a turn boundary.
    type Observation;
    /// The original startup failure.
    type StartupError;

    /// Start a fresh host at the supplied session and monotonic time.
    ///
    /// # Errors
    ///
    /// Returns the host's startup error.
    fn boot(
        config: &Self::Config,
        endpoint: &Endpoint,
        now: Duration,
    ) -> Result<Self, Self::StartupError>;

    /// Handle exactly one selected input and record its observable progress.
    fn advance(
        &mut self,
        input: HostInput<Self::Input>,
        step: &mut HostStep<'_, Self::Observation>,
    );
}

struct HostSlot<Host: SimHost> {
    config: Host::Config,
    generation: u64,
    state: HostState<Host>,
}

enum HostState<Host> {
    Down,
    Running { endpoint: Endpoint, host: Host },
}

/// The state of a directed network link.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LinkState {
    /// Due packets can reach a live destination session.
    Connected,
    /// An attempted delivery drops that packet.
    Partitioned,
}

/// An explicit schedule decision for one pending packet.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PacketAction {
    /// Remove a due packet and attempt delivery.
    Deliver,
    /// Set the earliest eligible monotonic delivery time.
    Delay { until: Duration },
    /// Remove the packet without delivery.
    Drop,
    /// Queue an additional copy with the same endpoints, bytes and eligibility.
    Duplicate,
}

/// One controller action in a reproducible scenario.
#[derive(Debug)]
pub enum ScenarioInput<Input> {
    /// Boot an offline host with a fresh session.
    Start(HostId),
    /// Synchronously discard the running host and its volatile state.
    Crash(HostId),
    /// Change a directed link.
    SetLink {
        from: HostId,
        to: HostId,
        state: LinkState,
    },
    /// Hide the next successful enqueue receipt on a directed link.
    LoseNextReceipt { from: HostId, to: HostId },
    /// Set the absolute monotonic time and tick running hosts in topology order.
    AdvanceMonotonic(Duration),
    /// Set the independent authority clock.
    AdvanceAuthority(AuthorityTime),
    /// Apply a decision to the selected packet.
    Packet { id: PacketId, action: PacketAction },
    /// Advance a specific running host with local work.
    Local { host: HostId, input: Input },
}

/// Why the simulator refused a controller action.
#[derive(Debug, thiserror::Error)]
pub enum ScenarioError<StartupError> {
    /// The configuration has no such host.
    #[error("unknown host {0:?}")]
    UnknownHost(HostId),
    /// Too many hosts for stable topology indices.
    #[error("too many hosts for the topology index")]
    TooManyHosts,
    /// A start action selected an already running host.
    #[error("host {0:?} is already running")]
    AlreadyRunning(HostId),
    /// The requested action requires a running host.
    #[error("host {0:?} is down")]
    AlreadyDown(HostId),
    /// This host has no fresh session identifiers left.
    #[error("host {0:?} has exhausted its session identifiers")]
    SessionExhausted(HostId),
    /// An absolute clock input would move its clock backward.
    #[error("clock cannot move backward")]
    ClockRegression,
    /// The named packet is absent from the pending queue.
    #[error("packet {0:?} is not pending")]
    UnknownPacket(PacketId),
    /// A delivery was attempted before the packet's eligibility time.
    #[error("packet {0:?} is not due")]
    NotDue(PacketId),
    /// The requested delay precedes now or the packet's current eligibility.
    #[error("delay for packet {0:?} would move backward")]
    DelayRegression(PacketId),
    /// The pending queue is full.
    #[error("packet queue is full")]
    PacketCapacity,
    /// No distinct packet ordinal remains.
    #[error("packet identifiers are exhausted")]
    PacketIdExhausted,
    /// The host refused startup and remains offline.
    #[error("host {host:?} failed to start")]
    Startup {
        host: HostId,
        #[source]
        cause: StartupError,
    },
}

/// What prevented a pending copy from reaching its destination.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DropReason {
    /// The schedule explicitly removed the packet.
    Scheduled,
    /// The directed link was partitioned at attempted delivery.
    Partitioned,
    /// No session was running at the destination.
    DestinationDown,
    /// A different session was running at the destination.
    StaleDestination,
}

/// The simulator's original cause for refusal or uncertainty at submission.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum LinkError {
    /// The endpoint names a node outside this topology.
    #[error("unknown destination node")]
    UnknownDestination,
    /// The bounded pending queue could not accept the datagram.
    #[error("packet queue is full")]
    PacketCapacity,
    /// The simulator could not assign another distinct packet ordinal.
    #[error("packet identifiers are exhausted")]
    PacketIdExhausted,
    /// Custody was taken but the sender did not receive the receipt.
    #[error("local enqueue receipt was lost")]
    ReceiptLost,
}

/// Ordered observations produced by a successful scenario action.
#[derive(Debug, Eq, PartialEq)]
pub enum ScenarioEvent<Observation> {
    /// A fresh host session became live.
    Started { host: HostId, endpoint: Endpoint },
    /// A running session was discarded.
    Crashed {
        host: HostId,
        session: RuntimeSessionId,
    },
    /// The monotonic clock was advanced before ticking any host.
    TickAdvanced(Duration),
    /// The authority clock was advanced.
    AuthorityAdvanced(AuthorityTime),
    /// A directed link's state was assigned.
    LinkChanged {
        from: HostId,
        to: HostId,
        state: LinkState,
    },
    /// The next successful enqueue on this directed link will lose its receipt.
    ReceiptLossArmed { from: HostId, to: HostId },
    /// Local transport custody was taken for these exact bytes and route.
    Enqueued {
        packet: PacketId,
        from: Endpoint,
        to: Endpoint,
        datagram: Datagram,
    },
    /// The packet will be eligible at the specified time.
    Delayed { packet: PacketId, until: Duration },
    /// Another physical copy with its own ordinal entered custody.
    Duplicated { original: PacketId, copy: PacketId },
    /// A physical copy reached its terminal disposition without delivery.
    Dropped {
        packet: PacketId,
        reason: DropReason,
    },
    /// Delivery reached the exact live destination session before its turn.
    Delivered {
        packet: PacketId,
        host: HostId,
        session: RuntimeSessionId,
    },
    /// The live host emitted this observation.
    Observed {
        host: HostId,
        session: RuntimeSessionId,
        observation: Observation,
    },
}

/// Owns isolated volatile hosts, a bounded network, and two virtual clocks.
///
/// The simulator advances only through calls to [`Self::advance`]. A pending
/// packet retains its original destination session across crashes and restarts.
pub struct ClusterSimulator<Host: SimHost> {
    slots: Vec<HostSlot<Host>>,
    network: Network,
    authority: AuthorityTime,
}

impl<Host: SimHost> ClusterSimulator<Host> {
    /// Configure offline hosts in stable index order, at zero on both clocks.
    ///
    /// # Errors
    ///
    /// Returns [`ScenarioError::TooManyHosts`] if topology indices cannot fit.
    pub fn new(
        configs: Vec<Host::Config>,
        packet_limit: NonZeroUsize,
    ) -> Result<Self, ScenarioError<Host::StartupError>> {
        let Ok(count) = u32::try_from(configs.len()) else {
            return Err(ScenarioError::TooManyHosts);
        };
        let nodes = (0..count).map(|index| HostId(index).node()).collect();
        let network = Network::new(nodes, packet_limit);
        let slots = configs
            .into_iter()
            .map(|config| HostSlot {
                config,
                generation: 0,
                state: HostState::Down,
            })
            .collect();
        Ok(Self {
            slots,
            network,
            authority: AuthorityTime(0),
        })
    }

    /// Iterate all pending copies in ordinal order, including delayed packets.
    pub fn pending(&self) -> impl Iterator<Item = PacketId> + '_ {
        self.network.pending()
    }

    /// Apply one explicit action and return its ordered observations.
    ///
    /// # Errors
    ///
    /// Refuses invalid topology, lifecycle, clock or packet actions. A failed
    /// boot consumes its assigned session but leaves the host offline.
    pub fn advance(
        &mut self,
        input: ScenarioInput<Host::Input>,
    ) -> Result<Vec<ScenarioEvent<Host::Observation>>, ScenarioError<Host::StartupError>> {
        let mut events = Vec::new();
        match input {
            ScenarioInput::Start(host) => events.push(self.start(host)?),
            ScenarioInput::Crash(host) => events.push(self.crash(host)?),
            ScenarioInput::SetLink { from, to, state } => {
                let link = self.link(from, to)?;
                self.network.set_link(link, state);
                events.push(ScenarioEvent::LinkChanged { from, to, state });
            }
            ScenarioInput::LoseNextReceipt { from, to } => {
                let link = self.link(from, to)?;
                self.network.arm_receipt_loss(link);
                events.push(ScenarioEvent::ReceiptLossArmed { from, to });
            }
            ScenarioInput::AdvanceMonotonic(now) => self.tick(now, &mut events)?,
            ScenarioInput::AdvanceAuthority(now) => {
                if now < self.authority {
                    return Err(ScenarioError::ClockRegression);
                }
                self.authority = now;
                events.push(ScenarioEvent::AuthorityAdvanced(now));
            }
            ScenarioInput::Packet { id, action } => self.packet(id, action, &mut events)?,
            ScenarioInput::Local { host, input } => {
                let slot = self
                    .slots
                    .get_mut(host.index())
                    .ok_or(ScenarioError::UnknownHost(host))?;
                let HostState::Running {
                    endpoint,
                    host: runtime,
                } = &mut slot.state
                else {
                    return Err(ScenarioError::AlreadyDown(host));
                };
                let mut step = HostStep {
                    host,
                    endpoint,
                    authority: self.authority,
                    network: &mut self.network,
                    events: &mut events,
                };
                runtime.advance(HostInput::Local(input), &mut step);
            }
        }
        Ok(events)
    }

    fn link(&self, from: HostId, to: HostId) -> Result<Link, ScenarioError<Host::StartupError>> {
        for host in [from, to] {
            if host.index() >= self.slots.len() {
                return Err(ScenarioError::UnknownHost(host));
            }
        }
        Ok(Link { from, to })
    }

    fn start(
        &mut self,
        id: HostId,
    ) -> Result<ScenarioEvent<Host::Observation>, ScenarioError<Host::StartupError>> {
        let node = self
            .network
            .node(id)
            .ok_or(ScenarioError::UnknownHost(id))?;
        let slot = self
            .slots
            .get_mut(id.index())
            .ok_or(ScenarioError::UnknownHost(id))?;
        if matches!(slot.state, HostState::Running { .. }) {
            return Err(ScenarioError::AlreadyRunning(id));
        }
        slot.generation = slot
            .generation
            .checked_add(1)
            .ok_or(ScenarioError::SessionExhausted(id))?;
        // Both counters are formatted as decimal, so the name meets the identity name limits.
        let session = RuntimeSessionId::try_from(
            format!("sim-{}-{}", id.get(), slot.generation).into_boxed_str(),
        )
        .expect("the host index and boot generation produce a short ASCII session name");
        let endpoint = Endpoint::new(node.clone(), session);
        let host = Host::boot(&slot.config, &endpoint, self.network.now)
            .map_err(|cause| ScenarioError::Startup { host: id, cause })?;
        slot.state = HostState::Running {
            endpoint: endpoint.clone(),
            host,
        };
        Ok(ScenarioEvent::Started { host: id, endpoint })
    }

    fn crash(
        &mut self,
        id: HostId,
    ) -> Result<ScenarioEvent<Host::Observation>, ScenarioError<Host::StartupError>> {
        let slot = self
            .slots
            .get_mut(id.index())
            .ok_or(ScenarioError::UnknownHost(id))?;
        match std::mem::replace(&mut slot.state, HostState::Down) {
            HostState::Down => Err(ScenarioError::AlreadyDown(id)),
            HostState::Running { endpoint, host } => {
                drop(host);
                Ok(ScenarioEvent::Crashed {
                    host: id,
                    session: endpoint.session().clone(),
                })
            }
        }
    }

    fn tick(
        &mut self,
        now: Duration,
        events: &mut Vec<ScenarioEvent<Host::Observation>>,
    ) -> Result<(), ScenarioError<Host::StartupError>> {
        if now < self.network.now {
            return Err(ScenarioError::ClockRegression);
        }
        self.network.now = now;
        events.push(ScenarioEvent::TickAdvanced(now));
        for (id, slot) in (0..).zip(&mut self.slots) {
            if let HostState::Running { endpoint, host } = &mut slot.state {
                let mut step = HostStep {
                    host: HostId(id),
                    endpoint,
                    authority: self.authority,
                    network: &mut self.network,
                    events,
                };
                host.advance(HostInput::Tick(now), &mut step);
            }
        }
        Ok(())
    }

    fn packet(
        &mut self,
        id: PacketId,
        action: PacketAction,
        events: &mut Vec<ScenarioEvent<Host::Observation>>,
    ) -> Result<(), ScenarioError<Host::StartupError>> {
        let packet = self
            .network
            .get(id)
            .ok_or(ScenarioError::UnknownPacket(id))?;
        let event = match action {
            PacketAction::Delay { until } => {
                if until < packet.due || until < self.network.now {
                    return Err(ScenarioError::DelayRegression(id));
                }
                self.network.delay(id, until);
                ScenarioEvent::Delayed { packet: id, until }
            }
            PacketAction::Drop => {
                self.network.remove(id);
                ScenarioEvent::Dropped {
                    packet: id,
                    reason: DropReason::Scheduled,
                }
            }
            PacketAction::Duplicate => {
                let copy = self
                    .network
                    .duplicate(packet.clone())
                    .map_err(|error| match error {
                        QueueError::Capacity => ScenarioError::PacketCapacity,
                        QueueError::Exhausted => ScenarioError::PacketIdExhausted,
                    })?;
                ScenarioEvent::Duplicated { original: id, copy }
            }
            PacketAction::Deliver => return self.deliver(id, events),
        };
        events.push(event);
        Ok(())
    }

    fn deliver(
        &mut self,
        id: PacketId,
        events: &mut Vec<ScenarioEvent<Host::Observation>>,
    ) -> Result<(), ScenarioError<Host::StartupError>> {
        let packet = self
            .network
            .get(id)
            .ok_or(ScenarioError::UnknownPacket(id))?;
        if self.network.now < packet.due {
            return Err(ScenarioError::NotDue(id));
        }
        let link = packet.link;
        let slot = self
            .slots
            .get_mut(link.to.index())
            .ok_or(ScenarioError::UnknownHost(link.to))?;
        let link_state = self.network.link_state(link);
        let packet = self
            .network
            .remove(id)
            .ok_or(ScenarioError::UnknownPacket(id))?;
        let reason = match &mut slot.state {
            _ if link_state == LinkState::Partitioned => DropReason::Partitioned,
            HostState::Down => DropReason::DestinationDown,
            HostState::Running { endpoint, .. } if endpoint != &packet.to => {
                DropReason::StaleDestination
            }
            HostState::Running { endpoint, host } => {
                events.push(ScenarioEvent::Delivered {
                    packet: id,
                    host: link.to,
                    session: endpoint.session().clone(),
                });
                let mut step = HostStep {
                    host: link.to,
                    endpoint,
                    authority: self.authority,
                    network: &mut self.network,
                    events,
                };
                host.advance(
                    HostInput::Packet {
                        from: packet.from,
                        datagram: packet.datagram,
                    },
                    &mut step,
                );
                return Ok(());
            }
        };
        events.push(ScenarioEvent::Dropped { packet: id, reason });
        Ok(())
    }
}
