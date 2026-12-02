use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::time::Duration;

use crate::ports::identity::NodeAid;
use crate::ports::transport::{Datagram, Endpoint};

use super::{HostId, LinkError, LinkState, PacketId};

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct Link {
    pub(super) from: HostId,
    pub(super) to: HostId,
}

#[derive(Clone)]
pub(super) struct Packet {
    pub(super) link: Link,
    pub(super) from: Endpoint,
    pub(super) to: Endpoint,
    pub(super) datagram: Datagram,
    pub(super) due: Duration,
}

pub(super) enum QueueError {
    Capacity,
    Exhausted,
}

pub(super) enum Receipt {
    Received,
    Lost,
}

pub(super) struct Enqueue {
    pub(super) id: PacketId,
    pub(super) receipt: Receipt,
}

pub(super) struct Network {
    nodes: Vec<NodeAid>,
    limit: NonZeroUsize,
    last: u64,
    pub(super) now: Duration,
    packets: BTreeMap<PacketId, Packet>,
    partitions: BTreeSet<Link>,
    lost_receipts: BTreeSet<Link>,
}

impl Network {
    pub(super) fn new(nodes: Vec<NodeAid>, limit: NonZeroUsize) -> Self {
        Self {
            nodes,
            limit,
            last: 0,
            now: Duration::ZERO,
            packets: BTreeMap::new(),
            partitions: BTreeSet::new(),
            lost_receipts: BTreeSet::new(),
        }
    }

    pub(super) fn pending(&self) -> impl Iterator<Item = PacketId> + '_ {
        self.packets.keys().copied()
    }

    pub(super) fn set_link(&mut self, link: Link, state: LinkState) {
        match state {
            LinkState::Connected => {
                self.partitions.remove(&link);
            }
            LinkState::Partitioned => {
                self.partitions.insert(link);
            }
        }
    }

    pub(super) fn link_state(&self, link: Link) -> LinkState {
        if self.partitions.contains(&link) {
            LinkState::Partitioned
        } else {
            LinkState::Connected
        }
    }

    pub(super) fn node(&self, id: HostId) -> Option<&NodeAid> {
        self.nodes.get(id.index())
    }

    pub(super) fn arm_receipt_loss(&mut self, link: Link) {
        self.lost_receipts.insert(link);
    }

    pub(super) fn get(&self, id: PacketId) -> Option<&Packet> {
        self.packets.get(&id)
    }

    pub(super) fn remove(&mut self, id: PacketId) -> Option<Packet> {
        self.packets.remove(&id)
    }

    pub(super) fn delay(&mut self, id: PacketId, until: Duration) {
        if let Some(packet) = self.packets.get_mut(&id) {
            packet.due = until;
        }
    }

    pub(super) fn duplicate(&mut self, packet: Packet) -> Result<PacketId, QueueError> {
        let id = self.allocate()?;
        self.insert(id, packet);
        Ok(id)
    }

    pub(super) fn enqueue(
        &mut self,
        source: HostId,
        from: &Endpoint,
        to: &Endpoint,
        datagram: &Datagram,
    ) -> Result<Enqueue, LinkError> {
        let target = self
            .nodes
            .iter()
            .position(|node| node == to.node())
            .and_then(|index| u32::try_from(index).ok())
            .map(HostId)
            .ok_or(LinkError::UnknownDestination)?;
        let id = self.allocate().map_err(|error| match error {
            QueueError::Capacity => LinkError::PacketCapacity,
            QueueError::Exhausted => LinkError::PacketIdExhausted,
        })?;
        let link = Link {
            from: source,
            to: target,
        };
        self.insert(
            id,
            Packet {
                link,
                from: from.clone(),
                to: to.clone(),
                datagram: datagram.clone(),
                due: self.now,
            },
        );
        let receipt = if self.lost_receipts.remove(&link) {
            Receipt::Lost
        } else {
            Receipt::Received
        };
        Ok(Enqueue { id, receipt })
    }

    fn allocate(&self) -> Result<PacketId, QueueError> {
        if self.packets.len() == self.limit.get() {
            return Err(QueueError::Capacity);
        }
        self.last
            .checked_add(1)
            .map(PacketId)
            .ok_or(QueueError::Exhausted)
    }

    fn insert(&mut self, id: PacketId, packet: Packet) {
        self.last = id.get();
        self.packets.insert(id, packet);
    }
}
