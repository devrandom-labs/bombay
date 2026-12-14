use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use crate::domain::auth::{NodeAid, ProtocolName, ScopedActorId};

use super::Holder;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PlacementMode {
    Static { node: NodeAid },
    Automatic,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplicationMode {
    SingleWriter,
    ReadReplicas,
    MultiWriter,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Durability {
    Volatile,
    Durable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Resources {
    pub cpu_millis: u32,
    pub memory_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FamilyPolicy {
    pub protocol: ProtocolName,
    pub durability: Durability,
    pub resources: Resources,
    pub lease_term: NonZeroU64,
    pub replication: ReplicationMode,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Affinity {
    pub with: BTreeSet<ScopedActorId>,
    pub apart: BTreeSet<ScopedActorId>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct PlacementPolicy<'input> {
    pub mode: PlacementMode,
    pub family: &'input FamilyPolicy,
    pub affinity: Affinity,
}

#[derive(Debug)]
pub struct Candidacy<'input> {
    pub policy: &'input PlacementPolicy<'input>,
    pub candidate: Candidate<'input>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct Candidate<'input> {
    pub holder: &'input Holder,
    pub protocols: &'input BTreeSet<ProtocolName>,
    pub durability: Durability,
    /// Free node capacity from the same authority observation as occupancy.
    pub available: Resources,
    /// Current writer occupancy on this node in the slot's deployment and tenant.
    /// The authority excludes the actor being replaced.
    pub occupants: &'input BTreeMap<ScopedActorId, Affinity>,
}

#[must_use]
#[derive(Debug, Eq, PartialEq)]
pub enum EligibilityRefusal<'input> {
    SelfAffinity,
    ConflictingAffinity(&'input ScopedActorId),
    WrongNode,
    UnsupportedReplication,
    Protocol,
    Durability,
    Cpu,
    Memory,
    MissingAffinity(&'input ScopedActorId),
    AntiAffinity(&'input ScopedActorId),
    OccupantAntiAffinity(&'input ScopedActorId),
}

impl<'input> Candidacy<'input> {
    pub(super) fn eligible(&self, actor: &ScopedActorId) -> Result<(), EligibilityRefusal<'input>> {
        let affinity = &self.policy.affinity;
        if affinity.with.contains(actor) || affinity.apart.contains(actor) {
            return Err(EligibilityRefusal::SelfAffinity);
        }
        if let Some(peer) = affinity.with.intersection(&affinity.apart).next() {
            return Err(EligibilityRefusal::ConflictingAffinity(peer));
        }

        let candidate = &self.candidate;
        if let PlacementMode::Static { node } = &self.policy.mode
            && node != &candidate.holder.node
        {
            return Err(EligibilityRefusal::WrongNode);
        }
        let family = self.policy.family;
        match family.replication {
            ReplicationMode::SingleWriter | ReplicationMode::ReadReplicas => {}
            ReplicationMode::MultiWriter => return Err(EligibilityRefusal::UnsupportedReplication),
        }
        if !candidate.protocols.contains(&family.protocol) {
            return Err(EligibilityRefusal::Protocol);
        }
        if family.durability == Durability::Durable && candidate.durability == Durability::Volatile
        {
            return Err(EligibilityRefusal::Durability);
        }
        if candidate.available.cpu_millis < family.resources.cpu_millis {
            return Err(EligibilityRefusal::Cpu);
        }
        if candidate.available.memory_bytes < family.resources.memory_bytes {
            return Err(EligibilityRefusal::Memory);
        }
        affinity.check_occupants(actor, candidate.occupants)
    }
}

impl Affinity {
    fn check_occupants<'input>(
        &'input self,
        actor: &ScopedActorId,
        occupants: &'input BTreeMap<ScopedActorId, Self>,
    ) -> Result<(), EligibilityRefusal<'input>> {
        if let Some(peer) = self.with.iter().find(|peer| !occupants.contains_key(*peer)) {
            return Err(EligibilityRefusal::MissingAffinity(peer));
        }
        if let Some(peer) = self.apart.iter().find(|peer| occupants.contains_key(*peer)) {
            return Err(EligibilityRefusal::AntiAffinity(peer));
        }
        if let Some((peer, _)) = occupants
            .iter()
            .find(|(_, affinity)| affinity.apart.contains(actor))
        {
            return Err(EligibilityRefusal::OccupantAntiAffinity(peer));
        }
        Ok(())
    }
}
