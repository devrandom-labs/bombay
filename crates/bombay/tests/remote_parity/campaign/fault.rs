//! `FAIL-10` fault vocabulary, validated ACL/plan constructors, and seeded
//! `FaultPlan` generator over `ChaCha` [`TestRng`].

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU8;

use proptest::prelude::Rng;
use proptest::test_runner::{RngAlgorithm, TestRng};
use serde::{Deserialize, Serialize};

use super::{CampaignCase, CampaignSeed};

/// Maximum number of faults allowed in a single [`FaultPlan`].
pub(super) const FAULT_LIMIT: usize = 12;

/// Maximum skeleton step index before the trailing [`Fault::HealAll`].
const MAX_ACTIVE_STEP: u8 = 6;

/// Skeleton step at which the trailing [`Fault::HealAll`] runs.
pub(super) const HEAL_ALL_STEP: SkeletonStep = SkeletonStep(MAX_ACTIVE_STEP + 1);

/// Logical peer roles participating in `C-01..C-10` topologies.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum Peer {
    Caller,
    Host,
    Standby,
    Authority,
}

/// Execution substrate kind for filtering SIM-only fault requirements.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SubstrateKind {
    Sim,
    Live,
}

/// Error returned when a pair or directed link names the same peer twice.
#[derive(Debug, Eq, PartialEq, thiserror::Error)]
#[error("a link or pair needs two different peers, got {0:?} twice")]
pub(super) struct SamePeer(pub(super) Peer);

/// Error returned when constructing or deserializing an invalid [`FaultPlan`].
#[derive(Debug, Eq, PartialEq, thiserror::Error)]
pub(super) enum FaultPlanError {
    #[error("fault plan exceeds limit {limit}: got {len}")]
    TooMany { len: usize, limit: usize },
    #[error("fault plan must end with HealAll")]
    MissingTrailingHeal,
    #[error("fault {index} step {found:?} precedes previous step {previous:?}")]
    NonMonotonicStep {
        index: usize,
        previous: SkeletonStep,
        found: SkeletonStep,
    },
    #[error("fault {index} step {found:?} exceeds max step {max:?}")]
    StepOutOfBounds {
        index: usize,
        found: SkeletonStep,
        max: SkeletonStep,
    },
    #[error("HealAll may only appear once at the end of a fault plan, found at index {index}")]
    EmbeddedHealAll { index: usize },
}

#[derive(Deserialize, Serialize)]
struct RawPair {
    left: Peer,
    right: Peer,
}

/// Two distinct unordered peers; fields private, validated on `new` and `#[serde(try_from)]`.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(try_from = "RawPair", into = "RawPair")]
pub(super) struct DistinctPair {
    left: Peer,
    right: Peer,
}

impl DistinctPair {
    pub(super) fn new(left: Peer, right: Peer) -> Result<Self, SamePeer> {
        if left == right {
            return Err(SamePeer(left));
        }
        if left < right {
            Ok(Self { left, right })
        } else {
            Ok(Self {
                left: right,
                right: left,
            })
        }
    }

    #[must_use]
    pub(super) const fn left(self) -> Peer {
        self.left
    }

    #[must_use]
    pub(super) const fn right(self) -> Peer {
        self.right
    }
}

impl TryFrom<RawPair> for DistinctPair {
    type Error = SamePeer;

    fn try_from(raw: RawPair) -> Result<Self, Self::Error> {
        Self::new(raw.left, raw.right)
    }
}

impl From<DistinctPair> for RawPair {
    fn from(pair: DistinctPair) -> Self {
        Self {
            left: pair.left,
            right: pair.right,
        }
    }
}

#[derive(Deserialize, Serialize)]
struct RawLink {
    from: Peer,
    to: Peer,
}

/// Directed link `from -> to`; fields private, validated on `new` and `#[serde(try_from)]`.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(try_from = "RawLink", into = "RawLink")]
pub(super) struct DirectedLink {
    from: Peer,
    to: Peer,
}

impl DirectedLink {
    pub(super) fn new(from: Peer, to: Peer) -> Result<Self, SamePeer> {
        if from == to {
            return Err(SamePeer(from));
        }
        Ok(Self { from, to })
    }

    #[must_use]
    pub(super) const fn from(self) -> Peer {
        self.from
    }

    #[must_use]
    pub(super) const fn to(self) -> Peer {
        self.to
    }
}

impl TryFrom<RawLink> for DirectedLink {
    type Error = SamePeer;

    fn try_from(raw: RawLink) -> Result<Self, Self::Error> {
        Self::new(raw.from, raw.to)
    }
}

impl From<DirectedLink> for RawLink {
    fn from(link: DirectedLink) -> Self {
        Self {
            from: link.from,
            to: link.to,
        }
    }
}

/// Error returned when constructing or deserializing an invalid [`RestrictedAcl`].
#[derive(Debug, Eq, PartialEq, thiserror::Error)]
pub(super) enum RestrictedAclError {
    #[error("restricted router ACL requires at least one rule")]
    EmptyRules,
    #[error("ACL rule {index} requires at least one subject ZenohId")]
    EmptySubjects { index: usize },
    #[error("ACL rule {index} requires a non-empty target node AID")]
    MissingTargetAid { index: usize },
}

/// Direction of one Zenoh `access_control` deny block.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum AclDirection {
    DenyIngress,
    DenyEgress,
}

/// One Zenoh `access_control` block scoped by non-empty `subject_zids` and `target_node_aid`
/// covering both `bombay/v1/mesh/*/<target_node_aid>/**` and `bombay/v1-disc/*/<target_node_aid>`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct AclBlock {
    pub(super) subject_zids: Vec<String>,
    pub(super) target_node_aid: String,
    pub(super) direction: AclDirection,
}

/// Non-empty Zenoh `access_control` rule set with non-empty `subject_zids` per block;
/// fields private, validated via `new` and `#[serde(try_from)]`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "Vec<AclBlock>", into = "Vec<AclBlock>")]
pub(super) struct RestrictedAcl {
    rules: Vec<AclBlock>,
}

impl RestrictedAcl {
    pub(super) fn new(rules: Vec<AclBlock>) -> Result<Self, RestrictedAclError> {
        if rules.is_empty() {
            return Err(RestrictedAclError::EmptyRules);
        }
        for (index, block) in rules.iter().enumerate() {
            if block.subject_zids.is_empty() {
                return Err(RestrictedAclError::EmptySubjects { index });
            }
            if block.target_node_aid.trim().is_empty() {
                return Err(RestrictedAclError::MissingTargetAid { index });
            }
        }
        Ok(Self { rules })
    }

    #[must_use]
    pub(super) fn rules(&self) -> &[AclBlock] {
        &self.rules
    }
}

impl TryFrom<Vec<AclBlock>> for RestrictedAcl {
    type Error = RestrictedAclError;

    fn try_from(rules: Vec<AclBlock>) -> Result<Self, Self::Error> {
        Self::new(rules)
    }
}

impl From<RestrictedAcl> for Vec<AclBlock> {
    fn from(acl: RestrictedAcl) -> Self {
        acl.rules
    }
}

/// Effective ACL policy active on a live router child.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum RouterPolicy {
    Open,
    Restricted(RestrictedAcl),
}

/// One concrete network, crash, or packet fault injected into a campaign run.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Fault {
    Partition(DistinctPair),
    Cut(DirectedLink),
    Heal(DistinctPair),
    HealAll,
    Restart(Peer),
    SimultaneousRestart(DistinctPair),
    DelayNext { seconds: NonZeroU8 },
    DuplicateNext,
    LoseNextReceipt(DirectedLink),
}

/// Coarse category of a [`Fault`], used to verify per-case required fault coverage.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum FaultKind {
    Partition,
    Cut,
    Heal,
    Restart,
    SimultaneousRestart,
    Delay,
    Duplicate,
    ReceiptLoss,
}

impl Fault {
    #[must_use]
    pub(super) const fn kind(self) -> FaultKind {
        match self {
            Self::Partition(_) => FaultKind::Partition,
            Self::Cut(_) => FaultKind::Cut,
            Self::Heal(_) | Self::HealAll => FaultKind::Heal,
            Self::Restart(_) => FaultKind::Restart,
            Self::SimultaneousRestart(_) => FaultKind::SimultaneousRestart,
            Self::DelayNext { .. } => FaultKind::Delay,
            Self::DuplicateNext => FaultKind::Duplicate,
            Self::LoseNextReceipt(_) => FaultKind::ReceiptLoss,
        }
    }

    /// Whether this fault kills the caller process.
    #[must_use]
    pub(super) const fn crashes_caller(self) -> bool {
        match self {
            Self::Restart(peer) => matches!(peer, Peer::Caller),
            Self::SimultaneousRestart(pair) => {
                matches!(pair.left(), Peer::Caller) || matches!(pair.right(), Peer::Caller)
            }
            Self::Partition(_)
            | Self::Cut(_)
            | Self::Heal(_)
            | Self::HealAll
            | Self::DelayNext { .. }
            | Self::DuplicateNext
            | Self::LoseNextReceipt(_) => false,
        }
    }

    /// Whether this fault kills the host process.
    #[must_use]
    pub(super) const fn crashes_host(self) -> bool {
        match self {
            Self::Restart(peer) => matches!(peer, Peer::Host),
            Self::SimultaneousRestart(pair) => {
                matches!(pair.left(), Peer::Host) || matches!(pair.right(), Peer::Host)
            }
            Self::Partition(_)
            | Self::Cut(_)
            | Self::Heal(_)
            | Self::HealAll
            | Self::DelayNext { .. }
            | Self::DuplicateNext
            | Self::LoseNextReceipt(_) => false,
        }
    }

    #[must_use]
    pub(super) const fn is_sim_only(self) -> bool {
        matches!(
            self,
            Self::DelayNext { .. } | Self::DuplicateNext | Self::LoseNextReceipt(_)
        )
    }
}

/// Logical step index inside a case skeleton where a fault is triggered.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) struct SkeletonStep(pub(super) u8);

/// One fault bound to its scheduled [`SkeletonStep`].
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct PlacedFault {
    pub(super) at: SkeletonStep,
    pub(super) fault: Fault,
}

/// Bounded fault schedule (`<= FAULT_LIMIT` faults) always ending in [`Fault::HealAll`];
/// fields private, validated via `new` and `#[serde(try_from)]`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "Vec<PlacedFault>", into = "Vec<PlacedFault>")]
pub(super) struct FaultPlan {
    faults: Vec<PlacedFault>,
}

impl FaultPlan {
    pub(super) fn new(faults: Vec<PlacedFault>) -> Result<Self, FaultPlanError> {
        if faults.len() > FAULT_LIMIT {
            return Err(FaultPlanError::TooMany {
                len: faults.len(),
                limit: FAULT_LIMIT,
            });
        }
        let Some(last_idx) = faults.len().checked_sub(1) else {
            return Err(FaultPlanError::MissingTrailingHeal);
        };
        if faults[last_idx].fault != Fault::HealAll {
            return Err(FaultPlanError::MissingTrailingHeal);
        }
        let mut prev_step: Option<SkeletonStep> = None;
        for (index, placed) in faults.iter().enumerate() {
            if placed.at > HEAL_ALL_STEP {
                return Err(FaultPlanError::StepOutOfBounds {
                    index,
                    found: placed.at,
                    max: HEAL_ALL_STEP,
                });
            }
            if let Some(previous) = prev_step
                && placed.at < previous
            {
                return Err(FaultPlanError::NonMonotonicStep {
                    index,
                    previous,
                    found: placed.at,
                });
            }
            if index < last_idx && placed.fault == Fault::HealAll {
                return Err(FaultPlanError::EmbeddedHealAll { index });
            }
            prev_step = Some(placed.at);
        }
        Ok(Self { faults })
    }

    #[must_use]
    pub(super) fn faults(&self) -> &[PlacedFault] {
        &self.faults
    }
}

impl TryFrom<Vec<PlacedFault>> for FaultPlan {
    type Error = FaultPlanError;

    fn try_from(faults: Vec<PlacedFault>) -> Result<Self, Self::Error> {
        Self::new(faults)
    }
}

impl From<FaultPlan> for Vec<PlacedFault> {
    fn from(plan: FaultPlan) -> Self {
        plan.faults
    }
}

/// Projection of a [`FaultPlan`] onto live OS-binary peers plus the SIM-only faults omitted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct LiveFaultPlan {
    pub(super) faults: Vec<PlacedFault>,
    pub(super) sim_only: Vec<PlacedFault>,
}

/// Split a [`FaultPlan`] into live-executable faults and SIM-only skipped faults.
#[must_use]
pub(super) fn for_live(plan: &FaultPlan) -> LiveFaultPlan {
    let mut faults = Vec::with_capacity(plan.faults.len());
    let mut sim_only = Vec::new();
    for placed in &plan.faults {
        if placed.fault.is_sim_only() {
            sim_only.push(*placed);
        } else {
            faults.push(*placed);
        }
    }
    LiveFaultPlan { faults, sim_only }
}

/// Required fault kinds that every run of `(case, substrate)` must execute.
#[must_use]
pub(super) fn required_faults(case: CampaignCase, substrate: SubstrateKind) -> BTreeSet<FaultKind> {
    let mut kinds: BTreeSet<FaultKind> = match case {
        CampaignCase::CommitThenCrashDuringRelocation => [
            FaultKind::Restart,
            FaultKind::Partition,
            FaultKind::Cut,
            FaultKind::Heal,
            FaultKind::ReceiptLoss,
            FaultKind::Duplicate,
        ]
        .into_iter()
        .collect(),
        CampaignCase::PartitionSplitBrainAttempt => [
            FaultKind::Partition,
            FaultKind::Cut,
            FaultKind::Heal,
            FaultKind::Restart,
            FaultKind::Delay,
        ]
        .into_iter()
        .collect(),
        CampaignCase::RevocationDuringSaturatedWait => [
            FaultKind::Partition,
            FaultKind::Cut,
            FaultKind::Heal,
            FaultKind::Delay,
            FaultKind::ReceiptLoss,
        ]
        .into_iter()
        .collect(),
        CampaignCase::ShutdownDuringPendingRemoteAndDurable => [
            FaultKind::Restart,
            FaultKind::SimultaneousRestart,
            FaultKind::Partition,
            FaultKind::Cut,
            FaultKind::Heal,
            FaultKind::Duplicate,
        ]
        .into_iter()
        .collect(),
        CampaignCase::CrashBetweenCommitAndRelay => [
            FaultKind::Restart,
            FaultKind::SimultaneousRestart,
            FaultKind::Partition,
            FaultKind::Cut,
            FaultKind::Heal,
            FaultKind::Duplicate,
            FaultKind::ReceiptLoss,
        ]
        .into_iter()
        .collect(),
        CampaignCase::IncompatiblePersistedStateAndMissedWake => [
            FaultKind::Restart,
            FaultKind::Partition,
            FaultKind::Heal,
            FaultKind::Delay,
        ]
        .into_iter()
        .collect(),
        CampaignCase::DuplicateNodeKeyMount | CampaignCase::StaleBackupRestore => {
            [FaultKind::Restart, FaultKind::Partition, FaultKind::Heal]
                .into_iter()
                .collect()
        }
        CampaignCase::RollingVersionSkew => [
            FaultKind::Restart,
            FaultKind::Partition,
            FaultKind::Cut,
            FaultKind::Heal,
            FaultKind::Delay,
        ]
        .into_iter()
        .collect(),
        CampaignCase::InvalidIdentityAndAbsentActorFlood => [
            FaultKind::Partition,
            FaultKind::Cut,
            FaultKind::Heal,
            FaultKind::Restart,
            FaultKind::Duplicate,
            FaultKind::Delay,
        ]
        .into_iter()
        .collect(),
    };

    if substrate == SubstrateKind::Live {
        kinds.remove(&FaultKind::Delay);
        kinds.remove(&FaultKind::Duplicate);
        kinds.remove(&FaultKind::ReceiptLoss);
    }
    kinds
}

/// Active peer topology for a given [`CampaignCase`].
#[must_use]
pub(super) const fn active_peers(case: CampaignCase) -> &'static [Peer] {
    match case {
        CampaignCase::CommitThenCrashDuringRelocation
        | CampaignCase::PartitionSplitBrainAttempt => {
            &[Peer::Caller, Peer::Host, Peer::Standby, Peer::Authority]
        }
        CampaignCase::StaleBackupRestore => &[Peer::Caller, Peer::Host, Peer::Authority],
        CampaignCase::RevocationDuringSaturatedWait
        | CampaignCase::ShutdownDuringPendingRemoteAndDurable
        | CampaignCase::CrashBetweenCommitAndRelay
        | CampaignCase::IncompatiblePersistedStateAndMissedWake
        | CampaignCase::DuplicateNodeKeyMount
        | CampaignCase::RollingVersionSkew
        | CampaignCase::InvalidIdentityAndAbsentActorFlood => &[Peer::Caller, Peer::Host],
    }
}

/// Verify that every peer named inside `fault` belongs to `active_peers(case)`.
#[must_use]
pub(super) fn fault_peers_active(case: CampaignCase, fault: Fault) -> bool {
    let peers = active_peers(case);
    match fault {
        Fault::Partition(pair) | Fault::Heal(pair) | Fault::SimultaneousRestart(pair) => {
            peers.contains(&pair.left()) && peers.contains(&pair.right())
        }
        Fault::Cut(link) | Fault::LoseNextReceipt(link) => {
            peers.contains(&link.from()) && peers.contains(&link.to())
        }
        Fault::Restart(peer) => peers.contains(&peer),
        Fault::HealAll | Fault::DelayNext { .. } | Fault::DuplicateNext => true,
    }
}

fn rng_for(seed: CampaignSeed) -> TestRng {
    let mut bytes = [0_u8; 32];
    let word = seed.value.to_le_bytes();
    for (index, chunk) in bytes.chunks_exact_mut(word.len()).enumerate() {
        chunk.copy_from_slice(&word);
        let salt = seed
            .case
            .tag()
            .wrapping_mul(31)
            .wrapping_add(u8::try_from(index).expect("4 chunks fit in u8"));
        chunk[0] ^= salt;
    }
    TestRng::from_seed(RngAlgorithm::ChaCha, &bytes)
}

fn pick_index(rng: &mut TestRng, len: usize) -> usize {
    assert!(len > 0, "cannot select from empty slice");
    let raw = u64::from(rng.next_u32());
    usize::try_from(raw % u64::try_from(len).expect("len fits in u64")).expect("index fits")
}

fn pick_restart_peer(rng: &mut TestRng, case: CampaignCase) -> Peer {
    match case {
        CampaignCase::CommitThenCrashDuringRelocation
        | CampaignCase::IncompatiblePersistedStateAndMissedWake
        | CampaignCase::DuplicateNodeKeyMount
        | CampaignCase::StaleBackupRestore => Peer::Host,
        CampaignCase::PartitionSplitBrainAttempt => {
            let candidates = [Peer::Host, Peer::Standby];
            candidates[pick_index(rng, candidates.len())]
        }
        CampaignCase::RevocationDuringSaturatedWait
        | CampaignCase::ShutdownDuringPendingRemoteAndDurable
        | CampaignCase::CrashBetweenCommitAndRelay
        | CampaignCase::RollingVersionSkew
        | CampaignCase::InvalidIdentityAndAbsentActorFlood => {
            let candidates = [Peer::Host, Peer::Caller];
            candidates[pick_index(rng, candidates.len())]
        }
    }
}

fn pick_delay_seconds(rng: &mut TestRng) -> NonZeroU8 {
    let raw = u8::try_from(1 + pick_index(rng, 3)).expect("1..=3 fits in u8");
    NonZeroU8::new(raw).expect("1..=3 is nonzero")
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum ModelLink {
    Connected,
    Partitioned,
}

/// Lightweight directed link model used by [`plan_for`] so every generated link fault
/// transitions at least one real link and every packet fault executes on a connected path,
/// and replayed by `judge` to derive the exact router cut set after every live fault.
pub(super) struct LinkStateModel {
    peers: &'static [Peer],
    links: BTreeMap<DirectedLink, ModelLink>,
}

impl LinkStateModel {
    pub(super) fn connected(peers: &'static [Peer]) -> Self {
        let mut links = BTreeMap::new();
        for &from in peers {
            for &to in peers {
                if let Ok(link) = DirectedLink::new(from, to) {
                    links.insert(link, ModelLink::Connected);
                }
            }
        }
        Self { peers, links }
    }

    /// Whether `from -> to` is a modelled link that is currently partitioned.
    pub(super) fn is_cut(&self, from: Peer, to: Peer) -> bool {
        DirectedLink::new(from, to)
            .ok()
            .and_then(|link| self.links.get(&link))
            == Some(&ModelLink::Partitioned)
    }

    /// Every currently partitioned directed link, in `DirectedLink` order.
    pub(super) fn partitioned_links(&self) -> impl Iterator<Item = DirectedLink> + '_ {
        self.links
            .iter()
            .filter(|&(_, &state)| state == ModelLink::Partitioned)
            .map(|(&link, _)| link)
    }

    /// Apply one link fault; crash and packet faults leave every link unchanged.
    pub(super) fn apply(&mut self, fault: Fault) {
        match fault {
            Fault::Partition(pair) => self.apply_partition(pair),
            Fault::Cut(link) => self.apply_cut(link),
            Fault::Heal(pair) => self.apply_heal(pair),
            Fault::HealAll => self
                .links
                .values_mut()
                .for_each(|state| *state = ModelLink::Connected),
            Fault::Restart(_)
            | Fault::SimultaneousRestart(_)
            | Fault::DelayNext { .. }
            | Fault::DuplicateNext
            | Fault::LoseNextReceipt(_) => {}
        }
    }

    fn is_connected(&self, from: Peer, to: Peer) -> bool {
        DirectedLink::new(from, to)
            .ok()
            .and_then(|link| self.links.get(&link))
            == Some(&ModelLink::Connected)
    }

    fn any_partitioned(&self) -> bool {
        self.links
            .values()
            .any(|state| *state == ModelLink::Partitioned)
    }

    fn connected_pairs(&self) -> Vec<DistinctPair> {
        let mut out = Vec::new();
        for (idx, &left) in self.peers.iter().enumerate() {
            for &right in &self.peers[idx + 1..] {
                if self.is_connected(left, right) && self.is_connected(right, left) {
                    out.push(DistinctPair::new(left, right).expect("distinct peers"));
                }
            }
        }
        out
    }

    fn partitioned_pairs(&self) -> Vec<DistinctPair> {
        let mut out = Vec::new();
        for (idx, &left) in self.peers.iter().enumerate() {
            for &right in &self.peers[idx + 1..] {
                if !self.is_connected(left, right) || !self.is_connected(right, left) {
                    out.push(DistinctPair::new(left, right).expect("distinct peers"));
                }
            }
        }
        out
    }

    fn connected_links(&self) -> Vec<DirectedLink> {
        self.links
            .iter()
            .filter(|&(_, &state)| state == ModelLink::Connected)
            .map(|(&link, _)| link)
            .collect()
    }

    fn apply_partition(&mut self, pair: DistinctPair) {
        self.links.insert(
            DirectedLink::new(pair.left(), pair.right()).expect("distinct peers"),
            ModelLink::Partitioned,
        );
        self.links.insert(
            DirectedLink::new(pair.right(), pair.left()).expect("distinct peers"),
            ModelLink::Partitioned,
        );
    }

    fn apply_cut(&mut self, link: DirectedLink) {
        self.links.insert(link, ModelLink::Partitioned);
    }

    fn apply_heal(&mut self, pair: DistinctPair) {
        self.links.insert(
            DirectedLink::new(pair.left(), pair.right()).expect("distinct peers"),
            ModelLink::Connected,
        );
        self.links.insert(
            DirectedLink::new(pair.right(), pair.left()).expect("distinct peers"),
            ModelLink::Connected,
        );
    }
}

/// Whether `faults` kill the host at least once while both `Caller <-> Host` links are open.
fn crashes_connected_host(case: CampaignCase, faults: &[PlacedFault]) -> bool {
    let mut model = LinkStateModel::connected(active_peers(case));
    faults.iter().any(|placed| {
        let connected = model.is_connected(Peer::Caller, Peer::Host)
            && model.is_connected(Peer::Host, Peer::Caller);
        model.apply(placed.fault);
        connected && placed.fault.crashes_host()
    })
}

struct PlanBuilder {
    case: CampaignCase,
    rng: TestRng,
    model: LinkStateModel,
    staged: Vec<PlacedFault>,
    cursor_step: u8,
}

impl PlanBuilder {
    fn new(seed: CampaignSeed) -> Self {
        Self {
            case: seed.case,
            rng: rng_for(seed),
            model: LinkStateModel::connected(active_peers(seed.case)),
            staged: Vec::with_capacity(FAULT_LIMIT),
            cursor_step: 0,
        }
    }

    fn next_step(&mut self, remaining_items: usize) -> SkeletonStep {
        let max_advance = usize::from(MAX_ACTIVE_STEP.saturating_sub(self.cursor_step));
        let headroom = max_advance.saturating_sub(remaining_items.saturating_sub(1));
        if headroom > 0 && pick_index(&mut self.rng, 2) == 1 {
            self.cursor_step = self.cursor_step.saturating_add(1).min(MAX_ACTIVE_STEP);
        }
        SkeletonStep(self.cursor_step)
    }

    fn push_fault(&mut self, at: SkeletonStep, fault: Fault) {
        match fault {
            Fault::Partition(pair) => self.model.apply_partition(pair),
            Fault::Cut(link) => self.model.apply_cut(link),
            Fault::Heal(pair) => self.model.apply_heal(pair),
            Fault::HealAll
            | Fault::Restart(_)
            | Fault::SimultaneousRestart(_)
            | Fault::DelayNext { .. }
            | Fault::DuplicateNext
            | Fault::LoseNextReceipt(_) => {}
        }
        self.staged.push(PlacedFault { at, fault });
    }

    fn ensure_connected_pair(&mut self, pair: DistinctPair, at: SkeletonStep) {
        if !self.model.is_connected(pair.left(), pair.right())
            || !self.model.is_connected(pair.right(), pair.left())
        {
            self.push_fault(at, Fault::Heal(pair));
        }
    }

    fn emit_kind(&mut self, kind: FaultKind, remaining_required: usize) {
        let at = self.next_step(remaining_required);
        let caller_host = DistinctPair::new(Peer::Caller, Peer::Host).expect("distinct");
        match kind {
            FaultKind::Partition => {
                let candidates = self.model.connected_pairs();
                let pair = if candidates.is_empty() {
                    let partitioned = self.model.partitioned_pairs();
                    let chosen = partitioned[pick_index(&mut self.rng, partitioned.len())];
                    self.push_fault(at, Fault::Heal(chosen));
                    chosen
                } else {
                    candidates[pick_index(&mut self.rng, candidates.len())]
                };
                self.push_fault(at, Fault::Partition(pair));
            }
            FaultKind::Cut => {
                let candidates = self.model.connected_links();
                let link = if candidates.is_empty() {
                    let partitioned = self.model.partitioned_pairs();
                    let chosen = partitioned[pick_index(&mut self.rng, partitioned.len())];
                    self.push_fault(at, Fault::Heal(chosen));
                    let refreshed = self.model.connected_links();
                    refreshed[pick_index(&mut self.rng, refreshed.len())]
                } else {
                    candidates[pick_index(&mut self.rng, candidates.len())]
                };
                self.push_fault(at, Fault::Cut(link));
            }
            FaultKind::Heal => {
                let partitioned = self.model.partitioned_pairs();
                if !partitioned.is_empty() {
                    let chosen = partitioned[pick_index(&mut self.rng, partitioned.len())];
                    self.push_fault(at, Fault::Heal(chosen));
                }
            }
            FaultKind::Restart => {
                let peer = pick_restart_peer(&mut self.rng, self.case);
                self.push_fault(at, Fault::Restart(peer));
            }
            FaultKind::SimultaneousRestart => {
                // Every C-04 plan crashes the host once while the caller can still reach it, so
                // every seed can shut it down with remote calls pending.
                if self.case == CampaignCase::ShutdownDuringPendingRemoteAndDurable
                    && !crashes_connected_host(self.case, &self.staged)
                {
                    self.ensure_connected_pair(caller_host, at);
                }
                self.push_fault(at, Fault::SimultaneousRestart(caller_host));
            }
            FaultKind::Delay => {
                self.ensure_connected_pair(caller_host, at);
                let seconds = pick_delay_seconds(&mut self.rng);
                self.push_fault(at, Fault::DelayNext { seconds });
            }
            FaultKind::Duplicate => {
                self.ensure_connected_pair(caller_host, at);
                self.push_fault(at, Fault::DuplicateNext);
            }
            FaultKind::ReceiptLoss => {
                self.ensure_connected_pair(caller_host, at);
                let candidates = self.model.connected_links();
                let link = candidates[pick_index(&mut self.rng, candidates.len())];
                self.push_fault(at, Fault::LoseNextReceipt(link));
            }
        }
    }

    fn emit_extra_perturbation(&mut self) {
        let mut pool = vec![FaultKind::Delay, FaultKind::Duplicate];
        if !matches!(
            self.case,
            CampaignCase::CommitThenCrashDuringRelocation
                | CampaignCase::PartitionSplitBrainAttempt
        ) {
            pool.push(FaultKind::Restart);
        }
        if matches!(
            self.case,
            CampaignCase::CommitThenCrashDuringRelocation
                | CampaignCase::PartitionSplitBrainAttempt
                | CampaignCase::ShutdownDuringPendingRemoteAndDurable
                | CampaignCase::CrashBetweenCommitAndRelay
        ) {
            pool.push(FaultKind::ReceiptLoss);
        }
        if !self.model.connected_pairs().is_empty() {
            pool.push(FaultKind::Partition);
        }
        if !self.model.connected_links().is_empty() {
            pool.push(FaultKind::Cut);
        }
        if !self.model.partitioned_pairs().is_empty() {
            pool.push(FaultKind::Heal);
        }
        let kind = pool[pick_index(&mut self.rng, pool.len())];
        // Reserve room for auto-Heal + packet fault + final Cut + trailing HealAll.
        let needs_caller_host_heal = matches!(
            kind,
            FaultKind::Delay | FaultKind::Duplicate | FaultKind::ReceiptLoss
        ) && (!self.model.is_connected(Peer::Caller, Peer::Host)
            || !self.model.is_connected(Peer::Host, Peer::Caller));
        if needs_caller_host_heal && self.staged.len() + 3 >= FAULT_LIMIT {
            return;
        }
        self.emit_kind(kind, 1);
    }

    fn finish(mut self) -> FaultPlan {
        // Ensure HealAll always heals at least one partitioned link when budget permits.
        if !self.model.any_partitioned() && self.staged.len() + 1 < FAULT_LIMIT {
            let at = SkeletonStep(MAX_ACTIVE_STEP);
            let links = self.model.connected_links();
            if !links.is_empty() {
                let link = links[pick_index(&mut self.rng, links.len())];
                self.push_fault(at, Fault::Cut(link));
            }
        }
        self.push_fault(HEAL_ALL_STEP, Fault::HealAll);
        FaultPlan::new(self.staged)
            .expect("generated fault plan satisfies bounds, ordering, and trailing HealAll")
    }
}

/// Deterministically draw a [`FaultPlan`] covering every required fault for `seed.case`
/// plus seeded perturbations, bounded by [`FAULT_LIMIT`] and terminated by [`Fault::HealAll`].
#[must_use]
pub(super) fn plan_for(seed: CampaignSeed) -> FaultPlan {
    let mut builder = PlanBuilder::new(seed);
    let required = required_faults(seed.case, SubstrateKind::Sim);

    // Every required kind except Heal (which trailing HealAll provides) is shuffled and placed;
    // packet faults precede or follow heals cleanly so every planned fault genuinely exercises
    // a real substrate transition.
    let mut kinds: Vec<FaultKind> = required
        .into_iter()
        .filter(|kind| *kind != FaultKind::Heal)
        .collect();
    for upper in (1..kinds.len()).rev() {
        let swap_idx = pick_index(&mut builder.rng, upper + 1);
        kinds.swap(upper, swap_idx);
    }

    let total = kinds.len();
    for (idx, kind) in kinds.into_iter().enumerate() {
        builder.emit_kind(kind, total - idx);
    }

    // Reserve at least 2 slots for an optional final cut + mandatory trailing HealAll.
    let headroom = FAULT_LIMIT.saturating_sub(builder.staged.len() + 2).min(2);
    let extra_count = if headroom == 0 {
        0
    } else {
        pick_index(&mut builder.rng, headroom + 1)
    };
    for _ in 0..extra_count {
        if builder.staged.len() + 2 >= FAULT_LIMIT {
            break;
        }
        builder.emit_extra_perturbation();
    }

    builder.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pair_and_link_reject_same_peer_on_constructor_and_serde() {
        assert_eq!(
            DistinctPair::new(Peer::Host, Peer::Host),
            Err(SamePeer(Peer::Host))
        );
        assert_eq!(
            DirectedLink::new(Peer::Caller, Peer::Caller),
            Err(SamePeer(Peer::Caller))
        );

        let a = DistinctPair::new(Peer::Host, Peer::Caller).expect("distinct");
        let b = DistinctPair::new(Peer::Caller, Peer::Host).expect("distinct");
        assert_eq!(a, b);
        assert_eq!(a.left(), Peer::Caller);
        assert_eq!(a.right(), Peer::Host);

        let pair_json = serde_json::to_string(&a).expect("serialize pair");
        let decoded_pair: DistinctPair = serde_json::from_str(&pair_json).expect("decode pair");
        assert_eq!(decoded_pair, a);

        let bad_pair: Result<DistinctPair, _> =
            serde_json::from_str(r#"{"left":"Host","right":"Host"}"#);
        assert!(bad_pair.is_err());

        let link = DirectedLink::new(Peer::Host, Peer::Caller).expect("distinct link");
        assert_eq!(link.from(), Peer::Host);
        assert_eq!(link.to(), Peer::Caller);
        let link_json = serde_json::to_string(&link).expect("serialize link");
        let decoded_link: DirectedLink = serde_json::from_str(&link_json).expect("decode link");
        assert_eq!(decoded_link, link);

        let bad_link: Result<DirectedLink, _> =
            serde_json::from_str(r#"{"from":"Caller","to":"Caller"}"#);
        assert!(bad_link.is_err());
    }

    #[test]
    fn fault_plan_and_restricted_acl_enforce_invariants_on_new_and_serde() {
        assert_eq!(
            FaultPlan::new(Vec::new()),
            Err(FaultPlanError::MissingTrailingHeal)
        );
        assert_eq!(
            FaultPlan::new(vec![PlacedFault {
                at: SkeletonStep(0),
                fault: Fault::DuplicateNext,
            }]),
            Err(FaultPlanError::MissingTrailingHeal)
        );
        assert_eq!(
            FaultPlan::new(vec![
                PlacedFault {
                    at: SkeletonStep(3),
                    fault: Fault::DuplicateNext,
                },
                PlacedFault {
                    at: SkeletonStep(1),
                    fault: Fault::Restart(Peer::Host),
                },
                PlacedFault {
                    at: HEAL_ALL_STEP,
                    fault: Fault::HealAll,
                },
            ]),
            Err(FaultPlanError::NonMonotonicStep {
                index: 1,
                previous: SkeletonStep(3),
                found: SkeletonStep(1),
            })
        );
        assert_eq!(
            FaultPlan::new(vec![PlacedFault {
                at: SkeletonStep(HEAL_ALL_STEP.0 + 1),
                fault: Fault::HealAll,
            }]),
            Err(FaultPlanError::StepOutOfBounds {
                index: 0,
                found: SkeletonStep(HEAL_ALL_STEP.0 + 1),
                max: HEAL_ALL_STEP,
            })
        );
        assert_eq!(
            FaultPlan::new(vec![
                PlacedFault {
                    at: SkeletonStep(0),
                    fault: Fault::HealAll,
                },
                PlacedFault {
                    at: HEAL_ALL_STEP,
                    fault: Fault::HealAll,
                },
            ]),
            Err(FaultPlanError::EmbeddedHealAll { index: 0 })
        );

        let mut oversized = vec![
            PlacedFault {
                at: SkeletonStep(0),
                fault: Fault::DuplicateNext,
            };
            FAULT_LIMIT
        ];
        oversized.push(PlacedFault {
            at: HEAL_ALL_STEP,
            fault: Fault::HealAll,
        });
        assert_eq!(
            FaultPlan::new(oversized),
            Err(FaultPlanError::TooMany {
                len: FAULT_LIMIT + 1,
                limit: FAULT_LIMIT,
            })
        );

        let bad_plan_json: Result<FaultPlan, _> = serde_json::from_str("[]");
        assert!(bad_plan_json.is_err());
    }

    #[test]
    fn restricted_acl_enforces_invariants_on_new_and_serde() {
        assert_eq!(
            RestrictedAcl::new(Vec::new()),
            Err(RestrictedAclError::EmptyRules)
        );
        assert_eq!(
            RestrictedAcl::new(vec![AclBlock {
                subject_zids: Vec::new(),
                target_node_aid: String::from("EHost"),
                direction: AclDirection::DenyIngress,
            }]),
            Err(RestrictedAclError::EmptySubjects { index: 0 })
        );
        assert_eq!(
            RestrictedAcl::new(vec![AclBlock {
                subject_zids: vec![String::from("zid-caller")],
                target_node_aid: String::from("  "),
                direction: AclDirection::DenyIngress,
            }]),
            Err(RestrictedAclError::MissingTargetAid { index: 0 })
        );
        let valid_acl = RestrictedAcl::new(vec![AclBlock {
            subject_zids: vec![String::from("zid-caller")],
            target_node_aid: String::from("EHost"),
            direction: AclDirection::DenyIngress,
        }])
        .expect("valid acl");
        assert_eq!(valid_acl.rules().len(), 1);
        let acl_json = serde_json::to_string(&valid_acl).expect("serialize acl");
        let decoded_acl: RestrictedAcl = serde_json::from_str(&acl_json).expect("decode acl");
        assert_eq!(decoded_acl, valid_acl);
        let bad_acl_json: Result<RestrictedAcl, _> = serde_json::from_str("[]");
        assert!(bad_acl_json.is_err());
    }

    fn verify_seeded_plan(
        seed: CampaignSeed,
        req_sim: &BTreeSet<FaultKind>,
        req_live: &BTreeSet<FaultKind>,
    ) -> String {
        let plan = plan_for(seed);
        assert_eq!(plan, plan_for(seed), "plan_for must be deterministic");
        assert!(plan.faults().len() <= FAULT_LIMIT);
        assert_eq!(plan.faults().last().map(|p| p.fault), Some(Fault::HealAll));
        for placed in plan.faults() {
            assert!(
                fault_peers_active(seed.case, placed.fault),
                "inactive peer in {:?} for {:?}",
                placed.fault,
                seed.case
            );
        }

        let sim_kinds: BTreeSet<FaultKind> = plan.faults().iter().map(|p| p.fault.kind()).collect();
        assert!(
            req_sim.is_subset(&sim_kinds),
            "missing SIM required faults for {:?}: expected {req_sim:?}, got {sim_kinds:?}",
            seed.case
        );

        let live_plan = for_live(&plan);
        assert_eq!(
            live_plan.faults.len() + live_plan.sim_only.len(),
            plan.faults().len()
        );
        assert!(live_plan.faults.iter().all(|p| !p.fault.is_sim_only()));
        assert!(live_plan.sim_only.iter().all(|p| p.fault.is_sim_only()));

        let live_kinds: BTreeSet<FaultKind> =
            live_plan.faults.iter().map(|p| p.fault.kind()).collect();
        assert!(
            req_live.is_subset(&live_kinds),
            "missing Live required faults for {:?}: expected {req_live:?}, got {live_kinds:?}",
            seed.case
        );

        let serialized = serde_json::to_string(&plan).expect("serialize plan");
        let decoded: FaultPlan = serde_json::from_str(&serialized).expect("decode plan");
        assert_eq!(decoded, plan);

        // Replay LinkStateModel over the generated plan to prove HealAll always heals >= 1 link.
        let mut model = LinkStateModel::connected(active_peers(seed.case));
        for placed in plan.faults() {
            match placed.fault {
                Fault::Partition(pair) => model.apply_partition(pair),
                Fault::Cut(link) => model.apply_cut(link),
                Fault::Heal(pair) => model.apply_heal(pair),
                Fault::HealAll => {
                    assert!(
                        model.any_partitioned(),
                        "HealAll must heal at least one partitioned link for {seed:?}"
                    );
                }
                Fault::Restart(_)
                | Fault::SimultaneousRestart(_)
                | Fault::DelayNext { .. }
                | Fault::DuplicateNext
                | Fault::LoseNextReceipt(_) => {}
            }
        }
        serialized
    }

    #[test]
    fn every_c04_plan_crashes_a_reachable_host() {
        for offset in 0_u64..1_024 {
            let seed = CampaignSeed {
                value: 0x0486_ca11_5eed_0001_u64.wrapping_add(offset),
                case: CampaignCase::ShutdownDuringPendingRemoteAndDurable,
            };
            let plan = plan_for(seed);
            assert!(
                crashes_connected_host(seed.case, plan.faults()),
                "no graceful shutdown can run with calls pending for {seed:?}: {plan:?}"
            );
        }
    }

    #[test]
    fn plan_for_is_deterministic_covers_required_faults_and_varies_across_seeds() {
        for case in CampaignCase::ALL {
            let req_sim = required_faults(case, SubstrateKind::Sim);
            let req_live = required_faults(case, SubstrateKind::Live);
            let mut distinct_plans = BTreeSet::new();

            for offset in 0_u64..128 {
                let seed = CampaignSeed {
                    value: 0x0486_ca11_5eed_0001_u64.wrapping_add(offset),
                    case,
                };
                distinct_plans.insert(verify_seeded_plan(seed, &req_sim, &req_live));
            }
            assert!(
                distinct_plans.len() > 16,
                "expected seeded variety for {case:?}, got only {} distinct plans",
                distinct_plans.len()
            );
        }
    }
}
