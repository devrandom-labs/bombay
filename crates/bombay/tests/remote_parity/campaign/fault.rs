//! `FAIL-10` fault vocabulary, validated ACL/plan constructors, and seeded
//! `FaultPlan` generator over `ChaCha` [`TestRng`].

use std::collections::BTreeSet;
use std::num::NonZeroU8;

use proptest::prelude::RngCore;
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
}

/// Direction of one Zenoh `access_control` deny block.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum AclDirection {
    DenyIngress,
    DenyEgress,
}

/// One Zenoh `access_control` block scoped by non-empty `subject_zids` and `target_node_aid`
/// covering both `bombay/v1/*/<target_node_aid>/**` and `bombay/v1-disc/*/<target_node_aid>`.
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
        if !matches!(
            faults.last(),
            Some(PlacedFault {
                fault: Fault::HealAll,
                ..
            })
        ) {
            return Err(FaultPlanError::MissingTrailingHeal);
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

fn pick_distinct_pair(rng: &mut TestRng, peers: &[Peer]) -> DistinctPair {
    let left_idx = pick_index(rng, peers.len());
    let offset = 1 + pick_index(rng, peers.len() - 1);
    let right_idx = (left_idx + offset) % peers.len();
    DistinctPair::new(peers[left_idx], peers[right_idx]).expect("indices are distinct")
}

fn pick_directed_link(rng: &mut TestRng, peers: &[Peer]) -> DirectedLink {
    let from_idx = pick_index(rng, peers.len());
    let offset = 1 + pick_index(rng, peers.len() - 1);
    let to_idx = (from_idx + offset) % peers.len();
    DirectedLink::new(peers[from_idx], peers[to_idx]).expect("indices are distinct")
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

fn instantiate_fault(rng: &mut TestRng, case: CampaignCase, kind: FaultKind) -> Fault {
    let peers = active_peers(case);
    match kind {
        FaultKind::Partition => Fault::Partition(pick_distinct_pair(rng, peers)),
        FaultKind::Cut => Fault::Cut(pick_directed_link(rng, peers)),
        FaultKind::Heal => Fault::Heal(pick_distinct_pair(rng, peers)),
        FaultKind::Restart => Fault::Restart(pick_restart_peer(rng, case)),
        FaultKind::SimultaneousRestart => {
            let pair = DistinctPair::new(Peer::Caller, Peer::Host).expect("distinct peers");
            Fault::SimultaneousRestart(pair)
        }
        FaultKind::Delay => Fault::DelayNext {
            seconds: pick_delay_seconds(rng),
        },
        FaultKind::Duplicate => Fault::DuplicateNext,
        FaultKind::ReceiptLoss => Fault::LoseNextReceipt(pick_directed_link(rng, peers)),
    }
}

fn draw_extra_fault(rng: &mut TestRng, case: CampaignCase) -> Fault {
    let pool: &[FaultKind] = match case {
        CampaignCase::CommitThenCrashDuringRelocation
        | CampaignCase::PartitionSplitBrainAttempt => &[
            FaultKind::Partition,
            FaultKind::Cut,
            FaultKind::Heal,
            FaultKind::Delay,
            FaultKind::Duplicate,
            FaultKind::ReceiptLoss,
        ],
        CampaignCase::ShutdownDuringPendingRemoteAndDurable
        | CampaignCase::CrashBetweenCommitAndRelay => &[
            FaultKind::Partition,
            FaultKind::Cut,
            FaultKind::Heal,
            FaultKind::Restart,
            FaultKind::Delay,
            FaultKind::Duplicate,
            FaultKind::ReceiptLoss,
        ],
        CampaignCase::RevocationDuringSaturatedWait
        | CampaignCase::IncompatiblePersistedStateAndMissedWake
        | CampaignCase::DuplicateNodeKeyMount
        | CampaignCase::RollingVersionSkew
        | CampaignCase::StaleBackupRestore
        | CampaignCase::InvalidIdentityAndAbsentActorFlood => &[
            FaultKind::Partition,
            FaultKind::Cut,
            FaultKind::Heal,
            FaultKind::Restart,
            FaultKind::Delay,
            FaultKind::Duplicate,
        ],
    };
    let kind = pool[pick_index(rng, pool.len())];
    instantiate_fault(rng, case, kind)
}

/// Deterministically draw a [`FaultPlan`] covering every required fault for `seed.case`
/// plus seeded perturbations, bounded by [`FAULT_LIMIT`] and terminated by [`Fault::HealAll`].
#[must_use]
pub(super) fn plan_for(seed: CampaignSeed) -> FaultPlan {
    let mut rng = rng_for(seed);
    let required = required_faults(seed.case, SubstrateKind::Sim);
    let mut staged: Vec<PlacedFault> = Vec::with_capacity(FAULT_LIMIT);

    // Every required kind except Heal (which trailing HealAll already provides, though
    // intermediate Heals may also be drawn as perturbations) is emitted deterministically.
    let mut kinds: Vec<FaultKind> = required
        .into_iter()
        .filter(|kind| *kind != FaultKind::Heal)
        .collect();
    // Deterministic Fisher-Yates shuffle so fault ordering varies across seeds.
    for upper in (1..kinds.len()).rev() {
        let swap_idx = pick_index(&mut rng, upper + 1);
        kinds.swap(upper, swap_idx);
    }

    for kind in kinds {
        let step = u8::try_from(pick_index(&mut rng, usize::from(MAX_ACTIVE_STEP) + 1))
            .expect("step fits in u8");
        staged.push(PlacedFault {
            at: SkeletonStep(step),
            fault: instantiate_fault(&mut rng, seed.case, kind),
        });
    }

    let max_extra = (FAULT_LIMIT - 1).saturating_sub(staged.len()).min(3);
    let extra_count = if max_extra == 0 {
        0
    } else {
        pick_index(&mut rng, max_extra + 1)
    };
    for _ in 0..extra_count {
        let step = u8::try_from(pick_index(&mut rng, usize::from(MAX_ACTIVE_STEP) + 1))
            .expect("step fits in u8");
        staged.push(PlacedFault {
            at: SkeletonStep(step),
            fault: draw_extra_fault(&mut rng, seed.case),
        });
    }

    staged.sort_by_key(|placed| placed.at);
    staged.push(PlacedFault {
        at: HEAL_ALL_STEP,
        fault: Fault::HealAll,
    });

    FaultPlan::new(staged).expect("generated fault plan satisfies bounds and trailing HealAll")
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

    fn assert_plan_peers_valid(plan: &FaultPlan, valid_peers: &BTreeSet<Peer>) {
        for placed in plan.faults() {
            match placed.fault {
                Fault::Partition(pair) | Fault::Heal(pair) | Fault::SimultaneousRestart(pair) => {
                    assert!(valid_peers.contains(&pair.left()));
                    assert!(valid_peers.contains(&pair.right()));
                }
                Fault::Cut(link) | Fault::LoseNextReceipt(link) => {
                    assert!(valid_peers.contains(&link.from()));
                    assert!(valid_peers.contains(&link.to()));
                }
                Fault::Restart(peer) => {
                    assert!(valid_peers.contains(&peer));
                }
                Fault::HealAll | Fault::DelayNext { .. } | Fault::DuplicateNext => {}
            }
        }
    }

    fn verify_seeded_plan(
        seed: CampaignSeed,
        valid_peers: &BTreeSet<Peer>,
        req_sim: &BTreeSet<FaultKind>,
        req_live: &BTreeSet<FaultKind>,
    ) -> String {
        let plan = plan_for(seed);
        assert_eq!(plan, plan_for(seed), "plan_for must be deterministic");
        assert!(plan.faults().len() <= FAULT_LIMIT);
        assert_eq!(plan.faults().last().map(|p| p.fault), Some(Fault::HealAll));
        assert_plan_peers_valid(&plan, valid_peers);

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
        serialized
    }

    #[test]
    fn plan_for_is_deterministic_covers_required_faults_and_varies_across_seeds() {
        for case in CampaignCase::ALL {
            let valid_peers: BTreeSet<Peer> = active_peers(case).iter().copied().collect();
            let req_sim = required_faults(case, SubstrateKind::Sim);
            let req_live = required_faults(case, SubstrateKind::Live);
            let mut distinct_plans = BTreeSet::new();

            for offset in 0_u64..128 {
                let seed = CampaignSeed {
                    value: 0x0486_ca11_5eed_0001_u64.wrapping_add(offset),
                    case,
                };
                distinct_plans.insert(verify_seeded_plan(seed, &valid_peers, &req_sim, &req_live));
            }
            assert!(
                distinct_plans.len() > 16,
                "expected seeded variety for {case:?}, got only {} distinct plans",
                distinct_plans.len()
            );
        }
    }
}
