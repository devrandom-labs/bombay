//! Narrow cluster membership eligibility boundary (`ports::placement`).
//!
//! Membership decides which authenticated nodes and node sessions are eligible
//! cluster members in a deployment. It stays separate from KERI cryptographic
//! proof verification (`ports::identity`), placement lease fencing
//! (`PlacementAuthorityPort`), and per-operation actor authorization.

use core::num::NonZeroUsize;
use std::collections::BTreeMap;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::domain::auth::{DeploymentId, NodeAid};
use crate::domain::placement::Holder;

/// Why a node or node session is refused by [`MembershipPolicy`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MembershipRefusal {
    NotMember,
    SessionRetired,
    Draining,
    Unavailable,
}

/// Fail-closed membership eligibility decision for one `(DeploymentId, Holder)`.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemberEligibility {
    Eligible,
    Refused(MembershipRefusal),
}

/// Narrow cluster membership contract consulted before placement mutations.
pub trait MembershipPolicy: Send + Sync + 'static {
    /// Decide whether `holder` is currently eligible to acquire or renew grants in `deployment`.
    fn check_member(&self, deployment: &DeploymentId, holder: &Holder) -> MemberEligibility;
}

impl<Policy: MembershipPolicy> MembershipPolicy for Arc<Policy> {
    fn check_member(&self, deployment: &DeploymentId, holder: &Holder) -> MemberEligibility {
        (**self).check_member(deployment, holder)
    }
}

/// Validated bounds for [`StaticMembership`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MembershipConfig {
    max_members: NonZeroUsize,
}

impl MembershipConfig {
    /// Default upper bound on total node and exact-session membership entries.
    pub const DEFAULT_MAX_MEMBERS: NonZeroUsize =
        const { NonZeroUsize::new(1_024).expect("positive default membership limit") };

    /// Standard bounded membership configuration.
    pub const fn standard() -> Self {
        Self {
            max_members: Self::DEFAULT_MAX_MEMBERS,
        }
    }

    /// Override the total membership entry ceiling.
    pub const fn with_max_members(mut self, max_members: NonZeroUsize) -> Self {
        self.max_members = max_members;
        self
    }

    /// Maximum combined count of node-level and exact-session entries.
    #[must_use]
    pub const fn max_members(self) -> NonZeroUsize {
        self.max_members
    }
}

impl Default for MembershipConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Refusal returned when [`StaticMembership`] reaches its configured entry cap.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum MembershipCapacityError {
    #[error("static cluster membership capacity exhausted")]
    CapacityExhausted,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct NodeMemberKey {
    deployment: DeploymentId,
    node: NodeAid,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct HolderMemberKey {
    deployment: DeploymentId,
    holder: Holder,
}

#[derive(Debug, Default)]
struct StaticMembershipState {
    nodes: BTreeMap<NodeMemberKey, MemberEligibility>,
    holders: BTreeMap<HolderMemberKey, MemberEligibility>,
}

impl StaticMembershipState {
    fn total_len(&self) -> usize {
        self.nodes.len().saturating_add(self.holders.len())
    }
}

/// Bounded in-memory [`MembershipPolicy`] defaulting fail-closed (`NotMember`).
///
/// Supports both node-level admission (`set_node_member`, admitting fresh runtime
/// sessions of an admitted `NodeAid`) and exact session overrides (`set_member`,
/// taking precedence over node-level entries so `SessionRetired` or `Draining` on
/// one session overrides an `Eligible` node).
#[derive(Debug)]
pub struct StaticMembership {
    config: MembershipConfig,
    state: Mutex<StaticMembershipState>,
}

impl StaticMembership {
    /// Construct an empty fail-closed membership table with validated bounds.
    #[must_use]
    pub fn closed(config: MembershipConfig) -> Self {
        Self {
            config,
            state: Mutex::new(StaticMembershipState::default()),
        }
    }

    /// Construct an empty fail-closed membership table with standard bounds.
    #[must_use]
    pub fn standard() -> Self {
        Self::closed(MembershipConfig::standard())
    }

    /// Construct a fail-closed single-node membership admitting only `(deployment, holder)`.
    #[must_use]
    pub fn local(deployment: DeploymentId, holder: Holder) -> Self {
        let mut state = StaticMembershipState::default();
        state.holders.insert(
            HolderMemberKey { deployment, holder },
            MemberEligibility::Eligible,
        );
        Self {
            config: MembershipConfig::standard(),
            state: Mutex::new(state),
        }
    }

    /// Set node-level eligibility for all runtime sessions of `(deployment, node)`
    /// without an exact session override.
    ///
    /// # Errors
    /// Returns [`MembershipCapacityError::CapacityExhausted`] when inserting a new
    /// entry would exceed `config.max_members()`.
    pub fn set_node_member(
        &self,
        deployment: DeploymentId,
        node: NodeAid,
        eligibility: MemberEligibility,
    ) -> Result<(), MembershipCapacityError> {
        let key = NodeMemberKey { deployment, node };
        let mut state = self.state.lock();
        if !state.nodes.contains_key(&key) && state.total_len() >= self.config.max_members.get() {
            return Err(MembershipCapacityError::CapacityExhausted);
        }
        state.nodes.insert(key, eligibility);
        Ok(())
    }

    /// Remove a node-level eligibility rule, returning its previous value if present.
    pub fn remove_node_member(
        &self,
        deployment: &DeploymentId,
        node: &NodeAid,
    ) -> Option<MemberEligibility> {
        let key = NodeMemberKey {
            deployment: deployment.clone(),
            node: node.clone(),
        };
        let mut state = self.state.lock();
        state.nodes.remove(&key)
    }

    /// Set exact session-level eligibility for `(deployment, holder)`.
    ///
    /// Exact entries take precedence over node-level entries during lookup.
    ///
    /// # Errors
    /// Returns [`MembershipCapacityError::CapacityExhausted`] when inserting a new
    /// entry would exceed `config.max_members()`.
    pub fn set_member(
        &self,
        deployment: DeploymentId,
        holder: Holder,
        eligibility: MemberEligibility,
    ) -> Result<(), MembershipCapacityError> {
        let key = HolderMemberKey { deployment, holder };
        let mut state = self.state.lock();
        if !state.holders.contains_key(&key) && state.total_len() >= self.config.max_members.get() {
            return Err(MembershipCapacityError::CapacityExhausted);
        }
        state.holders.insert(key, eligibility);
        Ok(())
    }

    /// Remove an exact session-level eligibility override, returning its previous value if present.
    pub fn remove_member(
        &self,
        deployment: &DeploymentId,
        holder: &Holder,
    ) -> Option<MemberEligibility> {
        let key = HolderMemberKey {
            deployment: deployment.clone(),
            holder: holder.clone(),
        };
        let mut state = self.state.lock();
        state.holders.remove(&key)
    }
}

impl Default for StaticMembership {
    fn default() -> Self {
        Self::standard()
    }
}

impl MembershipPolicy for StaticMembership {
    fn check_member(&self, deployment: &DeploymentId, holder: &Holder) -> MemberEligibility {
        let holder_key = HolderMemberKey {
            deployment: deployment.clone(),
            holder: holder.clone(),
        };
        let node_key = NodeMemberKey {
            deployment: deployment.clone(),
            node: holder.node.clone(),
        };
        let state = self.state.lock();
        if let Some(exact) = state.holders.get(&holder_key) {
            return *exact;
        }
        if let Some(node_level) = state.nodes.get(&node_key) {
            return *node_level;
        }
        MemberEligibility::Refused(MembershipRefusal::NotMember)
    }
}
