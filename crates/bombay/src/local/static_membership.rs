//! Bounded in-memory [`MembershipPolicy`] table (`ADR 0001` Layer 2b).

use std::collections::BTreeMap;

use parking_lot::Mutex;

use crate::domain::auth::{DeploymentId, NodeAid};
use crate::domain::placement::Holder;
use crate::ports::placement::{
    MemberEligibility, MembershipCapacityError, MembershipConfig, MembershipPolicy,
    MembershipRefusal,
};

#[derive(Debug, Default)]
struct DeploymentMembers {
    nodes: BTreeMap<NodeAid, MemberEligibility>,
    holders: BTreeMap<Holder, MemberEligibility>,
}

impl DeploymentMembers {
    fn is_empty(&self) -> bool {
        self.nodes.is_empty() && self.holders.is_empty()
    }
}

#[derive(Debug, Default)]
struct StaticMembershipState {
    deployments: BTreeMap<DeploymentId, DeploymentMembers>,
    total_entries: usize,
}

impl StaticMembershipState {
    /// The entry count after one more entry, refused past `config`'s ceiling.
    fn admit_entry(&self, config: MembershipConfig) -> Result<usize, MembershipCapacityError> {
        self.total_entries
            .checked_add(1)
            .filter(|total| *total <= config.max_members().get())
            .ok_or(MembershipCapacityError::CapacityExhausted)
    }

    /// Forget one entry, and its deployment once nothing else names it.
    fn forget_entry(&mut self, deployment: &DeploymentId) {
        self.total_entries = self
            .total_entries
            .checked_sub(1)
            .expect("a removed membership entry was counted");
        if self
            .deployments
            .get(deployment)
            .is_some_and(DeploymentMembers::is_empty)
        {
            self.deployments.remove(deployment);
        }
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
        let entry = state.deployments.entry(deployment).or_default();
        entry.holders.insert(holder, MemberEligibility::Eligible);
        state.total_entries = 1;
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
        let mut state = self.state.lock();
        let exists = state
            .deployments
            .get(&deployment)
            .is_some_and(|members| members.nodes.contains_key(&node));
        if !exists {
            state.total_entries = state.admit_entry(self.config)?;
        }
        let members = state.deployments.entry(deployment).or_default();
        members.nodes.insert(node, eligibility);
        Ok(())
    }

    /// Remove a node-level eligibility rule, returning its previous value if present.
    pub fn remove_node_member(
        &self,
        deployment: &DeploymentId,
        node: &NodeAid,
    ) -> Option<MemberEligibility> {
        let mut state = self.state.lock();
        let removed = state
            .deployments
            .get_mut(deployment)
            .and_then(|members| members.nodes.remove(node));
        if removed.is_some() {
            state.forget_entry(deployment);
        }
        removed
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
        let mut state = self.state.lock();
        let exists = state
            .deployments
            .get(&deployment)
            .is_some_and(|members| members.holders.contains_key(&holder));
        if !exists {
            state.total_entries = state.admit_entry(self.config)?;
        }
        let members = state.deployments.entry(deployment).or_default();
        members.holders.insert(holder, eligibility);
        Ok(())
    }

    /// Remove an exact session-level eligibility override, returning its previous value if present.
    pub fn remove_member(
        &self,
        deployment: &DeploymentId,
        holder: &Holder,
    ) -> Option<MemberEligibility> {
        let mut state = self.state.lock();
        let removed = state
            .deployments
            .get_mut(deployment)
            .and_then(|members| members.holders.remove(holder));
        if removed.is_some() {
            state.forget_entry(deployment);
        }
        removed
    }
}

impl Default for StaticMembership {
    fn default() -> Self {
        Self::standard()
    }
}

impl MembershipPolicy for StaticMembership {
    fn check_member(&self, deployment: &DeploymentId, holder: &Holder) -> MemberEligibility {
        let state = self.state.lock();
        let Some(members) = state.deployments.get(deployment) else {
            return MemberEligibility::Refused(MembershipRefusal::NotMember);
        };
        if let Some(exact) = members.holders.get(holder) {
            return *exact;
        }
        if let Some(node_level) = members.nodes.get(&holder.node) {
            return *node_level;
        }
        MemberEligibility::Refused(MembershipRefusal::NotMember)
    }
}
