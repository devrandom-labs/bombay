//! Narrow cluster membership eligibility boundary (`ports::placement`).
//!
//! Membership decides which authenticated nodes and node sessions are eligible
//! cluster members in a deployment. It stays separate from KERI cryptographic
//! proof verification (`ports::identity`), placement lease fencing
//! (`PlacementAuthorityPort`), and per-operation actor authorization.

use core::num::NonZeroUsize;
use std::sync::Arc;

use crate::domain::auth::DeploymentId;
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

/// Validated bounds for a static membership table.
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

/// Refusal returned when a static membership table reaches its configured entry cap.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum MembershipCapacityError {
    #[error("static cluster membership capacity exhausted")]
    CapacityExhausted,
}
