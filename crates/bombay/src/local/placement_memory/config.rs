//! Bounds of the in-memory placement authority, and its clock failure.

use core::num::{NonZeroU64, NonZeroUsize};

use crate::domain::auth::AuthorityTime;
use crate::domain::placement::Resources;

/// Validated bounds for [`InMemoryPlacementAuthority`](super::InMemoryPlacementAuthority).
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InMemoryPlacementConfig {
    max_scopes: NonZeroUsize,
}

impl InMemoryPlacementConfig {
    /// Default ceiling on tracked placement scopes (tombstones are never evicted).
    pub const DEFAULT_MAX_SCOPES: NonZeroUsize =
        const { NonZeroUsize::new(1_024).expect("positive default scope limit") };

    /// Standard in-memory placement authority bounds.
    pub const fn standard() -> Self {
        Self {
            max_scopes: Self::DEFAULT_MAX_SCOPES,
        }
    }

    /// Override the maximum tracked scope count.
    pub const fn with_max_scopes(mut self, max_scopes: NonZeroUsize) -> Self {
        self.max_scopes = max_scopes;
        self
    }

    /// Maximum tracked scope count (including `Vacant` epoch tombstones).
    #[must_use]
    pub const fn max_scopes(self) -> NonZeroUsize {
        self.max_scopes
    }
}

impl Default for InMemoryPlacementConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Validated default family policy used when [`InMemoryPlacementAuthority`](super::InMemoryPlacementAuthority) serves
/// durable `Assignments::reserve` (`PLACE-07`).
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DurableAssignmentConfig {
    lease_term: NonZeroU64,
    resources: Resources,
}

impl DurableAssignmentConfig {
    /// Default durable lease term in authority-clock ticks.
    pub const DEFAULT_LEASE_TERM: NonZeroU64 =
        const { NonZeroU64::new(10).expect("positive default durable lease term") };

    /// Standard durable assignment configuration.
    pub const fn standard() -> Self {
        Self {
            lease_term: Self::DEFAULT_LEASE_TERM,
            resources: Resources {
                cpu_millis: 1,
                memory_bytes: 1,
            },
        }
    }

    /// Override the lease term granted for durable assignments.
    pub const fn with_lease_term(mut self, lease_term: NonZeroU64) -> Self {
        self.lease_term = lease_term;
        self
    }

    /// Override the resource budget advertised for durable assignments.
    pub const fn with_resources(mut self, resources: Resources) -> Self {
        self.resources = resources;
        self
    }

    /// Configured durable lease term.
    #[must_use]
    pub const fn lease_term(&self) -> NonZeroU64 {
        self.lease_term
    }

    /// Configured durable candidate resource budget.
    #[must_use]
    pub const fn resources(&self) -> Resources {
        self.resources
    }
}

impl Default for DurableAssignmentConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Failure advancing the monotonic authority clock on [`InMemoryPlacementAuthority`](super::InMemoryPlacementAuthority).
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum AuthorityClockError {
    #[error("authority clock cannot regress from {current:?} to {proposed:?}")]
    Regressed {
        current: AuthorityTime,
        proposed: AuthorityTime,
    },
    #[error("authority clock overflowed advancing {current:?} by {delta}")]
    Overflow {
        current: AuthorityTime,
        delta: NonZeroU64,
    },
}
