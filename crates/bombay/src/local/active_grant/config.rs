//! Bounds of the active grant table.

use core::num::NonZeroUsize;

/// Validated bounds for [`ActiveGrantTable`](super::ActiveGrantTable).
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ActiveGrantConfig {
    pub(super) max_active_grants: NonZeroUsize,
}

impl ActiveGrantConfig {
    /// Default ceiling on simultaneously tracked local active grants and per-scope watermarks.
    pub const DEFAULT_MAX_ACTIVE_GRANTS: NonZeroUsize =
        const { NonZeroUsize::new(1_024).expect("positive default active grant limit") };

    /// Standard active grant table bounds.
    pub const fn standard() -> Self {
        Self {
            max_active_grants: Self::DEFAULT_MAX_ACTIVE_GRANTS,
        }
    }

    /// Override the active grant ceiling.
    pub const fn with_max_active_grants(mut self, max_active_grants: NonZeroUsize) -> Self {
        self.max_active_grants = max_active_grants;
        self
    }

    /// Maximum simultaneously tracked active grants plus restored floors without a grant
    /// (and per-scope high-water entries).
    #[must_use]
    pub const fn max_active_grants(self) -> NonZeroUsize {
        self.max_active_grants
    }
}

impl Default for ActiveGrantConfig {
    fn default() -> Self {
        Self::standard()
    }
}
