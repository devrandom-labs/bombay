//! Sizing of the local entity directory.

use std::num::NonZeroUsize;

/// Validated fixed sizing and admission limits for a local directory.
///
/// The shard count is a power of two with a mask representable by the
/// directory's 64-bit hash. Both limits are positive and immutable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirectoryConfig {
    pub(super) shards: NonZeroUsize,
    pub(super) activation_waiters: NonZeroUsize,
}

impl DirectoryConfig {
    /// Validate sizing before transferring an application or runtime port.
    ///
    /// # Errors
    /// Returns both original limits when the shard count cannot index the
    /// directory's hash space with a power-of-two mask.
    pub fn new(
        shards: NonZeroUsize,
        activation_waiters: NonZeroUsize,
    ) -> Result<Self, DirectoryConfigError> {
        if !shards.get().is_power_of_two() || u64::try_from(shards.get() - 1).is_err() {
            return Err(DirectoryConfigError::InvalidShardCount {
                shards,
                activation_waiters,
            });
        }
        Ok(Self {
            shards,
            activation_waiters,
        })
    }

    /// Number of independently locked map shards.
    #[must_use]
    pub const fn shards(&self) -> NonZeroUsize {
        self.shards
    }

    /// Maximum commands retained by one in-flight activation.
    #[must_use]
    pub const fn activation_waiters(&self) -> NonZeroUsize {
        self.activation_waiters
    }
}

/// Rejected directory sizing, retaining both original limits.
#[derive(Debug, thiserror::Error)]
pub enum DirectoryConfigError {
    /// The original shard count does not fit a power-of-two directory hash mask.
    #[error("shard count must be a power of two with a u64-representable mask")]
    InvalidShardCount {
        shards: NonZeroUsize,
        activation_waiters: NonZeroUsize,
    },
}

impl Default for DirectoryConfig {
    fn default() -> Self {
        Self {
            shards: NonZeroUsize::new(64).expect("64 is non-zero"),
            activation_waiters: NonZeroUsize::new(64).expect("64 is non-zero"),
        }
    }
}
