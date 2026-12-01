use std::num::NonZeroU64;

/// A nonzero generation of hosting authority for a stream.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct HostingEpoch(NonZeroU64);

impl HostingEpoch {
    pub const fn new(value: NonZeroU64) -> Self {
        Self(value)
    }

    #[must_use]
    pub const fn get(self) -> NonZeroU64 {
        self.0
    }

    /// Advance the epoch, with `None` at exhaustion.
    #[must_use]
    pub const fn checked_next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(next) => Some(Self(next)),
            None => None,
        }
    }

    /// Verify exact equality with the stream's current authority.
    ///
    /// # Errors
    ///
    /// Returns the offered and current epochs when they differ or authority is absent.
    pub fn check(self, current: Option<Self>) -> Result<(), EpochMismatch> {
        if current == Some(self) {
            Ok(())
        } else {
            Err(EpochMismatch {
                offered: self,
                current,
            })
        }
    }
}

/// The offered epoch and the authority observed when it was refused.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EpochMismatch {
    offered: HostingEpoch,
    current: Option<HostingEpoch>,
}

impl EpochMismatch {
    pub const fn offered(&self) -> HostingEpoch {
        self.offered
    }

    #[must_use]
    pub const fn current(&self) -> Option<HostingEpoch> {
        self.current
    }
}
