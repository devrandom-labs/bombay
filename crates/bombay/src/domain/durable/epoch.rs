use std::cmp::Ordering;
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

/// A version within one stream.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct StreamVersion(u64);

impl StreamVersion {
    pub const EMPTY: Self = Self(0);

    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Authority and version observed together for one stream.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamHead {
    epoch: Option<HostingEpoch>,
    version: StreamVersion,
}

impl StreamHead {
    pub const fn new(epoch: Option<HostingEpoch>, version: StreamVersion) -> Self {
        Self { epoch, version }
    }

    #[must_use]
    pub const fn epoch(&self) -> Option<HostingEpoch> {
        self.epoch
    }

    pub const fn version(&self) -> StreamVersion {
        self.version
    }
}

/// Authority and expected version to check in the same transaction as the write.
#[must_use]
#[derive(Debug)]
pub struct WriteFence {
    epoch: HostingEpoch,
    expected: StreamVersion,
}

impl WriteFence {
    pub const fn new(epoch: HostingEpoch, expected: StreamVersion) -> Self {
        Self { epoch, expected }
    }

    pub const fn epoch(&self) -> HostingEpoch {
        self.epoch
    }

    pub const fn expected(&self) -> StreamVersion {
        self.expected
    }

    /// Check the authoritative head for the exact stream being written.
    ///
    /// # Errors
    /// An epoch mismatch takes precedence over a version conflict or regression.
    pub fn check(&self, head: StreamHead) -> Result<(), WriteRefusal> {
        self.epoch
            .check(head.epoch)
            .map_err(|mismatch| WriteRefusal(WriteRefusalReason::EpochFenced(mismatch)))?;
        let mismatch = VersionMismatch {
            expected: self.expected,
            observed: head.version,
        };
        match head.version.cmp(&self.expected) {
            Ordering::Equal => Ok(()),
            Ordering::Greater => Err(WriteRefusal(WriteRefusalReason::Conflict(mismatch))),
            Ordering::Less => Err(WriteRefusal(WriteRefusalReason::VersionRegressed(mismatch))),
        }
    }
}

/// The expected version and the different version the store observed.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VersionMismatch {
    expected: StreamVersion,
    observed: StreamVersion,
}

impl VersionMismatch {
    pub const fn expected(&self) -> StreamVersion {
        self.expected
    }

    pub const fn observed(&self) -> StreamVersion {
        self.observed
    }
}

/// A refusal produced by checking a pending write against the authoritative head.
///
/// ```compile_fail,E0423
/// fn turn_regression_into_conflict(refusal: bombay_domain_durable::WriteRefusal) {
///     if let bombay_domain_durable::WriteRefusalReason::VersionRegressed(mismatch) = refusal.reason() {
///         let _forged = bombay_domain_durable::WriteRefusal(
///             bombay_domain_durable::WriteRefusalReason::Conflict(*mismatch),
///         );
///     }
/// }
/// ```
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub struct WriteRefusal(WriteRefusalReason);

impl WriteRefusal {
    #[must_use]
    pub const fn reason(&self) -> &WriteRefusalReason {
        &self.0
    }
}

/// The result of a failed transaction check.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum WriteRefusalReason {
    EpochFenced(EpochMismatch),
    Conflict(VersionMismatch),
    VersionRegressed(VersionMismatch),
}
