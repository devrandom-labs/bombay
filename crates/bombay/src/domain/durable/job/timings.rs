use std::error::Error;
use std::fmt;
use std::num::NonZeroU32;
use std::time::Duration;

/// Retry budget and spacing.
///
/// The delay itself is computed where the backoff library is available; this
/// value only holds validated numbers.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RetryPolicy {
    min_delay: Duration,
    max_delay: Duration,
    factor: f32,
    max_attempts: NonZeroU32,
}

impl RetryPolicy {
    /// # Errors
    /// Rejects a zero `min_delay`, `min_delay > max_delay`, and a `factor` that
    /// is not finite or is below 1.
    pub fn new(
        min_delay: Duration,
        max_delay: Duration,
        factor: f32,
        max_attempts: NonZeroU32,
    ) -> Result<Self, RetryPolicyError> {
        if min_delay.is_zero() {
            return Err(RetryPolicyError::ZeroMinDelay);
        }
        if min_delay > max_delay {
            return Err(RetryPolicyError::MinAboveMax {
                min_delay,
                max_delay,
            });
        }
        if !factor.is_finite() || factor < 1.0 {
            return Err(RetryPolicyError::Factor { factor });
        }
        Ok(Self {
            min_delay,
            max_delay,
            factor,
            max_attempts,
        })
    }

    /// One second doubling to five minutes, 20 attempts.
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            min_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(300),
            factor: 2.0,
            max_attempts: NonZeroU32::MIN.saturating_add(19),
        }
    }

    /// 100 ms doubling to 30 s: how a log follower or a runner waits for a store
    /// that applied nothing. The attempt limit is not consulted there.
    #[must_use]
    pub const fn store_pause() -> Self {
        Self {
            min_delay: Duration::from_millis(100),
            max_delay: Duration::from_secs(30),
            factor: 2.0,
            max_attempts: NonZeroU32::MAX,
        }
    }

    /// 5 ms doubling to 1 s, 20 attempts: how a queue's own writes give way to
    /// other writers of the same rows.
    #[must_use]
    pub const fn contention() -> Self {
        Self {
            min_delay: Duration::from_millis(5),
            max_delay: Duration::from_secs(1),
            factor: 2.0,
            max_attempts: NonZeroU32::MIN.saturating_add(19),
        }
    }

    #[must_use]
    pub const fn min_delay(&self) -> Duration {
        self.min_delay
    }

    #[must_use]
    pub const fn max_delay(&self) -> Duration {
        self.max_delay
    }

    #[must_use]
    pub const fn factor(&self) -> f32 {
        self.factor
    }

    #[must_use]
    pub const fn max_attempts(&self) -> NonZeroU32 {
        self.max_attempts
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self::standard()
    }
}

/// Why a [`RetryPolicy`] was refused.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum RetryPolicyError {
    ZeroMinDelay,
    MinAboveMax {
        min_delay: Duration,
        max_delay: Duration,
    },
    Factor {
        factor: f32,
    },
}

impl fmt::Display for RetryPolicyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroMinDelay => formatter.write_str("the smallest retry delay must not be zero"),
            Self::MinAboveMax {
                min_delay,
                max_delay,
            } => write!(
                formatter,
                "the smallest retry delay {min_delay:?} exceeds the largest {max_delay:?}"
            ),
            Self::Factor { factor } => write!(
                formatter,
                "the retry factor {factor} is not a finite number of at least 1"
            ),
        }
    }
}

impl Error for RetryPolicyError {}

/// The time limits of one queue, validated together.
///
/// There is no `Default`: how long one attempt may run is a property of the
/// work, and an attempt without a deadline would hold its slot for ever.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobTimings {
    lease: Duration,
    attempt_timeout: Duration,
    max_clock_skew: Duration,
    retain_settled: Duration,
    max_deferrals: NonZeroU32,
}

impl JobTimings {
    /// A 60 s lease, 5 s of clock skew, 24 h of retention and 64 deferrals.
    ///
    /// # Errors
    /// Rejects an `attempt_timeout` shorter than one millisecond.
    pub fn standard(attempt_timeout: Duration) -> Result<Self, JobTimingsError> {
        whole(attempt_timeout, JobTiming::AttemptTimeout)?;
        Ok(Self {
            lease: Duration::from_secs(60),
            attempt_timeout,
            max_clock_skew: Duration::from_secs(5),
            retain_settled: Duration::from_hours(24),
            max_deferrals: NonZeroU32::MIN.saturating_add(63),
        })
    }

    /// How long a claim holds a job before it must be renewed.
    ///
    /// # Errors
    /// Rejects a lease shorter than one millisecond or not longer than twice
    /// the clock skew.
    pub fn with_lease(self, lease: Duration) -> Result<Self, JobTimingsError> {
        whole(lease, JobTiming::Lease)?;
        Self { lease, ..self }.lease_outlasts_skew()
    }

    /// The largest difference between the clocks of any two runners.
    ///
    /// # Errors
    /// Rejects a skew shorter than one millisecond or not shorter than half the lease.
    pub fn with_max_clock_skew(self, max_clock_skew: Duration) -> Result<Self, JobTimingsError> {
        whole(max_clock_skew, JobTiming::MaxClockSkew)?;
        Self {
            max_clock_skew,
            ..self
        }
        .lease_outlasts_skew()
    }

    /// How long a finished or discarded job is kept.
    ///
    /// # Errors
    /// Rejects a retention shorter than one millisecond.
    pub fn with_retain_settled(self, retain_settled: Duration) -> Result<Self, JobTimingsError> {
        whole(retain_settled, JobTiming::RetainSettled)?;
        Ok(Self {
            retain_settled,
            ..self
        })
    }

    /// How many `Later` outcomes in a row give their attempt back.
    #[must_use]
    pub const fn with_max_deferrals(mut self, limit: NonZeroU32) -> Self {
        self.max_deferrals = limit;
        self
    }

    #[must_use]
    pub const fn lease(&self) -> Duration {
        self.lease
    }

    #[must_use]
    pub const fn attempt_timeout(&self) -> Duration {
        self.attempt_timeout
    }

    #[must_use]
    pub const fn max_clock_skew(&self) -> Duration {
        self.max_clock_skew
    }

    #[must_use]
    pub const fn retain_settled(&self) -> Duration {
        self.retain_settled
    }

    #[must_use]
    pub const fn max_deferrals(&self) -> NonZeroU32 {
        self.max_deferrals
    }

    fn lease_outlasts_skew(self) -> Result<Self, JobTimingsError> {
        match self.max_clock_skew.checked_mul(2) {
            Some(doubled) if self.lease > doubled => Ok(self),
            _ => Err(JobTimingsError::LeaseWithinSkew {
                lease: self.lease,
                max_clock_skew: self.max_clock_skew,
            }),
        }
    }
}

fn whole(value: Duration, timing: JobTiming) -> Result<(), JobTimingsError> {
    if value < Duration::from_millis(1) {
        return Err(JobTimingsError::BelowOneMillisecond { timing });
    }
    Ok(())
}

/// Names one limit of [`JobTimings`] in an error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobTiming {
    Lease,
    AttemptTimeout,
    MaxClockSkew,
    RetainSettled,
}

/// Why a [`JobTimings`] was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobTimingsError {
    /// Stored instants are whole milliseconds, so a shorter limit would be zero.
    BelowOneMillisecond { timing: JobTiming },
    LeaseWithinSkew {
        lease: Duration,
        max_clock_skew: Duration,
    },
}

impl fmt::Display for JobTimingsError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BelowOneMillisecond { timing } => {
                write!(formatter, "{timing:?} must be at least one millisecond")
            }
            Self::LeaseWithinSkew {
                lease,
                max_clock_skew,
            } => write!(
                formatter,
                "a lease of {lease:?} is not longer than twice the clock skew {max_clock_skew:?}"
            ),
        }
    }
}

impl Error for JobTimingsError {}
