//! How long a store lease protects its holder.
//!
//! The store counts a lease from when it commits the write. The holder cannot see that
//! instant, so it counts from before it sent the write, which is never later, and stops
//! early by a guard for clocks that run at different rates (Gray and Cheriton, SOSP 1989).

use core::num::NonZeroU64;
use core::time::Duration;

/// The length of a lease in the store and at its holder.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LeaseTerm {
    ttl: Duration,
    stored_ttl: NonZeroU64,
    window: Duration,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum LeaseTermError {
    #[error("a lease of {ttl:?} is not a whole number of milliseconds that a store can count")]
    Unrepresentable { ttl: Duration },
    #[error("a drift guard of {guard:?} leaves nothing of a lease of {ttl:?}")]
    GuardCoversLease { ttl: Duration, guard: Duration },
}

impl LeaseTerm {
    /// How often the holder renews within its window: one renewal may be lost entirely.
    const RENEWALS_PER_WINDOW: u32 = 3;

    /// A lease of `ttl`, of which the holder does not use the last `guard`.
    ///
    /// # Errors
    /// The lease must be a whole number of milliseconds and longer than its guard.
    pub fn new(ttl: Duration, guard: Duration) -> Result<Self, LeaseTermError> {
        let stored_ttl = u64::try_from(ttl.as_millis())
            .ok()
            .and_then(NonZeroU64::new)
            .filter(|millis| Duration::from_millis(millis.get()) == ttl)
            .ok_or(LeaseTermError::Unrepresentable { ttl })?;
        let window = ttl
            .checked_sub(guard)
            .filter(|window| !(*window / Self::RENEWALS_PER_WINDOW).is_zero())
            .ok_or(LeaseTermError::GuardCoversLease { ttl, guard })?;
        Ok(Self {
            ttl,
            stored_ttl,
            window,
        })
    }

    #[must_use]
    pub const fn ttl(self) -> Duration {
        self.ttl
    }

    /// The lease as the store counts it, in milliseconds.
    #[must_use]
    pub const fn stored_ttl(self) -> NonZeroU64 {
        self.stored_ttl
    }

    /// How long after it sent the claim or renewal the holder may rely on it.
    #[must_use]
    pub const fn window(self) -> Duration {
        self.window
    }

    #[must_use]
    pub fn renew_every(self) -> Duration {
        self.window / Self::RENEWALS_PER_WINDOW
    }
}
