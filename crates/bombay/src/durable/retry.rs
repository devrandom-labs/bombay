//! Retry delays, computed by `backon` from a [`RetryPolicy`].

use core::fmt;
use core::num::NonZeroU32;
use core::time::Duration;

use backon::{BackoffBuilder, ExponentialBuilder};

use crate::domain::durable::RetryPolicy;

type Delays = <ExponentialBuilder as BackoffBuilder>::Backoff;

fn delays(policy: &RetryPolicy, seed: u64) -> Delays {
    ExponentialBuilder::new()
        .with_min_delay(policy.min_delay())
        .with_max_delay(policy.max_delay())
        .with_factor(policy.factor())
        .without_max_times()
        .with_jitter()
        .with_jitter_seed(seed)
        .build()
}

impl RetryPolicy {
    /// How long to wait after `attempt` failed.
    ///
    /// The result depends only on this policy, `seed` and `attempt`, so a delay
    /// survives a change of process. Jitter adds up to the delay again, so it can
    /// reach twice [`Self::max_delay`].
    #[must_use]
    pub fn delay(&self, seed: u64, attempt: NonZeroU32) -> Duration {
        (0..attempt.get())
            .zip(delays(self, seed))
            .last()
            .map_or_else(|| self.max_delay(), |(_, delay)| delay)
    }
}

/// The growing pause of one loop that repeats until it succeeds.
pub(crate) struct Backoff {
    policy: RetryPolicy,
    seed: u64,
    delays: Delays,
}

impl Backoff {
    pub(crate) fn new(policy: RetryPolicy, seed: u64) -> Self {
        Self {
            delays: delays(&policy, seed),
            policy,
            seed,
        }
    }

    /// The pause after one more failure in a row.
    pub(crate) fn failed(&mut self) -> Duration {
        self.delays
            .next()
            .unwrap_or_else(|| self.policy.max_delay())
    }

    /// Start again from the smallest pause.
    pub(crate) fn succeeded(&mut self) {
        self.delays = delays(&self.policy, self.seed);
    }
}

impl fmt::Debug for Backoff {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Backoff")
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[path = "../../tests/durable_whitebox/retry.rs"]
mod tests;
