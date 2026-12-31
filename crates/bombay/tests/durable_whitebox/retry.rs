//! Whitebox tests of the seeded retry backoff.

use core::num::NonZeroU32;
use core::time::Duration;

use super::Backoff;
use crate::domain::durable::RetryPolicy;

fn nth(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).expect("attempts are counted from one")
}

#[test]
fn a_delay_depends_only_on_the_seed_and_the_attempt() {
    let policy = RetryPolicy::standard();
    for attempt in [1, 2, 3, policy.max_attempts().get()] {
        assert_eq!(
            policy.delay(7, nth(attempt)),
            policy.delay(7, nth(attempt)),
            "attempt {attempt}"
        );
    }
    assert_ne!(policy.delay(7, nth(1)), policy.delay(8, nth(1)));
}

#[test]
fn jitter_stays_between_the_base_delay_and_twice_it() {
    let policy = RetryPolicy::standard();
    for (attempt, base_secs) in [(1, 1), (2, 2), (9, 256), (10, 300), (20, 300)] {
        let base = Duration::from_secs(base_secs);
        let delay = policy.delay(42, nth(attempt));
        assert!(
            delay >= base && delay <= base * 2,
            "attempt {attempt}: {delay:?}"
        );
    }
}

#[test]
fn success_starts_the_pause_again() {
    let mut backoff = Backoff::new(RetryPolicy::store_pause(), 3);
    let first = backoff.failed();
    assert_ne!(backoff.failed(), first);
    backoff.succeeded();
    assert_eq!(backoff.failed(), first);
}
