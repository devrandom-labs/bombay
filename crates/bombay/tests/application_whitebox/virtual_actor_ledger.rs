//! Whitebox tests of the virtual actor restart ledger.

use core::num::NonZeroUsize;
use core::time::Duration;
use std::time::Instant;

use super::{LedgerOverflow, RestartLedger, VirtualHydrationError};
use crate::application::virtual_actors::VirtualActorRecovery;

const WINDOW: Duration = Duration::from_secs(5);
const ONE_RESTART: VirtualActorRecovery = VirtualActorRecovery::OneForOne {
    max_restarts: 1,
    window: WINDOW,
};

fn ledger(capacity: usize, overflow: LedgerOverflow) -> RestartLedger<&'static str> {
    RestartLedger::new(
        NonZeroUsize::new(capacity).expect("a positive capacity"),
        overflow,
    )
}

#[test]
fn no_restart_key_stays_dead_when_the_ledger_is_full() {
    let ledger = ledger(2, LedgerOverflow::RefuseUntracked);
    let recovery = VirtualActorRecovery::NoRestart;
    let at = Instant::now();
    for key in ["first", "second", "third"] {
        ledger.record_crash(&key, recovery, at);
    }
    assert_eq!(
        ledger.allow_activation(&"first", recovery, at),
        Err(VirtualHydrationError::RestartBudgetExhausted)
    );
    assert_eq!(
        ledger.allow_activation(&"third", recovery, at),
        Err(VirtualHydrationError::CrashLedgerFull)
    );
}

#[test]
fn forget_oldest_resets_only_the_key_that_crashed_longest_ago() {
    let ledger = ledger(2, LedgerOverflow::ForgetOldest);
    let recovery = VirtualActorRecovery::NoRestart;
    let at = Instant::now();
    for key in ["first", "second", "first", "third"] {
        ledger.record_crash(&key, recovery, at);
    }
    assert_eq!(ledger.allow_activation(&"second", recovery, at), Ok(()));
    for held in ["first", "third"] {
        assert_eq!(
            ledger.allow_activation(&held, recovery, at),
            Err(VirtualHydrationError::RestartBudgetExhausted)
        );
    }
}

#[test]
fn one_for_one_budget_is_not_reset_by_other_keys_crashing() {
    let ledger = ledger(2, LedgerOverflow::RefuseUntracked);
    let at = Instant::now();
    ledger.record_crash(&"looping", ONE_RESTART, at);
    assert_eq!(ledger.allow_activation(&"looping", ONE_RESTART, at), Ok(()));
    ledger.record_crash(&"looping", ONE_RESTART, at);
    for other in ["second", "third", "fourth"] {
        ledger.record_crash(&other, ONE_RESTART, at);
    }
    assert_eq!(
        ledger.allow_activation(&"looping", ONE_RESTART, at),
        Err(VirtualHydrationError::RestartBudgetExhausted)
    );
}

#[test]
fn untracked_key_is_refused_while_full_and_admitted_after_a_window_passes() {
    let ledger = ledger(1, LedgerOverflow::RefuseUntracked);
    let crashed = Instant::now();
    ledger.record_crash(&"crashed", ONE_RESTART, crashed);
    let window_ends = crashed + WINDOW;
    let just_before = window_ends
        .checked_sub(Duration::from_nanos(1))
        .expect("the window is longer than a nanosecond");
    assert_eq!(
        ledger.allow_activation(&"untracked", ONE_RESTART, just_before),
        Err(VirtualHydrationError::CrashLedgerFull)
    );
    assert_eq!(
        ledger.allow_activation(&"untracked", ONE_RESTART, window_ends),
        Ok(())
    );
}

#[test]
fn configured_capacity_below_64_is_honored() {
    let ledger = ledger(1, LedgerOverflow::RefuseUntracked);
    let at = Instant::now();
    assert_eq!(ledger.allow_activation(&"second", ONE_RESTART, at), Ok(()));
    ledger.record_crash(&"first", ONE_RESTART, at);
    assert_eq!(
        ledger.allow_activation(&"second", ONE_RESTART, at),
        Err(VirtualHydrationError::CrashLedgerFull)
    );
}
