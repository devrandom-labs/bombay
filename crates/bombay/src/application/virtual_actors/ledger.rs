//! Bounded record of the keys whose activation crashed (`B15`, `M5`).

use core::hash::Hash;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::collections::VecDeque;
use std::time::Instant;

use hashlink::LruCache;
use parking_lot::Mutex;

use super::VirtualActorRecovery;

/// What a virtual actor family does when it cannot record another crashed key.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum LedgerOverflow {
    /// Refuse to activate keys the ledger does not hold until it has space.
    #[default]
    RefuseUntracked,
    /// Forget the key that crashed longest ago. That key's restart budget is
    /// reset, so a key [`VirtualActorRecovery::NoRestart`] retired can start again.
    ForgetOldest,
}

/// Why a virtual actor key was not activated.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub(crate) enum VirtualHydrationError {
    #[error("the key has used every restart its recovery policy allows")]
    RestartBudgetExhausted,
    /// The crash ledger is full and this key is not in it.
    #[error("the crash ledger is full and does not hold this key")]
    CrashLedgerFull,
}

/// The crash history of each key, the key that crashed longest ago first.
pub(super) struct RestartLedger<Key> {
    capacity: NonZeroUsize,
    overflow: LedgerOverflow,
    /// Shared by the hydrations of different tasks and never held across an
    /// await. The map itself is unbounded; `capacity` bounds it here.
    crashes: Mutex<LruCache<Key, VecDeque<Instant>>>,
}

impl<Key: Clone + Eq + Hash> RestartLedger<Key> {
    pub(super) fn new(capacity: NonZeroUsize, overflow: LedgerOverflow) -> Self {
        Self {
            capacity,
            overflow,
            crashes: Mutex::new(LruCache::new_unbounded()),
        }
    }

    /// Whether `recovery` lets `key` activate at `now`.
    pub(super) fn allow_activation(
        &self,
        key: &Key,
        recovery: VirtualActorRecovery,
        now: Instant,
    ) -> Result<(), VirtualHydrationError> {
        let mut crashes = self.crashes.lock();
        // `peek_mut` keeps the crash order: an activation is not a crash.
        let Some(history) = crashes.peek_mut(key) else {
            return self.admit_untracked(&mut crashes, recovery, now);
        };
        match recovery {
            VirtualActorRecovery::NoRestart => Err(VirtualHydrationError::RestartBudgetExhausted),
            VirtualActorRecovery::OneForOne {
                max_restarts,
                window,
            } => {
                forget_expired(history, window, now);
                let recent = history.len();
                if recent == 0 {
                    crashes.remove(key);
                }
                match u32::try_from(recent) {
                    Ok(recent) if recent <= max_restarts => Ok(()),
                    Ok(_) | Err(_) => Err(VirtualHydrationError::RestartBudgetExhausted),
                }
            }
        }
    }

    fn admit_untracked(
        &self,
        crashes: &mut LruCache<Key, VecDeque<Instant>>,
        recovery: VirtualActorRecovery,
        now: Instant,
    ) -> Result<(), VirtualHydrationError> {
        match self.overflow {
            LedgerOverflow::ForgetOldest => Ok(()),
            LedgerOverflow::RefuseUntracked => {
                if self.has_capacity(crashes, recovery, now) {
                    Ok(())
                } else {
                    Err(VirtualHydrationError::CrashLedgerFull)
                }
            }
        }
    }

    /// Record that `key`'s activation crashed at `at`.
    pub(super) fn record_crash(&self, key: &Key, recovery: VirtualActorRecovery, at: Instant) {
        let mut crashes = self.crashes.lock();
        // `get_mut` moves the key to the most recently crashed end.
        if let Some(history) = crashes.get_mut(key) {
            if let VirtualActorRecovery::OneForOne { window, .. } = recovery {
                forget_expired(history, window, at);
            }
            history.push_back(at);
            return;
        }
        if !self.has_capacity(&mut crashes, recovery, at) {
            match self.overflow {
                // Every untracked key stays refused while the ledger is full,
                // this one included.
                LedgerOverflow::RefuseUntracked => return,
                LedgerOverflow::ForgetOldest => {
                    crashes.remove_lru();
                }
            }
        }
        crashes.insert(key.clone(), VecDeque::from([at]));
    }

    /// Whether one more key fits, once a full ledger dropped the histories that
    /// lie wholly outside their window. The keys are in crash order, so the
    /// first one still inside its window ends the search.
    fn has_capacity(
        &self,
        crashes: &mut LruCache<Key, VecDeque<Instant>>,
        recovery: VirtualActorRecovery,
        now: Instant,
    ) -> bool {
        if let VirtualActorRecovery::OneForOne { window, .. } = recovery {
            while crashes.len() >= self.capacity.get()
                && crashes.iter().next().is_some_and(|(_, history)| {
                    history
                        .back()
                        .is_none_or(|&latest| has_expired(latest, window, now))
                })
            {
                crashes.remove_lru();
            }
        }
        crashes.len() < self.capacity.get()
    }
}

/// A crash counts until `window` has passed since it. An instant later than
/// `now` has not aged at all.
fn has_expired(crash: Instant, window: Duration, now: Instant) -> bool {
    now.checked_duration_since(crash)
        .is_some_and(|age| age >= window)
}

fn forget_expired(history: &mut VecDeque<Instant>, window: Duration, now: Instant) {
    while history
        .front()
        .is_some_and(|&oldest| has_expired(oldest, window, now))
    {
        history.pop_front();
    }
}

#[cfg(test)]
#[path = "../../../tests/application_whitebox/virtual_actor_ledger.rs"]
mod tests;
