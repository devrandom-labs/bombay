//! Monotonic, bounded revocation floors that never forget a revocation.

use core::fmt;
use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroUsize;

use super::AuthorizationRefusal;

/// Revision of one issuer's authority. It is not a message sequence: a
/// revocation raises the lowest revision that is still accepted.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct AuthorityRevision(u64);

impl AuthorityRevision {
    /// The revision of authority that was never rotated.
    pub const ZERO: Self = Self(0);

    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    #[must_use]
    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }
}

impl From<u64> for AuthorityRevision {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl fmt::Display for AuthorityRevision {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Whether every recorded revocation still has its own floor.
#[must_use]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RevocationFloorState {
    /// Each revoked key has its own floor and no other key is refused.
    #[default]
    Exact,
    /// Capacity displaced at least one floor, so `overflow_floor` now applies to
    /// every key and refuses every role that carries no revision.
    Saturated { overflow_floor: AuthorityRevision },
}

/// Lowest accepted [`AuthorityRevision`] per key, bounded by `capacity`.
///
/// At capacity the oldest floor is displaced into one floor shared by all keys.
/// Saturation can refuse authority that was never revoked, but it never accepts
/// authority that was.
#[derive(Debug)]
pub struct RevocationFloors<Key> {
    entries: BTreeMap<Key, AuthorityRevision>,
    order: VecDeque<Key>,
    capacity: NonZeroUsize,
    overflow_floor: AuthorityRevision,
}

impl<Key: Ord + Clone> RevocationFloors<Key> {
    #[must_use]
    pub const fn new(capacity: NonZeroUsize) -> Self {
        Self {
            entries: BTreeMap::new(),
            order: VecDeque::new(),
            capacity,
            overflow_floor: AuthorityRevision::ZERO,
        }
    }

    /// Raise the floor of `key` to at least `minimum` and return the floor that
    /// [`Self::check`] now applies to it, which includes the shared overflow
    /// floor. A floor never falls, and a zero floor is not recorded.
    pub fn raise(&mut self, key: Key, minimum: AuthorityRevision) -> AuthorityRevision {
        let recorded = self.entries.get(&key).copied().unwrap_or_default();
        let floor = recorded.max(minimum);
        if floor.is_zero() {
            return self.overflow_floor;
        }
        if !recorded.is_zero() {
            self.order.retain(|queued| queued != &key);
        } else if self.entries.len() >= self.capacity.get()
            && let Some(oldest) = self.order.pop_front()
            && let Some(displaced) = self.entries.remove(&oldest)
        {
            self.overflow_floor = self.overflow_floor.max(displaced);
        }
        self.order.push_back(key.clone());
        self.entries.insert(key, floor);
        floor.max(self.overflow_floor)
    }

    /// Check a role that carries its own `revision`.
    ///
    /// # Errors
    /// Returns [`AuthorizationRefusal::Stale`] below the floor of `key` or below
    /// the shared overflow floor.
    pub fn check(
        &self,
        key: &Key,
        revision: AuthorityRevision,
    ) -> Result<(), AuthorizationRefusal> {
        let recorded = self.entries.get(key).copied().unwrap_or_default();
        if revision < recorded.max(self.overflow_floor) {
            return Err(AuthorizationRefusal::Stale);
        }
        Ok(())
    }

    /// Whether a role that carries no revision, such as a delegated leaf or a
    /// gateway, is refused. Any floor refuses it, and so does saturation.
    #[must_use]
    pub fn is_evicted(&self, key: &Key) -> bool {
        self.entries.contains_key(key) || !self.overflow_floor.is_zero()
    }

    /// Report whether any floor was displaced.
    pub const fn state(&self) -> RevocationFloorState {
        if self.overflow_floor.is_zero() {
            RevocationFloorState::Exact
        } else {
            RevocationFloorState::Saturated {
                overflow_floor: self.overflow_floor,
            }
        }
    }
}
