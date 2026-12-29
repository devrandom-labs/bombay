//! Monotonic, bounded revocation floors that never forget a revocation.

use core::fmt;
use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroUsize;

use super::{AuthorizationRefusal, PrincipalAid};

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

/// Lowest authority accepted for one principal or topic subscriber.
///
/// [`Self::AtLeast`] admits revisions at or above a finite [`AuthorityRevision`],
/// while [`Self::Revoked`] refuses every revision including `u64::MAX`.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum AuthorityFloor {
    /// Refuse revisions strictly below the given revision.
    AtLeast(AuthorityRevision),
    /// Refuse every revision, including `AuthorityRevision::new(u64::MAX)`.
    Revoked,
}

impl Default for AuthorityFloor {
    fn default() -> Self {
        Self::AtLeast(AuthorityRevision::ZERO)
    }
}

impl AuthorityFloor {
    /// Open floor that admits every revision (`AtLeast(AuthorityRevision::ZERO)`).
    pub const OPEN: Self = Self::AtLeast(AuthorityRevision::ZERO);

    /// Whether this floor imposes no restriction (`AtLeast(AuthorityRevision::ZERO)`).
    #[must_use]
    pub const fn is_open(self) -> bool {
        matches!(self, Self::AtLeast(revision) if revision.is_zero())
    }

    /// Whether `revision` satisfies this floor.
    #[must_use]
    pub const fn admits(self, revision: AuthorityRevision) -> bool {
        match self {
            Self::AtLeast(minimum) => revision.get() >= minimum.get(),
            Self::Revoked => false,
        }
    }
}

impl From<AuthorityRevision> for AuthorityFloor {
    fn from(revision: AuthorityRevision) -> Self {
        Self::AtLeast(revision)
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
    Saturated { overflow_floor: AuthorityFloor },
}

/// Lowest accepted [`AuthorityFloor`] per key, bounded by `capacity`.
///
/// At capacity the oldest floor is displaced into one floor shared by all keys.
/// Saturation can refuse authority that was never revoked, but it never accepts
/// authority that was.
#[derive(Debug)]
pub struct RevocationFloors<Key> {
    entries: BTreeMap<Key, AuthorityFloor>,
    order: VecDeque<Key>,
    capacity: NonZeroUsize,
    overflow_floor: AuthorityFloor,
}

impl<Key: Ord + Clone> RevocationFloors<Key> {
    #[must_use]
    pub const fn new(capacity: NonZeroUsize) -> Self {
        Self {
            entries: BTreeMap::new(),
            order: VecDeque::new(),
            capacity,
            overflow_floor: AuthorityFloor::AtLeast(AuthorityRevision::ZERO),
        }
    }

    /// Raise the floor of `key` to at least `minimum` and return the floor that
    /// [`Self::check`] now applies to it, which includes the shared overflow
    /// floor. A floor never falls, and an open floor (`AtLeast(0)`) is not recorded.
    pub fn raise(&mut self, key: Key, minimum: AuthorityFloor) -> AuthorityFloor {
        let recorded = self.entries.get(&key).copied().unwrap_or_default();
        let floor = recorded.max(minimum);
        if floor.is_open() {
            return self.overflow_floor;
        }
        if !recorded.is_open() {
            self.order.retain(|queued| queued != &key);
        } else if self.entries.len() >= self.capacity.get() {
            // Prefer displacing the oldest finite floor so a single permanent
            // revocation never poisons `overflow_floor` while finite floors remain.
            // If every slot already holds `Revoked` and the incoming floor is finite,
            // fold it directly into `overflow_floor` instead of displacing a `Revoked`
            // entry and locking out honest peers.
            let finite_victim = self.order.iter().position(|queued| {
                matches!(self.entries.get(queued), Some(AuthorityFloor::AtLeast(_)))
            });
            if let Some(victim_idx) = finite_victim {
                if let Some(oldest) = self.order.remove(victim_idx)
                    && let Some(displaced) = self.entries.remove(&oldest)
                {
                    self.overflow_floor = self.overflow_floor.max(displaced);
                }
            } else if matches!(floor, AuthorityFloor::AtLeast(_)) {
                self.overflow_floor = self.overflow_floor.max(floor);
                return self.overflow_floor;
            } else if let Some(oldest) = self.order.pop_front()
                && let Some(displaced) = self.entries.remove(&oldest)
            {
                self.overflow_floor = self.overflow_floor.max(displaced);
            }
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
        if !recorded.max(self.overflow_floor).admits(revision) {
            return Err(AuthorizationRefusal::Stale);
        }
        Ok(())
    }

    /// Whether a role that carries no revision, such as a delegated leaf or a
    /// gateway, is refused. Any non-open floor refuses it, and so does saturation.
    #[must_use]
    pub fn is_evicted(&self, key: &Key) -> bool {
        self.entries.contains_key(key) || !self.overflow_floor.is_open()
    }

    /// The floors as an immutable value that links are checked against.
    #[must_use]
    pub fn view(&self) -> RevocationView<Key> {
        RevocationView {
            entries: self.entries.clone(),
            overflow_floor: self.overflow_floor,
        }
    }

    /// Report whether any floor was displaced.
    pub const fn state(&self) -> RevocationFloorState {
        if self.overflow_floor.is_open() {
            RevocationFloorState::Exact
        } else {
            RevocationFloorState::Saturated {
                overflow_floor: self.overflow_floor,
            }
        }
    }
}

/// The revocation floors at one moment, shared with everything that admits a peer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RevocationView<Key = PrincipalAid> {
    entries: BTreeMap<Key, AuthorityFloor>,
    overflow_floor: AuthorityFloor,
}

impl<Key> Default for RevocationView<Key> {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
            overflow_floor: AuthorityFloor::OPEN,
        }
    }
}

impl<Key: Ord> RevocationView<Key> {
    /// The lowest authority accepted for `key`, the shared overflow floor included.
    pub fn floor(&self, key: &Key) -> AuthorityFloor {
        self.entries
            .get(key)
            .copied()
            .unwrap_or_default()
            .max(self.overflow_floor)
    }

    /// Whether no floor was ever raised, so that every key is accepted.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.overflow_floor == AuthorityFloor::OPEN
    }

    /// Whether `key` is revoked for good.
    ///
    /// A link carries no authority revision, so a finite floor leaves the decision to the
    /// requests on it, which do.
    #[must_use]
    pub fn is_revoked(&self, key: &Key) -> bool {
        self.floor(key) == AuthorityFloor::Revoked
    }
}
