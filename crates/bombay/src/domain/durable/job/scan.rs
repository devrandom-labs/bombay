use std::num::NonZeroUsize;
use std::time::Duration;

use super::schedule::PersistentTimestamp;

/// How many distinct keys one batch may touch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyBudget(NonZeroUsize);

/// Whether a batch may grow to a given number of distinct keys.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyAdmission {
    Fits,
    /// Close the batch before adding this change.
    Exceeds,
}

impl KeyBudget {
    /// The most keys a batch touches, whatever the store allows.
    pub const CEILING: NonZeroUsize = NonZeroUsize::MIN.saturating_add(255);

    /// The budget of a store that locks single keys up to `point_lock_keys` per
    /// batch, or whose limit is unknown.
    #[must_use]
    pub fn new(point_lock_keys: Option<NonZeroUsize>) -> Self {
        Self(point_lock_keys.map_or(Self::CEILING, |limit| limit.min(Self::CEILING)))
    }

    #[must_use]
    pub const fn get(self) -> NonZeroUsize {
        self.0
    }

    /// Judge a batch that would touch `distinct_keys` keys in all.
    pub const fn admit(self, distinct_keys: usize) -> KeyAdmission {
        if distinct_keys <= self.0.get() {
            KeyAdmission::Fits
        } else {
            KeyAdmission::Exceeds
        }
    }
}

/// What a scan cycle did with one row it was shown.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowFate {
    /// The row was claimed, settled, pruned or found gone.
    Left,
    /// The row is still due: no slot was free, or its write conflicted.
    Stayed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Contiguity {
    EveryRowLeft,
    Broken,
}

/// The position below which a runner has seen every due row leave.
///
/// A cycle resumes from the floor instead of from the start, so handled rows
/// are not walked again. Rows written below it, by a commit slower than the
/// clock-skew margin or by a clock outside it, are found by the full rescan:
/// they are delayed by at most one rescan interval and never lost.
#[derive(Clone, Debug)]
pub struct ScanFloor<Cursor> {
    floor: Option<Cursor>,
    contiguity: Contiguity,
    last_full: Option<PersistentTimestamp>,
    full_rescan: Duration,
    max_clock_skew: Duration,
}

impl<Cursor: Clone> ScanFloor<Cursor> {
    #[must_use]
    pub const fn new(full_rescan: Duration, max_clock_skew: Duration) -> Self {
        Self {
            floor: None,
            contiguity: Contiguity::EveryRowLeft,
            last_full: None,
            full_rescan,
            max_clock_skew,
        }
    }

    /// Begin a cycle at `now` and return where it starts; `None` is the first row.
    pub fn begin_cycle(&mut self, now: PersistentTimestamp) -> Option<Cursor> {
        self.contiguity = Contiguity::EveryRowLeft;
        let rested = self
            .last_full
            .and_then(|last| now.checked_since(last))
            .is_some_and(|elapsed| elapsed < self.full_rescan);
        if !rested {
            self.last_full = Some(now);
            self.floor = None;
        }
        self.floor.clone()
    }

    /// Record what happened to the next row of the cycle, in scan order.
    pub fn record(
        &mut self,
        row: Cursor,
        attention: PersistentTimestamp,
        fate: RowFate,
        now: PersistentTimestamp,
    ) {
        let settled_past = now
            .checked_sub(self.max_clock_skew)
            .is_some_and(|margin| attention < margin);
        if self.contiguity == Contiguity::EveryRowLeft && fate == RowFate::Left && settled_past {
            self.floor = Some(row);
        } else {
            self.contiguity = Contiguity::Broken;
        }
    }
}
