use std::num::{NonZeroU32, NonZeroU64};
use std::time::Duration;

const NANOS_PER_MILLI: u128 = 1_000_000;

/// An absolute instant in milliseconds since the Unix epoch, supplied by the caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PersistentTimestamp(u64);

impl PersistentTimestamp {
    #[must_use]
    pub const fn from_unix_millis(value: u64) -> Self {
        Self(value)
    }

    #[must_use]
    pub const fn unix_millis(self) -> u64 {
        self.0
    }

    /// This instant plus `delay`, rounded up to a whole millisecond so that
    /// nothing scheduled with it runs early. `None` when it is not representable.
    #[must_use]
    pub fn checked_add(self, delay: Duration) -> Option<Self> {
        whole_millis(delay)
            .and_then(|millis| self.0.checked_add(millis))
            .map(Self)
    }

    /// This instant minus `delay`, or `None` before the Unix epoch.
    #[must_use]
    pub fn checked_sub(self, delay: Duration) -> Option<Self> {
        whole_millis(delay)
            .and_then(|millis| self.0.checked_sub(millis))
            .map(Self)
    }

    /// How long after `earlier` this instant is, or `None` when it is before it.
    #[must_use]
    pub fn checked_since(self, earlier: Self) -> Option<Duration> {
        self.0.checked_sub(earlier.0).map(Duration::from_millis)
    }
}

fn whole_millis(delay: Duration) -> Option<u64> {
    u64::try_from(delay.as_nanos().div_ceil(NANOS_PER_MILLI)).ok()
}

/// Which run of a job this is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Occurrence {
    /// The only run of a job that does not repeat.
    Single,
    /// The n-th run of a repeating job, counted from 1.
    Repeat(NonZeroU64),
}

/// When a job runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobSchedule {
    /// Runnable as soon as it is enqueued.
    Now,
    /// Runnable at this instant; a past instant is runnable at once.
    At(PersistentTimestamp),
    /// Runnable at `first`, then every `period` after each occurrence's due time.
    Every {
        first: PersistentTimestamp,
        period: JobPeriod,
        missed: MissedTicks,
    },
}

/// A non-zero whole-millisecond period.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobPeriod(NonZeroU64);

impl JobPeriod {
    #[must_use]
    pub const fn from_millis(millis: NonZeroU64) -> Self {
        Self(millis)
    }

    #[must_use]
    pub const fn as_millis(self) -> NonZeroU64 {
        self.0
    }
}

/// What a repeating job does about occurrences whose due time passed unserved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MissedTicks {
    /// Run once now, then resume on the grid after now.
    Skip,
    /// Run each missed occurrence, oldest first, at most this many, then `Skip`.
    Replay { limit: NonZeroU32 },
}

/// The occurrence that follows a finished one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct NextOccurrence {
    pub(super) occurrence: Occurrence,
    pub(super) due: PersistentTimestamp,
    pub(super) backlog_runs: u32,
}

/// What finished, and when.
#[derive(Clone, Copy, Debug)]
pub(super) struct FinishedOccurrence {
    pub(super) occurrence: Occurrence,
    pub(super) due: PersistentTimestamp,
    /// Runs already spent on the current backlog of missed occurrences.
    pub(super) backlog_runs: u32,
    pub(super) now: PersistentTimestamp,
}

/// Where a schedule goes after one occurrence is done.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Advance {
    Ends,
    Next(NextOccurrence),
    /// The next occurrence's number or instant is not representable.
    Overflows,
}

impl JobSchedule {
    pub(super) const fn first_due(self, now: PersistentTimestamp) -> PersistentTimestamp {
        match self {
            Self::Now => now,
            Self::At(due) | Self::Every { first: due, .. } => due,
        }
    }

    pub(super) const fn first_occurrence(self) -> Occurrence {
        match self {
            Self::Now | Self::At(_) => Occurrence::Single,
            Self::Every { .. } => Occurrence::Repeat(NonZeroU64::MIN),
        }
    }

    pub(super) fn after(self, finished: FinishedOccurrence) -> Advance {
        let (Self::Every { period, missed, .. }, Occurrence::Repeat(number)) =
            (self, finished.occurrence)
        else {
            return Advance::Ends;
        };
        next_on_grid(period, missed, finished)
            .zip(number.checked_add(1))
            .map_or(Advance::Overflows, |(slot, number)| {
                Advance::Next(NextOccurrence {
                    occurrence: Occurrence::Repeat(number),
                    due: slot.due,
                    backlog_runs: slot.backlog_runs,
                })
            })
    }
}

struct GridSlot {
    due: PersistentTimestamp,
    backlog_runs: u32,
}

fn next_on_grid(
    period: JobPeriod,
    missed: MissedTicks,
    finished: FinishedOccurrence,
) -> Option<GridSlot> {
    let period = period.0;
    let following = finished.due.0.checked_add(period.get())?;
    let Some(late_by) = finished.now.0.checked_sub(following) else {
        return Some(GridSlot {
            due: PersistentTimestamp(following),
            backlog_runs: 0,
        });
    };
    // The run that just finished was itself the oldest missed occurrence.
    let spent = finished.backlog_runs.max(1);
    if let MissedTicks::Replay { limit } = missed
        && spent < limit.get()
    {
        return Some(GridSlot {
            due: PersistentTimestamp(following),
            backlog_runs: spent.checked_add(1)?,
        });
    }
    let skipped = (late_by / period).checked_add(1)?;
    let due = skipped
        .checked_mul(period.get())
        .and_then(|distance| following.checked_add(distance))?;
    Some(GridSlot {
        due: PersistentTimestamp(due),
        backlog_runs: 0,
    })
}
