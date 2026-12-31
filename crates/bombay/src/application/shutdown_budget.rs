//! How long an application's retirement may take.

use core::time::Duration;

use tokio::time::Instant;

/// How long [`RunningApp::shutdown`](crate::RunningApp::shutdown) may take to
/// retire everything the application started.
///
/// One budget covers the whole retirement: an entry that finishes early leaves
/// its time to the next, and one that hangs costs the budget once.
///
/// Withdrawing the mesh routes and answering their accepted calls comes first. It
/// has half of the time before the store reserve, after which the mesh session is
/// cut and the calls still running are left unanswered.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShutdownBudget {
    total: Duration,
    /// When actors and followers must have ended; the rest is the store reserve.
    before_reserve: Duration,
}

/// Why a [`ShutdownBudget`] was refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ShutdownBudgetError {
    /// Nothing can retire in no time.
    #[error("a shutdown budget must be longer than zero")]
    ZeroTotal,
    /// The total is longer than [`ShutdownBudget::MAX_TOTAL`].
    #[error(
        "a shutdown budget of {total:?} is longer than {:?}",
        ShutdownBudget::MAX_TOTAL
    )]
    TotalAboveMaximum {
        /// The requested total.
        total: Duration,
    },
    /// The reserve leaves actors no time at all.
    #[error("the store reserve {store_reserve:?} is not shorter than the total {total:?}")]
    ReserveNotShorter {
        /// The requested total.
        total: Duration,
        /// The requested store reserve.
        store_reserve: Duration,
    },
}

impl ShutdownBudget {
    /// The longest accepted total: thirty days, which every monotonic clock
    /// can add to the present.
    pub const MAX_TOTAL: Duration = Duration::from_hours(30 * 24);

    /// Allow `total`, of which the last `store_reserve` is kept for durable
    /// families and state tables to finish the writes they admitted.
    ///
    /// # Errors
    /// Rejects a zero `total`, one above [`Self::MAX_TOTAL`], and a
    /// `store_reserve` that is not shorter than `total`.
    pub fn new(total: Duration, store_reserve: Duration) -> Result<Self, ShutdownBudgetError> {
        if total.is_zero() {
            return Err(ShutdownBudgetError::ZeroTotal);
        }
        if total > Self::MAX_TOTAL {
            return Err(ShutdownBudgetError::TotalAboveMaximum { total });
        }
        total
            .checked_sub(store_reserve)
            .filter(|before_reserve| !before_reserve.is_zero())
            .map(|before_reserve| Self {
                total,
                before_reserve,
            })
            .ok_or(ShutdownBudgetError::ReserveNotShorter {
                total,
                store_reserve,
            })
    }

    /// 25 s in total, of which the last 10 s are kept for families and tables:
    /// it ends inside a 30 s orchestrator grace period.
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            total: Duration::from_secs(25),
            before_reserve: Duration::from_secs(15),
        }
    }

    /// The deadlines of a retirement that begins at `start`.
    pub(super) fn deadlines(self, start: Instant) -> RetirementDeadlines {
        RetirementDeadlines {
            #[cfg(feature = "durable")]
            drain: start + self.before_reserve / 10 * 9,
            withdrawal: start + self.before_reserve / 2,
            before_reserve: start + self.before_reserve,
            total: start + self.total,
        }
    }
}

impl Default for ShutdownBudget {
    fn default() -> Self {
        Self::standard()
    }
}

/// The instants one retirement ends its phases by.
#[derive(Clone, Copy)]
pub(super) struct RetirementDeadlines {
    /// What a follower still finishes. It is before `before_reserve`, so that a follower
    /// that gave up an attempt is still joined.
    #[cfg(feature = "durable")]
    pub(super) drain: Instant,
    /// The mesh routes and the calls they accepted. The rest is left to the actors, who may
    /// be what such a call waits for.
    pub(super) withdrawal: Instant,
    /// Actors and followers.
    pub(super) before_reserve: Instant,
    /// Families and state tables.
    pub(super) total: Instant,
}

#[cfg(test)]
#[path = "../../tests/application_whitebox/shutdown_budget.rs"]
mod tests;
