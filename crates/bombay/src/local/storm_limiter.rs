//! Shared cancel-safe activation storm limiter (`PLACE-10`).

use std::sync::Arc;

use parking_lot::Mutex;

use crate::domain::auth::AuthorityTime;
use crate::domain::placement::PlacementScope;
use crate::ports::placement::{PlacementStormConfig, PlacementStormLimiter, StormRefusal};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReservationState {
    Active,
    Settled,
}

/// Shared cancel-safe wrapper around [`PlacementStormLimiter`] for async runtimes.
#[derive(Clone, Debug)]
pub struct SharedStormLimiter {
    inner: Arc<Mutex<PlacementStormLimiter>>,
}

impl SharedStormLimiter {
    /// Construct a shared storm limiter with validated bounds.
    #[must_use]
    pub fn new(config: PlacementStormConfig) -> Self {
        Self {
            inner: Arc::new(Mutex::new(PlacementStormLimiter::new(config))),
        }
    }

    /// Construct a shared storm limiter with standard bounds.
    #[must_use]
    pub fn standard() -> Self {
        Self::new(PlacementStormConfig::standard())
    }

    /// Reserve a cancel-safe acquisition slot for `scope` at authority time `now`.
    ///
    /// # Errors
    /// Returns the exact [`StormRefusal`] when cooldown, concurrency, or burst limits reject the attempt.
    pub fn try_reserve(
        &self,
        scope: PlacementScope,
        now: AuthorityTime,
    ) -> Result<StormReservation, StormRefusal> {
        let mut limiter = self.inner.lock();
        limiter.try_begin(&scope, now)?;
        drop(limiter);
        Ok(StormReservation {
            limiter: Arc::clone(&self.inner),
            scope: Some(scope),
            state: ReservationState::Active,
        })
    }

    /// Current number of active in-flight acquisitions.
    #[must_use]
    pub fn in_flight(&self) -> usize {
        let limiter = self.inner.lock();
        limiter.in_flight()
    }

    /// Current number of tracked negative-cooldown scopes.
    #[must_use]
    pub fn negative_scope_count(&self) -> usize {
        let limiter = self.inner.lock();
        limiter.negative_scope_count()
    }
}

/// Cancel-safe RAII guard for one admitted storm slot.
///
/// Dropping without calling [`Self::commit_acquired`] or [`Self::commit_refused`]
/// releases only the in-flight slot without refunding burst budget, preventing
/// cancel-and-retry storm bypass.
#[must_use]
#[derive(Debug)]
pub struct StormReservation {
    limiter: Arc<Mutex<PlacementStormLimiter>>,
    scope: Option<PlacementScope>,
    state: ReservationState,
}

impl StormReservation {
    /// Settle this reservation as acquired.
    pub fn commit_acquired(mut self) {
        self.state = ReservationState::Settled;
        if let Some(scope) = self.scope.take() {
            let mut limiter = self.limiter.lock();
            limiter.finish_acquired(&scope);
        }
    }

    /// Settle this reservation as refused and record a bounded negative cooldown.
    pub fn commit_refused(mut self, now: AuthorityTime) {
        self.state = ReservationState::Settled;
        if let Some(scope) = self.scope.take() {
            let mut limiter = self.limiter.lock();
            limiter.finish_refused(scope, now);
        }
    }
}

impl Drop for StormReservation {
    fn drop(&mut self) {
        if matches!(self.state, ReservationState::Active) {
            let mut limiter = self.limiter.lock();
            limiter.abort_in_flight();
        }
    }
}
