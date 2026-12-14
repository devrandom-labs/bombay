//! Bounded absent-actor activation storm limiter (`PLACE-10`).

use core::num::{NonZeroU64, NonZeroUsize};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use parking_lot::Mutex;

use crate::domain::auth::AuthorityTime;
use crate::domain::placement::PlacementScope;

/// Validated bounds for [`PlacementStormLimiter`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PlacementStormConfig {
    max_in_flight_acquisitions: NonZeroUsize,
    max_burst_acquisitions: NonZeroUsize,
    window_ticks: NonZeroU64,
    refusal_cooldown_ticks: NonZeroU64,
    max_negative_scopes: NonZeroUsize,
}

impl PlacementStormConfig {
    /// Standard storm bounds: 16 in-flight, 64 burst per 1,000 ticks, 100-tick
    /// refusal cooldown, and at most 1,024 tracked negative-cooldown scopes.
    pub const fn standard() -> Self {
        Self {
            max_in_flight_acquisitions: const {
                NonZeroUsize::new(16).expect("positive max_in_flight_acquisitions")
            },
            max_burst_acquisitions: const {
                NonZeroUsize::new(64).expect("positive max_burst_acquisitions")
            },
            window_ticks: const { NonZeroU64::new(1_000).expect("positive window_ticks") },
            refusal_cooldown_ticks: const {
                NonZeroU64::new(100).expect("positive refusal_cooldown_ticks")
            },
            max_negative_scopes: const {
                NonZeroUsize::new(1_024).expect("positive max_negative_scopes")
            },
        }
    }

    /// Override the maximum concurrent in-flight acquisitions.
    pub const fn with_max_in_flight_acquisitions(mut self, value: NonZeroUsize) -> Self {
        self.max_in_flight_acquisitions = value;
        self
    }

    /// Override the maximum acquisitions admitted per burst window.
    pub const fn with_max_burst_acquisitions(mut self, value: NonZeroUsize) -> Self {
        self.max_burst_acquisitions = value;
        self
    }

    /// Override the burst window length in authority-clock ticks.
    pub const fn with_window_ticks(mut self, value: NonZeroU64) -> Self {
        self.window_ticks = value;
        self
    }

    /// Override the negative-scope refusal cooldown in authority-clock ticks.
    pub const fn with_refusal_cooldown_ticks(mut self, value: NonZeroU64) -> Self {
        self.refusal_cooldown_ticks = value;
        self
    }

    /// Override the maximum tracked negative-cooldown scopes.
    pub const fn with_max_negative_scopes(mut self, value: NonZeroUsize) -> Self {
        self.max_negative_scopes = value;
        self
    }

    #[must_use]
    pub const fn max_in_flight_acquisitions(self) -> NonZeroUsize {
        self.max_in_flight_acquisitions
    }

    #[must_use]
    pub const fn max_burst_acquisitions(self) -> NonZeroUsize {
        self.max_burst_acquisitions
    }

    #[must_use]
    pub const fn window_ticks(self) -> NonZeroU64 {
        self.window_ticks
    }

    #[must_use]
    pub const fn refusal_cooldown_ticks(self) -> NonZeroU64 {
        self.refusal_cooldown_ticks
    }

    #[must_use]
    pub const fn max_negative_scopes(self) -> NonZeroUsize {
        self.max_negative_scopes
    }
}

impl Default for PlacementStormConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Why an absent-actor placement acquisition was shed before reaching the authority.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StormRefusal {
    InFlightLimitExceeded,
    BurstBudgetExceeded { window_resets_at: AuthorityTime },
    ScopeCooldown { retry_after: AuthorityTime },
}

/// Pure bounded storm limiter (`sans-IO`; zero unbounded maps).
#[derive(Debug)]
pub struct PlacementStormLimiter {
    config: PlacementStormConfig,
    in_flight: usize,
    window_start: Option<AuthorityTime>,
    window_count: usize,
    cooldowns: BTreeMap<PlacementScope, AuthorityTime>,
    lru: VecDeque<PlacementScope>,
}

impl PlacementStormLimiter {
    /// Construct a storm limiter with validated bounds.
    #[must_use]
    pub fn new(config: PlacementStormConfig) -> Self {
        Self {
            config,
            in_flight: 0,
            window_start: None,
            window_count: 0,
            cooldowns: BTreeMap::new(),
            lru: VecDeque::new(),
        }
    }

    /// Construct a storm limiter with standard bounds.
    #[must_use]
    pub fn standard() -> Self {
        Self::new(PlacementStormConfig::standard())
    }

    /// Attempt to admit one placement acquisition for `scope` at authority time `now`.
    ///
    /// Fails closed on clock regression (never resetting the burst window when
    /// `now < window_start`) and saturates window/cooldown deadlines at `u64::MAX`.
    ///
    /// # Errors
    /// Returns the exact [`StormRefusal`] when cooldown, concurrency, or burst limits reject the attempt.
    pub fn try_begin(
        &mut self,
        scope: &PlacementScope,
        now: AuthorityTime,
    ) -> Result<(), StormRefusal> {
        if let Some(&retry_after) = self.cooldowns.get(scope) {
            if now < retry_after {
                return Err(StormRefusal::ScopeCooldown { retry_after });
            }
            self.remove_cooldown(scope);
        }
        if self.in_flight >= self.config.max_in_flight_acquisitions.get() {
            return Err(StormRefusal::InFlightLimitExceeded);
        }
        match self.window_start {
            None => {
                self.window_start = Some(now);
                self.window_count = 0;
            }
            Some(start) => {
                if let Some(end) = start.0.checked_add(self.config.window_ticks.get())
                    && now.0 >= end
                {
                    self.window_start = Some(now);
                    self.window_count = 0;
                }
                if self.window_count >= self.config.max_burst_acquisitions.get() {
                    let window_resets_at =
                        AuthorityTime(start.0.saturating_add(self.config.window_ticks.get()));
                    return Err(StormRefusal::BurstBudgetExceeded { window_resets_at });
                }
            }
        }
        self.in_flight = self.in_flight.saturating_add(1);
        self.window_count = self.window_count.saturating_add(1);
        Ok(())
    }

    /// Mark an admitted acquisition as succeeded, releasing its in-flight slot and clearing any cooldown.
    pub fn finish_acquired(&mut self, scope: &PlacementScope) {
        self.in_flight = self.in_flight.saturating_sub(1);
        self.remove_cooldown(scope);
    }

    /// Mark an admitted acquisition as refused, releasing its in-flight slot and recording a bounded cooldown.
    pub fn finish_refused(&mut self, scope: PlacementScope, now: AuthorityTime) {
        self.in_flight = self.in_flight.saturating_sub(1);
        let retry_after = AuthorityTime(
            now.0
                .saturating_add(self.config.refusal_cooldown_ticks.get()),
        );
        if let Some(existing) = self.cooldowns.get_mut(&scope) {
            *existing = (*existing).max(retry_after);
            self.touch_lru(&scope);
            return;
        }
        self.evict_if_full(now);
        self.cooldowns.insert(scope.clone(), retry_after);
        self.lru.push_back(scope);
    }

    /// Release an in-flight slot after cancellation without refunding the burst budget.
    pub fn abort_in_flight(&mut self) {
        self.in_flight = self.in_flight.saturating_sub(1);
    }

    /// Current number of active in-flight acquisitions.
    #[must_use]
    pub const fn in_flight(&self) -> usize {
        self.in_flight
    }

    /// Current number of tracked negative-cooldown scopes.
    #[must_use]
    pub fn negative_scope_count(&self) -> usize {
        self.cooldowns.len()
    }

    fn remove_cooldown(&mut self, scope: &PlacementScope) {
        if self.cooldowns.remove(scope).is_some()
            && let Some(index) = self.lru.iter().position(|queued| queued == scope)
        {
            drop(self.lru.remove(index));
        }
    }

    fn touch_lru(&mut self, scope: &PlacementScope) {
        if let Some(index) = self.lru.iter().position(|queued| queued == scope) {
            drop(self.lru.remove(index));
        }
        self.lru.push_back(scope.clone());
    }

    fn evict_if_full(&mut self, now: AuthorityTime) {
        if self.cooldowns.len() < self.config.max_negative_scopes.get() {
            return;
        }
        let expired_index = self.lru.iter().position(|scope| {
            self.cooldowns
                .get(scope)
                .is_some_and(|retry_after| now >= *retry_after)
        });
        let evicted = match expired_index {
            Some(index) => self.lru.remove(index),
            None => self.lru.pop_front(),
        };
        if let Some(scope) = evicted {
            self.cooldowns.remove(&scope);
        }
    }
}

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
