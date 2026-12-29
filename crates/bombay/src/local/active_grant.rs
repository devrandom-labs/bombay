//! Bounded local active placement grant table (`PLACE-05`, `PLACE-06`).

use core::error::Error;
use core::num::NonZeroU64;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use parking_lot::Mutex;

use crate::domain::auth::{AuthorityTime, DiscoveryEpoch, NodeAid, RuntimeSessionId};
use crate::domain::placement::{
    FenceRefusal, Holder, MigrationId, Ownership, OwnershipEpoch, PlacementClaim, PlacementGrant,
    PlacementScope,
};

use crate::ports::placement::{
    GrantRenewal, PlacementAdmissionRefusal, PlacementAuthorityPort, PlacementEpochFence,
    PlacementPortError, PlacementRead, PlacementRow, RestoreReadiness,
};

mod config;
pub use config::ActiveGrantConfig;

/// Refusal returned by mutating operations on [`ActiveGrantTable`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ActiveGrantError {
    #[error("active placement grant table capacity exhausted")]
    CapacityExhausted,
    #[error("a live or activating placement grant already exists for this scope")]
    AlreadyPresent,
    #[error("placement grant belongs to a different local holder")]
    WrongHolder,
    #[error("placement grant scope does not match the reserved scope slot")]
    WrongScope,
    #[error("renewal does not match the live grant epoch or fails to extend expiry")]
    InvalidRenewal,
    #[error("placement grant epoch {observed:?} is stale behind scope high-water {high_water:?}")]
    StaleEpoch {
        observed: OwnershipEpoch,
        high_water: OwnershipEpoch,
    },
}

/// Affine promotion failure returning both the retained [`ReservedScopeSlot`]
/// (keeping the `Acquiring` slot occupied during caller rollback) and the
/// exact [`ActiveGrantError`].
#[must_use]
#[derive(Debug)]
pub struct SlotPromotionError {
    reservation: Box<ReservedScopeSlot>,
    error: ActiveGrantError,
}

impl SlotPromotionError {
    /// Borrow the exact [`ActiveGrantError`] that prevented promotion.
    pub const fn error(&self) -> ActiveGrantError {
        self.error
    }

    /// Drop the retained `Acquiring` reservation and return the underlying error.
    pub fn release_reservation(self) -> ActiveGrantError {
        drop(self.reservation);
        self.error
    }
}

/// Result of reconciling an authoritative [`PlacementRead`] against [`ActiveGrantTable`].
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReconcileOutcome {
    Unchanged,
    Updated(PlacementGrant),
    Frozen {
        grant: PlacementGrant,
        migration: MigrationId,
    },
    RestrictedUnavailable,
    Evicted(PlacementGrant),
    IgnoredStaleEpoch {
        observed: OwnershipEpoch,
        high_water: OwnershipEpoch,
    },
}

/// Retirement pace selected by an ownership end (`FAIL-02`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetirementPace {
    /// The read proves no successor held the scope at the read, so queued work may drain
    /// behind a fence; a successor acquired later is caught by the next enforcement, which
    /// escalates the drain to a forced retirement.
    Graceful,
    /// A successor may hold the scope; queued work must not run.
    Forced,
}

/// Standing of one exact [`PlacementClaim`] after reconciling an authoritative read (`FAIL-02`).
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClaimStanding {
    /// `claim` is the installed entry; `admission` is [`ActiveGrantTable::check_live`] at `now`,
    /// and a lapsed local deadline only restricts.
    Live {
        /// Local admission for `claim` at `now`.
        admission: Result<PlacementGrant, PlacementAdmissionRefusal>,
    },
    /// `claim` is no longer installed.
    Ended {
        /// The read's own verdict on `claim`; `Ok(())` when authority still names it.
        authority: Result<(), FenceRefusal>,
        /// The scope floor after reconciliation, if retained.
        floor: Option<OwnershipEpoch>,
        /// How the incarnation holding `claim` retires.
        pace: RetirementPace,
    },
}

/// Failure of [`ActiveGrantTable::renew_through`].
#[derive(Debug, thiserror::Error)]
pub enum GrantRenewalError<Cause: Error + Send + Sync + 'static> {
    /// The table holds no live grant for the scope; nothing was sent to the authority.
    #[error("no live local grant for the scope")]
    NoLocalGrant,
    /// The authority committed `renewed`, but it is not the requested claim; the table is not touched.
    #[error("authority renewed a different claim than requested")]
    ClaimMismatch {
        /// The claim the table asked the authority to renew.
        requested: Box<PlacementClaim>,
        /// The grant the authority committed instead.
        renewed: Box<PlacementGrant>,
    },
    /// The authority committed `renewed`, but the table refused it.
    #[error("active grant table refused the committed renewal")]
    ActiveGrant {
        /// The table's refusal.
        #[source]
        error: ActiveGrantError,
        /// The grant the authority committed.
        renewed: Box<PlacementGrant>,
    },
    /// The authority refused the renewal or its outcome is uncertain.
    #[error("placement authority refused or could not renew")]
    Port(#[source] PlacementPortError<Cause>),
}

fn retirement_pace(
    claim: &PlacementClaim,
    authority: &Result<(), FenceRefusal>,
    floor: Option<OwnershipEpoch>,
) -> RetirementPace {
    let no_successor = match authority {
        Err(FenceRefusal::Expired { .. }) => true,
        Err(FenceRefusal::Vacant {
            last_issued: Some(last_issued),
        }) => *last_issued == claim.epoch,
        Ok(())
        | Err(
            FenceRefusal::Unavailable
            | FenceRefusal::WrongScope
            | FenceRefusal::Vacant { last_issued: None }
            | FenceRefusal::Epoch(_)
            | FenceRefusal::WrongHolder,
        ) => false,
    };
    if no_successor && floor.is_none_or(|floor| floor <= claim.epoch) {
        RetirementPace::Graceful
    } else {
        RetirementPace::Forced
    }
}

/// Cohesive borrowed input to [`ActiveGrantTable::check_advertisement`].
#[derive(Clone, Copy, Debug)]
pub struct AdvertisementGrantCheck<'a> {
    pub node: &'a NodeAid,
    pub runtime: &'a RuntimeSessionId,
    pub advertised_epoch: DiscoveryEpoch,
    pub scopes: &'a [PlacementScope],
    pub now: AuthorityTime,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ActiveRestriction {
    Open,
    Frozen(MigrationId),
    Unavailable,
}

#[derive(Debug)]
enum SlotEntry {
    Acquiring,
    Live {
        grant: Box<PlacementGrant>,
        restriction: ActiveRestriction,
        /// When the authority answered the latest read that found the grant frozen, until a
        /// later read lifts the freeze.
        frozen_at: Option<AuthorityTime>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ScopeEpochFloor {
    /// Highest epoch observed as live for the local holder; local grants with
    /// `epoch < floor` are stale.
    LocalObserved(OwnershipEpoch),
    /// Highest epoch observed as vacant, retired, expired, or held by another
    /// holder; any local grant with `epoch <= floor` is stale.
    SupersededThrough(OwnershipEpoch),
    /// Last epoch issued before a verified restore (`C-09`); any local grant with
    /// `epoch <= floor` is stale. Never queued for eviction.
    Restored(OwnershipEpoch),
}

impl ScopeEpochFloor {
    const fn epoch(self) -> OwnershipEpoch {
        match self {
            Self::LocalObserved(epoch) | Self::SupersededThrough(epoch) | Self::Restored(epoch) => {
                epoch
            }
        }
    }

    fn rejects_local_grant(self, candidate: OwnershipEpoch) -> bool {
        match self {
            Self::LocalObserved(high_water) => candidate < high_water,
            Self::SupersededThrough(high_water) | Self::Restored(high_water) => {
                candidate <= high_water
            }
        }
    }

    fn merge(self, next: Self) -> Self {
        match self.epoch().cmp(&next.epoch()) {
            core::cmp::Ordering::Less => next,
            core::cmp::Ordering::Greater => self,
            core::cmp::Ordering::Equal => match (self, next) {
                (Self::Restored(epoch), _) | (_, Self::Restored(epoch)) => Self::Restored(epoch),
                (Self::SupersededThrough(epoch), _) | (_, Self::SupersededThrough(epoch)) => {
                    Self::SupersededThrough(epoch)
                }
                (Self::LocalObserved(epoch), Self::LocalObserved(_)) => Self::LocalObserved(epoch),
            },
        }
    }
}

#[derive(Debug)]
struct ActiveGrantState {
    local_holder: Holder,
    config: ActiveGrantConfig,
    entries: BTreeMap<PlacementScope, SlotEntry>,
    node_high_water: Option<OwnershipEpoch>,
    high_water_by_scope: BTreeMap<PlacementScope, ScopeEpochFloor>,
    inactive_high_water_lru: VecDeque<PlacementScope>,
}

impl ActiveGrantState {
    fn remove_from_inactive_lru(&mut self, scope: &PlacementScope) {
        if let Some(index) = self
            .inactive_high_water_lru
            .iter()
            .position(|queued| queued == scope)
        {
            drop(self.inactive_high_water_lru.remove(index));
        }
    }

    fn mark_inactive_if_watermarked(&mut self, scope: &PlacementScope) {
        let Some(floor) = self.high_water_by_scope.get(scope) else {
            return;
        };
        if matches!(floor, ScopeEpochFloor::Restored(_)) || self.entries.contains_key(scope) {
            return;
        }
        self.remove_from_inactive_lru(scope);
        self.inactive_high_water_lru.push_back(scope.clone());
    }

    fn raise_node_high_water(&mut self, epoch: OwnershipEpoch) {
        self.node_high_water = Some(
            self.node_high_water
                .map_or(epoch, |previous| previous.max(epoch)),
        );
    }

    /// `max_active_grants` bounds the entries plus the restored floors that have no entry, so
    /// every live, acquiring and restored scope keeps a floor slot.
    fn check_occupancy(&self, scope: &PlacementScope) -> Result<(), ActiveGrantError> {
        let pinned = |candidate: &PlacementScope, floor: &ScopeEpochFloor| {
            matches!(floor, ScopeEpochFloor::Restored(_)) && !self.entries.contains_key(candidate)
        };
        if self
            .high_water_by_scope
            .get_key_value(scope)
            .is_some_and(|(candidate, floor)| pinned(candidate, floor))
        {
            return Ok(());
        }
        let restored = self
            .high_water_by_scope
            .iter()
            .filter(|(candidate, floor)| pinned(candidate, floor))
            .count();
        let occupied = self
            .entries
            .len()
            .checked_add(restored)
            .ok_or(ActiveGrantError::CapacityExhausted)?;
        if occupied >= self.config.max_active_grants.get() {
            return Err(ActiveGrantError::CapacityExhausted);
        }
        Ok(())
    }

    fn record_high_water(&mut self, scope: &PlacementScope, floor: ScopeEpochFloor) {
        self.raise_node_high_water(floor.epoch());
        // `check_occupancy` keeps a slot for every live and restored scope, so only an
        // inactive scope's best-effort watermark can be dropped here.
        let _inactive_dropped = self.record_floor(scope, floor);
    }

    fn record_floor(
        &mut self,
        scope: &PlacementScope,
        floor: ScopeEpochFloor,
    ) -> Result<(), ActiveGrantError> {
        let Some(existing) = self.high_water_by_scope.get_mut(scope) else {
            return self.insert_floor(scope, floor);
        };
        let was_pinned = matches!(existing, ScopeEpochFloor::Restored(_));
        *existing = existing.merge(floor);
        let pinned = matches!(existing, ScopeEpochFloor::Restored(_));
        if pinned && !was_pinned {
            self.remove_from_inactive_lru(scope);
        } else if was_pinned && !pinned {
            self.mark_inactive_if_watermarked(scope);
        }
        Ok(())
    }

    fn insert_floor(
        &mut self,
        scope: &PlacementScope,
        floor: ScopeEpochFloor,
    ) -> Result<(), ActiveGrantError> {
        let limit = self.config.max_active_grants.get();
        while self.high_water_by_scope.len() >= limit {
            let Some(candidate) = self.inactive_high_water_lru.pop_front() else {
                break;
            };
            if !self.entries.contains_key(&candidate) {
                self.high_water_by_scope.remove(&candidate);
            }
        }
        if self.high_water_by_scope.len() >= limit {
            return Err(ActiveGrantError::CapacityExhausted);
        }
        self.high_water_by_scope.insert(scope.clone(), floor);
        if !matches!(floor, ScopeEpochFloor::Restored(_)) && !self.entries.contains_key(scope) {
            self.inactive_high_water_lru.push_back(scope.clone());
        }
        Ok(())
    }

    fn check_epoch_installable(
        &self,
        scope: &PlacementScope,
        epoch: OwnershipEpoch,
    ) -> Result<(), ActiveGrantError> {
        if let Some(floor) = self.high_water_by_scope.get(scope).copied()
            && floor.rejects_local_grant(epoch)
        {
            return Err(ActiveGrantError::StaleEpoch {
                observed: epoch,
                high_water: floor.epoch(),
            });
        }
        Ok(())
    }

    fn check_live_locked(
        &self,
        scope: &PlacementScope,
        now: AuthorityTime,
        epoch_fence: PlacementEpochFence,
    ) -> Result<PlacementGrant, PlacementAdmissionRefusal> {
        let Some(SlotEntry::Live {
            grant, restriction, ..
        }) = self.entries.get(scope)
        else {
            return Err(PlacementAdmissionRefusal::Vacant {
                last_issued: self
                    .high_water_by_scope
                    .get(scope)
                    .map(|floor| floor.epoch()),
            });
        };
        if now >= grant.expires_at() {
            return Err(PlacementAdmissionRefusal::Expired {
                at: grant.expires_at(),
            });
        }
        match *restriction {
            ActiveRestriction::Open => {}
            ActiveRestriction::Frozen(migration) => {
                return Err(PlacementAdmissionRefusal::Frozen(migration));
            }
            ActiveRestriction::Unavailable => {
                return Err(PlacementAdmissionRefusal::Unavailable);
            }
        }
        if !epoch_fence.matches(grant.claim().epoch) {
            return Err(PlacementAdmissionRefusal::StaleEpoch {
                expected: epoch_fence,
                offered: grant.claim().epoch,
            });
        }
        Ok(grant.as_ref().clone())
    }

    fn evict_live(&mut self, scope: &PlacementScope) -> Option<PlacementGrant> {
        let removed = self.entries.remove(scope);
        self.mark_inactive_if_watermarked(scope);
        match removed {
            Some(SlotEntry::Live { grant, .. }) => Some(*grant),
            Some(SlotEntry::Acquiring) | None => None,
        }
    }

    fn set_restriction(&mut self, scope: &PlacementScope, next: ActiveRestriction) {
        if let Some(SlotEntry::Live { restriction, .. }) = self.entries.get_mut(scope) {
            *restriction = next;
        }
    }

    fn freeze_live(
        &mut self,
        scope: &PlacementScope,
        retained_grant: PlacementGrant,
        migration: MigrationId,
        read_at: AuthorityTime,
    ) {
        if let Some(SlotEntry::Live {
            grant,
            restriction,
            frozen_at,
        }) = self.entries.get_mut(scope)
        {
            **grant = retained_grant;
            *restriction = ActiveRestriction::Frozen(migration);
            *frozen_at = (*frozen_at).max(Some(read_at));
        }
    }

    /// Admit commands again, unless the read that shows the grant open, answered at `read_at`,
    /// is older than one that found it frozen: two reads can arrive out of order.
    fn open_live(
        &mut self,
        scope: &PlacementScope,
        updated: PlacementGrant,
        read_at: AuthorityTime,
    ) -> ReconcileOutcome {
        let Some(SlotEntry::Live {
            grant,
            restriction,
            frozen_at,
        }) = self.entries.get_mut(scope)
        else {
            return ReconcileOutcome::Unchanged;
        };
        let overtaken = frozen_at.is_some_and(|frozen_at| read_at < frozen_at);
        if overtaken || (**grant == updated && *restriction == ActiveRestriction::Open) {
            return ReconcileOutcome::Unchanged;
        }
        **grant = updated.clone();
        *restriction = ActiveRestriction::Open;
        *frozen_at = None;
        ReconcileOutcome::Updated(updated)
    }

    fn reconcile_held_lease(
        &mut self,
        row: &PlacementRow,
        read: &PlacementRead,
        lease: &crate::domain::placement::Lease,
        current_grant: &PlacementGrant,
    ) -> ReconcileOutcome {
        let scope = &row.scope;
        let now = row.now;
        let scope_hw = self
            .high_water_by_scope
            .get(scope)
            .map_or(current_grant.claim().epoch, |floor| floor.epoch());
        let observed_epoch = lease.epoch();
        if observed_epoch < scope_hw {
            return ReconcileOutcome::IgnoredStaleEpoch {
                observed: observed_epoch,
                high_water: scope_hw,
            };
        }
        if lease.holder() != &self.local_holder {
            self.record_high_water(scope, ScopeEpochFloor::SupersededThrough(observed_epoch));
            return self
                .evict_live(scope)
                .map_or(ReconcileOutcome::Unchanged, ReconcileOutcome::Evicted);
        }
        if observed_epoch > current_grant.claim().epoch {
            let floor = if now < lease.expires_at() {
                ScopeEpochFloor::LocalObserved(observed_epoch)
            } else {
                ScopeEpochFloor::SupersededThrough(observed_epoch)
            };
            self.record_high_water(scope, floor);
            return self
                .evict_live(scope)
                .map_or(ReconcileOutcome::Unchanged, ReconcileOutcome::Evicted);
        }
        // Same-epoch read for the local holder: an out-of-order pre-renewal
        // snapshot carries an older `expires_at` than our live grant. Never
        // regress expiry or falsely evict a validly renewed grant.
        let effective_expiry = lease.expires_at().max(current_grant.expires_at());
        if now >= effective_expiry {
            self.record_high_water(scope, ScopeEpochFloor::SupersededThrough(observed_epoch));
            return self
                .evict_live(scope)
                .map_or(ReconcileOutcome::Unchanged, ReconcileOutcome::Evicted);
        }
        self.record_high_water(scope, ScopeEpochFloor::LocalObserved(observed_epoch));
        if let Some(freeze) = read.freeze() {
            if freeze.source() == current_grant.claim() {
                let retained_grant = read.grant().map_or_else(
                    |_| current_grant.clone(),
                    |updated| {
                        if updated.expires_at() < current_grant.expires_at() {
                            current_grant.clone()
                        } else {
                            updated
                        }
                    },
                );
                let migration = freeze.id();
                self.freeze_live(scope, retained_grant.clone(), migration, now);
                return ReconcileOutcome::Frozen {
                    grant: retained_grant,
                    migration,
                };
            }
            self.set_restriction(scope, ActiveRestriction::Unavailable);
            return ReconcileOutcome::RestrictedUnavailable;
        }
        if lease.expires_at() < current_grant.expires_at() {
            return ReconcileOutcome::Unchanged;
        }
        match read.check_admission(
            scope,
            &self.local_holder,
            PlacementEpochFence::Exact(current_grant.claim().epoch),
        ) {
            Ok(updated) => self.open_live(scope, updated, now),
            Err(
                PlacementAdmissionRefusal::GateUnavailable
                | PlacementAdmissionRefusal::WrongGate
                | PlacementAdmissionRefusal::Unavailable,
            ) => {
                self.set_restriction(scope, ActiveRestriction::Unavailable);
                ReconcileOutcome::RestrictedUnavailable
            }
            Err(_) => {
                self.record_high_water(scope, ScopeEpochFloor::SupersededThrough(observed_epoch));
                self.evict_live(scope)
                    .map_or(ReconcileOutcome::Unchanged, ReconcileOutcome::Evicted)
            }
        }
    }
}

/// Non-blocking bounded local grant registry (`parking_lot::Mutex`) tracking
/// `Acquiring -> Live -> removed` slots alongside strictly monotonic node-wide
/// and bounded per-scope high-water epochs.
#[derive(Clone, Debug)]
pub struct ActiveGrantTable {
    inner: Arc<Mutex<ActiveGrantState>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SlotReservationState {
    Active,
    Promoted,
}

/// Cancel-safe RAII guard for a pre-acquire scope reservation in [`ActiveGrantTable`].
///
/// Dropping without calling [`Self::promote_live`] removes the `Acquiring`
/// reservation cleanly.
#[must_use]
#[derive(Debug)]
pub struct ReservedScopeSlot {
    table: ActiveGrantTable,
    scope: PlacementScope,
    state: SlotReservationState,
}

impl ActiveGrantTable {
    /// Construct an empty active grant table bound to `local_holder`.
    #[must_use]
    pub fn new(local_holder: Holder, config: ActiveGrantConfig) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ActiveGrantState {
                local_holder,
                config,
                entries: BTreeMap::new(),
                node_high_water: None,
                high_water_by_scope: BTreeMap::new(),
                inactive_high_water_lru: VecDeque::new(),
            })),
        }
    }

    /// Construct an empty active grant table with standard bounds.
    #[must_use]
    pub fn standard(local_holder: Holder) -> Self {
        Self::new(local_holder, ActiveGrantConfig::standard())
    }

    /// Exact local `(NodeAid, RuntimeSessionId)` bound to this grant table.
    #[must_use]
    pub fn local_holder(&self) -> Holder {
        let state = self.inner.lock();
        state.local_holder.clone()
    }

    /// Strictly monotonic node-wide high-water [`OwnershipEpoch`] observed on this host.
    #[must_use]
    pub fn high_water_epoch(&self) -> Option<OwnershipEpoch> {
        let state = self.inner.lock();
        state.node_high_water
    }

    /// Highest [`OwnershipEpoch`] recorded locally for `scope`, if any.
    #[must_use]
    pub fn scope_high_water(&self, scope: &PlacementScope) -> Option<OwnershipEpoch> {
        let state = self.inner.lock();
        state
            .high_water_by_scope
            .get(scope)
            .map(|floor| floor.epoch())
    }

    /// Verify that `grant` belongs to `local_holder` and does not regress behind
    /// `scope`'s recorded high-water floor before hydrating an entity.
    ///
    /// # Errors
    /// Returns [`ActiveGrantError::WrongHolder`] or [`ActiveGrantError::StaleEpoch`].
    pub fn check_installable(&self, grant: &PlacementGrant) -> Result<(), ActiveGrantError> {
        let state = self.inner.lock();
        if grant.claim().holder != state.local_holder {
            return Err(ActiveGrantError::WrongHolder);
        }
        state.check_epoch_installable(&grant.claim().scope, grant.claim().epoch)
    }

    /// Return the currently installed `Live` grant for `scope` regardless of restriction
    /// (`None` when absent or still `Acquiring`).
    #[must_use]
    pub fn live_grant(&self, scope: &PlacementScope) -> Option<PlacementGrant> {
        let state = self.inner.lock();
        match state.entries.get(scope) {
            Some(SlotEntry::Live { grant, .. }) => Some(grant.as_ref().clone()),
            Some(SlotEntry::Acquiring) | None => None,
        }
    }

    /// Reserve `(scope, capacity)` in `Acquiring` state before calling `Authority::acquire`.
    ///
    /// # Errors
    /// Returns [`ActiveGrantError::AlreadyPresent`], or [`ActiveGrantError::CapacityExhausted`]
    /// when the entries plus the restored floors without an entry reach `max_active_grants`.
    pub fn reserve_scope(
        &self,
        scope: PlacementScope,
    ) -> Result<ReservedScopeSlot, ActiveGrantError> {
        let mut state = self.inner.lock();
        if state.entries.contains_key(&scope) {
            return Err(ActiveGrantError::AlreadyPresent);
        }
        state.check_occupancy(&scope)?;
        state.remove_from_inactive_lru(&scope);
        state.entries.insert(scope.clone(), SlotEntry::Acquiring);
        drop(state);
        Ok(ReservedScopeSlot {
            table: self.clone(),
            scope,
            state: SlotReservationState::Active,
        })
    }

    /// Install an already-acquired grant directly into `Live` state.
    ///
    /// # Errors
    /// Returns [`ActiveGrantError::WrongHolder`], [`ActiveGrantError::StaleEpoch`],
    /// [`ActiveGrantError::AlreadyPresent`], or [`ActiveGrantError::CapacityExhausted`]
    /// when the entries plus the restored floors without an entry reach `max_active_grants`.
    pub fn install_live(&self, grant: PlacementGrant) -> Result<(), ActiveGrantError> {
        let mut state = self.inner.lock();
        if grant.claim().holder != state.local_holder {
            return Err(ActiveGrantError::WrongHolder);
        }
        let scope = grant.claim().scope.clone();
        let epoch = grant.claim().epoch;
        state.check_epoch_installable(&scope, epoch)?;
        if state.entries.contains_key(&scope) {
            return Err(ActiveGrantError::AlreadyPresent);
        }
        state.check_occupancy(&scope)?;
        state.remove_from_inactive_lru(&scope);
        state.entries.insert(
            scope.clone(),
            SlotEntry::Live {
                grant: Box::new(grant),
                restriction: ActiveRestriction::Open,
                frozen_at: None,
            },
        );
        state.record_high_water(&scope, ScopeEpochFloor::LocalObserved(epoch));
        Ok(())
    }

    /// Atomically extend the expiry of an already-live grant with zero refusal window.
    ///
    /// # Errors
    /// Returns [`ActiveGrantError::WrongHolder`] or [`ActiveGrantError::InvalidRenewal`].
    pub fn renew_live(&self, grant: PlacementGrant) -> Result<(), ActiveGrantError> {
        let mut state = self.inner.lock();
        if grant.claim().holder != state.local_holder {
            return Err(ActiveGrantError::WrongHolder);
        }
        let Some(SlotEntry::Live {
            grant: existing, ..
        }) = state.entries.get_mut(&grant.claim().scope)
        else {
            return Err(ActiveGrantError::InvalidRenewal);
        };
        if existing.claim() != grant.claim() || grant.expires_at() <= existing.expires_at() {
            return Err(ActiveGrantError::InvalidRenewal);
        }
        **existing = grant;
        Ok(())
    }

    /// Remove the exact live claim, immediately closing local admission and advertisement
    /// and advancing `scope`'s high-water floor past the retired epoch.
    #[must_use]
    pub fn remove_claim(&self, claim: &PlacementClaim) -> Option<PlacementGrant> {
        let mut state = self.inner.lock();
        let matches = matches!(
            state.entries.get(&claim.scope),
            Some(SlotEntry::Live { grant, .. }) if grant.claim() == claim
        );
        if !matches {
            return None;
        }
        state.record_high_water(
            &claim.scope,
            ScopeEpochFloor::SupersededThrough(claim.epoch),
        );
        state.evict_live(&claim.scope)
    }

    /// Fence one restored scope before any activation: every local grant at or below `readiness.last_issued()` is stale (`C-09`).
    ///
    /// The floor is pinned: unrelated scopes cannot evict it, and restored floors without an
    /// entry count toward `max_active_grants` beside the entries, so a full table refuses new
    /// scopes instead of dropping a floor. The pin has two limits. A scope whose floor is
    /// already above `last_issued` keeps that higher floor unpinned. Once a higher epoch merges
    /// over a restored floor it becomes ordinary and evictable, and after its eviction grants at
    /// or below `last_issued` are no longer refused locally.
    ///
    /// # Errors
    /// `WrongHolder` when `readiness.node()` is not the local node, `AlreadyPresent` when the scope has an entry,
    /// and `CapacityExhausted` when the floor cannot be recorded.
    /// `last_issued() == None` means the scope was never issued: a validated no-op returning `Ok(())`.
    pub fn seed_restored(&self, readiness: &RestoreReadiness) -> Result<(), ActiveGrantError> {
        let mut state = self.inner.lock();
        if readiness.node() != &state.local_holder.node {
            return Err(ActiveGrantError::WrongHolder);
        }
        let scope = readiness.scope();
        if state.entries.contains_key(scope) {
            return Err(ActiveGrantError::AlreadyPresent);
        }
        let Some(epoch) = readiness.last_issued() else {
            return Ok(());
        };
        state.check_occupancy(scope)?;
        state.record_floor(scope, ScopeEpochFloor::Restored(epoch))?;
        state.raise_node_high_water(epoch);
        Ok(())
    }

    /// Reconcile a fresh authoritative [`PlacementRead`] for `scope`.
    ///
    /// Evaluates `row.ownership` before `Source::Unavailable`, rejects epochs
    /// below `scope`'s own per-scope high-water epoch, preserves warm
    /// `Frozen(MigrationId)`, restricts on `Unavailable`, and evicts superseded,
    /// vacant, or expired grants.
    pub fn reconcile_read(&self, scope: &PlacementScope, read: &PlacementRead) -> ReconcileOutcome {
        let mut state = self.inner.lock();
        let current_grant = match state.entries.get(scope) {
            Some(SlotEntry::Live { grant, .. }) => grant.as_ref().clone(),
            Some(SlotEntry::Acquiring) | None => {
                if let Some(row) = read.row()
                    && &row.scope == scope
                {
                    match &row.ownership {
                        Ownership::Unassigned => {}
                        Ownership::Vacant(epoch) => {
                            state.record_high_water(
                                scope,
                                ScopeEpochFloor::SupersededThrough(*epoch),
                            );
                        }
                        Ownership::Held(lease) => {
                            let floor = if lease.holder() == &state.local_holder
                                && row.now < lease.expires_at()
                            {
                                ScopeEpochFloor::LocalObserved(lease.epoch())
                            } else {
                                ScopeEpochFloor::SupersededThrough(lease.epoch())
                            };
                            state.record_high_water(scope, floor);
                        }
                    }
                }
                return ReconcileOutcome::Unchanged;
            }
        };
        let scope_hw = state
            .high_water_by_scope
            .get(scope)
            .map_or(current_grant.claim().epoch, |floor| floor.epoch());

        let Some(row) = read.row() else {
            state.set_restriction(scope, ActiveRestriction::Unavailable);
            return ReconcileOutcome::RestrictedUnavailable;
        };
        if &row.scope != scope {
            state.set_restriction(scope, ActiveRestriction::Unavailable);
            return ReconcileOutcome::RestrictedUnavailable;
        }
        match &row.ownership {
            Ownership::Unassigned => state
                .evict_live(scope)
                .map_or(ReconcileOutcome::Unchanged, ReconcileOutcome::Evicted),
            Ownership::Vacant(epoch) => {
                if *epoch < scope_hw {
                    return ReconcileOutcome::IgnoredStaleEpoch {
                        observed: *epoch,
                        high_water: scope_hw,
                    };
                }
                state.record_high_water(scope, ScopeEpochFloor::SupersededThrough(*epoch));
                state
                    .evict_live(scope)
                    .map_or(ReconcileOutcome::Unchanged, ReconcileOutcome::Evicted)
            }
            Ownership::Held(lease) => state.reconcile_held_lease(row, read, lease, &current_grant),
        }
    }

    /// Classify `claim` against this table after `read` has been reconciled (`FAIL-02`).
    ///
    /// An installed `claim` is [`ClaimStanding::Live`] whatever its admission says.
    /// An ended claim retires [`RetirementPace::Graceful`] only when `read` proves no
    /// successor (`Expired`, or `Vacant` at `claim.epoch`) and the scope floor is not above
    /// `claim.epoch`; every other ended claim retires [`RetirementPace::Forced`].
    pub fn standing(
        &self,
        claim: &PlacementClaim,
        read: &PlacementRead,
        now: AuthorityTime,
    ) -> ClaimStanding {
        let state = self.inner.lock();
        let installed = matches!(
            state.entries.get(&claim.scope),
            Some(SlotEntry::Live { grant, .. }) if grant.claim() == claim
        );
        if installed {
            return ClaimStanding::Live {
                admission: state.check_live_locked(
                    &claim.scope,
                    now,
                    PlacementEpochFence::Exact(claim.epoch),
                ),
            };
        }
        let floor = state
            .high_water_by_scope
            .get(&claim.scope)
            .map(|floor| floor.epoch());
        drop(state);
        let authority = read.check_claim(claim);
        let pace = retirement_pace(claim, &authority, floor);
        ClaimStanding::Ended {
            authority,
            floor,
            pace,
        }
    }

    /// Renew the live local grant for `scope` through `authority` by `term`, then extend
    /// the table entry only when the authority renewed exactly that claim.
    ///
    /// An `Uncertain` renewal is returned as [`GrantRenewalError::Port`]; the table keeps
    /// the old expiry. A concurrent reconcile that installs the same renewed grant first
    /// makes this call report [`GrantRenewalError::ActiveGrant`] with `InvalidRenewal`,
    /// while the table already holds `renewed`.
    ///
    /// # Errors
    /// Returns [`GrantRenewalError::NoLocalGrant`], [`GrantRenewalError::Port`],
    /// [`GrantRenewalError::ClaimMismatch`], or [`GrantRenewalError::ActiveGrant`].
    pub async fn renew_through<Authority: PlacementAuthorityPort>(
        &self,
        authority: &Authority,
        scope: &PlacementScope,
        term: NonZeroU64,
    ) -> Result<PlacementGrant, GrantRenewalError<Authority::Error>> {
        let claim = self
            .live_grant(scope)
            .ok_or(GrantRenewalError::NoLocalGrant)?
            .into_claim();
        let renewed = authority
            .renew(GrantRenewal {
                claim: claim.clone(),
                term,
            })
            .await
            .map_err(GrantRenewalError::Port)?;
        if renewed.claim() != &claim {
            return Err(GrantRenewalError::ClaimMismatch {
                requested: Box::new(claim),
                renewed: Box::new(renewed),
            });
        }
        match self.renew_live(renewed.clone()) {
            Ok(()) => Ok(renewed),
            Err(error) => Err(GrantRenewalError::ActiveGrant {
                error,
                renewed: Box::new(renewed),
            }),
        }
    }

    /// Synchronously verify that `scope` holds a live, unrestricted, non-expired grant
    /// satisfying `epoch_fence` at `now`.
    ///
    /// # Errors
    /// Returns the exact [`PlacementAdmissionRefusal`] if admission must be rejected.
    pub fn check_live(
        &self,
        scope: &PlacementScope,
        now: AuthorityTime,
        epoch_fence: PlacementEpochFence,
    ) -> Result<PlacementGrant, PlacementAdmissionRefusal> {
        let state = self.inner.lock();
        state.check_live_locked(scope, now, epoch_fence)
    }

    /// Validate a candidate `NodeAdvertisement` against `local_holder`, monotonic
    /// high-water epochs, and live grants for every advertised scope (`PLACE-05`).
    ///
    /// # Errors
    /// Returns [`PlacementAdmissionRefusal::WrongHost`], [`PlacementAdmissionRefusal::MissingEpoch`],
    /// [`PlacementAdmissionRefusal::StaleEpoch`], or the first failing scope's refusal.
    pub fn check_advertisement(
        &self,
        check: AdvertisementGrantCheck<'_>,
    ) -> Result<Option<OwnershipEpoch>, PlacementAdmissionRefusal> {
        let state = self.inner.lock();
        if check.node != &state.local_holder.node || check.runtime != &state.local_holder.runtime {
            return Err(PlacementAdmissionRefusal::WrongHost {
                expected: Box::new(state.local_holder.clone()),
                actual: Box::new(Holder {
                    node: check.node.clone(),
                    runtime: check.runtime.clone(),
                }),
            });
        }
        match check.advertised_epoch {
            DiscoveryEpoch::Volatile => {
                if check.scopes.is_empty() && state.node_high_water.is_none() {
                    Ok(None)
                } else {
                    Err(PlacementAdmissionRefusal::MissingEpoch)
                }
            }
            DiscoveryEpoch::Fenced(raw) => {
                let advertised = OwnershipEpoch::new(raw);
                if let Some(high_water) = state.node_high_water
                    && advertised < high_water
                {
                    return Err(PlacementAdmissionRefusal::StaleEpoch {
                        expected: PlacementEpochFence::AtLeast(high_water),
                        offered: advertised,
                    });
                }
                for scope in check.scopes {
                    let grant =
                        state.check_live_locked(scope, check.now, PlacementEpochFence::Any)?;
                    if advertised < grant.claim().epoch {
                        return Err(PlacementAdmissionRefusal::StaleEpoch {
                            expected: PlacementEpochFence::AtLeast(grant.claim().epoch),
                            offered: advertised,
                        });
                    }
                }
                Ok(Some(advertised))
            }
        }
    }
}

impl ReservedScopeSlot {
    /// Promote this `Acquiring` reservation into a live grant.
    ///
    /// On error, returns [`SlotPromotionError`] carrying both the retained
    /// `ReservedScopeSlot` (so the `Acquiring` slot remains occupied until the
    /// caller finishes rolling back) and the exact [`ActiveGrantError`].
    ///
    /// # Errors
    /// Returns [`SlotPromotionError`] wrapping [`ActiveGrantError::WrongScope`],
    /// [`ActiveGrantError::WrongHolder`], or [`ActiveGrantError::StaleEpoch`].
    pub fn promote_live(mut self, grant: PlacementGrant) -> Result<(), SlotPromotionError> {
        let check = {
            let mut state = self.table.inner.lock();
            if grant.claim().scope != self.scope {
                Err(ActiveGrantError::WrongScope)
            } else if grant.claim().holder != state.local_holder {
                Err(ActiveGrantError::WrongHolder)
            } else if let Err(err) = state.check_epoch_installable(&self.scope, grant.claim().epoch)
            {
                Err(err)
            } else {
                let epoch = grant.claim().epoch;
                state.entries.insert(
                    self.scope.clone(),
                    SlotEntry::Live {
                        grant: Box::new(grant),
                        restriction: ActiveRestriction::Open,
                        frozen_at: None,
                    },
                );
                state.record_high_water(&self.scope, ScopeEpochFloor::LocalObserved(epoch));
                Ok(())
            }
        };
        match check {
            Ok(()) => {
                self.state = SlotReservationState::Promoted;
                Ok(())
            }
            Err(error) => Err(SlotPromotionError {
                reservation: Box::new(self),
                error,
            }),
        }
    }
}

impl Drop for ReservedScopeSlot {
    fn drop(&mut self) {
        if matches!(self.state, SlotReservationState::Active) {
            let mut state = self.table.inner.lock();
            if matches!(state.entries.get(&self.scope), Some(SlotEntry::Acquiring)) {
                state.entries.remove(&self.scope);
                state.mark_inactive_if_watermarked(&self.scope);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroU64;

    use super::{ActiveGrantConfig, ActiveGrantTable, ReconcileOutcome};
    use crate::ports::identity::ActorName;
    use crate::ports::placement::{
        AuthorityTime, DeploymentId, Holder, Lease, MigrationId, Ownership, OwnershipEpoch,
        PlacementAdmissionRefusal, PlacementEpochFence, PlacementRead, PlacementRow,
        PlacementScope, RuntimeSessionId, ScopedActorId, SourceFreeze, TenantId,
    };

    const SOURCE: &str = "EG5vZGUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const TARGET: &str = "EC5vZGViAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const CONTROLLER: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    fn holder(node: &str) -> Holder {
        Holder {
            node: node.parse().expect("a node AID"),
            runtime: RuntimeSessionId::try_from(Box::<str>::from("session")).expect("a session"),
        }
    }

    fn scope() -> PlacementScope {
        PlacementScope {
            deployment: DeploymentId::try_from(Box::<str>::from("prod")).expect("a deployment"),
            tenant: TenantId::try_from(Box::<str>::from("tenant")).expect("a tenant"),
            actor: ScopedActorId {
                controller: CONTROLLER.parse().expect("a controller AID"),
                name: ActorName::try_from(Box::<str>::from("account")).expect("an actor name"),
            },
        }
    }

    fn held_until_fifty(now: u64) -> PlacementRow {
        PlacementRow {
            scope: scope(),
            ownership: Ownership::Held(Lease::from_stored(
                holder(SOURCE),
                OwnershipEpoch::new(NonZeroU64::MIN),
                NonZeroU64::new(50).expect("a positive expiry"),
            )),
            now: AuthorityTime(now),
        }
    }

    #[test]
    fn a_late_read_from_before_a_migration_froze_the_grant_does_not_open_it() {
        let scope = scope();
        let table = ActiveGrantTable::new(holder(SOURCE), ActiveGrantConfig::standard());
        let grant = PlacementRead::source_unavailable(held_until_fifty(10))
            .grant()
            .expect("the lease is live");
        table
            .install_live(grant.clone())
            .expect("the grant is live");
        let migration = NonZeroU64::new(7).expect("a positive migration");
        let freeze = SourceFreeze::new(migration, grant.claim().clone(), holder(TARGET))
            .expect("another node takes over");
        let frozen = PlacementRead::frozen(held_until_fifty(25), freeze).expect("the same scope");
        let open = |now| {
            PlacementRead::open(held_until_fifty(now), grant.claim().clone())
                .expect("the same scope")
        };
        let admitted = || table.check_live(&scope, AuthorityTime(26), PlacementEpochFence::Any);

        assert!(matches!(
            table.reconcile_read(&scope, &frozen),
            ReconcileOutcome::Frozen { .. }
        ));
        assert_eq!(
            table.reconcile_read(&scope, &open(20)),
            ReconcileOutcome::Unchanged
        );
        assert_eq!(
            admitted(),
            Err(PlacementAdmissionRefusal::Frozen(MigrationId::new(
                migration
            )))
        );

        assert_eq!(
            table.reconcile_read(&scope, &open(26)),
            ReconcileOutcome::Updated(grant.clone())
        );
        assert_eq!(admitted(), Ok(grant.clone()));
    }
}
