//! Bounded local active placement grant table (`PLACE-05`, `PLACE-06`).

use core::num::NonZeroUsize;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use parking_lot::Mutex;

use crate::domain::auth::{AuthorityTime, DiscoveryEpoch, NodeAid, RuntimeSessionId};
use crate::domain::placement::{
    Holder, MigrationId, Ownership, OwnershipEpoch, PlacementClaim, PlacementGrant, PlacementScope,
};

use super::snapshot::{PlacementAdmissionRefusal, PlacementEpochFence, PlacementRead};

/// Validated bounds for [`ActiveGrantTable`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ActiveGrantConfig {
    max_active_grants: NonZeroUsize,
}

impl ActiveGrantConfig {
    /// Default ceiling on simultaneously tracked local active grants and per-scope watermarks.
    pub const DEFAULT_MAX_ACTIVE_GRANTS: NonZeroUsize =
        const { NonZeroUsize::new(1_024).expect("positive default active grant limit") };

    /// Standard active grant table bounds.
    pub const fn standard() -> Self {
        Self {
            max_active_grants: Self::DEFAULT_MAX_ACTIVE_GRANTS,
        }
    }

    /// Override the active grant ceiling.
    pub const fn with_max_active_grants(mut self, max_active_grants: NonZeroUsize) -> Self {
        self.max_active_grants = max_active_grants;
        self
    }

    /// Maximum simultaneously tracked active grants (and per-scope high-water entries).
    #[must_use]
    pub const fn max_active_grants(self) -> NonZeroUsize {
        self.max_active_grants
    }
}

impl Default for ActiveGrantConfig {
    fn default() -> Self {
        Self::standard()
    }
}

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
    },
}

#[derive(Debug)]
struct ActiveGrantState {
    local_holder: Holder,
    config: ActiveGrantConfig,
    entries: BTreeMap<PlacementScope, SlotEntry>,
    node_high_water: Option<OwnershipEpoch>,
    high_water_by_scope: BTreeMap<PlacementScope, OwnershipEpoch>,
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
        if self.high_water_by_scope.contains_key(scope) && !self.entries.contains_key(scope) {
            self.remove_from_inactive_lru(scope);
            self.inactive_high_water_lru.push_back(scope.clone());
        }
    }

    fn record_high_water(&mut self, scope: &PlacementScope, epoch: OwnershipEpoch) {
        self.node_high_water = Some(
            self.node_high_water
                .map_or(epoch, |previous| previous.max(epoch)),
        );
        if let Some(existing) = self.high_water_by_scope.get_mut(scope) {
            *existing = (*existing).max(epoch);
            return;
        }
        let limit = self.config.max_active_grants.get();
        while self.high_water_by_scope.len() >= limit {
            let Some(candidate) = self.inactive_high_water_lru.pop_front() else {
                break;
            };
            if !self.entries.contains_key(&candidate) {
                self.high_water_by_scope.remove(&candidate);
            }
        }
        self.high_water_by_scope.insert(scope.clone(), epoch);
        if !self.entries.contains_key(scope) {
            self.inactive_high_water_lru.push_back(scope.clone());
        }
    }

    fn check_live_locked(
        &self,
        scope: &PlacementScope,
        now: AuthorityTime,
        epoch_fence: PlacementEpochFence,
    ) -> Result<PlacementGrant, PlacementAdmissionRefusal> {
        let Some(SlotEntry::Live { grant, restriction }) = self.entries.get(scope) else {
            return Err(PlacementAdmissionRefusal::Vacant {
                last_issued: self.high_water_by_scope.get(scope).copied(),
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

    fn update_live(
        &mut self,
        scope: &PlacementScope,
        next_grant: PlacementGrant,
        next_restriction: ActiveRestriction,
    ) {
        if let Some(SlotEntry::Live { grant, restriction }) = self.entries.get_mut(scope) {
            **grant = next_grant;
            *restriction = next_restriction;
        }
    }

    fn reconcile_held_lease(
        &mut self,
        scope: &PlacementScope,
        read: &PlacementRead,
        lease: &crate::domain::placement::Lease,
        now: AuthorityTime,
        current_grant: PlacementGrant,
        current_restriction: ActiveRestriction,
    ) -> ReconcileOutcome {
        let scope_hw = self
            .high_water_by_scope
            .get(scope)
            .copied()
            .unwrap_or(current_grant.claim().epoch);
        let observed_epoch = lease.epoch();
        if observed_epoch < scope_hw {
            return ReconcileOutcome::IgnoredStaleEpoch {
                observed: observed_epoch,
                high_water: scope_hw,
            };
        }
        self.record_high_water(scope, observed_epoch);
        if lease.holder() != &self.local_holder
            || observed_epoch > current_grant.claim().epoch
            || now >= lease.expires_at()
        {
            return self
                .evict_live(scope)
                .map_or(ReconcileOutcome::Unchanged, ReconcileOutcome::Evicted);
        }
        if let Some(freeze) = read.freeze() {
            if freeze.source() == current_grant.claim()
                && let Ok(updated) = read.grant()
            {
                let migration = freeze.id();
                self.update_live(scope, updated.clone(), ActiveRestriction::Frozen(migration));
                return ReconcileOutcome::Frozen {
                    grant: updated,
                    migration,
                };
            }
            self.set_restriction(scope, ActiveRestriction::Unavailable);
            return ReconcileOutcome::RestrictedUnavailable;
        }
        match read.check_admission(
            scope,
            &self.local_holder,
            PlacementEpochFence::Exact(current_grant.claim().epoch),
        ) {
            Ok(updated) => {
                if updated == current_grant && current_restriction == ActiveRestriction::Open {
                    ReconcileOutcome::Unchanged
                } else {
                    self.update_live(scope, updated.clone(), ActiveRestriction::Open);
                    ReconcileOutcome::Updated(updated)
                }
            }
            Err(
                PlacementAdmissionRefusal::GateUnavailable
                | PlacementAdmissionRefusal::WrongGate
                | PlacementAdmissionRefusal::Unavailable,
            ) => {
                self.set_restriction(scope, ActiveRestriction::Unavailable);
                ReconcileOutcome::RestrictedUnavailable
            }
            Err(PlacementAdmissionRefusal::Frozen(migration)) => {
                self.set_restriction(scope, ActiveRestriction::Frozen(migration));
                ReconcileOutcome::Frozen {
                    grant: current_grant,
                    migration,
                }
            }
            Err(_) => self
                .evict_live(scope)
                .map_or(ReconcileOutcome::Unchanged, ReconcileOutcome::Evicted),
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
    /// Returns [`ActiveGrantError::AlreadyPresent`] or [`ActiveGrantError::CapacityExhausted`].
    pub fn reserve_scope(
        &self,
        scope: PlacementScope,
    ) -> Result<ReservedScopeSlot, ActiveGrantError> {
        let mut state = self.inner.lock();
        if state.entries.contains_key(&scope) {
            return Err(ActiveGrantError::AlreadyPresent);
        }
        if state.entries.len() >= state.config.max_active_grants.get() {
            return Err(ActiveGrantError::CapacityExhausted);
        }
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
    /// Returns [`ActiveGrantError::WrongHolder`], [`ActiveGrantError::AlreadyPresent`],
    /// or [`ActiveGrantError::CapacityExhausted`].
    pub fn install_live(&self, grant: PlacementGrant) -> Result<(), ActiveGrantError> {
        let mut state = self.inner.lock();
        if grant.claim().holder != state.local_holder {
            return Err(ActiveGrantError::WrongHolder);
        }
        let scope = grant.claim().scope.clone();
        if state.entries.contains_key(&scope) {
            return Err(ActiveGrantError::AlreadyPresent);
        }
        if state.entries.len() >= state.config.max_active_grants.get() {
            return Err(ActiveGrantError::CapacityExhausted);
        }
        let epoch = grant.claim().epoch;
        state.remove_from_inactive_lru(&scope);
        state.entries.insert(
            scope.clone(),
            SlotEntry::Live {
                grant: Box::new(grant),
                restriction: ActiveRestriction::Open,
            },
        );
        state.record_high_water(&scope, epoch);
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

    /// Remove the exact live claim, immediately closing local admission and advertisement.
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
        state.evict_live(&claim.scope)
    }

    /// Reconcile a fresh authoritative [`PlacementRead`] for `scope`.
    ///
    /// Evaluates `row.ownership` before `Source::Unavailable`, rejects epochs
    /// below `scope`'s own per-scope high-water epoch, preserves warm
    /// `Frozen(MigrationId)`, restricts on `Unavailable`, and evicts superseded,
    /// vacant, or expired grants.
    pub fn reconcile_read(&self, scope: &PlacementScope, read: &PlacementRead) -> ReconcileOutcome {
        let mut state = self.inner.lock();
        let (current_grant, current_restriction) = match state.entries.get(scope) {
            Some(SlotEntry::Live { grant, restriction }) => (grant.as_ref().clone(), *restriction),
            Some(SlotEntry::Acquiring) | None => return ReconcileOutcome::Unchanged,
        };
        let scope_hw = state
            .high_water_by_scope
            .get(scope)
            .copied()
            .unwrap_or(current_grant.claim().epoch);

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
                state.record_high_water(scope, *epoch);
                state
                    .evict_live(scope)
                    .map_or(ReconcileOutcome::Unchanged, ReconcileOutcome::Evicted)
            }
            Ownership::Held(lease) => state.reconcile_held_lease(
                scope,
                read,
                lease,
                row.now,
                current_grant,
                current_restriction,
            ),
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
    /// On error, this reservation is dropped and its `Acquiring` slot is released.
    ///
    /// # Errors
    /// Returns [`ActiveGrantError::WrongScope`] or [`ActiveGrantError::WrongHolder`].
    pub fn promote_live(mut self, grant: PlacementGrant) -> Result<(), ActiveGrantError> {
        let mut state = self.table.inner.lock();
        if grant.claim().scope != self.scope {
            return Err(ActiveGrantError::WrongScope);
        }
        if grant.claim().holder != state.local_holder {
            return Err(ActiveGrantError::WrongHolder);
        }
        let epoch = grant.claim().epoch;
        state.entries.insert(
            self.scope.clone(),
            SlotEntry::Live {
                grant: Box::new(grant),
                restriction: ActiveRestriction::Open,
            },
        );
        state.record_high_water(&self.scope, epoch);
        self.state = SlotReservationState::Promoted;
        Ok(())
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
