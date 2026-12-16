//! Bounded in-memory [`PlacementAuthorityPort`] + [`AuthorityClock`] reference implementation.

use core::convert::Infallible;
use core::fmt;
use core::future::{Future, ready};
use core::num::{NonZeroU64, NonZeroUsize};
use std::collections::BTreeMap;
#[cfg(all(feature = "durable", not(bombay_layer_check)))]
use std::collections::BTreeSet;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::domain::auth::{AuthorityTime, DeploymentId};
use crate::domain::durable::StreamVersion;
#[cfg(all(feature = "durable", not(bombay_layer_check)))]
use crate::domain::placement::{
    Affinity, Candidacy, Candidate, Durability, FamilyPolicy, PlacementMode, PlacementPolicy,
    ReplicationMode,
};
use crate::domain::placement::{
    AuthorityView, FenceRefusal, Holder, MigrationId, Ownership, OwnershipEpoch, PlacementClaim,
    PlacementGrant, PlacementRefusal, PlacementRequest, PlacementScope, Resources,
};
#[cfg(all(feature = "durable", not(bombay_layer_check)))]
use crate::durable::placement::{Assignment, AssignmentRequest, InMemoryAssignmentError};

use super::membership::{MemberEligibility, MembershipPolicy, StaticMembership};
use super::migration::{
    AbortOutcome, AttemptEnd, HandoffRecord, MigrationAuthorityPort, MigrationPortError,
    MigrationRead, MigrationRefusal, MigrationStanding, PlannedHandoff, QuiescedImage,
};
use super::snapshot::{PlacementRead, PlacementReadError, PlacementRow, SourceFreeze};
use super::{
    AuthorityClock, GrantAcquisition, GrantAcquisitionMode, GrantRenewal, OwnedPlacementRefusal,
    PlacementAuthorityPort, PlacementPortError,
};

/// Validated bounds for [`InMemoryPlacementAuthority`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InMemoryPlacementConfig {
    max_scopes: NonZeroUsize,
}

impl InMemoryPlacementConfig {
    /// Default ceiling on tracked placement scopes (tombstones are never evicted).
    pub const DEFAULT_MAX_SCOPES: NonZeroUsize =
        const { NonZeroUsize::new(1_024).expect("positive default scope limit") };

    /// Standard in-memory placement authority bounds.
    pub const fn standard() -> Self {
        Self {
            max_scopes: Self::DEFAULT_MAX_SCOPES,
        }
    }

    /// Override the maximum tracked scope count.
    pub const fn with_max_scopes(mut self, max_scopes: NonZeroUsize) -> Self {
        self.max_scopes = max_scopes;
        self
    }

    /// Maximum tracked scope count (including `Vacant` epoch tombstones).
    #[must_use]
    pub const fn max_scopes(self) -> NonZeroUsize {
        self.max_scopes
    }
}

impl Default for InMemoryPlacementConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Validated default family policy used when [`InMemoryPlacementAuthority`] serves
/// durable `Assignments::reserve` (`PLACE-07`).
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DurableAssignmentConfig {
    lease_term: NonZeroU64,
    resources: Resources,
}

impl DurableAssignmentConfig {
    /// Default durable lease term in authority-clock ticks.
    pub const DEFAULT_LEASE_TERM: NonZeroU64 =
        const { NonZeroU64::new(10).expect("positive default durable lease term") };

    /// Standard durable assignment configuration.
    pub const fn standard() -> Self {
        Self {
            lease_term: Self::DEFAULT_LEASE_TERM,
            resources: Resources {
                cpu_millis: 1,
                memory_bytes: 1,
            },
        }
    }

    /// Override the lease term granted for durable assignments.
    pub const fn with_lease_term(mut self, lease_term: NonZeroU64) -> Self {
        self.lease_term = lease_term;
        self
    }

    /// Override the resource budget advertised for durable assignments.
    pub const fn with_resources(mut self, resources: Resources) -> Self {
        self.resources = resources;
        self
    }

    /// Configured durable lease term.
    #[must_use]
    pub const fn lease_term(&self) -> NonZeroU64 {
        self.lease_term
    }

    /// Configured durable candidate resource budget.
    #[must_use]
    pub const fn resources(&self) -> Resources {
        self.resources
    }
}

impl Default for DurableAssignmentConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Failure advancing the monotonic authority clock on [`InMemoryPlacementAuthority`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum AuthorityClockError {
    #[error("authority clock cannot regress from {current:?} to {proposed:?}")]
    Regressed {
        current: AuthorityTime,
        proposed: AuthorityTime,
    },
    #[error("authority clock overflowed advancing {current:?} by {delta}")]
    Overflow {
        current: AuthorityTime,
        delta: NonZeroU64,
    },
}

#[derive(Debug)]
enum TransferSlotState {
    Idle,
    #[cfg(all(feature = "durable", not(bombay_layer_check)))]
    Pending {
        prior: Option<OwnershipEpoch>,
        target: Box<PlacementClaim>,
        handoff: Option<Box<PlannedHandoff>>,
    },
}

impl TransferSlotState {
    /// Whether a planned transfer, whose store epoch move may already have landed, is in flight.
    const fn is_planned(&self) -> bool {
        match self {
            Self::Idle => false,
            #[cfg(all(feature = "durable", not(bombay_layer_check)))]
            Self::Pending { handoff, .. } => handoff.is_some(),
        }
    }
}

/// What the active attempt allows a successor commit against its live source (`MIG-04`).
enum SuccessorAdmission {
    /// No active attempt holds the scope's live lease as its source.
    Open,
    /// The attempt's target, against a quiesced source: the commit cuts over.
    Planned(Box<PlannedHandoff>),
    /// The attempt's target, before quiescence is recorded.
    NotQuiesced(MigrationId),
    /// A holder other than the attempt's target.
    OtherSuccessor(MigrationId),
}

/// The planned-migration machine of one scope (`FAIL-07`).
#[derive(Debug, Default, Eq, PartialEq)]
struct MigrationSlot {
    active: Option<MigrationStanding>,
    high_water: Option<MigrationId>,
    last: Option<AttemptEnd>,
    handoff: Option<HandoffRecord>,
}

impl MigrationSlot {
    fn freeze(&self) -> Option<&SourceFreeze> {
        self.active.as_ref().map(MigrationStanding::freeze)
    }

    fn is_active(&self, freeze: &SourceFreeze) -> bool {
        self.freeze() == Some(freeze)
    }

    fn active_id(&self) -> Option<MigrationId> {
        self.freeze().map(SourceFreeze::id)
    }

    /// Refuse a new attempt while another is active or when its id does not exceed the high-water mark.
    fn check_new(&self, freeze: &SourceFreeze) -> Result<(), MigrationRefusal> {
        if let Some(active) = self.active_id() {
            return Err(MigrationRefusal::AlreadyActive { active });
        }
        match self.high_water {
            Some(high_water) if freeze.id() <= high_water => {
                Err(MigrationRefusal::StaleAttempt { high_water })
            }
            Some(_) | None => Ok(()),
        }
    }

    fn begin(&mut self, freeze: SourceFreeze) {
        self.high_water = Some(freeze.id());
        self.active = Some(MigrationStanding::Frozen(freeze));
    }

    /// The committed cutover of exactly `freeze`, if one is recorded.
    fn cutover_of(&self, freeze: &SourceFreeze) -> Option<&HandoffRecord> {
        self.handoff
            .as_ref()
            .filter(|record| record.matches(freeze))
            .or(match &self.last {
                Some(AttemptEnd::CutOver(record)) if record.matches(freeze) => Some(record),
                Some(
                    AttemptEnd::Aborted(_) | AttemptEnd::CutOver(_) | AttemptEnd::Overtaken { .. },
                )
                | None => None,
            })
    }

    /// Whether `freeze`'s attempt already ended without a cutover.
    fn ended_without_cutover(&self, freeze: &SourceFreeze) -> bool {
        matches!(
            &self.last,
            Some(AttemptEnd::Aborted(ended) | AttemptEnd::Overtaken { freeze: ended, .. })
                if ended == freeze
        )
    }

    /// What the active attempt allows `holder`'s commit while its exact source lease is live.
    fn admit_successor(
        &self,
        ownership: &Ownership,
        now: AuthorityTime,
        holder: &Holder,
    ) -> SuccessorAdmission {
        let Some(standing) = &self.active else {
            return SuccessorAdmission::Open;
        };
        let freeze = standing.freeze();
        let source = freeze.source();
        let live = matches!(
            ownership,
            Ownership::Held(lease) if now < lease.expires_at()
                && lease.epoch() == source.epoch
                && *lease.holder() == source.holder
        );
        match standing {
            _ if !live => SuccessorAdmission::Open,
            _ if freeze.target() != holder => SuccessorAdmission::OtherSuccessor(freeze.id()),
            MigrationStanding::Frozen(_) => SuccessorAdmission::NotQuiesced(freeze.id()),
            MigrationStanding::Quiesced { recovery, .. } => {
                SuccessorAdmission::Planned(Box::new(PlannedHandoff {
                    migration: freeze.id(),
                    source: source.clone(),
                    recovery: *recovery,
                }))
            }
        }
    }

    /// The migration whose committed handoff fences `holder` (`MIG-05`, `F-41`): while the
    /// successor holds exactly the handed-off claim live, every holder on the source node when the
    /// handoff crossed nodes, otherwise exactly the source session. An active freeze's target is
    /// not fenced.
    fn handed_off(
        &self,
        ownership: &Ownership,
        now: AuthorityTime,
        holder: &Holder,
    ) -> Option<MigrationId> {
        let record = self.handoff.as_ref()?;
        let successor = &record.claim;
        let source = &record.source.holder;
        let live = matches!(
            ownership,
            Ownership::Held(lease) if now < lease.expires_at()
                && lease.epoch() == successor.epoch
                && *lease.holder() == successor.holder
        );
        let fenced = if source.node == successor.holder.node {
            holder == source
        } else {
            holder.node == source.node
        };
        let target = self
            .freeze()
            .is_some_and(|freeze| freeze.target() == holder);
        (live && fenced && !target).then_some(record.migration)
    }

    /// End the active attempt with its planned cutover.
    fn cut_over(&mut self, record: HandoffRecord) {
        self.active = None;
        self.last = Some(AttemptEnd::CutOver(Box::new(record.clone())));
        self.handoff = Some(record);
    }

    /// End the active attempt because the authority committed `epoch` outside it.
    fn overtake(&mut self, epoch: OwnershipEpoch) {
        if let Some(standing) = self.active.take() {
            self.last = Some(AttemptEnd::Overtaken {
                freeze: standing.freeze().clone(),
                epoch,
            });
        }
        if self
            .handoff
            .as_ref()
            .is_some_and(|record| epoch > record.claim.epoch)
        {
            self.handoff = None;
        }
    }

    fn read(&self) -> MigrationRead {
        MigrationRead {
            active: self.active.clone(),
            last: self.last.clone(),
            handoff: self.handoff.clone(),
        }
    }
}

#[derive(Debug)]
struct ScopeSlot {
    ownership: Ownership,
    migration: MigrationSlot,
    transfer: TransferSlotState,
}

impl ScopeSlot {
    fn unassigned() -> Self {
        Self {
            ownership: Ownership::Unassigned,
            migration: MigrationSlot::default(),
            transfer: TransferSlotState::Idle,
        }
    }

    const fn view<'slot>(
        &'slot self,
        scope: &'slot PlacementScope,
        now: AuthorityTime,
    ) -> AuthorityView<'slot> {
        AuthorityView::Current {
            scope,
            ownership: &self.ownership,
            now,
        }
    }

    /// The gates a durable reservation for `holder` passes, in order (`MIG-05`, then `MIG-04`), and
    /// the planned handoff it binds.
    #[cfg(all(feature = "durable", not(bombay_layer_check)))]
    fn admit_reservation(
        &self,
        now: AuthorityTime,
        holder: &Holder,
    ) -> Result<Option<PlannedHandoff>, InMemoryAssignmentError> {
        if !matches!(self.transfer, TransferSlotState::Idle) {
            return Err(InMemoryAssignmentError::TransferPending);
        }
        if let Some(migration) = self.migration.handed_off(&self.ownership, now, holder) {
            return Err(InMemoryAssignmentError::HandedOff(migration));
        }
        match self.migration.admit_successor(&self.ownership, now, holder) {
            SuccessorAdmission::Open => Ok(None),
            SuccessorAdmission::Planned(handoff) => Ok(Some(*handoff)),
            SuccessorAdmission::NotQuiesced(migration) => {
                Err(InMemoryAssignmentError::SourceNotQuiesced(migration))
            }
            SuccessorAdmission::OtherSuccessor(migration) => {
                Err(InMemoryAssignmentError::FrozenForOtherSuccessor(migration))
            }
        }
    }

    /// What reopening `freeze`'s source establishes once its attempt has ended.
    fn reopen(&self, freeze: &SourceFreeze, now: AuthorityTime) -> AbortOutcome {
        match self
            .view(&freeze.source().scope, now)
            .check(freeze.source())
        {
            Ok(()) => AbortOutcome::Reopened,
            Err(refusal) => AbortOutcome::SourceEnded(refusal),
        }
    }
}

#[derive(Debug)]
struct InMemoryState {
    config: InMemoryPlacementConfig,
    durable_config: DurableAssignmentConfig,
    now: AuthorityTime,
    scopes: BTreeMap<PlacementScope, ScopeSlot>,
}

/// Deterministic bounded in-memory [`PlacementAuthorityPort`] + [`AuthorityClock`]
/// delegating 100% of lease, eligibility, renewal, and fencing transitions to
/// Layer 2a [`AuthorityView`].
///
/// Tombstones (`Ownership::Vacant(epoch)`) are never evicted under `max_scopes`,
/// guaranteeing monotonic [`OwnershipEpoch`] conservation (`PLACE-03`).
pub struct InMemoryPlacementAuthority<Membership: MembershipPolicy = StaticMembership> {
    state: Arc<Mutex<InMemoryState>>,
    membership: Arc<Membership>,
}

impl<Membership: MembershipPolicy> Clone for InMemoryPlacementAuthority<Membership> {
    fn clone(&self) -> Self {
        Self {
            state: Arc::clone(&self.state),
            membership: Arc::clone(&self.membership),
        }
    }
}

impl<Membership: MembershipPolicy + fmt::Debug> fmt::Debug
    for InMemoryPlacementAuthority<Membership>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InMemoryPlacementAuthority")
            .field("membership", &self.membership)
            .finish_non_exhaustive()
    }
}

impl InMemoryPlacementAuthority<StaticMembership> {
    /// Construct a fail-closed single-node placement authority starting at
    /// `AuthorityTime(1)` with [`StaticMembership::local`].
    #[must_use]
    pub fn local(deployment: DeploymentId, holder: Holder) -> Self {
        Self::standard(StaticMembership::local(deployment, holder))
    }
}

impl<Membership: MembershipPolicy> InMemoryPlacementAuthority<Membership> {
    /// Construct an in-memory placement authority with explicit membership policy and bounds.
    #[must_use]
    pub fn new(membership: Membership, config: InMemoryPlacementConfig) -> Self {
        Self {
            state: Arc::new(Mutex::new(InMemoryState {
                config,
                durable_config: DurableAssignmentConfig::standard(),
                now: AuthorityTime(1),
                scopes: BTreeMap::new(),
            })),
            membership: Arc::new(membership),
        }
    }

    /// Construct an in-memory placement authority with standard bounds.
    #[must_use]
    pub fn standard(membership: Membership) -> Self {
        Self::new(membership, InMemoryPlacementConfig::standard())
    }

    /// Set the initial authority clock timestamp before leases are issued.
    ///
    /// If any scope has already been recorded on a shared clone of this authority,
    /// the clock is clamped monotonically (`state.now.max(now)`) so existing leases
    /// cannot be revived by time regression.
    #[must_use]
    pub fn with_initial_time(self, now: AuthorityTime) -> Self {
        {
            let mut state = self.state.lock();
            state.now = if state.scopes.is_empty() {
                now
            } else {
                state.now.max(now)
            };
        }
        self
    }

    /// Override the durable assignment policy used by `Assignments::reserve`.
    #[must_use]
    pub fn with_durable_config(self, config: DurableAssignmentConfig) -> Self {
        {
            let mut state = self.state.lock();
            state.durable_config = config;
        }
        self
    }

    /// Borrow the membership policy enforced by this authority.
    #[must_use]
    pub fn membership(&self) -> &Membership {
        &self.membership
    }

    /// Sample the current monotonic authority clock.
    #[must_use]
    pub fn clock_now(&self) -> AuthorityTime {
        let state = self.state.lock();
        state.now
    }

    /// Advance the monotonic authority clock to `now`.
    ///
    /// # Errors
    /// Returns [`AuthorityClockError::Regressed`] if `now < current`.
    pub fn advance_clock(&self, now: AuthorityTime) -> Result<(), AuthorityClockError> {
        let mut state = self.state.lock();
        if now < state.now {
            return Err(AuthorityClockError::Regressed {
                current: state.now,
                proposed: now,
            });
        }
        state.now = now;
        Ok(())
    }

    /// Advance the monotonic authority clock by `delta` ticks.
    ///
    /// # Errors
    /// Returns [`AuthorityClockError::Overflow`] if adding `delta` exceeds `u64::MAX`.
    pub fn advance_clock_by(
        &self,
        delta: NonZeroU64,
    ) -> Result<AuthorityTime, AuthorityClockError> {
        let mut state = self.state.lock();
        let next = state
            .now
            .0
            .checked_add(delta.get())
            .map(AuthorityTime)
            .ok_or(AuthorityClockError::Overflow {
                current: state.now,
                delta,
            })?;
        state.now = next;
        Ok(next)
    }

    /// Install a migration freeze on `freeze.source().scope`, validating that the
    /// scope currently holds a live lease matching `freeze.source()` and has no
    /// pending two-phase transfer. An exact retry of the active freeze succeeds.
    ///
    /// # Errors
    /// Returns [`PlacementReadError::WrongScope`] if no matching live lease exists,
    /// [`PlacementReadError::TransferPending`] if a two-phase transfer is pending, or
    /// [`PlacementReadError::Migration`] if another attempt is active or the id is stale.
    pub fn freeze_scope(&self, freeze: SourceFreeze) -> Result<(), PlacementReadError> {
        let mut state = self.state.lock();
        let now = state.now;
        let Some(slot) = state.scopes.get_mut(&freeze.source().scope) else {
            return Err(PlacementReadError::WrongScope);
        };
        if !matches!(slot.transfer, TransferSlotState::Idle) {
            return Err(PlacementReadError::TransferPending);
        }
        if slot
            .view(&freeze.source().scope, now)
            .check(freeze.source())
            .is_err()
        {
            return Err(PlacementReadError::WrongScope);
        }
        if slot.migration.is_active(&freeze) {
            return Ok(());
        }
        slot.migration
            .check_new(&freeze)
            .map_err(PlacementReadError::Migration)?;
        slot.migration.begin(freeze);
        Ok(())
    }

    /// End the active migration attempt on `scope`, if any, as aborted.
    pub fn unfreeze_scope(&self, scope: &PlacementScope) {
        let mut state = self.state.lock();
        if let Some(slot) = state.scopes.get_mut(scope)
            && !slot.transfer.is_planned()
            && let Some(standing) = slot.migration.active.take()
        {
            slot.migration.last = Some(AttemptEnd::Aborted(standing.freeze().clone()));
        }
    }

    /// Abort a pending two-phase durable transfer matching `expected_epoch`.
    ///
    /// Returns `true` if a matching pending transfer was cleared, `false` otherwise. A planned
    /// transfer is never cleared: its store epoch move may already have landed.
    #[must_use]
    pub fn abort_pending_transfer(
        &self,
        #[cfg_attr(
            not(all(feature = "durable", not(bombay_layer_check))),
            expect(
                unused_variables,
                reason = "two-phase durable transfer tracking is compiled only under durable"
            )
        )]
        scope: &PlacementScope,
        #[cfg_attr(
            not(all(feature = "durable", not(bombay_layer_check))),
            expect(
                unused_variables,
                reason = "two-phase durable transfer tracking is compiled only under durable"
            )
        )]
        expected_epoch: OwnershipEpoch,
    ) -> bool {
        #[cfg(all(feature = "durable", not(bombay_layer_check)))]
        {
            let mut state = self.state.lock();
            let mut remove_unassigned = false;
            let cleared = if let Some(slot) = state.scopes.get_mut(scope)
                && matches!(
                    &slot.transfer,
                    TransferSlotState::Pending { target, handoff: None, .. }
                        if target.epoch == expected_epoch
                ) {
                slot.transfer = TransferSlotState::Idle;
                remove_unassigned = matches!(slot.ownership, Ownership::Unassigned)
                    && slot.migration == MigrationSlot::default();
                true
            } else {
                false
            };
            if remove_unassigned {
                state.scopes.remove(scope);
            }
            cleared
        }
        #[cfg(not(all(feature = "durable", not(bombay_layer_check))))]
        {
            false
        }
    }

    fn freeze_sync(&self, freeze: SourceFreeze) -> Result<(), MigrationPortError> {
        let mut state = self.state.lock();
        let now = state.now;
        let scope = &freeze.source().scope;
        let Some(slot) = state.scopes.get_mut(scope) else {
            return Err(MigrationPortError::Refused(MigrationRefusal::Fence(
                FenceRefusal::Vacant { last_issued: None },
            )));
        };
        if !matches!(slot.transfer, TransferSlotState::Idle) {
            return Err(MigrationPortError::Refused(
                MigrationRefusal::TransferPending,
            ));
        }
        if slot.migration.is_active(&freeze) {
            return Ok(());
        }
        slot.migration
            .check_new(&freeze)
            .map_err(MigrationPortError::Refused)?;
        slot.view(scope, now)
            .check(freeze.source())
            .map_err(|refusal| MigrationPortError::Refused(MigrationRefusal::Fence(refusal)))?;
        slot.migration.begin(freeze);
        Ok(())
    }

    fn record_quiescence_sync(
        &self,
        freeze: &SourceFreeze,
        recovery: StreamVersion,
    ) -> Result<QuiescedImage, MigrationPortError> {
        let mut state = self.state.lock();
        let now = state.now;
        let scope = &freeze.source().scope;
        let Some(slot) = state.scopes.get_mut(scope) else {
            return Err(MigrationPortError::Refused(
                MigrationRefusal::WrongAttempt { active: None },
            ));
        };
        let recorded = match &slot.migration.active {
            Some(MigrationStanding::Frozen(active)) if active == freeze => {
                slot.view(scope, now)
                    .check(freeze.source())
                    .map_err(|refusal| {
                        MigrationPortError::Refused(MigrationRefusal::Fence(refusal))
                    })?;
                slot.migration.active = Some(MigrationStanding::Quiesced {
                    freeze: freeze.clone(),
                    recovery,
                });
                recovery
            }
            Some(MigrationStanding::Quiesced {
                freeze: active,
                recovery: recorded,
            }) if active == freeze => {
                if recovery < *recorded {
                    return Err(MigrationPortError::Refused(
                        MigrationRefusal::QuiescenceRegressed {
                            recorded: *recorded,
                            offered: recovery,
                        },
                    ));
                }
                *recorded
            }
            Some(MigrationStanding::Frozen(_) | MigrationStanding::Quiesced { .. }) | None => {
                let Some(cutover) = slot.migration.cutover_of(freeze) else {
                    return Err(MigrationPortError::Refused(
                        MigrationRefusal::WrongAttempt {
                            active: slot.migration.active_id(),
                        },
                    ));
                };
                cutover.recovery
            }
        };
        Ok(QuiescedImage {
            migration: freeze.id(),
            recovery: recorded,
        })
    }

    fn abort_sync(&self, freeze: &SourceFreeze) -> Result<AbortOutcome, MigrationPortError> {
        let mut state = self.state.lock();
        let now = state.now;
        let Some(slot) = state.scopes.get_mut(&freeze.source().scope) else {
            return Err(MigrationPortError::Refused(
                MigrationRefusal::WrongAttempt { active: None },
            ));
        };
        if let Some(cutover) = slot.migration.cutover_of(freeze) {
            return Ok(AbortOutcome::CutOver(Box::new(cutover.clone())));
        }
        if let Some(active) = slot.migration.active_id()
            && !slot.migration.is_active(freeze)
        {
            return Err(MigrationPortError::Refused(
                MigrationRefusal::WrongAttempt {
                    active: Some(active),
                },
            ));
        }
        if !matches!(slot.transfer, TransferSlotState::Idle) {
            return Err(MigrationPortError::Refused(
                MigrationRefusal::TransferPending,
            ));
        }
        if slot.migration.ended_without_cutover(freeze) {
            return Ok(slot.reopen(freeze, now));
        }
        if slot.migration.is_active(freeze) {
            slot.migration.active = None;
            slot.migration.last = Some(AttemptEnd::Aborted(freeze.clone()));
            return Ok(slot.reopen(freeze, now));
        }
        Err(MigrationPortError::Refused(
            MigrationRefusal::WrongAttempt { active: None },
        ))
    }

    fn migration_sync(&self, scope: &PlacementScope) -> MigrationRead {
        let state = self.state.lock();
        state
            .scopes
            .get(scope)
            .map(|slot| slot.migration.read())
            .unwrap_or_default()
    }

    fn acquire_sync(
        &self,
        request: GrantAcquisition,
    ) -> Result<PlacementGrant, PlacementPortError<Infallible>> {
        if let MemberEligibility::Refused(refusal) = self
            .membership
            .check_member(&request.scope.deployment, &request.candidate.holder)
        {
            return Err(PlacementPortError::Membership(refusal));
        }

        let mut state = self.state.lock();
        if !state.scopes.contains_key(&request.scope)
            && state.scopes.len() >= state.config.max_scopes.get()
        {
            return Err(PlacementPortError::CapacityExhausted);
        }
        let now = state.now;
        let mut planned = None;
        if let Some(slot) = state.scopes.get(&request.scope) {
            if !matches!(slot.transfer, TransferSlotState::Idle) {
                return Err(PlacementPortError::Refused(
                    OwnedPlacementRefusal::TransferPending,
                ));
            }
            let holder = &request.candidate.holder;
            if let Some(migration) = slot.migration.handed_off(&slot.ownership, now, holder) {
                return Err(PlacementPortError::Refused(
                    OwnedPlacementRefusal::HandedOff(migration),
                ));
            }
            if let GrantAcquisitionMode::Supersede { expected } = &request.mode
                && slot
                    .migration
                    .freeze()
                    .is_some_and(|freeze| freeze.source() == expected)
            {
                match slot.migration.admit_successor(&slot.ownership, now, holder) {
                    SuccessorAdmission::Open => {}
                    SuccessorAdmission::Planned(handoff) => planned = Some(*handoff),
                    SuccessorAdmission::NotQuiesced(migration)
                    | SuccessorAdmission::OtherSuccessor(migration) => {
                        return Err(PlacementPortError::Refused(OwnedPlacementRefusal::Frozen(
                            migration,
                        )));
                    }
                }
            }
        }

        let unassigned = Ownership::Unassigned;
        let current_ownership = state
            .scopes
            .get(&request.scope)
            .map_or(&unassigned, |slot| &slot.ownership);
        let view = AuthorityView::Current {
            scope: &request.scope,
            ownership: current_ownership,
            now,
        };
        let policy = request.policy.to_policy();
        let candidacy = crate::domain::placement::Candidacy {
            policy: &policy,
            candidate: request.candidate.as_candidate(),
        };
        let placement_request = match &request.mode {
            GrantAcquisitionMode::Acquire => PlacementRequest::Acquire(candidacy),
            GrantAcquisitionMode::Supersede { expected } => PlacementRequest::Supersede {
                expected,
                replacement: candidacy,
            },
        };
        let next_ownership = view.decide(placement_request).map_err(map_refusal)?;
        let grant = AuthorityView::Current {
            scope: &request.scope,
            ownership: &next_ownership,
            now,
        }
        .grant()
        .map_err(PlacementPortError::Fence)?;

        let slot = state
            .scopes
            .entry(request.scope)
            .or_insert_with(ScopeSlot::unassigned);
        slot.ownership = next_ownership;
        match planned {
            Some(handoff) => slot
                .migration
                .cut_over(handoff.commit(grant.claim().clone())),
            None => slot.migration.overtake(grant.claim().epoch),
        }
        Ok(grant)
    }

    fn renew_sync(
        &self,
        request: &GrantRenewal,
    ) -> Result<PlacementGrant, PlacementPortError<Infallible>> {
        if let MemberEligibility::Refused(refusal) = self
            .membership
            .check_member(&request.claim.scope.deployment, &request.claim.holder)
        {
            return Err(PlacementPortError::Membership(refusal));
        }
        let mut state = self.state.lock();
        let now = state.now;
        if let Some(slot) = state.scopes.get(&request.claim.scope)
            && !matches!(slot.transfer, TransferSlotState::Idle)
        {
            return Err(PlacementPortError::Refused(
                OwnedPlacementRefusal::TransferPending,
            ));
        }
        let unassigned = Ownership::Unassigned;
        let current_ownership = state
            .scopes
            .get(&request.claim.scope)
            .map_or(&unassigned, |slot| &slot.ownership);
        let view = AuthorityView::Current {
            scope: &request.claim.scope,
            ownership: current_ownership,
            now,
        };
        let next_ownership = view
            .decide(PlacementRequest::Renew {
                claim: &request.claim,
                term: request.term,
            })
            .map_err(map_refusal)?;
        let grant = AuthorityView::Current {
            scope: &request.claim.scope,
            ownership: &next_ownership,
            now,
        }
        .grant()
        .map_err(PlacementPortError::Fence)?;

        if let Some(slot) = state.scopes.get_mut(&request.claim.scope) {
            slot.ownership = next_ownership;
        }
        Ok(grant)
    }

    fn release_sync(
        &self,
        claim: &PlacementClaim,
    ) -> Result<OwnershipEpoch, PlacementPortError<Infallible>> {
        // Voluntary release of a holder's own exact claim succeeds even while
        // `Draining` or `SessionRetired` so failover never stalls on TTL expiry.
        let mut state = self.state.lock();
        let now = state.now;
        if let Some(slot) = state.scopes.get(&claim.scope)
            && !matches!(slot.transfer, TransferSlotState::Idle)
        {
            return Err(PlacementPortError::Refused(
                OwnedPlacementRefusal::TransferPending,
            ));
        }
        let unassigned = Ownership::Unassigned;
        let current_ownership = state
            .scopes
            .get(&claim.scope)
            .map_or(&unassigned, |slot| &slot.ownership);
        let view = AuthorityView::Current {
            scope: &claim.scope,
            ownership: current_ownership,
            now,
        };
        let next_ownership = view
            .decide(PlacementRequest::Release(claim))
            .map_err(map_refusal)?;
        let released_epoch = match next_ownership {
            Ownership::Vacant(epoch) => epoch,
            Ownership::Unassigned | Ownership::Held(_) => claim.epoch,
        };
        if let Some(slot) = state.scopes.get_mut(&claim.scope) {
            slot.ownership = next_ownership;
            slot.migration.overtake(released_epoch);
        }
        Ok(released_epoch)
    }

    fn observe_sync(&self, scope: &PlacementScope) -> Result<PlacementRead, PlacementReadError> {
        let state = self.state.lock();
        let now = state.now;
        let (ownership, freeze) = match state.scopes.get(scope) {
            Some(slot) => (slot.ownership.clone(), slot.migration.freeze().cloned()),
            None => (Ownership::Unassigned, None),
        };
        let row = PlacementRow {
            scope: scope.clone(),
            ownership: ownership.clone(),
            now,
        };
        match ownership {
            Ownership::Held(lease) => {
                let current_claim = PlacementClaim {
                    scope: scope.clone(),
                    holder: lease.holder().clone(),
                    epoch: lease.epoch(),
                };
                if let Some(active_freeze) = freeze
                    && active_freeze.source() == &current_claim
                {
                    return PlacementRead::frozen(row, active_freeze);
                }
                PlacementRead::open(row, current_claim)
            }
            Ownership::Unassigned | Ownership::Vacant(_) => {
                Ok(PlacementRead::source_unavailable(row))
            }
        }
    }

    #[cfg(all(feature = "durable", not(bombay_layer_check)))]
    pub(crate) fn reserve_durable(
        &self,
        request: &AssignmentRequest<'_, String>,
    ) -> Result<Assignment, InMemoryAssignmentError> {
        if let MemberEligibility::Refused(refusal) = self
            .membership
            .check_member(&request.scope.deployment, request.holder)
        {
            return Err(InMemoryAssignmentError::Membership(refusal));
        }
        let mut state = self.state.lock();
        if !state.scopes.contains_key(request.scope)
            && state.scopes.len() >= state.config.max_scopes.get()
        {
            return Err(InMemoryAssignmentError::CapacityExhausted);
        }
        let now = state.now;
        let durable_config = state.durable_config.clone();
        let planned = state
            .scopes
            .get(request.scope)
            .map(|slot| slot.admit_reservation(now, request.holder))
            .transpose()?
            .flatten();

        let unassigned = Ownership::Unassigned;
        let current_ownership = state
            .scopes
            .get(request.scope)
            .map_or(&unassigned, |slot| &slot.ownership);
        let view = AuthorityView::Current {
            scope: request.scope,
            ownership: current_ownership,
            now,
        };
        let family = FamilyPolicy {
            protocol: request.family.clone(),
            durability: Durability::Durable,
            resources: durable_config.resources(),
            lease_term: durable_config.lease_term(),
            replication: ReplicationMode::SingleWriter,
        };
        let policy = PlacementPolicy {
            mode: PlacementMode::Automatic,
            family: &family,
            affinity: Affinity::default(),
        };
        let protocols = BTreeSet::from([request.family.clone()]);
        let occupants = BTreeMap::new();
        let candidacy = Candidacy {
            policy: &policy,
            candidate: Candidate {
                holder: request.holder,
                protocols: &protocols,
                durability: Durability::Durable,
                available: durable_config.resources(),
                occupants: &occupants,
            },
        };
        let (expected_claim, observed_prior) = match current_ownership {
            Ownership::Unassigned => (None, None),
            Ownership::Vacant(epoch) => (None, Some(*epoch)),
            Ownership::Held(lease) => {
                let claim = if now < lease.expires_at() {
                    Some(PlacementClaim {
                        scope: request.scope.clone(),
                        holder: lease.holder().clone(),
                        epoch: lease.epoch(),
                    })
                } else {
                    None
                };
                (claim, Some(lease.epoch()))
            }
        };
        let placement_request = match &expected_claim {
            Some(expected) => PlacementRequest::Supersede {
                expected,
                replacement: candidacy,
            },
            None => PlacementRequest::Acquire(candidacy),
        };
        let assignment = match planned {
            Some(handoff) => Assignment::planned(&view, placement_request, observed_prior, handoff),
            None => Assignment::new(&view, placement_request, observed_prior),
        }
        .map_err(|err| InMemoryAssignmentError::CandidacyRefused(format!("{err:?}")))?;
        let slot = state
            .scopes
            .entry(request.scope.clone())
            .or_insert_with(ScopeSlot::unassigned);
        slot.transfer = TransferSlotState::Pending {
            prior: assignment.prior(),
            target: Box::new(assignment.target().clone()),
            handoff: assignment.handoff().cloned().map(Box::new),
        };
        Ok(assignment)
    }

    #[cfg(all(feature = "durable", not(bombay_layer_check)))]
    pub(crate) fn confirm_durable(
        &self,
        assignment: Assignment,
        epoch: OwnershipEpoch,
    ) -> Result<PlacementClaim, InMemoryAssignmentError> {
        let mut state = self.state.lock();
        let scope = assignment.target().scope.clone();
        let Some(slot) = state.scopes.get_mut(&scope) else {
            return Err(InMemoryAssignmentError::ConfirmationMismatch {
                expected: None,
                offered: epoch,
            });
        };
        let planned = match &slot.transfer {
            TransferSlotState::Pending {
                prior,
                target,
                handoff,
            } if *prior == assignment.prior()
                && target.as_ref() == assignment.target()
                && target.epoch == epoch =>
            {
                if handoff.as_deref() != assignment.handoff() {
                    return Err(InMemoryAssignmentError::HandoffMismatch);
                }
                handoff.clone()
            }
            TransferSlotState::Pending { target, .. } => {
                return Err(InMemoryAssignmentError::ConfirmationMismatch {
                    expected: Some(target.epoch),
                    offered: epoch,
                });
            }
            TransferSlotState::Idle => {
                // Idempotent recovery of a lost confirmation acknowledgement.
                if let Ownership::Held(lease) = &slot.ownership
                    && lease.epoch() == epoch
                    && lease.holder() == &assignment.target().holder
                    && assignment.target().epoch == epoch
                {
                    return Ok(assignment.target().clone());
                }
                return Err(InMemoryAssignmentError::ConfirmationMismatch {
                    expected: None,
                    offered: epoch,
                });
            }
        };
        let confirmed = assignment.confirm(epoch).map_err(|returned| {
            InMemoryAssignmentError::ConfirmationMismatch {
                expected: Some(returned.target().epoch),
                offered: epoch,
            }
        })?;
        slot.ownership = confirmed.ownership;
        match planned {
            Some(handoff) => slot
                .migration
                .cut_over(handoff.commit(confirmed.claim.clone())),
            None => slot.migration.overtake(confirmed.claim.epoch),
        }
        slot.transfer = TransferSlotState::Idle;
        Ok(confirmed.claim)
    }

    #[cfg(all(feature = "durable", not(bombay_layer_check)))]
    pub(crate) fn observe_durable(
        &self,
        claim: &PlacementClaim,
    ) -> Result<PlacementRead, InMemoryAssignmentError> {
        self.observe_sync(&claim.scope)
            .map_err(InMemoryAssignmentError::ReadConstruction)
    }
}

impl<Membership: MembershipPolicy> AuthorityClock for InMemoryPlacementAuthority<Membership> {
    fn now(&self) -> AuthorityTime {
        self.clock_now()
    }
}

impl<Membership: MembershipPolicy> PlacementAuthorityPort
    for InMemoryPlacementAuthority<Membership>
{
    type Error = Infallible;

    fn acquire(
        &self,
        request: GrantAcquisition,
    ) -> impl Future<Output = Result<PlacementGrant, PlacementPortError<Self::Error>>> + Send + '_
    {
        ready(self.acquire_sync(request))
    }

    fn renew(
        &self,
        request: GrantRenewal,
    ) -> impl Future<Output = Result<PlacementGrant, PlacementPortError<Self::Error>>> + Send + '_
    {
        ready(self.renew_sync(&request))
    }

    fn release<'a>(
        &'a self,
        claim: &'a PlacementClaim,
    ) -> impl Future<Output = Result<OwnershipEpoch, PlacementPortError<Self::Error>>> + Send + 'a
    {
        ready(self.release_sync(claim))
    }

    fn observe<'a>(
        &'a self,
        scope: &'a PlacementScope,
    ) -> impl Future<Output = Result<PlacementRead, PlacementPortError<Self::Error>>> + Send + 'a
    {
        ready(match self.observe_sync(scope) {
            Ok(read) => Ok(read),
            Err(PlacementReadError::WrongScope) => Err(PlacementPortError::Fence(
                crate::domain::placement::FenceRefusal::WrongScope,
            )),
            Err(PlacementReadError::SameHolder) => Err(PlacementPortError::Refused(
                OwnedPlacementRefusal::SameHolder,
            )),
            Err(PlacementReadError::TransferPending) => Err(PlacementPortError::Refused(
                OwnedPlacementRefusal::TransferPending,
            )),
            Err(PlacementReadError::Migration(refusal)) => Err(PlacementPortError::Refused(
                OwnedPlacementRefusal::Migration(refusal),
            )),
        })
    }
}

impl<Membership: MembershipPolicy> MigrationAuthorityPort
    for InMemoryPlacementAuthority<Membership>
{
    fn freeze(
        &self,
        freeze: SourceFreeze,
    ) -> impl Future<Output = Result<(), MigrationPortError<Self::Error>>> + Send + '_ {
        ready(self.freeze_sync(freeze))
    }

    fn record_quiescence<'a>(
        &'a self,
        freeze: &'a SourceFreeze,
        recovery: StreamVersion,
    ) -> impl Future<Output = Result<QuiescedImage, MigrationPortError<Self::Error>>> + Send + 'a
    {
        ready(self.record_quiescence_sync(freeze, recovery))
    }

    fn abort<'a>(
        &'a self,
        freeze: &'a SourceFreeze,
    ) -> impl Future<Output = Result<AbortOutcome, MigrationPortError<Self::Error>>> + Send + 'a
    {
        ready(self.abort_sync(freeze))
    }

    fn migration<'a>(
        &'a self,
        scope: &'a PlacementScope,
    ) -> impl Future<Output = Result<MigrationRead, PlacementPortError<Self::Error>>> + Send + 'a
    {
        ready(Ok(self.migration_sync(scope)))
    }
}

fn map_refusal<Cause: core::error::Error + Send + Sync + 'static>(
    refusal: PlacementRefusal<'_>,
) -> PlacementPortError<Cause> {
    PlacementPortError::from_refusal(refusal)
}
