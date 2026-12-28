//! Portable reference placement authority and fixture built over [`InMemoryPlacementAuthority`].

use core::convert::Infallible;
use core::future::{Future, ready};
use core::num::{NonZeroU64, NonZeroUsize};

#[cfg(all(feature = "conformance", feature = "durable", not(bombay_layer_check)))]
use crate::durable::placement::{
    Assignment, AssignmentRequest, Assignments, InMemoryAssignmentError,
};
use crate::local::placement_memory::{
    AuthorityClockError, DurableAssignmentConfig, InMemoryPlacementAuthority,
    InMemoryPlacementConfig,
};
use crate::local::static_membership::StaticMembership;
use crate::ports::placement::{
    AbortOutcome, AuthorityClock, AuthorityTime, DeploymentId, GrantAcquisition, GrantRenewal,
    Holder, MemberEligibility, MembershipCapacityError, MigrationAuthorityPort, MigrationPortError,
    MigrationRead, OwnershipEpoch, PlacementAuthorityPort, PlacementClaim, PlacementGrant,
    PlacementPortError, PlacementRead, PlacementReadError, PlacementScope, QuiescedImage,
    SourceFreeze, StreamVersion,
};

use super::PlacementFixture;
use super::faults::{FaultyPlacementAuthority, PlacementFaultError, PlacementFaultMode};

/// Validated configuration for [`ReferencePlacementAuthority`] and [`ReferencePlacementFixture`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReferencePlacementConfig {
    max_scopes: NonZeroUsize,
}

impl ReferencePlacementConfig {
    /// Default scope capacity matching [`InMemoryPlacementConfig::DEFAULT_MAX_SCOPES`].
    pub const DEFAULT_MAX_SCOPES: NonZeroUsize = InMemoryPlacementConfig::DEFAULT_MAX_SCOPES;

    /// Standard reference placement bounds.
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

    /// Maximum tracked scope count.
    #[must_use]
    pub const fn max_scopes(self) -> NonZeroUsize {
        self.max_scopes
    }
}

impl Default for ReferencePlacementConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Typed setup/control error returned by [`ReferencePlacementFixture`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ReferencePlacementFixtureError {
    #[error("reference authority clock update failed")]
    Clock(#[source] AuthorityClockError),
    #[error("reference membership update failed")]
    Membership(#[source] MembershipCapacityError),
}

/// Portable reference placement authority wrapping [`InMemoryPlacementAuthority`]
/// with [`FaultyPlacementAuthority`] controls.
///
/// Implements [`PlacementAuthorityPort`] and [`AuthorityClock`] unconditionally,
/// and `durable::placement::Assignments<String>` when `durable` is enabled.
#[derive(Clone, Debug)]
pub struct ReferencePlacementAuthority {
    inner: FaultyPlacementAuthority<InMemoryPlacementAuthority<StaticMembership>>,
}

impl ReferencePlacementAuthority {
    /// Construct a fresh reference placement authority with validated bounds.
    #[must_use]
    pub fn new(config: ReferencePlacementConfig) -> Self {
        let authority = InMemoryPlacementAuthority::new(
            StaticMembership::standard(),
            InMemoryPlacementConfig::standard().with_max_scopes(config.max_scopes()),
        );
        Self {
            inner: FaultyPlacementAuthority::new(authority),
        }
    }

    /// Construct a fresh reference placement authority with standard bounds.
    #[must_use]
    pub fn standard() -> Self {
        Self::new(ReferencePlacementConfig::standard())
    }

    /// Override the durable assignment policy on the underlying authority.
    #[must_use]
    pub fn with_durable_config(self, config: DurableAssignmentConfig) -> Self {
        let mode = self.inner.mode();
        let authority = self.inner.into_inner().with_durable_config(config);
        let wrapped = FaultyPlacementAuthority::new(authority);
        wrapped.set_mode(mode);
        Self { inner: wrapped }
    }

    /// Set the fault-injection mode on this reference authority.
    ///
    /// Fault injection applies to all [`PlacementAuthorityPort`] operations, and
    /// `Unavailable` also returns [`PlacementRead::unavailable`] from
    /// `durable::placement::Assignments::observe`.
    pub fn set_fault_mode(&self, mode: PlacementFaultMode) {
        self.inner.set_mode(mode);
    }

    /// Read the active fault-injection mode.
    #[must_use]
    pub fn fault_mode(&self) -> PlacementFaultMode {
        self.inner.mode()
    }

    /// Borrow the underlying [`InMemoryPlacementAuthority`].
    #[must_use]
    pub fn authority(&self) -> &InMemoryPlacementAuthority<StaticMembership> {
        self.inner.inner()
    }

    /// Borrow the [`StaticMembership`] policy enforced by this reference authority.
    #[must_use]
    pub fn membership(&self) -> &StaticMembership {
        self.inner.inner().membership()
    }

    /// Sample the current monotonic authority clock.
    #[must_use]
    pub fn clock_now(&self) -> AuthorityTime {
        self.inner.inner().clock_now()
    }

    /// Advance the monotonic authority clock by `delta` ticks.
    ///
    /// # Errors
    /// Returns [`AuthorityClockError::Overflow`] on `u64::MAX` overflow.
    pub fn advance_clock_by(
        &self,
        delta: NonZeroU64,
    ) -> Result<AuthorityTime, AuthorityClockError> {
        self.inner.inner().advance_clock_by(delta)
    }

    /// Install a migration freeze on `freeze.source().scope`.
    ///
    /// # Errors
    /// Returns [`PlacementReadError::WrongScope`] if no matching live lease exists,
    /// [`PlacementReadError::TransferPending`] if a two-phase transfer is pending, or
    /// [`PlacementReadError::Migration`] if another attempt is active or the id is stale.
    pub fn freeze_scope(&self, freeze: SourceFreeze) -> Result<(), PlacementReadError> {
        self.inner.inner().freeze_scope(freeze)
    }

    /// End the active migration attempt on `scope`, if any, as aborted. A no-op while a planned
    /// transfer is pending, whose store epoch move may already have landed.
    pub fn unfreeze_scope(&self, scope: &PlacementScope) {
        self.inner.inner().unfreeze_scope(scope);
    }
}

impl Default for ReferencePlacementAuthority {
    fn default() -> Self {
        Self::standard()
    }
}

impl AuthorityClock for ReferencePlacementAuthority {
    fn now(&self) -> AuthorityTime {
        self.inner.now()
    }
}

impl PlacementAuthorityPort for ReferencePlacementAuthority {
    type Error = PlacementFaultError<Infallible>;

    fn acquire(
        &self,
        request: GrantAcquisition,
    ) -> impl Future<Output = Result<PlacementGrant, PlacementPortError<Self::Error>>> + Send + '_
    {
        self.inner.acquire(request)
    }

    fn renew(
        &self,
        request: GrantRenewal,
    ) -> impl Future<Output = Result<PlacementGrant, PlacementPortError<Self::Error>>> + Send + '_
    {
        self.inner.renew(request)
    }

    fn release<'a>(
        &'a self,
        claim: &'a PlacementClaim,
    ) -> impl Future<Output = Result<OwnershipEpoch, PlacementPortError<Self::Error>>> + Send + 'a
    {
        self.inner.release(claim)
    }

    fn observe<'a>(
        &'a self,
        scope: &'a PlacementScope,
    ) -> impl Future<Output = Result<PlacementRead, PlacementPortError<Self::Error>>> + Send + 'a
    {
        self.inner.observe(scope)
    }
}

impl MigrationAuthorityPort for ReferencePlacementAuthority {
    fn freeze(
        &self,
        freeze: SourceFreeze,
    ) -> impl Future<Output = Result<(), MigrationPortError<Self::Error>>> + Send + '_ {
        self.inner.freeze(freeze)
    }

    fn record_quiescence<'a>(
        &'a self,
        freeze: &'a SourceFreeze,
        recovery: StreamVersion,
    ) -> impl Future<Output = Result<QuiescedImage, MigrationPortError<Self::Error>>> + Send + 'a
    {
        self.inner.record_quiescence(freeze, recovery)
    }

    fn abort<'a>(
        &'a self,
        freeze: &'a SourceFreeze,
    ) -> impl Future<Output = Result<AbortOutcome, MigrationPortError<Self::Error>>> + Send + 'a
    {
        self.inner.abort(freeze)
    }

    fn migration<'a>(
        &'a self,
        scope: &'a PlacementScope,
    ) -> impl Future<Output = Result<MigrationRead, PlacementPortError<Self::Error>>> + Send + 'a
    {
        self.inner.migration(scope)
    }
}

#[cfg(all(feature = "conformance", feature = "durable", not(bombay_layer_check)))]
impl Assignments<String> for ReferencePlacementAuthority {
    type Error = InMemoryAssignmentError;

    fn reserve(
        &self,
        request: AssignmentRequest<'_, String>,
    ) -> impl Future<Output = Result<Assignment, Self::Error>> + Send {
        self.inner.inner().reserve(request)
    }

    fn observe(
        &self,
        claim: &PlacementClaim,
    ) -> impl Future<Output = Result<PlacementRead, Self::Error>> + Send {
        let mode = self.inner.mode();
        let inner = self.inner.inner().clone();
        let claim = claim.clone();
        async move {
            if matches!(mode, PlacementFaultMode::Unavailable) {
                return Ok(PlacementRead::unavailable());
            }
            Assignments::observe(&inner, &claim).await
        }
    }

    fn confirm(
        &self,
        assignment: Assignment,
        epoch: OwnershipEpoch,
    ) -> impl Future<Output = Result<PlacementClaim, Self::Error>> + Send {
        self.inner.inner().confirm(assignment, epoch)
    }
}

/// Reference [`PlacementFixture`] opening fresh [`ReferencePlacementAuthority`] instances.
#[derive(Clone, Debug, Default)]
pub struct ReferencePlacementFixture {
    config: ReferencePlacementConfig,
}

impl ReferencePlacementFixture {
    /// Construct a reference fixture with explicit bounds.
    #[must_use]
    pub const fn new(config: ReferencePlacementConfig) -> Self {
        Self { config }
    }

    /// Construct a reference fixture with standard bounds.
    #[must_use]
    pub const fn standard() -> Self {
        Self::new(ReferencePlacementConfig::standard())
    }
}

impl PlacementFixture for ReferencePlacementFixture {
    type Authority = ReferencePlacementAuthority;
    type Clock = ReferencePlacementAuthority;
    type Error = ReferencePlacementFixtureError;

    fn open(&self) -> impl Future<Output = Result<Self::Authority, Self::Error>> + Send {
        ready(Ok(ReferencePlacementAuthority::new(self.config)))
    }

    fn clock(&self, authority: &Self::Authority) -> Self::Clock {
        authority.clone()
    }

    fn advance_clock_by(
        &self,
        authority: &Self::Authority,
        delta: NonZeroU64,
    ) -> impl Future<Output = Result<AuthorityTime, Self::Error>> + Send {
        ready(
            authority
                .advance_clock_by(delta)
                .map_err(ReferencePlacementFixtureError::Clock),
        )
    }

    fn set_member_eligibility(
        &self,
        authority: &Self::Authority,
        deployment: &DeploymentId,
        holder: &Holder,
        eligibility: MemberEligibility,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        ready(
            authority
                .membership()
                .set_member(deployment.clone(), holder.clone(), eligibility)
                .map_err(ReferencePlacementFixtureError::Membership),
        )
    }
}
