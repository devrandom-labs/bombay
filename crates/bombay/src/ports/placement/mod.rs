//! Narrow Layer 2b placement authority, cluster membership, storm limiter,
//! active grant table, and bounded in-memory reference authority (`ADR 0001`).

mod membership;
mod migration;
mod restore;
mod snapshot;
mod storm;

use core::convert::Infallible;
use core::error::Error;
use core::future::Future;
use core::num::NonZeroU64;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub use crate::domain::auth::{
    AuthorityTime, DeploymentId, DiscoveryEpoch, IssuerAuthority, NodeAid, PrincipalAid,
    ProtocolName, RuntimeSessionId, ScopedActorId, TenantId,
};
pub use crate::domain::durable::{StreamHead, StreamVersion};
pub use crate::domain::placement::{
    AdmissionRefusal, Affinity, AuthorityView, Candidate, Durability, EligibilityRefusal,
    FamilyPolicy, FenceRefusal, Holder, Lease, MigrationGateRefusal, MigrationId,
    MigrationStartRefusal, Ownership, OwnershipEpoch, PlacementClaim, PlacementGrant,
    PlacementMode, PlacementPolicy, PlacementRefusal, PlacementScope, PriorIdentity, PriorRefusal,
    QuiescenceRefusal, ReplicationMode, Resources, RestoreRefusal, VolatileRefusal, VolatileState,
};
pub use crate::local::active_grant::{
    ActiveGrantConfig, ActiveGrantError, ActiveGrantTable, AdvertisementGrantCheck, ClaimStanding,
    GrantRenewalError, ReconcileOutcome, ReservedScopeSlot, RetirementPace, SlotPromotionError,
};
pub use crate::local::placement_memory::{
    AuthorityClockError, DurableAssignmentConfig, InMemoryPlacementAuthority,
    InMemoryPlacementConfig,
};
pub use crate::ports::outbox::OwnedStreamScope;

pub use membership::{
    MemberEligibility, MembershipCapacityError, MembershipConfig, MembershipPolicy,
    MembershipRefusal, StaticMembership,
};
pub use migration::{
    AbortOutcome, AttemptEnd, HandoffRecord, MigrationAuthorityPort, MigrationPortError,
    MigrationRead, MigrationRefusal, MigrationStanding, PlannedHandoff, QuiescedImage,
};
pub use restore::{
    ManifestId, ManifestIdError, OwnedCredentialHead, OwnedCredentialScope, OwnedExternalHistory,
    OwnedRestoreCredential, OwnedRestoreHead, OwnedRestoreSnapshot, OwnedRestoreStream,
    RestoreGateError, RestoreReadiness, RetainedRestore, RetainedRestoreAuthority, verify_restore,
};
pub use snapshot::{
    PlacementAdmissionRefusal, PlacementEpochFence, PlacementRead, PlacementReadError,
    PlacementRow, SourceFreeze,
};
pub use storm::{
    PlacementStormConfig, PlacementStormLimiter, SharedStormLimiter, StormRefusal, StormReservation,
};

/// Owned Layer 2b mirror of [`PlacementPolicy`] crossing async port boundaries.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OwnedPlacementPolicy {
    pub mode: PlacementMode,
    pub family: FamilyPolicy,
    pub affinity: Affinity,
}

impl OwnedPlacementPolicy {
    /// Project into a Layer 2a [`PlacementPolicy`] borrowing `self.family`.
    #[must_use]
    pub fn to_policy(&self) -> PlacementPolicy<'_> {
        PlacementPolicy {
            mode: self.mode.clone(),
            family: &self.family,
            affinity: self.affinity.clone(),
        }
    }
}

/// Owned Layer 2b mirror of [`Candidate`] crossing async port boundaries.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OwnedCandidate {
    pub holder: Holder,
    pub protocols: BTreeSet<ProtocolName>,
    pub durability: Durability,
    pub available: Resources,
    pub occupants: BTreeMap<ScopedActorId, Affinity>,
}

impl OwnedCandidate {
    /// Zero-copy borrowed projection into a Layer 2a [`Candidate`].
    #[must_use]
    pub const fn as_candidate(&self) -> Candidate<'_> {
        Candidate {
            holder: &self.holder,
            protocols: &self.protocols,
            durability: self.durability,
            available: self.available,
            occupants: &self.occupants,
        }
    }
}

/// Owned Layer 2b mirror of [`EligibilityRefusal`].
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OwnedEligibilityRefusal {
    SelfAffinity,
    ConflictingAffinity(ScopedActorId),
    WrongNode,
    UnsupportedReplication,
    Protocol,
    Durability,
    Cpu,
    Memory,
    MissingAffinity(ScopedActorId),
    AntiAffinity(ScopedActorId),
    OccupantAntiAffinity(ScopedActorId),
}

impl From<EligibilityRefusal<'_>> for OwnedEligibilityRefusal {
    fn from(refusal: EligibilityRefusal<'_>) -> Self {
        match refusal {
            EligibilityRefusal::SelfAffinity => Self::SelfAffinity,
            EligibilityRefusal::ConflictingAffinity(actor) => {
                Self::ConflictingAffinity(actor.clone())
            }
            EligibilityRefusal::WrongNode => Self::WrongNode,
            EligibilityRefusal::UnsupportedReplication => Self::UnsupportedReplication,
            EligibilityRefusal::Protocol => Self::Protocol,
            EligibilityRefusal::Durability => Self::Durability,
            EligibilityRefusal::Cpu => Self::Cpu,
            EligibilityRefusal::Memory => Self::Memory,
            EligibilityRefusal::MissingAffinity(actor) => Self::MissingAffinity(actor.clone()),
            EligibilityRefusal::AntiAffinity(actor) => Self::AntiAffinity(actor.clone()),
            EligibilityRefusal::OccupantAntiAffinity(actor) => {
                Self::OccupantAntiAffinity(actor.clone())
            }
        }
    }
}

/// Owned Layer 2b mirror of [`PlacementRefusal`] plus authority-level transfer/freeze refusals.
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OwnedPlacementRefusal {
    Fence(FenceRefusal),
    Held {
        epoch: OwnershipEpoch,
        expires_at: AuthorityTime,
    },
    SameHolder,
    Ineligible(OwnedEligibilityRefusal),
    EpochExhausted,
    ExpiryOverflow,
    ExpiryNotExtended {
        current: AuthorityTime,
        proposed: AuthorityTime,
    },
    Frozen(MigrationId),
    /// A committed planned handoff fences this holder while the successor lease is live (`F-41`).
    HandedOff(MigrationId),
    TransferPending,
    Migration(MigrationRefusal),
}

impl From<PlacementRefusal<'_>> for OwnedPlacementRefusal {
    fn from(refusal: PlacementRefusal<'_>) -> Self {
        match refusal {
            PlacementRefusal::Fence(fence) => Self::Fence(fence),
            PlacementRefusal::Held { epoch, expires_at } => Self::Held { epoch, expires_at },
            PlacementRefusal::SameHolder => Self::SameHolder,
            PlacementRefusal::Ineligible(ineligible) => {
                Self::Ineligible(OwnedEligibilityRefusal::from(ineligible))
            }
            PlacementRefusal::EpochExhausted => Self::EpochExhausted,
            PlacementRefusal::ExpiryOverflow => Self::ExpiryOverflow,
            PlacementRefusal::ExpiryNotExtended { current, proposed } => {
                Self::ExpiryNotExtended { current, proposed }
            }
        }
    }
}

/// Whether a grant request acquires an unheld/expired slot or supersedes a live claim.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum GrantAcquisitionMode {
    #[default]
    Acquire,
    Supersede {
        expected: PlacementClaim,
    },
}

/// Cohesive acquisition input passed to [`PlacementAuthorityPort::acquire`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GrantAcquisition {
    pub scope: PlacementScope,
    pub mode: GrantAcquisitionMode,
    pub policy: OwnedPlacementPolicy,
    pub candidate: OwnedCandidate,
}

/// Loss evidence reported for a volatile failover (`FAIL-04`).
///
/// `prior` is the last lease on the row before `replacement`; after a failed attempt it is that
/// attempt's never-hydrated grant, possibly this host's own.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VolatileLoss {
    pub prior: PriorIdentity,
    pub replacement: PlacementClaim,
    pub state: VolatileState,
}

/// Cohesive renewal input passed to [`PlacementAuthorityPort::renew`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GrantRenewal {
    pub claim: PlacementClaim,
    pub term: NonZeroU64,
}

/// Typed placement port error preserving `Uncertain` mutation outcomes (`ADR 0001` Law 2).
#[must_use]
#[derive(Debug, thiserror::Error)]
pub enum PlacementPortError<Cause: Error + Send + Sync + 'static = Infallible> {
    #[error("node session refused by cluster membership policy: {0:?}")]
    Membership(MembershipRefusal),
    #[error("placement authority refused request: {0:?}")]
    Refused(OwnedPlacementRefusal),
    #[error("placement fence rejected: {0:?}")]
    Fence(FenceRefusal),
    #[error("placement authority capacity exhausted")]
    CapacityExhausted,
    #[error("placement authority unavailable")]
    Unavailable(#[source] Cause),
    #[error("placement authority mutation outcome uncertain")]
    Uncertain(#[source] Cause),
}

impl<Cause: Error + Send + Sync + 'static> PlacementPortError<Cause> {
    /// Canonically convert a Layer 2a [`PlacementRefusal`] into [`PlacementPortError`],
    /// lifting [`PlacementRefusal::Fence`] directly into [`PlacementPortError::Fence`].
    pub fn from_refusal(refusal: PlacementRefusal<'_>) -> Self {
        match refusal {
            PlacementRefusal::Fence(fence) => Self::Fence(fence),
            other => Self::Refused(OwnedPlacementRefusal::from(other)),
        }
    }

    /// Return the underlying [`FenceRefusal`] whether carried in [`Self::Fence`]
    /// or [`Self::Refused`]`(`[`OwnedPlacementRefusal::Fence`]`)`.
    #[must_use]
    pub const fn as_fence(&self) -> Option<FenceRefusal> {
        match self {
            Self::Fence(fence) | Self::Refused(OwnedPlacementRefusal::Fence(fence)) => Some(*fence),
            Self::Membership(_)
            | Self::Refused(_)
            | Self::CapacityExhausted
            | Self::Unavailable(_)
            | Self::Uncertain(_) => None,
        }
    }

    /// Whether the authority refused a release because the claim is already gone: superseded,
    /// expired, vacated, or held by another holder. Retrying such a release can never succeed.
    #[must_use]
    pub(crate) const fn is_relinquished(&self) -> bool {
        matches!(
            self.as_fence(),
            Some(
                FenceRefusal::Epoch(_)
                    | FenceRefusal::Expired { .. }
                    | FenceRefusal::Vacant { .. }
                    | FenceRefusal::WrongHolder
            )
        )
    }
}

impl<Cause: Error + Send + Sync + 'static> From<PlacementRefusal<'_>>
    for PlacementPortError<Cause>
{
    fn from(refusal: PlacementRefusal<'_>) -> Self {
        Self::from_refusal(refusal)
    }
}

/// Narrow Layer 2b placement authority port (`ADR 0001`).
///
/// Backends translating Layer 2a [`PlacementRefusal`] decisions should use
/// [`PlacementPortError::from_refusal`] (or `PlacementPortError::from`) so
/// fence rejections are canonically lifted into [`PlacementPortError::Fence`].
///
/// # Authority properties
///
/// Every backend upholds three properties over the [`Ownership`] row that
/// [`Self::observe`] reports for a scope. The portable placement conformance
/// suite checks each one as its own law (`PLACE-03-LAPSE`, `PLACE-03-RELEASE`,
/// `PLACE-03-SUCCESSOR`).
///
/// - **Lapse stays visible.** A lease that expires without [`Self::release`]
///   still observes as [`Ownership::Held`] with that lease, now expired
///   (`now >= expires_at`). It never observes as [`Ownership::Vacant`] or
///   [`Ownership::Unassigned`].
/// - **Vacant only by release.** [`Ownership::Vacant`]`(e)` appears only after
///   [`Self::release`] of the claim at epoch `e`. A lapse or a refused renewal
///   leaves the row [`Ownership::Held`].
/// - **Consecutive issuance.** The first grant on an [`Ownership::Unassigned`]
///   scope has epoch `1`. Every later acquire or supersede issues exactly
///   [`OwnershipEpoch::checked_next`] of the epoch it replaces, whether
///   [`Ownership::Vacant`]`(e)` or an expired or superseded
///   [`Ownership::Held`] lease at `e`.
///
/// The first property is the safety one: a backend that reports a lapsed
/// lease as vacant makes a crashed prior holder look fresh. A backend that
/// breaks consecutive issuance stays safe, because every fresh bind then
/// becomes a [`PriorIdentity::Unidentified`] failover and the selected
/// volatile policy decides.
pub trait PlacementAuthorityPort: Send + Sync + 'static {
    type Error: Error + Send + Sync + 'static;

    /// Acquire or supersede a single-writer [`PlacementGrant`] for `request.scope`.
    fn acquire(
        &self,
        request: GrantAcquisition,
    ) -> impl Future<Output = Result<PlacementGrant, PlacementPortError<Self::Error>>> + Send + '_;

    /// Renew an already-held [`PlacementClaim`] for `request.term` authority-clock ticks.
    fn renew(
        &self,
        request: GrantRenewal,
    ) -> impl Future<Output = Result<PlacementGrant, PlacementPortError<Self::Error>>> + Send + '_;

    /// Voluntarily relinquish an exact held [`PlacementClaim`], returning the released epoch.
    fn release<'a>(
        &'a self,
        claim: &'a PlacementClaim,
    ) -> impl Future<Output = Result<OwnershipEpoch, PlacementPortError<Self::Error>>> + Send + 'a;

    /// Observe the authoritative current placement state for `scope`.
    fn observe<'a>(
        &'a self,
        scope: &'a PlacementScope,
    ) -> impl Future<Output = Result<PlacementRead, PlacementPortError<Self::Error>>> + Send + 'a;
}

/// Monotonic authority-clock reader for non-blocking local expiry and storm checks.
pub trait AuthorityClock: Send + Sync + 'static {
    /// Sample the current monotonic authority timestamp.
    fn now(&self) -> AuthorityTime;
}

impl<Authority: PlacementAuthorityPort> PlacementAuthorityPort for Arc<Authority> {
    type Error = Authority::Error;

    fn acquire(
        &self,
        request: GrantAcquisition,
    ) -> impl Future<Output = Result<PlacementGrant, PlacementPortError<Self::Error>>> + Send + '_
    {
        (**self).acquire(request)
    }

    fn renew(
        &self,
        request: GrantRenewal,
    ) -> impl Future<Output = Result<PlacementGrant, PlacementPortError<Self::Error>>> + Send + '_
    {
        (**self).renew(request)
    }

    fn release<'a>(
        &'a self,
        claim: &'a PlacementClaim,
    ) -> impl Future<Output = Result<OwnershipEpoch, PlacementPortError<Self::Error>>> + Send + 'a
    {
        (**self).release(claim)
    }

    fn observe<'a>(
        &'a self,
        scope: &'a PlacementScope,
    ) -> impl Future<Output = Result<PlacementRead, PlacementPortError<Self::Error>>> + Send + 'a
    {
        (**self).observe(scope)
    }
}

impl<Clock: AuthorityClock> AuthorityClock for Arc<Clock> {
    fn now(&self) -> AuthorityTime {
        (**self).now()
    }
}

/// Unified single-node vs authoritative-cluster placement mode (`mnesis` DX pattern).
///
/// `Local` wraps a real fail-closed single-node [`InMemoryPlacementAuthority`]
/// rather than bypassing placement checks.
#[derive(Debug)]
pub enum PlacementAuthorityMode<Authority = InMemoryPlacementAuthority> {
    Local(InMemoryPlacementAuthority),
    Authoritative(Authority),
}

impl PlacementAuthorityMode<InMemoryPlacementAuthority> {
    /// Construct a fail-closed single-node placement mode for `(deployment, holder)`.
    #[must_use]
    pub fn local(deployment: DeploymentId, holder: Holder) -> Self {
        Self::Local(InMemoryPlacementAuthority::local(deployment, holder))
    }
}

impl<Authority: AuthorityClock> AuthorityClock for PlacementAuthorityMode<Authority> {
    fn now(&self) -> AuthorityTime {
        match self {
            Self::Local(local) => local.now(),
            Self::Authoritative(authority) => authority.now(),
        }
    }
}

impl<Authority: PlacementAuthorityPort> PlacementAuthorityPort
    for PlacementAuthorityMode<Authority>
{
    type Error = Authority::Error;

    async fn acquire(
        &self,
        request: GrantAcquisition,
    ) -> Result<PlacementGrant, PlacementPortError<Self::Error>> {
        match self {
            Self::Local(local) => local
                .acquire(request)
                .await
                .map_err(lift_infallible_port_error),
            Self::Authoritative(authority) => authority.acquire(request).await,
        }
    }

    async fn renew(
        &self,
        request: GrantRenewal,
    ) -> Result<PlacementGrant, PlacementPortError<Self::Error>> {
        match self {
            Self::Local(local) => local
                .renew(request)
                .await
                .map_err(lift_infallible_port_error),
            Self::Authoritative(authority) => authority.renew(request).await,
        }
    }

    async fn release(
        &self,
        claim: &PlacementClaim,
    ) -> Result<OwnershipEpoch, PlacementPortError<Self::Error>> {
        match self {
            Self::Local(local) => local
                .release(claim)
                .await
                .map_err(lift_infallible_port_error),
            Self::Authoritative(authority) => authority.release(claim).await,
        }
    }

    async fn observe(
        &self,
        scope: &PlacementScope,
    ) -> Result<PlacementRead, PlacementPortError<Self::Error>> {
        match self {
            Self::Local(local) => local
                .observe(scope)
                .await
                .map_err(lift_infallible_port_error),
            Self::Authoritative(authority) => authority.observe(scope).await,
        }
    }
}

fn lift_infallible_port_error<Cause: Error + Send + Sync + 'static>(
    error: PlacementPortError<Infallible>,
) -> PlacementPortError<Cause> {
    match error {
        PlacementPortError::Membership(refusal) => PlacementPortError::Membership(refusal),
        PlacementPortError::Refused(refusal) => PlacementPortError::Refused(refusal),
        PlacementPortError::Fence(fence) => PlacementPortError::Fence(fence),
        PlacementPortError::CapacityExhausted => PlacementPortError::CapacityExhausted,
        PlacementPortError::Unavailable(impossible) | PlacementPortError::Uncertain(impossible) => {
            match impossible {}
        }
    }
}
