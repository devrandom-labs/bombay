//! Feature-unconditional Layer 2b grant-gated [`LocalEntityRuntime`] wrapper
//! enforcing `PLACE-05` (grant-gated activation), `PLACE-06` (mid-lifetime
//! delivery fencing), and `PLACE-10` (bounded absent-actor activation storms).

use core::convert::Infallible;
use core::error::Error;
use core::fmt;
use core::future::{Future, ready};
use core::hash::Hash;
use core::num::NonZeroU64;
use std::collections::BTreeMap;

use parking_lot::Mutex;

use crate::domain::placement::{AcquireIntent, BoundPrior, VolatileLossPolicy, VolatilePrior};
use crate::ports::placement::{
    ActiveGrantError, ActiveGrantTable, AuthorityClock, AuthorityTime, ClaimStanding, Durability,
    GrantAcquisition, GrantAcquisitionMode, GrantRenewalError, Holder, OwnershipEpoch,
    PlacementAdmissionRefusal, PlacementAuthorityPort, PlacementClaim, PlacementEpochFence,
    PlacementGrant, PlacementPortError, PlacementScope, PriorIdentity, PriorRefusal,
    ReconcileOutcome, ReservedScopeSlot, RetirementPace, SharedStormLimiter, StormRefusal,
    VolatileLoss, VolatileRefusal,
};

use super::{
    Activated, ActivationId, DrainFailure, DrainStage, EntityId, EntityRuntime, FenceFailure,
    LocalEntityRuntime, RetirementMode, Revocation,
};

/// Resolves a logical [`EntityId`] to the exact [`GrantAcquisition`] required to activate it.
pub trait PlacementScopeResolver<Id>: Send + Sync + 'static {
    type Error: Error + Send + Sync + 'static;

    /// Construct the acquisition request for `entity_id`.
    ///
    /// # Errors
    /// Returns the resolver's typed error if `entity_id` cannot be mapped to a placement scope.
    fn resolve(&self, entity_id: &EntityId<Id>) -> Result<GrantAcquisition, Self::Error>;
}

/// Narrow typed observer so `activation_failed` never erases non-`Inner` errors
/// (`Uncertain`, `Storm`, `Membership`, `GrantMismatch`, a retained or unreleased grant) — `ADR 0001` Law 2.
pub trait PlacementActivationObserver<
    Id,
    InnerError,
    InnerRetirementFailure,
    PortError,
    ScopeError,
    RecoveryError = Infallible,
>: Send + Sync + 'static where
    PortError: Error + Send + Sync + 'static,
{
    /// Observe the complete activation failure before any `Inner` variant is forwarded.
    fn activation_failed(
        &self,
        entity_id: &EntityId<Id>,
        activation_id: ActivationId,
        error: &GrantGatedActivationError<
            InnerError,
            InnerRetirementFailure,
            PortError,
            ScopeError,
            RecoveryError,
        >,
    );

    /// Observe a volatile failover the selected policy accepted (`FAIL-04`), once per accepted
    /// attempt and before [`VolatileStateSource::rebuild`] and hydration; an attempt whose rebuild
    /// or hydration then fails has still reported it.
    fn volatile_failover(
        &self,
        _entity_id: &EntityId<Id>,
        _activation_id: ActivationId,
        _loss: &VolatileLoss,
    ) {
    }
}

/// Default no-op [`PlacementActivationObserver`].
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopPlacementObserver;

impl<Id, InnerError, InnerRetirementFailure, PortError, ScopeError, RecoveryError>
    PlacementActivationObserver<
        Id,
        InnerError,
        InnerRetirementFailure,
        PortError,
        ScopeError,
        RecoveryError,
    > for NoopPlacementObserver
where
    PortError: Error + Send + Sync + 'static,
{
    fn activation_failed(
        &self,
        _entity_id: &EntityId<Id>,
        _activation_id: ActivationId,
        _error: &GrantGatedActivationError<
            InnerError,
            InnerRetirementFailure,
            PortError,
            ScopeError,
            RecoveryError,
        >,
    ) {
    }
}

/// Exact grant-fenced delivery capability checked synchronously on every `deliver()` (`PLACE-06`).
#[derive(Clone)]
pub struct GrantGatedEndpoint<InnerEndpoint> {
    inner: InnerEndpoint,
    claim: PlacementClaim,
}

impl<InnerEndpoint> GrantGatedEndpoint<InnerEndpoint> {
    /// Borrow the wrapped inner delivery capability.
    #[must_use]
    pub const fn inner(&self) -> &InnerEndpoint {
        &self.inner
    }

    /// Borrow the exact [`PlacementClaim`] fencing every delivery on this endpoint.
    #[must_use]
    pub const fn claim(&self) -> &PlacementClaim {
        &self.claim
    }
}

impl<InnerEndpoint: fmt::Debug> fmt::Debug for GrantGatedEndpoint<InnerEndpoint> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GrantGatedEndpoint")
            .field("inner", &self.inner)
            .field("claim", &self.claim)
            .finish()
    }
}

/// Exact lease held by an active grant-gated entity activation.
pub struct GrantGatedLease<InnerLease> {
    inner: InnerLease,
    grant: PlacementGrant,
}

impl<InnerLease> GrantGatedLease<InnerLease> {
    /// Borrow the [`PlacementGrant`] held by this entity activation.
    #[must_use]
    pub const fn grant(&self) -> &PlacementGrant {
        &self.grant
    }
}

impl<InnerLease: fmt::Debug> fmt::Debug for GrantGatedLease<InnerLease> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GrantGatedLease")
            .field("inner", &self.inner)
            .field("grant", &self.grant)
            .finish()
    }
}

/// What happened to an issued grant when activation failed after `acquire` (`ADR 0001` Law 2).
#[must_use]
#[derive(Debug)]
pub enum GrantDisposition<PortError>
where
    PortError: Error + Send + Sync + 'static,
{
    /// The authority confirmed the release.
    Released,
    /// The release failed, a relinquished refusal included: a refused `Expired` release
    /// leaves a lapsed lease on the row, which is not vacant.
    ReleaseFailed(PlacementPortError<PortError>),
    /// Kept live: on the volatile failover path, and at a volatile `GrantNotInstallable` exit
    /// (a proven-fresh bind included). The scope stays blocked until the grant's `expires_at`.
    Retained(Box<PlacementGrant>),
}

impl<PortError> GrantDisposition<PortError>
where
    PortError: Error + Send + Sync + 'static,
{
    fn from_release(result: Result<OwnershipEpoch, PlacementPortError<PortError>>) -> Self {
        result.map_or_else(Self::ReleaseFailed, |_| Self::Released)
    }
}

/// Exact activation failure conserving storm, scope, placement (`Uncertain`),
/// post-hydration expiry (including typed `Inner::RetirementFailure`), volatile failover,
/// and inner failures, with the disposition of every issued grant.
#[must_use]
pub enum GrantGatedActivationError<
    InnerError,
    InnerRetirementFailure,
    PortError,
    ScopeError,
    RecoveryError = Infallible,
> where
    PortError: Error + Send + Sync + 'static,
{
    Scope(ScopeError),
    Storm(StormRefusal),
    ActiveGrant(ActiveGrantError),
    Placement(PlacementPortError<PortError>),
    GrantMismatch {
        expected_scope: Box<PlacementScope>,
        expected_holder: Box<Holder>,
        observed: Box<PlacementGrant>,
    },
    /// The issued grant cannot be installed in the local table.
    GrantNotInstallable {
        error: ActiveGrantError,
        grant: GrantDisposition<PortError>,
    },
    GrantExpiredDuringActivation {
        grant: Box<PlacementGrant>,
        observed_now: AuthorityTime,
        retirement_failure: Option<InnerRetirementFailure>,
    },
    PromotionFailed {
        error: ActiveGrantError,
        retirement_failure: Option<InnerRetirementFailure>,
        grant: GrantDisposition<PortError>,
    },
    Inner {
        error: InnerError,
        grant: GrantDisposition<PortError>,
    },
    /// The pre-acquire read refused a volatile activation; nothing was acquired.
    Prior(PriorRefusal),
    /// A volatile failover with no selected [`VolatileFailover`]: `None` before `acquire`,
    /// `Some` for the unreleased grant after it.
    VolatileFailoverUnselected {
        prior: Box<PriorIdentity>,
        grant: Option<Box<PlacementGrant>>,
    },
    /// The selected policy refused the failover; the issued grant stays unreleased.
    VolatileRefused {
        refusal: VolatileRefusal,
        prior: Box<PriorIdentity>,
        grant: Box<PlacementGrant>,
    },
    /// [`VolatileFailover::unrecoverable`] refused the failover: `None` before `acquire`,
    /// `Some` for the unreleased grant after it.
    Unrecoverable {
        prior: Box<PriorIdentity>,
        grant: Option<Box<PlacementGrant>>,
    },
    /// The failover's second read failed; the issued grant stays unreleased.
    FailoverRead {
        prior: Box<PriorIdentity>,
        grant: Box<PlacementGrant>,
        error: PlacementPortError<PortError>,
    },
    /// [`VolatileStateSource::rebuild`] failed for an accepted failover; the issued grant stays
    /// unreleased and nothing hydrated.
    Recovery {
        prior: Box<PriorIdentity>,
        grant: Box<PlacementGrant>,
        error: RecoveryError,
    },
}

impl<InnerError, InnerRetirementFailure, PortError, ScopeError, RecoveryError> fmt::Debug
    for GrantGatedActivationError<
        InnerError,
        InnerRetirementFailure,
        PortError,
        ScopeError,
        RecoveryError,
    >
where
    PortError: Error + Send + Sync + 'static,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Scope(_) => formatter
                .debug_tuple("Scope")
                .field(&core::any::type_name::<ScopeError>())
                .finish(),
            Self::Storm(refusal) => formatter.debug_tuple("Storm").field(refusal).finish(),
            Self::ActiveGrant(err) => formatter.debug_tuple("ActiveGrant").field(err).finish(),
            Self::Placement(err) => formatter.debug_tuple("Placement").field(err).finish(),
            Self::GrantMismatch {
                expected_scope,
                expected_holder,
                observed,
            } => formatter
                .debug_struct("GrantMismatch")
                .field("expected_scope", expected_scope)
                .field("expected_holder", expected_holder)
                .field("observed", observed)
                .finish(),
            Self::GrantNotInstallable { error, grant } => formatter
                .debug_struct("GrantNotInstallable")
                .field("error", error)
                .field("grant", grant)
                .finish(),
            Self::GrantExpiredDuringActivation {
                grant,
                observed_now,
                retirement_failure,
            } => formatter
                .debug_struct("GrantExpiredDuringActivation")
                .field("grant", grant)
                .field("observed_now", observed_now)
                .field("has_retirement_failure", &retirement_failure.is_some())
                .finish(),
            Self::PromotionFailed {
                error,
                retirement_failure,
                grant,
            } => formatter
                .debug_struct("PromotionFailed")
                .field("error", error)
                .field("has_retirement_failure", &retirement_failure.is_some())
                .field("grant", grant)
                .finish(),
            Self::Inner { grant, .. } => formatter
                .debug_struct("Inner")
                .field("error_type", &core::any::type_name::<InnerError>())
                .field("grant", grant)
                .finish(),
            Self::Prior(refusal) => formatter.debug_tuple("Prior").field(refusal).finish(),
            Self::VolatileFailoverUnselected { prior, grant } => formatter
                .debug_struct("VolatileFailoverUnselected")
                .field("prior", prior)
                .field("grant", grant)
                .finish(),
            Self::VolatileRefused {
                refusal,
                prior,
                grant,
            } => formatter
                .debug_struct("VolatileRefused")
                .field("refusal", refusal)
                .field("prior", prior)
                .field("grant", grant)
                .finish(),
            Self::Unrecoverable { prior, grant } => formatter
                .debug_struct("Unrecoverable")
                .field("prior", prior)
                .field("grant", grant)
                .finish(),
            Self::FailoverRead {
                prior,
                grant,
                error,
            } => formatter
                .debug_struct("FailoverRead")
                .field("prior", prior)
                .field("grant", grant)
                .field("error", error)
                .finish(),
            Self::Recovery { prior, grant, .. } => formatter
                .debug_struct("Recovery")
                .field("prior", prior)
                .field("grant", grant)
                .field("error_type", &core::any::type_name::<RecoveryError>())
                .finish(),
        }
    }
}

impl<InnerError, InnerRetirementFailure, PortError, ScopeError, RecoveryError> fmt::Display
    for GrantGatedActivationError<
        InnerError,
        InnerRetirementFailure,
        PortError,
        ScopeError,
        RecoveryError,
    >
where
    PortError: Error + Send + Sync + 'static,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Scope(_) => formatter.write_str("placement scope resolution failed"),
            Self::Storm(refusal) => {
                write!(formatter, "activation shed by storm limiter: {refusal:?}")
            }
            Self::ActiveGrant(err) => {
                write!(formatter, "active grant table refused activation: {err}")
            }
            Self::Placement(err) => {
                write!(formatter, "placement authority refused activation: {err}")
            }
            Self::GrantMismatch { .. } => formatter
                .write_str("placement authority returned a grant for a mismatched scope or holder"),
            Self::GrantNotInstallable { error, grant } => write!(
                formatter,
                "issued placement grant is not installable ({error}); {}",
                DispositionText(grant)
            ),
            Self::GrantExpiredDuringActivation { observed_now, .. } => write!(
                formatter,
                "placement grant expired during activation at {observed_now:?}"
            ),
            Self::PromotionFailed {
                error,
                retirement_failure,
                grant,
            } => write!(
                formatter,
                "active grant promotion failed ({error}){}; {}",
                if retirement_failure.is_some() {
                    " and inner retirement failed"
                } else {
                    ""
                },
                DispositionText(grant)
            ),
            Self::Inner { grant, .. } => write!(
                formatter,
                "inner entity activation failed; {}",
                DispositionText(grant)
            ),
            Self::Prior(refusal) => write!(
                formatter,
                "volatile prior refused activation: {}",
                PriorRefusalText(refusal)
            ),
            Self::VolatileFailoverUnselected { grant, .. } => write!(
                formatter,
                "volatile failover needs a selected policy{}",
                RetainedText(grant.as_deref())
            ),
            Self::VolatileRefused { refusal, .. } => write!(
                formatter,
                "volatile failover policy refused ({}); the issued grant is retained",
                VolatileRefusalText(*refusal)
            ),
            Self::Unrecoverable { grant, .. } => write!(
                formatter,
                "volatile state is unrecoverable under the selected policy{}",
                RetainedText(grant.as_deref())
            ),
            Self::FailoverRead { error, .. } => write!(
                formatter,
                "volatile failover read failed ({error}); the issued grant is retained"
            ),
            Self::Recovery { .. } => formatter
                .write_str("volatile state recovery source failed; the issued grant is retained"),
        }
    }
}

struct DispositionText<'grant, PortError>(&'grant GrantDisposition<PortError>)
where
    PortError: Error + Send + Sync + 'static;

impl<PortError> fmt::Display for DispositionText<'_, PortError>
where
    PortError: Error + Send + Sync + 'static,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            GrantDisposition::Released => formatter.write_str("the grant was released"),
            GrantDisposition::ReleaseFailed(err) => {
                write!(formatter, "the grant release failed: {err}")
            }
            GrantDisposition::Retained(_) => formatter.write_str("the grant is retained"),
        }
    }
}

struct PriorRefusalText<'refusal>(&'refusal PriorRefusal);

impl fmt::Display for PriorRefusalText<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            PriorRefusal::Unavailable => formatter.write_str("the authority row is unavailable"),
            PriorRefusal::WrongScope => {
                formatter.write_str("the authority row is for another scope")
            }
            PriorRefusal::Occupied { lease, expires_at } => write!(
                formatter,
                "a live lease at epoch {:?} holds the scope until {expires_at:?}",
                lease.epoch
            ),
        }
    }
}

struct VolatileRefusalText(VolatileRefusal);

impl fmt::Display for VolatileRefusalText {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            VolatileRefusal::WrongScope => formatter.write_str("the prior is for another scope"),
            VolatileRefusal::SameHolder => formatter.write_str("the prior holder is this host"),
            VolatileRefusal::AuthorityConflict => {
                formatter.write_str("the authority history conflicts")
            }
            VolatileRefusal::PriorLeaseUnresolved => {
                formatter.write_str("the prior lease is not proven lost")
            }
            VolatileRefusal::ReplacementEpoch => formatter.write_str(
                "the authority row no longer permits the replacement grant \
                     (superseded, lapsed, or out of sequence)",
            ),
            VolatileRefusal::ReplacementFence(fence) => {
                write!(formatter, "the replacement grant is fenced: {fence:?}")
            }
            VolatileRefusal::WrongLossEvidence => {
                formatter.write_str("the loss evidence names another claim")
            }
        }
    }
}

struct RetainedText<'grant>(Option<&'grant PlacementGrant>);

impl fmt::Display for RetainedText<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.map_or(Ok(()), |grant| {
            write!(
                formatter,
                "; the issued grant at epoch {:?} is retained",
                grant.claim().epoch
            )
        })
    }
}

/// Exact retirement failure conserving inner retirement failure and non-relinquished grant release errors.
#[must_use]
#[derive(Debug)]
pub enum GrantGatedRetirementFailure<InnerFailure, PortError>
where
    PortError: Error + Send + Sync + 'static,
{
    Inner(InnerFailure),
    Release(PlacementPortError<PortError>),
    Both {
        inner: InnerFailure,
        release: PlacementPortError<PortError>,
    },
}

/// Volatile failover selection (`FAIL-04`: "the product clearly chooses reinitialization,
/// application recovery or unrecoverable loss").
///
/// [`GrantGatedEntityRuntime::new`] starts unselected, which refuses every failover: no choice
/// means no silent reinitialization. A volatile replacement hydrates without a policy decision
/// only when the pre-acquire read shows the scope `Unassigned` or `Vacant(e)` and the issued grant
/// is exactly the successor of `e`; any lease on the row, live or lapsed, local or foreign, is a
/// failover. Besides a crashed or partitioned prior, these no-loss faults also leave a lease on
/// the row and so need a policy once it lapses: an `Uncertain` acquire that committed,
/// `GrantExpiredDuringActivation`, `GrantMismatch`, a failed release (`ReleaseFailed`) on any exit
/// or on retirement, and a renewal tick that stopped before passivation.
///
/// The failover path never releases its grant: a failed failover attempt keeps it, so the scope
/// is unavailable until that grant's `expires_at`, and the next attempt asks the policy again.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VolatileFailover<Source = Infallible> {
    selection: FailoverSelection<Source>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FailoverSelection<Source> {
    Unselected,
    Reinitialize,
    Unrecoverable,
    Recover(Source),
}

/// Application source that rebuilds a volatile entity's state after its prior incarnation was
/// abandoned (`FAIL-04` application recovery), selected with [`VolatileFailover::recover_from`].
pub trait VolatileStateSource<Id>: Send + Sync + 'static {
    type Error: Error + Send + Sync + 'static;

    /// Rebuild `entity_id`'s state before hydration.
    ///
    /// Runs on every failover activation attempt the policy accepts, after
    /// [`PlacementActivationObserver::volatile_failover`] and before hydration. A failed attempt
    /// keeps the grant unreleased, so the next attempt runs again with a possibly newer `loss`;
    /// implementations must therefore be idempotent per `entity_id`.
    ///
    /// # Errors
    /// Returns the source's typed error; activation then fails with
    /// [`GrantGatedActivationError::Recovery`] and nothing hydrates.
    fn rebuild(
        &self,
        entity_id: &EntityId<Id>,
        loss: &VolatileLoss,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

impl<Id> VolatileStateSource<Id> for Infallible {
    type Error = Self;

    fn rebuild(
        &self,
        _entity_id: &EntityId<Id>,
        _loss: &VolatileLoss,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        ready(Err(*self))
    }
}

impl<Source> VolatileFailover<Source> {
    /// Rebuild the replacement through `source` once the domain accepts the loss evidence.
    pub const fn recover_from(source: Source) -> Self {
        Self {
            selection: FailoverSelection::Recover(source),
        }
    }
}

impl VolatileFailover {
    /// Reinitialize the replacement from empty state once the domain accepts the loss evidence.
    pub const fn reinitialize() -> Self {
        Self {
            selection: FailoverSelection::Reinitialize,
        }
    }

    /// Refuse every failover as unrecoverable volatile loss.
    pub const fn unrecoverable() -> Self {
        Self {
            selection: FailoverSelection::Unrecoverable,
        }
    }

    const fn unselected() -> Self {
        Self {
            selection: FailoverSelection::Unselected,
        }
    }
}

/// Whether an exit after `acquire` releases the issued grant or keeps it live.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReleasePolicy {
    Release,
    Retain,
}

/// The rollback of a failed slot promotion.
struct PromotionRollback<InnerRetirementFailure, PortError>
where
    PortError: Error + Send + Sync + 'static,
{
    retirement_failure: Option<InnerRetirementFailure>,
    grant: GrantDisposition<PortError>,
}

/// Layer 2b [`LocalEntityRuntime`] wrapper enforcing [`PlacementAuthorityPort`]
/// grant acquisition before hydration (`PLACE-05`), synchronous delivery epoch
/// fencing (`PLACE-06`), and bounded absent-actor storm limits (`PLACE-10`).
pub struct GrantGatedEntityRuntime<
    Id,
    Inner,
    Authority,
    Resolver,
    Clock,
    Observer = NoopPlacementObserver,
    Source = Infallible,
> {
    inner: Inner,
    authority: Authority,
    resolver: Resolver,
    active_grants: ActiveGrantTable,
    clock: Clock,
    storm: SharedStormLimiter,
    observer: Observer,
    failover: VolatileFailover<Source>,
    promoted: Mutex<BTreeMap<PlacementScope, PromotedActivation<Id>>>,
}

/// One promoted, not-yet-retired incarnation; it never decides admission.
#[derive(Clone)]
struct PromotedActivation<Id> {
    entity_id: EntityId<Id>,
    activation: ActivationId,
    claim: PlacementClaim,
    lease_term: NonZeroU64,
}

/// Result of [`EntityRuntime::enforce_ownership`] for one placement scope (`FAIL-02`).
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OwnershipEnforcement {
    /// No promoted local activation holds the scope.
    NotHeld,
    /// The promoted activation's claim is still installed.
    Live {
        /// The promoted activation holding the scope.
        activation: ActivationId,
        /// The table's reconciliation of this tick's read.
        reconcile: ReconcileOutcome,
        /// Local admission for the claim at this tick.
        admission: Result<PlacementGrant, PlacementAdmissionRefusal>,
    },
    /// The promoted activation's claim ended; `retirement` reports the exact incarnation's retirement.
    Ended {
        /// The promoted activation whose claim ended.
        activation: ActivationId,
        /// The table's reconciliation of this tick's read.
        reconcile: ReconcileOutcome,
        /// Why the claim ended and at which pace it retires.
        standing: ClaimStanding,
        /// The outcome of retiring exactly `activation`.
        retirement: Revocation,
    },
}

impl<Id, Inner, Authority, Resolver, Clock>
    GrantGatedEntityRuntime<Id, Inner, Authority, Resolver, Clock, NoopPlacementObserver>
{
    /// Construct with standard storm bounds ([`SharedStormLimiter::standard`])
    /// and [`NoopPlacementObserver`].
    #[must_use]
    pub fn new(
        inner: Inner,
        authority: Authority,
        resolver: Resolver,
        active_grants: ActiveGrantTable,
        clock: Clock,
    ) -> Self {
        Self {
            inner,
            authority,
            resolver,
            active_grants,
            clock,
            storm: SharedStormLimiter::standard(),
            observer: NoopPlacementObserver,
            failover: VolatileFailover::unselected(),
            promoted: Mutex::new(BTreeMap::new()),
        }
    }
}

impl<Id, Inner, Authority, Resolver, Clock, Observer, Source>
    GrantGatedEntityRuntime<Id, Inner, Authority, Resolver, Clock, Observer, Source>
{
    /// Override the bounded absent-actor storm limiter (`PLACE-10`).
    #[must_use]
    pub fn with_storm_limiter(mut self, storm: SharedStormLimiter) -> Self {
        self.storm = storm;
        self
    }

    /// Attach a typed [`PlacementActivationObserver`] to receive every activation failure.
    #[must_use]
    pub fn with_observer<NextObserver>(
        self,
        observer: NextObserver,
    ) -> GrantGatedEntityRuntime<Id, Inner, Authority, Resolver, Clock, NextObserver, Source> {
        GrantGatedEntityRuntime {
            inner: self.inner,
            authority: self.authority,
            resolver: self.resolver,
            active_grants: self.active_grants,
            clock: self.clock,
            storm: self.storm,
            observer,
            failover: self.failover,
            promoted: self.promoted,
        }
    }

    /// Select how a volatile failover is handled (`FAIL-04`); unselected refuses every failover.
    #[must_use]
    pub fn with_volatile_failover<NextSource>(
        self,
        failover: VolatileFailover<NextSource>,
    ) -> GrantGatedEntityRuntime<Id, Inner, Authority, Resolver, Clock, Observer, NextSource> {
        GrantGatedEntityRuntime {
            inner: self.inner,
            authority: self.authority,
            resolver: self.resolver,
            active_grants: self.active_grants,
            clock: self.clock,
            storm: self.storm,
            observer: self.observer,
            failover,
            promoted: self.promoted,
        }
    }

    /// Borrow the local [`ActiveGrantTable`] consulted on activation, delivery, and retirement.
    #[must_use]
    pub const fn active_grants(&self) -> &ActiveGrantTable {
        &self.active_grants
    }

    async fn rollback_failed_promotion<Command>(
        &self,
        entity_id: &EntityId<Id>,
        activation_id: ActivationId,
        lease: Inner::Lease,
        grant: PlacementGrant,
        release: ReleasePolicy,
    ) -> PromotionRollback<Inner::RetirementFailure, Authority::Error>
    where
        Id: Clone + Send + Sync + 'static,
        Command: Send + 'static,
        Inner: LocalEntityRuntime<Id, Command>,
        Authority: PlacementAuthorityPort,
    {
        let retirement_failure = self
            .inner
            .retire(entity_id, activation_id, lease, forced_retirement_mode())
            .await
            .err();
        PromotionRollback {
            retirement_failure,
            grant: self.dispose(grant, release).await,
        }
    }

    async fn dispose(
        &self,
        grant: PlacementGrant,
        release: ReleasePolicy,
    ) -> GrantDisposition<Authority::Error>
    where
        Authority: PlacementAuthorityPort,
    {
        match release {
            ReleasePolicy::Release => {
                GrantDisposition::from_release(self.authority.release(grant.claim()).await)
            }
            ReleasePolicy::Retain => GrantDisposition::Retained(Box::new(grant)),
        }
    }

    fn record_promoted<InnerEndpoint, InnerLease>(
        &self,
        record: PromotedActivation<Id>,
        grant: PlacementGrant,
        activated: Activated<InnerEndpoint, InnerLease>,
    ) -> Activated<GrantGatedEndpoint<InnerEndpoint>, GrantGatedLease<InnerLease>> {
        let claim = record.claim.clone();
        drop(self.promoted.lock().insert(claim.scope.clone(), record));
        Activated {
            endpoint: GrantGatedEndpoint {
                inner: activated.endpoint,
                claim,
            },
            lease: GrantGatedLease {
                inner: activated.lease,
                grant,
            },
        }
    }

    /// Read the row before `acquire` for a volatile family; `None` for a durable one.
    async fn classify_prior<InnerError, InnerRetirementFailure, ScopeError, RecoveryError>(
        &self,
        acquisition: &GrantAcquisition,
    ) -> Result<
        Option<VolatilePrior>,
        GrantGatedActivationError<
            InnerError,
            InnerRetirementFailure,
            Authority::Error,
            ScopeError,
            RecoveryError,
        >,
    >
    where
        Authority: PlacementAuthorityPort,
    {
        if acquisition.policy.family.durability != Durability::Volatile {
            return Ok(None);
        }
        let read = self
            .authority
            .observe(&acquisition.scope)
            .await
            .map_err(GrantGatedActivationError::Placement)?;
        let intent = match &acquisition.mode {
            GrantAcquisitionMode::Acquire => AcquireIntent::Acquire,
            GrantAcquisitionMode::Supersede { expected } => AcquireIntent::Supersede(expected),
        };
        let prior = VolatilePrior::classify(&read.view(), &acquisition.scope, intent)
            .map_err(GrantGatedActivationError::Prior)?;
        if let VolatilePrior::Failover { prior: lease } = &prior {
            self.selected_policy(&PriorIdentity::Known(lease.clone()), None)?;
        }
        Ok(Some(prior))
    }

    fn selected_policy<InnerError, InnerRetirementFailure, PortError, ScopeError, RecoveryError>(
        &self,
        prior: &PriorIdentity,
        grant: Option<&PlacementGrant>,
    ) -> Result<
        VolatileLossPolicy,
        GrantGatedActivationError<
            InnerError,
            InnerRetirementFailure,
            PortError,
            ScopeError,
            RecoveryError,
        >,
    >
    where
        PortError: Error + Send + Sync + 'static,
    {
        match self.failover.selection {
            FailoverSelection::Reinitialize => Ok(VolatileLossPolicy::Reinitialize),
            FailoverSelection::Recover(_) => Ok(VolatileLossPolicy::ApplicationRecovery),
            FailoverSelection::Unselected => {
                Err(GrantGatedActivationError::VolatileFailoverUnselected {
                    prior: Box::new(prior.clone()),
                    grant: grant.cloned().map(Box::new),
                })
            }
            FailoverSelection::Unrecoverable => Err(GrantGatedActivationError::Unrecoverable {
                prior: Box::new(prior.clone()),
                grant: grant.cloned().map(Box::new),
            }),
        }
    }

    /// Decide a bound failover under the selected policy and rebuild through an application
    /// source; the issued grant is never released.
    async fn authorize_failover<InnerError, InnerRetirementFailure, ScopeError>(
        &self,
        entity_id: &EntityId<Id>,
        activation_id: ActivationId,
        prior: PriorIdentity,
        grant: PlacementGrant,
    ) -> Result<
        PlacementGrant,
        GrantGatedActivationError<
            InnerError,
            InnerRetirementFailure,
            Authority::Error,
            ScopeError,
            Source::Error,
        >,
    >
    where
        Authority: PlacementAuthorityPort,
        Clock: AuthorityClock,
        Source: VolatileStateSource<Id>,
        Observer: PlacementActivationObserver<
                Id,
                InnerError,
                InnerRetirementFailure,
                Authority::Error,
                ScopeError,
                Source::Error,
            >,
    {
        let policy = self.selected_policy(&prior, Some(&grant))?;
        let read = match self.authority.observe(&grant.claim().scope).await {
            Ok(read) => read,
            Err(error) => {
                return Err(GrantGatedActivationError::FailoverRead {
                    prior: Box::new(prior),
                    grant: Box::new(grant),
                    error,
                });
            }
        };
        let recovery = match policy.decide_prior(&prior, grant.claim(), &read.view()) {
            Ok(recovery) => recovery,
            Err(refusal) => {
                return Err(GrantGatedActivationError::VolatileRefused {
                    refusal,
                    prior: Box::new(prior),
                    grant: Box::new(grant),
                });
            }
        };
        let accepted = recovery.policy();
        let loss = VolatileLoss {
            prior,
            replacement: recovery.replacement().clone(),
            state: recovery.prior(),
        };
        self.observer
            .volatile_failover(entity_id, activation_id, &loss);
        if accepted == VolatileLossPolicy::ApplicationRecovery
            && let FailoverSelection::Recover(source) = &self.failover.selection
        {
            if let Err(error) = source.rebuild(entity_id, &loss).await {
                return Err(GrantGatedActivationError::Recovery {
                    prior: Box::new(loss.prior),
                    grant: Box::new(grant),
                    error,
                });
            }
            // `rebuild` is an unbounded application await; never hydrate under a lapsed grant.
            let observed_now = self.clock.now();
            if observed_now >= grant.expires_at() {
                return Err(GrantGatedActivationError::GrantExpiredDuringActivation {
                    grant: Box::new(grant),
                    observed_now,
                    retirement_failure: None,
                });
            }
        }
        Ok(grant)
    }

    async fn validate_acquired_grant<
        InnerError,
        InnerRetirementFailure,
        ScopeError,
        RecoveryError,
    >(
        &self,
        expected_scope: PlacementScope,
        expected_holder: Holder,
        grant: PlacementGrant,
        acquired: &AcquiredPrior,
    ) -> Result<
        PlacementGrant,
        GrantGatedActivationError<
            InnerError,
            InnerRetirementFailure,
            Authority::Error,
            ScopeError,
            RecoveryError,
        >,
    >
    where
        Authority: PlacementAuthorityPort,
        Clock: AuthorityClock,
    {
        if grant.claim().scope != expected_scope || grant.claim().holder != expected_holder {
            return Err(GrantGatedActivationError::GrantMismatch {
                expected_scope: Box::new(expected_scope),
                expected_holder: Box::new(expected_holder),
                observed: Box::new(grant),
            });
        }
        if let Err(error) = self.active_grants.check_installable(&grant) {
            return Err(GrantGatedActivationError::GrantNotInstallable {
                error,
                grant: self.dispose(grant, acquired.not_installable()).await,
            });
        }
        let pre_hydrate_now = self.clock.now();
        if pre_hydrate_now >= grant.expires_at() {
            return Err(GrantGatedActivationError::GrantExpiredDuringActivation {
                grant: Box::new(grant),
                observed_now: pre_hydrate_now,
                retirement_failure: None,
            });
        }
        Ok(grant)
    }

    async fn hydrate<Command, ScopeError, RecoveryError>(
        &self,
        record: PromotedActivation<Id>,
        grant: PlacementGrant,
        release: ReleasePolicy,
        reserved_slot: ReservedScopeSlot,
    ) -> Result<
        Activated<GrantGatedEndpoint<Inner::Endpoint>, GrantGatedLease<Inner::Lease>>,
        GrantGatedActivationError<
            Inner::ActivationError,
            Inner::RetirementFailure,
            Authority::Error,
            ScopeError,
            RecoveryError,
        >,
    >
    where
        Id: Clone + Send + Sync + 'static,
        Command: Send + 'static,
        Inner: LocalEntityRuntime<Id, Command>,
        Authority: PlacementAuthorityPort,
        Clock: AuthorityClock,
    {
        let activated = match self
            .inner
            .activate(record.entity_id.clone(), record.activation)
            .await
        {
            Ok(activated) => activated,
            Err(error) => {
                let grant = self.dispose(grant, release).await;
                drop(reserved_slot);
                return Err(GrantGatedActivationError::Inner { error, grant });
            }
        };
        let observed_now = self.clock.now();
        if observed_now >= grant.expires_at() {
            let retirement_failure = self
                .inner
                .retire(
                    &record.entity_id,
                    record.activation,
                    activated.lease,
                    forced_retirement_mode(),
                )
                .await
                .err();
            drop(reserved_slot);
            return Err(GrantGatedActivationError::GrantExpiredDuringActivation {
                grant: Box::new(grant),
                observed_now,
                retirement_failure,
            });
        }
        if let Err(promotion_err) = reserved_slot.promote_live(grant.clone()) {
            let rollback = self
                .rollback_failed_promotion(
                    &record.entity_id,
                    record.activation,
                    activated.lease,
                    grant,
                    release,
                )
                .await;
            return Err(GrantGatedActivationError::PromotionFailed {
                error: promotion_err.release_reservation(),
                retirement_failure: rollback.retirement_failure,
                grant: rollback.grant,
            });
        }
        Ok(self.record_promoted(record, grant, activated))
    }
}

/// The prior bound to the issued grant, by family durability.
enum AcquiredPrior {
    Durable,
    VolatileFresh,
    VolatileFailover(PriorIdentity),
}

impl AcquiredPrior {
    fn bind(prior: Option<VolatilePrior>, replacement: &PlacementClaim) -> Self {
        prior.map_or(Self::Durable, |prior| match prior.bind(replacement) {
            BoundPrior::Fresh => Self::VolatileFresh,
            BoundPrior::Failover(identity) => Self::VolatileFailover(identity),
        })
    }

    /// An inner activation error releases only on the durable and proven-fresh paths.
    const fn on_inner_error(&self) -> ReleasePolicy {
        match self {
            Self::Durable | Self::VolatileFresh => ReleasePolicy::Release,
            Self::VolatileFailover(_) => ReleasePolicy::Retain,
        }
    }

    /// A just-issued epoch is uninstallable only behind this host's floor; releasing a volatile
    /// grant there would let the retry read `Vacant` and hydrate with no policy.
    const fn not_installable(&self) -> ReleasePolicy {
        match self {
            Self::Durable => ReleasePolicy::Release,
            Self::VolatileFresh | Self::VolatileFailover(_) => ReleasePolicy::Retain,
        }
    }
}

fn forced_retirement_mode() -> RetirementMode {
    RetirementMode::Forced(DrainFailure {
        stage: DrainStage::Retirement,
        outstanding_reservations: 0,
    })
}

impl<Id, Command, Inner, Authority, Resolver, Clock, Observer, Source>
    LocalEntityRuntime<Id, Command>
    for GrantGatedEntityRuntime<Id, Inner, Authority, Resolver, Clock, Observer, Source>
where
    Id: Clone + Send + Sync + 'static,
    Command: Send + 'static,
    Inner: LocalEntityRuntime<Id, Command>,
    Authority: PlacementAuthorityPort,
    Resolver: PlacementScopeResolver<Id>,
    Clock: AuthorityClock,
    Observer: PlacementActivationObserver<
            Id,
            Inner::ActivationError,
            Inner::RetirementFailure,
            Authority::Error,
            Resolver::Error,
            Source::Error,
        >,
    Source: VolatileStateSource<Id>,
{
    type Origin = Inner::Origin;
    type Endpoint = GrantGatedEndpoint<Inner::Endpoint>;
    type Lease = GrantGatedLease<Inner::Lease>;
    type ActivationError = GrantGatedActivationError<
        Inner::ActivationError,
        Inner::RetirementFailure,
        Authority::Error,
        Resolver::Error,
        Source::Error,
    >;
    type Task = Inner::Task;
    type TaskFailure = Inner::TaskFailure;
    type RetirementFailure =
        GrantGatedRetirementFailure<Inner::RetirementFailure, Authority::Error>;

    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) -> Self::Task {
        self.inner.spawn(task)
    }

    fn join(task: &mut Self::Task) -> impl Future<Output = Result<(), Self::TaskFailure>> + Send {
        Inner::join(task)
    }

    async fn activate(
        &self,
        entity_id: EntityId<Id>,
        activation_id: ActivationId,
    ) -> Result<Activated<Self::Endpoint, Self::Lease>, Self::ActivationError> {
        let acquisition = self
            .resolver
            .resolve(&entity_id)
            .map_err(GrantGatedActivationError::Scope)?;
        let local_holder = self.active_grants.local_holder();
        if acquisition.candidate.holder != local_holder {
            return Err(GrantGatedActivationError::ActiveGrant(
                ActiveGrantError::WrongHolder,
            ));
        }
        let storm_reservation = self
            .storm
            .try_reserve(acquisition.scope.clone(), self.clock.now())
            .map_err(GrantGatedActivationError::Storm)?;
        let reserved_slot = match self.active_grants.reserve_scope(acquisition.scope.clone()) {
            Ok(slot) => slot,
            Err(err) => {
                storm_reservation.commit_refused(self.clock.now());
                return Err(GrantGatedActivationError::ActiveGrant(err));
            }
        };
        let admission: Result<Activated<Self::Endpoint, Self::Lease>, Self::ActivationError> =
            async {
                let expected_scope = acquisition.scope.clone();
                let lease_term = acquisition.policy.family.lease_term;
                let prior = self.classify_prior(&acquisition).await?;
                let grant = self
                    .authority
                    .acquire(acquisition)
                    .await
                    .map_err(GrantGatedActivationError::Placement)?;
                let acquired = AcquiredPrior::bind(prior, grant.claim());
                let grant = self
                    .validate_acquired_grant(expected_scope, local_holder, grant, &acquired)
                    .await?;
                let release = acquired.on_inner_error();
                let grant = match acquired {
                    AcquiredPrior::VolatileFailover(prior) => {
                        self.authorize_failover(&entity_id, activation_id, prior, grant)
                            .await?
                    }
                    AcquiredPrior::Durable | AcquiredPrior::VolatileFresh => grant,
                };
                let record = PromotedActivation {
                    entity_id: entity_id.clone(),
                    activation: activation_id,
                    claim: grant.claim().clone(),
                    lease_term,
                };
                self.hydrate(record, grant, release, reserved_slot).await
            }
            .await;
        match &admission {
            Ok(_) => storm_reservation.commit_acquired(),
            Err(_) => storm_reservation.commit_refused(self.clock.now()),
        }
        admission
    }

    fn activation_failed(
        &self,
        entity_id: EntityId<Id>,
        activation_id: ActivationId,
        error: Self::ActivationError,
    ) {
        self.observer
            .activation_failed(&entity_id, activation_id, &error);
        if let GrantGatedActivationError::Inner {
            error: inner_error, ..
        } = error
        {
            self.inner
                .activation_failed(entity_id, activation_id, inner_error);
        }
    }

    async fn deliver(
        &self,
        endpoint: Self::Endpoint,
        origin: Self::Origin,
        command: Command,
    ) -> Result<(), Command> {
        if self
            .active_grants
            .check_live(
                &endpoint.claim.scope,
                self.clock.now(),
                PlacementEpochFence::Exact(endpoint.claim.epoch),
            )
            .is_err()
        {
            return Err(command);
        }
        self.inner.deliver(endpoint.inner, origin, command).await
    }

    async fn fence(&self, endpoint: Self::Endpoint) -> Result<(), FenceFailure> {
        self.inner.fence(endpoint.inner).await
    }

    async fn retire(
        &self,
        entity_id: &EntityId<Id>,
        activation_id: ActivationId,
        lease: Self::Lease,
        retirement: RetirementMode,
    ) -> Result<(), Self::RetirementFailure> {
        // 1. Remove local grant FIRST to close admission and advertisement immediately.
        drop(self.active_grants.remove_claim(lease.grant.claim()));
        {
            let mut promoted = self.promoted.lock();
            if promoted
                .get(&lease.grant.claim().scope)
                .is_some_and(|record| record.activation == activation_id)
            {
                drop(promoted.remove(&lease.grant.claim().scope));
            }
        }
        // 2. Retire the inner actor SECOND.
        let inner_result = self
            .inner
            .retire(entity_id, activation_id, lease.inner, retirement)
            .await;
        // 3. Voluntarily release the grant THIRD.
        let release_result = match self.authority.release(lease.grant.claim()).await {
            Ok(_) => Ok(()),
            Err(err) if err.is_relinquished() => Ok(()),
            Err(err) => Err(err),
        };
        match (inner_result, release_result) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(inner), Ok(())) => Err(GrantGatedRetirementFailure::Inner(inner)),
            (Ok(()), Err(release)) => Err(GrantGatedRetirementFailure::Release(release)),
            (Err(inner), Err(release)) => Err(GrantGatedRetirementFailure::Both { inner, release }),
        }
    }
}

impl<Id, Command, Inner, Authority, Resolver, Clock, Observer, Source>
    EntityRuntime<
        Id,
        Command,
        GrantGatedEntityRuntime<Id, Inner, Authority, Resolver, Clock, Observer, Source>,
    >
where
    Id: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Inner: LocalEntityRuntime<Id, Command>,
    Authority: PlacementAuthorityPort,
    Resolver: PlacementScopeResolver<Id>,
    Clock: AuthorityClock,
    Observer: PlacementActivationObserver<
            Id,
            Inner::ActivationError,
            Inner::RetirementFailure,
            Authority::Error,
            Resolver::Error,
            Source::Error,
        >,
    Source: VolatileStateSource<Id>,
{
    /// Scopes with a promoted local activation, as a bounded snapshot for a driver tick.
    #[must_use]
    pub fn held_scopes(&self) -> Vec<PlacementScope> {
        self.runtime()
            .port()
            .promoted
            .lock()
            .keys()
            .cloned()
            .collect()
    }

    /// Renew the promoted activation's grant for `scope` by its recorded `lease_term`.
    ///
    /// # Errors
    /// Returns [`GrantRenewalError`]; a refused renewal is then retired by the next
    /// [`Self::enforce_ownership`].
    pub async fn renew_ownership(
        &self,
        scope: &PlacementScope,
    ) -> Result<PlacementGrant, GrantRenewalError<Authority::Error>> {
        let gated = self.runtime().port();
        let Some(lease_term) = gated
            .promoted
            .lock()
            .get(scope)
            .map(|record| record.lease_term)
        else {
            return Err(GrantRenewalError::NoLocalGrant);
        };
        gated
            .active_grants
            .renew_through(&gated.authority, scope, lease_term)
            .await
    }

    /// Observe `scope`, reconcile the table, and retire the promoted activation once its
    /// claim has ended: [`RetirementPace::Forced`] revokes, [`RetirementPace::Graceful`] drains.
    ///
    /// # Errors
    /// Returns the port's observation error; nothing changes in that case.
    pub async fn enforce_ownership(
        &self,
        scope: &PlacementScope,
    ) -> Result<OwnershipEnforcement, PlacementPortError<Authority::Error>> {
        let runtime = self.runtime();
        let gated = runtime.port();
        let Some(record) = gated.promoted.lock().get(scope).cloned() else {
            return Ok(OwnershipEnforcement::NotHeld);
        };
        let read = gated.authority.observe(scope).await?;
        let reconcile = gated.active_grants.reconcile_read(scope, &read);
        match gated
            .active_grants
            .standing(&record.claim, &read, gated.clock.now())
        {
            ClaimStanding::Live { admission } => Ok(OwnershipEnforcement::Live {
                activation: record.activation,
                reconcile,
                admission,
            }),
            standing @ ClaimStanding::Ended { pace, .. } => {
                let retirement = match pace {
                    RetirementPace::Forced => {
                        runtime.revoke_activation(&record.entity_id, record.activation)
                    }
                    RetirementPace::Graceful => {
                        runtime.drain_activation(&record.entity_id, record.activation)
                    }
                };
                Ok(OwnershipEnforcement::Ended {
                    activation: record.activation,
                    reconcile,
                    standing,
                    retirement,
                })
            }
        }
    }
}
