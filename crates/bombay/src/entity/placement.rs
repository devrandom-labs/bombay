//! Feature-unconditional Layer 2b grant-gated [`LocalEntityRuntime`] wrapper
//! enforcing `PLACE-05` (grant-gated activation), `PLACE-06` (mid-lifetime
//! delivery fencing), and `PLACE-10` (bounded absent-actor activation storms).

use core::error::Error;
use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::num::NonZeroU64;
use std::collections::BTreeMap;

use parking_lot::Mutex;

use crate::ports::placement::{
    ActiveGrantError, ActiveGrantTable, AuthorityClock, AuthorityTime, ClaimStanding,
    GrantAcquisition, GrantRenewalError, Holder, PlacementAdmissionRefusal, PlacementAuthorityPort,
    PlacementClaim, PlacementEpochFence, PlacementGrant, PlacementPortError, PlacementScope,
    ReconcileOutcome, RetirementPace, SharedStormLimiter, StormRefusal,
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
/// (`Uncertain`, `Storm`, `Membership`, `GrantMismatch`, `grant_release`) — `ADR 0001` Law 2.
pub trait PlacementActivationObserver<Id, InnerError, InnerRetirementFailure, PortError, ScopeError>:
    Send + Sync + 'static
where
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
        >,
    );
}

/// Default no-op [`PlacementActivationObserver`].
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopPlacementObserver;

impl<Id, InnerError, InnerRetirementFailure, PortError, ScopeError>
    PlacementActivationObserver<Id, InnerError, InnerRetirementFailure, PortError, ScopeError>
    for NoopPlacementObserver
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

/// Exact activation failure conserving storm, scope, placement (`Uncertain`),
/// post-hydration expiry (including typed `Inner::RetirementFailure`), and inner failures.
#[must_use]
pub enum GrantGatedActivationError<InnerError, InnerRetirementFailure, PortError, ScopeError>
where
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
    GrantExpiredDuringActivation {
        grant: Box<PlacementGrant>,
        observed_now: AuthorityTime,
        retirement_failure: Option<InnerRetirementFailure>,
    },
    PromotionFailed {
        error: ActiveGrantError,
        cleanup_failure:
            Option<Box<GrantGatedRetirementFailure<InnerRetirementFailure, PortError>>>,
    },
    Inner {
        error: InnerError,
        grant_release: Option<PlacementPortError<PortError>>,
    },
}

impl<InnerError, InnerRetirementFailure, PortError, ScopeError> fmt::Debug
    for GrantGatedActivationError<InnerError, InnerRetirementFailure, PortError, ScopeError>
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
                cleanup_failure,
            } => formatter
                .debug_struct("PromotionFailed")
                .field("error", error)
                .field("has_cleanup_failure", &cleanup_failure.is_some())
                .finish(),
            Self::Inner { grant_release, .. } => formatter
                .debug_struct("Inner")
                .field("error_type", &core::any::type_name::<InnerError>())
                .field("grant_release", grant_release)
                .finish(),
        }
    }
}

impl<InnerError, InnerRetirementFailure, PortError, ScopeError> fmt::Display
    for GrantGatedActivationError<InnerError, InnerRetirementFailure, PortError, ScopeError>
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
            Self::GrantExpiredDuringActivation { observed_now, .. } => write!(
                formatter,
                "placement grant expired during activation at {observed_now:?}"
            ),
            Self::PromotionFailed {
                error,
                cleanup_failure,
            } => match cleanup_failure {
                Some(_) => write!(
                    formatter,
                    "active grant promotion failed ({error}) and rollback cleanup failed"
                ),
                None => write!(formatter, "active grant promotion failed: {error}"),
            },
            Self::Inner { grant_release, .. } => match grant_release {
                Some(release) => write!(
                    formatter,
                    "inner entity activation failed and grant release failed: {release}"
                ),
                None => formatter.write_str("inner entity activation failed"),
            },
        }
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
> {
    inner: Inner,
    authority: Authority,
    resolver: Resolver,
    active_grants: ActiveGrantTable,
    clock: Clock,
    storm: SharedStormLimiter,
    observer: Observer,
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
            promoted: Mutex::new(BTreeMap::new()),
        }
    }
}

impl<Id, Inner, Authority, Resolver, Clock, Observer>
    GrantGatedEntityRuntime<Id, Inner, Authority, Resolver, Clock, Observer>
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
    ) -> GrantGatedEntityRuntime<Id, Inner, Authority, Resolver, Clock, NextObserver> {
        GrantGatedEntityRuntime {
            inner: self.inner,
            authority: self.authority,
            resolver: self.resolver,
            active_grants: self.active_grants,
            clock: self.clock,
            storm: self.storm,
            observer,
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
        claim: &PlacementClaim,
    ) -> Option<Box<GrantGatedRetirementFailure<Inner::RetirementFailure, Authority::Error>>>
    where
        Id: Clone + Send + Sync + 'static,
        Command: Send + 'static,
        Inner: LocalEntityRuntime<Id, Command>,
        Authority: PlacementAuthorityPort,
    {
        let inner_retire = self
            .inner
            .retire(entity_id, activation_id, lease, forced_retirement_mode())
            .await;
        let release_result = match self.authority.release(claim).await {
            Ok(_) => Ok(()),
            Err(err) if err.is_relinquished() => Ok(()),
            Err(err) => Err(err),
        };
        match (inner_retire, release_result) {
            (Ok(()), Ok(())) => None,
            (Err(inner), Ok(())) => Some(Box::new(GrantGatedRetirementFailure::Inner(inner))),
            (Ok(()), Err(release)) => Some(Box::new(GrantGatedRetirementFailure::Release(release))),
            (Err(inner), Err(release)) => Some(Box::new(GrantGatedRetirementFailure::Both {
                inner,
                release,
            })),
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

    fn validate_acquired_grant<InnerError, InnerRetirementFailure, PortError, ScopeError>(
        &self,
        expected_scope: PlacementScope,
        expected_holder: Holder,
        grant: PlacementGrant,
    ) -> Result<
        PlacementGrant,
        GrantGatedActivationError<InnerError, InnerRetirementFailure, PortError, ScopeError>,
    >
    where
        PortError: Error + Send + Sync + 'static,
        Clock: AuthorityClock,
    {
        if grant.claim().scope != expected_scope || grant.claim().holder != expected_holder {
            return Err(GrantGatedActivationError::GrantMismatch {
                expected_scope: Box::new(expected_scope),
                expected_holder: Box::new(expected_holder),
                observed: Box::new(grant),
            });
        }
        if let Err(err) = self.active_grants.check_installable(&grant) {
            return Err(GrantGatedActivationError::ActiveGrant(err));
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
}

fn forced_retirement_mode() -> RetirementMode {
    RetirementMode::Forced(DrainFailure {
        stage: DrainStage::Retirement,
        outstanding_reservations: 0,
    })
}

impl<Id, Command, Inner, Authority, Resolver, Clock, Observer> LocalEntityRuntime<Id, Command>
    for GrantGatedEntityRuntime<Id, Inner, Authority, Resolver, Clock, Observer>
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
        >,
{
    type Origin = Inner::Origin;
    type Endpoint = GrantGatedEndpoint<Inner::Endpoint>;
    type Lease = GrantGatedLease<Inner::Lease>;
    type ActivationError = GrantGatedActivationError<
        Inner::ActivationError,
        Inner::RetirementFailure,
        Authority::Error,
        Resolver::Error,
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
        let expected_scope = acquisition.scope.clone();
        let lease_term = acquisition.policy.family.lease_term;
        let storm_reservation = self
            .storm
            .try_reserve(expected_scope.clone(), self.clock.now())
            .map_err(GrantGatedActivationError::Storm)?;
        let reserved_slot = match self.active_grants.reserve_scope(expected_scope.clone()) {
            Ok(slot) => slot,
            Err(err) => {
                storm_reservation.commit_refused(self.clock.now());
                return Err(GrantGatedActivationError::ActiveGrant(err));
            }
        };
        let grant = match self.authority.acquire(acquisition).await {
            Ok(grant) => grant,
            Err(err) => {
                drop(reserved_slot);
                storm_reservation.commit_refused(self.clock.now());
                return Err(GrantGatedActivationError::Placement(err));
            }
        };
        let grant = match self.validate_acquired_grant(expected_scope, local_holder, grant) {
            Ok(grant) => grant,
            Err(err) => {
                drop(reserved_slot);
                storm_reservation.commit_refused(self.clock.now());
                return Err(err);
            }
        };
        let activated = match self.inner.activate(entity_id.clone(), activation_id).await {
            Ok(activated) => activated,
            Err(error) => {
                let grant_release = self.authority.release(grant.claim()).await.err();
                drop(reserved_slot);
                storm_reservation.commit_refused(self.clock.now());
                return Err(GrantGatedActivationError::Inner {
                    error,
                    grant_release,
                });
            }
        };
        let observed_now = self.clock.now();
        if observed_now >= grant.expires_at() {
            let retirement_failure = self
                .inner
                .retire(
                    &entity_id,
                    activation_id,
                    activated.lease,
                    forced_retirement_mode(),
                )
                .await
                .err();
            drop(reserved_slot);
            storm_reservation.commit_refused(observed_now);
            return Err(GrantGatedActivationError::GrantExpiredDuringActivation {
                grant: Box::new(grant),
                observed_now,
                retirement_failure,
            });
        }
        if let Err(promotion_err) = reserved_slot.promote_live(grant.clone()) {
            let cleanup_failure = self
                .rollback_failed_promotion(
                    &entity_id,
                    activation_id,
                    activated.lease,
                    grant.claim(),
                )
                .await;
            let error = promotion_err.release_reservation();
            storm_reservation.commit_refused(self.clock.now());
            return Err(GrantGatedActivationError::PromotionFailed {
                error,
                cleanup_failure,
            });
        }
        storm_reservation.commit_acquired();
        Ok(self.record_promoted(
            PromotedActivation {
                entity_id,
                activation: activation_id,
                claim: grant.claim().clone(),
                lease_term,
            },
            grant,
            activated,
        ))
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

impl<Id, Command, Inner, Authority, Resolver, Clock, Observer>
    EntityRuntime<
        Id,
        Command,
        GrantGatedEntityRuntime<Id, Inner, Authority, Resolver, Clock, Observer>,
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
        >,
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
