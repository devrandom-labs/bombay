//! Portable placement conformance, defect-inversion matrix, static boundary
//! trait assertions, `proptest` FSM invariants, and optional durable `PLACE-07`
//! verification (`#483` Step 1).
#![cfg(feature = "conformance")]

use core::convert::Infallible;
use core::future::{Future, ready};
use core::num::{NonZeroU64, NonZeroUsize};
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bombay::entity::{
    Activated, ActivationId, EntityId, FenceFailure, GrantDisposition, GrantGatedActivationError,
    GrantGatedEndpoint, GrantGatedEntityRuntime, GrantGatedLease, GrantGatedRetirementFailure,
    LocalEntityRuntime, NoopPlacementObserver, PlacementScopeResolver, RetirementMode,
    VolatileFailover,
};
use bombay::placement::{
    ActiveGrantConfig, ActiveGrantError, ActiveGrantTable, AuthorityClockError,
    DurableAssignmentConfig, InMemoryPlacementAuthority, InMemoryPlacementConfig,
    PlacementAuthorityMode, ReconcileOutcome, ReservedScopeSlot, SharedStormLimiter,
    SlotPromotionError, StaticMembership, StormReservation,
};
use bombay::ports::identity::{ActorName, PrincipalAid};
use bombay::ports::placement::{
    Affinity, AuthorityClock, AuthorityTime, DeploymentId, Durability, FamilyPolicy,
    GrantAcquisition, GrantAcquisitionMode, GrantRenewal, Holder, Lease, MemberEligibility,
    MembershipCapacityError, MembershipConfig, MembershipPolicy, MembershipRefusal, NodeAid,
    OwnedCandidate, OwnedEligibilityRefusal, OwnedPlacementPolicy, OwnedPlacementRefusal,
    Ownership, OwnershipEpoch, PlacementAdmissionRefusal, PlacementAuthorityPort, PlacementClaim,
    PlacementEpochFence, PlacementGrant, PlacementMode, PlacementPortError, PlacementRead,
    PlacementReadError, PlacementRow, PlacementScope, PlacementStormConfig, PlacementStormLimiter,
    ProtocolName, ReplicationMode, Resources, RuntimeSessionId, ScopedActorId, SourceFreeze,
    StormRefusal, TenantId, VolatileLoss, VolatileState,
};
use bombay::testing::conformance::placement::{
    FaultyPlacementAuthority, PlacementConformanceFailure, PlacementConformanceReport,
    PlacementFaultError, PlacementFaultMode, PlacementFixture, PlacementLaw,
    ReferencePlacementAuthority, ReferencePlacementConfig, ReferencePlacementFixture,
    ReferencePlacementFixtureError, run_placement_conformance, run_placement_law,
};
use parking_lot::Mutex;
use proptest::prelude::*;

#[cfg(feature = "durable")]
use bombay::durable::placement::{AssignmentRequest, Assignments, InMemoryAssignmentError};
#[cfg(feature = "durable")]
use bombay::testing::conformance::placement::run_placement_durable_handoff_law;
#[cfg(feature = "durable")]
use bombay_durable_drivers::memory::InMemoryStore;

const NODE_A: &str = "EG5vZGUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_B: &str = "EC5vZGViAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_C: &str = "ED5vZGVjAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CONTROLLER: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn nz64(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).expect("positive constant")
}

fn nzu(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("positive constant")
}

fn dep(name: &str) -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from(name)).expect("valid deployment")
}

fn tenant(name: &str) -> TenantId {
    TenantId::try_from(Box::<str>::from(name)).expect("valid tenant")
}

fn proto(name: &str) -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from(name)).expect("valid protocol")
}

fn node(aid: &str) -> NodeAid {
    aid.parse().expect("valid node AID")
}

fn controller() -> PrincipalAid {
    CONTROLLER.parse().expect("valid controller AID")
}

fn holder(aid: &str, session: &str) -> Holder {
    Holder {
        node: node(aid),
        runtime: RuntimeSessionId::try_from(Box::<str>::from(session)).expect("valid session"),
    }
}

fn scope(deployment: &DeploymentId, name: &str) -> PlacementScope {
    PlacementScope {
        deployment: deployment.clone(),
        tenant: tenant("t"),
        actor: ScopedActorId {
            controller: controller(),
            name: ActorName::try_from(Box::<str>::from(name)).expect("valid actor name"),
        },
    }
}

fn acquisition(
    scope: PlacementScope,
    holder: Holder,
    protocol: ProtocolName,
    lease_term: u64,
    mode: GrantAcquisitionMode,
) -> GrantAcquisition {
    let resources = Resources {
        cpu_millis: 10,
        memory_bytes: 1_024,
    };
    GrantAcquisition {
        scope,
        mode,
        policy: OwnedPlacementPolicy {
            mode: PlacementMode::Automatic,
            family: FamilyPolicy {
                protocol: protocol.clone(),
                durability: Durability::Durable,
                resources,
                lease_term: nz64(lease_term),
                replication: ReplicationMode::SingleWriter,
            },
            affinity: Affinity::default(),
        },
        candidate: OwnedCandidate {
            holder,
            protocols: BTreeSet::from([protocol]),
            durability: Durability::Durable,
            available: resources,
            occupants: BTreeMap::new(),
        },
    }
}

// =============================================================================
// Static Send + Sync + Unpin + 'static Boundary Assertions
// =============================================================================

fn assert_boundary_traits<T: Send + Sync + Unpin + 'static>() {}

#[test]
fn public_placement_boundary_types_are_send_sync_unpin_static() {
    assert_boundary_traits::<MembershipRefusal>();
    assert_boundary_traits::<MemberEligibility>();
    assert_boundary_traits::<MembershipConfig>();
    assert_boundary_traits::<MembershipCapacityError>();
    assert_boundary_traits::<StaticMembership>();
    assert_boundary_traits::<PlacementRow>();
    assert_boundary_traits::<PlacementReadError>();
    assert_boundary_traits::<SourceFreeze>();
    assert_boundary_traits::<PlacementEpochFence>();
    assert_boundary_traits::<PlacementAdmissionRefusal>();
    assert_boundary_traits::<PlacementRead>();
    assert_boundary_traits::<OwnedPlacementPolicy>();
    assert_boundary_traits::<OwnedCandidate>();
    assert_boundary_traits::<OwnedEligibilityRefusal>();
    assert_boundary_traits::<OwnedPlacementRefusal>();
    assert_boundary_traits::<GrantAcquisitionMode>();
    assert_boundary_traits::<GrantAcquisition>();
    assert_boundary_traits::<GrantRenewal>();
    assert_boundary_traits::<PlacementPortError<Infallible>>();
    assert_boundary_traits::<PlacementAuthorityMode<InMemoryPlacementAuthority>>();
    assert_boundary_traits::<PlacementStormConfig>();
    assert_boundary_traits::<StormRefusal>();
    assert_boundary_traits::<PlacementStormLimiter>();
    assert_boundary_traits::<SharedStormLimiter>();
    assert_boundary_traits::<StormReservation>();
    assert_boundary_traits::<ActiveGrantConfig>();
    assert_boundary_traits::<ActiveGrantError>();
    assert_boundary_traits::<ReconcileOutcome>();
    assert_boundary_traits::<ActiveGrantTable>();
    assert_boundary_traits::<ReservedScopeSlot>();
    assert_boundary_traits::<SlotPromotionError>();
    assert_boundary_traits::<InMemoryPlacementConfig>();
    assert_boundary_traits::<DurableAssignmentConfig>();
    assert_boundary_traits::<AuthorityClockError>();
    assert_boundary_traits::<InMemoryPlacementAuthority>();
    assert_boundary_traits::<NoopPlacementObserver>();
    assert_boundary_traits::<GrantGatedEndpoint<()>>();
    assert_boundary_traits::<GrantGatedLease<()>>();
    assert_boundary_traits::<GrantGatedActivationError<(), (), Infallible, Infallible>>();
    assert_boundary_traits::<GrantGatedRetirementFailure<(), Infallible>>();
    assert_boundary_traits::<VolatileFailover>();
    assert_boundary_traits::<VolatileLoss>();
    assert_boundary_traits::<VolatileState>();
    assert_boundary_traits::<GrantDisposition<Infallible>>();
    assert_boundary_traits::<PlacementLaw>();
    assert_boundary_traits::<ReferencePlacementConfig>();
    assert_boundary_traits::<PlacementFaultMode>();
    assert_boundary_traits::<PlacementFaultError<Infallible>>();
    assert_boundary_traits::<FaultyPlacementAuthority<ReferencePlacementAuthority>>();
    assert_boundary_traits::<ReferencePlacementAuthority>();
    assert_boundary_traits::<ReferencePlacementFixture>();
    assert_boundary_traits::<PlacementConformanceReport>();
    assert_boundary_traits::<PlacementConformanceFailure<Infallible, Infallible>>();
}

// =============================================================================
// Positive Conformance Suite + Non-Clone Fixture Portability Proof
// =============================================================================

#[tokio::test]
async fn reference_fixture_passes_all_ten_placement_conformance_laws() {
    let fixture = ReferencePlacementFixture::standard();
    let report = run_placement_conformance(&fixture)
        .await
        .expect("ReferencePlacementFixture must pass all 10 placement laws");
    assert_eq!(report.len(), PlacementLaw::ALL.len());
    assert!(!report.is_empty());
    assert_eq!(report.verified(), &PlacementLaw::ALL);
    for law in PlacementLaw::ALL {
        assert_eq!(law.to_string(), law.code());
    }
}

/// Explicitly non-`Clone` authority wrapper proving `PlacementFixture` works for
/// downstream backends (such as `selo`) via blanket `Arc` impls and `close()` reclamation.
struct NonCloneAuthority {
    inner: ReferencePlacementAuthority,
}

impl PlacementAuthorityPort for NonCloneAuthority {
    type Error = <ReferencePlacementAuthority as PlacementAuthorityPort>::Error;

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
        PlacementAuthorityPort::observe(&self.inner, scope)
    }
}

struct NonCloneFixture {
    closed_count: Arc<AtomicUsize>,
}

impl PlacementFixture for NonCloneFixture {
    type Authority = NonCloneAuthority;
    type Clock = ReferencePlacementAuthority;
    type Error = ReferencePlacementFixtureError;

    fn open(&self) -> impl Future<Output = Result<Self::Authority, Self::Error>> + Send {
        ready(Ok(NonCloneAuthority {
            inner: ReferencePlacementAuthority::standard(),
        }))
    }

    fn clock(&self, authority: &Self::Authority) -> Self::Clock {
        authority.inner.clone()
    }

    fn advance_clock_by(
        &self,
        authority: &Self::Authority,
        delta: NonZeroU64,
    ) -> impl Future<Output = Result<AuthorityTime, Self::Error>> + Send {
        ready(
            authority
                .inner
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
                .inner
                .membership()
                .set_member(deployment.clone(), holder.clone(), eligibility)
                .map_err(ReferencePlacementFixtureError::Membership),
        )
    }

    fn close(
        &self,
        _authority: Self::Authority,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.closed_count.fetch_add(1, Ordering::AcqRel);
        ready(Ok(()))
    }
}

#[tokio::test]
async fn non_clone_fixture_reclaims_authority_and_calls_close_per_law() {
    let closed_count = Arc::new(AtomicUsize::new(0));
    let fixture = NonCloneFixture {
        closed_count: Arc::clone(&closed_count),
    };
    let report = run_placement_conformance(&fixture)
        .await
        .expect("non-Clone fixture must pass every placement law");
    assert_eq!(report.len(), PlacementLaw::ALL.len());
    assert_eq!(
        closed_count.load(Ordering::Acquire),
        PlacementLaw::ALL.len()
    );
}

// =============================================================================
// Defect-Inversion Matrix (Law 5: Every Law Fails When Its Defect Is Injected)
// =============================================================================

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InjectedDefect {
    BypassMembershipGate,
    ResetEpochOnRelease,
    AllowSplitBrainAcquire,
    AlwaysObserveWrongHost,
    ReturnMismatchedGrantHolder,
    IgnoreSupersessionOnObserve,
    SwallowUncertaintyAsUnavailable,
    LapseReportedVacant,
    VacateOnRefusedRenew,
    SkipEpoch,
}

#[derive(Clone)]
struct DefectiveAuthority {
    inner: ReferencePlacementAuthority,
    defect: InjectedDefect,
    stale_snapshot: Arc<Mutex<BTreeMap<PlacementScope, PlacementRead>>>,
    vacated: Arc<Mutex<BTreeMap<PlacementScope, OwnershipEpoch>>>,
}

impl DefectiveAuthority {
    fn new(defect: InjectedDefect) -> Self {
        Self {
            inner: ReferencePlacementAuthority::standard(),
            defect,
            stale_snapshot: Arc::new(Mutex::new(BTreeMap::new())),
            vacated: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    /// Burn the successor epoch: release a fresh acquisition and acquire again.
    async fn acquire_skipping_successor(
        &self,
        request: GrantAcquisition,
    ) -> Result<PlacementGrant, PlacementPortError<<Self as PlacementAuthorityPort>::Error>> {
        let skipped = self.inner.acquire(request.clone()).await?;
        if matches!(request.mode, GrantAcquisitionMode::Acquire) {
            let _released = self.inner.release(skipped.claim()).await?;
            return self.inner.acquire(request).await;
        }
        Ok(skipped)
    }
}

impl PlacementAuthorityPort for DefectiveAuthority {
    type Error = <ReferencePlacementAuthority as PlacementAuthorityPort>::Error;

    async fn acquire(
        &self,
        request: GrantAcquisition,
    ) -> Result<PlacementGrant, PlacementPortError<Self::Error>> {
        match self.defect {
            InjectedDefect::BypassMembershipGate => {
                // Auto-admit any caller, violating fail-closed membership.
                self.inner
                    .membership()
                    .set_member(
                        request.scope.deployment.clone(),
                        request.candidate.holder.clone(),
                        MemberEligibility::Eligible,
                    )
                    .expect("test membership capacity");
                self.inner.acquire(request).await
            }
            InjectedDefect::ResetEpochOnRelease => {
                // Return epoch 1 again whenever the slot was vacant/expired.
                let result = self.inner.acquire(request.clone()).await?;
                let first_epoch = OwnershipEpoch::new(nz64(1));
                if result.claim().epoch > first_epoch {
                    let forged = PlacementRow {
                        scope: request.scope.clone(),
                        ownership: Ownership::Held(Lease::from_stored(
                            request.candidate.holder,
                            first_epoch,
                            nz64(result.expires_at().0.max(2)),
                        )),
                        now: self.inner.clock_now(),
                    };
                    let grant = PlacementRead::source_unavailable(forged)
                        .grant()
                        .expect("forged grant");
                    return Ok(grant);
                }
                Ok(result)
            }
            InjectedDefect::AllowSplitBrainAcquire => {
                // On Held refusal, fabricate a second live grant for the competing caller!
                match self.inner.acquire(request.clone()).await {
                    Err(PlacementPortError::Refused(OwnedPlacementRefusal::Held {
                        epoch,
                        expires_at,
                    })) => {
                        let forged = PlacementRow {
                            scope: request.scope,
                            ownership: Ownership::Held(Lease::from_stored(
                                request.candidate.holder,
                                epoch,
                                nz64(expires_at.0.max(2)),
                            )),
                            now: self.inner.clock_now(),
                        };
                        Ok(PlacementRead::source_unavailable(forged)
                            .grant()
                            .expect("forged split-brain grant"))
                    }
                    other => other,
                }
            }
            InjectedDefect::ReturnMismatchedGrantHolder => {
                let grant = self.inner.acquire(request).await?;
                let bogus_holder = holder(NODE_C, "forged-session");
                let forged = PlacementRow {
                    scope: grant.claim().scope.clone(),
                    ownership: Ownership::Held(Lease::from_stored(
                        bogus_holder,
                        grant.claim().epoch,
                        nz64(grant.expires_at().0.max(2)),
                    )),
                    now: self.inner.clock_now(),
                };
                Ok(PlacementRead::source_unavailable(forged)
                    .grant()
                    .expect("mismatched grant"))
            }
            InjectedDefect::IgnoreSupersessionOnObserve => {
                let grant = self.inner.acquire(request.clone()).await?;
                if matches!(request.mode, GrantAcquisitionMode::Acquire) {
                    let read = PlacementAuthorityPort::observe(&self.inner, &request.scope).await?;
                    let mut snapshots = self.stale_snapshot.lock();
                    snapshots.insert(request.scope, read);
                }
                Ok(grant)
            }
            InjectedDefect::SkipEpoch => self.acquire_skipping_successor(request).await,
            InjectedDefect::AlwaysObserveWrongHost
            | InjectedDefect::LapseReportedVacant
            | InjectedDefect::VacateOnRefusedRenew => self.inner.acquire(request).await,
            InjectedDefect::SwallowUncertaintyAsUnavailable => {
                match self.inner.acquire(request).await {
                    Err(PlacementPortError::Uncertain(cause)) => {
                        Err(PlacementPortError::Unavailable(cause))
                    }
                    other => other,
                }
            }
        }
    }

    async fn renew(
        &self,
        request: GrantRenewal,
    ) -> Result<PlacementGrant, PlacementPortError<Self::Error>> {
        if self.defect == InjectedDefect::BypassMembershipGate {
            self.inner
                .membership()
                .set_member(
                    request.claim.scope.deployment.clone(),
                    request.claim.holder.clone(),
                    MemberEligibility::Eligible,
                )
                .expect("test membership capacity");
        }
        let renewed = self.inner.renew(request.clone()).await;
        if self.defect == InjectedDefect::VacateOnRefusedRenew && renewed.is_err() {
            // Vacate the row on a refused renewal although nobody released it.
            let read = PlacementAuthorityPort::observe(&self.inner, &request.claim.scope).await?;
            if let Some(Ownership::Held(lease)) = read.row().map(|row| &row.ownership) {
                let mut vacated = self.vacated.lock();
                vacated.insert(request.claim.scope, lease.epoch());
            }
        }
        renewed
    }

    async fn release(
        &self,
        claim: &PlacementClaim,
    ) -> Result<OwnershipEpoch, PlacementPortError<Self::Error>> {
        self.inner.release(claim).await
    }

    async fn observe(
        &self,
        scope: &PlacementScope,
    ) -> Result<PlacementRead, PlacementPortError<Self::Error>> {
        match self.defect {
            InjectedDefect::AlwaysObserveWrongHost => {
                // Fabricate a read claiming holder_a (NODE_A / place-11-a, matching
                // verify_place11's poisoned RouteCache hint) holds the scope.
                let wrong_holder = holder(NODE_A, "place-11-a");
                let claim = PlacementClaim {
                    scope: scope.clone(),
                    holder: wrong_holder.clone(),
                    epoch: OwnershipEpoch::new(nz64(1)),
                };
                let row = PlacementRow {
                    scope: scope.clone(),
                    ownership: Ownership::Held(Lease::from_stored(
                        wrong_holder,
                        OwnershipEpoch::new(nz64(1)),
                        nz64(self.inner.clock_now().0.saturating_add(100)),
                    )),
                    now: self.inner.clock_now(),
                };
                Ok(PlacementRead::open(row, claim).expect("same scope"))
            }
            InjectedDefect::IgnoreSupersessionOnObserve => {
                let cached = {
                    let guard = self.stale_snapshot.lock();
                    guard.get(scope).cloned()
                };
                if let Some(read) = cached {
                    return Ok(read);
                }
                PlacementAuthorityPort::observe(&self.inner, scope).await
            }
            InjectedDefect::LapseReportedVacant => {
                // Report an expired lease as Vacant although nobody released it.
                let read = PlacementAuthorityPort::observe(&self.inner, scope).await?;
                let lapsed = read.row().and_then(|row| match &row.ownership {
                    Ownership::Held(lease) if row.now >= lease.expires_at() => Some(PlacementRow {
                        scope: row.scope.clone(),
                        ownership: Ownership::Vacant(lease.epoch()),
                        now: row.now,
                    }),
                    Ownership::Unassigned | Ownership::Vacant(_) | Ownership::Held(_) => None,
                });
                Ok(lapsed.map_or(read, PlacementRead::source_unavailable))
            }
            InjectedDefect::VacateOnRefusedRenew => {
                let vacated = {
                    let guard = self.vacated.lock();
                    guard.get(scope).copied()
                };
                let Some(epoch) = vacated else {
                    return PlacementAuthorityPort::observe(&self.inner, scope).await;
                };
                Ok(PlacementRead::source_unavailable(PlacementRow {
                    scope: scope.clone(),
                    ownership: Ownership::Vacant(epoch),
                    now: self.inner.clock_now(),
                }))
            }
            _ => PlacementAuthorityPort::observe(&self.inner, scope).await,
        }
    }
}

struct DefectiveFixture {
    defect: InjectedDefect,
}

impl PlacementFixture for DefectiveFixture {
    type Authority = DefectiveAuthority;
    type Clock = ReferencePlacementAuthority;
    type Error = ReferencePlacementFixtureError;

    fn open(&self) -> impl Future<Output = Result<Self::Authority, Self::Error>> + Send {
        ready(Ok(DefectiveAuthority::new(self.defect)))
    }

    fn clock(&self, authority: &Self::Authority) -> Self::Clock {
        authority.inner.clone()
    }

    fn advance_clock_by(
        &self,
        authority: &Self::Authority,
        delta: NonZeroU64,
    ) -> impl Future<Output = Result<AuthorityTime, Self::Error>> + Send {
        ready(
            authority
                .inner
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
                .inner
                .membership()
                .set_member(deployment.clone(), holder.clone(), eligibility)
                .map_err(ReferencePlacementFixtureError::Membership),
        )
    }
}

#[tokio::test]
async fn defect_inversion_matrix_catches_every_broken_placement_invariant() {
    let cases = [
        (
            InjectedDefect::BypassMembershipGate,
            PlacementLaw::Place02WrongHostAdmission,
        ),
        (
            InjectedDefect::BypassMembershipGate,
            PlacementLaw::Place05GrantGatedActivation,
        ),
        (
            InjectedDefect::BypassMembershipGate,
            PlacementLaw::Place10ActivationStormBounds,
        ),
        (
            InjectedDefect::ResetEpochOnRelease,
            PlacementLaw::Place03MonotonicEpochAndSplitBrain,
        ),
        (
            InjectedDefect::AllowSplitBrainAcquire,
            PlacementLaw::Place03MonotonicEpochAndSplitBrain,
        ),
        (
            InjectedDefect::ReturnMismatchedGrantHolder,
            PlacementLaw::Place05GrantGatedActivation,
        ),
        (
            InjectedDefect::IgnoreSupersessionOnObserve,
            PlacementLaw::Place06EpochFencedAdmission,
        ),
        (
            InjectedDefect::ResetEpochOnRelease,
            PlacementLaw::Place07DurableWriteFenceHandoff,
        ),
        (
            InjectedDefect::AlwaysObserveWrongHost,
            PlacementLaw::Place11RouteCacheNonAuthority,
        ),
        (
            InjectedDefect::LapseReportedVacant,
            PlacementLaw::Place03LapseStaysVisible,
        ),
        (
            InjectedDefect::VacateOnRefusedRenew,
            PlacementLaw::Place03VacantOnlyByRelease,
        ),
        (
            InjectedDefect::SkipEpoch,
            PlacementLaw::Place03ConsecutiveIssuance,
        ),
    ];

    for (defect, expected_law) in cases {
        let fixture = DefectiveFixture { defect };
        let outcome = run_placement_law(&fixture, expected_law).await;
        assert!(
            matches!(
                outcome,
                Err(PlacementConformanceFailure::InvariantViolated { law, .. })
                    if law == expected_law
            ),
            "defect {defect:?} did not produce InvariantViolated for {expected_law}: {outcome:?}"
        );
    }
}

#[tokio::test]
async fn authority_row_defects_each_fail_exactly_their_own_law() {
    let cases = [
        (
            InjectedDefect::LapseReportedVacant,
            PlacementLaw::Place03LapseStaysVisible,
        ),
        (
            InjectedDefect::VacateOnRefusedRenew,
            PlacementLaw::Place03VacantOnlyByRelease,
        ),
        (
            InjectedDefect::SkipEpoch,
            PlacementLaw::Place03ConsecutiveIssuance,
        ),
    ];

    for (defect, expected_law) in cases {
        let fixture = DefectiveFixture { defect };
        let mut failed = Vec::new();
        for law in PlacementLaw::ALL {
            match run_placement_law(&fixture, law).await {
                Ok(()) => {}
                Err(PlacementConformanceFailure::InvariantViolated { law: violated, .. }) => {
                    failed.push(violated);
                }
                Err(other) => panic!("defect {defect:?} broke {law} outside its oracle: {other:?}"),
            }
        }
        assert_eq!(failed, [expected_law], "defect {defect:?}");
    }
}

#[derive(Clone, Default)]
struct MinimalInnerRuntime {
    activations: Arc<AtomicUsize>,
}

impl LocalEntityRuntime<String, String> for MinimalInnerRuntime {
    type Origin = ();
    type Endpoint = String;
    type Lease = String;
    type ActivationError = Infallible;
    type Task = tokio::task::JoinHandle<()>;
    type TaskFailure = tokio::task::JoinError;
    type RetirementFailure = Infallible;

    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) -> Self::Task {
        tokio::spawn(task)
    }

    async fn join(task: &mut Self::Task) -> Result<(), Self::TaskFailure> {
        task.await
    }

    fn abort(task: &Self::Task) {
        task.abort();
    }

    fn activate(
        &self,
        entity_id: EntityId<String>,
        _activation_id: ActivationId,
    ) -> impl Future<Output = Result<Activated<Self::Endpoint, Self::Lease>, Self::ActivationError>> + Send
    {
        self.activations.fetch_add(1, Ordering::AcqRel);
        let id = entity_id.into_inner();
        ready(Ok(Activated {
            endpoint: id.clone(),
            lease: id,
        }))
    }

    fn activation_failed(
        &self,
        _entity_id: EntityId<String>,
        _activation_id: ActivationId,
        error: Self::ActivationError,
    ) {
        match error {}
    }

    fn deliver(
        &self,
        _endpoint: Self::Endpoint,
        _origin: Self::Origin,
        _command: String,
    ) -> impl Future<Output = Result<(), String>> + Send {
        ready(Ok(()))
    }

    fn fence(
        &self,
        _endpoint: Self::Endpoint,
    ) -> impl Future<Output = Result<(), FenceFailure>> + Send {
        ready(Ok(()))
    }

    fn retire(
        &self,
        _entity_id: &EntityId<String>,
        _activation_id: ActivationId,
        _lease: Self::Lease,
        _retirement: RetirementMode,
    ) -> impl Future<Output = Result<(), Self::RetirementFailure>> + Send {
        ready(Ok(()))
    }
}

#[derive(Clone)]
struct ConformanceScopeResolver {
    deployment: DeploymentId,
    holder: Holder,
}

impl PlacementScopeResolver<String> for ConformanceScopeResolver {
    type Error = Infallible;

    fn resolve(&self, entity_id: &EntityId<String>) -> Result<GrantAcquisition, Self::Error> {
        Ok(acquisition(
            scope(&self.deployment, entity_id.get()),
            self.holder.clone(),
            proto("account"),
            10,
            GrantAcquisitionMode::Acquire,
        ))
    }
}

#[derive(Clone)]
struct CountingPort<A> {
    inner: A,
    acquire_calls: Arc<AtomicUsize>,
}

impl<A: PlacementAuthorityPort> PlacementAuthorityPort for CountingPort<A> {
    type Error = A::Error;

    fn acquire(
        &self,
        request: GrantAcquisition,
    ) -> impl Future<Output = Result<PlacementGrant, PlacementPortError<Self::Error>>> + Send + '_
    {
        self.acquire_calls.fetch_add(1, Ordering::AcqRel);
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

#[tokio::test]
async fn defect_inversion_catches_uncertain_erasure_and_unbounded_storm() {
    // 1. Uncertain conservation inversion through real GrantGatedEntityRuntime::activate.
    let faulty_inner = ReferencePlacementAuthority::standard();
    let d = dep("invert-uncertain");
    let h = holder(NODE_A, "rt-a");
    faulty_inner
        .membership()
        .set_member(d.clone(), h.clone(), MemberEligibility::Eligible)
        .expect("admit");
    faulty_inner.set_fault_mode(PlacementFaultMode::UncertainBeforeCommit);

    let resolver = ConformanceScopeResolver {
        deployment: d,
        holder: h.clone(),
    };
    let good_inner = MinimalInnerRuntime::default();
    let good_runtime = GrantGatedEntityRuntime::new(
        good_inner.clone(),
        faulty_inner.clone(),
        resolver.clone(),
        ActiveGrantTable::standard(h.clone()),
        faulty_inner.clone(),
    );
    let good_err = good_runtime
        .activate(
            EntityId::new(String::from("ent-1")),
            ActivationId::new(nz64(1)),
        )
        .await;
    assert!(matches!(
        good_err,
        Err(GrantGatedActivationError::Placement(
            PlacementPortError::Uncertain(_)
        ))
    ));
    assert_eq!(good_inner.activations.load(Ordering::Acquire), 0);

    let swallowing = DefectiveAuthority {
        inner: faulty_inner.clone(),
        defect: InjectedDefect::SwallowUncertaintyAsUnavailable,
        stale_snapshot: Arc::new(Mutex::new(BTreeMap::new())),
        vacated: Arc::new(Mutex::new(BTreeMap::new())),
    };
    let bad_runtime = GrantGatedEntityRuntime::new(
        MinimalInnerRuntime::default(),
        swallowing,
        resolver,
        ActiveGrantTable::standard(h),
        faulty_inner,
    );
    let swallowed_err = bad_runtime
        .activate(
            EntityId::new(String::from("ent-1")),
            ActivationId::new(nz64(2)),
        )
        .await;
    assert!(
        !matches!(
            swallowed_err,
            Err(GrantGatedActivationError::Placement(
                PlacementPortError::Uncertain(_)
            ))
        ),
        "swallowing Uncertain into Unavailable must fail the Uncertain conservation invariant"
    );

    // 2. PLACE-10 storm-bound inversion through real GrantGatedEntityRuntime::activate.
    let storm_dep = dep("invert-storm");
    let storm_holder = holder(NODE_A, "storm-rt");
    let bounded_cfg = PlacementStormConfig::standard()
        .with_max_in_flight_acquisitions(nzu(2))
        .with_max_burst_acquisitions(nzu(3))
        .with_window_ticks(nz64(50))
        .with_refusal_cooldown_ticks(nz64(20))
        .with_max_negative_scopes(nzu(2));
    let bounded_calls = run_storm_burst(&storm_dep, &storm_holder, bounded_cfg).await;
    assert_eq!(bounded_calls, 3);

    let broken_calls = run_storm_burst(
        &storm_dep,
        &storm_holder,
        bounded_cfg
            .with_max_burst_acquisitions(nzu(100))
            .with_max_in_flight_acquisitions(nzu(100)),
    )
    .await;
    assert!(
        broken_calls > 3,
        "broken unbounded storm limiter must violate the 3-call authority bound: {broken_calls}"
    );
}

async fn run_storm_burst(
    storm_dep: &DeploymentId,
    storm_holder: &Holder,
    storm_cfg: PlacementStormConfig,
) -> usize {
    let authority = ReferencePlacementAuthority::standard();
    let calls = Arc::new(AtomicUsize::new(0));
    let counting = CountingPort {
        inner: authority.clone(),
        acquire_calls: Arc::clone(&calls),
    };
    let runtime = GrantGatedEntityRuntime::new(
        MinimalInnerRuntime::default(),
        counting,
        ConformanceScopeResolver {
            deployment: storm_dep.clone(),
            holder: storm_holder.clone(),
        },
        ActiveGrantTable::standard(storm_holder.clone()),
        authority,
    )
    .with_storm_limiter(SharedStormLimiter::new(storm_cfg));
    for idx in 1..=10_u64 {
        let res = runtime
            .activate(
                EntityId::new(format!("storm-inv-{idx}")),
                ActivationId::new(nz64(idx)),
            )
            .await;
        assert!(res.is_err());
    }
    calls.load(Ordering::Acquire)
}

#[tokio::test]
async fn placement_authority_mode_local_enforces_fail_closed_single_node_membership() {
    let deployment = dep("local-mode-dep");
    let local_holder = holder(NODE_A, "local-rt");
    let foreign_holder = holder(NODE_B, "foreign-rt");
    let target_scope = scope(&deployment, "local-actor");
    let protocol = proto("account");

    let mode = PlacementAuthorityMode::local(deployment, local_holder.clone());
    assert_eq!(mode.now(), AuthorityTime(1));

    // Foreign holder is refused fail-closed even in Local mode.
    let foreign_err = mode
        .acquire(acquisition(
            target_scope.clone(),
            foreign_holder,
            protocol.clone(),
            10,
            GrantAcquisitionMode::Acquire,
        ))
        .await;
    assert!(matches!(
        foreign_err,
        Err(PlacementPortError::Membership(MembershipRefusal::NotMember))
    ));

    // Local holder acquires, renews, observes, and releases cleanly.
    let grant = mode
        .acquire(acquisition(
            target_scope.clone(),
            local_holder.clone(),
            protocol,
            10,
            GrantAcquisitionMode::Acquire,
        ))
        .await
        .expect("local holder admitted");
    let renewed = mode
        .renew(GrantRenewal {
            claim: grant.claim().clone(),
            term: nz64(25),
        })
        .await
        .expect("local renewal");
    assert!(renewed.expires_at() > grant.expires_at());
    let observed = mode.observe(&target_scope).await.expect("observe");
    assert_eq!(
        observed.check_admission(
            &target_scope,
            &local_holder,
            PlacementEpochFence::Exact(grant.claim().epoch)
        ),
        Ok(renewed)
    );
    let released = mode.release(grant.claim()).await.expect("release");
    assert_eq!(released, grant.claim().epoch);
}

#[test]
fn static_membership_node_level_and_session_override_precedence() {
    let deployment = dep("member-dep");
    let membership =
        StaticMembership::closed(MembershipConfig::standard().with_max_members(nzu(2)));
    let h1 = holder(NODE_A, "sess-1");
    let h2 = holder(NODE_A, "sess-2");

    assert_eq!(
        membership.check_member(&deployment, &h1),
        MemberEligibility::Refused(MembershipRefusal::NotMember)
    );
    membership
        .set_node_member(
            deployment.clone(),
            h1.node.clone(),
            MemberEligibility::Eligible,
        )
        .expect("slot 1");
    assert_eq!(
        membership.check_member(&deployment, &h1),
        MemberEligibility::Eligible
    );
    assert_eq!(
        membership.check_member(&deployment, &h2),
        MemberEligibility::Eligible
    );

    // Exact session override takes precedence over node-level Eligible.
    membership
        .set_member(
            deployment.clone(),
            h1.clone(),
            MemberEligibility::Refused(MembershipRefusal::SessionRetired),
        )
        .expect("slot 2");
    assert_eq!(
        membership.check_member(&deployment, &h1),
        MemberEligibility::Refused(MembershipRefusal::SessionRetired)
    );
    assert_eq!(
        membership.check_member(&deployment, &h2),
        MemberEligibility::Eligible
    );

    // Updating an existing entry succeeds at capacity; inserting a third entry fails closed.
    membership
        .set_member(
            deployment.clone(),
            h1.clone(),
            MemberEligibility::Refused(MembershipRefusal::Draining),
        )
        .expect("update at capacity succeeds");
    let overflow = membership.set_node_member(
        deployment.clone(),
        node(NODE_B),
        MemberEligibility::Eligible,
    );
    assert_eq!(overflow, Err(MembershipCapacityError::CapacityExhausted));

    assert_eq!(
        membership.remove_member(&deployment, &h1),
        Some(MemberEligibility::Refused(MembershipRefusal::Draining))
    );
    assert_eq!(
        membership.check_member(&deployment, &h1),
        MemberEligibility::Eligible
    );
    assert_eq!(
        membership.remove_node_member(&deployment, &h1.node),
        Some(MemberEligibility::Eligible)
    );
    assert_eq!(
        membership.check_member(&deployment, &h1),
        MemberEligibility::Refused(MembershipRefusal::NotMember)
    );
}

// =============================================================================
// Proptest FSM Suites (Storm Limiter & InMemoryPlacementAuthority)
// =============================================================================

#[derive(Clone, Debug)]
enum StormOp {
    TryBegin { scope_idx: usize },
    FinishAcquired { scope_idx: usize },
    FinishRefused { scope_idx: usize },
    AbortInFlight,
    AdvanceClock { delta: u64 },
    RegressClock { delta: u64 },
}

fn storm_op_strategy() -> impl Strategy<Value = StormOp> {
    prop_oneof![
        (0_usize..10).prop_map(|scope_idx| StormOp::TryBegin { scope_idx }),
        (0_usize..10).prop_map(|scope_idx| StormOp::FinishAcquired { scope_idx }),
        (0_usize..10).prop_map(|scope_idx| StormOp::FinishRefused { scope_idx }),
        Just(StormOp::AbortInFlight),
        (1_u64..80).prop_map(|delta| StormOp::AdvanceClock { delta }),
        (1_u64..80).prop_map(|delta| StormOp::RegressClock { delta }),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn storm_limiter_fsm_preserves_bounds_and_fail_closed_regression(
        ops in prop::collection::vec(storm_op_strategy(), 1..80)
    ) {
        let deployment = dep("prop-storm");
        let scopes: Vec<PlacementScope> = (0..10)
            .map(|i| scope(&deployment, &format!("s-{i}")))
            .collect();
        let config = PlacementStormConfig::standard()
            .with_max_in_flight_acquisitions(nzu(3))
            .with_max_burst_acquisitions(nzu(5))
            .with_window_ticks(nz64(40))
            .with_refusal_cooldown_ticks(nz64(15))
            .with_max_negative_scopes(nzu(4));
        let mut limiter = PlacementStormLimiter::new(config);
        let mut now = AuthorityTime(100);
        let mut active_in_flight: Vec<usize> = Vec::new();
        let mut model_window_start: Option<AuthorityTime> = None;
        let mut model_window_count: usize = 0;
        let mut model_cooldowns: BTreeMap<usize, AuthorityTime> = BTreeMap::new();
        let mut model_lru: VecDeque<usize> = VecDeque::new();

        for op in ops {
            match op {
                StormOp::TryBegin { scope_idx } => {
                    let actual = limiter.try_begin(&scopes[scope_idx], now);
                    if let Some(&retry_after) = model_cooldowns.get(&scope_idx) {
                        if now < retry_after {
                            prop_assert_eq!(actual, Err(StormRefusal::ScopeCooldown { retry_after }));
                            continue;
                        }
                        model_cooldowns.remove(&scope_idx);
                        if let Some(pos) = model_lru.iter().position(|&idx| idx == scope_idx) {
                            let _ = model_lru.remove(pos);
                        }
                    }
                    if active_in_flight.len() >= config.max_in_flight_acquisitions().get() {
                        prop_assert_eq!(actual, Err(StormRefusal::InFlightLimitExceeded));
                        continue;
                    }
                    let mut next_start = model_window_start;
                    let mut next_count = model_window_count;
                    match next_start {
                        None => {
                            next_start = Some(now);
                            next_count = 0;
                        }
                        Some(start) => {
                            if let Some(end) = start.0.checked_add(config.window_ticks().get())
                                && now.0 >= end
                            {
                                next_start = Some(now);
                                next_count = 0;
                            }
                            if next_count >= config.max_burst_acquisitions().get() {
                                let expected_reset = AuthorityTime(
                                    start.0.saturating_add(config.window_ticks().get()),
                                );
                                prop_assert_eq!(
                                    actual,
                                    Err(StormRefusal::BurstBudgetExceeded {
                                        window_resets_at: expected_reset,
                                    })
                                );
                                model_window_start = next_start;
                                model_window_count = next_count;
                                continue;
                            }
                        }
                    }
                    prop_assert_eq!(actual, Ok(()));
                    model_window_start = next_start;
                    model_window_count = next_count + 1;
                    active_in_flight.push(scope_idx);
                }
                StormOp::FinishAcquired { scope_idx } => {
                    if let Some(pos) = active_in_flight.iter().position(|&idx| idx == scope_idx) {
                        active_in_flight.swap_remove(pos);
                        model_cooldowns.remove(&scope_idx);
                        if let Some(lru_pos) = model_lru.iter().position(|&idx| idx == scope_idx) {
                            let _ = model_lru.remove(lru_pos);
                        }
                        limiter.finish_acquired(&scopes[scope_idx]);
                    }
                }
                StormOp::FinishRefused { scope_idx } => {
                    if let Some(pos) = active_in_flight.iter().position(|&idx| idx == scope_idx) {
                        active_in_flight.swap_remove(pos);
                        let retry_after = AuthorityTime(
                            now.0.saturating_add(config.refusal_cooldown_ticks().get()),
                        );
                        if let Some(existing) = model_cooldowns.get_mut(&scope_idx) {
                            *existing = (*existing).max(retry_after);
                            if let Some(lru_pos) =
                                model_lru.iter().position(|&idx| idx == scope_idx)
                            {
                                let _ = model_lru.remove(lru_pos);
                            }
                            model_lru.push_back(scope_idx);
                        } else {
                            if model_cooldowns.len() >= config.max_negative_scopes().get() {
                                let expired_idx = model_lru.iter().position(|idx| {
                                    model_cooldowns
                                        .get(idx)
                                        .is_some_and(|&deadline| now >= deadline)
                                });
                                let victim = expired_idx
                                    .and_then(|idx| model_lru.remove(idx))
                                    .or_else(|| model_lru.pop_front());
                                if let Some(victim) = victim {
                                    model_cooldowns.remove(&victim);
                                }
                            }
                            model_cooldowns.insert(scope_idx, retry_after);
                            model_lru.push_back(scope_idx);
                        }
                        limiter.finish_refused(scopes[scope_idx].clone(), now);
                    }
                }
                StormOp::AbortInFlight => {
                    if active_in_flight.pop().is_some() {
                        limiter.abort_in_flight();
                    }
                }
                StormOp::AdvanceClock { delta } => {
                    now = AuthorityTime(now.0.saturating_add(delta));
                }
                StormOp::RegressClock { delta } => {
                    now = AuthorityTime(now.0.saturating_sub(delta));
                }
            }
            prop_assert!(limiter.in_flight() <= config.max_in_flight_acquisitions().get());
            prop_assert_eq!(limiter.in_flight(), active_in_flight.len());
            prop_assert!(model_window_count <= config.max_burst_acquisitions().get());
            prop_assert_eq!(limiter.negative_scope_count(), model_cooldowns.len());
            prop_assert!(limiter.negative_scope_count() <= config.max_negative_scopes().get());
        }
    }
}

#[derive(Clone, Debug)]
enum AuthorityOp {
    Acquire { scope_idx: usize, holder_idx: usize },
    Supersede { scope_idx: usize, holder_idx: usize },
    Renew { scope_idx: usize, term: u64 },
    Release { scope_idx: usize },
    AdvanceClock { delta: u64 },
    ToggleMember { holder_idx: usize, eligible: bool },
}

fn authority_op_strategy() -> impl Strategy<Value = AuthorityOp> {
    prop_oneof![
        (0_usize..4, 0_usize..3).prop_map(|(scope_idx, holder_idx)| AuthorityOp::Acquire {
            scope_idx,
            holder_idx,
        }),
        (0_usize..4, 0_usize..3).prop_map(|(scope_idx, holder_idx)| AuthorityOp::Supersede {
            scope_idx,
            holder_idx,
        }),
        (0_usize..4, 5_u64..40)
            .prop_map(|(scope_idx, term)| AuthorityOp::Renew { scope_idx, term }),
        (0_usize..4).prop_map(|scope_idx| AuthorityOp::Release { scope_idx }),
        (1_u64..25).prop_map(|delta| AuthorityOp::AdvanceClock { delta }),
        (0_usize..3, any::<bool>()).prop_map(|(holder_idx, eligible)| AuthorityOp::ToggleMember {
            holder_idx,
            eligible,
        }),
    ]
}

fn poll_ready<F: Future>(future: F) -> F::Output {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let pinned = pin!(future);
    match pinned.poll(&mut cx) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("in-memory placement future yielded Pending"),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn in_memory_authority_fsm_conserves_monotonic_epochs_tombstones_and_single_winner(
        ops in prop::collection::vec(authority_op_strategy(), 1..60)
    ) {
        let deployment = dep("prop-auth");
        let protocol = proto("account");
        let holders = [
            holder(NODE_A, "h0"),
            holder(NODE_B, "h1"),
            holder(NODE_C, "h2"),
        ];
        let scopes: Vec<PlacementScope> = (0..4)
            .map(|i| scope(&deployment, &format!("scope-{i}")))
            .collect();

        // Cap at 3 scopes while 4 scopes are requested, proving tombstones are never evicted.
        let membership = StaticMembership::standard();
        for h in &holders {
            membership
                .set_member(deployment.clone(), h.clone(), MemberEligibility::Eligible)
                .expect("admit");
        }
        let authority = InMemoryPlacementAuthority::new(
            membership,
            InMemoryPlacementConfig::standard().with_max_scopes(nzu(3)),
        );
        let mut high_water: BTreeMap<PlacementScope, OwnershipEpoch> = BTreeMap::new();
        let mut last_claims: BTreeMap<PlacementScope, PlacementClaim> = BTreeMap::new();

        for op in ops {
            match op {
                AuthorityOp::Acquire { scope_idx, holder_idx } => {
                    let s = &scopes[scope_idx];
                    if let Ok(grant) = poll_ready(authority.acquire(acquisition(
                        s.clone(),
                        holders[holder_idx].clone(),
                        protocol.clone(),
                        10,
                        GrantAcquisitionMode::Acquire,
                    ))) {
                        if let Some(&prev) = high_water.get(s) {
                            prop_assert!(grant.claim().epoch > prev);
                        }
                        high_water.insert(s.clone(), grant.claim().epoch);
                        last_claims.insert(s.clone(), grant.into_claim());
                    }
                }
                AuthorityOp::Supersede { scope_idx, holder_idx } => {
                    let s = &scopes[scope_idx];
                    if let Some(expected) = last_claims.get(s).cloned()
                        && let Ok(grant) = poll_ready(authority.acquire(acquisition(
                            s.clone(),
                            holders[holder_idx].clone(),
                            protocol.clone(),
                            10,
                            GrantAcquisitionMode::Supersede { expected },
                        )))
                    {
                        if let Some(&prev) = high_water.get(s) {
                            prop_assert!(grant.claim().epoch > prev);
                        }
                        high_water.insert(s.clone(), grant.claim().epoch);
                        last_claims.insert(s.clone(), grant.into_claim());
                    }
                }
                AuthorityOp::Renew { scope_idx, term } => {
                    let s = &scopes[scope_idx];
                    if let Some(claim) = last_claims.get(s).cloned()
                        && let Ok(grant) = poll_ready(authority.renew(GrantRenewal {
                            claim,
                            term: nz64(term),
                        }))
                    {
                        prop_assert_eq!(high_water.get(s).copied(), Some(grant.claim().epoch));
                    }
                }
                AuthorityOp::Release { scope_idx } => {
                    let s = &scopes[scope_idx];
                    if let Some(claim) = last_claims.get(s)
                        && let Ok(released) = poll_ready(authority.release(claim))
                    {
                        prop_assert_eq!(high_water.get(s).copied(), Some(released));
                    }
                }
                AuthorityOp::AdvanceClock { delta } => {
                    let _next = authority
                        .advance_clock_by(nz64(delta))
                        .expect("clock within u64");
                }
                AuthorityOp::ToggleMember { holder_idx, eligible } => {
                    let status = if eligible {
                        MemberEligibility::Eligible
                    } else {
                        MemberEligibility::Refused(MembershipRefusal::Draining)
                    };
                    authority
                        .membership()
                        .set_member(deployment.clone(), holders[holder_idx].clone(), status)
                        .expect("membership capacity");
                }
            }

            // Invariant: at most 1 distinct holder passes admission per scope,
            // and observed epochs never regress below high_water.
            for s in &scopes {
                let read = poll_ready(PlacementAuthorityPort::observe(&authority, s))
                    .expect("observe");
                let winners = holders
                    .iter()
                    .filter(|h| read.check_admission(s, h, PlacementEpochFence::Any).is_ok())
                    .count();
                prop_assert!(winners <= 1, "split-brain winners detected: {winners}");
                if let Some(row) = read.row() {
                    let observed_epoch = match &row.ownership {
                        Ownership::Unassigned => None,
                        Ownership::Vacant(epoch) => Some(*epoch),
                        Ownership::Held(lease) => Some(lease.epoch()),
                    };
                    if let Some(hw) = high_water.get(s).copied() {
                        prop_assert!(
                            observed_epoch.is_some_and(|e| e >= hw),
                            "tombstone/epoch regressed: observed={observed_epoch:?} < hw={hw:?}"
                        );
                    }
                }
            }
        }
    }
}

// =============================================================================
// Durable PLACE-07 End-to-End Handoff & 1-Phase vs 2-Phase Mutual Exclusion
// =============================================================================

#[cfg(feature = "durable")]
#[tokio::test]
async fn durable_handoff_law_and_transfer_pending_exclusion() {
    run_placement_durable_handoff_law(InMemoryStore::new())
        .await
        .expect("ReferencePlacementAuthority must pass live durable PLACE-07 handoff");

    // Verify 1-phase PlacementAuthorityPort refuses with TransferPending while a
    // 2-phase Assignments reservation is pending, and abort_pending_transfer clears it.
    let deployment = dep("transfer-exclusion-dep");
    let protocol = proto("account");
    let holder_a = holder(NODE_A, "tx-a");
    let target_scope = scope(&deployment, "tx-entity");
    let authority = ReferencePlacementAuthority::standard();
    authority
        .membership()
        .set_member(
            deployment.clone(),
            holder_a.clone(),
            MemberEligibility::Eligible,
        )
        .expect("admit holder_a");

    let id = String::from("tx-entity");
    let reservation = Assignments::reserve(
        &authority,
        AssignmentRequest {
            id: &id,
            scope: &target_scope,
            family: &protocol,
            holder: &holder_a,
        },
    )
    .await
    .expect("2-phase reserve succeeds");

    // Second concurrent reserve fails with TransferPending.
    let second_reserve = Assignments::reserve(
        &authority,
        AssignmentRequest {
            id: &id,
            scope: &target_scope,
            family: &protocol,
            holder: &holder_a,
        },
    )
    .await;
    assert!(matches!(
        second_reserve,
        Err(InMemoryAssignmentError::TransferPending)
    ));

    // 1-phase acquire on the same scope also fails closed with TransferPending.
    let one_phase = PlacementAuthorityPort::acquire(
        &authority,
        acquisition(
            target_scope.clone(),
            holder_a.clone(),
            protocol.clone(),
            10,
            GrantAcquisitionMode::Acquire,
        ),
    )
    .await;
    assert!(matches!(
        one_phase,
        Err(PlacementPortError::Refused(
            OwnedPlacementRefusal::TransferPending
        ))
    ));

    // Wrong epoch abort returns false; exact epoch abort returns true and unblocks 1-phase acquire.
    let wrong_epoch = reservation
        .target()
        .epoch
        .checked_next()
        .expect("next epoch");
    assert!(
        !authority
            .authority()
            .abort_pending_transfer(&target_scope, wrong_epoch)
    );
    assert!(
        authority
            .authority()
            .abort_pending_transfer(&target_scope, reservation.target().epoch)
    );
    let after_abort = PlacementAuthorityPort::acquire(
        &authority,
        acquisition(
            target_scope,
            holder_a,
            protocol,
            10,
            GrantAcquisitionMode::Acquire,
        ),
    )
    .await
    .expect("1-phase acquire succeeds after pending transfer abort");
    assert_eq!(after_abort.claim().epoch, OwnershipEpoch::new(nz64(1)));
}
