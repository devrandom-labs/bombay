//! Planned-migration authority protocol (`FAIL-07`, `FAIL-08`): the portable `MIG-01/02/03/06`
//! laws on the reference authority, one injected defect per law, fault injection, the durable
//! transfer interleaving, and a `prop_` interleaving property over the in-memory authority.
#![cfg(feature = "conformance")]

use core::convert::Infallible;
use core::fmt::Debug;
use core::future::{Future, ready};
use core::num::NonZeroU64;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bombay::ports::identity::{ActorName, PrincipalAid};
use bombay::ports::placement::{
    AbortOutcome, Affinity, AttemptEnd, AuthorityClock, AuthorityTime, DeploymentId, Durability,
    FamilyPolicy, GrantAcquisition, GrantAcquisitionMode, GrantRenewal, Holder,
    InMemoryPlacementAuthority, MemberEligibility, MigrationAuthorityPort, MigrationId,
    MigrationPortError, MigrationRead, MigrationRefusal, MigrationStanding, NodeAid,
    OwnedCandidate, OwnedPlacementPolicy, Ownership, OwnershipEpoch, PlacementAuthorityMode,
    PlacementAuthorityPort, PlacementClaim, PlacementGrant, PlacementMode, PlacementPortError,
    PlacementRead, PlacementReadError, PlacementScope, ProtocolName, QuiescedImage,
    ReplicationMode, Resources, RuntimeSessionId, ScopedActorId, SourceFreeze, StaticMembership,
    StreamVersion, TenantId,
};
use bombay::testing::conformance::placement::{
    MigrationConformanceFailure, MigrationLaw, PlacementFaultError, PlacementFaultMode,
    PlacementFixture, ReferencePlacementAuthority, ReferencePlacementFixture,
    ReferencePlacementFixtureError, run_migration_conformance, run_migration_law,
};
use parking_lot::Mutex;
use proptest::prelude::*;

#[cfg(feature = "durable")]
use bombay::durable::placement::{
    Assignment, AssignmentRequest, Assignments, InMemoryAssignmentError,
};

const NODE_A: &str = "EG5vZGUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_B: &str = "EC5vZGViAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_C: &str = "ED5vZGVjAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CONTROLLER: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const TERM: u64 = 10;

fn nz64(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).expect("positive constant")
}

fn dep() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("migration")).expect("valid deployment")
}

fn proto() -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from("account")).expect("valid protocol")
}

fn holder(aid: &str, session: &str) -> Holder {
    Holder {
        node: aid.parse::<NodeAid>().expect("valid node AID"),
        runtime: RuntimeSessionId::try_from(Box::<str>::from(session)).expect("valid session"),
    }
}

fn holders() -> [Holder; 3] {
    [
        holder(NODE_A, "a"),
        holder(NODE_B, "b"),
        holder(NODE_C, "c"),
    ]
}

fn scope(name: &str) -> PlacementScope {
    PlacementScope {
        deployment: dep(),
        tenant: TenantId::try_from(Box::<str>::from("t")).expect("valid tenant"),
        actor: ScopedActorId {
            controller: CONTROLLER
                .parse::<PrincipalAid>()
                .expect("valid controller AID"),
            name: ActorName::try_from(Box::<str>::from(name)).expect("valid actor name"),
        },
    }
}

fn acquisition(
    scope: PlacementScope,
    holder: Holder,
    mode: GrantAcquisitionMode,
) -> GrantAcquisition {
    let resources = Resources {
        cpu_millis: 1,
        memory_bytes: 1,
    };
    GrantAcquisition {
        scope,
        mode,
        policy: OwnedPlacementPolicy {
            mode: PlacementMode::Automatic,
            family: FamilyPolicy {
                protocol: proto(),
                durability: Durability::Durable,
                resources,
                lease_term: nz64(TERM),
                replication: ReplicationMode::SingleWriter,
            },
            affinity: Affinity::default(),
        },
        candidate: OwnedCandidate {
            holder,
            protocols: BTreeSet::from([proto()]),
            durability: Durability::Durable,
            available: resources,
            occupants: BTreeMap::new(),
        },
    }
}

fn freeze_of(id: u64, source: &PlacementClaim, target: &Holder) -> SourceFreeze {
    SourceFreeze::new(nz64(id), source.clone(), target.clone()).expect("distinct target")
}

fn poll_ready<F: Future>(future: F) -> F::Output {
    let mut cx = Context::from_waker(Waker::noop());
    match pin!(future).poll(&mut cx) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("in-memory placement future yielded Pending"),
    }
}

// =============================================================================
// Positive suite and fault injection
// =============================================================================

const fn assert_boundary<T: Send + Sync + Unpin + 'static>() {}

#[test]
fn migration_boundary_types_are_send_sync_unpin_static() {
    assert_boundary::<MigrationRead>();
    assert_boundary::<AbortOutcome>();
    assert_boundary::<AttemptEnd>();
    assert_boundary::<QuiescedImage>();
    assert_boundary::<MigrationRefusal>();
    assert_boundary::<MigrationPortError<Cause>>();
}

#[tokio::test]
async fn reference_fixture_passes_every_migration_law() {
    run_migration_conformance(&ReferencePlacementFixture::standard())
        .await
        .expect("the reference authority satisfies MIG-01/02/03/06");
    let codes: Vec<String> = MigrationLaw::ALL.iter().map(ToString::to_string).collect();
    assert_eq!(codes, ["MIG-01", "MIG-02", "MIG-03", "MIG-06"]);
}

/// Run every migration law through `Arc<A>`, which must delegate the port unchanged.
struct SharedFixture;

impl PlacementFixture for SharedFixture {
    type Authority = Arc<ReferencePlacementAuthority>;
    type Clock = ReferencePlacementAuthority;
    type Error = ReferencePlacementFixtureError;

    fn open(&self) -> impl Future<Output = Result<Self::Authority, Self::Error>> + Send {
        ready(Ok(Arc::new(ReferencePlacementAuthority::standard())))
    }

    fn clock(&self, authority: &Self::Authority) -> Self::Clock {
        ReferencePlacementAuthority::clone(authority)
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

#[tokio::test]
async fn shared_authority_passes_every_migration_law() {
    run_migration_conformance(&SharedFixture)
        .await
        .expect("Arc<A> delegates MIG-01/02/03/06");
}

/// One trace through a delegating wrapper: freeze, a rival refused, record, abort, read.
async fn delegation_trace<Authority: MigrationAuthorityPort>(
    authority: &Authority,
    sc: &PlacementScope,
) {
    let [a, b, c] = holders();
    let source = authority
        .acquire(acquisition(sc.clone(), a, GrantAcquisitionMode::Acquire))
        .await
        .expect("hold")
        .into_claim();
    let freeze = freeze_of(1, &source, &b);
    authority.freeze(freeze.clone()).await.expect("freeze");
    assert!(matches!(
        authority.freeze(freeze_of(2, &source, &c)).await,
        Err(MigrationPortError::Refused(MigrationRefusal::AlreadyActive { active }))
            if active == freeze.id()
    ));
    assert_eq!(
        authority
            .record_quiescence(&freeze, StreamVersion::new(3))
            .await
            .expect("record"),
        QuiescedImage {
            migration: freeze.id(),
            recovery: StreamVersion::new(3),
        }
    );
    assert_eq!(
        authority.abort(&freeze).await.expect("abort"),
        AbortOutcome::Reopened
    );
    assert_eq!(
        authority.migration(sc).await.expect("read"),
        MigrationRead {
            active: None,
            last: Some(AttemptEnd::Aborted(freeze)),
            handoff: None,
        }
    );
}

#[tokio::test]
async fn both_placement_modes_delegate_the_migration_port() {
    let [a, ..] = holders();
    delegation_trace(
        &PlacementAuthorityMode::local(dep(), a.clone()),
        &scope("local"),
    )
    .await;

    let authoritative = ReferencePlacementAuthority::standard();
    authoritative
        .membership()
        .set_member(dep(), a, MemberEligibility::Eligible)
        .expect("admit");
    delegation_trace(
        &PlacementAuthorityMode::Authoritative(authoritative),
        &scope("authoritative"),
    )
    .await;
}

fn unavailable<T>(
    outcome: &Result<T, MigrationPortError<PlacementFaultError<Infallible>>>,
) -> bool {
    matches!(
        outcome,
        Err(MigrationPortError::Placement(
            PlacementPortError::Unavailable(PlacementFaultError::InjectedUnavailable)
        ))
    )
}

#[tokio::test]
async fn fault_injection_conserves_unavailable_and_uncertain_migration_outcomes() {
    let authority = ReferencePlacementAuthority::standard();
    let [a, b, _] = holders();
    authority
        .membership()
        .set_member(dep(), a.clone(), MemberEligibility::Eligible)
        .expect("admit");
    let sc = scope("faults");
    let source = authority
        .acquire(acquisition(sc.clone(), a, GrantAcquisitionMode::Acquire))
        .await
        .expect("hold")
        .into_claim();
    let freeze = freeze_of(1, &source, &b);
    let recovery = StreamVersion::new(3);

    authority.set_fault_mode(PlacementFaultMode::Unavailable);
    assert!(unavailable(&authority.freeze(freeze.clone()).await));
    assert!(matches!(
        authority.migration(&sc).await,
        Err(PlacementPortError::Unavailable(
            PlacementFaultError::InjectedUnavailable
        ))
    ));

    authority.set_fault_mode(PlacementFaultMode::UncertainBeforeCommit);
    assert!(matches!(
        authority.freeze(freeze.clone()).await,
        Err(MigrationPortError::Placement(
            PlacementPortError::Uncertain(PlacementFaultError::InjectedUncertainty)
        ))
    ));
    assert_eq!(authority.migration(&sc).await.expect("read").active, None);

    authority.set_fault_mode(PlacementFaultMode::UncertainAfterCommit);
    assert!(matches!(
        authority.freeze(freeze.clone()).await,
        Err(MigrationPortError::Placement(
            PlacementPortError::Uncertain(PlacementFaultError::InjectedUncertainty)
        ))
    ));

    authority.set_fault_mode(PlacementFaultMode::Unavailable);
    assert!(unavailable(
        &authority.record_quiescence(&freeze, recovery).await
    ));
    authority.set_fault_mode(PlacementFaultMode::UncertainBeforeCommit);
    assert!(matches!(
        authority.record_quiescence(&freeze, recovery).await,
        Err(MigrationPortError::Placement(
            PlacementPortError::Uncertain(PlacementFaultError::InjectedUncertainty)
        ))
    ));
    assert_eq!(
        authority.migration(&sc).await.expect("read").active,
        Some(MigrationStanding::Frozen(freeze.clone()))
    );
    authority.set_fault_mode(PlacementFaultMode::UncertainAfterCommit);
    assert!(matches!(
        authority.record_quiescence(&freeze, recovery).await,
        Err(MigrationPortError::Placement(
            PlacementPortError::Uncertain(PlacementFaultError::InjectedUncertainty)
        ))
    ));
    assert_eq!(
        authority.migration(&sc).await.expect("read").active,
        Some(MigrationStanding::Quiesced {
            freeze: freeze.clone(),
            recovery,
        })
    );

    assert!(matches!(
        authority.abort(&freeze).await,
        Err(MigrationPortError::Placement(
            PlacementPortError::Uncertain(PlacementFaultError::InjectedUncertainty)
        ))
    ));

    authority.set_fault_mode(PlacementFaultMode::PassThrough);
    assert_eq!(
        authority.migration(&sc).await.expect("read").last,
        Some(AttemptEnd::Aborted(freeze.clone()))
    );
    assert_eq!(
        authority.abort(&freeze).await.expect("retry"),
        AbortOutcome::Reopened
    );
}

#[test]
fn freeze_scope_hook_keeps_its_refusals_and_maps_only_new_slot_conditions() {
    let authority = ReferencePlacementAuthority::standard();
    let [a, b, c] = holders();
    authority
        .membership()
        .set_member(dep(), a.clone(), MemberEligibility::Eligible)
        .expect("admit");
    let sc = scope("hook");
    let grant =
        poll_ready(authority.acquire(acquisition(sc.clone(), a, GrantAcquisitionMode::Acquire)))
            .expect("hold");
    let expires_at = grant.expires_at();
    let source = grant.into_claim();
    let first = freeze_of(1, &source, &b);
    let read = || poll_ready(authority.migration(&sc)).expect("read");

    authority.unfreeze_scope(&sc);
    assert_eq!(read(), MigrationRead::default());
    assert_eq!(authority.freeze_scope(first.clone()), Ok(()));
    assert_eq!(authority.freeze_scope(first.clone()), Ok(()));
    assert_eq!(
        authority.freeze_scope(freeze_of(2, &source, &c)),
        Err(PlacementReadError::Migration(
            MigrationRefusal::AlreadyActive { active: first.id() }
        ))
    );
    let aborted = MigrationRead {
        active: None,
        last: Some(AttemptEnd::Aborted(first.clone())),
        handoff: None,
    };
    authority.unfreeze_scope(&sc);
    assert_eq!(read(), aborted);
    authority.unfreeze_scope(&sc);
    assert_eq!(read(), aborted);
    assert_eq!(
        authority.freeze_scope(freeze_of(1, &source, &c)),
        Err(PlacementReadError::Migration(
            MigrationRefusal::StaleAttempt {
                high_water: first.id()
            }
        ))
    );

    let second = freeze_of(2, &source, &b);
    assert_eq!(authority.freeze_scope(second.clone()), Ok(()));
    let delta = expires_at
        .0
        .checked_sub(authority.now().0)
        .and_then(NonZeroU64::new)
        .expect("the lease is live");
    let _now = authority.advance_clock_by(delta).expect("advance");
    assert_eq!(
        authority.freeze_scope(second),
        Err(PlacementReadError::WrongScope)
    );
}

// =============================================================================
// One injected defect per law
// =============================================================================

#[derive(Clone, Copy, Debug)]
enum Defect {
    FreezeOverwritesActive,
    AbortIgnoresLast,
    ReopenUnderOtherAttempt,
    ReopenExpiredSource,
    #[cfg(feature = "durable")]
    ReopenUnderPendingTransfer,
    CommitLeavesActive,
    AcceptRegressedRecord,
}

#[derive(Clone)]
struct DefectiveAuthority {
    inner: ReferencePlacementAuthority,
    defect: Defect,
    stale: Arc<Mutex<BTreeMap<PlacementScope, MigrationStanding>>>,
}

type Cause = <ReferencePlacementAuthority as PlacementAuthorityPort>::Error;

impl DefectiveAuthority {
    fn new(defect: Defect) -> Self {
        Self {
            inner: ReferencePlacementAuthority::standard(),
            defect,
            stale: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    /// Remember the standing a commit should have ended, so `migration` keeps reporting it.
    async fn keep_active(&self, scope: &PlacementScope) {
        if matches!(self.defect, Defect::CommitLeavesActive)
            && let Ok(MigrationRead {
                active: Some(standing),
                ..
            }) = self.inner.migration(scope).await
        {
            self.stale.lock().insert(scope.clone(), standing);
        }
    }
}

impl AuthorityClock for DefectiveAuthority {
    fn now(&self) -> AuthorityTime {
        self.inner.now()
    }
}

impl PlacementAuthorityPort for DefectiveAuthority {
    type Error = Cause;

    async fn acquire(
        &self,
        request: GrantAcquisition,
    ) -> Result<PlacementGrant, PlacementPortError<Cause>> {
        let scope = request.scope.clone();
        self.keep_active(&scope).await;
        self.inner.acquire(request).await
    }

    fn renew(
        &self,
        request: GrantRenewal,
    ) -> impl Future<Output = Result<PlacementGrant, PlacementPortError<Cause>>> + Send + '_ {
        self.inner.renew(request)
    }

    async fn release(
        &self,
        claim: &PlacementClaim,
    ) -> Result<OwnershipEpoch, PlacementPortError<Cause>> {
        self.keep_active(&claim.scope).await;
        self.inner.release(claim).await
    }

    fn observe<'a>(
        &'a self,
        scope: &'a PlacementScope,
    ) -> impl Future<Output = Result<PlacementRead, PlacementPortError<Cause>>> + Send + 'a {
        PlacementAuthorityPort::observe(&self.inner, scope)
    }
}

impl MigrationAuthorityPort for DefectiveAuthority {
    async fn freeze(&self, freeze: SourceFreeze) -> Result<(), MigrationPortError<Cause>> {
        match self.inner.freeze(freeze.clone()).await {
            Err(MigrationPortError::Refused(MigrationRefusal::AlreadyActive { .. }))
                if matches!(self.defect, Defect::FreezeOverwritesActive) =>
            {
                self.inner.unfreeze_scope(&freeze.source().scope);
                self.inner.freeze(freeze).await
            }
            outcome => outcome,
        }
    }

    async fn record_quiescence(
        &self,
        freeze: &SourceFreeze,
        recovery: StreamVersion,
    ) -> Result<QuiescedImage, MigrationPortError<Cause>> {
        match self.inner.record_quiescence(freeze, recovery).await {
            Err(MigrationPortError::Refused(MigrationRefusal::QuiescenceRegressed {
                offered,
                ..
            })) if matches!(self.defect, Defect::AcceptRegressedRecord) => Ok(QuiescedImage {
                migration: freeze.id(),
                recovery: offered,
            }),
            outcome => outcome,
        }
    }

    async fn abort(
        &self,
        freeze: &SourceFreeze,
    ) -> Result<AbortOutcome, MigrationPortError<Cause>> {
        let before = self
            .inner
            .migration(&freeze.source().scope)
            .await
            .map_err(MigrationPortError::Placement)?;
        let active = before.active.as_ref().map(MigrationStanding::freeze);
        if matches!(self.defect, Defect::AbortIgnoresLast) && active != Some(freeze) {
            return Err(MigrationPortError::Refused(
                MigrationRefusal::WrongAttempt {
                    active: active.map(SourceFreeze::id),
                },
            ));
        }
        match (self.defect, self.inner.abort(freeze).await) {
            (
                Defect::ReopenUnderOtherAttempt,
                Err(MigrationPortError::Refused(MigrationRefusal::WrongAttempt {
                    active: Some(_),
                })),
            )
            | (Defect::ReopenExpiredSource, Ok(AbortOutcome::SourceEnded(_))) => {
                Ok(AbortOutcome::Reopened)
            }
            #[cfg(feature = "durable")]
            (
                Defect::ReopenUnderPendingTransfer,
                Err(MigrationPortError::Refused(MigrationRefusal::TransferPending)),
            ) => {
                self.inner.unfreeze_scope(&freeze.source().scope);
                Ok(AbortOutcome::Reopened)
            }
            (_, outcome) => outcome,
        }
    }

    async fn migration(
        &self,
        scope: &PlacementScope,
    ) -> Result<MigrationRead, PlacementPortError<Cause>> {
        let mut read = self.inner.migration(scope).await?;
        if let Some(standing) = self.stale.lock().get(scope) {
            read.active = Some(standing.clone());
        }
        Ok(read)
    }
}

#[cfg(feature = "durable")]
impl Assignments<String> for DefectiveAuthority {
    type Error = InMemoryAssignmentError;

    fn reserve(
        &self,
        request: AssignmentRequest<'_, String>,
    ) -> impl Future<Output = Result<Assignment, Self::Error>> + Send {
        self.inner.reserve(request)
    }

    fn observe(
        &self,
        claim: &PlacementClaim,
    ) -> impl Future<Output = Result<PlacementRead, Self::Error>> + Send {
        Assignments::observe(&self.inner, claim)
    }

    fn confirm(
        &self,
        assignment: Assignment,
        epoch: OwnershipEpoch,
    ) -> impl Future<Output = Result<PlacementClaim, Self::Error>> + Send {
        self.inner.confirm(assignment, epoch)
    }
}

struct DefectiveFixture {
    defect: Defect,
}

impl PlacementFixture for DefectiveFixture {
    type Authority = DefectiveAuthority;
    type Clock = DefectiveAuthority;
    type Error = ReferencePlacementFixtureError;

    fn open(&self) -> impl Future<Output = Result<Self::Authority, Self::Error>> + Send {
        ready(Ok(DefectiveAuthority::new(self.defect)))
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
async fn each_injected_defect_fails_its_migration_law() {
    let cases = [
        (
            Defect::FreezeOverwritesActive,
            MigrationLaw::Mig01FreezeExclusivity,
        ),
        (
            Defect::AcceptRegressedRecord,
            MigrationLaw::Mig02QuiescenceRecord,
        ),
        (
            Defect::AbortIgnoresLast,
            MigrationLaw::Mig03CommitsEndAttempt,
        ),
        (
            Defect::ReopenUnderOtherAttempt,
            MigrationLaw::Mig03CommitsEndAttempt,
        ),
        (
            Defect::ReopenExpiredSource,
            MigrationLaw::Mig03CommitsEndAttempt,
        ),
        (
            Defect::CommitLeavesActive,
            MigrationLaw::Mig03CommitsEndAttempt,
        ),
        (Defect::CommitLeavesActive, MigrationLaw::Mig06ReadCoherence),
    ];
    for (defect, law) in cases {
        let outcome = run_migration_law(&DefectiveFixture { defect }, law).await;
        assert!(
            matches!(
                &outcome,
                Err(MigrationConformanceFailure::InvariantViolated { law: failed, .. }) if *failed == law
            ),
            "{defect:?} did not violate {law}: {outcome:?}"
        );
    }
}

/// The overwrite inversion really overwrites: a higher-id rival replaces the active attempt.
#[tokio::test]
async fn freeze_overwrite_fails_mig01_by_replacing_the_active_attempt() {
    let outcome = run_migration_law(
        &DefectiveFixture {
            defect: Defect::FreezeOverwritesActive,
        },
        MigrationLaw::Mig01FreezeExclusivity,
    )
    .await;
    assert!(
        matches!(
            &outcome,
            Err(MigrationConformanceFailure::InvariantViolated { detail, .. })
                if detail.starts_with("freeze of a higher id while another attempt is active returned Ok(())")
        ),
        "{outcome:?}"
    );
}

// =============================================================================
// MIG-03 under a pending durable transfer
// =============================================================================

#[cfg(feature = "durable")]
fn refused<T: Debug>(
    call: &str,
    outcome: Result<T, MigrationPortError<Cause>>,
    expected: MigrationRefusal,
) -> Result<(), String> {
    match outcome {
        Err(MigrationPortError::Refused(refusal)) if refusal == expected => Ok(()),
        other => Err(format!(
            "{call} returned {other:?}, expected refusal {expected:?}"
        )),
    }
}

#[cfg(feature = "durable")]
fn same<T: PartialEq + Debug>(what: &str, actual: &T, expected: &T) -> Result<(), String> {
    if actual == expected {
        Ok(())
    } else {
        Err(format!("{what} was {actual:?}, expected {expected:?}"))
    }
}

/// What `abort` must report for `source` once its attempt has ended.
#[cfg(feature = "durable")]
async fn reopening<Authority: PlacementAuthorityPort>(
    authority: &Authority,
    source: &PlacementClaim,
) -> Result<AbortOutcome, String> {
    let observed = PlacementAuthorityPort::observe(authority, &source.scope)
        .await
        .map_err(|error| format!("observe: {error:?}"))?;
    Ok(observed
        .check_claim(source)
        .map_or_else(AbortOutcome::SourceEnded, |()| AbortOutcome::Reopened))
}

#[cfg(feature = "durable")]
async fn hold<Authority: PlacementAuthorityPort>(
    authority: &Authority,
    sc: &PlacementScope,
    holder: Holder,
) -> Result<PlacementGrant, String> {
    authority
        .acquire(acquisition(
            sc.clone(),
            holder,
            GrantAcquisitionMode::Acquire,
        ))
        .await
        .map_err(|error| format!("hold: {error:?}"))
}

#[cfg(feature = "durable")]
async fn reserve_for<Authority>(
    authority: &Authority,
    sc: &PlacementScope,
    holder: &Holder,
) -> Result<Assignment, String>
where
    Authority: Assignments<String, Error = InMemoryAssignmentError>,
{
    let id = String::from("entity");
    authority
        .reserve(AssignmentRequest {
            id: &id,
            scope: sc,
            family: &proto(),
            holder,
        })
        .await
        .map_err(|error| format!("reserve: {error:?}"))
}

#[cfg(feature = "durable")]
async fn read_of<Authority: MigrationAuthorityPort>(
    authority: &Authority,
    sc: &PlacementScope,
) -> Result<MigrationRead, String> {
    authority
        .migration(sc)
        .await
        .map_err(|error| format!("read: {error:?}"))
}

/// An ended attempt under another holder's pending transfer: `abort` refuses `TransferPending`
/// before its idempotent retry (abort rule 3 before rule 4), and a new `freeze` refuses too.
#[cfg(feature = "durable")]
async fn ended_attempt_under_pending_transfer<Authority>(
    authority: &Authority,
) -> Result<(), String>
where
    Authority: MigrationAuthorityPort
        + PlacementAuthorityPort<Error = Cause>
        + Assignments<String, Error = InMemoryAssignmentError>,
{
    let [a, b, c] = holders();
    let sc = scope("transfer-ended");
    let source = hold(authority, &sc, a).await?.into_claim();
    let first = freeze_of(1, &source, &b);
    authority
        .freeze(first.clone())
        .await
        .map_err(|error| format!("freeze: {error:?}"))?;
    let reopened = authority
        .abort(&first)
        .await
        .map_err(|error| format!("abort: {error:?}"))?;
    same("abort of a live source", &reopened, &AbortOutcome::Reopened)?;
    let assignment = reserve_for(authority, &sc, &b).await?;
    refused(
        "abort of an ended attempt under a pending transfer",
        authority.abort(&first).await,
        MigrationRefusal::TransferPending,
    )?;
    refused(
        "freeze of a new attempt under a pending transfer",
        authority.freeze(freeze_of(2, &source, &c)).await,
        MigrationRefusal::TransferPending,
    )?;
    let epoch = assignment.target().epoch;
    authority
        .confirm(assignment, epoch)
        .await
        .map_err(|error| format!("confirm: {error:?}"))?;
    let expected = MigrationRead {
        active: None,
        last: Some(AttemptEnd::Aborted(first.clone())),
        handoff: None,
    };
    same(
        "read after the confirm",
        &read_of(authority, &sc).await?,
        &expected,
    )?;
    let ended = reopening(authority, &source).await?;
    same(
        "abort after the transfer",
        &authority
            .abort(&first)
            .await
            .map_err(|error| format!("{error:?}")),
        &Ok(ended),
    )
}

/// An active attempt under the lapse successor's pending transfer: `freeze` (exact retry or new
/// attempt) and `abort` refuse `TransferPending`, the `confirm` ends the attempt once, and a
/// retried `confirm` does not end the next attempt.
#[cfg(feature = "durable")]
async fn active_attempt_under_pending_transfer<Fixture>(
    fixture: &Fixture,
    authority: &Fixture::Authority,
) -> Result<(), String>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort
        + PlacementAuthorityPort<Error = Cause>
        + Assignments<String, Error = InMemoryAssignmentError>,
{
    let [a, b, c] = holders();
    let sc = scope("transfer-active");
    let grant = hold(authority, &sc, a).await?;
    let expires_at = grant.expires_at();
    let source = grant.into_claim();
    let first = freeze_of(1, &source, &b);
    authority
        .freeze(first.clone())
        .await
        .map_err(|error| format!("freeze: {error:?}"))?;
    let now = fixture.clock(authority).now();
    let delta = expires_at
        .0
        .checked_sub(now.0)
        .and_then(NonZeroU64::new)
        .ok_or_else(|| format!("clock {now:?} already reached {expires_at:?}"))?;
    fixture
        .advance_clock_by(authority, delta)
        .await
        .map_err(|error| format!("advance: {error:?}"))?;
    let assignment = reserve_for(authority, &sc, &c).await?;
    refused(
        "exact freeze retry under a pending transfer",
        authority.freeze(first.clone()).await,
        MigrationRefusal::TransferPending,
    )?;
    refused(
        "freeze of a new attempt under a pending transfer",
        authority.freeze(freeze_of(2, &source, &b)).await,
        MigrationRefusal::TransferPending,
    )?;
    refused(
        "abort of the active attempt under a pending transfer",
        authority.abort(&first).await,
        MigrationRefusal::TransferPending,
    )?;
    let epoch = assignment.target().epoch;
    let successor = authority
        .confirm(assignment.clone(), epoch)
        .await
        .map_err(|error| format!("confirm: {error:?}"))?;
    let overtaken = AttemptEnd::Overtaken {
        freeze: first.clone(),
        epoch,
    };
    let expected = MigrationRead {
        active: None,
        last: Some(overtaken.clone()),
        handoff: None,
    };
    same(
        "read after the confirm",
        &read_of(authority, &sc).await?,
        &expected,
    )?;
    let ended = reopening(authority, &source).await?;
    same(
        "abort after the transfer",
        &authority
            .abort(&first)
            .await
            .map_err(|error| format!("{error:?}")),
        &Ok(ended),
    )?;
    let second = freeze_of(2, &successor, &b);
    authority
        .freeze(second.clone())
        .await
        .map_err(|error| format!("freeze of the next attempt: {error:?}"))?;
    let retried = authority
        .confirm(assignment, epoch)
        .await
        .map_err(|error| format!("confirm retry: {error:?}"))?;
    same("confirm retry", &retried, &successor)?;
    let expected = MigrationRead {
        active: Some(MigrationStanding::Frozen(second)),
        last: Some(overtaken),
        handoff: None,
    };
    same(
        "read after the confirm retry",
        &read_of(authority, &sc).await?,
        &expected,
    )
}

#[cfg(feature = "durable")]
async fn transfer_pending_refusals<Fixture>(fixture: &Fixture) -> Result<(), String>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort
        + PlacementAuthorityPort<Error = Cause>
        + Assignments<String, Error = InMemoryAssignmentError>,
{
    let authority = fixture
        .open()
        .await
        .map_err(|error| format!("open: {error:?}"))?;
    for member in holders() {
        fixture
            .set_member_eligibility(&authority, &dep(), &member, MemberEligibility::Eligible)
            .await
            .map_err(|error| format!("admit: {error:?}"))?;
    }
    ended_attempt_under_pending_transfer(&authority).await?;
    active_attempt_under_pending_transfer(fixture, &authority).await
}

#[cfg(feature = "durable")]
#[tokio::test]
async fn pending_transfer_refuses_freeze_and_abort_and_its_confirm_ends_the_attempt_once() {
    transfer_pending_refusals(&ReferencePlacementFixture::standard())
        .await
        .expect("MIG-03 under a pending transfer");

    let outcome = transfer_pending_refusals(&DefectiveFixture {
        defect: Defect::ReopenUnderPendingTransfer,
    })
    .await;
    assert!(
        outcome.as_ref().is_err_and(|detail| detail.starts_with(
            "abort of an ended attempt under a pending transfer returned Ok(Reopened)"
        )),
        "{outcome:?}"
    );
}

// =============================================================================
// prop_: every interleaving with acquire, renew, release, reserve and confirm
// =============================================================================

#[derive(Clone, Debug)]
enum Op {
    /// Freeze a new attempt: `id == 0` takes the id just above the high-water mark, otherwise
    /// `IDS[id - 1]`.
    Freeze {
        id: usize,
        target: usize,
    },
    Record {
        version: usize,
    },
    /// Abort the latest attempt (`back == 1`) or an older one (`2`, `3`).
    Abort {
        back: usize,
    },
    Acquire {
        holder: usize,
    },
    Supersede {
        holder: usize,
    },
    Refreeze,
    Renew,
    Release,
    Advance {
        delta: u64,
    },
    #[cfg(feature = "durable")]
    Reserve {
        holder: usize,
    },
    #[cfg(feature = "durable")]
    Confirm,
}

const IDS: [u64; 5] = [1, 2, 3, u64::MAX - 1, u64::MAX];
const VERSIONS: [u64; 3] = [0, 1, u64::MAX];

fn core_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (0_usize..=IDS.len(), 0_usize..3).prop_map(|(id, target)| Op::Freeze { id, target }),
        1 => Just(Op::Refreeze),
        2 => (0_usize..3).prop_map(|version| Op::Record { version }),
        4 => (1_usize..=3).prop_map(|back| Op::Abort { back }),
        2 => (0_usize..3).prop_map(|holder| Op::Acquire { holder }),
        1 => (0_usize..3).prop_map(|holder| Op::Supersede { holder }),
        1 => Just(Op::Renew),
        1 => Just(Op::Release),
        1 => prop_oneof![Just(TERM - 1), Just(TERM), Just(1_u64)]
            .prop_map(|delta| Op::Advance { delta }),
    ]
}

#[cfg(feature = "durable")]
fn transfer_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        1 => (0_usize..3).prop_map(|holder| Op::Reserve { holder }),
        2 => Just(Op::Confirm),
    ]
}

#[cfg(not(feature = "durable"))]
fn transfer_op() -> impl Strategy<Value = Op> {
    core_op()
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![17 => core_op(), 3 => transfer_op()]
}

/// The interleaving model: what the authority must report after each call.
#[derive(Default)]
struct Model {
    claim: Option<PlacementClaim>,
    attempts: Vec<SourceFreeze>,
    high_water: Option<MigrationId>,
    #[cfg(feature = "durable")]
    pending: Option<Assignment>,
    #[cfg(feature = "durable")]
    confirmed: Option<Assignment>,
}

impl Model {
    #[cfg(feature = "durable")]
    const fn transfer_pending(&self) -> bool {
        self.pending.is_some()
    }

    #[cfg(not(feature = "durable"))]
    #[expect(
        clippy::unused_self,
        reason = "a transfer exists only with the durable feature; the model keeps one call shape"
    )]
    const fn transfer_pending(&self) -> bool {
        false
    }
}

type Expected<T> = Result<T, MigrationRefusal>;

fn read(authority: &InMemoryPlacementAuthority, sc: &PlacementScope) -> MigrationRead {
    poll_ready(authority.migration(sc)).expect("in-memory read")
}

fn observe(authority: &InMemoryPlacementAuthority, sc: &PlacementScope) -> PlacementRead {
    poll_ready(PlacementAuthorityPort::observe(authority, sc)).expect("in-memory observe")
}

fn active_freeze(read: &MigrationRead) -> Option<&SourceFreeze> {
    read.active.as_ref().map(MigrationStanding::freeze)
}

/// Split an in-memory migration outcome into its value or refusal; the in-memory port has no other error.
fn settled<T>(outcome: Result<T, MigrationPortError>) -> Result<Expected<T>, TestCaseError> {
    match outcome {
        Ok(value) => Ok(Ok(value)),
        Err(MigrationPortError::Refused(refusal)) => Ok(Err(refusal)),
        Err(MigrationPortError::Placement(error)) => Err(TestCaseError::fail(format!(
            "in-memory migration port failed: {error:?}"
        ))),
    }
}

/// A commit under an active attempt ends it as `Overtaken` at the committed epoch; otherwise
/// the attempt record is untouched.
fn check_commit(
    before: &MigrationRead,
    after: &MigrationRead,
    epoch: OwnershipEpoch,
) -> Result<(), TestCaseError> {
    prop_assert_eq!(&after.active, &None);
    let expected = active_freeze(before).map_or_else(
        || before.last.clone(),
        |freeze| {
            Some(AttemptEnd::Overtaken {
                freeze: freeze.clone(),
                epoch,
            })
        },
    );
    prop_assert_eq!(&after.last, &expected);
    Ok(())
}

/// `freeze` rules in order: `TransferPending`, exact retry, `AlreadyActive`, `StaleAttempt`, fence.
fn freeze_step(
    authority: &InMemoryPlacementAuthority,
    sc: &PlacementScope,
    model: &mut Model,
    before: &MigrationRead,
    freeze: SourceFreeze,
) -> Result<(), TestCaseError> {
    let fence = observe(authority, sc).check_claim(freeze.source());
    let active = active_freeze(before);
    let expected: Expected<()> = if model.transfer_pending() {
        Err(MigrationRefusal::TransferPending)
    } else if active == Some(&freeze) {
        Ok(())
    } else if let Some(active) = active {
        Err(MigrationRefusal::AlreadyActive {
            active: active.id(),
        })
    } else if let Some(high_water) = model.high_water.filter(|mark| freeze.id() <= *mark) {
        Err(MigrationRefusal::StaleAttempt { high_water })
    } else {
        fence.map_err(MigrationRefusal::Fence)
    };
    let outcome = settled(poll_ready(authority.freeze(freeze.clone())))?;
    prop_assert_eq!(&outcome, &expected);
    let after = read(authority, sc);
    if outcome.is_ok() && active != Some(&freeze) {
        let begun = MigrationRead {
            active: Some(MigrationStanding::Frozen(freeze.clone())),
            ..before.clone()
        };
        prop_assert_eq!(&after, &begun);
        model.high_water = Some(freeze.id());
        model.attempts.push(freeze);
    } else {
        prop_assert_eq!(&after, before);
    }
    Ok(())
}

/// `record_quiescence` of the latest attempt: first record wins, a lower retry is refused.
fn record_step(
    authority: &InMemoryPlacementAuthority,
    sc: &PlacementScope,
    before: &MigrationRead,
    freeze: &SourceFreeze,
    offered: StreamVersion,
) -> Result<(), TestCaseError> {
    let fence = observe(authority, sc).check_claim(freeze.source());
    let image = |recovery| QuiescedImage {
        migration: freeze.id(),
        recovery,
    };
    let (expected, standing) = match &before.active {
        Some(MigrationStanding::Frozen(active)) if active == freeze => match fence {
            Ok(()) => (
                Ok(image(offered)),
                Some(MigrationStanding::Quiesced {
                    freeze: freeze.clone(),
                    recovery: offered,
                }),
            ),
            Err(refusal) => (Err(MigrationRefusal::Fence(refusal)), before.active.clone()),
        },
        Some(MigrationStanding::Quiesced {
            freeze: active,
            recovery,
        }) if active == freeze => (
            if offered >= *recovery {
                Ok(image(*recovery))
            } else {
                Err(MigrationRefusal::QuiescenceRegressed {
                    recorded: *recovery,
                    offered,
                })
            },
            before.active.clone(),
        ),
        Some(_) | None => (
            Err(MigrationRefusal::WrongAttempt {
                active: active_freeze(before).map(SourceFreeze::id),
            }),
            before.active.clone(),
        ),
    };
    let outcome = settled(poll_ready(authority.record_quiescence(freeze, offered)))?;
    prop_assert_eq!(&outcome, &expected);
    let recorded = MigrationRead {
        active: standing,
        ..before.clone()
    };
    prop_assert_eq!(&read(authority, sc), &recorded);
    Ok(())
}

/// `abort` rules 2–6 (Step 1 records no cutover): another active attempt, a pending transfer,
/// an idempotent retry, the active attempt, otherwise `WrongAttempt { active: None }`.
fn abort_step(
    authority: &InMemoryPlacementAuthority,
    sc: &PlacementScope,
    model: &Model,
    before: &MigrationRead,
    freeze: &SourceFreeze,
) -> Result<(), TestCaseError> {
    let reopen = observe(authority, sc)
        .check_claim(freeze.source())
        .map_or_else(AbortOutcome::SourceEnded, |()| AbortOutcome::Reopened);
    let retry = matches!(
        &before.last,
        Some(AttemptEnd::Aborted(ended) | AttemptEnd::Overtaken { freeze: ended, .. })
            if ended == freeze
    );
    let (expected, after): (Expected<AbortOutcome>, MigrationRead) = match active_freeze(before) {
        Some(active) if active != freeze => (
            Err(MigrationRefusal::WrongAttempt {
                active: Some(active.id()),
            }),
            before.clone(),
        ),
        _ if model.transfer_pending() => (Err(MigrationRefusal::TransferPending), before.clone()),
        _ if retry => (Ok(reopen), before.clone()),
        Some(_) => (
            Ok(reopen),
            MigrationRead {
                active: None,
                last: Some(AttemptEnd::Aborted(freeze.clone())),
                handoff: before.handoff.clone(),
            },
        ),
        None => (
            Err(MigrationRefusal::WrongAttempt { active: None }),
            before.clone(),
        ),
    };
    let outcome = settled(poll_ready(authority.abort(freeze)))?;
    prop_assert_eq!(&outcome, &expected);
    prop_assert_eq!(&read(authority, sc), &after);
    Ok(())
}

/// A reservation changes no attempt; only its `confirm` commits.
#[cfg(feature = "durable")]
fn reserve_step(
    authority: &InMemoryPlacementAuthority,
    sc: &PlacementScope,
    model: &mut Model,
    before: &MigrationRead,
    holder: &Holder,
) -> Result<(), TestCaseError> {
    let id = String::from("entity");
    let reserved = poll_ready(authority.reserve(AssignmentRequest {
        id: &id,
        scope: sc,
        family: &proto(),
        holder,
    }));
    prop_assert_eq!(&read(authority, sc), before);
    if let Ok(assignment) = reserved {
        model.pending = Some(assignment);
    }
    Ok(())
}

/// The pending transfer's `confirm` ends the active attempt once; a retried `confirm` of an
/// already-confirmed transfer ends nothing.
#[cfg(feature = "durable")]
fn confirm_step(
    authority: &InMemoryPlacementAuthority,
    sc: &PlacementScope,
    model: &mut Model,
    before: &MigrationRead,
) -> Result<(), TestCaseError> {
    if let Some(assignment) = model.pending.take() {
        let epoch = assignment.target().epoch;
        let confirmed = poll_ready(authority.confirm(assignment.clone(), epoch));
        prop_assert!(
            confirmed.is_ok(),
            "confirm of the pending transfer: {:?}",
            confirmed
        );
        check_commit(before, &read(authority, sc), epoch)?;
        model.claim = confirmed.ok();
        model.confirmed = Some(assignment);
    } else if let Some(assignment) = model.confirmed.clone() {
        let epoch = assignment.target().epoch;
        let _retried = poll_ready(authority.confirm(assignment, epoch));
        prop_assert_eq!(&read(authority, sc), before);
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn prop_migration_attempts_end_once_and_never_reopen_under_another(
        ops in prop::collection::vec(op(), 1..40)
    ) {
        let membership = StaticMembership::standard();
        let members = holders();
        for member in &members {
            membership.set_member(dep(), member.clone(), MemberEligibility::Eligible).expect("admit");
        }
        let authority = InMemoryPlacementAuthority::standard(membership);
        let sc = scope("prop");
        let held = poll_ready(authority.acquire(acquisition(sc.clone(), members[0].clone(), GrantAcquisitionMode::Acquire)))
            .expect("the scope starts held");
        let mut model = Model { claim: Some(held.into_claim()), ..Model::default() };

        for op in ops {
            let before = read(&authority, &sc);
            match op {
                Op::Freeze { id, target } => {
                    let Some(source) = model.claim.clone() else { continue };
                    let next = model.high_water.map_or(Some(1), |mark| mark.get().get().checked_add(1));
                    let Some(raw) = id.checked_sub(1).map_or(next, |index| IDS.get(index).copied()) else { continue };
                    let Ok(freeze) = SourceFreeze::new(nz64(raw), source, members[target].clone()) else {
                        continue;
                    };
                    freeze_step(&authority, &sc, &mut model, &before, freeze)?;
                }
                Op::Refreeze => {
                    let Some(freeze) = model.attempts.last().cloned() else { continue };
                    freeze_step(&authority, &sc, &mut model, &before, freeze)?;
                }
                Op::Record { version } => {
                    let Some(freeze) = model.attempts.last().cloned() else { continue };
                    record_step(&authority, &sc, &before, &freeze, StreamVersion::new(VERSIONS[version]))?;
                }
                Op::Abort { back } => {
                    let Some(freeze) = model.attempts.len().checked_sub(back).and_then(|index| model.attempts.get(index)).cloned() else { continue };
                    abort_step(&authority, &sc, &model, &before, &freeze)?;
                }
                Op::Acquire { holder } | Op::Supersede { holder } => {
                    let mode = match (&op, &model.claim) {
                        (Op::Supersede { .. }, Some(expected)) => GrantAcquisitionMode::Supersede { expected: expected.clone() },
                        _ => GrantAcquisitionMode::Acquire,
                    };
                    if let Ok(grant) = poll_ready(authority.acquire(acquisition(sc.clone(), members[holder].clone(), mode))) {
                        check_commit(&before, &read(&authority, &sc), grant.claim().epoch)?;
                        model.claim = Some(grant.into_claim());
                    } else {
                        prop_assert_eq!(&read(&authority, &sc), &before);
                    }
                }
                Op::Renew => {
                    let Some(claim) = model.claim.clone() else { continue };
                    let _renewed = poll_ready(authority.renew(GrantRenewal { claim, term: nz64(TERM) }));
                    prop_assert_eq!(&read(&authority, &sc), &before);
                }
                Op::Release => {
                    let Some(claim) = model.claim.clone() else { continue };
                    if let Ok(epoch) = poll_ready(authority.release(&claim)) {
                        check_commit(&before, &read(&authority, &sc), epoch)?;
                    } else {
                        prop_assert_eq!(&read(&authority, &sc), &before);
                    }
                }
                Op::Advance { delta } => {
                    let _now = authority.advance_clock_by(nz64(delta)).expect("advance");
                    prop_assert_eq!(&read(&authority, &sc), &before);
                }
                #[cfg(feature = "durable")]
                Op::Reserve { holder } => reserve_step(&authority, &sc, &mut model, &before, &members[holder])?,
                #[cfg(feature = "durable")]
                Op::Confirm => confirm_step(&authority, &sc, &mut model, &before)?,
            }
            let after = read(&authority, &sc);
            let observed = observe(&authority, &sc);
            let current = observed.row().and_then(|row| match &row.ownership {
                Ownership::Held(lease) => Some(PlacementClaim {
                    scope: row.scope.clone(),
                    holder: lease.holder().clone(),
                    epoch: lease.epoch(),
                }),
                Ownership::Unassigned | Ownership::Vacant(_) => None,
            });
            let expected = active_freeze(&after).filter(|freeze| Some(freeze.source()) == current.as_ref());
            prop_assert_eq!(observed.freeze(), expected);
        }
    }
}
