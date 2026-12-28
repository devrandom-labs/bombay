//! Planned-migration authority protocol (`FAIL-07`, `FAIL-08`, `F-40`, `F-41`): the portable
//! `MIG-01` to `MIG-06` laws on the reference authority, one injected defect per law, fault
//! injection, the durable transfer interleaving, the planned durable handoff, and a `prop_`
//! interleaving property over the in-memory authority.
#![cfg(feature = "conformance")]

use core::convert::Infallible;
use core::fmt::Debug;
use core::future::{Future, ready};
use core::num::NonZeroU64;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bombay::placement::{InMemoryPlacementAuthority, PlacementAuthorityMode, StaticMembership};
use bombay::ports::identity::{ActorName, PrincipalAid};
use bombay::ports::placement::{
    AbortOutcome, Affinity, AttemptEnd, AuthorityClock, AuthorityTime, DeploymentId, Durability,
    FamilyPolicy, GrantAcquisition, GrantAcquisitionMode, GrantRenewal, HandoffRecord, Holder,
    MemberEligibility, MigrationAuthorityPort, MigrationId, MigrationPortError, MigrationRead,
    MigrationRefusal, MigrationStanding, NodeAid, OwnedCandidate, OwnedPlacementPolicy,
    OwnedPlacementRefusal, Ownership, OwnershipEpoch, PlacementAuthorityPort, PlacementClaim,
    PlacementGrant, PlacementMode, PlacementPortError, PlacementRead, PlacementReadError,
    PlacementScope, PlannedHandoff, ProtocolName, QuiescedImage, ReplicationMode, Resources,
    RuntimeSessionId, ScopedActorId, SourceFreeze, StreamVersion, TenantId,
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
    Assignment, AssignmentError, AssignmentRequest, Assignments, AuthorityView, Candidacy,
    Candidate, InMemoryAssignmentError, PlacementPolicy, PlacementRequest,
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

/// The property's members: the three holders and a second session on holder A's node.
fn members() -> [Holder; 4] {
    let [a, b, c] = holders();
    [a, b, c, holder(NODE_A, "a2")]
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
    assert_boundary::<PlannedHandoff>();
    assert_boundary::<HandoffRecord>();
    assert_boundary::<MigrationPortError<Cause>>();
}

#[tokio::test]
async fn reference_fixture_passes_every_migration_law() {
    run_migration_conformance(&ReferencePlacementFixture::standard())
        .await
        .expect("the reference authority satisfies every migration law");
    let codes: Vec<String> = MigrationLaw::ALL.iter().map(ToString::to_string).collect();
    assert_eq!(
        codes,
        ["MIG-01", "MIG-02", "MIG-03", "MIG-04", "MIG-05", "MIG-06"]
    );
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
        .expect("Arc<A> delegates every migration law");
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
    let rival = authority.freeze(freeze_of(2, &source, &c)).await;
    assert!(matches!(
        rival,
        Err(MigrationPortError::Refused(MigrationRefusal::AlreadyActive { active }))
            if active == freeze.id()
    ));
    let image = authority
        .record_quiescence(&freeze, StreamVersion::new(3))
        .await
        .expect("record");
    assert_eq!(
        image,
        QuiescedImage {
            migration: freeze.id(),
            recovery: StreamVersion::new(3),
        }
    );
    let aborted = authority.abort(&freeze).await.expect("abort");
    assert_eq!(aborted, AbortOutcome::Reopened);
    let read = authority.migration(sc).await.expect("read");
    assert_eq!(
        read,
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

type FaultOutcome<T> = Result<T, MigrationPortError<PlacementFaultError<Infallible>>>;

const fn unavailable<T>(outcome: &FaultOutcome<T>) -> bool {
    matches!(
        outcome,
        Err(MigrationPortError::Placement(
            PlacementPortError::Unavailable(PlacementFaultError::InjectedUnavailable)
        ))
    )
}

const fn uncertain<T>(outcome: &FaultOutcome<T>) -> bool {
    matches!(
        outcome,
        Err(MigrationPortError::Placement(
            PlacementPortError::Uncertain(PlacementFaultError::InjectedUncertainty)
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
    let active = || async { authority.migration(&sc).await.expect("read").active };

    authority.set_fault_mode(PlacementFaultMode::Unavailable);
    let frozen = authority.freeze(freeze.clone()).await;
    assert!(unavailable(&frozen));
    let read = authority.migration(&sc).await;
    assert!(matches!(
        read,
        Err(PlacementPortError::Unavailable(
            PlacementFaultError::InjectedUnavailable
        ))
    ));

    authority.set_fault_mode(PlacementFaultMode::UncertainBeforeCommit);
    let frozen = authority.freeze(freeze.clone()).await;
    assert!(uncertain(&frozen));
    assert_eq!(active().await, None);

    authority.set_fault_mode(PlacementFaultMode::UncertainAfterCommit);
    let frozen = authority.freeze(freeze.clone()).await;
    assert!(uncertain(&frozen));

    authority.set_fault_mode(PlacementFaultMode::Unavailable);
    let recorded = authority.record_quiescence(&freeze, recovery).await;
    assert!(unavailable(&recorded));
    authority.set_fault_mode(PlacementFaultMode::UncertainBeforeCommit);
    let recorded = authority.record_quiescence(&freeze, recovery).await;
    assert!(uncertain(&recorded));
    assert_eq!(
        active().await,
        Some(MigrationStanding::Frozen(freeze.clone()))
    );
    authority.set_fault_mode(PlacementFaultMode::UncertainAfterCommit);
    let recorded = authority.record_quiescence(&freeze, recovery).await;
    assert!(uncertain(&recorded));
    assert_eq!(
        active().await,
        Some(MigrationStanding::Quiesced {
            freeze: freeze.clone(),
            recovery,
        })
    );

    let aborted = authority.abort(&freeze).await;
    assert!(uncertain(&aborted));

    authority.set_fault_mode(PlacementFaultMode::PassThrough);
    let last = authority.migration(&sc).await.expect("read").last;
    assert_eq!(last, Some(AttemptEnd::Aborted(freeze.clone())));
    let retried = authority.abort(&freeze).await.expect("retry");
    assert_eq!(retried, AbortOutcome::Reopened);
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
    let frozen = authority.freeze_scope(first.clone());
    assert_eq!(frozen, Ok(()));
    let retried = authority.freeze_scope(first.clone());
    assert_eq!(retried, Ok(()));
    let rival = authority.freeze_scope(freeze_of(2, &source, &c));
    assert_eq!(
        rival,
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
    let stale = authority.freeze_scope(freeze_of(1, &source, &c));
    assert_eq!(
        stale,
        Err(PlacementReadError::Migration(
            MigrationRefusal::StaleAttempt {
                high_water: first.id()
            }
        ))
    );

    let second = freeze_of(2, &source, &b);
    let frozen = authority.freeze_scope(second.clone());
    assert_eq!(frozen, Ok(()));
    let delta = expires_at
        .0
        .checked_sub(authority.now().0)
        .and_then(NonZeroU64::new)
        .expect("the lease is live");
    let _now = authority.advance_clock_by(delta).expect("advance");
    let expired = authority.freeze_scope(second);
    assert_eq!(expired, Err(PlacementReadError::WrongScope));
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
    CutOverHidden,
    UnquiescedTargetAdmitted,
    FenceReportedHeld,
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
        if matches!(self.defect, Defect::UnquiescedTargetAdmitted)
            && let Ok(MigrationRead {
                active: Some(MigrationStanding::Frozen(freeze)),
                ..
            }) = self.inner.migration(&scope).await
            && *freeze.target() == request.candidate.holder
        {
            let _image = self
                .inner
                .record_quiescence(&freeze, StreamVersion::new(0))
                .await;
        }
        let mode = request.mode.clone();
        match (self.defect, mode, self.inner.acquire(request).await) {
            (
                Defect::FenceReportedHeld,
                GrantAcquisitionMode::Acquire,
                Err(PlacementPortError::Refused(OwnedPlacementRefusal::HandedOff(_))),
            ) => {
                let observed = PlacementAuthorityPort::observe(&self.inner, &scope).await?;
                match observed.row().map(|row| &row.ownership) {
                    Some(Ownership::Held(lease)) => {
                        Err(PlacementPortError::Refused(OwnedPlacementRefusal::Held {
                            epoch: lease.epoch(),
                            expires_at: lease.expires_at(),
                        }))
                    }
                    other => panic!("a fenced scope is held by the successor: {other:?}"),
                }
            }
            (_, _, outcome) => outcome,
        }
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
        if matches!(self.defect, Defect::CutOverHidden)
            && let Some(AttemptEnd::CutOver(record)) = &read.last
        {
            let freeze = SourceFreeze::new(
                record.migration.get(),
                record.source.clone(),
                record.claim.holder.clone(),
            )
            .expect("a cutover names a distinct target");
            read.last = Some(AttemptEnd::Overtaken {
                freeze,
                epoch: record.claim.epoch,
            });
            read.handoff = None;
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
        (Defect::CutOverHidden, MigrationLaw::Mig03CommitsEndAttempt),
        (
            Defect::UnquiescedTargetAdmitted,
            MigrationLaw::Mig04TargetGate,
        ),
        (Defect::FenceReportedHeld, MigrationLaw::Mig05HandoffFence),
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
// Planned durable handoff: target gate, binding, confirm, hooks and fence (Step 2)
// =============================================================================

#[cfg(feature = "durable")]
fn admitted_authority() -> InMemoryPlacementAuthority {
    let membership = StaticMembership::standard();
    for member in members() {
        membership
            .set_member(dep(), member, MemberEligibility::Eligible)
            .expect("admit");
    }
    InMemoryPlacementAuthority::standard(membership)
}

#[cfg(feature = "durable")]
fn reserve_refusal(
    authority: &InMemoryPlacementAuthority,
    sc: &PlacementScope,
    holder: &Holder,
) -> String {
    let id = String::from("entity");
    let reserved = poll_ready(authority.reserve(AssignmentRequest {
        id: &id,
        scope: sc,
        family: &proto(),
        holder,
    }));
    format!("{:?}", reserved.err())
}

/// How an assignment built outside the authority asks for the scope.
#[cfg(feature = "durable")]
#[derive(Clone, Copy)]
enum Ask {
    /// Supersede the live source.
    Supersede,
    /// Acquire after the source lease lapsed.
    Acquire,
}

/// A reservation of `holder` checked against the authority's current row, after `source`:
/// superseding it live, it has the same prior and target a planned reservation of `holder` has.
#[cfg(feature = "durable")]
fn assignment_for(
    authority: &InMemoryPlacementAuthority,
    source: &PlacementClaim,
    holder: &Holder,
    ask: Ask,
    handoff: Option<PlannedHandoff>,
) -> Result<Assignment, String> {
    let row = observe(authority, &source.scope)
        .row()
        .cloned()
        .ok_or("the scope has no row")?;
    let family = FamilyPolicy {
        protocol: proto(),
        durability: Durability::Durable,
        resources: Resources {
            cpu_millis: 1,
            memory_bytes: 1,
        },
        lease_term: nz64(TERM),
        replication: ReplicationMode::SingleWriter,
    };
    let policy = PlacementPolicy {
        mode: PlacementMode::Automatic,
        family: &family,
        affinity: Affinity::default(),
    };
    let protocols = BTreeSet::from([proto()]);
    let occupants = BTreeMap::new();
    let view = AuthorityView::Current {
        scope: &row.scope,
        ownership: &row.ownership,
        now: row.now,
    };
    let candidacy = Candidacy {
        policy: &policy,
        candidate: Candidate {
            holder,
            protocols: &protocols,
            durability: Durability::Durable,
            available: family.resources,
            occupants: &occupants,
        },
    };
    let request = match ask {
        Ask::Supersede => PlacementRequest::Supersede {
            expected: source,
            replacement: candidacy,
        },
        Ask::Acquire => PlacementRequest::Acquire(candidacy),
    };
    match handoff {
        Some(handoff) => Assignment::planned(&view, request, Some(source.epoch), handoff),
        None => Assignment::new(&view, request, Some(source.epoch)),
    }
    .map_err(|error| format!("{error:?}"))
}

/// Before quiescence the target's reservation is refused `SourceNotQuiesced` and a non-target's
/// `FrozenForOtherSuccessor`; after it the target's reservation binds the planned handoff, the
/// hooks cannot clear it, `confirm` refuses an unplanned reservation and a planned one with
/// another recovery (same prior and target), and the planned `confirm` records the cutover from
/// the authority's saved handoff.
#[cfg(feature = "durable")]
#[tokio::test]
async fn planned_reservation_binds_the_handoff_and_its_confirm_cuts_over() {
    let authority = admitted_authority();
    let [a, b, c, _] = members();
    let sc = scope("planned");
    let source = hold(&authority, &sc, a.clone())
        .await
        .expect("hold")
        .into_claim();
    let freeze = freeze_of(1, &source, &b);
    authority.freeze(freeze.clone()).await.expect("freeze");
    let unquiesced = reserve_refusal(&authority, &sc, &b);
    assert_eq!(
        unquiesced,
        format!(
            "{:?}",
            Some(InMemoryAssignmentError::SourceNotQuiesced(freeze.id()))
        )
    );
    let recovery = StreamVersion::new(5);
    let _image = authority
        .record_quiescence(&freeze, recovery)
        .await
        .expect("record");
    let other = reserve_refusal(&authority, &sc, &c);
    assert_eq!(
        other,
        format!(
            "{:?}",
            Some(InMemoryAssignmentError::FrozenForOtherSuccessor(
                freeze.id()
            ))
        )
    );
    let handoff = PlannedHandoff {
        migration: freeze.id(),
        source: source.clone(),
        recovery,
    };
    let unplanned =
        assignment_for(&authority, &source, &b, Ask::Supersede, None).expect("unplanned");
    let altered = assignment_for(
        &authority,
        &source,
        &b,
        Ask::Supersede,
        Some(PlannedHandoff {
            recovery: StreamVersion::new(6),
            ..handoff.clone()
        }),
    )
    .expect("altered");
    let assignment = reserve_for(&authority, &sc, &b).await.expect("reserve");
    assert_eq!(assignment.handoff(), Some(&handoff));
    for offered in [&unplanned, &altered] {
        assert_eq!(
            (offered.prior(), offered.target()),
            (assignment.prior(), assignment.target())
        );
    }

    let pending = read_of(&authority, &sc).await.expect("read");
    let gated = reserve_refusal(&authority, &sc, &c);
    assert_eq!(
        gated,
        format!("{:?}", Some(InMemoryAssignmentError::TransferPending))
    );
    let epoch = assignment.target().epoch;
    let cleared = authority.abort_pending_transfer(&sc, epoch);
    assert!(!cleared, "the test hook cleared a planned transfer");
    authority.unfreeze_scope(&sc);
    assert_eq!(read_of(&authority, &sc).await.expect("read"), pending);
    for offered in [unplanned, altered] {
        let mismatch = authority.confirm(offered, epoch).await;
        assert!(
            matches!(mismatch, Err(InMemoryAssignmentError::HandoffMismatch)),
            "{mismatch:?}"
        );
        assert_eq!(read_of(&authority, &sc).await.expect("read"), pending);
    }

    let claim = authority.confirm(assignment, epoch).await.expect("confirm");
    let record = handoff.commit(claim);
    assert_eq!(
        read_of(&authority, &sc).await.expect("read"),
        MigrationRead {
            active: None,
            last: Some(AttemptEnd::CutOver(Box::new(record.clone()))),
            handoff: Some(record),
        }
    );
}

/// `Assignment::planned` binds a handoff only to a supersede of exactly its source: not to a
/// supersede of another claim, nor to an acquisition after the source lease lapsed.
#[cfg(feature = "durable")]
#[test]
fn planned_assignment_refuses_a_handoff_from_another_source() {
    let authority = admitted_authority();
    let [a, b, _, _] = members();
    let sc = scope("planned-source");
    let grant = poll_ready(hold(&authority, &sc, a)).expect("hold");
    let expires_at = grant.expires_at();
    let source = grant.into_claim();
    let stale = PlacementClaim {
        epoch: OwnershipEpoch::new(source.epoch.get().checked_add(1).expect("epoch")),
        ..source.clone()
    };
    let handoff = |from: &PlacementClaim| PlannedHandoff {
        migration: MigrationId::new(nz64(1)),
        source: from.clone(),
        recovery: StreamVersion::new(0),
    };
    let mismatch = Some(format!("{:?}", AssignmentError::HandoffSourceMismatch));
    let refused = assignment_for(
        &authority,
        &source,
        &b,
        Ask::Supersede,
        Some(handoff(&stale)),
    );
    assert_eq!(refused.err(), mismatch);
    let planned = assignment_for(
        &authority,
        &source,
        &b,
        Ask::Supersede,
        Some(handoff(&source)),
    )
    .expect("planned");
    assert_eq!(planned.handoff(), Some(&handoff(&source)));
    authority.advance_clock(expires_at).expect("advance");
    let lapse = assignment_for(
        &authority,
        &source,
        &b,
        Ask::Acquire,
        Some(handoff(&source)),
    );
    assert_eq!(lapse.err(), mismatch);
}

/// A quiesced source whose lease lapses is not handed off: the target's reservation binds no
/// handoff, and its `confirm` ends the attempt `Overtaken` (`F-40`).
#[cfg(feature = "durable")]
#[tokio::test]
async fn a_quiesced_source_that_lapses_is_overtaken_not_cut_over() {
    let authority = admitted_authority();
    let [a, b, _, _] = members();
    let sc = scope("quiesced-lapse");
    let grant = hold(&authority, &sc, a).await.expect("hold");
    let expires_at = grant.expires_at();
    let source = grant.into_claim();
    let freeze = freeze_of(1, &source, &b);
    authority.freeze(freeze.clone()).await.expect("freeze");
    let _image = authority
        .record_quiescence(&freeze, StreamVersion::new(2))
        .await
        .expect("record");
    authority.advance_clock(expires_at).expect("advance");
    let assignment = reserve_for(&authority, &sc, &b).await.expect("reserve");
    assert_eq!(assignment.handoff(), None);
    let epoch = assignment.target().epoch;
    let _claim = authority.confirm(assignment, epoch).await.expect("confirm");
    assert_eq!(
        read_of(&authority, &sc).await.expect("read"),
        MigrationRead {
            active: None,
            last: Some(AttemptEnd::Overtaken { freeze, epoch }),
            handoff: None,
        }
    );
}

/// After the cutover a late `abort` returns it and the source's reservation is refused
/// `HandedOff`, also after a later attempt on the successor aborts. Another node's unplanned
/// transfer puts `TransferPending` ahead of the fence and refuses a planned offer; once it is
/// cleared the fence holds again, and at the successor's lease end the source reserves as an
/// ordinary failover.
#[cfg(feature = "durable")]
#[tokio::test]
async fn a_cutover_fences_the_source_reservation_through_a_later_abort() {
    let authority = admitted_authority();
    let [a, b, c, a2] = members();
    let sc = scope("fenced");
    let source = hold(&authority, &sc, a.clone())
        .await
        .expect("hold")
        .into_claim();
    let first = freeze_of(1, &source, &b);
    authority.freeze(first.clone()).await.expect("freeze");
    let _image = authority
        .record_quiescence(&first, StreamVersion::new(3))
        .await
        .expect("record");
    let assignment = reserve_for(&authority, &sc, &b).await.expect("reserve");
    let epoch = assignment.target().epoch;
    let successor = authority.confirm(assignment, epoch).await.expect("confirm");
    let late = authority.abort(&first).await;
    assert!(
        matches!(&late, Ok(AbortOutcome::CutOver(record)) if record.matches(&first)),
        "{late:?}"
    );
    let handed_off = format!("{:?}", Some(InMemoryAssignmentError::HandedOff(first.id())));
    for fenced in [&a, &a2] {
        let refused = reserve_refusal(&authority, &sc, fenced);
        assert_eq!(refused, handed_off);
    }

    let second = freeze_of(2, &successor, &c);
    authority.freeze(second.clone()).await.expect("freeze");
    let reopened = authority.abort(&second).await.expect("abort");
    assert_eq!(reopened, AbortOutcome::Reopened);
    let refused = reserve_refusal(&authority, &sc, &a);
    assert_eq!(refused, handed_off);

    let unplanned = reserve_for(&authority, &sc, &c).await.expect("reserve");
    let pending = format!("{:?}", Some(InMemoryAssignmentError::TransferPending));
    let fenced = reserve_refusal(&authority, &sc, &a);
    assert_eq!(fenced, pending);
    let acquired = authority
        .acquire(acquisition(
            sc.clone(),
            a.clone(),
            GrantAcquisitionMode::Acquire,
        ))
        .await;
    assert!(
        matches!(
            acquired,
            Err(PlacementPortError::Refused(
                OwnedPlacementRefusal::TransferPending
            ))
        ),
        "{acquired:?}"
    );
    let planned_offer = assignment_for(
        &authority,
        &successor,
        &c,
        Ask::Supersede,
        Some(PlannedHandoff {
            migration: second.id(),
            source: successor.clone(),
            recovery: StreamVersion::new(3),
        }),
    )
    .expect("planned offer");
    let pending_epoch = unplanned.target().epoch;
    let mismatch = authority.confirm(planned_offer, pending_epoch).await;
    assert!(
        matches!(mismatch, Err(InMemoryAssignmentError::HandoffMismatch)),
        "{mismatch:?}"
    );
    let cleared = authority.abort_pending_transfer(&sc, pending_epoch);
    assert!(cleared, "the test hook kept an unplanned transfer");
    let refused = reserve_refusal(&authority, &sc, &a);
    assert_eq!(refused, handed_off);

    let lease = observe(&authority, &sc);
    let Some(Ownership::Held(held)) = lease.row().map(|row| &row.ownership) else {
        panic!("the successor holds the scope: {lease:?}");
    };
    authority.advance_clock(held.expires_at()).expect("advance");
    let failover = reserve_for(&authority, &sc, &a).await.expect("failover");
    assert_eq!(failover.handoff(), None);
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
const MEMBERS: usize = 4;
const VERSIONS: [u64; 3] = [0, 1, u64::MAX];

fn core_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (0_usize..=IDS.len(), 0_usize..MEMBERS).prop_map(|(id, target)| Op::Freeze { id, target }),
        1 => Just(Op::Refreeze),
        2 => (0_usize..3).prop_map(|version| Op::Record { version }),
        4 => (1_usize..=3).prop_map(|back| Op::Abort { back }),
        2 => (0_usize..MEMBERS).prop_map(|holder| Op::Acquire { holder }),
        2 => (0_usize..MEMBERS).prop_map(|holder| Op::Supersede { holder }),
        1 => Just(Op::Renew),
        1 => Just(Op::Release),
        1 => prop_oneof![Just(TERM - 1), Just(TERM), Just(1_u64)]
            .prop_map(|delta| Op::Advance { delta }),
    ]
}

#[cfg(feature = "durable")]
fn transfer_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        1 => (0_usize..MEMBERS).prop_map(|holder| Op::Reserve { holder }),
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

/// The committed cutover of exactly `freeze`, from the handoff or the last attempt end.
fn cutover_of<'read>(
    read: &'read MigrationRead,
    freeze: &SourceFreeze,
) -> Option<&'read HandoffRecord> {
    let last = match &read.last {
        Some(AttemptEnd::CutOver(record)) => Some(record.as_ref()),
        Some(AttemptEnd::Aborted(_) | AttemptEnd::Overtaken { .. }) | None => None,
    };
    read.handoff
        .iter()
        .chain(last)
        .find(|record| record.matches(freeze))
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

/// A planned commit ends the attempt as its `cutover` and records it as the handoff. Any other
/// commit under an active attempt ends it as `Overtaken` at the committed epoch, otherwise leaves
/// the attempt record untouched, and clears a handoff below the committed epoch.
fn check_commit(
    before: &MigrationRead,
    after: &MigrationRead,
    epoch: OwnershipEpoch,
    cutover: Option<HandoffRecord>,
) -> Result<(), TestCaseError> {
    prop_assert_eq!(&after.active, &None);
    let (last, handoff) = match cutover {
        Some(record) => (
            Some(AttemptEnd::CutOver(Box::new(record.clone()))),
            Some(record),
        ),
        None => (
            active_freeze(before).map_or_else(
                || before.last.clone(),
                |freeze| {
                    Some(AttemptEnd::Overtaken {
                        freeze: freeze.clone(),
                        epoch,
                    })
                },
            ),
            before
                .handoff
                .clone()
                .filter(|record| epoch <= record.claim.epoch),
        ),
    };
    prop_assert_eq!(&after.last, &last);
    prop_assert_eq!(&after.handoff, &handoff);
    Ok(())
}

/// What the active attempt allows `holder`'s commit superseding `expected` (`MIG-04`).
enum Gate {
    Open,
    Planned(Box<PlannedHandoff>),
    NotQuiesced(MigrationId),
    OtherSuccessor(MigrationId),
}

fn gate(
    before: &MigrationRead,
    observed: &PlacementRead,
    expected: &PlacementClaim,
    holder: &Holder,
) -> Gate {
    let Some(standing) = &before.active else {
        return Gate::Open;
    };
    let freeze = standing.freeze();
    if freeze.source() != expected || observed.check_claim(expected).is_err() {
        return Gate::Open;
    }
    if freeze.target() != holder {
        return Gate::OtherSuccessor(freeze.id());
    }
    match standing {
        MigrationStanding::Frozen(_) => Gate::NotQuiesced(freeze.id()),
        MigrationStanding::Quiesced { recovery, .. } => Gate::Planned(Box::new(PlannedHandoff {
            migration: freeze.id(),
            source: expected.clone(),
            recovery: *recovery,
        })),
    }
}

/// The handoff that fences `holder` (`MIG-05`): while the successor holds the handed-off claim
/// live, every session on the source node after a cross-node handoff, otherwise the source session.
fn fenced_by(
    before: &MigrationRead,
    observed: &PlacementRead,
    holder: &Holder,
) -> Option<MigrationId> {
    let record = before.handoff.as_ref()?;
    let source = &record.source.holder;
    let fenced = if source.node == record.claim.holder.node {
        holder == source
    } else {
        holder.node == source.node
    };
    let target = active_freeze(before).is_some_and(|freeze| freeze.target() == holder);
    (observed.check_claim(&record.claim).is_ok() && fenced && !target).then_some(record.migration)
}

/// `holder`'s `acquire` (or supersede of the model's claim): the fence, then the target gate; a
/// planned commit cuts over.
fn acquire_step(
    authority: &InMemoryPlacementAuthority,
    sc: &PlacementScope,
    model: &mut Model,
    before: &MigrationRead,
    candidate: &Holder,
    expected: Option<PlacementClaim>,
) -> Result<(), TestCaseError> {
    let observed = observe(authority, sc);
    let gate = expected.as_ref().map_or(Gate::Open, |claim| {
        gate(before, &observed, claim, candidate)
    });
    let refusal = match (fenced_by(before, &observed, candidate), &gate) {
        _ if model.transfer_pending() => Some(OwnedPlacementRefusal::TransferPending),
        (Some(migration), _) => Some(OwnedPlacementRefusal::HandedOff(migration)),
        (None, Gate::NotQuiesced(migration) | Gate::OtherSuccessor(migration)) => {
            Some(OwnedPlacementRefusal::Frozen(*migration))
        }
        (None, Gate::Open | Gate::Planned(_)) => None,
    };
    let mode = expected.map_or(GrantAcquisitionMode::Acquire, |claim| {
        GrantAcquisitionMode::Supersede { expected: claim }
    });
    let outcome = poll_ready(authority.acquire(acquisition(sc.clone(), candidate.clone(), mode)));
    match &refusal {
        Some(expected) => prop_assert!(
            matches!(&outcome, Err(PlacementPortError::Refused(actual)) if actual == expected),
            "acquire by {:?} returned {:?}, expected {:?}",
            candidate,
            outcome,
            expected
        ),
        None => prop_assert!(
            !matches!(
                &outcome,
                Err(PlacementPortError::Refused(
                    OwnedPlacementRefusal::HandedOff(_)
                        | OwnedPlacementRefusal::Frozen(_)
                        | OwnedPlacementRefusal::TransferPending
                ))
            ) && (outcome.is_ok() || !matches!(gate, Gate::Planned(_))),
            "acquire by {:?} returned {:?} with no gate or fence refusal predicted",
            candidate,
            outcome
        ),
    }
    let Ok(grant) = outcome else {
        prop_assert_eq!(&read(authority, sc), before);
        return Ok(());
    };
    let cutover = match gate {
        Gate::Planned(handoff) => Some(handoff.commit(grant.claim().clone())),
        Gate::Open | Gate::NotQuiesced(_) | Gate::OtherSuccessor(_) => None,
    };
    check_commit(before, &read(authority, sc), grant.claim().epoch, cutover)?;
    model.claim = Some(grant.into_claim());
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
            cutover_of(before, freeze).map_or_else(
                || {
                    Err(MigrationRefusal::WrongAttempt {
                        active: active_freeze(before).map(SourceFreeze::id),
                    })
                },
                |record| Ok(image(record.recovery)),
            ),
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

/// `abort` rules 1–6: the committed cutover, another active attempt, a pending transfer, an
/// idempotent retry, the active attempt, otherwise `WrongAttempt { active: None }`.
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
    let cutover = cutover_of(before, freeze);
    let (expected, after): (Expected<AbortOutcome>, MigrationRead) = match active_freeze(before) {
        _ if let Some(record) = cutover => (
            Ok(AbortOutcome::CutOver(Box::new(record.clone()))),
            before.clone(),
        ),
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

/// A reservation changes no attempt: it passes the fence, then the target gate, and a target
/// reservation against a quiesced live source binds the planned handoff. Only `confirm` commits.
#[cfg(feature = "durable")]
fn reserve_step(
    authority: &InMemoryPlacementAuthority,
    sc: &PlacementScope,
    model: &mut Model,
    before: &MigrationRead,
    holder: &Holder,
) -> Result<(), TestCaseError> {
    let observed = observe(authority, sc);
    let gate = model
        .claim
        .as_ref()
        .map_or(Gate::Open, |claim| gate(before, &observed, claim, holder));
    let refusal = match (fenced_by(before, &observed, holder), &gate) {
        _ if model.transfer_pending() => Some(InMemoryAssignmentError::TransferPending),
        (Some(migration), _) => Some(InMemoryAssignmentError::HandedOff(migration)),
        (None, Gate::NotQuiesced(migration)) => {
            Some(InMemoryAssignmentError::SourceNotQuiesced(*migration))
        }
        (None, Gate::OtherSuccessor(migration)) => {
            Some(InMemoryAssignmentError::FrozenForOtherSuccessor(*migration))
        }
        (None, Gate::Open | Gate::Planned(_)) => None,
    };
    let id = String::from("entity");
    let reserved = poll_ready(authority.reserve(AssignmentRequest {
        id: &id,
        scope: sc,
        family: &proto(),
        holder,
    }));
    prop_assert_eq!(&read(authority, sc), before);
    match &refusal {
        Some(expected) => prop_assert_eq!(
            format!("{:?}", reserved.as_ref().err()),
            format!("{:?}", Some(expected))
        ),
        None => prop_assert!(
            !matches!(
                &reserved,
                Err(InMemoryAssignmentError::HandedOff(_)
                    | InMemoryAssignmentError::SourceNotQuiesced(_)
                    | InMemoryAssignmentError::FrozenForOtherSuccessor(_)
                    | InMemoryAssignmentError::TransferPending)
            ) && (reserved.is_ok() || !matches!(gate, Gate::Planned(_))),
            "reserve by {:?} returned {:?} with no gate or fence refusal predicted",
            holder,
            reserved
        ),
    }
    if let Ok(assignment) = reserved {
        let planned = match &gate {
            Gate::Planned(handoff) => Some(handoff.as_ref()),
            Gate::Open | Gate::NotQuiesced(_) | Gate::OtherSuccessor(_) => None,
        };
        prop_assert_eq!(assignment.handoff(), planned);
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
        let Ok(claim) = confirmed else {
            return Err(TestCaseError::fail(format!(
                "confirm of the pending transfer: {confirmed:?}"
            )));
        };
        let cutover = assignment
            .handoff()
            .cloned()
            .map(|handoff| handoff.commit(claim.clone()));
        check_commit(before, &read(authority, sc), epoch, cutover)?;
        model.claim = Some(claim);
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
        let members = members();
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
                Op::Acquire { holder } => acquire_step(&authority, &sc, &mut model, &before, &members[holder], None)?,
                Op::Supersede { holder } => {
                    let expected = model.claim.clone();
                    acquire_step(&authority, &sc, &mut model, &before, &members[holder], expected)?;
                }
                Op::Renew => {
                    let Some(claim) = model.claim.clone() else { continue };
                    let _renewed = poll_ready(authority.renew(GrantRenewal { claim, term: nz64(TERM) }));
                    prop_assert_eq!(&read(&authority, &sc), &before);
                }
                Op::Release => {
                    let Some(claim) = model.claim.clone() else { continue };
                    if let Ok(epoch) = poll_ready(authority.release(&claim)) {
                        check_commit(&before, &read(&authority, &sc), epoch, None)?;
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
