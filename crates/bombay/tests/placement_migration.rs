//! Planned-migration authority protocol (`FAIL-07`, `FAIL-08`): the portable `MIG-01/02/03/06`
//! laws on the reference authority, one injected defect per law, fault injection, the durable
//! transfer interleaving, and a `prop_` interleaving property over the in-memory authority.
#![cfg(feature = "conformance")]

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
    InMemoryPlacementAuthority, MemberEligibility, MigrationAuthorityPort, MigrationPortError,
    MigrationRead, MigrationRefusal, MigrationStanding, NodeAid, OwnedCandidate,
    OwnedPlacementPolicy, Ownership, OwnershipEpoch, PlacementAuthorityPort, PlacementClaim,
    PlacementGrant, PlacementMode, PlacementPortError, PlacementRead, PlacementScope, ProtocolName,
    QuiescedImage, ReplicationMode, Resources, RuntimeSessionId, ScopedActorId, SourceFreeze,
    StaticMembership, StreamVersion, TenantId,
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

    authority.set_fault_mode(PlacementFaultMode::Unavailable);
    assert!(matches!(
        authority.freeze(freeze.clone()).await,
        Err(MigrationPortError::Placement(
            PlacementPortError::Unavailable(PlacementFaultError::InjectedUnavailable)
        ))
    ));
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

// =============================================================================
// One injected defect per law
// =============================================================================

#[derive(Clone, Copy, Debug)]
enum Defect {
    FreezeOverwritesActive,
    AbortIgnoresLast,
    ReopenUnderOtherAttempt,
    ReopenExpiredSource,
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

// =============================================================================
// MIG-03 under a pending durable transfer
// =============================================================================

/// `abort` refuses while a transfer is pending, and the transfer's `confirm` ends the attempt once.
#[cfg(feature = "durable")]
async fn transfer_pending_blocks_abort<Authority>(authority: &Authority) -> Result<(), String>
where
    Authority: MigrationAuthorityPort + Assignments<String, Error = InMemoryAssignmentError>,
{
    let [a, b, _] = holders();
    let sc = scope("transfer");
    let source = authority
        .acquire(acquisition(sc.clone(), a, GrantAcquisitionMode::Acquire))
        .await
        .map_err(|error| format!("hold: {error:?}"))?
        .into_claim();
    let freeze = freeze_of(1, &source, &b);
    authority
        .freeze(freeze.clone())
        .await
        .map_err(|error| format!("freeze: {error:?}"))?;
    let id = String::from("entity");
    let assignment = authority
        .reserve(AssignmentRequest {
            id: &id,
            scope: &sc,
            family: &proto(),
            holder: &b,
        })
        .await
        .map_err(|error| format!("reserve: {error:?}"))?;
    let pending = authority.abort(&freeze).await;
    if !matches!(
        pending,
        Err(MigrationPortError::Refused(
            MigrationRefusal::TransferPending
        ))
    ) {
        return Err(format!(
            "abort under a pending transfer returned {pending:?}"
        ));
    }
    let epoch = assignment.target().epoch;
    authority
        .confirm(assignment, epoch)
        .await
        .map_err(|error| format!("confirm: {error:?}"))?;
    let read = authority
        .migration(&sc)
        .await
        .map_err(|error| format!("read: {error:?}"))?;
    let expected = MigrationRead {
        active: None,
        last: Some(AttemptEnd::Overtaken {
            freeze: freeze.clone(),
            epoch,
        }),
        handoff: None,
    };
    if read != expected {
        return Err(format!(
            "after confirm read {read:?}, expected {expected:?}"
        ));
    }
    match authority.abort(&freeze).await {
        Ok(AbortOutcome::SourceEnded(_)) => Ok(()),
        other => Err(format!("abort after the transfer returned {other:?}")),
    }
}

#[cfg(feature = "durable")]
fn admitted(authority: &ReferencePlacementAuthority) {
    for member in holders() {
        authority
            .membership()
            .set_member(dep(), member, MemberEligibility::Eligible)
            .expect("admit");
    }
}

#[cfg(feature = "durable")]
#[tokio::test]
async fn pending_transfer_blocks_abort_and_its_confirm_ends_the_attempt() {
    let authority = ReferencePlacementAuthority::standard();
    admitted(&authority);
    transfer_pending_blocks_abort(&authority)
        .await
        .expect("MIG-03 under a pending transfer");

    let defective = DefectiveAuthority::new(Defect::ReopenUnderPendingTransfer);
    admitted(&defective.inner);
    let outcome = transfer_pending_blocks_abort(&defective).await;
    assert!(
        outcome.as_ref().is_err_and(
            |detail| detail.starts_with("abort under a pending transfer returned Ok(Reopened)")
        ),
        "{outcome:?}"
    );
}

// =============================================================================
// prop_: every interleaving with acquire, renew and release
// =============================================================================

#[derive(Clone, Debug)]
enum Op {
    Freeze { id: usize, target: usize },
    Record { version: usize },
    Abort { ended: bool },
    Acquire { holder: usize },
    Supersede { holder: usize },
    Renew,
    Release,
    Advance { delta: u64 },
}

const IDS: [u64; 3] = [1, 2, u64::MAX];
const VERSIONS: [u64; 3] = [0, 1, u64::MAX];

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (0_usize..3, 0_usize..3).prop_map(|(id, target)| Op::Freeze { id, target }),
        (0_usize..3).prop_map(|version| Op::Record { version }),
        any::<bool>().prop_map(|ended| Op::Abort { ended }),
        (0_usize..3).prop_map(|holder| Op::Acquire { holder }),
        (0_usize..3).prop_map(|holder| Op::Supersede { holder }),
        Just(Op::Renew),
        Just(Op::Release),
        prop_oneof![Just(TERM - 1), Just(TERM), Just(1_u64)]
            .prop_map(|delta| Op::Advance { delta }),
    ]
}

/// The interleaving model: what the authority must report after each call.
#[derive(Default)]
struct Model {
    claim: Option<PlacementClaim>,
    attempts: Vec<SourceFreeze>,
    recorded: BTreeMap<u64, StreamVersion>,
}

fn read(authority: &InMemoryPlacementAuthority, sc: &PlacementScope) -> MigrationRead {
    poll_ready(authority.migration(sc)).expect("in-memory read")
}

fn active_freeze(read: &MigrationRead) -> Option<&SourceFreeze> {
    read.active.as_ref().map(MigrationStanding::freeze)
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

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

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
        let mut model = Model::default();
        let mut high_water: Option<u64> = None;

        for op in ops {
            let before = read(&authority, &sc);
            match op {
                Op::Freeze { id, target } => {
                    let Some(source) = model.claim.clone() else { continue };
                    let Ok(freeze) = SourceFreeze::new(nz64(IDS[id]), source, members[target].clone()) else {
                        continue;
                    };
                    let outcome = poll_ready(authority.freeze(freeze.clone()));
                    let after = read(&authority, &sc);
                    if outcome.is_ok() {
                        prop_assert_eq!(active_freeze(&after), Some(&freeze));
                        if active_freeze(&before) != Some(&freeze) {
                            prop_assert!(high_water.is_none_or(|mark| IDS[id] > mark));
                            prop_assert_eq!(active_freeze(&before), None);
                            high_water = Some(IDS[id]);
                            model.attempts.push(freeze);
                        }
                    } else {
                        prop_assert_eq!(&after, &before);
                    }
                }
                Op::Record { version } => {
                    let Some(freeze) = model.attempts.last().cloned() else { continue };
                    let offered = StreamVersion::new(VERSIONS[version]);
                    let outcome = poll_ready(authority.record_quiescence(&freeze, offered));
                    if let Ok(image) = outcome {
                        prop_assert_eq!(active_freeze(&before), Some(&freeze));
                        let first = *model.recorded.entry(freeze.id().get().get()).or_insert(offered);
                        prop_assert_eq!(image.recovery, first);
                        prop_assert!(offered >= first);
                    }
                }
                Op::Abort { ended } => {
                    let index = if ended { model.attempts.len().checked_sub(2) } else { model.attempts.len().checked_sub(1) };
                    let Some(freeze) = index.and_then(|index| model.attempts.get(index)).cloned() else { continue };
                    let outcome = poll_ready(authority.abort(&freeze));
                    let after = read(&authority, &sc);
                    match active_freeze(&before) {
                        Some(active) if *active != freeze => prop_assert!(
                            matches!(
                                outcome,
                                Err(MigrationPortError::Refused(MigrationRefusal::WrongAttempt {
                                    active: Some(id),
                                })) if id == active.id()
                            ),
                            "abort of {:?} under {:?} returned {:?}", freeze.id(), active.id(), outcome
                        ),
                        Some(_) | None => {
                            if let Ok(AbortOutcome::Reopened) = outcome {
                                let observed = poll_ready(PlacementAuthorityPort::observe(&authority, &sc)).expect("observe");
                                prop_assert_eq!(observed.check_claim(freeze.source()), Ok(()));
                            }
                            prop_assert_eq!(&after.active, &None);
                        }
                    }
                }
                Op::Acquire { holder } | Op::Supersede { holder } => {
                    let mode = match (&op, &model.claim) {
                        (Op::Supersede { .. }, Some(expected)) => GrantAcquisitionMode::Supersede { expected: expected.clone() },
                        _ => GrantAcquisitionMode::Acquire,
                    };
                    if let Ok(grant) = poll_ready(authority.acquire(acquisition(sc.clone(), members[holder].clone(), mode))) {
                        check_commit(&before, &read(&authority, &sc), grant.claim().epoch)?;
                        model.claim = Some(grant.into_claim());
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
                    }
                }
                Op::Advance { delta } => {
                    let _now = authority.advance_clock_by(nz64(delta)).expect("advance");
                }
            }
            let after = read(&authority, &sc);
            let observed = poll_ready(PlacementAuthorityPort::observe(&authority, &sc)).expect("observe");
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
