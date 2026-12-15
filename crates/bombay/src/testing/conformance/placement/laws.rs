//! Portable verification of all ten `PLACE1` placement laws (`PLACE-02`, `03`,
//! `03-LAPSE`, `03-RELEASE`, `03-SUCCESSOR`, `05`, `06`, `07`, `10`, `11`) against
//! any [`PlacementFixture`].

use core::future::Future;
use core::num::{NonZeroU64, NonZeroUsize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::domain::auth::{
    ActorName, AdvertisedProtocol, AdvertisementEndpoint, AdvertisementLimits,
    AdvertisementRouteInput, AdvertisementVersion, CompatibilityRequirement, DiscoveryEpoch,
    ForwardingSupport, NodeAdvertisement, NodeAdvertisementInput, PrincipalAid, RouteCache,
    RouteCacheConfig, RouteResolution, RouteTime, RouteUpdateOutcome,
};
use crate::ports::placement::{
    ActiveGrantError, ActiveGrantTable, AdvertisementGrantCheck, Affinity, AuthorityClock,
    AuthorityTime, DeploymentId, Durability, FamilyPolicy, FenceRefusal, GrantAcquisition,
    GrantAcquisitionMode, GrantRenewal, Holder, MemberEligibility, MembershipRefusal, NodeAid,
    OwnedCandidate, OwnedPlacementPolicy, OwnedPlacementRefusal, Ownership, OwnershipEpoch,
    PlacementAdmissionRefusal, PlacementAuthorityPort, PlacementClaim, PlacementEpochFence,
    PlacementGrant, PlacementMode, PlacementPortError, PlacementRead, PlacementScope, ProtocolName,
    ReplicationMode, Resources, RuntimeSessionId, ScopedActorId, TenantId,
};

use super::faults::{FaultyPlacementAuthority, PlacementFaultMode};
use super::laws_runtime::{verify_place05, verify_place06, verify_place10};
use super::{PlacementConformanceFailure, PlacementFixture, PlacementLaw};

pub(super) type LawResult<Fixture, T = ()> = Result<
    T,
    PlacementConformanceFailure<
        <Fixture as PlacementFixture>::Error,
        <<Fixture as PlacementFixture>::Authority as PlacementAuthorityPort>::Error,
    >,
>;

pub(super) const NODE_A_AID: &str = "EG5vZGUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_B_AID: &str = "EC5vZGViAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_C_AID: &str = "ED5vZGVjAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CONTROLLER_AID: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

pub(super) fn fixture_error<Fixture: PlacementFixture>(
    err: Fixture::Error,
) -> PlacementConformanceFailure<
    Fixture::Error,
    <Fixture::Authority as PlacementAuthorityPort>::Error,
> {
    PlacementConformanceFailure::Fixture(Box::new(err))
}

pub(super) fn port_error<Fixture: PlacementFixture>(
    err: PlacementPortError<<Fixture::Authority as PlacementAuthorityPort>::Error>,
) -> PlacementConformanceFailure<
    Fixture::Error,
    <Fixture::Authority as PlacementAuthorityPort>::Error,
> {
    PlacementConformanceFailure::Port(Box::new(err))
}

pub(super) fn violated<Fixture: PlacementFixture>(
    law: PlacementLaw,
    detail: impl Into<String>,
) -> PlacementConformanceFailure<
    Fixture::Error,
    <Fixture::Authority as PlacementAuthorityPort>::Error,
> {
    PlacementConformanceFailure::InvariantViolated {
        law,
        detail: detail.into(),
    }
}

pub(super) fn check<Fixture: PlacementFixture>(
    law: PlacementLaw,
    condition: bool,
    detail: impl FnOnce() -> String,
) -> LawResult<Fixture> {
    if condition {
        Ok(())
    } else {
        Err(violated::<Fixture>(law, detail()))
    }
}

pub(super) fn nz64(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).expect("positive conformance constant")
}

pub(super) fn nzu(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("positive conformance size")
}

pub(super) fn sample_deployment(name: &str) -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from(name)).expect("valid conformance deployment")
}

fn sample_tenant(name: &str) -> TenantId {
    TenantId::try_from(Box::<str>::from(name)).expect("valid conformance tenant")
}

pub(super) fn sample_protocol(name: &str) -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from(name)).expect("valid conformance protocol")
}

fn sample_node(aid: &str) -> NodeAid {
    aid.parse().expect("valid conformance node AID")
}

fn sample_controller() -> PrincipalAid {
    CONTROLLER_AID
        .parse()
        .expect("valid conformance controller AID")
}

pub(super) fn sample_holder(aid: &str, session: &str) -> Holder {
    Holder {
        node: sample_node(aid),
        runtime: RuntimeSessionId::try_from(Box::<str>::from(session))
            .expect("valid conformance session"),
    }
}

pub(super) fn sample_scope(deployment: &DeploymentId, actor_name: &str) -> PlacementScope {
    PlacementScope {
        deployment: deployment.clone(),
        tenant: sample_tenant("conformance-tenant"),
        actor: ScopedActorId {
            controller: sample_controller(),
            name: ActorName::try_from(Box::<str>::from(actor_name))
                .expect("valid conformance actor name"),
        },
    }
}

pub(super) fn sample_acquisition(
    scope: PlacementScope,
    holder: Holder,
    protocol: ProtocolName,
    lease_term: u64,
    mode: GrantAcquisitionMode,
) -> GrantAcquisition {
    let resources = Resources {
        cpu_millis: 100,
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

pub(super) async fn run_with_authority<Fixture, Body, Fut>(
    fixture: &Fixture,
    law: PlacementLaw,
    body: Body,
) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Body: FnOnce(Arc<Fixture::Authority>, Arc<Fixture::Clock>) -> Fut,
    Fut: Future<Output = LawResult<Fixture>>,
{
    let authority = Arc::new(fixture.open().await.map_err(fixture_error::<Fixture>)?);
    let clock = Arc::new(fixture.clock(authority.as_ref()));
    let outcome = body(Arc::clone(&authority), Arc::clone(&clock)).await;
    drop(clock);
    if let Err(err) = outcome {
        if let Ok(unwrapped) = Arc::try_unwrap(authority) {
            drop(fixture.close(unwrapped).await);
        }
        Err(err)
    } else {
        let unwrapped = Arc::try_unwrap(authority).map_err(|shared| {
            violated::<Fixture>(
                law,
                format!(
                    "conformance test retained {} Arc clones of fixture authority before close()",
                    Arc::strong_count(&shared)
                ),
            )
        })?;
        fixture
            .close(unwrapped)
            .await
            .map_err(fixture_error::<Fixture>)
    }
}

// =============================================================================
// Layer 2b Epoch-Fenced Write Store (mirrors PolicyInbox for portable PLACE-07)
// =============================================================================

#[derive(Debug, Default)]
struct EpochFencedWriteStore {
    current_epoch: Option<OwnershipEpoch>,
    applied_values: Vec<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WriteFenceRejection {
    NonMonotonicTransfer {
        current: Option<OwnershipEpoch>,
        offered: OwnershipEpoch,
    },
    StaleEpoch {
        current: Option<OwnershipEpoch>,
        offered: OwnershipEpoch,
    },
}

impl EpochFencedWriteStore {
    fn transfer_authority(&mut self, next: OwnershipEpoch) -> Result<(), WriteFenceRejection> {
        if let Some(current) = self.current_epoch
            && next <= current
        {
            return Err(WriteFenceRejection::NonMonotonicTransfer {
                current: Some(current),
                offered: next,
            });
        }
        self.current_epoch = Some(next);
        Ok(())
    }

    fn commit_guarded(
        &mut self,
        epoch: OwnershipEpoch,
        value: u64,
    ) -> Result<(), WriteFenceRejection> {
        if self.current_epoch != Some(epoch) {
            return Err(WriteFenceRejection::StaleEpoch {
                current: self.current_epoch,
                offered: epoch,
            });
        }
        self.applied_values.push(value);
        Ok(())
    }
}

// =============================================================================
// Dispatch
// =============================================================================

pub(super) async fn run_law<Fixture: PlacementFixture>(
    fixture: &Fixture,
    law: PlacementLaw,
) -> LawResult<Fixture> {
    match law {
        PlacementLaw::Place02WrongHostAdmission => verify_place02(fixture).await,
        PlacementLaw::Place03MonotonicEpochAndSplitBrain => verify_place03(fixture).await,
        PlacementLaw::Place03LapseStaysVisible => verify_place03_lapse(fixture).await,
        PlacementLaw::Place03VacantOnlyByRelease => verify_place03_release(fixture).await,
        PlacementLaw::Place03ConsecutiveIssuance => verify_place03_successor(fixture).await,
        PlacementLaw::Place05GrantGatedActivation => verify_place05(fixture).await,
        PlacementLaw::Place06EpochFencedAdmission => verify_place06(fixture).await,
        PlacementLaw::Place07DurableWriteFenceHandoff => verify_place07(fixture).await,
        PlacementLaw::Place10ActivationStormBounds => verify_place10(fixture).await,
        PlacementLaw::Place11RouteCacheNonAuthority => verify_place11(fixture).await,
    }
}

// =============================================================================
// PLACE-02: Wrong-Host Admission, Membership Gate, and Draining Release
// =============================================================================

pub(super) struct ScenarioContext {
    pub(super) deployment: DeploymentId,
    pub(super) tenant: TenantId,
    pub(super) protocol: ProtocolName,
    pub(super) holder_a: Holder,
    pub(super) holder_b: Holder,
    pub(super) holder_c: Holder,
}

impl ScenarioContext {
    pub(super) fn new(prefix: &str) -> Self {
        Self {
            deployment: sample_deployment(&format!("{prefix}-dep")),
            tenant: sample_tenant("conformance-tenant"),
            protocol: sample_protocol("account"),
            holder_a: sample_holder(NODE_A_AID, &format!("{prefix}-a")),
            holder_b: sample_holder(NODE_B_AID, &format!("{prefix}-b")),
            holder_c: sample_holder(NODE_C_AID, &format!("{prefix}-c")),
        }
    }

    pub(super) fn scope(&self, actor_name: &str) -> PlacementScope {
        sample_scope(&self.deployment, actor_name)
    }

    pub(super) fn acquire(
        &self,
        scope: PlacementScope,
        holder: Holder,
        lease_term: u64,
    ) -> GrantAcquisition {
        sample_acquisition(
            scope,
            holder,
            self.protocol.clone(),
            lease_term,
            GrantAcquisitionMode::Acquire,
        )
    }

    pub(super) fn supersede(
        &self,
        scope: PlacementScope,
        holder: Holder,
        expected: PlacementClaim,
        lease_term: u64,
    ) -> GrantAcquisition {
        sample_acquisition(
            scope,
            holder,
            self.protocol.clone(),
            lease_term,
            GrantAcquisitionMode::Supersede { expected },
        )
    }
}

async fn verify_place02<Fixture: PlacementFixture>(fixture: &Fixture) -> LawResult<Fixture> {
    let law = PlacementLaw::Place02WrongHostAdmission;
    run_with_authority(fixture, law, async |authority, clock| {
        let scenario = ScenarioContext::new("place-02");
        let scope = scenario.scope("entity-p02");
        let other_scope = scenario.scope("entity-p02-other");

        let outsider_attempt = authority
            .acquire(scenario.acquire(scope.clone(), scenario.holder_c.clone(), 20))
            .await;
        check::<Fixture>(
            law,
            matches!(
                outsider_attempt,
                Err(PlacementPortError::Membership(MembershipRefusal::NotMember))
            ),
            || format!("unadmitted outsider not rejected with NotMember: {outsider_attempt:?}"),
        )?;

        for holder in [&scenario.holder_a, &scenario.holder_b] {
            fixture
                .set_member_eligibility(
                    authority.as_ref(),
                    &scenario.deployment,
                    holder,
                    MemberEligibility::Eligible,
                )
                .await
                .map_err(fixture_error::<Fixture>)?;
        }

        let grant_a = authority
            .acquire(scenario.acquire(scope.clone(), scenario.holder_a.clone(), 20))
            .await
            .map_err(port_error::<Fixture>)?;
        check::<Fixture>(
            law,
            grant_a.claim().holder == scenario.holder_a && grant_a.claim().scope == scope,
            || format!("acquired grant mismatch: {grant_a:?}"),
        )?;

        verify_place02_admission_and_table::<Fixture>(
            &authority,
            &scenario,
            clock.now(),
            &[scope.clone(), other_scope],
            &grant_a,
        )
        .await?;
        verify_place02_draining_release(fixture, &authority, &scenario, &scope, &grant_a).await
    })
    .await
}

async fn verify_place02_admission_and_table<Fixture: PlacementFixture>(
    authority: &Arc<Fixture::Authority>,
    scenario: &ScenarioContext,
    now: AuthorityTime,
    scopes: &[PlacementScope; 2],
    grant_a: &PlacementGrant,
) -> LawResult<Fixture> {
    let law = PlacementLaw::Place02WrongHostAdmission;
    let scope = &scopes[0];
    let other_scope = &scopes[1];
    let read_a = authority
        .observe(scope)
        .await
        .map_err(port_error::<Fixture>)?;
    let exact_ok = read_a.check_admission(
        scope,
        &scenario.holder_a,
        PlacementEpochFence::Exact(grant_a.claim().epoch),
    );
    check::<Fixture>(law, exact_ok == Ok(grant_a.clone()), || {
        format!("authoritative host admission failed: {exact_ok:?}")
    })?;

    let wrong_host = read_a.check_admission(scope, &scenario.holder_b, PlacementEpochFence::Any);
    check::<Fixture>(
        law,
        wrong_host
            == Err(PlacementAdmissionRefusal::WrongHost {
                expected: Box::new(scenario.holder_a.clone()),
                actual: Box::new(scenario.holder_b.clone()),
            }),
        || format!("wrong-host admission not rejected with WrongHost: {wrong_host:?}"),
    )?;

    let wrong_scope =
        read_a.check_admission(other_scope, &scenario.holder_a, PlacementEpochFence::Any);
    check::<Fixture>(
        law,
        wrong_scope == Err(PlacementAdmissionRefusal::WrongScope),
        || format!("wrong-scope admission not rejected with WrongScope: {wrong_scope:?}"),
    )?;

    let table_b = ActiveGrantTable::standard(scenario.holder_b.clone());
    let install_wrong = table_b.install_live(grant_a.clone());
    check::<Fixture>(
        law,
        install_wrong == Err(ActiveGrantError::WrongHolder),
        || format!("ActiveGrantTable accepted foreign holder grant: {install_wrong:?}"),
    )?;
    let bad_adv = table_b.check_advertisement(AdvertisementGrantCheck {
        node: &scenario.holder_a.node,
        runtime: &scenario.holder_a.runtime,
        advertised_epoch: DiscoveryEpoch::Fenced(grant_a.claim().epoch.get()),
        scopes: core::slice::from_ref(scope),
        now,
    });
    check::<Fixture>(
        law,
        matches!(bad_adv, Err(PlacementAdmissionRefusal::WrongHost { .. })),
        || format!("wrong-host advertisement not refused: {bad_adv:?}"),
    )?;

    let forged_claim = PlacementClaim {
        scope: scope.clone(),
        holder: scenario.holder_b.clone(),
        epoch: grant_a.claim().epoch,
    };
    let wrong_release = authority.release(&forged_claim).await;
    check::<Fixture>(
        law,
        matches!(
            wrong_release,
            Err(PlacementPortError::Fence(FenceRefusal::WrongHolder))
        ),
        || format!("forged holder release not rejected: {wrong_release:?}"),
    )
}

async fn verify_place02_draining_release<Fixture: PlacementFixture>(
    fixture: &Fixture,
    authority: &Arc<Fixture::Authority>,
    scenario: &ScenarioContext,
    scope: &PlacementScope,
    grant_a: &PlacementGrant,
) -> LawResult<Fixture> {
    let law = PlacementLaw::Place02WrongHostAdmission;
    fixture
        .set_member_eligibility(
            authority.as_ref(),
            &scenario.deployment,
            &scenario.holder_a,
            MemberEligibility::Refused(MembershipRefusal::Draining),
        )
        .await
        .map_err(fixture_error::<Fixture>)?;
    let draining_renew = authority
        .renew(GrantRenewal {
            claim: grant_a.claim().clone(),
            term: nz64(30),
        })
        .await;
    check::<Fixture>(
        law,
        matches!(
            draining_renew,
            Err(PlacementPortError::Membership(MembershipRefusal::Draining))
        ),
        || format!("draining holder renewal not refused: {draining_renew:?}"),
    )?;
    let released = authority
        .release(grant_a.claim())
        .await
        .map_err(port_error::<Fixture>)?;
    check::<Fixture>(law, released == grant_a.claim().epoch, || {
        format!("draining release epoch mismatch: {released:?}")
    })?;
    let post_release = authority
        .observe(scope)
        .await
        .map_err(port_error::<Fixture>)?;
    let vacant = post_release.check_admission(scope, &scenario.holder_a, PlacementEpochFence::Any);
    check::<Fixture>(
        law,
        vacant
            == Err(PlacementAdmissionRefusal::Vacant {
                last_issued: Some(grant_a.claim().epoch),
            }),
        || format!("post-release read was not Vacant(e1): {vacant:?}"),
    )
}

// =============================================================================
// PLACE-03: Monotonic Epoch Conservation, Split-Brain Exclusion, & Fault Modes
// =============================================================================

async fn verify_place03<Fixture: PlacementFixture>(fixture: &Fixture) -> LawResult<Fixture> {
    let law = PlacementLaw::Place03MonotonicEpochAndSplitBrain;
    run_with_authority(fixture, law, async |authority, _clock| {
        let scenario = ScenarioContext::new("place-03");
        let scope = scenario.scope("entity-p03");

        for holder in [&scenario.holder_a, &scenario.holder_b] {
            fixture
                .set_member_eligibility(
                    authority.as_ref(),
                    &scenario.deployment,
                    holder,
                    MemberEligibility::Eligible,
                )
                .await
                .map_err(fixture_error::<Fixture>)?;
        }

        verify_place03_monotonic_epochs(fixture, &authority, &scenario, &scope).await?;
        verify_place03_fault_modes::<Fixture>(&authority, &scenario).await
    })
    .await
}

async fn verify_place03_monotonic_epochs<Fixture: PlacementFixture>(
    fixture: &Fixture,
    authority: &Arc<Fixture::Authority>,
    scenario: &ScenarioContext,
    scope: &PlacementScope,
) -> LawResult<Fixture> {
    let law = PlacementLaw::Place03MonotonicEpochAndSplitBrain;
    let grant_1 = authority
        .acquire(scenario.acquire(scope.clone(), scenario.holder_a.clone(), 10))
        .await
        .map_err(port_error::<Fixture>)?;
    let e1 = grant_1.claim().epoch;

    let competing = authority
        .acquire(scenario.acquire(scope.clone(), scenario.holder_b.clone(), 10))
        .await;
    check::<Fixture>(
        law,
        matches!(
            competing,
            Err(PlacementPortError::Refused(OwnedPlacementRefusal::Held { epoch, .. }))
                if epoch == e1
        ),
        || format!("split-brain competing acquire not rejected with Held(e1): {competing:?}"),
    )?;

    let grant_2 = authority
        .acquire(scenario.supersede(
            scope.clone(),
            scenario.holder_b.clone(),
            grant_1.claim().clone(),
            10,
        ))
        .await
        .map_err(port_error::<Fixture>)?;
    let e2 = grant_2.claim().epoch;
    check::<Fixture>(law, e2 > e1, || {
        format!("supersession epoch did not strictly advance: {e2:?} <= {e1:?}")
    })?;

    let released = authority
        .release(grant_2.claim())
        .await
        .map_err(port_error::<Fixture>)?;
    check::<Fixture>(law, released == e2, || {
        format!("release returned wrong epoch: {released:?} != {e2:?}")
    })?;

    let grant_3 = authority
        .acquire(scenario.acquire(scope.clone(), scenario.holder_a.clone(), 10))
        .await
        .map_err(port_error::<Fixture>)?;
    let e3 = grant_3.claim().epoch;
    check::<Fixture>(law, e3 > e2, || {
        format!("post-release epoch regressed or reused: {e3:?} <= {e2:?}")
    })?;

    let _ = fixture
        .advance_clock_by(authority.as_ref(), nz64(15))
        .await
        .map_err(fixture_error::<Fixture>)?;
    let grant_4 = authority
        .acquire(scenario.acquire(scope.clone(), scenario.holder_b.clone(), 10))
        .await
        .map_err(port_error::<Fixture>)?;
    let e4 = grant_4.claim().epoch;
    check::<Fixture>(law, e4 > e3, || {
        format!("post-expiry epoch did not strictly advance: {e4:?} <= {e3:?}")
    })
}

async fn verify_place03_fault_modes<Fixture: PlacementFixture>(
    authority: &Arc<Fixture::Authority>,
    scenario: &ScenarioContext,
) -> LawResult<Fixture> {
    let law = PlacementLaw::Place03MonotonicEpochAndSplitBrain;
    let faulty = FaultyPlacementAuthority::new(Arc::clone(authority));
    let fault_scope = scenario.scope("entity-p03-fault");

    faulty.set_mode(PlacementFaultMode::Unavailable);
    let unavailable_acq = faulty
        .acquire(scenario.acquire(fault_scope.clone(), scenario.holder_a.clone(), 10))
        .await;
    let unavailable_obs = faulty.observe(&fault_scope).await;
    check::<Fixture>(
        law,
        matches!(unavailable_acq, Err(PlacementPortError::Unavailable(_)))
            && matches!(unavailable_obs, Err(PlacementPortError::Unavailable(_))),
        || format!("Unavailable mode failed: {unavailable_acq:?} / {unavailable_obs:?}"),
    )?;

    faulty.set_mode(PlacementFaultMode::UncertainBeforeCommit);
    let unc_before = faulty
        .acquire(scenario.acquire(fault_scope.clone(), scenario.holder_a.clone(), 10))
        .await;
    let obs_before = faulty
        .observe(&fault_scope)
        .await
        .map_err(|err| violated::<Fixture>(law, format!("observe failed before commit: {err}")))?;
    check::<Fixture>(
        law,
        matches!(unc_before, Err(PlacementPortError::Uncertain(_)))
            && matches!(
                obs_before.check_admission(
                    &fault_scope,
                    &scenario.holder_a,
                    PlacementEpochFence::Any
                ),
                Err(PlacementAdmissionRefusal::Vacant { last_issued: None })
            ),
        || format!("UncertainBeforeCommit failed conservation: {unc_before:?} / {obs_before:?}"),
    )?;

    faulty.set_mode(PlacementFaultMode::UncertainAfterCommit);
    let unc_after = faulty
        .acquire(scenario.acquire(fault_scope.clone(), scenario.holder_a.clone(), 10))
        .await;
    let obs_after = faulty
        .observe(&fault_scope)
        .await
        .map_err(|err| violated::<Fixture>(law, format!("observe failed after commit: {err}")))?;
    check::<Fixture>(
        law,
        matches!(unc_after, Err(PlacementPortError::Uncertain(_)))
            && obs_after
                .check_admission(&fault_scope, &scenario.holder_a, PlacementEpochFence::Any)
                .is_ok(),
        || format!("UncertainAfterCommit lost grant: {unc_after:?} / {obs_after:?}"),
    )
}

// =============================================================================
// PLACE-03-LAPSE, -RELEASE, -SUCCESSOR: Authority Row Properties
// =============================================================================

const AUTHORITY_ROW_TERM: u64 = 10;
const AUTHORITY_ROW_LATER: u64 = 5;

fn volatile(mut request: GrantAcquisition) -> GrantAcquisition {
    request.policy.family.durability = Durability::Volatile;
    request.candidate.durability = Durability::Volatile;
    request
}

async fn admit_holder_pair<Fixture: PlacementFixture>(
    fixture: &Fixture,
    authority: &Fixture::Authority,
    scenario: &ScenarioContext,
) -> LawResult<Fixture> {
    for holder in [&scenario.holder_a, &scenario.holder_b] {
        fixture
            .set_member_eligibility(
                authority,
                &scenario.deployment,
                holder,
                MemberEligibility::Eligible,
            )
            .await
            .map_err(fixture_error::<Fixture>)?;
    }
    Ok(())
}

async fn acquire_volatile<Fixture: PlacementFixture>(
    authority: &Fixture::Authority,
    scenario: &ScenarioContext,
    scope: &PlacementScope,
    holder: &Holder,
) -> LawResult<Fixture, PlacementGrant> {
    authority
        .acquire(volatile(scenario.acquire(
            scope.clone(),
            holder.clone(),
            AUTHORITY_ROW_TERM,
        )))
        .await
        .map_err(port_error::<Fixture>)
}

async fn observe_row<Fixture: PlacementFixture>(
    authority: &Fixture::Authority,
    law: PlacementLaw,
    scope: &PlacementScope,
) -> LawResult<Fixture, PlacementRead> {
    let read = authority
        .observe(scope)
        .await
        .map_err(port_error::<Fixture>)?;
    check::<Fixture>(law, read.row().is_some(), || {
        format!("observe reported an unavailable authority: {read:?}")
    })?;
    Ok(read)
}

fn observed_ownership(read: &PlacementRead) -> Option<&Ownership> {
    read.row().map(|row| &row.ownership)
}

fn holds_grant(read: &PlacementRead, grant: &PlacementGrant) -> bool {
    matches!(
        observed_ownership(read),
        Some(Ownership::Held(lease))
            if lease.holder() == &grant.claim().holder
                && lease.epoch() == grant.claim().epoch
                && lease.expires_at() == grant.expires_at()
    )
}

async fn advance_to<Fixture: PlacementFixture>(
    fixture: &Fixture,
    authority: &Fixture::Authority,
    clock: &Fixture::Clock,
    law: PlacementLaw,
    target: AuthorityTime,
) -> LawResult<Fixture> {
    let now = clock.now();
    let delta = target
        .0
        .checked_sub(now.0)
        .and_then(NonZeroU64::new)
        .ok_or_else(|| {
            violated::<Fixture>(law, format!("clock {now:?} already reached {target:?}"))
        })?;
    let reached = fixture
        .advance_clock_by(authority, delta)
        .await
        .map_err(fixture_error::<Fixture>)?;
    check::<Fixture>(law, reached == target, || {
        format!("clock advanced to {reached:?}, expected {target:?}")
    })
}

async fn verify_place03_lapse<Fixture: PlacementFixture>(fixture: &Fixture) -> LawResult<Fixture> {
    let law = PlacementLaw::Place03LapseStaysVisible;
    run_with_authority(fixture, law, async |authority, clock| {
        let scenario = ScenarioContext::new("place-03-lapse");
        let scope = scenario.scope("entity-p03-lapse");
        admit_holder_pair(fixture, authority.as_ref(), &scenario).await?;
        let grant =
            acquire_volatile::<Fixture>(authority.as_ref(), &scenario, &scope, &scenario.holder_a)
                .await?;
        let expires_at = grant.expires_at();
        let last_live = expires_at.0.checked_sub(1).map(AuthorityTime);
        let after = expires_at
            .0
            .checked_add(AUTHORITY_ROW_LATER)
            .map(AuthorityTime);
        let (Some(last_live), Some(after)) = (last_live, after) else {
            return Err(violated::<Fixture>(
                law,
                format!("lease expiry {expires_at:?} leaves no tick before or after it"),
            ));
        };

        advance_to(fixture, authority.as_ref(), clock.as_ref(), law, last_live).await?;
        let live = observe_row::<Fixture>(authority.as_ref(), law, &scope).await?;
        check::<Fixture>(
            law,
            holds_grant(&live, &grant) && live.grant() == Ok(grant.clone()),
            || format!("lease is not live one tick before its expiry {expires_at:?}: {live:?}"),
        )?;

        for observed_at in [expires_at, after] {
            advance_to(
                fixture,
                authority.as_ref(),
                clock.as_ref(),
                law,
                observed_at,
            )
            .await?;
            let lapsed = observe_row::<Fixture>(authority.as_ref(), law, &scope).await?;
            check::<Fixture>(
                law,
                holds_grant(&lapsed, &grant)
                    && lapsed.grant() == Err(FenceRefusal::Expired { at: expires_at }),
                || {
                    format!(
                        "lease lapsed at {expires_at:?} without release is not an expired Held \
                         row at {observed_at:?}: {lapsed:?}"
                    )
                },
            )?;
        }
        Ok(())
    })
    .await
}

async fn check_still_held<Fixture: PlacementFixture>(
    authority: &Fixture::Authority,
    law: PlacementLaw,
    grant: &PlacementGrant,
    attempt: &str,
    refused: bool,
) -> LawResult<Fixture> {
    check::<Fixture>(law, refused, || format!("{attempt} was not refused"))?;
    let read = observe_row::<Fixture>(authority, law, &grant.claim().scope).await?;
    check::<Fixture>(law, holds_grant(&read, grant), || {
        format!("refused {attempt} changed the row held by {grant:?}: {read:?}")
    })
}

async fn verify_place03_release<Fixture: PlacementFixture>(
    fixture: &Fixture,
) -> LawResult<Fixture> {
    let law = PlacementLaw::Place03VacantOnlyByRelease;
    run_with_authority(fixture, law, async |authority, _clock| {
        let scenario = ScenarioContext::new("place-03-release");
        let scope = scenario.scope("entity-p03-release");
        admit_holder_pair(fixture, authority.as_ref(), &scenario).await?;
        let grant =
            acquire_volatile::<Fixture>(authority.as_ref(), &scenario, &scope, &scenario.holder_a)
                .await?;
        let epoch = grant.claim().epoch;
        let foreign = PlacementClaim {
            scope: scope.clone(),
            holder: scenario.holder_b.clone(),
            epoch,
        };
        let later_epoch = PlacementClaim {
            epoch: epoch.checked_next().ok_or_else(|| {
                violated::<Fixture>(law, format!("epoch {epoch:?} has no successor"))
            })?,
            ..grant.claim().clone()
        };

        let foreign_renewal = authority
            .renew(GrantRenewal {
                claim: foreign.clone(),
                term: nz64(AUTHORITY_ROW_TERM),
            })
            .await;
        check_still_held::<Fixture>(
            authority.as_ref(),
            law,
            &grant,
            "renewal by a foreign holder",
            foreign_renewal.is_err(),
        )
        .await?;

        fixture
            .set_member_eligibility(
                authority.as_ref(),
                &scenario.deployment,
                &scenario.holder_a,
                MemberEligibility::Refused(MembershipRefusal::Draining),
            )
            .await
            .map_err(fixture_error::<Fixture>)?;
        let draining_renewal = authority
            .renew(GrantRenewal {
                claim: grant.claim().clone(),
                term: nz64(AUTHORITY_ROW_TERM),
            })
            .await;
        check_still_held::<Fixture>(
            authority.as_ref(),
            law,
            &grant,
            "renewal by a draining holder",
            draining_renewal.is_err(),
        )
        .await?;
        admit_holder_pair(fixture, authority.as_ref(), &scenario).await?;

        for (attempt, claim) in [
            ("release by a foreign holder", &foreign),
            ("release at a later epoch", &later_epoch),
        ] {
            let released = authority.release(claim).await;
            check_still_held::<Fixture>(
                authority.as_ref(),
                law,
                &grant,
                attempt,
                released.is_err(),
            )
            .await?;
        }

        let released = authority
            .release(grant.claim())
            .await
            .map_err(port_error::<Fixture>)?;
        check::<Fixture>(law, released == epoch, || {
            format!("release returned {released:?}, expected {epoch:?}")
        })?;
        let vacant = observe_row::<Fixture>(authority.as_ref(), law, &scope).await?;
        check::<Fixture>(
            law,
            observed_ownership(&vacant) == Some(&Ownership::Vacant(epoch)),
            || format!("release of the claim at {epoch:?} did not leave Vacant: {vacant:?}"),
        )
    })
    .await
}

fn check_successor<Fixture: PlacementFixture>(
    law: PlacementLaw,
    replacing: &str,
    replaced: Option<OwnershipEpoch>,
    issued: &PlacementGrant,
) -> LawResult<Fixture> {
    let expected = replaced.map_or(
        Some(OwnershipEpoch::new(NonZeroU64::MIN)),
        OwnershipEpoch::checked_next,
    );
    let actual = issued.claim().epoch;
    check::<Fixture>(law, expected == Some(actual), || {
        format!("{replacing} issued {actual:?}, expected {expected:?} after {replaced:?}")
    })
}

async fn verify_place03_successor<Fixture: PlacementFixture>(
    fixture: &Fixture,
) -> LawResult<Fixture> {
    let law = PlacementLaw::Place03ConsecutiveIssuance;
    run_with_authority(fixture, law, async |authority, clock| {
        let scenario = ScenarioContext::new("place-03-successor");
        let scope = scenario.scope("entity-p03-successor");
        admit_holder_pair(fixture, authority.as_ref(), &scenario).await?;
        let unassigned = observe_row::<Fixture>(authority.as_ref(), law, &scope).await?;
        check::<Fixture>(
            law,
            observed_ownership(&unassigned) == Some(&Ownership::Unassigned),
            || format!("fresh scope is not Unassigned: {unassigned:?}"),
        )?;

        let first =
            acquire_volatile::<Fixture>(authority.as_ref(), &scenario, &scope, &scenario.holder_a)
                .await?;
        check_successor::<Fixture>(law, "first grant on an Unassigned scope", None, &first)?;

        let superseding = authority
            .acquire(volatile(scenario.supersede(
                scope.clone(),
                scenario.holder_b.clone(),
                first.claim().clone(),
                AUTHORITY_ROW_TERM,
            )))
            .await
            .map_err(port_error::<Fixture>)?;
        check_successor::<Fixture>(
            law,
            "supersede of a live Held lease",
            Some(first.claim().epoch),
            &superseding,
        )?;

        let _released = authority
            .release(superseding.claim())
            .await
            .map_err(port_error::<Fixture>)?;
        let after_release =
            acquire_volatile::<Fixture>(authority.as_ref(), &scenario, &scope, &scenario.holder_a)
                .await?;
        check_successor::<Fixture>(
            law,
            "acquire of a Vacant scope",
            Some(superseding.claim().epoch),
            &after_release,
        )?;

        advance_to(
            fixture,
            authority.as_ref(),
            clock.as_ref(),
            law,
            after_release.expires_at(),
        )
        .await?;
        let after_lapse =
            acquire_volatile::<Fixture>(authority.as_ref(), &scenario, &scope, &scenario.holder_b)
                .await?;
        check_successor::<Fixture>(
            law,
            "acquire of an expired Held lease",
            Some(after_release.claim().epoch),
            &after_lapse,
        )
    })
    .await
}

// =============================================================================
// PLACE-07: Portable Monotonic Write-Fence Handoff & Uncertainty Conservation
// =============================================================================

async fn verify_place07<Fixture: PlacementFixture>(fixture: &Fixture) -> LawResult<Fixture> {
    let law = PlacementLaw::Place07DurableWriteFenceHandoff;
    run_with_authority(fixture, law, async |authority, _clock| {
        let scenario = ScenarioContext::new("place-07");
        let scope = scenario.scope("entity-p07");

        for holder in [&scenario.holder_a, &scenario.holder_b] {
            fixture
                .set_member_eligibility(
                    authority.as_ref(),
                    &scenario.deployment,
                    holder,
                    MemberEligibility::Eligible,
                )
                .await
                .map_err(fixture_error::<Fixture>)?;
        }

        let mut write_store = EpochFencedWriteStore::default();
        let faulty = FaultyPlacementAuthority::new(Arc::clone(&authority));
        let grant_b =
            verify_place07_initial_handoff::<Fixture>(&faulty, &mut write_store, &scenario, &scope)
                .await?;
        let outcome = verify_place07_uncertain_handoff::<Fixture>(
            &faulty,
            &mut write_store,
            &scenario,
            &scope,
            &grant_b,
        )
        .await;
        drop(faulty);
        outcome
    })
    .await
}

async fn verify_place07_initial_handoff<Fixture: PlacementFixture>(
    faulty: &FaultyPlacementAuthority<Arc<Fixture::Authority>>,
    write_store: &mut EpochFencedWriteStore,
    scenario: &ScenarioContext,
    scope: &PlacementScope,
) -> LawResult<Fixture, PlacementGrant> {
    let law = PlacementLaw::Place07DurableWriteFenceHandoff;
    let grant_a = faulty
        .acquire(scenario.acquire(scope.clone(), scenario.holder_a.clone(), 20))
        .await
        .map_err(|err| violated::<Fixture>(law, format!("holder_a acquire failed: {err}")))?;
    let e1 = grant_a.claim().epoch;
    write_store
        .transfer_authority(e1)
        .map_err(|err| violated::<Fixture>(law, format!("transfer e1 failed: {err:?}")))?;
    write_store
        .commit_guarded(e1, 10)
        .map_err(|err| violated::<Fixture>(law, format!("commit e1 failed: {err:?}")))?;

    let grant_b = faulty
        .acquire(scenario.supersede(
            scope.clone(),
            scenario.holder_b.clone(),
            grant_a.claim().clone(),
            20,
        ))
        .await
        .map_err(|err| violated::<Fixture>(law, format!("holder_b supersede failed: {err}")))?;
    let e2 = grant_b.claim().epoch;
    check::<Fixture>(law, e2 > e1, || {
        format!("handoff epoch did not advance: {e2:?} <= {e1:?}")
    })?;
    write_store
        .transfer_authority(e2)
        .map_err(|err| violated::<Fixture>(law, format!("transfer e2 failed: {err:?}")))?;
    write_store
        .commit_guarded(e2, 20)
        .map_err(|err| violated::<Fixture>(law, format!("commit e2 failed: {err:?}")))?;

    let stale_write = write_store.commit_guarded(e1, 99);
    check::<Fixture>(
        law,
        stale_write
            == Err(WriteFenceRejection::StaleEpoch {
                current: Some(e2),
                offered: e1,
            })
            && write_store.applied_values == [10, 20],
        || format!("stale writer mutated store: {stale_write:?}"),
    )?;
    Ok(grant_b)
}

async fn verify_place07_uncertain_handoff<Fixture: PlacementFixture>(
    faulty: &FaultyPlacementAuthority<Arc<Fixture::Authority>>,
    write_store: &mut EpochFencedWriteStore,
    scenario: &ScenarioContext,
    scope: &PlacementScope,
    grant_b: &PlacementGrant,
) -> LawResult<Fixture> {
    let law = PlacementLaw::Place07DurableWriteFenceHandoff;
    let e2 = grant_b.claim().epoch;

    faulty.set_mode(PlacementFaultMode::UncertainBeforeCommit);
    let unc_before = faulty
        .acquire(scenario.supersede(
            scope.clone(),
            scenario.holder_a.clone(),
            grant_b.claim().clone(),
            20,
        ))
        .await;
    let obs_before = faulty.observe(scope).await.map_err(|err| {
        violated::<Fixture>(law, format!("re-observe failed before commit: {err}"))
    })?;
    check::<Fixture>(
        law,
        matches!(unc_before, Err(PlacementPortError::Uncertain(_)))
            && obs_before
                .check_admission(scope, &scenario.holder_b, PlacementEpochFence::Exact(e2))
                .is_ok(),
        || format!("UncertainBeforeCommit broke handoff state: {unc_before:?} / {obs_before:?}"),
    )?;

    faulty.set_mode(PlacementFaultMode::UncertainAfterCommit);
    let unc_after = faulty
        .acquire(scenario.supersede(
            scope.clone(),
            scenario.holder_a.clone(),
            grant_b.claim().clone(),
            20,
        ))
        .await;
    let obs_after = faulty.observe(scope).await.map_err(|err| {
        violated::<Fixture>(law, format!("re-observe failed after commit: {err}"))
    })?;
    let recovered_grant = obs_after
        .check_admission(scope, &scenario.holder_a, PlacementEpochFence::Any)
        .map_err(|refusal| {
            violated::<Fixture>(
                law,
                format!(
                    "re-observe missed committed successor after UncertainAfterCommit: {refusal:?}"
                ),
            )
        })?;
    let e3 = recovered_grant.claim().epoch;
    check::<Fixture>(
        law,
        matches!(unc_after, Err(PlacementPortError::Uncertain(_))) && e3 > e2,
        || format!("UncertainAfterCommit did not advance epoch: {unc_after:?}, {e3:?} <= {e2:?}"),
    )?;
    write_store
        .transfer_authority(e3)
        .map_err(|err| violated::<Fixture>(law, format!("transfer e3 failed: {err:?}")))?;
    write_store
        .commit_guarded(e3, 30)
        .map_err(|err| violated::<Fixture>(law, format!("commit e3 failed: {err:?}")))?;
    let stale_b = write_store.commit_guarded(e2, 88);
    check::<Fixture>(
        law,
        stale_b
            == Err(WriteFenceRejection::StaleEpoch {
                current: Some(e3),
                offered: e2,
            })
            && write_store.applied_values == [10, 20, 30],
        || format!("old holder B wrote after e3 handoff: {stale_b:?}"),
    )
}

// =============================================================================
// PLACE-11: RouteCache Non-Authority & Redirect Chain Invalidation
// =============================================================================

struct PoisonedRouteCache {
    cache: RouteCache,
    route_time: RouteTime,
}

fn build_poisoned_route_cache<Fixture: PlacementFixture>(
    scenario: &ScenarioContext,
    now: AuthorityTime,
) -> LawResult<Fixture, PoisonedRouteCache> {
    let law = PlacementLaw::Place11RouteCacheNonAuthority;
    let route_time = RouteTime {
        monotonic_millis: 100,
        authority: now,
    };
    let expires_at = AuthorityTime(now.0.saturating_add(1_000));
    let mut cache = RouteCache::new(
        scenario.deployment.clone(),
        scenario.tenant.clone(),
        RouteCacheConfig::standard(),
    );
    let redir_c = NodeAdvertisement::new(
        NodeAdvertisementInput {
            deployment: scenario.deployment.clone(),
            tenant: scenario.tenant.clone(),
            node: scenario.holder_c.node.clone(),
            runtime: scenario.holder_c.runtime.clone(),
            version: AdvertisementVersion {
                epoch: DiscoveryEpoch::Fenced(nz64(1)),
                sequence: 0,
            },
            wire_version: nz64(1),
            route: AdvertisementRouteInput::Redirect {
                target: scenario.holder_a.node.clone(),
            },
            ttl_millis: nz64(5_000),
            expires_at,
        },
        AdvertisementLimits::standard(),
    )
    .map_err(|err| violated::<Fixture>(law, format!("redirect adv failed: {err}")))?;
    let direct_a = NodeAdvertisement::new(
        NodeAdvertisementInput {
            deployment: scenario.deployment.clone(),
            tenant: scenario.tenant.clone(),
            node: scenario.holder_a.node.clone(),
            runtime: scenario.holder_a.runtime.clone(),
            version: AdvertisementVersion {
                epoch: DiscoveryEpoch::Fenced(nz64(1)),
                sequence: 0,
            },
            wire_version: nz64(1),
            route: AdvertisementRouteInput::Direct {
                endpoints: vec![
                    AdvertisementEndpoint::try_from("bombay/v1/place-11-dep/node-a")
                        .expect("valid endpoint"),
                ],
                protocols: vec![AdvertisedProtocol {
                    protocol: scenario.protocol.clone(),
                    schema_version: nz64(1),
                }],
                forwarding: ForwardingSupport::Disabled,
            },
            ttl_millis: nz64(5_000),
            expires_at,
        },
        AdvertisementLimits::standard(),
    )
    .map_err(|err| violated::<Fixture>(law, format!("direct adv failed: {err}")))?;

    let u1 = cache.apply_advertisement(redir_c, expires_at, route_time);
    let u2 = cache.apply_advertisement(direct_a, expires_at, route_time);
    check::<Fixture>(
        law,
        u1.outcome == RouteUpdateOutcome::Accepted && u2.outcome == RouteUpdateOutcome::Accepted,
        || format!("route cache rejected poisoned fixtures: {u1:?} / {u2:?}"),
    )?;
    Ok(PoisonedRouteCache { cache, route_time })
}

async fn verify_place11<Fixture: PlacementFixture>(fixture: &Fixture) -> LawResult<Fixture> {
    let law = PlacementLaw::Place11RouteCacheNonAuthority;
    run_with_authority(fixture, law, async |authority, clock| {
        let scenario = ScenarioContext::new("place-11");
        let scope = scenario.scope("entity-p11");

        for holder in [&scenario.holder_a, &scenario.holder_b] {
            fixture
                .set_member_eligibility(
                    authority.as_ref(),
                    &scenario.deployment,
                    holder,
                    MemberEligibility::Eligible,
                )
                .await
                .map_err(fixture_error::<Fixture>)?;
        }

        let grant_b = authority
            .acquire(scenario.acquire(scope.clone(), scenario.holder_b.clone(), 30))
            .await
            .map_err(port_error::<Fixture>)?;

        let PoisonedRouteCache {
            mut cache,
            route_time,
        } = build_poisoned_route_cache::<Fixture>(&scenario, clock.now())?;
        let requirement = CompatibilityRequirement {
            deployment: &scenario.deployment,
            tenant: &scenario.tenant,
            wire_version: nz64(1),
            protocol: &scenario.protocol,
            schema_version: nz64(1),
        };
        let hinted_holder = match cache.resolve(&scenario.holder_c.node, &requirement, route_time) {
            RouteResolution::Ready { advertisement, .. } => Holder {
                node: advertisement.node().clone(),
                runtime: advertisement.runtime().clone(),
            },
            other => {
                return Err(violated::<Fixture>(
                    law,
                    format!("expected Ready poisoned hint from RouteCache, got {other:?}"),
                ));
            }
        };
        check::<Fixture>(law, hinted_holder == scenario.holder_a, || {
            format!("unexpected hinted holder: {hinted_holder:?}")
        })?;

        let read = authority
            .observe(&scope)
            .await
            .map_err(port_error::<Fixture>)?;
        let wrong_hint = read.check_admission(&scope, &hinted_holder, PlacementEpochFence::Any);
        check::<Fixture>(
            law,
            wrong_hint
                == Err(PlacementAdmissionRefusal::WrongHost {
                    expected: Box::new(scenario.holder_b.clone()),
                    actual: Box::new(scenario.holder_a.clone()),
                }),
            || format!("RouteCache hint bypassed authoritative placement check: {wrong_hint:?}"),
        )?;

        let redirect_source_runtime = cache.active_runtime(&scenario.holder_c.node).cloned();
        let redirect_target_runtime = cache.active_runtime(&scenario.holder_a.node).cloned();
        check::<Fixture>(
            law,
            redirect_source_runtime.as_ref() == Some(&scenario.holder_c.runtime)
                && redirect_target_runtime.as_ref() == Some(&scenario.holder_a.runtime),
            || "active_runtime missing for redirect chain".to_owned(),
        )?;
        cache.invalidate(&scenario.holder_c.node, &scenario.holder_c.runtime);
        cache.invalidate(&scenario.holder_a.node, &scenario.holder_a.runtime);
        check::<Fixture>(
            law,
            cache.active_runtime(&scenario.holder_c.node).is_none()
                && cache.active_runtime(&scenario.holder_a.node).is_none()
                && matches!(
                    cache.resolve(&scenario.holder_c.node, &requirement, route_time),
                    RouteResolution::StaleRoute { .. }
                ),
            || "redirect chain invalidation left active route behind".to_owned(),
        )?;

        let real_host = read.check_admission(
            &scope,
            &scenario.holder_b,
            PlacementEpochFence::Exact(grant_b.claim().epoch),
        );
        check::<Fixture>(law, real_host == Ok(grant_b), || {
            format!("authoritative holder_b admission failed: {real_host:?}")
        })
    })
    .await
}
