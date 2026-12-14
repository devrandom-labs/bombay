//! Runtime-layer placement conformance laws (`PLACE-05`, `PLACE-06`, `PLACE-10`)
//! exercising [`GrantGatedEntityRuntime`], [`ActiveGrantTable`], and [`SharedStormLimiter`].

use core::convert::Infallible;
use core::future::{Future, ready};
use core::time::Duration;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::domain::auth::DiscoveryEpoch;
use crate::entity::{
    Activated, ActivationId, AdmissionFailure, DirectoryConfig, EntityId, EntityRuntime,
    EntityShutdown, FenceFailure, GrantGatedActivationError, GrantGatedEntityRuntime,
    LocalEntityRuntime, PlacementActivationObserver, PlacementScopeResolver, Refusal,
    RetirementMode,
};
use crate::ports::placement::{
    ActiveGrantConfig, ActiveGrantTable, AdvertisementGrantCheck, AuthorityClock, AuthorityTime,
    DeploymentId, GrantAcquisition, GrantAcquisitionMode, GrantRenewal, Holder, MemberEligibility,
    OwnershipEpoch, PlacementAdmissionRefusal, PlacementAuthorityPort, PlacementClaim,
    PlacementEpochFence, PlacementGrant, PlacementPortError, PlacementRead, PlacementScope,
    PlacementStormConfig, ProtocolName, ReconcileOutcome, SharedStormLimiter, StormRefusal,
};

use super::faults::{FaultyPlacementAuthority, PlacementFaultMode};
use super::laws::{
    LawResult, NODE_A_AID, ScenarioContext, check, fixture_error, nz64, nzu, port_error,
    run_with_authority, sample_acquisition, sample_deployment, sample_holder, sample_protocol,
    sample_scope, violated,
};
use super::{PlacementFixture, PlacementLaw};

// =============================================================================
// Counting LocalEntityRuntime, Observer, & CountingAuthority
// =============================================================================

#[derive(Debug, Default)]
struct ProbeCounters {
    activations: AtomicUsize,
    deliveries: AtomicUsize,
    retirements: AtomicUsize,
}

#[derive(Clone, Default)]
struct CountingEntityPort {
    counters: Arc<ProbeCounters>,
}

impl CountingEntityPort {
    fn activations(&self) -> usize {
        self.counters.activations.load(Ordering::Acquire)
    }

    fn deliveries(&self) -> usize {
        self.counters.deliveries.load(Ordering::Acquire)
    }
}

impl LocalEntityRuntime<String, String> for CountingEntityPort {
    type Origin = ();
    type Endpoint = String;
    type Lease = String;
    type ActivationError = Infallible;
    type Task = JoinHandle<()>;
    type TaskFailure = tokio::task::JoinError;
    type RetirementFailure = Infallible;

    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) -> Self::Task {
        tokio::spawn(task)
    }

    async fn join(task: &mut Self::Task) -> Result<(), Self::TaskFailure> {
        task.await
    }

    fn activate(
        &self,
        entity_id: EntityId<String>,
        _activation_id: ActivationId,
    ) -> impl Future<Output = Result<Activated<Self::Endpoint, Self::Lease>, Self::ActivationError>> + Send
    {
        self.counters.activations.fetch_add(1, Ordering::AcqRel);
        let key = entity_id.into_inner();
        ready(Ok(Activated {
            endpoint: key.clone(),
            lease: key,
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
        self.counters.deliveries.fetch_add(1, Ordering::AcqRel);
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
        self.counters.retirements.fetch_add(1, Ordering::AcqRel);
        ready(Ok(()))
    }
}

#[derive(Clone)]
struct StaticScopeResolver {
    deployment: DeploymentId,
    holder: Holder,
    protocol: ProtocolName,
    lease_term: u64,
}

impl PlacementScopeResolver<String> for StaticScopeResolver {
    type Error = Infallible;

    fn resolve(&self, entity_id: &EntityId<String>) -> Result<GrantAcquisition, Self::Error> {
        let scope = sample_scope(&self.deployment, entity_id.get());
        Ok(sample_acquisition(
            scope,
            self.holder.clone(),
            self.protocol.clone(),
            self.lease_term,
            GrantAcquisitionMode::Acquire,
        ))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ObservedFailureKind {
    Membership,
    Uncertain,
    Unavailable,
    StormCooldown,
    StormBurst,
    StormInFlight,
    Other,
}

#[derive(Clone, Default)]
struct RecordingObserver {
    kinds: Arc<Mutex<Vec<ObservedFailureKind>>>,
    notify: Arc<Notify>,
}

impl RecordingObserver {
    async fn wait_for_len<Fixture: PlacementFixture>(
        &self,
        law: PlacementLaw,
        min_len: usize,
    ) -> Result<
        Vec<ObservedFailureKind>,
        super::PlacementConformanceFailure<
            Fixture::Error,
            <Fixture::Authority as PlacementAuthorityPort>::Error,
        >,
    > {
        let wait = async {
            loop {
                let mut notified = core::pin::pin!(self.notify.notified());
                let _ = notified.as_mut().enable();
                {
                    let guard = self.kinds.lock();
                    if guard.len() >= min_len {
                        return guard.clone();
                    }
                }
                notified.await;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .map_err(|elapsed| {
                let observed = {
                    let guard = self.kinds.lock();
                    guard.clone()
                };
                violated::<Fixture>(
                    law,
                    format!(
                        "timed out ({elapsed}) waiting for {min_len} activation_failed observation(s); observed={observed:?}",
                    ),
                )
            })
    }
}

impl<InnerError, InnerRetirementFailure, PortError, ScopeError>
    PlacementActivationObserver<String, InnerError, InnerRetirementFailure, PortError, ScopeError>
    for RecordingObserver
where
    PortError: core::error::Error + Send + Sync + 'static,
{
    fn activation_failed(
        &self,
        _entity_id: &EntityId<String>,
        _activation_id: ActivationId,
        error: &GrantGatedActivationError<
            InnerError,
            InnerRetirementFailure,
            PortError,
            ScopeError,
        >,
    ) {
        let kind = match error {
            GrantGatedActivationError::Placement(PlacementPortError::Membership(_)) => {
                ObservedFailureKind::Membership
            }
            GrantGatedActivationError::Placement(PlacementPortError::Uncertain(_)) => {
                ObservedFailureKind::Uncertain
            }
            GrantGatedActivationError::Placement(PlacementPortError::Unavailable(_)) => {
                ObservedFailureKind::Unavailable
            }
            GrantGatedActivationError::Storm(StormRefusal::ScopeCooldown { .. }) => {
                ObservedFailureKind::StormCooldown
            }
            GrantGatedActivationError::Storm(StormRefusal::BurstBudgetExceeded { .. }) => {
                ObservedFailureKind::StormBurst
            }
            GrantGatedActivationError::Storm(StormRefusal::InFlightLimitExceeded) => {
                ObservedFailureKind::StormInFlight
            }
            _ => ObservedFailureKind::Other,
        };
        let mut guard = self.kinds.lock();
        guard.push(kind);
        drop(guard);
        self.notify.notify_waiters();
    }
}

/// Counting pass-through wrapper verifying storm shedding prevents calls from
/// reaching `Authority::acquire`.
#[derive(Clone)]
struct CountingAuthority<Authority> {
    inner: Authority,
    acquire_calls: Arc<AtomicUsize>,
}

impl<Authority> CountingAuthority<Authority> {
    fn new(inner: Authority) -> Self {
        Self {
            inner,
            acquire_calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn acquire_calls(&self) -> usize {
        self.acquire_calls.load(Ordering::Acquire)
    }
}

impl<Authority: PlacementAuthorityPort> PlacementAuthorityPort for CountingAuthority<Authority> {
    type Error = Authority::Error;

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

// =============================================================================
// PLACE-05: Grant-Gated Activation & Advertisement Enforcement
// =============================================================================

pub(super) async fn verify_place05<Fixture: PlacementFixture>(
    fixture: &Fixture,
) -> LawResult<Fixture> {
    let law = PlacementLaw::Place05GrantGatedActivation;
    run_with_authority(fixture, law, async |authority, clock| {
        let deployment = sample_deployment("place-05-dep");
        let protocol = sample_protocol("account");
        let holder_a = sample_holder(NODE_A_AID, "p05-a");
        let scope = sample_scope(&deployment, "entity-p05");
        let ungranted_scope = sample_scope(&deployment, "entity-p05-other");

        let faulty = FaultyPlacementAuthority::new(Arc::clone(&authority));
        let inner = CountingEntityPort::default();
        let observer = RecordingObserver::default();
        let table = ActiveGrantTable::standard(holder_a.clone());
        let storm = SharedStormLimiter::new(
            PlacementStormConfig::standard().with_refusal_cooldown_ticks(nz64(5)),
        );
        let resolver = StaticScopeResolver {
            deployment: deployment.clone(),
            holder: holder_a.clone(),
            protocol,
            lease_term: 20,
        };
        let gated = GrantGatedEntityRuntime::new(
            inner.clone(),
            faulty.clone(),
            resolver,
            table.clone(),
            Arc::clone(&clock),
        )
        .with_storm_limiter(storm)
        .with_observer(observer.clone());
        let entity_runtime = EntityRuntime::new(DirectoryConfig::default(), gated);

        let harness = Place05Harness {
            faulty: &faulty,
            deployment: &deployment,
            holder_a: &holder_a,
            entity_runtime: &entity_runtime,
            inner: &inner,
            observer: &observer,
        };
        let outcome: LawResult<Fixture> = async {
            verify_place05_blocked_activations(fixture, &authority, &harness).await?;

            let ok = entity_runtime
                .admit(
                    (),
                    EntityId::new(String::from("entity-p05")),
                    String::from("cmd-3"),
                )
                .await;
            check::<Fixture>(
                law,
                ok.is_ok() && inner.activations() == 1 && inner.deliveries() == 1,
                || {
                    format!(
                        "granted activation failed: ok={ok:?}, activations={}",
                        inner.activations()
                    )
                },
            )?;
            verify_place05_advertisement_gate::<Fixture>(
                &table,
                &holder_a,
                &scope,
                &ungranted_scope,
                clock.now(),
            )
        }
        .await;

        let shutdown = entity_runtime.shutdown().await;
        drop(entity_runtime);
        drop(faulty);
        outcome?;
        check::<Fixture>(
            law,
            matches!(shutdown, EntityShutdown::Settled { .. })
                && table.live_grant(&scope).is_none(),
            || format!("shutdown did not settle or clear grant: {shutdown:?}"),
        )?;
        let after_shutdown = authority
            .observe(&scope)
            .await
            .map_err(port_error::<Fixture>)?;
        check::<Fixture>(
            law,
            matches!(
                after_shutdown.check_admission(&scope, &holder_a, PlacementEpochFence::Any),
                Err(PlacementAdmissionRefusal::Vacant { .. })
            ),
            || format!("authority slot was not released on shutdown: {after_shutdown:?}"),
        )
    })
    .await
}

struct Place05Harness<'a, Authority, RuntimePort>
where
    RuntimePort: LocalEntityRuntime<String, String, Origin = ()>,
{
    faulty: &'a FaultyPlacementAuthority<Arc<Authority>>,
    deployment: &'a DeploymentId,
    holder_a: &'a Holder,
    entity_runtime: &'a EntityRuntime<String, String, RuntimePort>,
    inner: &'a CountingEntityPort,
    observer: &'a RecordingObserver,
}

async fn verify_place05_blocked_activations<Fixture: PlacementFixture, RuntimePort>(
    fixture: &Fixture,
    authority: &Arc<Fixture::Authority>,
    harness: &Place05Harness<'_, Fixture::Authority, RuntimePort>,
) -> LawResult<Fixture>
where
    RuntimePort: LocalEntityRuntime<String, String, Origin = ()>,
{
    let law = PlacementLaw::Place05GrantGatedActivation;
    let denied = harness
        .entity_runtime
        .admit(
            (),
            EntityId::new(String::from("entity-p05")),
            String::from("cmd-1"),
        )
        .await;
    check::<Fixture>(
        law,
        matches!(
            denied,
            Err(AdmissionFailure::Refused {
                reason: Refusal::Unavailable,
                ..
            })
        ) && harness.inner.activations() == 0,
        || {
            format!(
                "unadmitted activation succeeded or hydrated entity: denied={denied:?}, activations={}",
                harness.inner.activations(),
            )
        },
    )?;
    let observed_after_denied = harness.observer.wait_for_len::<Fixture>(law, 1).await?;
    check::<Fixture>(
        law,
        observed_after_denied.contains(&ObservedFailureKind::Membership),
        || {
            format!(
                "unadmitted activation lost Membership error: observer={observed_after_denied:?}"
            )
        },
    )?;

    fixture
        .set_member_eligibility(
            authority.as_ref(),
            harness.deployment,
            harness.holder_a,
            MemberEligibility::Eligible,
        )
        .await
        .map_err(fixture_error::<Fixture>)?;
    let _ = fixture
        .advance_clock_by(authority.as_ref(), nz64(6))
        .await
        .map_err(fixture_error::<Fixture>)?;
    harness
        .faulty
        .set_mode(PlacementFaultMode::UncertainBeforeCommit);
    let uncertain = harness
        .entity_runtime
        .admit(
            (),
            EntityId::new(String::from("entity-p05")),
            String::from("cmd-2"),
        )
        .await;
    check::<Fixture>(
        law,
        uncertain.is_err() && harness.inner.activations() == 0,
        || {
            format!(
                "uncertain acquisition succeeded or hydrated entity: uncertain={uncertain:?}, activations={}",
                harness.inner.activations(),
            )
        },
    )?;
    let observed_after_uncertain = harness.observer.wait_for_len::<Fixture>(law, 2).await?;
    check::<Fixture>(
        law,
        observed_after_uncertain.contains(&ObservedFailureKind::Uncertain),
        || {
            format!(
                "uncertain acquisition lost Uncertain error: observer={observed_after_uncertain:?}"
            )
        },
    )?;
    let _ = fixture
        .advance_clock_by(authority.as_ref(), nz64(6))
        .await
        .map_err(fixture_error::<Fixture>)?;
    harness.faulty.set_mode(PlacementFaultMode::PassThrough);
    Ok(())
}

fn verify_place05_advertisement_gate<Fixture: PlacementFixture>(
    table: &ActiveGrantTable,
    holder_a: &Holder,
    scope: &PlacementScope,
    ungranted_scope: &PlacementScope,
    now: AuthorityTime,
) -> LawResult<Fixture> {
    let law = PlacementLaw::Place05GrantGatedActivation;
    let live_grant = table
        .check_live(scope, now, PlacementEpochFence::Any)
        .map_err(|refusal| {
            violated::<Fixture>(
                law,
                format!("active grant missing after activation: {refusal:?}"),
            )
        })?;
    let adv_ok = table.check_advertisement(AdvertisementGrantCheck {
        node: &holder_a.node,
        runtime: &holder_a.runtime,
        advertised_epoch: DiscoveryEpoch::Fenced(live_grant.claim().epoch.get()),
        scopes: core::slice::from_ref(scope),
        now,
    });
    check::<Fixture>(law, adv_ok == Ok(Some(live_grant.claim().epoch)), || {
        format!("valid fenced advertisement refused: {adv_ok:?}")
    })?;
    let adv_volatile = table.check_advertisement(AdvertisementGrantCheck {
        node: &holder_a.node,
        runtime: &holder_a.runtime,
        advertised_epoch: DiscoveryEpoch::Volatile,
        scopes: core::slice::from_ref(scope),
        now,
    });
    check::<Fixture>(
        law,
        adv_volatile == Err(PlacementAdmissionRefusal::MissingEpoch),
        || format!("volatile advertisement with live grant not refused: {adv_volatile:?}"),
    )?;
    let adv_ungranted = table.check_advertisement(AdvertisementGrantCheck {
        node: &holder_a.node,
        runtime: &holder_a.runtime,
        advertised_epoch: DiscoveryEpoch::Fenced(live_grant.claim().epoch.get()),
        scopes: core::slice::from_ref(ungranted_scope),
        now,
    });
    check::<Fixture>(
        law,
        matches!(adv_ungranted, Err(PlacementAdmissionRefusal::Vacant { .. })),
        || format!("ungranted scope advertisement not refused: {adv_ungranted:?}"),
    )
}

// =============================================================================
// PLACE-06: Epoch-Fenced Admission, Supersession Eviction, & Expiry Fencing
// =============================================================================

pub(super) async fn verify_place06<Fixture: PlacementFixture>(
    fixture: &Fixture,
) -> LawResult<Fixture> {
    let law = PlacementLaw::Place06EpochFencedAdmission;
    run_with_authority(fixture, law, async |authority, clock| {
        let scenario = ScenarioContext::new("place-06");
        let scope_1 = scenario.scope("entity-p06-superseded");
        let scope_2 = scenario.scope("entity-p06-expired");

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

        let inner = CountingEntityPort::default();
        let table = ActiveGrantTable::standard(scenario.holder_a.clone());
        let resolver = StaticScopeResolver {
            deployment: scenario.deployment.clone(),
            holder: scenario.holder_a.clone(),
            protocol: scenario.protocol.clone(),
            lease_term: 20,
        };
        let gated = GrantGatedEntityRuntime::new(
            inner.clone(),
            Arc::clone(&authority),
            resolver,
            table.clone(),
            Arc::clone(&clock),
        );
        let entity_runtime = EntityRuntime::new(DirectoryConfig::default(), gated);

        let harness = Place06Harness {
            table: &table,
            entity_runtime: &entity_runtime,
            inner: &inner,
        };
        let outcome: LawResult<Fixture> = async {
            verify_place06_supersession::<Fixture, _>(
                &authority,
                &scenario,
                clock.now(),
                &harness,
                &scope_1,
            )
            .await?;
            verify_place06_expiry::<Fixture, _>(fixture, &authority, &clock, &harness, &scope_2)
                .await
        }
        .await;

        let shutdown = entity_runtime.shutdown().await;
        drop(entity_runtime);
        outcome?;
        check::<Fixture>(
            law,
            matches!(shutdown, EntityShutdown::Settled { .. }),
            || format!("failover/expired shutdown became unsettled: {shutdown:?}"),
        )
    })
    .await
}

struct Place06Harness<'a, RuntimePort>
where
    RuntimePort: LocalEntityRuntime<String, String, Origin = ()>,
{
    table: &'a ActiveGrantTable,
    entity_runtime: &'a EntityRuntime<String, String, RuntimePort>,
    inner: &'a CountingEntityPort,
}

async fn verify_place06_supersession<Fixture: PlacementFixture, RuntimePort>(
    authority: &Arc<Fixture::Authority>,
    scenario: &ScenarioContext,
    now: AuthorityTime,
    harness: &Place06Harness<'_, RuntimePort>,
    scope_1: &PlacementScope,
) -> LawResult<Fixture>
where
    RuntimePort: LocalEntityRuntime<String, String, Origin = ()>,
{
    let law = PlacementLaw::Place06EpochFencedAdmission;
    harness
        .entity_runtime
        .admit(
            (),
            EntityId::new(String::from("entity-p06-superseded")),
            String::from("c1"),
        )
        .await
        .map_err(|err| violated::<Fixture>(law, format!("initial admit failed: {err:?}")))?;
    let grant_1 = harness
        .table
        .live_grant(scope_1)
        .ok_or_else(|| violated::<Fixture>(law, "missing grant_1 after activation"))?;
    let e1 = grant_1.claim().epoch;

    let future_epoch = e1
        .checked_next()
        .ok_or_else(|| violated::<Fixture>(law, "epoch overflow"))?;
    let stale_fence =
        harness
            .table
            .check_live(scope_1, now, PlacementEpochFence::AtLeast(future_epoch));
    check::<Fixture>(
        law,
        matches!(
            stale_fence,
            Err(PlacementAdmissionRefusal::StaleEpoch { offered, .. }) if offered == e1
        ),
        || format!("epoch fence did not reject lower epoch: {stale_fence:?}"),
    )?;

    let grant_2 = authority
        .acquire(scenario.supersede(
            scope_1.clone(),
            scenario.holder_b.clone(),
            grant_1.claim().clone(),
            20,
        ))
        .await
        .map_err(port_error::<Fixture>)?;
    let read_2 = authority
        .observe(scope_1)
        .await
        .map_err(port_error::<Fixture>)?;
    let reconciled = harness.table.reconcile_read(scope_1, &read_2);
    check::<Fixture>(
        law,
        reconciled == ReconcileOutcome::Evicted(grant_1) && grant_2.claim().epoch > e1,
        || format!("superseded grant was not evicted on reconcile_read: {reconciled:?}"),
    )?;

    let deliveries_before = harness.inner.deliveries();
    let evicted_delivery = harness
        .entity_runtime
        .admit(
            (),
            EntityId::new(String::from("entity-p06-superseded")),
            String::from("c2"),
        )
        .await;
    check::<Fixture>(
        law,
        evicted_delivery.is_err() && harness.inner.deliveries() == deliveries_before,
        || format!("evicted entity accepted command: {evicted_delivery:?}"),
    )
}

async fn verify_place06_expiry<Fixture: PlacementFixture, RuntimePort>(
    fixture: &Fixture,
    authority: &Arc<Fixture::Authority>,
    clock: &Arc<Fixture::Clock>,
    harness: &Place06Harness<'_, RuntimePort>,
    scope_2: &PlacementScope,
) -> LawResult<Fixture>
where
    RuntimePort: LocalEntityRuntime<String, String, Origin = ()>,
{
    let law = PlacementLaw::Place06EpochFencedAdmission;
    harness
        .entity_runtime
        .admit(
            (),
            EntityId::new(String::from("entity-p06-expired")),
            String::from("c3"),
        )
        .await
        .map_err(|err| violated::<Fixture>(law, format!("entity 2 admit failed: {err:?}")))?;
    let deliveries_after_e2 = harness.inner.deliveries();
    let _ = fixture
        .advance_clock_by(authority.as_ref(), nz64(25))
        .await
        .map_err(fixture_error::<Fixture>)?;
    let expired_check = harness
        .table
        .check_live(scope_2, clock.now(), PlacementEpochFence::Any);
    check::<Fixture>(
        law,
        matches!(
            expired_check,
            Err(PlacementAdmissionRefusal::Expired { .. })
        ),
        || format!("expired grant not rejected by check_live: {expired_check:?}"),
    )?;
    let expired_delivery = harness
        .entity_runtime
        .admit(
            (),
            EntityId::new(String::from("entity-p06-expired")),
            String::from("c4"),
        )
        .await;
    check::<Fixture>(
        law,
        expired_delivery.is_err() && harness.inner.deliveries() == deliveries_after_e2,
        || format!("expired entity accepted command: {expired_delivery:?}"),
    )
}

// =============================================================================
// PLACE-10: Bounded Absent-Actor Activation Storms
// =============================================================================

pub(super) async fn verify_place10<Fixture: PlacementFixture>(
    fixture: &Fixture,
) -> LawResult<Fixture> {
    let law = PlacementLaw::Place10ActivationStormBounds;
    run_with_authority(fixture, law, async |authority, clock| {
        let deployment = sample_deployment("place-10-dep");
        let protocol = sample_protocol("account");
        let holder_a = sample_holder(NODE_A_AID, "p10-a");

        let counting = CountingAuthority::new(Arc::clone(&authority));
        let inner = CountingEntityPort::default();
        let observer = RecordingObserver::default();
        let table = ActiveGrantTable::new(
            holder_a.clone(),
            ActiveGrantConfig::standard().with_max_active_grants(nzu(16)),
        );
        let storm_cfg = PlacementStormConfig::standard()
            .with_max_in_flight_acquisitions(nzu(2))
            .with_max_burst_acquisitions(nzu(4))
            .with_window_ticks(nz64(50))
            .with_refusal_cooldown_ticks(nz64(20))
            .with_max_negative_scopes(nzu(3));
        let storm = SharedStormLimiter::new(storm_cfg);
        let resolver = StaticScopeResolver {
            deployment: deployment.clone(),
            holder: holder_a,
            protocol,
            lease_term: 20,
        };
        let gated = GrantGatedEntityRuntime::new(
            inner.clone(),
            counting.clone(),
            resolver,
            table,
            Arc::clone(&clock),
        )
        .with_storm_limiter(storm.clone())
        .with_observer(observer.clone());
        let entity_runtime = EntityRuntime::new(DirectoryConfig::default(), gated);

        let harness = Place10Harness {
            authority: &authority,
            clock: &clock,
            deployment: &deployment,
            entity_runtime: &entity_runtime,
            counting: &counting,
            storm: &storm,
            inner: &inner,
            observer: &observer,
        };
        let outcome: LawResult<Fixture> = async {
            verify_place10_cooldown_and_burst::<Fixture, _>(&harness).await?;

            // Advance past window_ticks (50) and deterministically verify
            // StormRefusal::InFlightLimitExceeded + RAII cancel-and-drop release.
            let _ = fixture
                .advance_clock_by(authority.as_ref(), nz64(55))
                .await
                .map_err(fixture_error::<Fixture>)?;
            verify_place10_in_flight_and_cancel::<Fixture, _>(fixture, &harness).await
        }
        .await;

        let shutdown = entity_runtime.shutdown().await;
        drop(entity_runtime);
        drop(counting);
        outcome?;
        check::<Fixture>(
            law,
            storm.in_flight() == 0 && matches!(shutdown, EntityShutdown::Settled { .. }),
            || {
                format!(
                    "place10 shutdown did not settle or leaked in_flight: in_flight={}, shutdown={shutdown:?}",
                    storm.in_flight()
                )
            },
        )
    })
    .await
}

struct Place10Harness<'a, Authority, Clock, RuntimePort>
where
    RuntimePort: LocalEntityRuntime<String, String, Origin = ()>,
{
    authority: &'a Arc<Authority>,
    clock: &'a Arc<Clock>,
    deployment: &'a DeploymentId,
    entity_runtime: &'a EntityRuntime<String, String, RuntimePort>,
    counting: &'a CountingAuthority<Arc<Authority>>,
    storm: &'a SharedStormLimiter,
    inner: &'a CountingEntityPort,
    observer: &'a RecordingObserver,
}

async fn verify_place10_in_flight_and_cancel<Fixture: PlacementFixture, RuntimePort>(
    fixture: &Fixture,
    harness: &Place10Harness<'_, Fixture::Authority, Fixture::Clock, RuntimePort>,
) -> LawResult<Fixture>
where
    RuntimePort: LocalEntityRuntime<String, String, Origin = ()>,
{
    let law = PlacementLaw::Place10ActivationStormBounds;
    let calls_before = harness.counting.acquire_calls();
    let probe_a = harness
        .storm
        .try_reserve(
            sample_scope(harness.deployment, "inflight-a"),
            harness.clock.now(),
        )
        .map_err(|err| violated::<Fixture>(law, format!("expected in-flight slot 1: {err:?}")))?;
    let probe_b = harness
        .storm
        .try_reserve(
            sample_scope(harness.deployment, "inflight-b"),
            harness.clock.now(),
        )
        .map_err(|err| violated::<Fixture>(law, format!("expected in-flight slot 2: {err:?}")))?;
    let shed = harness
        .entity_runtime
        .admit(
            (),
            EntityId::new(String::from("storm-inflight-3")),
            String::from("m"),
        )
        .await;
    drop(probe_a);
    drop(probe_b);
    check::<Fixture>(
        law,
        shed.is_err()
            && harness.counting.acquire_calls() == calls_before
            && harness.inner.activations() == 0
            && harness.storm.in_flight() == 0,
        || {
            format!(
                "in-flight cap did not shed excess activation: shed={shed:?}, calls={}",
                harness.counting.acquire_calls(),
            )
        },
    )?;
    let observed = harness.observer.wait_for_len::<Fixture>(law, 22).await?;
    check::<Fixture>(
        law,
        observed.contains(&ObservedFailureKind::StormInFlight),
        || format!("in-flight cap lost StormInFlight observation: observer={observed:?}"),
    )?;

    let _ = fixture
        .advance_clock_by(harness.authority.as_ref(), nz64(55))
        .await
        .map_err(fixture_error::<Fixture>)?;
    let cancel_scope = sample_scope(harness.deployment, "cancel-probe");
    for _ in 0..4 {
        let reservation = harness
            .storm
            .try_reserve(cancel_scope.clone(), harness.clock.now())
            .map_err(|err| {
                violated::<Fixture>(law, format!("expected storm slot after reset: {err:?}"))
            })?;
        drop(reservation);
    }
    let after_cancels = harness.storm.try_reserve(cancel_scope, harness.clock.now());
    check::<Fixture>(
        law,
        harness.storm.in_flight() == 0
            && matches!(after_cancels, Err(StormRefusal::BurstBudgetExceeded { .. })),
        || {
            format!(
                "cancel-and-drop bypassed burst cap: in_flight={}, after_cancels={after_cancels:?}",
                harness.storm.in_flight()
            )
        },
    )
}

async fn verify_place10_cooldown_and_burst<Fixture: PlacementFixture, RuntimePort>(
    harness: &Place10Harness<'_, Fixture::Authority, Fixture::Clock, RuntimePort>,
) -> LawResult<Fixture>
where
    RuntimePort: LocalEntityRuntime<String, String, Origin = ()>,
{
    let law = PlacementLaw::Place10ActivationStormBounds;
    let first = harness
        .entity_runtime
        .admit(
            (),
            EntityId::new(String::from("storm-s0")),
            String::from("m1"),
        )
        .await;
    let calls_after_first = harness.counting.acquire_calls();
    let second = harness
        .entity_runtime
        .admit(
            (),
            EntityId::new(String::from("storm-s0")),
            String::from("m2"),
        )
        .await;
    check::<Fixture>(
        law,
        first.is_err()
            && second.is_err()
            && calls_after_first == 1
            && harness.counting.acquire_calls() == 1,
        || {
            format!(
                "cooldown did not shed repeat attempt: first={first:?}, second={second:?}, calls={}",
                harness.counting.acquire_calls(),
            )
        },
    )?;
    let observed_after_second = harness.observer.wait_for_len::<Fixture>(law, 2).await?;
    check::<Fixture>(
        law,
        observed_after_second.contains(&ObservedFailureKind::StormCooldown),
        || format!("cooldown lost StormCooldown observation: observer={observed_after_second:?}"),
    )?;

    for index in 1..20_u32 {
        let id = format!("storm-distinct-{index}");
        let attempt = harness
            .entity_runtime
            .admit((), EntityId::new(id), String::from("burst"))
            .await;
        check::<Fixture>(law, attempt.is_err(), || {
            format!("unadmitted storm attempt {index} unexpectedly succeeded")
        })?;
        check::<Fixture>(law, harness.storm.negative_scope_count() <= 3, || {
            format!(
                "negative_scope_count exceeded cap 3: {}",
                harness.storm.negative_scope_count()
            )
        })?;
    }
    let observed_after_burst = harness.observer.wait_for_len::<Fixture>(law, 21).await?;
    check::<Fixture>(
        law,
        harness.counting.acquire_calls() == 4
            && observed_after_burst.contains(&ObservedFailureKind::StormBurst)
            && harness.inner.activations() == 0,
        || {
            format!(
                "burst storm not bounded at 4: calls={}, activations={}, observer={observed_after_burst:?}",
                harness.counting.acquire_calls(),
                harness.inner.activations(),
            )
        },
    )
}
