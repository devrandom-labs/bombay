//! `FAIL-04` volatile failover witnesses (#485 Steps 3 and 4): the selected policy decides every
//! failover, an application recovery source rebuilds an accepted one before hydration, and the
//! failover path never releases its issued grant.

use core::convert::Infallible;
use core::error::Error;
use core::fmt::Debug;
use core::future::{Future, ready};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bombay::entity::{
    ActivationId, DirectoryConfig, EntityId, EntityRuntime, GrantDisposition,
    GrantGatedActivationError, GrantGatedEntityRuntime, LocalEntityRuntime, OwnershipEnforcement,
    PlacementActivationObserver, PlacementScopeResolver, VolatileFailover, VolatileStateSource,
};
use bombay::placement::{
    ActiveGrantError, ActiveGrantTable, InMemoryPlacementAuthority, InMemoryPlacementConfig,
    ReconcileOutcome, SharedStormLimiter, StaticMembership,
};
use bombay::ports::placement::{
    AuthorityTime, DeploymentId, Durability, FenceRefusal, GrantAcquisition, GrantAcquisitionMode,
    GrantRenewal, Holder, MemberEligibility, OwnedPlacementRefusal, Ownership, OwnershipEpoch,
    PlacementAuthorityPort, PlacementClaim, PlacementGrant, PlacementPortError, PlacementRead,
    PlacementScope, PlacementStormConfig, PriorIdentity, PriorRefusal, StormRefusal, VolatileLoss,
    VolatileRefusal, VolatileState,
};
use parking_lot::Mutex;

use super::{
    InnerBehavior, NODE_A, NODE_B, NODE_C, ReleaseMode, ScriptedInnerRuntime, StepClock,
    SupersedingInnerRuntime, SyntheticError, dep, epoch, held_by, holder, make_grant, nz64, nzu,
    read_of, sample_acquisition, scope,
};

const ENTITY: &str = "ent-failover";
const TERM: u64 = 10;

type FailoverError =
    GrantGatedActivationError<SyntheticError, SyntheticError, SyntheticError, Infallible>;
type FailoverRuntime<Inner> =
    GrantGatedEntityRuntime<String, Inner, ProbeAuthority, ModeResolver, StepClock, LossRecorder>;
type RecoveryFailure = GrantGatedActivationError<
    SyntheticError,
    SyntheticError,
    SyntheticError,
    Infallible,
    SyntheticError,
>;
type RecoveringRuntime<Inner> = GrantGatedEntityRuntime<
    String,
    Inner,
    ProbeAuthority,
    ModeResolver,
    StepClock,
    LossRecorder,
    ScriptedSource,
>;

fn lift(error: PlacementPortError<Infallible>) -> PlacementPortError<SyntheticError> {
    match error {
        PlacementPortError::Membership(refusal) => PlacementPortError::Membership(refusal),
        PlacementPortError::Refused(refusal) => PlacementPortError::Refused(refusal),
        PlacementPortError::Fence(fence) => PlacementPortError::Fence(fence),
        PlacementPortError::CapacityExhausted => PlacementPortError::CapacityExhausted,
        PlacementPortError::Unavailable(never) | PlacementPortError::Uncertain(never) => {
            match never {}
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AcquireOutcome {
    Commit,
    UncertainAfterCommit,
}

/// One scripted step at an exact `observe` call.
#[derive(Clone, Debug)]
enum ObserveScript {
    /// The read succeeds; then a foreign holder acquires and releases the scope.
    ForeignTurnover,
    /// The read succeeds; then the prior holder releases this claim.
    PriorReleases(PlacementClaim),
    /// The read fails as unavailable.
    Unavailable,
    /// The authority clock advances to this time; then the read succeeds.
    AdvanceTo(u64),
}

/// In-memory authority that counts every port call and injects a step at an exact `observe`.
#[derive(Clone)]
struct ProbeAuthority {
    authority: InMemoryPlacementAuthority<StaticMembership>,
    foreign: Holder,
    acquires: Arc<AtomicUsize>,
    releases: Arc<AtomicUsize>,
    observes: Arc<AtomicUsize>,
    acquire_outcome: Arc<Mutex<AcquireOutcome>>,
    release_mode: Arc<Mutex<ReleaseMode>>,
    observe_script: Arc<Mutex<BTreeMap<usize, ObserveScript>>>,
}

impl ProbeAuthority {
    fn acquires(&self) -> usize {
        self.acquires.load(Ordering::Acquire)
    }

    fn releases(&self) -> usize {
        self.releases.load(Ordering::Acquire)
    }

    fn observes(&self) -> usize {
        self.observes.load(Ordering::Acquire)
    }

    fn set_release_mode(&self, mode: ReleaseMode) {
        *self.release_mode.lock() = mode;
    }

    fn set_acquire_outcome(&self, outcome: AcquireOutcome) {
        *self.acquire_outcome.lock() = outcome;
    }

    /// Script the `nth` `observe` from now (`1` is the next one).
    fn script_observe(&self, nth: usize, step: ObserveScript) {
        let ordinal = self.observes().checked_add(nth).expect("observe ordinal");
        drop(self.observe_script.lock().insert(ordinal, step));
    }

    async fn foreign_turnover(&self, target: &PlacementScope) {
        let grant = self
            .authority
            .acquire(sample_acquisition(
                target.clone(),
                self.foreign.clone(),
                TERM,
                GrantAcquisitionMode::Acquire,
            ))
            .await
            .expect("foreign acquire");
        let released = self
            .authority
            .release(grant.claim())
            .await
            .expect("foreign release");
        assert_eq!(released, grant.claim().epoch);
    }
}

impl PlacementAuthorityPort for ProbeAuthority {
    type Error = SyntheticError;

    async fn acquire(
        &self,
        request: GrantAcquisition,
    ) -> Result<PlacementGrant, PlacementPortError<Self::Error>> {
        self.acquires.fetch_add(1, Ordering::AcqRel);
        let grant = self.authority.acquire(request).await.map_err(lift)?;
        let outcome = *self.acquire_outcome.lock();
        match outcome {
            AcquireOutcome::Commit => Ok(grant),
            AcquireOutcome::UncertainAfterCommit => {
                Err(PlacementPortError::Uncertain(SyntheticError))
            }
        }
    }

    async fn renew(
        &self,
        request: GrantRenewal,
    ) -> Result<PlacementGrant, PlacementPortError<Self::Error>> {
        self.authority.renew(request).await.map_err(lift)
    }

    async fn release<'a>(
        &'a self,
        claim: &'a PlacementClaim,
    ) -> Result<OwnershipEpoch, PlacementPortError<Self::Error>> {
        self.releases.fetch_add(1, Ordering::AcqRel);
        let mode = *self.release_mode.lock();
        match mode {
            ReleaseMode::Delegate => self.authority.release(claim).await.map_err(lift),
            ReleaseMode::Uncertain => Err(PlacementPortError::Uncertain(SyntheticError)),
            ReleaseMode::RefusedFenceExpired => Err(PlacementPortError::Refused(
                OwnedPlacementRefusal::Fence(FenceRefusal::Expired {
                    at: AuthorityTime(10),
                }),
            )),
        }
    }

    async fn observe<'a>(
        &'a self,
        target: &'a PlacementScope,
    ) -> Result<PlacementRead, PlacementPortError<Self::Error>> {
        let ordinal = self
            .observes
            .fetch_add(1, Ordering::AcqRel)
            .checked_add(1)
            .expect("observe ordinal");
        let step = self.observe_script.lock().remove(&ordinal);
        if matches!(step, Some(ObserveScript::Unavailable)) {
            return Err(PlacementPortError::Unavailable(SyntheticError));
        }
        if let Some(ObserveScript::AdvanceTo(now)) = step {
            self.authority
                .advance_clock(AuthorityTime(now))
                .expect("advance authority clock");
        }
        let read = PlacementAuthorityPort::observe(&self.authority, target)
            .await
            .map_err(lift)?;
        match step {
            Some(ObserveScript::ForeignTurnover) => self.foreign_turnover(target).await,
            Some(ObserveScript::PriorReleases(claim)) => {
                let released = self.authority.release(&claim).await.expect("prior release");
                assert_eq!(released, claim.epoch);
            }
            Some(ObserveScript::Unavailable | ObserveScript::AdvanceTo(_)) | None => {}
        }
        Ok(read)
    }
}

/// Resolver whose acquisition mode a test can switch between attempts.
#[derive(Clone)]
struct ModeResolver {
    deployment: DeploymentId,
    holder: Holder,
    mode: Arc<Mutex<GrantAcquisitionMode>>,
    durability: Arc<Mutex<Durability>>,
}

impl PlacementScopeResolver<String> for ModeResolver {
    type Error = Infallible;

    fn resolve(&self, entity_id: &EntityId<String>) -> Result<GrantAcquisition, Self::Error> {
        let mode = self.mode.lock().clone();
        let durability = *self.durability.lock();
        let mut acquisition = sample_acquisition(
            scope(&self.deployment, entity_id.get()),
            self.holder.clone(),
            TERM,
            mode,
        );
        acquisition.policy.family.durability = durability;
        acquisition.candidate.durability = durability;
        Ok(acquisition)
    }
}

#[derive(Debug, Eq, PartialEq)]
struct ReportedLoss {
    activation: ActivationId,
    loss: VolatileLoss,
}

#[derive(Clone, Default)]
struct LossRecorder {
    losses: Arc<Mutex<Vec<ReportedLoss>>>,
}

impl<PortError, RecoveryError>
    PlacementActivationObserver<
        String,
        SyntheticError,
        SyntheticError,
        PortError,
        Infallible,
        RecoveryError,
    > for LossRecorder
where
    PortError: Error + Send + Sync + 'static,
{
    fn activation_failed(
        &self,
        _entity_id: &EntityId<String>,
        _activation_id: ActivationId,
        _error: &GrantGatedActivationError<
            SyntheticError,
            SyntheticError,
            PortError,
            Infallible,
            RecoveryError,
        >,
    ) {
    }

    fn volatile_failover(
        &self,
        _entity_id: &EntityId<String>,
        activation_id: ActivationId,
        loss: &VolatileLoss,
    ) {
        self.losses.lock().push(ReportedLoss {
            activation: activation_id,
            loss: loss.clone(),
        });
    }
}

/// `local` (B) activates `ENTITY`; `prior` (A) and `foreign` (C) hold the scope directly.
struct FailoverFixture {
    authority: InMemoryPlacementAuthority<StaticMembership>,
    probe: ProbeAuthority,
    clock: StepClock,
    storm: SharedStormLimiter,
    table: ActiveGrantTable,
    recorder: LossRecorder,
    mode: Arc<Mutex<GrantAcquisitionMode>>,
    durability: Arc<Mutex<Durability>>,
    deployment: DeploymentId,
    scope: PlacementScope,
    local: Holder,
    prior: Holder,
    foreign: Holder,
}

fn failover_fixture(name: &str) -> FailoverFixture {
    let deployment = dep(name);
    let prior = holder(NODE_A, "rt-a");
    let local = holder(NODE_B, "rt-b");
    let foreign = holder(NODE_C, "rt-c");
    let membership = StaticMembership::standard();
    for member in [&prior, &local, &foreign] {
        membership
            .set_member(
                deployment.clone(),
                member.clone(),
                MemberEligibility::Eligible,
            )
            .expect("member");
    }
    let authority =
        InMemoryPlacementAuthority::new(membership, InMemoryPlacementConfig::standard())
            .with_initial_time(AuthorityTime(1));
    let probe = ProbeAuthority {
        authority: authority.clone(),
        foreign: foreign.clone(),
        acquires: Arc::new(AtomicUsize::new(0)),
        releases: Arc::new(AtomicUsize::new(0)),
        observes: Arc::new(AtomicUsize::new(0)),
        acquire_outcome: Arc::new(Mutex::new(AcquireOutcome::Commit)),
        release_mode: Arc::new(Mutex::new(ReleaseMode::Delegate)),
        observe_script: Arc::new(Mutex::new(BTreeMap::new())),
    };
    FailoverFixture {
        authority,
        probe,
        clock: StepClock::new(1),
        storm: SharedStormLimiter::new(
            PlacementStormConfig::standard()
                .with_refusal_cooldown_ticks(nz64(1))
                .with_max_burst_acquisitions(nzu(64)),
        ),
        table: ActiveGrantTable::standard(local.clone()),
        recorder: LossRecorder::default(),
        mode: Arc::new(Mutex::new(GrantAcquisitionMode::Acquire)),
        durability: Arc::new(Mutex::new(Durability::Volatile)),
        scope: scope(&deployment, ENTITY),
        deployment,
        local,
        prior,
        foreign,
    }
}

fn scripted_inner(clock: &StepClock, behavior: InnerBehavior) -> ScriptedInnerRuntime {
    ScriptedInnerRuntime {
        behavior: Arc::new(Mutex::new(behavior)),
        clock: clock.clone(),
        activations: Arc::new(AtomicUsize::new(0)),
        retirements: Arc::new(AtomicUsize::new(0)),
        retirement_modes: Arc::new(Mutex::new(Vec::new())),
    }
}

fn refused<Activation, Refusal: Debug>(result: Result<Activation, Refusal>) -> Refusal {
    match result {
        Ok(_) => panic!("activation must be refused, but it hydrated"),
        Err(refusal) => refusal,
    }
}

fn hydrated<Activation, Refusal: Debug>(result: Result<Activation, Refusal>) -> Activation {
    match result {
        Ok(activation) => activation,
        Err(refusal) => panic!("activation must hydrate, got {refusal:?}"),
    }
}

impl FailoverFixture {
    fn runtime<Inner>(
        &self,
        inner: Inner,
        selection: Option<VolatileFailover>,
    ) -> FailoverRuntime<Inner> {
        let runtime = self.unselected_runtime(inner);
        match selection {
            Some(failover) => runtime.with_volatile_failover(failover),
            None => runtime,
        }
    }

    fn recovering_runtime<Inner>(
        &self,
        inner: Inner,
        source: ScriptedSource,
    ) -> RecoveringRuntime<Inner> {
        self.unselected_runtime(inner)
            .with_volatile_failover(VolatileFailover::recover_from(source))
    }

    fn unselected_runtime<Inner>(&self, inner: Inner) -> FailoverRuntime<Inner> {
        GrantGatedEntityRuntime::new(
            inner,
            self.probe.clone(),
            ModeResolver {
                deployment: self.deployment.clone(),
                holder: self.local.clone(),
                mode: Arc::clone(&self.mode),
                durability: Arc::clone(&self.durability),
            },
            self.table.clone(),
            self.clock.clone(),
        )
        .with_storm_limiter(self.storm.clone())
        .with_observer(self.recorder.clone())
    }

    fn advance(&self, now: u64) {
        self.authority
            .advance_clock(AuthorityTime(now))
            .expect("advance authority clock");
        self.clock.set(now);
    }

    fn set_durability(&self, durability: Durability) {
        *self.durability.lock() = durability;
    }

    /// A foreign epoch-3 read raises this host's floor above any epoch the next acquire issues.
    fn raise_floor_to_three(&self) {
        let outcome = self.table.reconcile_read(
            &self.scope,
            &read_of(&self.scope, held_by(&self.foreign, 3, 100), 1),
        );
        assert_eq!(outcome, ReconcileOutcome::Unchanged);
    }

    fn set_mode(&self, mode: GrantAcquisitionMode) {
        *self.mode.lock() = mode;
    }

    async fn hold(&self, by: &Holder) -> PlacementGrant {
        self.authority
            .acquire(sample_acquisition(
                self.scope.clone(),
                by.clone(),
                TERM,
                GrantAcquisitionMode::Acquire,
            ))
            .await
            .expect("direct acquire")
    }

    async fn vacate(&self, grant: &PlacementGrant) {
        let released = self
            .authority
            .release(grant.claim())
            .await
            .expect("direct release");
        assert_eq!(released, grant.claim().epoch);
    }

    async fn ownership(&self) -> Ownership {
        PlacementAuthorityPort::observe(&self.authority, &self.scope)
            .await
            .expect("observe")
            .row()
            .expect("row")
            .ownership
            .clone()
    }

    fn claim(&self, by: &Holder, at_epoch: u64) -> PlacementClaim {
        PlacementClaim {
            scope: self.scope.clone(),
            holder: by.clone(),
            epoch: epoch(at_epoch),
        }
    }

    fn grant(&self, at_epoch: u64, expires_at: u64) -> PlacementGrant {
        make_grant(&self.scope, &self.local, at_epoch, expires_at, 1)
    }

    fn losses(&self) -> Vec<ReportedLoss> {
        core::mem::take(&mut *self.recorder.losses.lock())
    }

    /// The refusal committed its storm reservation as refused at `now`: the slot is free and the
    /// scope cools down until `now + 1`. A dropped, uncommitted reservation records no cooldown.
    fn assert_refusal_committed(&self, now: u64) {
        assert_eq!(self.storm.in_flight(), 0);
        assert_eq!(self.storm.negative_scope_count(), 1);
        assert_eq!(
            self.storm
                .try_reserve(self.scope.clone(), AuthorityTime(now))
                .err(),
            Some(StormRefusal::ScopeCooldown {
                retry_after: AuthorityTime(now.checked_add(1).expect("cooldown")),
            })
        );
    }

    fn assert_acquired_committed(&self) {
        assert_eq!(self.storm.in_flight(), 0);
        assert_eq!(self.storm.negative_scope_count(), 0);
    }
}

fn entity() -> EntityId<String> {
    EntityId::new(String::from(ENTITY))
}

fn activation(id: u64) -> ActivationId {
    ActivationId::new(nz64(id))
}

// -----------------------------------------------------------------------------
// A crashed prior: its lease lapses without a release.
// -----------------------------------------------------------------------------

async fn crashed_prior(fx: &FailoverFixture) -> PlacementClaim {
    let prior = fx.hold(&fx.prior).await;
    assert_eq!(prior.expires_at(), AuthorityTime(11));
    fx.advance(12);
    prior.claim().clone()
}

#[tokio::test]
async fn crashed_prior_is_refused_before_acquire_when_no_policy_is_selected() {
    let fx = failover_fixture("crash-unselected");
    let prior = crashed_prior(&fx).await;
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let runtime = fx.runtime(inner.clone(), None);

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    let FailoverError::VolatileFailoverUnselected {
        prior: refused_prior,
        grant,
    } = refusal
    else {
        panic!("an unselected failover must refuse, got {refusal:?}");
    };
    assert_eq!(*refused_prior, PriorIdentity::Known(prior));
    assert_eq!(grant, None);
    assert_eq!(fx.probe.acquires(), 0);
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(inner.activations.load(Ordering::Acquire), 0);
    assert_eq!(fx.losses(), Vec::new());
    assert_eq!(fx.ownership().await, held_by(&fx.prior, 1, 11));
    fx.assert_refusal_committed(12);
}

#[tokio::test]
async fn crashed_prior_is_refused_before_acquire_when_unrecoverable() {
    let fx = failover_fixture("crash-unrecoverable");
    let prior = crashed_prior(&fx).await;
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let runtime = fx.runtime(inner.clone(), Some(VolatileFailover::unrecoverable()));

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    let FailoverError::Unrecoverable {
        prior: refused_prior,
        grant,
    } = refusal
    else {
        panic!("an unrecoverable failover must refuse, got {refusal:?}");
    };
    assert_eq!(*refused_prior, PriorIdentity::Known(prior));
    assert_eq!(grant, None);
    assert_eq!(fx.probe.acquires(), 0);
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(inner.activations.load(Ordering::Acquire), 0);
    assert_eq!(fx.losses(), Vec::new());
    assert_eq!(fx.ownership().await, held_by(&fx.prior, 1, 11));
    fx.assert_refusal_committed(12);
}

#[tokio::test]
async fn crashed_prior_reinitializes_and_reports_the_loss_exactly_once() {
    let fx = failover_fixture("crash-reinitialize");
    let prior = crashed_prior(&fx).await;
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let runtime = fx.runtime(inner.clone(), Some(VolatileFailover::reinitialize()));

    let activated = hydrated(runtime.activate(entity(), activation(1)).await);
    assert_eq!(activated.lease.grant(), &fx.grant(2, 22));
    assert_eq!(
        fx.losses(),
        vec![ReportedLoss {
            activation: activation(1),
            loss: VolatileLoss {
                prior: PriorIdentity::Known(prior),
                replacement: fx.claim(&fx.local, 2),
                state: VolatileState::Abandoned,
            },
        }]
    );
    assert_eq!(fx.probe.acquires(), 1);
    assert_eq!(fx.probe.observes(), 2);
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(inner.activations.load(Ordering::Acquire), 1);
    assert_eq!(fx.ownership().await, held_by(&fx.local, 2, 22));
    fx.assert_acquired_committed();
}

// -----------------------------------------------------------------------------
// An `Uncertain`-committed acquire leaves a lease that needs a policy once it lapses.
// -----------------------------------------------------------------------------

#[tokio::test]
async fn uncertain_committed_acquire_is_occupied_then_unrecoverable_after_its_lapse() {
    let fx = failover_fixture("uncertain-lapse");
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let runtime = fx.runtime(inner.clone(), Some(VolatileFailover::unrecoverable()));

    fx.probe
        .set_acquire_outcome(AcquireOutcome::UncertainAfterCommit);
    let uncertain = refused(runtime.activate(entity(), activation(1)).await);
    assert!(
        matches!(
            uncertain,
            FailoverError::Placement(PlacementPortError::Uncertain(SyntheticError))
        ),
        "got {uncertain:?}"
    );
    assert_eq!(fx.ownership().await, held_by(&fx.local, 1, 11));
    fx.assert_refusal_committed(1);

    fx.probe.set_acquire_outcome(AcquireOutcome::Commit);
    fx.advance(2);
    let occupied = refused(runtime.activate(entity(), activation(2)).await);
    let FailoverError::Prior(refusal) = occupied else {
        panic!("a live local lease must be occupied, got {occupied:?}");
    };
    assert_eq!(
        refusal,
        PriorRefusal::Occupied {
            lease: Box::new(fx.claim(&fx.local, 1)),
            expires_at: AuthorityTime(11),
        }
    );
    fx.assert_refusal_committed(2);

    fx.advance(12);
    let lapsed = refused(runtime.activate(entity(), activation(3)).await);
    let FailoverError::Unrecoverable { prior, grant } = lapsed else {
        panic!("a lapsed local lease must ask the policy, got {lapsed:?}");
    };
    assert_eq!(*prior, PriorIdentity::Known(fx.claim(&fx.local, 1)));
    assert_eq!(grant, None);
    assert_eq!(fx.probe.acquires(), 1);
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(inner.activations.load(Ordering::Acquire), 0);
    assert_eq!(fx.ownership().await, held_by(&fx.local, 1, 11));
    fx.assert_refusal_committed(12);
}

// -----------------------------------------------------------------------------
// A foreign epoch intervenes between `observe` and `acquire` on a `Fresh` read.
// -----------------------------------------------------------------------------

fn unidentified() -> PriorIdentity {
    PriorIdentity::Unidentified {
        expected: Some(epoch(1)),
        granted: epoch(2),
    }
}

/// The first read sees `Unassigned`; a foreign holder then takes and releases epoch 1, so the
/// local acquire is issued epoch 2 instead of the predicted 1.
fn script_intervening_epoch(fx: &FailoverFixture) {
    fx.probe.script_observe(1, ObserveScript::ForeignTurnover);
}

#[tokio::test]
async fn intervening_epoch_keeps_the_grant_unreleased_when_no_policy_is_selected() {
    let fx = failover_fixture("intervene-unselected");
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let runtime = fx.runtime(inner.clone(), None);
    script_intervening_epoch(&fx);

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    let FailoverError::VolatileFailoverUnselected { prior, grant } = refusal else {
        panic!("an unidentified prior must ask the policy, got {refusal:?}");
    };
    assert_eq!(*prior, unidentified());
    assert_eq!(grant, Some(Box::new(fx.grant(2, 11))));
    assert_eq!(fx.probe.acquires(), 1);
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(inner.activations.load(Ordering::Acquire), 0);
    assert_eq!(fx.losses(), Vec::new());
    assert_eq!(fx.ownership().await, held_by(&fx.local, 2, 11));
    fx.assert_refusal_committed(1);
}

#[tokio::test]
async fn intervening_epoch_keeps_the_grant_unreleased_when_unrecoverable() {
    let fx = failover_fixture("intervene-unrecoverable");
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let runtime = fx.runtime(inner.clone(), Some(VolatileFailover::unrecoverable()));
    script_intervening_epoch(&fx);

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    let FailoverError::Unrecoverable { prior, grant } = refusal else {
        panic!("an unidentified prior must be unrecoverable, got {refusal:?}");
    };
    assert_eq!(*prior, unidentified());
    assert_eq!(grant, Some(Box::new(fx.grant(2, 11))));
    assert_eq!(fx.probe.acquires(), 1);
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(fx.probe.observes(), 1);
    assert_eq!(inner.activations.load(Ordering::Acquire), 0);
    assert_eq!(fx.losses(), Vec::new());
    assert_eq!(fx.ownership().await, held_by(&fx.local, 2, 11));
    fx.assert_refusal_committed(1);
}

#[tokio::test]
async fn intervening_epoch_reinitializes_as_an_unidentified_loss() {
    let fx = failover_fixture("intervene-reinitialize");
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let runtime = fx.runtime(inner.clone(), Some(VolatileFailover::reinitialize()));
    script_intervening_epoch(&fx);

    let activated = hydrated(runtime.activate(entity(), activation(1)).await);
    assert_eq!(activated.lease.grant(), &fx.grant(2, 11));
    assert_eq!(
        fx.losses(),
        vec![ReportedLoss {
            activation: activation(1),
            loss: VolatileLoss {
                prior: unidentified(),
                replacement: fx.claim(&fx.local, 2),
                state: VolatileState::Abandoned,
            },
        }]
    );
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(inner.activations.load(Ordering::Acquire), 1);
    fx.assert_acquired_committed();
}

// -----------------------------------------------------------------------------
// A live lease, a released prior and a stale `Supersede`.
// -----------------------------------------------------------------------------

#[tokio::test]
async fn live_lease_is_occupied_before_acquire_under_every_selection() {
    let fx = failover_fixture("live-lease");
    let prior = fx.hold(&fx.prior).await;
    let selections = [
        Some(VolatileFailover::reinitialize()),
        Some(VolatileFailover::unrecoverable()),
        None,
    ];
    for (now, selection) in (5..).zip(selections) {
        fx.advance(now);
        let runtime = fx.runtime(scripted_inner(&fx.clock, InnerBehavior::Succeed), selection);
        let refusal = refused(runtime.activate(entity(), activation(now)).await);
        let FailoverError::Prior(occupied) = refusal else {
            panic!("a live lease must be occupied under {selection:?}, got {refusal:?}");
        };
        assert_eq!(
            occupied,
            PriorRefusal::Occupied {
                lease: Box::new(prior.claim().clone()),
                expires_at: AuthorityTime(11),
            }
        );
        assert_eq!(fx.probe.acquires(), 0);
        fx.assert_refusal_committed(now);
    }
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(fx.ownership().await, held_by(&fx.prior, 1, 11));
}

/// The prior releases inside the observe-to-acquire window of a refused attempt; the next
/// attempt reads `Vacant` and hydrates `Fresh` with no policy decision, whatever is selected.
async fn assert_release_in_window_hydrates_fresh(selection: Option<VolatileFailover>, name: &str) {
    let fx = failover_fixture(name);
    let prior = fx.hold(&fx.prior).await;
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let runtime = fx.runtime(inner.clone(), selection);
    fx.advance(2);
    fx.probe
        .script_observe(1, ObserveScript::PriorReleases(prior.claim().clone()));

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    assert!(
        matches!(
            refusal,
            FailoverError::Prior(PriorRefusal::Occupied { ref lease, expires_at })
                if **lease == *prior.claim() && expires_at == AuthorityTime(11)
        ),
        "the read before the release must be occupied, got {refusal:?}"
    );
    assert_eq!(fx.probe.acquires(), 0);
    assert_eq!(fx.ownership().await, Ownership::Vacant(epoch(1)));
    fx.assert_refusal_committed(2);

    fx.advance(3);
    let activated = hydrated(runtime.activate(entity(), activation(2)).await);
    assert_eq!(activated.lease.grant(), &fx.grant(2, 13));
    assert_eq!(fx.losses(), Vec::new());
    assert_eq!(fx.probe.acquires(), 1);
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(inner.activations.load(Ordering::Acquire), 1);
    fx.assert_acquired_committed();
}

#[tokio::test]
async fn prior_released_after_the_occupied_read_hydrates_fresh_under_reinitialize() {
    assert_release_in_window_hydrates_fresh(
        Some(VolatileFailover::reinitialize()),
        "release-in-window-reinitialize",
    )
    .await;
}

#[tokio::test]
async fn prior_released_after_the_occupied_read_hydrates_fresh_without_a_policy() {
    assert_release_in_window_hydrates_fresh(None, "release-in-window-unselected").await;
}

#[tokio::test]
async fn released_prior_hydrates_fresh_without_a_policy() {
    let fx = failover_fixture("released-prior");
    let prior = fx.hold(&fx.prior).await;
    fx.vacate(&prior).await;
    fx.advance(2);
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let runtime = fx.runtime(inner.clone(), None);

    let activated = hydrated(runtime.activate(entity(), activation(1)).await);
    assert_eq!(activated.lease.grant(), &fx.grant(2, 12));
    assert_eq!(fx.losses(), Vec::new());
    assert_eq!(fx.probe.acquires(), 1);
    assert_eq!(fx.probe.observes(), 1);
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(inner.activations.load(Ordering::Acquire), 1);
    fx.assert_acquired_committed();
}

#[tokio::test]
async fn stale_supersede_over_a_vacant_row_returns_the_fence_refusal_without_a_wedge() {
    let fx = failover_fixture("stale-supersede-vacant");
    let prior = fx.hold(&fx.prior).await;
    fx.vacate(&prior).await;
    let runtime = fx.runtime(scripted_inner(&fx.clock, InnerBehavior::Succeed), None);
    fx.set_mode(GrantAcquisitionMode::Supersede {
        expected: prior.claim().clone(),
    });
    fx.advance(2);

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    assert!(
        matches!(
            refusal,
            FailoverError::Placement(PlacementPortError::Fence(FenceRefusal::Vacant {
                last_issued: Some(last),
            })) if last == epoch(1)
        ),
        "a stale supersede over a vacant row must carry the fence refusal, got {refusal:?}"
    );
    assert_eq!(fx.probe.acquires(), 1);
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(fx.ownership().await, Ownership::Vacant(epoch(1)));
    fx.assert_refusal_committed(2);

    fx.set_mode(GrantAcquisitionMode::Acquire);
    fx.advance(3);
    let activated = hydrated(runtime.activate(entity(), activation(2)).await);
    assert_eq!(activated.lease.grant(), &fx.grant(2, 13));
    assert_eq!(fx.losses(), Vec::new());
}

#[tokio::test]
async fn stale_supersede_over_another_live_lease_is_occupied_without_a_wedge() {
    let fx = failover_fixture("stale-supersede-live");
    let prior = fx.hold(&fx.prior).await;
    fx.vacate(&prior).await;
    let foreign = fx.hold(&fx.foreign).await;
    let runtime = fx.runtime(scripted_inner(&fx.clock, InnerBehavior::Succeed), None);
    fx.set_mode(GrantAcquisitionMode::Supersede {
        expected: prior.claim().clone(),
    });
    fx.advance(2);

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    let FailoverError::Prior(occupied) = refusal else {
        panic!("a stale supersede over a live lease must be occupied, got {refusal:?}");
    };
    assert_eq!(
        occupied,
        PriorRefusal::Occupied {
            lease: Box::new(fx.claim(&fx.foreign, 2)),
            expires_at: AuthorityTime(11),
        }
    );
    assert_eq!(fx.probe.acquires(), 0);
    fx.assert_refusal_committed(2);

    fx.vacate(&foreign).await;
    fx.set_mode(GrantAcquisitionMode::Acquire);
    fx.advance(3);
    let activated = hydrated(runtime.activate(entity(), activation(2)).await);
    assert_eq!(activated.lease.grant(), &fx.grant(3, 13));
    assert_eq!(fx.losses(), Vec::new());
}

// -----------------------------------------------------------------------------
// Failover exits after `acquire` keep the grant.
// -----------------------------------------------------------------------------

#[tokio::test]
async fn failover_promotion_failure_retains_the_grant() {
    let fx = failover_fixture("failover-promotion");
    let prior = crashed_prior(&fx).await;
    let inner = SupersedingInnerRuntime {
        table: fx.table.clone(),
        target_scope: fx.scope.clone(),
        foreign_holder: fx.foreign.clone(),
        activations: Arc::new(AtomicUsize::new(0)),
        saw_slot_occupied_during_retire: Arc::new(AtomicUsize::new(0)),
    };
    let runtime = fx.runtime(inner.clone(), Some(VolatileFailover::reinitialize()));

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    let expected = fx.grant(2, 22);
    assert!(
        matches!(
            refusal,
            FailoverError::PromotionFailed {
                error: ActiveGrantError::StaleEpoch { observed, high_water },
                retirement_failure: Some(SyntheticError),
                grant: GrantDisposition::Retained(ref grant),
            } if observed == epoch(2) && high_water == epoch(2) && **grant == expected
        ),
        "a failover promotion failure must retain the grant, got {refusal:?}"
    );
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(inner.activations.load(Ordering::Acquire), 1);
    assert_eq!(fx.losses(), vec![accepted_loss(&fx, prior)]);
    assert_eq!(fx.ownership().await, held_by(&fx.local, 2, 22));
    fx.assert_refusal_committed(12);
}

fn accepted_loss(fx: &FailoverFixture, prior: PlacementClaim) -> ReportedLoss {
    ReportedLoss {
        activation: activation(1),
        loss: VolatileLoss {
            prior: PriorIdentity::Known(prior),
            replacement: fx.claim(&fx.local, 2),
            state: VolatileState::Abandoned,
        },
    }
}

#[tokio::test]
async fn failed_second_read_returns_failover_read_and_keeps_the_grant() {
    let fx = failover_fixture("failover-read");
    let prior = crashed_prior(&fx).await;
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let runtime = fx.runtime(inner.clone(), Some(VolatileFailover::reinitialize()));
    fx.probe.script_observe(2, ObserveScript::Unavailable);

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    let FailoverError::FailoverRead {
        prior: read_prior,
        grant,
        error,
    } = refusal
    else {
        panic!("a failed second read must keep the grant, got {refusal:?}");
    };
    assert_eq!(*read_prior, PriorIdentity::Known(prior));
    assert_eq!(*grant, fx.grant(2, 22));
    assert!(
        matches!(error, PlacementPortError::Unavailable(SyntheticError)),
        "got {error:?}"
    );
    assert_eq!(fx.probe.observes(), 2);
    assert_eq!(fx.probe.acquires(), 1);
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(inner.activations.load(Ordering::Acquire), 0);
    assert_eq!(fx.losses(), Vec::new());
    assert_eq!(fx.ownership().await, held_by(&fx.local, 2, 22));
    fx.assert_refusal_committed(12);
}

// -----------------------------------------------------------------------------
// `GrantDisposition` of an inner activation error.
// -----------------------------------------------------------------------------

#[tokio::test]
async fn fresh_inner_error_releases_the_grant() {
    let fx = failover_fixture("fresh-inner-error");
    let inner = scripted_inner(&fx.clock, InnerBehavior::FailActivate);
    let runtime = fx.runtime(inner.clone(), None);

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    assert!(
        matches!(
            refusal,
            FailoverError::Inner {
                error: SyntheticError,
                grant: GrantDisposition::Released,
            }
        ),
        "a fresh inner error must release the grant, got {refusal:?}"
    );
    assert_eq!(fx.probe.releases(), 1);
    assert_eq!(inner.activations.load(Ordering::Acquire), 1);
    assert_eq!(fx.ownership().await, Ownership::Vacant(epoch(1)));
    fx.assert_refusal_committed(1);
}

#[tokio::test]
async fn failover_inner_error_retains_the_grant_and_the_next_attempt_asks_again() {
    let fx = failover_fixture("failover-inner-error");
    let prior = crashed_prior(&fx).await;
    let inner = scripted_inner(&fx.clock, InnerBehavior::FailActivate);
    let runtime = fx.runtime(inner.clone(), Some(VolatileFailover::reinitialize()));

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    let expected = fx.grant(2, 22);
    assert!(
        matches!(
            refusal,
            FailoverError::Inner {
                error: SyntheticError,
                grant: GrantDisposition::Retained(ref grant),
            } if **grant == expected
        ),
        "a failover inner error must retain the grant, got {refusal:?}"
    );
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(fx.losses(), vec![accepted_loss(&fx, prior)]);
    assert_eq!(fx.ownership().await, held_by(&fx.local, 2, 22));
    fx.assert_refusal_committed(12);

    fx.advance(21);
    let occupied = refused(runtime.activate(entity(), activation(2)).await);
    assert!(
        matches!(
            occupied,
            FailoverError::Prior(PriorRefusal::Occupied { ref lease, expires_at })
                if **lease == *expected.claim() && expires_at == AuthorityTime(22)
        ),
        "the retained grant blocks the scope until it expires, got {occupied:?}"
    );

    *inner.behavior.lock() = InnerBehavior::Succeed;
    fx.advance(22);
    let activated = hydrated(runtime.activate(entity(), activation(3)).await);
    assert_eq!(activated.lease.grant(), &fx.grant(3, 32));
    assert_eq!(
        fx.losses(),
        vec![ReportedLoss {
            activation: activation(3),
            loss: VolatileLoss {
                prior: PriorIdentity::Known(expected.claim().clone()),
                replacement: fx.claim(&fx.local, 3),
                state: VolatileState::Abandoned,
            },
        }]
    );
    assert_eq!(fx.probe.releases(), 0);
    fx.assert_acquired_committed();
}

// -----------------------------------------------------------------------------
// R3: a refused failover, installable dispositions and a relinquished release.
// -----------------------------------------------------------------------------

#[tokio::test]
async fn refused_failover_keeps_the_grant_unreleased() {
    let fx = failover_fixture("failover-refused");
    let prior = crashed_prior(&fx).await;
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let runtime = fx.runtime(inner.clone(), Some(VolatileFailover::reinitialize()));
    fx.probe.script_observe(2, ObserveScript::AdvanceTo(22));

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    let FailoverError::VolatileRefused {
        refusal: decided,
        prior: refused_prior,
        grant,
    } = refusal
    else {
        panic!("a replacement expired at the second read must be refused, got {refusal:?}");
    };
    assert_eq!(decided, VolatileRefusal::ReplacementEpoch);
    assert_eq!(*refused_prior, PriorIdentity::Known(prior));
    assert_eq!(*grant, fx.grant(2, 22));
    assert_eq!(fx.probe.observes(), 2);
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(inner.activations.load(Ordering::Acquire), 0);
    assert_eq!(fx.losses(), Vec::new());
    assert_eq!(fx.ownership().await, held_by(&fx.local, 2, 22));
    fx.assert_refusal_committed(12);
}

#[tokio::test]
async fn failover_grant_behind_the_local_floor_is_retained() {
    let fx = failover_fixture("failover-not-installable");
    let _prior = crashed_prior(&fx).await;
    fx.raise_floor_to_three();
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let runtime = fx.runtime(inner.clone(), Some(VolatileFailover::reinitialize()));

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    let expected = fx.grant(2, 22);
    assert!(
        matches!(
            refusal,
            FailoverError::GrantNotInstallable {
                error: ActiveGrantError::StaleEpoch { observed, high_water },
                grant: GrantDisposition::Retained(ref grant),
            } if observed == epoch(2) && high_water == epoch(3) && **grant == expected
        ),
        "a failover grant behind the floor must be retained, got {refusal:?}"
    );
    assert_eq!(fx.probe.acquires(), 1);
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(inner.activations.load(Ordering::Acquire), 0);
    assert_eq!(fx.losses(), Vec::new());
    assert_eq!(fx.ownership().await, held_by(&fx.local, 2, 22));
    fx.assert_refusal_committed(12);
}

#[tokio::test]
async fn durable_grant_behind_the_local_floor_is_released() {
    let fx = failover_fixture("durable-not-installable");
    fx.set_durability(Durability::Durable);
    fx.raise_floor_to_three();
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let runtime = fx.runtime(inner.clone(), None);

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    assert!(
        matches!(
            refusal,
            FailoverError::GrantNotInstallable {
                error: ActiveGrantError::StaleEpoch { observed, high_water },
                grant: GrantDisposition::Released,
            } if observed == epoch(1) && high_water == epoch(3)
        ),
        "a durable grant behind the floor must be released, got {refusal:?}"
    );
    assert_eq!(fx.probe.observes(), 0);
    assert_eq!(fx.probe.releases(), 1);
    assert_eq!(inner.activations.load(Ordering::Acquire), 0);
    assert_eq!(fx.ownership().await, Ownership::Vacant(epoch(1)));
    fx.assert_refusal_committed(1);
}

#[tokio::test]
async fn durable_grant_behind_the_local_floor_conserves_a_failed_release() {
    let fx = failover_fixture("durable-not-installable-release-failed");
    fx.set_durability(Durability::Durable);
    fx.raise_floor_to_three();
    fx.probe.set_release_mode(ReleaseMode::Uncertain);
    let runtime = fx.runtime(scripted_inner(&fx.clock, InnerBehavior::Succeed), None);

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    assert!(
        matches!(
            refusal,
            FailoverError::GrantNotInstallable {
                error: ActiveGrantError::StaleEpoch { observed, high_water },
                grant: GrantDisposition::ReleaseFailed(PlacementPortError::Uncertain(SyntheticError)),
            } if observed == epoch(1) && high_water == epoch(3)
        ),
        "a failed durable release must be conserved, got {refusal:?}"
    );
    assert_eq!(fx.probe.releases(), 1);
    assert_eq!(fx.ownership().await, held_by(&fx.local, 1, 11));
    fx.assert_refusal_committed(1);
}

#[tokio::test]
async fn relinquished_release_after_a_fresh_inner_error_is_release_failed() {
    let fx = failover_fixture("relinquished-release");
    fx.probe.set_release_mode(ReleaseMode::RefusedFenceExpired);
    let inner = scripted_inner(&fx.clock, InnerBehavior::FailActivate);
    let runtime = fx.runtime(inner.clone(), None);

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    assert!(
        matches!(
            refusal,
            FailoverError::Inner {
                error: SyntheticError,
                grant: GrantDisposition::ReleaseFailed(PlacementPortError::Refused(
                    OwnedPlacementRefusal::Fence(FenceRefusal::Expired {
                        at: AuthorityTime(10)
                    })
                )),
            }
        ),
        "a relinquished release leaves a lease on the row, got {refusal:?}"
    );
    assert_eq!(fx.probe.releases(), 1);
    assert_eq!(inner.activations.load(Ordering::Acquire), 1);
    assert_eq!(fx.ownership().await, held_by(&fx.local, 1, 11));
    fx.assert_refusal_committed(1);
}

#[tokio::test]
async fn failed_first_read_commits_the_storm_reservation_as_refused() {
    let fx = failover_fixture("first-read-unavailable");
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let runtime = fx.runtime(inner.clone(), Some(VolatileFailover::reinitialize()));
    fx.probe.script_observe(1, ObserveScript::Unavailable);

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    assert!(
        matches!(
            refusal,
            FailoverError::Placement(PlacementPortError::Unavailable(SyntheticError))
        ),
        "a failed first read must surface as Placement, got {refusal:?}"
    );
    assert_eq!(fx.probe.observes(), 1);
    assert_eq!(fx.probe.acquires(), 0);
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(inner.activations.load(Ordering::Acquire), 0);
    assert_eq!(fx.ownership().await, Ownership::Unassigned);
    fx.assert_refusal_committed(1);
}

// -----------------------------------------------------------------------------
// `FAIL-04b`: an application recovery source rebuilds an accepted failover (#485 Step 4).
// -----------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RebuildOutcome {
    Rebuilt,
    Failed,
}

/// One `rebuild` call, with the losses already reported and the hydrations already run.
#[derive(Debug, Eq, PartialEq)]
struct RebuildCall {
    entity: String,
    loss: VolatileLoss,
    reported_losses: usize,
    hydrations: usize,
}

/// Recovery source that records every call and returns the scripted outcome.
#[derive(Clone)]
struct ScriptedSource {
    outcome: Arc<Mutex<RebuildOutcome>>,
    calls: Arc<Mutex<Vec<RebuildCall>>>,
    recorder: LossRecorder,
    hydrations: Arc<AtomicUsize>,
    clock: StepClock,
    advance_to: Arc<Mutex<Option<u64>>>,
}

impl ScriptedSource {
    /// The next `rebuild` advances the runtime clock to `now`, as a slow rebuild would.
    fn advance_on_rebuild(&self, now: u64) {
        *self.advance_to.lock() = Some(now);
    }

    fn set_outcome(&self, outcome: RebuildOutcome) {
        *self.outcome.lock() = outcome;
    }

    fn calls(&self) -> Vec<RebuildCall> {
        core::mem::take(&mut *self.calls.lock())
    }
}

impl VolatileStateSource<String> for ScriptedSource {
    type Error = SyntheticError;

    fn rebuild(
        &self,
        entity_id: &EntityId<String>,
        loss: &VolatileLoss,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        let reported_losses = self.recorder.losses.lock().len();
        self.calls.lock().push(RebuildCall {
            entity: entity_id.get().clone(),
            loss: loss.clone(),
            reported_losses,
            hydrations: self.hydrations.load(Ordering::Acquire),
        });
        let advance_to = self.advance_to.lock().take();
        if let Some(now) = advance_to {
            self.clock.set(now);
        }
        let outcome = *self.outcome.lock();
        ready(match outcome {
            RebuildOutcome::Rebuilt => Ok(()),
            RebuildOutcome::Failed => Err(SyntheticError),
        })
    }
}

impl FailoverFixture {
    fn source(&self, inner: &ScriptedInnerRuntime, outcome: RebuildOutcome) -> ScriptedSource {
        ScriptedSource {
            outcome: Arc::new(Mutex::new(outcome)),
            calls: Arc::new(Mutex::new(Vec::new())),
            recorder: self.recorder.clone(),
            hydrations: Arc::clone(&inner.activations),
            clock: self.clock.clone(),
            advance_to: Arc::new(Mutex::new(None)),
        }
    }
}

fn rebuild_call(loss: VolatileLoss) -> RebuildCall {
    RebuildCall {
        entity: String::from(ENTITY),
        loss,
        reported_losses: 1,
        hydrations: 0,
    }
}

#[tokio::test]
async fn failed_rebuild_keeps_the_grant_and_the_retry_after_its_lapse_rebuilds_at_the_next_epoch() {
    let fx = failover_fixture("recovery-retry");
    let prior = crashed_prior(&fx).await;
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let source = fx.source(&inner, RebuildOutcome::Failed);
    let runtime = fx.recovering_runtime(inner.clone(), source.clone());

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    let first = fx.grant(2, 22);
    let RecoveryFailure::Recovery {
        prior: recovered_prior,
        grant,
        error: SyntheticError,
    } = refusal
    else {
        panic!("a failed rebuild must keep the grant, got {refusal:?}");
    };
    assert_eq!(*recovered_prior, PriorIdentity::Known(prior.clone()));
    assert_eq!(*grant, first);
    let first_loss = accepted_loss(&fx, prior);
    assert_eq!(source.calls(), vec![rebuild_call(first_loss.loss.clone())]);
    assert_eq!(fx.losses(), vec![first_loss]);
    assert_eq!(inner.activations.load(Ordering::Acquire), 0);
    assert_eq!(fx.probe.acquires(), 1);
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(fx.ownership().await, held_by(&fx.local, 2, 22));
    fx.assert_refusal_committed(12);

    fx.advance(21);
    let occupied = refused(runtime.activate(entity(), activation(2)).await);
    assert!(
        matches!(
            occupied,
            RecoveryFailure::Prior(PriorRefusal::Occupied { ref lease, expires_at })
                if **lease == *first.claim() && expires_at == AuthorityTime(22)
        ),
        "the retained grant blocks the scope until it expires, got {occupied:?}"
    );
    assert_eq!(fx.probe.acquires(), 1);
    assert_eq!(source.calls(), Vec::new());

    source.set_outcome(RebuildOutcome::Rebuilt);
    fx.advance(22);
    let activated = hydrated(runtime.activate(entity(), activation(3)).await);
    assert_eq!(activated.lease.grant(), &fx.grant(3, 32));
    let retry_loss = VolatileLoss {
        prior: PriorIdentity::Known(first.claim().clone()),
        replacement: fx.claim(&fx.local, 3),
        state: VolatileState::Abandoned,
    };
    assert_eq!(source.calls(), vec![rebuild_call(retry_loss.clone())]);
    assert_eq!(
        fx.losses(),
        vec![ReportedLoss {
            activation: activation(3),
            loss: retry_loss,
        }]
    );
    assert_eq!(inner.activations.load(Ordering::Acquire), 1);
    assert_eq!(fx.probe.acquires(), 2);
    assert_eq!(fx.probe.releases(), 0);
    assert_eq!(fx.ownership().await, held_by(&fx.local, 3, 32));
    fx.assert_acquired_committed();
}

#[tokio::test]
async fn proven_fresh_activation_hydrates_without_a_rebuild() {
    let fx = failover_fixture("recovery-fresh");
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let source = fx.source(&inner, RebuildOutcome::Failed);
    let runtime = fx.recovering_runtime(inner.clone(), source.clone());

    let activated = hydrated(runtime.activate(entity(), activation(1)).await);
    assert_eq!(activated.lease.grant(), &fx.grant(1, 11));
    assert_eq!(source.calls(), Vec::new());
    assert_eq!(fx.losses(), Vec::new());
    assert_eq!(inner.activations.load(Ordering::Acquire), 1);
    fx.assert_acquired_committed();
}

#[tokio::test]
async fn refused_failover_never_rebuilds() {
    let fx = failover_fixture("recovery-refused");
    let prior = crashed_prior(&fx).await;
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let source = fx.source(&inner, RebuildOutcome::Rebuilt);
    let runtime = fx.recovering_runtime(inner.clone(), source.clone());
    fx.probe.script_observe(2, ObserveScript::AdvanceTo(22));

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    let RecoveryFailure::VolatileRefused {
        refusal: decided,
        prior: refused_prior,
        grant,
    } = refusal
    else {
        panic!("a replacement expired at the second read must be refused, got {refusal:?}");
    };
    assert_eq!(decided, VolatileRefusal::ReplacementEpoch);
    assert_eq!(*refused_prior, PriorIdentity::Known(prior));
    assert_eq!(*grant, fx.grant(2, 22));
    assert_eq!(source.calls(), Vec::new());
    assert_eq!(fx.losses(), Vec::new());
    assert_eq!(inner.activations.load(Ordering::Acquire), 0);
    assert_eq!(fx.probe.releases(), 0);
    fx.assert_refusal_committed(12);
}

#[tokio::test]
async fn recovering_runtime_keeps_its_ownership_driver() {
    let fx = failover_fixture("recovery-driver");
    let prior = crashed_prior(&fx).await;
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let source = fx.source(&inner, RebuildOutcome::Rebuilt);
    let entities = EntityRuntime::new(
        DirectoryConfig::default(),
        fx.recovering_runtime(inner.clone(), source.clone()),
    );

    entities
        .admit((), entity(), String::from("c0"))
        .await
        .expect("admit");
    let loss = accepted_loss(&fx, prior);
    assert_eq!(source.calls(), vec![rebuild_call(loss.loss.clone())]);
    assert_eq!(fx.losses(), vec![loss]);
    assert_eq!(entities.held_scopes(), vec![fx.scope.clone()]);

    fx.advance(20);
    let renewed = entities.renew_ownership(&fx.scope).await.expect("renew");
    assert_eq!(renewed.claim(), &fx.claim(&fx.local, 2));
    assert_eq!(renewed.expires_at(), AuthorityTime(30));
    let enforcement = entities
        .enforce_ownership(&fx.scope)
        .await
        .expect("observe");
    let OwnershipEnforcement::Live { admission, .. } = enforcement else {
        panic!("a renewed claim stays live, got {enforcement:?}");
    };
    assert_eq!(admission, Ok(renewed));
}

#[tokio::test]
async fn rebuild_that_outlives_the_grant_never_hydrates() {
    let fx = failover_fixture("recovery-outlived");
    let prior = crashed_prior(&fx).await;
    let inner = scripted_inner(&fx.clock, InnerBehavior::Succeed);
    let source = fx.source(&inner, RebuildOutcome::Rebuilt);
    source.advance_on_rebuild(22);
    let runtime = fx.recovering_runtime(inner.clone(), source.clone());

    let refusal = refused(runtime.activate(entity(), activation(1)).await);
    let RecoveryFailure::GrantExpiredDuringActivation {
        grant,
        observed_now,
        retirement_failure: None,
    } = refusal
    else {
        panic!("a rebuild that outlives the grant must not hydrate, got {refusal:?}");
    };
    assert_eq!(*grant, fx.grant(2, 22));
    assert_eq!(observed_now, AuthorityTime(22));
    assert_eq!(
        source.calls(),
        vec![rebuild_call(accepted_loss(&fx, prior).loss)]
    );
    assert_eq!(inner.activations.load(Ordering::Acquire), 0);
    assert_eq!(fx.probe.releases(), 0);
    fx.assert_refusal_committed(22);
}
