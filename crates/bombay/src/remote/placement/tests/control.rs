use super::super::super::job_protocol_name;
use super::super::control::startup_refusal;
use super::*;
use crate::local::active_grant::{ActiveGrantError, ReconcileOutcome};
use crate::ports::job::JobQueueName;
use crate::ports::placement::{
    AuthorityClock, FenceRefusal, GrantRenewal, MembershipRefusal, OwnedEligibilityRefusal,
    OwnedPlacementRefusal, PlacementClaim, PlacementPortError,
};
use core::time::Duration;
use tokio::sync::Notify;
use tokio::time::timeout;

/// The fault a [`ScriptedAuthority`] reports for a scripted unavailable or uncertain call.
#[derive(Debug, thiserror::Error)]
#[error("scripted placement authority fault")]
struct ScriptedFault;

/// How a [`ScriptedAuthority`] answers `acquire`.
#[derive(Clone, Copy)]
enum AcquireScript {
    Grant,
    GrantToPeer,
    GrantLedgerScope,
    Uncertain,
}

/// How a [`ScriptedAuthority`] answers `release`.
#[derive(Clone, Copy)]
enum ReleaseScript {
    Release,
    Unavailable,
    AlreadyExpired,
}

/// How long a gated schedule waits for its other side before the test fails instead of hanging.
const PARK_BOUND: Duration = Duration::from_secs(10);

/// A rendezvous that parks a scripted authority call until the test lets it proceed.
struct Gate {
    /// Only calls on this scope park; `None` parks every call.
    scope: Option<PlacementScope>,
    entered: Notify,
    proceed: Notify,
}

impl Gate {
    fn on(scope: Option<PlacementScope>) -> Self {
        Self {
            scope,
            entered: Notify::new(),
            proceed: Notify::new(),
        }
    }

    async fn pass(&self, scope: &PlacementScope) {
        if self.scope.as_ref().is_none_or(|parked| parked == scope) {
            self.entered.notify_one();
            timeout(PARK_BOUND, self.proceed.notified())
                .await
                .expect("the test lets a parked call proceed");
        }
    }

    /// Wait until a call parks, run `during` while it is parked, then let it proceed.
    async fn hold<Output>(&self, during: impl Future<Output = Output>) -> Output {
        timeout(PARK_BOUND, self.entered.notified())
            .await
            .expect("the gated call parks");
        let output = during.await;
        self.proceed.notify_one();
        output
    }
}

/// The calls a [`ScriptedAuthority`] parks.
#[derive(Default)]
struct Gates {
    acquire: Option<Gate>,
    release: Option<Gate>,
}

/// An in-memory authority whose `acquire` and `release` follow a script.
struct ScriptedAuthority {
    inner: Arc<InMemoryPlacementAuthority>,
    acquire: AcquireScript,
    release: ReleaseScript,
    gates: Gates,
}

impl ScriptedAuthority {
    fn new(acquire: AcquireScript, release: ReleaseScript) -> Arc<Self> {
        Self::gated(acquire, release, Gates::default())
    }

    fn gated(acquire: AcquireScript, release: ReleaseScript, gates: Gates) -> Arc<Self> {
        Arc::new(Self {
            inner: open_authority(),
            acquire,
            release,
            gates,
        })
    }

    fn acquire_gate(&self) -> &Gate {
        self.gates.acquire.as_ref().expect("acquire is gated")
    }

    fn release_gate(&self) -> &Gate {
        self.gates.release.as_ref().expect("release is gated")
    }
}

fn lift(error: PlacementPortError) -> PlacementPortError<ScriptedFault> {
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

impl PlacementAuthorityPort for ScriptedAuthority {
    type Error = ScriptedFault;

    async fn acquire(
        &self,
        mut request: GrantAcquisition,
    ) -> Result<PlacementGrant, PlacementPortError<ScriptedFault>> {
        if let Some(gate) = &self.gates.acquire {
            gate.pass(&request.scope).await;
        }
        match self.acquire {
            AcquireScript::Grant => {}
            AcquireScript::GrantToPeer => request.candidate.holder = peer_holder(),
            AcquireScript::GrantLedgerScope => request.scope = actor_scope("Ledger"),
            AcquireScript::Uncertain => {
                return Err(PlacementPortError::Uncertain(ScriptedFault));
            }
        }
        self.inner.acquire(request).await.map_err(lift)
    }

    async fn renew(
        &self,
        request: GrantRenewal,
    ) -> Result<PlacementGrant, PlacementPortError<ScriptedFault>> {
        self.inner.renew(request).await.map_err(lift)
    }

    async fn release(
        &self,
        claim: &PlacementClaim,
    ) -> Result<OwnershipEpoch, PlacementPortError<ScriptedFault>> {
        if let Some(gate) = &self.gates.release {
            gate.pass(&claim.scope).await;
        }
        match self.release {
            ReleaseScript::Release => self.inner.release(claim).await.map_err(lift),
            ReleaseScript::Unavailable => Err(PlacementPortError::Unavailable(ScriptedFault)),
            ReleaseScript::AlreadyExpired => {
                Err(PlacementPortError::Fence(FenceRefusal::Expired {
                    at: self.inner.now(),
                }))
            }
        }
    }

    async fn observe(
        &self,
        scope: &PlacementScope,
    ) -> Result<PlacementRead, PlacementPortError<ScriptedFault>> {
        self.inner.observe(scope).await.map_err(lift)
    }
}

impl AuthorityClock for ScriptedAuthority {
    fn now(&self) -> AuthorityTime {
        self.inner.now()
    }
}

fn scripted(
    authority: &Arc<ScriptedAuthority>,
    config: PlacedMeshConfig,
) -> PlacedMeshIdentity<SimulatedMeshIdentity, ScriptedAuthority> {
    PlacedMeshIdentity::new(
        simulated(HOST_AID),
        Arc::clone(authority),
        config.with_binding(counter_binding()),
    )
}

async fn ownership(authority: &InMemoryPlacementAuthority, scope: &PlacementScope) -> Ownership {
    authority
        .observe(scope)
        .await
        .expect("observed")
        .row()
        .map(|row| row.ownership.clone())
        .expect("authority available")
}

async fn start<Inner: MeshIdentity, Authority: PlacementAuthorityPort + AuthorityClock>(
    identity: &PlacedMeshIdentity<Inner, Authority>,
    names: &[&str],
) -> Result<(), AuthorizationRefusal> {
    identity
        .prepare_placed_session(&host_holder().runtime, &declared(names))
        .await
}

fn live_counter<Authority: PlacementAuthorityPort>(
    control: &PlacedMeshControl<Authority>,
) -> PlacementGrant {
    control
        .active_grants()
        .and_then(|table| table.live_grant(&counter_scope()))
        .expect("live local grant")
}

#[tokio::test]
async fn control_before_the_session_starts_is_not_started() {
    let authority = open_authority();
    let control = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard(),
    )
    .control();
    assert!(matches!(
        control.sync_local_grant(&counter_scope()).await,
        Err(PlacedMeshControlError::NotStarted)
    ));
    assert!(matches!(
        control
            .acquire_local_grant(&protocol("Counter"), GrantAcquisitionMode::Acquire)
            .await,
        Err(PlacedMeshControlError::NotStarted)
    ));
    assert!(matches!(
        control
            .renew_local_grant(&counter_scope(), NonZeroU64::MIN)
            .await,
        Err(PlacedMeshControlError::NotStarted)
    ));
    assert!(matches!(
        control.release_local_grant(&counter_scope()).await,
        Err(PlacedMeshControlError::NotStarted)
    ));
}

#[tokio::test]
async fn acquiring_an_unbound_protocol_is_unmapped() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard().with_startup_mode(StartupPlacementMode::Standby),
    );
    start(&identity, &["Counter"]).await.expect("session bound");
    let Err(PlacedMeshControlError::UnmappedProtocol { protocol: unmapped }) = identity
        .control()
        .acquire_local_grant(&protocol("Ledger"), GrantAcquisitionMode::Acquire)
        .await
    else {
        panic!("an unbound protocol must be unmapped");
    };
    assert_eq!(unmapped, protocol("Ledger"));
}

#[tokio::test]
async fn renewing_or_releasing_without_a_local_grant_is_no_local_grant() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard().with_startup_mode(StartupPlacementMode::Standby),
    );
    start(&identity, &["Counter"]).await.expect("session bound");
    let control = identity.control();
    let Err(PlacedMeshControlError::NoLocalGrant { scope: renewed }) = control
        .renew_local_grant(&counter_scope(), NonZeroU64::MIN)
        .await
    else {
        panic!("renewing without a grant must be NoLocalGrant");
    };
    assert_eq!(renewed, counter_scope());
    let Err(PlacedMeshControlError::NoLocalGrant { scope: released }) =
        control.release_local_grant(&counter_scope()).await
    else {
        panic!("releasing without a grant must be NoLocalGrant");
    };
    assert_eq!(released, counter_scope());
}

#[tokio::test]
async fn renew_local_grant_extends_the_installed_grant() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard(),
    );
    start(&identity, &["Counter"]).await.expect("session bound");
    let control = identity.control();
    let grant = live_counter(&control);
    let term = LEASE_TERM
        .checked_add(1)
        .and_then(NonZeroU64::new)
        .expect("positive term");
    let renewed = control
        .renew_local_grant(&counter_scope(), term)
        .await
        .expect("renewed");
    assert_eq!(renewed.claim(), grant.claim());
    assert_eq!(
        renewed.expires_at(),
        AuthorityTime(grant.expires_at().0.checked_add(1).expect("expiry fits"))
    );
    assert_eq!(live_counter(&control), renewed);
}

#[tokio::test]
async fn release_local_grant_closes_admission_and_vacates_the_scope() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard(),
    );
    start(&identity, &["Counter"]).await.expect("session bound");
    let grant = live_counter(&identity.control());
    assert_eq!(
        identity
            .control()
            .release_local_grant(&counter_scope())
            .await
            .expect("released"),
        grant.claim().epoch
    );
    assert_eq!(
        identity.authorize_hosting(&request("Counter", &host_holder()), ExpectedEpoch::Any),
        Err(ResponderGrantRefusal::UnauthorizedHost)
    );
    assert_eq!(
        ownership(&authority, &counter_scope()).await,
        Ownership::Vacant(grant.claim().epoch)
    );
}

#[tokio::test]
async fn a_failed_release_keeps_admission_closed_and_returns_the_claim_to_retry() {
    let authority = ScriptedAuthority::new(AcquireScript::Grant, ReleaseScript::Unavailable);
    let identity = scripted(&authority, PlacedMeshConfig::standard());
    start(&identity, &["Counter"]).await.expect("session bound");
    let control = identity.control();
    let grant = live_counter(&control);
    let Err(PlacedMeshControlError::Release(unreleased)) =
        control.release_local_grant(&counter_scope()).await
    else {
        panic!("a failed release must carry its claim");
    };
    assert_eq!(&unreleased.claim, grant.claim());
    assert!(matches!(
        unreleased.cause,
        PlacementPortError::Unavailable(ScriptedFault)
    ));
    assert_eq!(
        identity.authorize_hosting(&request("Counter", &host_holder()), ExpectedEpoch::Any),
        Err(ResponderGrantRefusal::UnauthorizedHost)
    );
    assert!(matches!(
        control.release_local_grant(&counter_scope()).await,
        Err(PlacedMeshControlError::NoLocalGrant { .. })
    ));
    assert_eq!(
        authority
            .inner
            .release(&unreleased.claim)
            .await
            .expect("the retried release succeeds"),
        grant.claim().epoch
    );
}

#[tokio::test]
async fn a_failed_second_acquisition_rolls_back_the_first_grant() {
    let authority = open_authority();
    acquire_ledger_for_peer(&authority).await;
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard().with_binding(ledger_binding()),
    );
    assert_eq!(
        start(&identity, &["Counter", "Ledger"]).await,
        Err(AuthorizationRefusal::Hosting)
    );
    let control = identity.control();
    assert_eq!(
        control
            .active_grants()
            .and_then(|table| table.live_grant(&counter_scope())),
        None
    );
    assert_eq!(
        ownership(&authority, &counter_scope()).await,
        Ownership::Vacant(epoch(1))
    );
    assert!(matches!(
        control.take_startup_failure(),
        Some(PlacedMeshControlError::Port(PlacementPortError::Refused(
            OwnedPlacementRefusal::Held { .. }
        )))
    ));
}

#[tokio::test]
async fn an_unreleased_rollback_claim_is_retained_with_the_startup_failure() {
    let authority = ScriptedAuthority::new(AcquireScript::Grant, ReleaseScript::Unavailable);
    acquire_ledger_for_peer(&authority.inner).await;
    let identity = scripted(
        &authority,
        PlacedMeshConfig::standard().with_binding(ledger_binding()),
    );
    assert_eq!(
        start(&identity, &["Counter", "Ledger"]).await,
        Err(AuthorizationRefusal::Hosting)
    );
    let control = identity.control();
    let Some(PlacedMeshControlError::RollbackIncomplete {
        failure,
        unreleased,
    }) = control.take_startup_failure()
    else {
        panic!("an unreleased rollback claim must be retained");
    };
    assert!(matches!(
        *failure,
        PlacedMeshControlError::Port(PlacementPortError::Refused(
            OwnedPlacementRefusal::Held { .. }
        ))
    ));
    let claims = unreleased
        .iter()
        .map(|claim| claim.claim.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        claims,
        vec![PlacementClaim {
            scope: counter_scope(),
            holder: host_holder(),
            epoch: epoch(1),
        }]
    );
    assert!(control.take_startup_failure().is_none());
}

#[tokio::test]
async fn an_uncertain_startup_acquire_is_unavailable_and_retained() {
    let authority = ScriptedAuthority::new(AcquireScript::Uncertain, ReleaseScript::Release);
    let identity = scripted(&authority, PlacedMeshConfig::standard());
    assert_eq!(
        start(&identity, &["Counter"]).await,
        Err(AuthorizationRefusal::Unavailable(None))
    );
    assert!(matches!(
        identity.control().take_startup_failure(),
        Some(PlacedMeshControlError::Port(PlacementPortError::Uncertain(
            ScriptedFault
        )))
    ));
}

#[tokio::test]
async fn a_failed_promotion_never_releases_another_holders_grant() {
    let authority = ScriptedAuthority::new(AcquireScript::GrantToPeer, ReleaseScript::Release);
    let identity = scripted(&authority, PlacedMeshConfig::standard());
    assert_eq!(
        start(&identity, &["Counter"]).await,
        Err(AuthorizationRefusal::Hosting)
    );
    assert!(matches!(
        identity.control().take_startup_failure(),
        Some(PlacedMeshControlError::ActiveGrant(
            ActiveGrantError::WrongHolder
        ))
    ));
    let Ownership::Held(lease) = ownership(&authority.inner, &counter_scope()).await else {
        panic!("the peer's grant must stay held");
    };
    assert_eq!(lease.holder(), &peer_holder());
}

#[tokio::test]
async fn a_failed_promotion_never_releases_another_scopes_grant() {
    let authority = ScriptedAuthority::new(AcquireScript::GrantLedgerScope, ReleaseScript::Release);
    let identity = scripted(&authority, PlacedMeshConfig::standard());
    assert_eq!(
        start(&identity, &["Counter"]).await,
        Err(AuthorizationRefusal::Hosting)
    );
    assert!(matches!(
        identity.control().take_startup_failure(),
        Some(PlacedMeshControlError::ActiveGrant(
            ActiveGrantError::WrongScope
        ))
    ));
    let Ownership::Held(lease) = ownership(&authority.inner, &actor_scope("Ledger")).await else {
        panic!("the other scope's grant must stay held");
    };
    assert_eq!(lease.holder(), &host_holder());
}

#[tokio::test]
async fn the_candidate_offers_only_declared_protocols() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard()
            .with_startup_mode(StartupPlacementMode::Standby)
            .with_binding(ledger_binding()),
    );
    start(&identity, &["Counter"]).await.expect("session bound");
    let control = identity.control();
    assert!(matches!(
        control
            .acquire_local_grant(&protocol("Ledger"), GrantAcquisitionMode::Acquire)
            .await,
        Err(PlacedMeshControlError::Port(PlacementPortError::Refused(
            OwnedPlacementRefusal::Ineligible(OwnedEligibilityRefusal::Protocol)
        )))
    ));
    let grant = control
        .acquire_local_grant(&protocol("Counter"), GrantAcquisitionMode::Acquire)
        .await
        .expect("a declared bound protocol is acquired");
    assert_eq!(grant.claim().holder, host_holder());
}

#[tokio::test]
async fn prepare_placed_session_runs_the_inner_hook_first() {
    let authority = open_authority();
    let identity = placed(
        StrictInner(simulated(HOST_AID)),
        &authority,
        PlacedMeshConfig::standard(),
    );
    assert_eq!(
        start(&identity, &["Counter"]).await,
        Err(AuthorizationRefusal::Assurance)
    );
    assert_eq!(identity.control().local_holder(), None);
    assert_eq!(
        ownership(&authority, &counter_scope()).await,
        Ownership::Unassigned
    );
}

#[test]
fn advertisable_protocols_narrow_the_inner_selection() {
    let authority = open_authority();
    let identity = placed(
        StrictInner(simulated(HOST_AID)),
        &authority,
        PlacedMeshConfig::standard(),
    );
    assert_eq!(
        identity.advertisable_protocols(
            DiscoveryPublishPhase::InitialStartup,
            declared(&["Counter"])
        ),
        Vec::new()
    );
}

#[tokio::test]
async fn a_job_binding_refuses_the_session() {
    let authority = open_authority();
    let mut job = counter_binding();
    job.protocol = job_protocol_name(&JobQueueName::new("ledger").expect("valid queue name"))
        .expect("valid job protocol");
    let identity = PlacedMeshIdentity::new(
        simulated(HOST_AID),
        Arc::clone(&authority),
        PlacedMeshConfig::standard()
            .with_startup_mode(StartupPlacementMode::Standby)
            .with_binding(job),
    );
    assert_eq!(
        start(&identity, &[]).await,
        Err(AuthorizationRefusal::Hosting)
    );
    assert_eq!(identity.control().local_holder(), None);
}

#[tokio::test]
async fn a_binding_on_any_slash_protocol_refuses_the_session() {
    let authority = open_authority();
    for name in ["job/a/b", "job/", "a/b"] {
        let mut slashed = counter_binding();
        slashed.protocol = protocol(name);
        let identity = PlacedMeshIdentity::new(
            simulated(HOST_AID),
            Arc::clone(&authority),
            PlacedMeshConfig::standard()
                .with_startup_mode(StartupPlacementMode::Standby)
                .with_binding(slashed),
        );
        assert_eq!(
            start(&identity, &[]).await,
            Err(AuthorizationRefusal::Hosting),
            "{name}"
        );
        assert_eq!(identity.control().local_holder(), None, "{name}");
    }
}

#[tokio::test]
async fn a_binding_outside_the_identity_tenancy_refuses_the_session() {
    let authority = open_authority();
    let mut other_tenant = counter_binding();
    other_tenant.scope.tenant = TenantId::try_from(Box::from("other-tenant")).expect("valid");
    let mut other_deployment = counter_binding();
    other_deployment.scope.deployment =
        DeploymentId::try_from(Box::from("other-deployment")).expect("valid");
    for binding in [other_tenant, other_deployment] {
        let identity = PlacedMeshIdentity::new(
            simulated(HOST_AID),
            Arc::clone(&authority),
            PlacedMeshConfig::standard()
                .with_startup_mode(StartupPlacementMode::Standby)
                .with_binding(binding.clone()),
        );
        assert_eq!(
            start(&identity, &[]).await,
            Err(AuthorizationRefusal::Binding),
            "{binding:?}"
        );
        assert_eq!(identity.control().local_holder(), None);
    }
}

fn epoch(raw: u64) -> OwnershipEpoch {
    OwnershipEpoch::new(NonZeroU64::new(raw).expect("positive epoch"))
}

const fn port(error: PlacementPortError<ScriptedFault>) -> PlacedMeshControlError<ScriptedFault> {
    PlacedMeshControlError::Port(error)
}

fn assert_startup_refusals(
    table: Vec<(PlacedMeshControlError<ScriptedFault>, AuthorizationRefusal)>,
) {
    for (error, expected) in table {
        assert_eq!(startup_refusal(&error), expected, "{error:?}");
    }
}

#[test]
fn startup_refusal_preserves_unavailable_stale_and_expired_port_outcomes() {
    let mismatch = epoch(1)
        .check(Some(epoch(2)))
        .expect_err("a different epoch mismatches");
    assert_startup_refusals(vec![
        (
            port(PlacementPortError::Unavailable(ScriptedFault)),
            AuthorizationRefusal::Unavailable(None),
        ),
        (
            port(PlacementPortError::Uncertain(ScriptedFault)),
            AuthorizationRefusal::Unavailable(None),
        ),
        (
            port(PlacementPortError::Membership(
                MembershipRefusal::Unavailable,
            )),
            AuthorizationRefusal::Unavailable(None),
        ),
        (
            port(PlacementPortError::Membership(MembershipRefusal::NotMember)),
            AuthorizationRefusal::Hosting,
        ),
        (
            port(PlacementPortError::Fence(FenceRefusal::Unavailable)),
            AuthorizationRefusal::Unavailable(None),
        ),
        (
            port(PlacementPortError::Refused(OwnedPlacementRefusal::Fence(
                FenceRefusal::Unavailable,
            ))),
            AuthorizationRefusal::Unavailable(None),
        ),
        (
            port(PlacementPortError::Fence(FenceRefusal::Epoch(mismatch))),
            AuthorizationRefusal::Stale,
        ),
        (
            port(PlacementPortError::Refused(OwnedPlacementRefusal::Fence(
                FenceRefusal::Expired {
                    at: AuthorityTime(9),
                },
            ))),
            AuthorizationRefusal::Expired,
        ),
        (
            port(PlacementPortError::Fence(FenceRefusal::WrongHolder)),
            AuthorizationRefusal::Hosting,
        ),
        (
            port(PlacementPortError::Refused(OwnedPlacementRefusal::Held {
                epoch: epoch(1),
                expires_at: AuthorityTime(9),
            })),
            AuthorizationRefusal::Hosting,
        ),
        (
            port(PlacementPortError::CapacityExhausted),
            AuthorizationRefusal::Hosting,
        ),
    ]);
}

#[test]
fn startup_refusal_classifies_local_and_rollback_failures() {
    let unreleased = |cause| {
        PlacedMeshControlError::Release(Box::new(UnreleasedClaim {
            claim: PlacementClaim {
                scope: counter_scope(),
                holder: host_holder(),
                epoch: epoch(1),
            },
            cause,
        }))
    };
    assert_startup_refusals(vec![
        (
            PlacedMeshControlError::ActiveGrant(ActiveGrantError::StaleEpoch {
                observed: epoch(1),
                high_water: epoch(2),
            }),
            AuthorizationRefusal::Stale,
        ),
        (
            PlacedMeshControlError::ActiveGrant(ActiveGrantError::AlreadyPresent),
            AuthorizationRefusal::Hosting,
        ),
        (
            PlacedMeshControlError::NotStarted,
            AuthorizationRefusal::Hosting,
        ),
        (
            PlacedMeshControlError::SessionEnded(PlacedSessionEnd::Abandoned),
            AuthorizationRefusal::Hosting,
        ),
        (
            PlacedMeshControlError::SessionEnded(PlacedSessionEnd::Closed),
            AuthorizationRefusal::Hosting,
        ),
        (
            PlacedMeshControlError::UnmappedProtocol {
                protocol: protocol("Ledger"),
            },
            AuthorizationRefusal::Hosting,
        ),
        (
            PlacedMeshControlError::NoLocalGrant {
                scope: counter_scope(),
            },
            AuthorizationRefusal::Hosting,
        ),
        (
            unreleased(PlacementPortError::Uncertain(ScriptedFault)),
            AuthorizationRefusal::Unavailable(None),
        ),
        (
            unreleased(PlacementPortError::CapacityExhausted),
            AuthorizationRefusal::Hosting,
        ),
        (
            PlacedMeshControlError::RollbackIncomplete {
                failure: Box::new(port(PlacementPortError::Unavailable(ScriptedFault))),
                unreleased: Vec::new(),
            },
            AuthorizationRefusal::Unavailable(None),
        ),
    ]);
}

async fn acquire_ledger_for_peer(authority: &InMemoryPlacementAuthority) -> PlacementGrant {
    let binding = ledger_binding();
    authority
        .acquire(GrantAcquisition {
            scope: binding.scope,
            mode: GrantAcquisitionMode::Acquire,
            policy: binding.policy,
            candidate: OwnedCandidate {
                holder: peer_holder(),
                protocols: [protocol("Ledger")].into(),
                durability: Durability::Durable,
                available: binding.candidate_resources,
                occupants: BTreeMap::new(),
            },
        })
        .await
        .expect("peer holds the ledger")
}

#[tokio::test]
async fn a_second_session_for_another_runtime_is_refused() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard().with_startup_mode(StartupPlacementMode::Standby),
    );
    start(&identity, &["Counter"]).await.expect("session bound");
    assert_eq!(
        identity
            .prepare_placed_session(&runtime("other-rt"), &declared(&["Counter"]))
            .await,
        Err(AuthorizationRefusal::Session)
    );
    assert_eq!(identity.control().local_holder(), Some(host_holder()));
}

#[tokio::test]
async fn an_unmapped_declared_protocol_is_retained_as_the_startup_failure() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard(),
    );
    assert_eq!(
        start(&identity, &["Ledger"]).await,
        Err(AuthorizationRefusal::Hosting)
    );
    let Some(PlacedMeshControlError::UnmappedProtocol { protocol: unmapped }) =
        identity.control().take_startup_failure()
    else {
        panic!("the unmapped protocol must be retained");
    };
    assert_eq!(unmapped, protocol("Ledger"));
}

#[tokio::test]
async fn releasing_an_expired_grant_reports_the_fence_not_a_retryable_claim() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard(),
    );
    start(&identity, &["Counter"]).await.expect("session bound");
    let control = identity.control();
    let grant = live_counter(&control);
    authority
        .advance_clock(grant.expires_at())
        .expect("clock advances");
    let Err(PlacedMeshControlError::Port(cause)) =
        control.release_local_grant(&counter_scope()).await
    else {
        panic!("an expired release must report the authority's fence refusal");
    };
    assert!(cause.is_relinquished());
    assert!(matches!(
        cause.as_fence(),
        Some(FenceRefusal::Expired { .. })
    ));
}

#[tokio::test]
async fn a_rollback_release_of_an_already_gone_claim_is_not_unreleased() {
    let authority = ScriptedAuthority::new(AcquireScript::Grant, ReleaseScript::AlreadyExpired);
    acquire_ledger_for_peer(&authority.inner).await;
    let identity = scripted(
        &authority,
        PlacedMeshConfig::standard().with_binding(ledger_binding()),
    );
    assert_eq!(
        start(&identity, &["Counter", "Ledger"]).await,
        Err(AuthorizationRefusal::Hosting)
    );
    assert!(matches!(
        identity.control().take_startup_failure(),
        Some(PlacedMeshControlError::Port(PlacementPortError::Refused(
            OwnedPlacementRefusal::Held { .. }
        )))
    ));
}

#[tokio::test]
async fn abandoning_a_started_session_closes_admission_and_vacates_its_scope() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard(),
    );
    start(&identity, &["Counter"]).await.expect("session bound");
    let grant = live_counter(&identity.control());
    identity.abandon_placed_session().await;
    assert_eq!(
        identity.authorize_hosting(&request("Counter", &host_holder()), ExpectedEpoch::Any),
        Err(ResponderGrantRefusal::UnauthorizedHost)
    );
    assert_eq!(
        ownership(&authority, &counter_scope()).await,
        Ownership::Vacant(grant.claim().epoch)
    );
    let startup_failure = identity.control().take_startup_failure();
    assert!(startup_failure.is_none());
}

#[tokio::test]
async fn a_refused_outer_session_abandons_the_prepared_inner_session() {
    let authority = open_authority();
    let inner = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard(),
    );
    let inner_control = inner.control();
    let mut job = counter_binding();
    job.protocol = job_protocol_name(&JobQueueName::new("ledger").expect("valid queue name"))
        .expect("valid job protocol");
    let outer = PlacedMeshIdentity::new(
        inner,
        Arc::clone(&authority),
        PlacedMeshConfig::standard()
            .with_startup_mode(StartupPlacementMode::Standby)
            .with_binding(job),
    );
    let refused = start(&outer, &["Counter"]).await;
    assert_eq!(refused, Err(AuthorizationRefusal::Hosting));
    assert_eq!(
        inner_control
            .active_grants()
            .and_then(|table| table.live_grant(&counter_scope())),
        None
    );
    assert_eq!(
        ownership(&authority, &counter_scope()).await,
        Ownership::Vacant(epoch(1))
    );
}

#[tokio::test]
async fn an_unreleased_abandoned_claim_is_retained_with_the_startup_failure() {
    let authority = ScriptedAuthority::new(AcquireScript::Grant, ReleaseScript::Unavailable);
    let identity = scripted(&authority, PlacedMeshConfig::standard());
    start(&identity, &["Counter"]).await.expect("session bound");
    let control = identity.control();
    let grant = live_counter(&control);
    identity.abandon_placed_session().await;
    assert_eq!(
        control
            .active_grants()
            .and_then(|table| table.live_grant(&counter_scope())),
        None
    );
    let Some(PlacedMeshControlError::RollbackIncomplete {
        failure,
        unreleased,
    }) = control.take_startup_failure()
    else {
        panic!("an unreleased abandoned claim must be retained");
    };
    assert!(matches!(
        *failure,
        PlacedMeshControlError::SessionEnded(PlacedSessionEnd::Abandoned)
    ));
    let [unreleased] = unreleased.as_slice() else {
        panic!("exactly the counter claim is unreleased");
    };
    assert_eq!(&unreleased.claim, grant.claim());
    assert!(matches!(
        unreleased.cause,
        PlacementPortError::Unavailable(ScriptedFault)
    ));
}

#[tokio::test]
async fn abandoning_two_scopes_closes_both_and_retains_every_unreleased_claim() {
    let authority = ScriptedAuthority::new(AcquireScript::Grant, ReleaseScript::Unavailable);
    let identity = scripted(
        &authority,
        PlacedMeshConfig::standard().with_binding(ledger_binding()),
    );
    start(&identity, &["Counter", "Ledger"])
        .await
        .expect("session bound");
    let control = identity.control();
    identity.abandon_placed_session().await;
    let live = [counter_scope(), actor_scope("Ledger")].map(|scope| {
        control
            .active_grants()
            .and_then(|table| table.live_grant(&scope))
    });
    assert_eq!(live, [None, None]);
    let Some(PlacedMeshControlError::RollbackIncomplete {
        failure,
        unreleased,
    }) = control.take_startup_failure()
    else {
        panic!("both unreleased abandoned claims must be retained");
    };
    assert!(matches!(
        *failure,
        PlacedMeshControlError::SessionEnded(PlacedSessionEnd::Abandoned)
    ));
    let claims = unreleased
        .iter()
        .map(|claim| claim.claim.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        claims,
        vec![
            PlacementClaim {
                scope: counter_scope(),
                holder: host_holder(),
                epoch: epoch(1),
            },
            PlacementClaim {
                scope: actor_scope("Ledger"),
                holder: host_holder(),
                epoch: epoch(1),
            },
        ]
    );
}

fn standby() -> PlacedMeshConfig {
    PlacedMeshConfig::standard().with_startup_mode(StartupPlacementMode::Standby)
}

fn release_gated(release: ReleaseScript) -> Arc<ScriptedAuthority> {
    ScriptedAuthority::gated(
        AcquireScript::Grant,
        release,
        Gates {
            acquire: None,
            release: Some(Gate::on(None)),
        },
    )
}

async fn end_session<Inner: MeshIdentity, Authority: PlacementAuthorityPort + AuthorityClock>(
    identity: &PlacedMeshIdentity<Inner, Authority>,
    end: PlacedSessionEnd,
) {
    match end {
        PlacedSessionEnd::Abandoned => identity.abandon_placed_session().await,
        PlacedSessionEnd::Closed => identity.end_placed_session(end),
    }
}

async fn acquire_counter<Authority: PlacementAuthorityPort>(
    control: &PlacedMeshControl<Authority>,
) -> Result<PlacementGrant, PlacedMeshControlError<Authority::Error>> {
    control
        .acquire_local_grant(&protocol("Counter"), GrantAcquisitionMode::Acquire)
        .await
}

fn live_grant<Authority: PlacementAuthorityPort>(
    control: &PlacedMeshControl<Authority>,
    scope: &PlacementScope,
) -> Option<PlacementGrant> {
    control
        .active_grants()
        .and_then(|table| table.live_grant(scope))
}

fn host_claim(scope: PlacementScope) -> PlacementClaim {
    PlacementClaim {
        scope,
        holder: host_holder(),
        epoch: epoch(1),
    }
}

const ENDS: [PlacedSessionEnd; 2] = [PlacedSessionEnd::Abandoned, PlacedSessionEnd::Closed];

#[tokio::test]
async fn an_acquisition_in_flight_when_the_session_ends_is_released_not_installed() {
    for end in ENDS {
        let authority = ScriptedAuthority::gated(
            AcquireScript::Grant,
            ReleaseScript::Release,
            Gates {
                acquire: Some(Gate::on(None)),
                release: None,
            },
        );
        let identity = scripted(&authority, standby());
        start(&identity, &["Counter"]).await.expect("session bound");
        let control = identity.control();
        let (acquired, ()) = tokio::join!(
            acquire_counter(&control),
            authority.acquire_gate().hold(end_session(&identity, end)),
        );
        assert!(
            matches!(acquired, Err(PlacedMeshControlError::SessionEnded(ended)) if ended == end),
            "an acquisition the {end:?} overtook must be refused, got {acquired:?}"
        );
        assert_eq!(live_grant(&control, &counter_scope()), None, "{end:?}");
        assert_eq!(
            ownership(&authority.inner, &counter_scope()).await,
            Ownership::Vacant(epoch(1)),
            "{end:?}"
        );
    }
}

#[tokio::test]
async fn an_ended_session_reports_a_grant_issued_to_another_holder_and_never_releases_it() {
    let authority = ScriptedAuthority::gated(
        AcquireScript::GrantToPeer,
        ReleaseScript::Release,
        Gates {
            acquire: Some(Gate::on(None)),
            release: None,
        },
    );
    let identity = scripted(&authority, standby());
    start(&identity, &["Counter"]).await.expect("session bound");
    let control = identity.control();
    let (acquired, ()) = tokio::join!(
        acquire_counter(&control),
        authority
            .acquire_gate()
            .hold(async { identity.end_placed_session(PlacedSessionEnd::Closed) }),
    );
    assert!(
        matches!(
            acquired,
            Err(PlacedMeshControlError::ActiveGrant(
                ActiveGrantError::WrongHolder
            ))
        ),
        "the authority's mismatched grant must not be erased, got {acquired:?}"
    );
    let Ownership::Held(lease) = ownership(&authority.inner, &counter_scope()).await else {
        panic!("the peer's grant must stay held");
    };
    assert_eq!(lease.holder(), &peer_holder());
}

#[tokio::test]
async fn an_unreleased_claim_refused_by_the_end_holds_the_slot_until_its_release_returns() {
    let authority = ScriptedAuthority::gated(
        AcquireScript::Grant,
        ReleaseScript::Unavailable,
        Gates {
            acquire: Some(Gate::on(None)),
            release: Some(Gate::on(None)),
        },
    );
    let identity = scripted(&authority, standby());
    start(&identity, &["Counter"]).await.expect("session bound");
    let control = identity.control();
    let table = control.active_grants().expect("session bound");
    let (acquired, reserved_during_release) = tokio::join!(acquire_counter(&control), async {
        authority
            .acquire_gate()
            .hold(async { identity.end_placed_session(PlacedSessionEnd::Closed) })
            .await;
        authority
            .release_gate()
            .hold(async { table.reserve_scope(counter_scope()).map(drop) })
            .await
    });
    assert_eq!(
        reserved_during_release,
        Err(ActiveGrantError::AlreadyPresent)
    );
    let Err(PlacedMeshControlError::RollbackIncomplete {
        failure,
        unreleased,
    }) = acquired
    else {
        panic!("an unreleased refused claim must be returned, got {acquired:?}");
    };
    assert!(
        matches!(
            *failure,
            PlacedMeshControlError::SessionEnded(PlacedSessionEnd::Closed)
        ),
        "{failure:?}"
    );
    let [unreleased] = unreleased.as_slice() else {
        panic!("exactly the refused counter claim is unreleased: {unreleased:?}");
    };
    assert_eq!(unreleased.claim, host_claim(counter_scope()));
    assert!(
        matches!(
            unreleased.cause,
            PlacementPortError::Unavailable(ScriptedFault)
        ),
        "{:?}",
        unreleased.cause
    );
    assert_eq!(table.reserve_scope(counter_scope()).map(drop), Ok(()));
}

#[tokio::test]
async fn an_ended_session_never_asks_the_authority_to_acquire() {
    for end in ENDS {
        let authority = open_authority();
        let identity = placed(simulated(HOST_AID), &authority, standby());
        start(&identity, &["Counter"]).await.expect("session bound");
        end_session(&identity, end).await;
        let acquired = acquire_counter(&identity.control()).await;
        assert!(
            matches!(acquired, Err(PlacedMeshControlError::SessionEnded(ended)) if ended == end),
            "an ended session must refuse to acquire: {end:?}, got {acquired:?}"
        );
        assert_eq!(
            ownership(&authority, &counter_scope()).await,
            Ownership::Unassigned,
            "{end:?}"
        );
    }
}

#[tokio::test]
async fn abandoning_fences_acquisitions_before_its_first_release() {
    let authority = release_gated(ReleaseScript::Release);
    let identity = scripted(&authority, PlacedMeshConfig::standard());
    start(&identity, &["Counter"])
        .await
        .expect("counter acquired");
    let control = identity.control();
    let ((), acquired) = tokio::join!(
        identity.abandon_placed_session(),
        authority.release_gate().hold(acquire_counter(&control)),
    );
    assert!(
        matches!(
            acquired,
            Err(PlacedMeshControlError::SessionEnded(
                PlacedSessionEnd::Abandoned
            ))
        ),
        "an acquisition during the abandon's release must be refused, got {acquired:?}"
    );
    assert_eq!(live_grant(&control, &counter_scope()), None);
    assert_eq!(
        ownership(&authority.inner, &counter_scope()).await,
        Ownership::Vacant(epoch(1))
    );
}

#[tokio::test]
async fn a_failed_acquire_on_start_fences_acquisitions_before_its_rollback_release() {
    let authority = release_gated(ReleaseScript::Release);
    acquire_ledger_for_peer(&authority.inner).await;
    let identity = scripted(
        &authority,
        PlacedMeshConfig::standard().with_binding(ledger_binding()),
    );
    let control = identity.control();
    let (started, acquired) = tokio::join!(
        start(&identity, &["Counter", "Ledger"]),
        authority.release_gate().hold(acquire_counter(&control)),
    );
    assert_eq!(started, Err(AuthorizationRefusal::Hosting));
    assert!(
        matches!(
            acquired,
            Err(PlacedMeshControlError::SessionEnded(
                PlacedSessionEnd::Abandoned
            ))
        ),
        "an acquisition during the rollback release must be refused, got {acquired:?}"
    );
    assert_eq!(live_grant(&control, &counter_scope()), None);
    assert_eq!(
        ownership(&authority.inner, &counter_scope()).await,
        Ownership::Vacant(epoch(1))
    );
}

/// Start `AcquireOnStart` for `Counter` and `Ledger` while a cloned control acquires `Ledger`
/// during the parked `Counter` acquisition, so startup fails on `Ledger` with `AlreadyPresent`.
async fn race_startup_with_a_ledger_acquisition(
    release: ReleaseScript,
) -> (Arc<ScriptedAuthority>, PlacedMeshControl<ScriptedAuthority>) {
    let authority = ScriptedAuthority::gated(
        AcquireScript::Grant,
        release,
        Gates {
            acquire: Some(Gate::on(Some(counter_scope()))),
            release: None,
        },
    );
    let identity = scripted(
        &authority,
        PlacedMeshConfig::standard().with_binding(ledger_binding()),
    );
    let control = identity.control();
    let ledger_protocol = protocol("Ledger");
    let (started, ledger) = tokio::join!(
        start(&identity, &["Counter", "Ledger"]),
        authority
            .acquire_gate()
            .hold(control.acquire_local_grant(&ledger_protocol, GrantAcquisitionMode::Acquire)),
    );
    assert_eq!(started, Err(AuthorizationRefusal::Hosting));
    assert_eq!(
        ledger
            .expect("the cloned control installs the ledger")
            .claim(),
        &host_claim(actor_scope("Ledger"))
    );
    (authority, control)
}

#[tokio::test]
async fn a_failed_acquire_on_start_releases_a_grant_a_cloned_control_installed_meanwhile() {
    let (authority, control) = race_startup_with_a_ledger_acquisition(ReleaseScript::Release).await;
    assert_eq!(live_grant(&control, &actor_scope("Ledger")), None);
    assert_eq!(
        ownership(&authority.inner, &actor_scope("Ledger")).await,
        Ownership::Vacant(epoch(1))
    );
    assert_eq!(
        ownership(&authority.inner, &counter_scope()).await,
        Ownership::Vacant(epoch(1))
    );
    let startup_failure = control.take_startup_failure();
    assert!(
        matches!(
            startup_failure,
            Some(PlacedMeshControlError::ActiveGrant(
                ActiveGrantError::AlreadyPresent
            ))
        ),
        "{startup_failure:?}"
    );
    let acquired = control
        .acquire_local_grant(&protocol("Ledger"), GrantAcquisitionMode::Acquire)
        .await;
    assert!(
        matches!(
            acquired,
            Err(PlacedMeshControlError::SessionEnded(
                PlacedSessionEnd::Abandoned
            ))
        ),
        "{acquired:?}"
    );
}

#[tokio::test]
async fn a_failed_acquire_on_start_retains_every_claim_its_rollback_and_sweep_left_unreleased() {
    let (_authority, control) =
        race_startup_with_a_ledger_acquisition(ReleaseScript::Unavailable).await;
    let startup_failure = control.take_startup_failure();
    let Some(PlacedMeshControlError::RollbackIncomplete {
        failure,
        unreleased,
    }) = startup_failure
    else {
        panic!("the rollback and sweep claims must be retained, got {startup_failure:?}");
    };
    assert!(
        matches!(
            *failure,
            PlacedMeshControlError::ActiveGrant(ActiveGrantError::AlreadyPresent)
        ),
        "{failure:?}"
    );
    let claims = unreleased
        .iter()
        .map(|claim| claim.claim.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        claims,
        [
            host_claim(counter_scope()),
            host_claim(actor_scope("Ledger"))
        ]
    );
}

#[tokio::test]
async fn a_closed_session_still_renews_releases_and_syncs_its_installed_grants() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard().with_binding(ledger_binding()),
    );
    start(&identity, &["Counter", "Ledger"])
        .await
        .expect("session bound");
    let control = identity.control();
    let counter = live_counter(&control);
    let ledger = live_grant(&control, &actor_scope("Ledger")).expect("live ledger grant");
    identity.end_placed_session(PlacedSessionEnd::Closed);
    let term = LEASE_TERM
        .checked_add(1)
        .and_then(NonZeroU64::new)
        .expect("positive term");
    let renewed = control
        .renew_local_grant(&counter_scope(), term)
        .await
        .expect("a closed session renews its installed grant");
    assert_eq!(
        renewed.expires_at(),
        AuthorityTime(counter.expires_at().0.checked_add(1).expect("expiry fits"))
    );
    assert_eq!(
        control
            .release_local_grant(&counter_scope())
            .await
            .expect("a closed session releases its installed grant"),
        epoch(1)
    );
    assert_eq!(
        ownership(&authority, &counter_scope()).await,
        Ownership::Vacant(epoch(1))
    );
    assert_eq!(
        authority
            .release(ledger.claim())
            .await
            .expect("the authority releases the ledger"),
        epoch(1)
    );
    acquire_ledger_for_peer(&authority).await;
    assert_eq!(
        control
            .sync_local_grant(&actor_scope("Ledger"))
            .await
            .expect("a closed session syncs its installed grant"),
        ReconcileOutcome::Evicted(ledger)
    );
}

#[tokio::test]
async fn an_abandoned_session_has_no_local_grant_to_renew_release_or_sync() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard(),
    );
    start(&identity, &["Counter"]).await.expect("session bound");
    identity.abandon_placed_session().await;
    let control = identity.control();
    let Err(PlacedMeshControlError::NoLocalGrant { scope: renewed }) = control
        .renew_local_grant(&counter_scope(), NonZeroU64::MIN)
        .await
    else {
        panic!("an abandoned session has no grant to renew");
    };
    assert_eq!(renewed, counter_scope());
    let Err(PlacedMeshControlError::NoLocalGrant { scope: released }) =
        control.release_local_grant(&counter_scope()).await
    else {
        panic!("an abandoned session has no grant to release");
    };
    assert_eq!(released, counter_scope());
    assert_eq!(
        control
            .sync_local_grant(&counter_scope())
            .await
            .expect("synced"),
        ReconcileOutcome::Unchanged
    );
    assert_eq!(live_grant(&control, &counter_scope()), None);
}

#[tokio::test]
async fn dropping_the_identity_ends_its_session_closed() {
    let authority = open_authority();
    let identity = placed(simulated(HOST_AID), &authority, standby());
    start(&identity, &["Counter"]).await.expect("session bound");
    let control = identity.control();
    drop(identity);
    let acquired = acquire_counter(&control).await;
    assert!(
        matches!(
            acquired,
            Err(PlacedMeshControlError::SessionEnded(
                PlacedSessionEnd::Closed
            ))
        ),
        "{acquired:?}"
    );
    assert_eq!(
        ownership(&authority, &counter_scope()).await,
        Ownership::Unassigned
    );
}

#[tokio::test]
async fn ending_a_wrapping_identity_ends_the_nested_session() {
    let inner_authority = open_authority();
    let inner = placed(simulated(HOST_AID), &inner_authority, standby());
    let inner_control = inner.control();
    let outer = placed(inner, &open_authority(), standby());
    start(&outer, &["Counter"])
        .await
        .expect("both sessions bound");
    outer.end_placed_session(PlacedSessionEnd::Closed);
    let acquired = acquire_counter(&inner_control).await;
    assert!(
        matches!(
            acquired,
            Err(PlacedMeshControlError::SessionEnded(
                PlacedSessionEnd::Closed
            ))
        ),
        "{acquired:?}"
    );
    assert_eq!(
        ownership(&inner_authority, &counter_scope()).await,
        Ownership::Unassigned
    );
}

#[tokio::test]
async fn abandoning_a_wrapping_identity_fences_the_nested_session_before_its_releases() {
    let inner_authority = open_authority();
    let inner = placed(simulated(HOST_AID), &inner_authority, standby());
    let inner_control = inner.control();
    let outer_authority = release_gated(ReleaseScript::Release);
    let outer = PlacedMeshIdentity::new(
        inner,
        Arc::clone(&outer_authority),
        PlacedMeshConfig::standard().with_binding(counter_binding()),
    );
    start(&outer, &["Counter"])
        .await
        .expect("both sessions bound");
    let ((), acquired) = tokio::join!(
        outer.abandon_placed_session(),
        outer_authority
            .release_gate()
            .hold(acquire_counter(&inner_control)),
    );
    assert!(
        matches!(
            acquired,
            Err(PlacedMeshControlError::SessionEnded(
                PlacedSessionEnd::Abandoned
            ))
        ),
        "the nested session must be fenced before the outer release, got {acquired:?}"
    );
    assert_eq!(
        ownership(&inner_authority, &counter_scope()).await,
        Ownership::Unassigned
    );
}

#[tokio::test]
async fn a_session_ended_before_it_binds_is_refused() {
    let authority = open_authority();
    let identity = placed(simulated(HOST_AID), &authority, standby());
    identity.end_placed_session(PlacedSessionEnd::Closed);
    assert_eq!(
        start(&identity, &["Counter"]).await,
        Err(AuthorizationRefusal::Session)
    );
    assert_eq!(identity.control().local_holder(), None);
}

#[tokio::test]
async fn the_first_end_wins() {
    let authority = open_authority();
    let identity = placed(simulated(HOST_AID), &authority, standby());
    start(&identity, &["Counter"]).await.expect("session bound");
    identity.abandon_placed_session().await;
    identity.end_placed_session(PlacedSessionEnd::Closed);
    let acquired = acquire_counter(&identity.control()).await;
    assert!(
        matches!(
            acquired,
            Err(PlacedMeshControlError::SessionEnded(
                PlacedSessionEnd::Abandoned
            ))
        ),
        "{acquired:?}"
    );
}
