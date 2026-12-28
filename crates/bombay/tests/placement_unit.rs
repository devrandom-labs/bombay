//! Feature-unconditional Layer 2b unit and regression tests for `ports::placement`
//! and `entity::placement` covering reconciliation, high-water enforcement,
//! pre/post-hydration expiry guards, rollback error conservation, freeze/clock
//! edge cases, and storm saturation.

use core::convert::Infallible;
use core::future::{Future, ready};
use core::num::{NonZeroU64, NonZeroUsize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

#[cfg(feature = "durable")]
use bombay::durable::placement::{AssignmentRequest, Assignments, InMemoryAssignmentError};

use bombay::entity::{
    Activated, ActivationId, DirectoryConfig, DrainFailure, DrainStage, EntityId, EntityRuntime,
    FenceFailure, GrantDisposition, GrantGatedActivationError, GrantGatedEntityRuntime,
    GrantGatedRetirementFailure, LocalEntityRuntime, OwnershipEnforcement, Passivation,
    PlacementScopeResolver, RetirementMode, Revocation,
};
use bombay::placement::{
    ActiveGrantConfig, ActiveGrantError, ActiveGrantTable, AdvertisementGrantCheck,
    AuthorityClockError, ClaimStanding, GrantRenewalError, InMemoryPlacementAuthority,
    InMemoryPlacementConfig, ReconcileOutcome, RetirementPace, SharedStormLimiter,
    StaticMembership,
};
use bombay::ports::identity::{ActorName, PrincipalAid};
use bombay::ports::placement::{
    Affinity, AuthorityClock, AuthorityTime, DeploymentId, DiscoveryEpoch, Durability,
    FamilyPolicy, FenceRefusal, GrantAcquisition, GrantAcquisitionMode, GrantRenewal, Holder,
    Lease, MemberEligibility, MigrationId, OwnedCandidate, OwnedPlacementPolicy,
    OwnedPlacementRefusal, Ownership, OwnershipEpoch, PlacementAdmissionRefusal,
    PlacementAuthorityPort, PlacementClaim, PlacementEpochFence, PlacementGrant, PlacementMode,
    PlacementPortError, PlacementRead, PlacementReadError, PlacementRefusal, PlacementRow,
    PlacementScope, PlacementStormConfig, PlacementStormLimiter, ProtocolName, ReplicationMode,
    Resources, RuntimeSessionId, ScopedActorId, SourceFreeze, StormRefusal, TenantId,
};
use parking_lot::Mutex;
use tokio::task::JoinHandle;

#[path = "placement_unit/failover.rs"]
mod failover;
#[path = "placement_unit/restore.rs"]
mod restore;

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
    DeploymentId::try_from(Box::<str>::from(name)).expect("deployment")
}

fn scope(deployment: &DeploymentId, name: &str) -> PlacementScope {
    let actor = ActorName::try_from(Box::<str>::from(name)).expect("actor");
    let controller: PrincipalAid = CONTROLLER.parse().expect("controller");
    PlacementScope {
        deployment: deployment.clone(),
        tenant: TenantId::try_from(Box::<str>::from("unit-tenant")).expect("tenant"),
        actor: ScopedActorId {
            controller,
            name: actor,
        },
    }
}

fn holder(node_aid: &str, session: &str) -> Holder {
    Holder {
        node: node_aid.parse().expect("node aid"),
        runtime: RuntimeSessionId::try_from(Box::<str>::from(session)).expect("session"),
    }
}

fn protocol() -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from("account")).expect("protocol")
}

fn sample_acquisition(
    target_scope: PlacementScope,
    target_holder: Holder,
    term: u64,
    mode: GrantAcquisitionMode,
) -> GrantAcquisition {
    let resources = Resources {
        cpu_millis: 100,
        memory_bytes: 64 * 1_024 * 1_024,
    };
    GrantAcquisition {
        scope: target_scope,
        mode,
        policy: OwnedPlacementPolicy {
            mode: PlacementMode::Automatic,
            family: FamilyPolicy {
                protocol: protocol(),
                durability: Durability::Volatile,
                resources,
                lease_term: nz64(term),
                replication: ReplicationMode::SingleWriter,
            },
            affinity: Affinity::default(),
        },
        candidate: OwnedCandidate {
            holder: target_holder,
            protocols: BTreeSet::from([protocol()]),
            durability: Durability::Volatile,
            available: resources,
            occupants: BTreeMap::new(),
        },
    }
}

fn make_grant(
    target_scope: &PlacementScope,
    target_holder: &Holder,
    epoch: u64,
    expires_at: u64,
    now: u64,
) -> PlacementGrant {
    let row = PlacementRow {
        scope: target_scope.clone(),
        ownership: Ownership::Held(Lease::from_stored(
            target_holder.clone(),
            OwnershipEpoch::new(nz64(epoch)),
            nz64(expires_at),
        )),
        now: AuthorityTime(now),
    };
    PlacementRead::source_unavailable(row)
        .grant()
        .expect("live grant")
}

// =============================================================================
// ActiveGrantTable: Monotonic Expiry, High-Water Floor, Reconcile & Renewal
// =============================================================================

#[test]
fn active_grant_table_reconcile_never_regresses_or_evicts_renewed_grant() {
    let d = dep("reconcile-monotone");
    let h_a = holder(NODE_A, "rt-a");
    let h_b = holder(NODE_B, "rt-b");
    let sc = scope(&d, "ent-1");
    let table = ActiveGrantTable::standard(h_a.clone());

    let initial = make_grant(&sc, &h_a, 1, 20, 1);
    table.install_live(initial.clone()).expect("install live");

    // Renew to expires_at = 50.
    let renewed = make_grant(&sc, &h_a, 1, 50, 10);
    table.renew_live(renewed.clone()).expect("renew live");
    assert_eq!(table.live_grant(&sc), Some(renewed.clone()));

    // Non-extending renewal and wrong-holder renewal are rejected.
    assert_eq!(
        table.renew_live(make_grant(&sc, &h_a, 1, 50, 10)),
        Err(ActiveGrantError::InvalidRenewal)
    );
    assert_eq!(
        table.renew_live(make_grant(&sc, &h_b, 1, 80, 10)),
        Err(ActiveGrantError::WrongHolder)
    );

    // Delayed pre-renewal read (expires_at = 20, now = 15): MUST NOT shorten expiry.
    let stale_before_old_exp = PlacementRead::open(
        PlacementRow {
            scope: sc.clone(),
            ownership: Ownership::Held(Lease::from_stored(
                h_a.clone(),
                OwnershipEpoch::new(nz64(1)),
                nz64(20),
            )),
            now: AuthorityTime(15),
        },
        initial.claim().clone(),
    )
    .expect("open");
    assert_eq!(
        table.reconcile_read(&sc, &stale_before_old_exp),
        ReconcileOutcome::Unchanged
    );
    assert_eq!(
        table.live_grant(&sc).expect("still live").expires_at(),
        AuthorityTime(50)
    );

    // Delayed pre-renewal read where row.now (25) >= old expires_at (20) but < renewed (50):
    // MUST NOT falsely evict the validly renewed grant!
    let stale_past_old_exp = PlacementRead::open(
        PlacementRow {
            scope: sc.clone(),
            ownership: Ownership::Held(Lease::from_stored(
                h_a.clone(),
                OwnershipEpoch::new(nz64(1)),
                nz64(20),
            )),
            now: AuthorityTime(25),
        },
        initial.claim().clone(),
    )
    .expect("open");
    assert_eq!(
        table.reconcile_read(&sc, &stale_past_old_exp),
        ReconcileOutcome::Unchanged
    );
    assert_eq!(
        table.live_grant(&sc).expect("still live").expires_at(),
        AuthorityTime(50)
    );
    assert_reconcile_freeze_unavailable_and_open(&table, &sc, &h_a, &h_b, &initial, &renewed);
}

fn assert_reconcile_freeze_unavailable_and_open(
    table: &ActiveGrantTable,
    sc: &PlacementScope,
    h_a: &Holder,
    h_b: &Holder,
    initial: &PlacementGrant,
    renewed: &PlacementGrant,
) {
    // Delayed pre-renewal read WITH a freeze: freezes local admission while keeping expires_at = 50.
    let freeze = SourceFreeze::new(nz64(7), initial.claim().clone(), h_b.clone()).expect("freeze");
    let frozen_stale = PlacementRead::frozen(
        PlacementRow {
            scope: sc.clone(),
            ownership: Ownership::Held(Lease::from_stored(
                h_a.clone(),
                OwnershipEpoch::new(nz64(1)),
                nz64(20),
            )),
            now: AuthorityTime(25),
        },
        freeze,
    )
    .expect("frozen");
    assert_eq!(
        table.reconcile_read(sc, &frozen_stale),
        ReconcileOutcome::Frozen {
            grant: renewed.clone(),
            migration: MigrationId::new(nz64(7)),
        }
    );
    assert_eq!(
        table.check_live(sc, AuthorityTime(25), PlacementEpochFence::Any),
        Err(PlacementAdmissionRefusal::Frozen(MigrationId::new(nz64(7))))
    );

    // Unavailable read restricts admission without losing the grant.
    assert_eq!(
        table.reconcile_read(sc, &PlacementRead::unavailable()),
        ReconcileOutcome::RestrictedUnavailable
    );
    assert_eq!(
        table.check_live(sc, AuthorityTime(25), PlacementEpochFence::Any),
        Err(PlacementAdmissionRefusal::Unavailable)
    );

    // Fresh open read restores Open admission and extends expiry to 80.
    let extended = make_grant(sc, h_a, 1, 80, 26);
    let open_extended = PlacementRead::open(
        PlacementRow {
            scope: sc.clone(),
            ownership: Ownership::Held(Lease::from_stored(
                h_a.clone(),
                OwnershipEpoch::new(nz64(1)),
                nz64(80),
            )),
            now: AuthorityTime(26),
        },
        extended.claim().clone(),
    )
    .expect("open");
    assert_eq!(
        table.reconcile_read(sc, &open_extended),
        ReconcileOutcome::Updated(extended.clone())
    );
    assert_eq!(
        table.check_live(sc, AuthorityTime(26), PlacementEpochFence::Any),
        Ok(extended)
    );
}

#[test]
fn active_grant_table_enforces_high_water_floor_on_install_promote_and_advertisement() {
    let d = dep("hw-floor");
    let h_a = holder(NODE_A, "rt-a");
    let h_b = holder(NODE_B, "rt-b");
    let sc = scope(&d, "ent-hw");
    let table = ActiveGrantTable::new(
        h_a.clone(),
        ActiveGrantConfig::standard().with_max_active_grants(nzu(8)),
    );

    let g2 = make_grant(&sc, &h_a, 2, 40, 1);
    table.install_live(g2.clone()).expect("install epoch 2");

    // Stale epoch-1 read is ignored with IgnoredStaleEpoch.
    let stale_read = PlacementRead::source_unavailable(PlacementRow {
        scope: sc.clone(),
        ownership: Ownership::Vacant(OwnershipEpoch::new(nz64(1))),
        now: AuthorityTime(5),
    });
    assert_eq!(
        table.reconcile_read(&sc, &stale_read),
        ReconcileOutcome::IgnoredStaleEpoch {
            observed: OwnershipEpoch::new(nz64(1)),
            high_water: OwnershipEpoch::new(nz64(2)),
        }
    );

    // Foreign holder at epoch 3 evicts live grant and sets SupersededThrough(3).
    let foreign_read = PlacementRead::source_unavailable(PlacementRow {
        scope: sc.clone(),
        ownership: Ownership::Held(Lease::from_stored(
            h_b,
            OwnershipEpoch::new(nz64(3)),
            nz64(60),
        )),
        now: AuthorityTime(10),
    });
    assert_eq!(
        table.reconcile_read(&sc, &foreign_read),
        ReconcileOutcome::Evicted(g2)
    );
    assert_eq!(
        table.scope_high_water(&sc),
        Some(OwnershipEpoch::new(nz64(3)))
    );

    // Installing epoch 2 or epoch 3 for local holder is rejected as StaleEpoch.
    assert_eq!(
        table.install_live(make_grant(&sc, &h_a, 2, 80, 11)),
        Err(ActiveGrantError::StaleEpoch {
            observed: OwnershipEpoch::new(nz64(2)),
            high_water: OwnershipEpoch::new(nz64(3)),
        })
    );
    assert_eq!(
        table.install_live(make_grant(&sc, &h_a, 3, 80, 11)),
        Err(ActiveGrantError::StaleEpoch {
            observed: OwnershipEpoch::new(nz64(3)),
            high_water: OwnershipEpoch::new(nz64(3)),
        })
    );

    // ReservedScopeSlot::promote_live also rejects stale epoch and retains reservation until released.
    let slot = table.reserve_scope(sc.clone()).expect("reserve");
    let promo_err = slot
        .promote_live(make_grant(&sc, &h_a, 3, 80, 11))
        .expect_err("stale promotion must fail");
    assert_eq!(
        promo_err.error(),
        ActiveGrantError::StaleEpoch {
            observed: OwnershipEpoch::new(nz64(3)),
            high_water: OwnershipEpoch::new(nz64(3)),
        }
    );
    // While promo_err holds the reservation, a second reserve_scope is still blocked (AlreadyPresent).
    assert!(matches!(
        table.reserve_scope(sc.clone()),
        Err(ActiveGrantError::AlreadyPresent)
    ));
    assert_eq!(
        promo_err.release_reservation(),
        ActiveGrantError::StaleEpoch {
            observed: OwnershipEpoch::new(nz64(3)),
            high_water: OwnershipEpoch::new(nz64(3)),
        }
    );
    // After releasing the reservation, epoch 4 succeeds.
    table
        .install_live(make_grant(&sc, &h_a, 4, 80, 11))
        .expect("epoch 4 succeeds");
    assert_post_eviction_node_high_water_advertisement(&table, &sc, &h_a);
}

fn assert_post_eviction_node_high_water_advertisement(
    table: &ActiveGrantTable,
    sc: &PlacementScope,
    h_a: &Holder,
) {
    // Removing the live claim advances SupersededThrough(4), and post-eviction node_high_water
    // continues rejecting Volatile or lower-epoch advertisements even with empty scopes.
    let removed = table.remove_claim(&PlacementClaim {
        scope: sc.clone(),
        holder: h_a.clone(),
        epoch: OwnershipEpoch::new(nz64(4)),
    });
    assert!(removed.is_some());
    assert_eq!(
        table.check_advertisement(AdvertisementGrantCheck {
            node: &h_a.node,
            runtime: &h_a.runtime,
            advertised_epoch: DiscoveryEpoch::Volatile,
            scopes: &[],
            now: AuthorityTime(12),
        }),
        Err(PlacementAdmissionRefusal::MissingEpoch)
    );
    assert_eq!(
        table.check_advertisement(AdvertisementGrantCheck {
            node: &h_a.node,
            runtime: &h_a.runtime,
            advertised_epoch: DiscoveryEpoch::Fenced(nz64(3)),
            scopes: &[],
            now: AuthorityTime(12),
        }),
        Err(PlacementAdmissionRefusal::StaleEpoch {
            expected: PlacementEpochFence::AtLeast(OwnershipEpoch::new(nz64(4))),
            offered: OwnershipEpoch::new(nz64(3)),
        })
    );
    assert_eq!(
        table.check_advertisement(AdvertisementGrantCheck {
            node: &h_a.node,
            runtime: &h_a.runtime,
            advertised_epoch: DiscoveryEpoch::Fenced(nz64(4)),
            scopes: &[],
            now: AuthorityTime(12),
        }),
        Ok(Some(OwnershipEpoch::new(nz64(4))))
    );
}

// =============================================================================
// PlacementRead & PlacementPortError Canonical Mapping
// =============================================================================

#[test]
fn placement_read_check_admission_reports_expired_before_wrong_host() {
    let d = dep("expired-order");
    let h_a = holder(NODE_A, "rt-a");
    let h_b = holder(NODE_B, "rt-b");
    let sc = scope(&d, "ent-exp");
    let claim_a = PlacementClaim {
        scope: sc.clone(),
        holder: h_a.clone(),
        epoch: OwnershipEpoch::new(nz64(1)),
    };
    let expired_row = PlacementRow {
        scope: sc.clone(),
        ownership: Ownership::Held(Lease::from_stored(
            h_a,
            OwnershipEpoch::new(nz64(1)),
            nz64(10),
        )),
        now: AuthorityTime(10),
    };
    let read = PlacementRead::open(expired_row, claim_a).expect("open");
    assert_eq!(
        read.check_admission(&sc, &h_b, PlacementEpochFence::Any),
        Err(PlacementAdmissionRefusal::Expired {
            at: AuthorityTime(10),
        })
    );

    // Canonical PlacementPortError::from(PlacementRefusal::Fence(_)) lifts into Fence.
    let err: PlacementPortError<Infallible> =
        PlacementPortError::from(PlacementRefusal::Fence(FenceRefusal::WrongHolder));
    assert!(matches!(
        err,
        PlacementPortError::Fence(FenceRefusal::WrongHolder)
    ));
    assert_eq!(err.as_fence(), Some(FenceRefusal::WrongHolder));

    let wrapped: PlacementPortError<Infallible> =
        PlacementPortError::Refused(OwnedPlacementRefusal::Fence(FenceRefusal::Vacant {
            last_issued: Some(OwnershipEpoch::new(nz64(2))),
        }));
    assert_eq!(
        wrapped.as_fence(),
        Some(FenceRefusal::Vacant {
            last_issued: Some(OwnershipEpoch::new(nz64(2))),
        })
    );
}

// =============================================================================
// InMemoryPlacementAuthority: Freeze, Expired Freeze, Clock & Abort Cleanup
// =============================================================================

#[tokio::test]
async fn in_memory_authority_freeze_clock_and_expired_freeze_behavior() {
    let d = dep("mem-edge");
    let h_a = holder(NODE_A, "rt-a");
    let h_b = holder(NODE_B, "rt-b");
    let h_c = holder(NODE_C, "rt-c");
    let sc = scope(&d, "ent-1");

    let membership = StaticMembership::standard();
    for h in [&h_a, &h_b, &h_c] {
        membership
            .set_member(d.clone(), h.clone(), MemberEligibility::Eligible)
            .expect("admit");
    }
    let authority =
        InMemoryPlacementAuthority::new(membership, InMemoryPlacementConfig::standard())
            .with_initial_time(AuthorityTime(10));

    // Clock regression and overflow errors.
    assert_eq!(
        authority.advance_clock(AuthorityTime(5)),
        Err(AuthorityClockError::Regressed {
            current: AuthorityTime(10),
            proposed: AuthorityTime(5),
        })
    );
    assert_eq!(
        authority.advance_clock_by(nz64(u64::MAX)),
        Err(AuthorityClockError::Overflow {
            current: AuthorityTime(10),
            delta: nz64(u64::MAX),
        })
    );

    // Freeze on unassigned scope fails with WrongScope.
    let bad_freeze = SourceFreeze::new(
        nz64(1),
        PlacementClaim {
            scope: sc.clone(),
            holder: h_a.clone(),
            epoch: OwnershipEpoch::new(nz64(1)),
        },
        h_b.clone(),
    )
    .expect("valid freeze");
    assert_eq!(
        authority.freeze_scope(bad_freeze),
        Err(PlacementReadError::WrongScope)
    );

    let grant_a = authority
        .acquire(sample_acquisition(
            sc.clone(),
            h_a.clone(),
            10,
            GrantAcquisitionMode::Acquire,
        ))
        .await
        .expect("acquire a");

    // with_initial_time on a clone after scopes exist clamps monotonically.
    let cloned = authority.clone().with_initial_time(AuthorityTime(1));
    assert_eq!(cloned.clock_now(), AuthorityTime(10));

    // Install freeze designating h_b as successor; h_c cannot supersede while live.
    let freeze = SourceFreeze::new(nz64(9), grant_a.claim().clone(), h_b.clone()).expect("freeze");
    authority.freeze_scope(freeze).expect("freeze live lease");
    let blocked_c = authority
        .acquire(sample_acquisition(
            sc.clone(),
            h_c.clone(),
            10,
            GrantAcquisitionMode::Supersede {
                expected: grant_a.claim().clone(),
            },
        ))
        .await;
    assert!(matches!(
        blocked_c,
        Err(PlacementPortError::Refused(OwnedPlacementRefusal::Frozen(id)))
            if id == MigrationId::new(nz64(9))
    ));

    // Once the frozen source lease expires (t = 20), Supersede reports Fence(Expired), NOT Frozen.
    authority
        .advance_clock(AuthorityTime(20))
        .expect("advance to expiry");
    let expired_supersede = authority
        .acquire(sample_acquisition(
            sc,
            h_c,
            10,
            GrantAcquisitionMode::Supersede {
                expected: grant_a.claim().clone(),
            },
        ))
        .await;
    assert!(matches!(
        expired_supersede,
        Err(PlacementPortError::Fence(FenceRefusal::Expired {
            at: AuthorityTime(20)
        }))
    ));
}

#[cfg(feature = "durable")]
#[tokio::test]
async fn in_memory_authority_abort_reclaims_unassigned_slot_and_blocks_freeze_during_transfer() {
    let d = dep("mem-durable-edge");
    let h_a = holder(NODE_A, "rt-a");
    let h_b = holder(NODE_B, "rt-b");
    let h_c = holder(NODE_C, "rt-c");
    let sc1 = scope(&d, "ent-1");
    let sc2 = scope(&d, "ent-2");

    let membership = StaticMembership::standard();
    for h in [&h_a, &h_b, &h_c] {
        membership
            .set_member(d.clone(), h.clone(), MemberEligibility::Eligible)
            .expect("admit");
    }
    let authority = InMemoryPlacementAuthority::new(
        membership,
        InMemoryPlacementConfig::standard().with_max_scopes(nzu(1)),
    );

    // Reserve first-time Unassigned scope sc1, then abort -> slot is reclaimed for sc2.
    let proto = protocol();
    let id1 = String::from("ent-1");
    let id2 = String::from("ent-2");
    let pending = authority
        .reserve(AssignmentRequest {
            id: &id1,
            scope: &sc1,
            family: &proto,
            holder: &h_a,
        })
        .await
        .expect("reserve sc1");
    assert!(authority.abort_pending_transfer(&sc1, pending.target().epoch));

    // sc2 now fits within max_scopes = 1 because Unassigned slot was cleaned up.
    let grant_sc2 = authority
        .acquire(sample_acquisition(
            sc2.clone(),
            h_a.clone(),
            20,
            GrantAcquisitionMode::Acquire,
        ))
        .await
        .expect("sc2 fits after unassigned abort");

    // Start a durable transfer on sc2: freeze_scope must reject with TransferPending.
    let pending_sc2 = authority
        .reserve(AssignmentRequest {
            id: &id2,
            scope: &sc2,
            family: &proto,
            holder: &h_b,
        })
        .await
        .expect("reserve sc2 transfer");
    let freeze = SourceFreeze::new(nz64(4), grant_sc2.claim().clone(), h_b).expect("freeze");
    assert_eq!(
        authority.freeze_scope(freeze.clone()),
        Err(PlacementReadError::TransferPending)
    );
    assert!(authority.abort_pending_transfer(&sc2, pending_sc2.target().epoch));

    // After aborting pending transfer, freeze succeeds and durable reserve by non-target h_c
    // returns FrozenForOtherSuccessor.
    authority.freeze_scope(freeze).expect("freeze after abort");
    let frozen_other = authority
        .reserve(AssignmentRequest {
            id: &id2,
            scope: &sc2,
            family: &proto,
            holder: &h_c,
        })
        .await;
    assert!(matches!(
        frozen_other,
        Err(InMemoryAssignmentError::FrozenForOtherSuccessor(id)) if id == MigrationId::new(nz64(4))
    ));
}

// =============================================================================
// GrantGatedEntityRuntime: Pre/Post Hydration Expiry, Inner Failure, Retire
// =============================================================================

#[derive(Clone)]
struct StepClock {
    now: Arc<AtomicU64>,
}

impl StepClock {
    fn new(initial: u64) -> Self {
        Self {
            now: Arc::new(AtomicU64::new(initial)),
        }
    }

    fn set(&self, next: u64) {
        self.now.store(next, Ordering::Release);
    }
}

impl AuthorityClock for StepClock {
    fn now(&self) -> AuthorityTime {
        AuthorityTime(self.now.load(Ordering::Acquire))
    }
}

#[derive(Debug, thiserror::Error)]
#[error("synthetic runtime failure")]
struct SyntheticError;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InnerBehavior {
    Succeed,
    FailActivate,
    AdvanceClockDuringActivateThenFailRetire { next_time: u64 },
    FailRetire,
}

#[derive(Clone)]
struct ScriptedInnerRuntime {
    behavior: Arc<Mutex<InnerBehavior>>,
    clock: StepClock,
    activations: Arc<AtomicUsize>,
    retirements: Arc<AtomicUsize>,
    retirement_modes: Arc<Mutex<Vec<RetirementMode>>>,
}

impl LocalEntityRuntime<String, String> for ScriptedInnerRuntime {
    type Origin = ();
    type Endpoint = String;
    type Lease = String;
    type ActivationError = SyntheticError;
    type Task = JoinHandle<()>;
    type TaskFailure = tokio::task::JoinError;
    type RetirementFailure = SyntheticError;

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
        let behavior = *self.behavior.lock();
        ready(match behavior {
            InnerBehavior::FailActivate => Err(SyntheticError),
            InnerBehavior::AdvanceClockDuringActivateThenFailRetire { next_time } => {
                self.clock.set(next_time);
                let key = entity_id.into_inner();
                Ok(Activated {
                    endpoint: key.clone(),
                    lease: key,
                })
            }
            InnerBehavior::Succeed | InnerBehavior::FailRetire => {
                let key = entity_id.into_inner();
                Ok(Activated {
                    endpoint: key.clone(),
                    lease: key,
                })
            }
        })
    }

    fn activation_failed(
        &self,
        _entity_id: EntityId<String>,
        _activation_id: ActivationId,
        _error: Self::ActivationError,
    ) {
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
        retirement: RetirementMode,
    ) -> impl Future<Output = Result<(), Self::RetirementFailure>> + Send {
        self.retirement_modes.lock().push(retirement);
        self.retirements.fetch_add(1, Ordering::AcqRel);
        let behavior = *self.behavior.lock();
        ready(match behavior {
            InnerBehavior::FailRetire
            | InnerBehavior::AdvanceClockDuringActivateThenFailRetire { .. } => Err(SyntheticError),
            InnerBehavior::Succeed | InnerBehavior::FailActivate => Ok(()),
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReleaseMode {
    Delegate,
    Uncertain,
    RefusedFenceExpired,
}

#[derive(Clone)]
struct ScriptedAuthority {
    inner: InMemoryPlacementAuthority<StaticMembership>,
    clock_advance_on_acquire: Arc<AtomicU64>,
    step_clock: StepClock,
    release_mode: Arc<Mutex<ReleaseMode>>,
}

impl PlacementAuthorityPort for ScriptedAuthority {
    type Error = SyntheticError;

    async fn acquire(
        &self,
        request: GrantAcquisition,
    ) -> Result<PlacementGrant, PlacementPortError<Self::Error>> {
        let grant = self.inner.acquire(request).await.map_err(|err| match err {
            PlacementPortError::Membership(m) => PlacementPortError::Membership(m),
            PlacementPortError::Refused(r) => PlacementPortError::Refused(r),
            PlacementPortError::Fence(f) => PlacementPortError::Fence(f),
            PlacementPortError::CapacityExhausted => PlacementPortError::CapacityExhausted,
            PlacementPortError::Unavailable(n) | PlacementPortError::Uncertain(n) => match n {},
        })?;
        let jump = self.clock_advance_on_acquire.load(Ordering::Acquire);
        if jump > 0 {
            self.step_clock.set(jump);
        }
        Ok(grant)
    }

    async fn renew(
        &self,
        request: GrantRenewal,
    ) -> Result<PlacementGrant, PlacementPortError<Self::Error>> {
        self.inner.renew(request).await.map_err(|err| match err {
            PlacementPortError::Membership(m) => PlacementPortError::Membership(m),
            PlacementPortError::Refused(r) => PlacementPortError::Refused(r),
            PlacementPortError::Fence(f) => PlacementPortError::Fence(f),
            PlacementPortError::CapacityExhausted => PlacementPortError::CapacityExhausted,
            PlacementPortError::Unavailable(n) | PlacementPortError::Uncertain(n) => match n {},
        })
    }

    async fn release<'a>(
        &'a self,
        claim: &'a PlacementClaim,
    ) -> Result<OwnershipEpoch, PlacementPortError<Self::Error>> {
        let mode = *self.release_mode.lock();
        match mode {
            ReleaseMode::Delegate => self.inner.release(claim).await.map_err(|err| match err {
                PlacementPortError::Membership(m) => PlacementPortError::Membership(m),
                PlacementPortError::Refused(r) => PlacementPortError::Refused(r),
                PlacementPortError::Fence(f) => PlacementPortError::Fence(f),
                PlacementPortError::CapacityExhausted => PlacementPortError::CapacityExhausted,
                PlacementPortError::Unavailable(n) | PlacementPortError::Uncertain(n) => match n {},
            }),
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
        scope: &'a PlacementScope,
    ) -> Result<PlacementRead, PlacementPortError<Self::Error>> {
        PlacementAuthorityPort::observe(&self.inner, scope)
            .await
            .map_err(|err| match err {
                PlacementPortError::Membership(m) => PlacementPortError::Membership(m),
                PlacementPortError::Refused(r) => PlacementPortError::Refused(r),
                PlacementPortError::Fence(f) => PlacementPortError::Fence(f),
                PlacementPortError::CapacityExhausted => PlacementPortError::CapacityExhausted,
                PlacementPortError::Unavailable(n) | PlacementPortError::Uncertain(n) => match n {},
            })
    }
}

#[derive(Clone)]
struct UnitResolver {
    deployment: DeploymentId,
    holder: Holder,
}

impl PlacementScopeResolver<String> for UnitResolver {
    type Error = Infallible;

    fn resolve(&self, entity_id: &EntityId<String>) -> Result<GrantAcquisition, Self::Error> {
        Ok(sample_acquisition(
            scope(&self.deployment, entity_id.get()),
            self.holder.clone(),
            10,
            GrantAcquisitionMode::Acquire,
        ))
    }
}

#[tokio::test]
async fn grant_gated_runtime_pre_and_post_hydration_expiry_inner_fail_and_retire_conservation() {
    let d = dep("gated-unit");
    let h_a = holder(NODE_A, "rt-a");
    let step_clock = StepClock::new(1);
    let mem = StaticMembership::local(d.clone(), h_a.clone());
    let mem_auth = InMemoryPlacementAuthority::standard(mem);
    let authority = ScriptedAuthority {
        inner: mem_auth.clone(),
        clock_advance_on_acquire: Arc::new(AtomicU64::new(0)),
        step_clock: step_clock.clone(),
        release_mode: Arc::new(Mutex::new(ReleaseMode::Delegate)),
    };
    let inner = ScriptedInnerRuntime {
        behavior: Arc::new(Mutex::new(InnerBehavior::Succeed)),
        clock: step_clock.clone(),
        activations: Arc::new(AtomicUsize::new(0)),
        retirements: Arc::new(AtomicUsize::new(0)),
        retirement_modes: Arc::new(Mutex::new(Vec::new())),
    };
    let table = ActiveGrantTable::standard(h_a.clone());
    let storm = SharedStormLimiter::new(
        PlacementStormConfig::standard()
            .with_refusal_cooldown_ticks(nz64(1))
            .with_max_burst_acquisitions(nzu(32)),
    );
    let gated = GrantGatedEntityRuntime::new(
        inner.clone(),
        authority.clone(),
        UnitResolver {
            deployment: d.clone(),
            holder: h_a.clone(),
        },
        table.clone(),
        step_clock.clone(),
    )
    .with_storm_limiter(storm);

    // 1. Pre-hydration expiry: acquire returns a grant already expired at clock (t=20 >= 11).
    //    inner.activate MUST NOT be called (zero hydration!).
    authority
        .clock_advance_on_acquire
        .store(20, Ordering::Release);
    let pre_exp = gated
        .activate(
            EntityId::new(String::from("e-pre")),
            ActivationId::new(nz64(1)),
        )
        .await;
    assert!(matches!(
        pre_exp,
        Err(GrantGatedActivationError::GrantExpiredDuringActivation {
            observed_now: AuthorityTime(20),
            retirement_failure: None,
            ..
        })
    ));
    assert_eq!(inner.activations.load(Ordering::Acquire), 0);
    assert_eq!(inner.retirements.load(Ordering::Acquire), 0);

    // 2. Post-hydration expiry TOCTOU: clock advances DURING inner.activate -> force-retires
    //    and preserves inner retirement_failure.
    authority
        .clock_advance_on_acquire
        .store(0, Ordering::Release);
    mem_auth.advance_clock(AuthorityTime(25)).expect("t=25");
    step_clock.set(25);
    *inner.behavior.lock() =
        InnerBehavior::AdvanceClockDuringActivateThenFailRetire { next_time: 50 };
    let post_exp = gated
        .activate(
            EntityId::new(String::from("e-post")),
            ActivationId::new(nz64(2)),
        )
        .await;
    assert!(matches!(
        post_exp,
        Err(GrantGatedActivationError::GrantExpiredDuringActivation {
            observed_now: AuthorityTime(50),
            retirement_failure: Some(SyntheticError),
            ..
        })
    ));
    assert_eq!(inner.activations.load(Ordering::Acquire), 1);
    assert_eq!(inner.retirements.load(Ordering::Acquire), 1);

    // 3. Inner activation failure releases the grant and conserves Uncertain release error.
    mem_auth.advance_clock(AuthorityTime(60)).expect("t=60");
    step_clock.set(60);
    *inner.behavior.lock() = InnerBehavior::FailActivate;
    *authority.release_mode.lock() = ReleaseMode::Uncertain;
    let inner_fail = gated
        .activate(
            EntityId::new(String::from("e-inner")),
            ActivationId::new(nz64(3)),
        )
        .await;
    assert!(matches!(
        inner_fail,
        Err(GrantGatedActivationError::Inner {
            error: SyntheticError,
            grant: GrantDisposition::ReleaseFailed(PlacementPortError::Uncertain(SyntheticError)),
        })
    ));

    assert_retire_error_conservation(&gated, &mem_auth, &step_clock, &inner, &authority).await;
}

async fn assert_retire_error_conservation(
    gated: &GrantGatedEntityRuntime<
        String,
        ScriptedInnerRuntime,
        ScriptedAuthority,
        UnitResolver,
        StepClock,
    >,
    mem_auth: &InMemoryPlacementAuthority<StaticMembership>,
    step_clock: &StepClock,
    inner: &ScriptedInnerRuntime,
    authority: &ScriptedAuthority,
) {
    // 4. Retire conserves Release, Both, and treats Refused(Fence(Expired)) as relinquished.
    mem_auth.advance_clock(AuthorityTime(80)).expect("t=80");
    step_clock.set(80);
    *inner.behavior.lock() = InnerBehavior::Succeed;
    *authority.release_mode.lock() = ReleaseMode::Uncertain;
    let act1 = gated
        .activate(
            EntityId::new(String::from("e-ret-1")),
            ActivationId::new(nz64(4)),
        )
        .await
        .expect("activate e-ret-1");
    let ret_release = gated
        .retire(
            &EntityId::new(String::from("e-ret-1")),
            ActivationId::new(nz64(4)),
            act1.lease,
            RetirementMode::Graceful,
        )
        .await;
    assert!(matches!(
        ret_release,
        Err(GrantGatedRetirementFailure::Release(
            PlacementPortError::Uncertain(SyntheticError)
        ))
    ));

    let act2 = gated
        .activate(
            EntityId::new(String::from("e-ret-2")),
            ActivationId::new(nz64(5)),
        )
        .await
        .expect("activate e-ret-2");
    *inner.behavior.lock() = InnerBehavior::FailRetire;
    let ret_both = gated
        .retire(
            &EntityId::new(String::from("e-ret-2")),
            ActivationId::new(nz64(5)),
            act2.lease,
            RetirementMode::Graceful,
        )
        .await;
    assert!(matches!(
        ret_both,
        Err(GrantGatedRetirementFailure::Both {
            inner: SyntheticError,
            release: PlacementPortError::Uncertain(SyntheticError),
        })
    ));

    *inner.behavior.lock() = InnerBehavior::Succeed;
    *authority.release_mode.lock() = ReleaseMode::RefusedFenceExpired;
    let act3 = gated
        .activate(
            EntityId::new(String::from("e-ret-3")),
            ActivationId::new(nz64(6)),
        )
        .await
        .expect("activate e-ret-3");
    let ret_relinquished = gated
        .retire(
            &EntityId::new(String::from("e-ret-3")),
            ActivationId::new(nz64(6)),
            act3.lease,
            RetirementMode::Graceful,
        )
        .await;
    assert!(
        ret_relinquished.is_ok(),
        "Refused(Fence(Expired)) must be treated as already relinquished: {ret_relinquished:?}"
    );
}

// =============================================================================
// PlacementStormLimiter: u64::MAX Saturation & Expired-First Eviction
// =============================================================================

#[test]
fn storm_limiter_saturates_u64_max_and_evicts_expired_cooldowns_first() {
    let d = dep("storm-edge");
    let s1 = scope(&d, "s1");
    let s2 = scope(&d, "s2");
    let s3 = scope(&d, "s3");

    let cfg = PlacementStormConfig::standard()
        .with_max_in_flight_acquisitions(nzu(2))
        .with_max_burst_acquisitions(nzu(2))
        .with_window_ticks(nz64(10))
        .with_refusal_cooldown_ticks(nz64(10))
        .with_max_negative_scopes(nzu(2));
    let mut limiter = PlacementStormLimiter::new(cfg);

    // Near u64::MAX: deadlines saturate cleanly without overflow/panic.
    let near_max = AuthorityTime(u64::MAX - 2);
    limiter.try_begin(&s1, near_max).expect("slot 1");
    limiter.finish_refused(s1.clone(), near_max);
    assert_eq!(
        limiter.try_begin(&s1, near_max),
        Err(StormRefusal::ScopeCooldown {
            retry_after: AuthorityTime(u64::MAX),
        })
    );
    limiter.try_begin(&s2, near_max).expect("slot 2");
    limiter.finish_refused(s2.clone(), near_max);
    assert_eq!(
        limiter.try_begin(&s3, near_max),
        Err(StormRefusal::BurstBudgetExceeded {
            window_resets_at: AuthorityTime(u64::MAX),
        })
    );

    // Expired-first eviction: s1 expires at t=15, s2 expires at t=25; inserting s3 at t=20
    // MUST evict expired s1 rather than live s2!
    let mut evict_limiter = PlacementStormLimiter::new(
        PlacementStormConfig::standard()
            .with_max_in_flight_acquisitions(nzu(4))
            .with_max_burst_acquisitions(nzu(10))
            .with_window_ticks(nz64(100))
            .with_refusal_cooldown_ticks(nz64(10))
            .with_max_negative_scopes(nzu(2)),
    );
    // Insert s2 FIRST (at t=15 -> expires at 25), then s1 SECOND (at t=5 -> expires at 15).
    // LRU order is [s2 (live), s1 (expired at t=20)]. Expired-first must evict s1, keeping s2!
    evict_limiter.try_begin(&s2, AuthorityTime(15)).expect("s2");
    evict_limiter.finish_refused(s2.clone(), AuthorityTime(15));
    evict_limiter.try_begin(&s1, AuthorityTime(5)).expect("s1");
    evict_limiter.finish_refused(s1, AuthorityTime(5));
    evict_limiter.try_begin(&s3, AuthorityTime(20)).expect("s3");
    evict_limiter.finish_refused(s3, AuthorityTime(20));

    // s2 MUST still be in cooldown at t=20!
    assert_eq!(
        evict_limiter.try_begin(&s2, AuthorityTime(20)),
        Err(StormRefusal::ScopeCooldown {
            retry_after: AuthorityTime(25),
        })
    );
}

#[derive(Clone)]
struct SupersedingInnerRuntime {
    table: ActiveGrantTable,
    target_scope: PlacementScope,
    foreign_holder: Holder,
    activations: Arc<AtomicUsize>,
    saw_slot_occupied_during_retire: Arc<AtomicUsize>,
}

impl LocalEntityRuntime<String, String> for SupersedingInnerRuntime {
    type Origin = ();
    type Endpoint = String;
    type Lease = String;
    type ActivationError = SyntheticError;
    type Task = JoinHandle<()>;
    type TaskFailure = tokio::task::JoinError;
    type RetirementFailure = SyntheticError;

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
        // Simulate a concurrent authoritative read arriving mid-hydration proving epoch 2
        // belongs to a foreign holder, so promote_live must fail with StaleEpoch.
        let foreign_read = PlacementRead::source_unavailable(PlacementRow {
            scope: self.target_scope.clone(),
            ownership: Ownership::Held(Lease::from_stored(
                self.foreign_holder.clone(),
                OwnershipEpoch::new(nz64(2)),
                nz64(100),
            )),
            now: AuthorityTime(5),
        });
        let _outcome = self.table.reconcile_read(&self.target_scope, &foreign_read);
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
        _error: Self::ActivationError,
    ) {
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
        if matches!(
            self.table.reserve_scope(self.target_scope.clone()),
            Err(ActiveGrantError::AlreadyPresent)
        ) {
            self.saw_slot_occupied_during_retire
                .fetch_add(1, Ordering::AcqRel);
        }
        ready(Err(SyntheticError))
    }
}

#[tokio::test]
async fn grant_gated_runtime_rejects_pre_hydration_stale_epoch_and_conserves_promotion_rollback() {
    let d = dep("gated-stale-promo");
    let h_a = holder(NODE_A, "rt-a");
    let h_b = holder(NODE_B, "rt-b");
    let sc_pre = scope(&d, "e-pre-stale");
    let sc_mid = scope(&d, "e-mid-stale");
    let step_clock = StepClock::new(1);
    let mem_auth =
        InMemoryPlacementAuthority::standard(StaticMembership::local(d.clone(), h_a.clone()));
    let authority = ScriptedAuthority {
        inner: mem_auth,
        clock_advance_on_acquire: Arc::new(AtomicU64::new(0)),
        step_clock: step_clock.clone(),
        release_mode: Arc::new(Mutex::new(ReleaseMode::Uncertain)),
    };
    let table = ActiveGrantTable::standard(h_a.clone());

    // Advance sc_pre high-water to SupersededThrough(3) BEFORE activate: acquire yields epoch 1,
    // which must be rejected BEFORE inner.activate is called (zero hydration!).
    let pre_foreign = PlacementRead::source_unavailable(PlacementRow {
        scope: sc_pre.clone(),
        ownership: Ownership::Held(Lease::from_stored(
            h_b.clone(),
            OwnershipEpoch::new(nz64(3)),
            nz64(100),
        )),
        now: AuthorityTime(5),
    });
    assert_eq!(
        table.reconcile_read(&sc_pre, &pre_foreign),
        ReconcileOutcome::Unchanged
    );

    let inner = SupersedingInnerRuntime {
        table: table.clone(),
        target_scope: sc_mid.clone(),
        foreign_holder: h_b,
        activations: Arc::new(AtomicUsize::new(0)),
        saw_slot_occupied_during_retire: Arc::new(AtomicUsize::new(0)),
    };
    let gated = GrantGatedEntityRuntime::new(
        inner.clone(),
        authority,
        UnitResolver {
            deployment: d,
            holder: h_a,
        },
        table.clone(),
        step_clock,
    );

    let pre_err = gated
        .activate(
            EntityId::new(String::from("e-pre-stale")),
            ActivationId::new(nz64(1)),
        )
        .await;
    assert!(matches!(
        pre_err,
        Err(GrantGatedActivationError::GrantNotInstallable {
            error: ActiveGrantError::StaleEpoch {
                observed,
                high_water,
            },
            grant: ref disposition,
        }) if observed == OwnershipEpoch::new(nz64(1)) && high_water == OwnershipEpoch::new(nz64(3))
            && matches!(disposition, GrantDisposition::Retained(grant) if grant.claim().epoch == OwnershipEpoch::new(nz64(1)))
    ));
    assert_eq!(inner.activations.load(Ordering::Acquire), 0);

    // Mid-hydration supersession: promote_live fails with StaleEpoch, keeps Acquiring slot
    // occupied during inner.retire + authority.release, conserves Both cleanup errors, and
    // releases the slot afterward.
    let mid_err = gated
        .activate(
            EntityId::new(String::from("e-mid-stale")),
            ActivationId::new(nz64(2)),
        )
        .await;
    assert!(matches!(
        mid_err,
        Err(GrantGatedActivationError::PromotionFailed {
            error: ActiveGrantError::StaleEpoch { observed, high_water },
            retirement_failure: Some(SyntheticError),
            grant: GrantDisposition::ReleaseFailed(PlacementPortError::Uncertain(SyntheticError)),
        }) if observed == OwnershipEpoch::new(nz64(1))
            && high_water == OwnershipEpoch::new(nz64(2))
    ));
    assert_eq!(inner.activations.load(Ordering::Acquire), 1);
    assert_eq!(
        inner
            .saw_slot_occupied_during_retire
            .load(Ordering::Acquire),
        1
    );
    // After activate returns, the Acquiring reservation has been released.
    let slot_after = table
        .reserve_scope(sc_mid)
        .expect("Acquiring slot released after PromotionFailed rollback");
    drop(slot_after);
}

// =============================================================================
// FAIL-02: claim standing, ownership enforcement, and grant renewal (#485)
// =============================================================================

fn epoch(value: u64) -> OwnershipEpoch {
    OwnershipEpoch::new(nz64(value))
}

fn held_by(target_holder: &Holder, at_epoch: u64, expires_at: u64) -> Ownership {
    Ownership::Held(Lease::from_stored(
        target_holder.clone(),
        epoch(at_epoch),
        nz64(expires_at),
    ))
}

fn read_of(target_scope: &PlacementScope, ownership: Ownership, now: u64) -> PlacementRead {
    PlacementRead::source_unavailable(PlacementRow {
        scope: target_scope.clone(),
        ownership,
        now: AuthorityTime(now),
    })
}

fn standing_after(
    table: &ActiveGrantTable,
    claim: &PlacementClaim,
    read: &PlacementRead,
    now: u64,
) -> ClaimStanding {
    drop(table.reconcile_read(&claim.scope, read));
    table.standing(claim, read, AuthorityTime(now))
}

struct StandingFixture {
    sc: PlacementScope,
    h_a: Holder,
    h_b: Holder,
    grant: PlacementGrant,
}

impl StandingFixture {
    fn new() -> Self {
        let d = dep("standing-unit");
        let h_a = holder(NODE_A, "rt-a");
        let sc = scope(&d, "ent-standing");
        let grant = make_grant(&sc, &h_a, 1, 20, 1);
        Self {
            sc,
            h_a,
            h_b: holder(NODE_B, "rt-b"),
            grant,
        }
    }

    fn claim(&self) -> &PlacementClaim {
        self.grant.claim()
    }

    fn installed(&self) -> ActiveGrantTable {
        let table = ActiveGrantTable::standard(self.h_a.clone());
        table.install_live(self.grant.clone()).expect("install");
        table
    }

    fn after(&self, read: &PlacementRead, now: u64) -> ClaimStanding {
        standing_after(&self.installed(), self.claim(), read, now)
    }
}

fn ended(
    authority: Result<(), FenceRefusal>,
    floor: Option<u64>,
    pace: RetirementPace,
) -> ClaimStanding {
    ClaimStanding::Ended {
        authority,
        floor: floor.map(epoch),
        pace,
    }
}

#[test]
fn claim_standing_stays_live_while_the_claim_is_installed() {
    let fx = StandingFixture::new();
    let table = fx.installed();
    let read = read_of(&fx.sc, held_by(&fx.h_a, 1, 20), 5);
    assert_eq!(
        table.standing(fx.claim(), &read, AuthorityTime(5)),
        ClaimStanding::Live {
            admission: Ok(fx.grant.clone())
        }
    );
    assert_eq!(
        table.standing(fx.claim(), &read, AuthorityTime(25)),
        ClaimStanding::Live {
            admission: Err(PlacementAdmissionRefusal::Expired {
                at: AuthorityTime(20)
            })
        }
    );
}

#[test]
fn claim_standing_retires_gracefully_only_when_no_successor_is_proven() {
    let fx = StandingFixture::new();
    let released = read_of(&fx.sc, Ownership::Vacant(epoch(1)), 5);
    assert_eq!(
        fx.after(&released, 5),
        ended(
            Err(FenceRefusal::Vacant {
                last_issued: Some(epoch(1))
            }),
            Some(1),
            RetirementPace::Graceful
        )
    );
    let lapsed = PlacementRead::open(
        PlacementRow {
            scope: fx.sc.clone(),
            ownership: held_by(&fx.h_a, 1, 20),
            now: AuthorityTime(25),
        },
        fx.claim().clone(),
    )
    .expect("open read");
    assert_eq!(
        fx.after(&lapsed, 25),
        ended(
            Err(FenceRefusal::Expired {
                at: AuthorityTime(20)
            }),
            Some(1),
            RetirementPace::Graceful
        )
    );

    let raised = fx.installed();
    drop(raised.reconcile_read(&fx.sc, &read_of(&fx.sc, held_by(&fx.h_b, 2, 30), 5)));
    assert_eq!(
        raised.standing(fx.claim(), &released, AuthorityTime(5)),
        ended(
            Err(FenceRefusal::Vacant {
                last_issued: Some(epoch(1))
            }),
            Some(2),
            RetirementPace::Forced
        )
    );
}

#[test]
fn claim_standing_forces_retirement_when_a_successor_may_hold_the_scope() {
    let fx = StandingFixture::new();
    let superseded = fx.after(&read_of(&fx.sc, held_by(&fx.h_b, 2, 30), 5), 5);
    assert!(matches!(
        superseded,
        ClaimStanding::Ended {
            authority: Err(FenceRefusal::Epoch(_)),
            floor: Some(floor),
            pace: RetirementPace::Forced,
        } if floor == epoch(2)
    ));
    assert_eq!(
        fx.after(&read_of(&fx.sc, held_by(&fx.h_b, 1, 20), 5), 5),
        ended(
            Err(FenceRefusal::WrongHolder),
            Some(1),
            RetirementPace::Forced
        )
    );
    assert_eq!(
        fx.after(&read_of(&fx.sc, Ownership::Unassigned, 5), 5),
        ended(
            Err(FenceRefusal::Vacant { last_issued: None }),
            Some(1),
            RetirementPace::Forced
        )
    );
    assert_eq!(
        fx.after(&read_of(&fx.sc, Ownership::Vacant(epoch(2)), 5), 5),
        ended(
            Err(FenceRefusal::Vacant {
                last_issued: Some(epoch(2))
            }),
            Some(2),
            RetirementPace::Forced
        )
    );
}

#[test]
fn claim_standing_forces_retirement_of_a_removed_claim_without_proof() {
    let fx = StandingFixture::new();
    let removed = fx.installed();
    drop(removed.remove_claim(fx.claim()));
    assert_eq!(
        removed.standing(fx.claim(), &PlacementRead::unavailable(), AuthorityTime(5)),
        ended(
            Err(FenceRefusal::Unavailable),
            Some(1),
            RetirementPace::Forced
        )
    );
    assert_eq!(
        removed.standing(
            fx.claim(),
            &read_of(&fx.sc, held_by(&fx.h_a, 1, 20), 5),
            AuthorityTime(5)
        ),
        ended(Ok(()), Some(1), RetirementPace::Forced)
    );
    let lagging_floor = removed.standing(
        fx.claim(),
        &read_of(&fx.sc, held_by(&fx.h_b, 2, 30), 5),
        AuthorityTime(5),
    );
    assert!(matches!(
        lagging_floor,
        ClaimStanding::Ended {
            authority: Err(FenceRefusal::Epoch(_)),
            floor: Some(floor),
            pace: RetirementPace::Forced,
        } if floor == epoch(1)
    ));
}

type GatedUnitRuntime = GrantGatedEntityRuntime<
    String,
    ScriptedInnerRuntime,
    ScriptedAuthority,
    UnitResolver,
    StepClock,
>;

struct OwnershipFixture {
    mem_auth: InMemoryPlacementAuthority<StaticMembership>,
    step_clock: StepClock,
    inner: ScriptedInnerRuntime,
    entities: EntityRuntime<String, String, GatedUnitRuntime>,
    scope: PlacementScope,
    h_a: Holder,
    h_b: Holder,
}

const OWNED_ENTITY: &str = "ent-owned";

fn ownership_fixture(name: &str) -> OwnershipFixture {
    let d = dep(name);
    let h_a = holder(NODE_A, "rt-a");
    let h_b = holder(NODE_B, "rt-b");
    let membership = StaticMembership::standard();
    for member in [&h_a, &h_b] {
        membership
            .set_member(d.clone(), member.clone(), MemberEligibility::Eligible)
            .expect("member");
    }
    let mem_auth = InMemoryPlacementAuthority::new(membership, InMemoryPlacementConfig::standard())
        .with_initial_time(AuthorityTime(1));
    let step_clock = StepClock::new(1);
    let inner = ScriptedInnerRuntime {
        behavior: Arc::new(Mutex::new(InnerBehavior::Succeed)),
        clock: step_clock.clone(),
        activations: Arc::new(AtomicUsize::new(0)),
        retirements: Arc::new(AtomicUsize::new(0)),
        retirement_modes: Arc::new(Mutex::new(Vec::new())),
    };
    let gated = GrantGatedEntityRuntime::new(
        inner.clone(),
        ScriptedAuthority {
            inner: mem_auth.clone(),
            clock_advance_on_acquire: Arc::new(AtomicU64::new(0)),
            step_clock: step_clock.clone(),
            release_mode: Arc::new(Mutex::new(ReleaseMode::Delegate)),
        },
        UnitResolver {
            deployment: d.clone(),
            holder: h_a.clone(),
        },
        ActiveGrantTable::standard(h_a.clone()),
        step_clock.clone(),
    );
    OwnershipFixture {
        mem_auth,
        step_clock,
        inner,
        entities: EntityRuntime::new(DirectoryConfig::default(), gated),
        scope: scope(&d, OWNED_ENTITY),
        h_a,
        h_b,
    }
}

impl OwnershipFixture {
    fn advance(&self, now: u64) {
        self.mem_auth
            .advance_clock(AuthorityTime(now))
            .expect("advance authority clock");
        self.step_clock.set(now);
    }

    async fn admit(&self, command: &str) {
        self.entities
            .admit(
                (),
                EntityId::new(String::from(OWNED_ENTITY)),
                String::from(command),
            )
            .await
            .expect("admit");
    }

    async fn authority_grant(&self) -> PlacementGrant {
        PlacementAuthorityPort::observe(&self.mem_auth, &self.scope)
            .await
            .expect("observe")
            .grant()
            .expect("live grant")
    }

    async fn retirements_reach(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.inner.retirements.load(Ordering::Acquire) < count {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("retirement completes");
    }
}

#[tokio::test]
async fn enforce_ownership_retires_a_relocated_incarnation_and_reactivates_under_a_newer_grant() {
    let fx = ownership_fixture("relocation-unit");
    let before_admission = fx
        .entities
        .enforce_ownership(&fx.scope)
        .await
        .expect("observe");
    assert_eq!(before_admission, OwnershipEnforcement::NotHeld);
    fx.admit("c0").await;
    assert_eq!(fx.entities.held_scopes(), vec![fx.scope.clone()]);
    let grant_a = fx.authority_grant().await;

    let grant_b = fx
        .mem_auth
        .acquire(sample_acquisition(
            fx.scope.clone(),
            fx.h_b.clone(),
            10,
            GrantAcquisitionMode::Supersede {
                expected: grant_a.claim().clone(),
            },
        ))
        .await
        .expect("B supersedes A");
    let enforcement = fx
        .entities
        .enforce_ownership(&fx.scope)
        .await
        .expect("observe");
    let OwnershipEnforcement::Ended {
        activation,
        reconcile,
        standing,
        retirement,
    } = enforcement
    else {
        panic!("a superseded claim must end, got {enforcement:?}");
    };
    assert_eq!(activation, ActivationId::new(nz64(1)));
    assert_eq!(reconcile, ReconcileOutcome::Evicted(grant_a.clone()));
    assert!(matches!(
        standing,
        ClaimStanding::Ended {
            authority: Err(FenceRefusal::Epoch(_)),
            floor: Some(floor),
            pace: RetirementPace::Forced,
        } if floor == epoch(2)
    ));
    assert_eq!(retirement, Revocation::Begun);
    fx.retirements_reach(1).await;
    assert_eq!(
        *fx.inner.retirement_modes.lock(),
        vec![RetirementMode::Forced(DrainFailure {
            stage: DrainStage::FenceEnqueue,
            outstanding_reservations: 0,
        })]
    );
    assert_eq!(fx.entities.held_scopes(), Vec::<PlacementScope>::new());

    let vacated = fx
        .mem_auth
        .release(grant_b.claim())
        .await
        .expect("B releases");
    assert_eq!(vacated, epoch(2));
    fx.admit("c1").await;
    assert_eq!(fx.inner.activations.load(Ordering::Acquire), 2);
    assert_eq!(fx.entities.held_scopes(), vec![fx.scope.clone()]);
    let regranted = fx.authority_grant().await;
    assert_eq!(regranted.claim().holder, fx.h_a);
    assert_eq!(regranted.claim().epoch, epoch(3));
}

#[tokio::test]
async fn enforce_ownership_drains_gracefully_when_the_lease_lapsed_without_a_successor() {
    let fx = ownership_fixture("lapse-unit");
    fx.admit("c0").await;
    let grant_a = fx.authority_grant().await;
    assert_eq!(grant_a.expires_at(), AuthorityTime(11));
    fx.advance(12);
    let enforcement = fx
        .entities
        .enforce_ownership(&fx.scope)
        .await
        .expect("observe");
    assert_eq!(
        enforcement,
        OwnershipEnforcement::Ended {
            activation: ActivationId::new(nz64(1)),
            reconcile: ReconcileOutcome::Evicted(grant_a),
            standing: ClaimStanding::Ended {
                authority: Err(FenceRefusal::Expired {
                    at: AuthorityTime(11)
                }),
                floor: Some(epoch(1)),
                pace: RetirementPace::Graceful,
            },
            retirement: Revocation::Begun,
        }
    );
    fx.retirements_reach(1).await;
    assert_eq!(
        *fx.inner.retirement_modes.lock(),
        vec![RetirementMode::Graceful]
    );
    assert_eq!(fx.entities.held_scopes(), Vec::<PlacementScope>::new());
}

#[tokio::test]
async fn renewing_tick_keeps_an_entity_live_for_three_lease_terms() {
    let fx = ownership_fixture("renewal-unit");
    fx.admit("c0").await;
    let first = fx.authority_grant().await;
    assert_eq!(first.expires_at(), AuthorityTime(11));
    for now in [9, 17, 25, 33] {
        fx.advance(now);
        let renewed = fx.entities.renew_ownership(&fx.scope).await.expect("renew");
        assert_eq!(renewed.claim(), first.claim());
        assert_eq!(renewed.expires_at(), AuthorityTime(now + 10));
        let enforcement = fx
            .entities
            .enforce_ownership(&fx.scope)
            .await
            .expect("observe");
        let OwnershipEnforcement::Live { admission, .. } = enforcement else {
            panic!("a renewed claim stays live at t={now}, got {enforcement:?}");
        };
        assert_eq!(admission, Ok(renewed));
    }
    assert_eq!(fx.inner.retirements.load(Ordering::Acquire), 0);

    let passivation = fx
        .entities
        .passivate(&EntityId::new(String::from(OWNED_ENTITY)));
    assert_eq!(passivation, Passivation::Begun);
    fx.retirements_reach(1).await;
    assert_eq!(fx.entities.held_scopes(), Vec::<PlacementScope>::new());
    fx.admit("c1").await;
    assert_eq!(fx.inner.activations.load(Ordering::Acquire), 2);
    let fresh = fx.authority_grant().await;
    assert_eq!(fresh.claim().holder, fx.h_a);
    assert_eq!(fresh.claim().epoch, epoch(2));
}

#[derive(Clone)]
enum RenewalAnswer {
    Uncertain,
    Grant(Box<PlacementGrant>),
}

struct RenewalDouble {
    answer: RenewalAnswer,
}

impl PlacementAuthorityPort for RenewalDouble {
    type Error = SyntheticError;

    fn acquire(
        &self,
        _request: GrantAcquisition,
    ) -> impl Future<Output = Result<PlacementGrant, PlacementPortError<Self::Error>>> + Send + '_
    {
        ready(Err(PlacementPortError::Uncertain(SyntheticError)))
    }

    fn renew(
        &self,
        _request: GrantRenewal,
    ) -> impl Future<Output = Result<PlacementGrant, PlacementPortError<Self::Error>>> + Send + '_
    {
        ready(match self.answer.clone() {
            RenewalAnswer::Uncertain => Err(PlacementPortError::Uncertain(SyntheticError)),
            RenewalAnswer::Grant(grant) => Ok(*grant),
        })
    }

    fn release<'a>(
        &'a self,
        _claim: &'a PlacementClaim,
    ) -> impl Future<Output = Result<OwnershipEpoch, PlacementPortError<Self::Error>>> + Send + 'a
    {
        ready(Err(PlacementPortError::Uncertain(SyntheticError)))
    }

    fn observe<'a>(
        &'a self,
        _scope: &'a PlacementScope,
    ) -> impl Future<Output = Result<PlacementRead, PlacementPortError<Self::Error>>> + Send + 'a
    {
        ready(Err(PlacementPortError::Uncertain(SyntheticError)))
    }
}

#[tokio::test]
async fn renew_through_extends_only_the_requested_claim() {
    let d = dep("renew-through-unit");
    let h_a = holder(NODE_A, "rt-a");
    let h_b = holder(NODE_B, "rt-b");
    let sc_a = scope(&d, "ent-a");
    let sc_b = scope(&d, "ent-b");
    let membership = StaticMembership::standard();
    for member in [&h_a, &h_b] {
        membership
            .set_member(d.clone(), member.clone(), MemberEligibility::Eligible)
            .expect("member");
    }
    let authority =
        InMemoryPlacementAuthority::new(membership, InMemoryPlacementConfig::standard())
            .with_initial_time(AuthorityTime(1));
    let table = ActiveGrantTable::standard(h_a.clone());

    let renewal = table.renew_through(&authority, &sc_a, nz64(10)).await;
    assert!(matches!(renewal, Err(GrantRenewalError::NoLocalGrant)));

    let grant_a = authority
        .acquire(sample_acquisition(
            sc_a.clone(),
            h_a.clone(),
            10,
            GrantAcquisitionMode::Acquire,
        ))
        .await
        .expect("acquire A");
    table.install_live(grant_a.clone()).expect("install A");
    let renewal = table.renew_through(&authority, &sc_a, nz64(10)).await;
    assert!(matches!(
        renewal,
        Err(GrantRenewalError::Port(PlacementPortError::Refused(
            OwnedPlacementRefusal::ExpiryNotExtended {
                current: AuthorityTime(11),
                proposed: AuthorityTime(11),
            }
        )))
    ));
    assert_eq!(table.live_grant(&sc_a), Some(grant_a.clone()));

    let uncertain = RenewalDouble {
        answer: RenewalAnswer::Uncertain,
    };
    let renewal = table.renew_through(&uncertain, &sc_a, nz64(10)).await;
    assert!(matches!(
        renewal,
        Err(GrantRenewalError::Port(PlacementPortError::Uncertain(
            SyntheticError
        )))
    ));
    assert_eq!(table.live_grant(&sc_a), Some(grant_a.clone()));

    let grant_b = make_grant(&sc_b, &h_a, 1, 11, 1);
    table.install_live(grant_b.clone()).expect("install B");
    let extended_b = make_grant(&sc_b, &h_a, 1, 50, 1);
    let cross_scope = RenewalDouble {
        answer: RenewalAnswer::Grant(Box::new(extended_b.clone())),
    };
    let mismatch = table.renew_through(&cross_scope, &sc_a, nz64(10)).await;
    assert!(matches!(
        mismatch,
        Err(GrantRenewalError::ClaimMismatch { ref requested, ref renewed })
            if **requested == *grant_a.claim() && **renewed == extended_b
    ));
    assert_eq!(table.live_grant(&sc_b), Some(grant_b));

    let not_extending = RenewalDouble {
        answer: RenewalAnswer::Grant(Box::new(grant_a.clone())),
    };
    let refused = table.renew_through(&not_extending, &sc_a, nz64(10)).await;
    assert!(matches!(
        refused,
        Err(GrantRenewalError::ActiveGrant {
            error: ActiveGrantError::InvalidRenewal,
            ref renewed,
        }) if **renewed == grant_a
    ));

    let grant_b_successor = authority
        .acquire(sample_acquisition(
            sc_a.clone(),
            h_b,
            10,
            GrantAcquisitionMode::Supersede {
                expected: grant_a.claim().clone(),
            },
        ))
        .await
        .expect("B supersedes A");
    assert_eq!(grant_b_successor.claim().epoch, epoch(2));
    authority
        .advance_clock(AuthorityTime(5))
        .expect("advance authority clock");
    let renewal = table.renew_through(&authority, &sc_a, nz64(10)).await;
    assert!(matches!(
        renewal,
        Err(GrantRenewalError::Port(PlacementPortError::Fence(
            FenceRefusal::Epoch(_)
        )))
    ));
    assert_eq!(table.live_grant(&sc_a), Some(grant_a));
}
