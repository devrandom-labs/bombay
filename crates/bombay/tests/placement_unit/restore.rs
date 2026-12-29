//! `FAIL-09` / `C-09`: the stale restore readiness gate and the restored scope floor.

use core::convert::Infallible;
use core::future::{Future, ready};

use bombay::placement::{
    ActiveGrantConfig, ActiveGrantError, ActiveGrantTable, ReconcileOutcome, verify_restore,
};
#[cfg(feature = "conformance")]
use bombay::placement::{InMemoryPlacementAuthority, InMemoryPlacementConfig, StaticMembership};
#[cfg(feature = "conformance")]
use bombay::ports::placement::{
    GrantAcquisition, GrantAcquisitionMode, GrantRenewal, MemberEligibility, OwnershipEpoch,
    PlacementAuthorityPort, PlacementClaim, PlacementGrant, PlacementPortError, PlacementRead,
};
use bombay::ports::placement::{
    IssuerAuthority, ManifestId, ManifestIdError, OwnedCredentialHead, OwnedCredentialScope,
    OwnedExternalHistory, OwnedRestoreCredential, OwnedRestoreHead, OwnedRestoreSnapshot,
    OwnedRestoreStream, OwnedStreamScope, Ownership, PlacementScope, PrincipalAid,
    RestoreGateError, RestoreReadiness, RestoreRefusal, RetainedRestore, RetainedRestoreAuthority,
    StreamHead, StreamVersion,
};
#[cfg(feature = "conformance")]
use bombay::testing::conformance::placement::{
    FaultyPlacementAuthority, PlacementFaultError, PlacementFaultMode, ReferenceRetainedAuthority,
};

#[cfg(feature = "conformance")]
use super::{AuthorityTime, sample_acquisition};
use super::{CONTROLLER, NODE_A, NODE_B, dep, epoch, holder, make_grant, nzu, read_of, scope};

const MANIFEST: &str = "manifest-2026-12-15";

/// Retained authority that answers one fixed set of marks.
struct RetainedMarks(RetainedRestore);

impl RetainedRestoreAuthority for RetainedMarks {
    type Error = Infallible;

    fn retained<'a>(
        &'a self,
        _snapshot: &'a OwnedRestoreSnapshot,
    ) -> impl Future<Output = Result<RetainedRestore, Self::Error>> + Send + 'a {
        ready(Ok(self.0.clone()))
    }
}

fn manifest(id: &str) -> ManifestId {
    ManifestId::new(id).expect("manifest id")
}

fn credential_scope(node: &str) -> OwnedCredentialScope {
    let issuer: PrincipalAid = CONTROLLER.parse().expect("issuer");
    OwnedCredentialScope {
        deployment: dep("restore-unit"),
        node: node.parse().expect("node aid"),
        issuer,
    }
}

fn durable_stream(entity: &[u8], at_epoch: u64, version: u64) -> OwnedRestoreStream {
    OwnedRestoreStream::Durable {
        key: OwnedStreamScope::new("restore-unit", "ledger", entity),
        head: StreamHead::new(Some(epoch(at_epoch)), StreamVersion::new(version)),
    }
}

fn restored_scope() -> PlacementScope {
    scope(&dep("restore-unit"), "restored")
}

/// A backup of `restored` on node A at placement epoch 3, stream epoch 3 version 7, credential revision 4.
fn backup() -> OwnedRestoreSnapshot {
    OwnedRestoreSnapshot {
        manifest: manifest(MANIFEST),
        scope: restored_scope(),
        node: NODE_A.parse().expect("node aid"),
        last_issued: Some(epoch(3)),
        stream: durable_stream(b"restored", 3, 7),
        credential: OwnedRestoreCredential {
            scope: credential_scope(NODE_A),
            revision: 4,
        },
    }
}

/// Retained marks that match [`backup`] exactly.
fn current() -> OwnedRestoreHead {
    OwnedRestoreHead {
        scope: restored_scope(),
        node: NODE_A.parse().expect("node aid"),
        last_issued: Some(epoch(3)),
        stream: durable_stream(b"restored", 3, 7),
        credential: OwnedCredentialHead {
            scope: credential_scope(NODE_A),
            authority: IssuerAuthority::Active { revision: 4 },
        },
        history: OwnedExternalHistory::Reconciled {
            manifest: manifest(MANIFEST),
        },
    }
}

async fn verify_against(
    snapshot: &OwnedRestoreSnapshot,
    retained: RetainedRestore,
) -> Result<RestoreReadiness, RestoreGateError<Infallible>> {
    verify_restore(&RetainedMarks(retained), snapshot).await
}

async fn refusal_of(snapshot: &OwnedRestoreSnapshot, head: OwnedRestoreHead) -> RestoreRefusal {
    match verify_against(snapshot, RetainedRestore::Current(Box::new(head))).await {
        Err(RestoreGateError::Refused(refusal)) => refusal,
        other => panic!("expected a restore refusal, got {other:?}"),
    }
}

async fn readiness_of(snapshot: &OwnedRestoreSnapshot) -> RestoreReadiness {
    verify_against(snapshot, RetainedRestore::Current(Box::new(current())))
        .await
        .expect("matching marks are ready")
}

#[tokio::test]
async fn restore_refuses_unavailable_retained_authority() {
    let verdict = verify_against(&backup(), RetainedRestore::Unavailable).await;
    let Err(RestoreGateError::Refused(refusal)) = verdict else {
        panic!("expected a refusal, got {verdict:?}");
    };
    assert_eq!(refusal, RestoreRefusal::Unavailable);
}

#[tokio::test]
async fn restore_refuses_a_backup_bound_to_another_node_or_scope() {
    let mut head = current();
    head.node = NODE_B.parse().expect("node aid");
    assert_eq!(
        refusal_of(&backup(), head).await,
        RestoreRefusal::WrongScope
    );

    let mut head = current();
    head.scope = scope(&dep("restore-unit"), "elsewhere");
    assert_eq!(
        refusal_of(&backup(), head).await,
        RestoreRefusal::WrongScope
    );
}

#[tokio::test]
async fn restore_refuses_a_backup_behind_the_last_issued_placement_epoch() {
    let mut head = current();
    head.last_issued = Some(epoch(4));
    assert_eq!(
        refusal_of(&backup(), head).await,
        RestoreRefusal::PlacementEpoch {
            restored: Some(epoch(3)),
            current: Some(epoch(4)),
        }
    );
}

#[tokio::test]
async fn restore_refuses_a_durable_backup_of_a_volatile_scope() {
    let mut head = current();
    head.stream = OwnedRestoreStream::Volatile;
    assert_eq!(
        refusal_of(&backup(), head).await,
        RestoreRefusal::WrongStreamKind
    );
}

#[tokio::test]
async fn restore_refuses_a_backup_of_another_stream() {
    let mut head = current();
    head.stream = durable_stream(b"elsewhere", 3, 7);
    assert_eq!(
        refusal_of(&backup(), head).await,
        RestoreRefusal::WrongStreamKey
    );
}

#[tokio::test]
async fn restore_refuses_a_backup_behind_the_stream_epoch() {
    let mut head = current();
    head.stream = durable_stream(b"restored", 4, 7);
    assert_eq!(
        refusal_of(&backup(), head).await,
        RestoreRefusal::StreamEpoch {
            restored: Some(epoch(3)),
            current: Some(epoch(4)),
        }
    );
}

#[tokio::test]
async fn restore_refuses_a_backup_behind_the_stream_version() {
    let mut head = current();
    head.stream = durable_stream(b"restored", 3, 8);
    assert_eq!(
        refusal_of(&backup(), head).await,
        RestoreRefusal::StreamVersion {
            restored: StreamVersion::new(7),
            current: StreamVersion::new(8),
        }
    );
}

#[tokio::test]
async fn restore_refuses_a_credential_scoped_elsewhere() {
    let mut head = current();
    head.credential.scope = credential_scope(NODE_B);
    assert_eq!(
        refusal_of(&backup(), head).await,
        RestoreRefusal::WrongCredentialScope
    );

    let mut snapshot = backup();
    snapshot.credential.scope.deployment = dep("other-deployment");
    let mut head = current();
    head.credential.scope.deployment = dep("other-deployment");
    assert_eq!(
        refusal_of(&snapshot, head).await,
        RestoreRefusal::WrongCredentialScope
    );

    let mut snapshot = backup();
    snapshot.credential.scope = credential_scope(NODE_B);
    let mut head = current();
    head.credential.scope = credential_scope(NODE_B);
    assert_eq!(
        refusal_of(&snapshot, head).await,
        RestoreRefusal::WrongCredentialScope
    );
}

#[tokio::test]
async fn restore_refuses_a_revoked_credential() {
    let mut head = current();
    head.credential.authority = IssuerAuthority::Revoked;
    assert_eq!(
        refusal_of(&backup(), head).await,
        RestoreRefusal::CredentialRevoked
    );
}

#[tokio::test]
async fn restore_refuses_a_rotated_credential() {
    let mut head = current();
    head.credential.authority = IssuerAuthority::Active { revision: 5 };
    assert_eq!(
        refusal_of(&backup(), head).await,
        RestoreRefusal::CredentialRevision {
            offered: 4,
            current: 5,
        }
    );
}

#[tokio::test]
async fn restore_refuses_history_reconciled_against_another_manifest() {
    let mut head = current();
    head.history = OwnedExternalHistory::Reconciled {
        manifest: manifest("manifest-older"),
    };
    assert_eq!(
        refusal_of(&backup(), head).await,
        RestoreRefusal::WrongHistorySnapshot
    );
}

#[tokio::test]
async fn restore_refuses_an_acknowledged_loss() {
    let mut head = current();
    head.history = OwnedExternalHistory::AcknowledgedLoss {
        manifest: manifest(MANIFEST),
    };
    assert_eq!(
        refusal_of(&backup(), head).await,
        RestoreRefusal::AcknowledgedLoss
    );
}

#[tokio::test]
async fn restore_refuses_unresolved_external_history() {
    let mut head = current();
    head.history = OwnedExternalHistory::Unresolved;
    assert_eq!(
        refusal_of(&backup(), head).await,
        RestoreRefusal::UnresolvedHistory
    );
}

#[tokio::test]
async fn restore_refuses_stale_state_behind_a_fresh_credential() {
    let mut snapshot = backup();
    snapshot.credential.revision = 5;
    let mut head = current();
    head.credential.authority = IssuerAuthority::Active { revision: 5 };
    head.stream = durable_stream(b"restored", 3, 9);
    assert_eq!(
        refusal_of(&snapshot, head).await,
        RestoreRefusal::StreamVersion {
            restored: StreamVersion::new(7),
            current: StreamVersion::new(9),
        }
    );
}

#[tokio::test]
async fn reconciled_matching_marks_bind_readiness_to_the_backup() {
    let readiness = readiness_of(&backup()).await;
    assert_eq!(readiness.manifest(), &manifest(MANIFEST));
    assert_eq!(readiness.scope(), &restored_scope());
    assert_eq!(readiness.node(), &NODE_A.parse().expect("node aid"));
    assert_eq!(readiness.last_issued(), Some(epoch(3)));
}

#[test]
fn manifest_id_accepts_one_to_256_bytes() {
    assert_eq!(ManifestId::new(""), Err(ManifestIdError::Empty));
    assert_eq!(manifest("m").as_str(), "m");
    let longest = "m".repeat(ManifestId::MAX_BYTES);
    assert_eq!(manifest(&longest).as_str(), longest);
    assert_eq!(
        ManifestId::new("m".repeat(257)),
        Err(ManifestIdError::TooLong { len: 257, max: 256 })
    );
}

#[tokio::test]
async fn seeded_floor_fences_every_grant_at_or_below_the_last_issued_epoch() {
    let readiness = readiness_of(&backup()).await;
    let local = holder(NODE_A, "restored-session");
    let table = ActiveGrantTable::standard(local.clone());

    table
        .seed_restored(&readiness)
        .expect("seed restored floor");
    assert_eq!(table.scope_high_water(&restored_scope()), Some(epoch(3)));
    assert_eq!(table.high_water_epoch(), Some(epoch(3)));

    for stale in [1, 3] {
        let reinstall = table.install_live(make_grant(&restored_scope(), &local, stale, 50, 1));
        assert_eq!(
            reinstall,
            Err(ActiveGrantError::StaleEpoch {
                observed: epoch(stale),
                high_water: epoch(3),
            })
        );
    }
    let renewal = table.renew_live(make_grant(&restored_scope(), &local, 3, 60, 1));
    assert_eq!(renewal, Err(ActiveGrantError::InvalidRenewal));
    let slot = table
        .reserve_scope(restored_scope())
        .expect("reserve the restored scope");
    let promotion = slot.promote_live(make_grant(&restored_scope(), &local, 3, 50, 1));
    let refusal = promotion
        .expect_err("a pre-backup grant must not promote")
        .release_reservation();
    assert_eq!(
        refusal,
        ActiveGrantError::StaleEpoch {
            observed: epoch(3),
            high_water: epoch(3),
        }
    );
    table
        .install_live(make_grant(&restored_scope(), &local, 4, 50, 1))
        .expect("the next epoch installs");
}

#[tokio::test]
async fn seeding_refuses_a_foreign_node_and_an_occupied_scope() {
    let readiness = readiness_of(&backup()).await;

    let foreign = ActiveGrantTable::standard(holder(NODE_B, "b-session"));
    let seeded = foreign.seed_restored(&readiness);
    assert_eq!(seeded, Err(ActiveGrantError::WrongHolder));
    assert_eq!(foreign.scope_high_water(&restored_scope()), None);

    let local = holder(NODE_A, "a-session");
    let occupied = ActiveGrantTable::standard(local.clone());
    occupied
        .install_live(make_grant(&restored_scope(), &local, 4, 50, 1))
        .expect("live grant");
    let seeded = occupied.seed_restored(&readiness);
    assert_eq!(seeded, Err(ActiveGrantError::AlreadyPresent));
    assert_eq!(occupied.scope_high_water(&restored_scope()), Some(epoch(4)));
}

#[tokio::test]
async fn seeding_a_never_issued_scope_records_nothing() {
    let mut snapshot = backup();
    snapshot.last_issued = None;
    let mut head = current();
    head.last_issued = None;
    let readiness = verify_against(&snapshot, RetainedRestore::Current(Box::new(head)))
        .await
        .expect("never-issued scope is ready");
    let table = ActiveGrantTable::standard(holder(NODE_A, "a-session"));

    table.seed_restored(&readiness).expect("validated no-op");
    assert_eq!(table.scope_high_water(&restored_scope()), None);
    assert_eq!(table.high_water_epoch(), None);
}

#[tokio::test]
async fn seeding_refuses_when_every_floor_belongs_to_a_live_scope() {
    let readiness = readiness_of(&backup()).await;
    let local = holder(NODE_A, "a-session");
    let table = ActiveGrantTable::new(
        local.clone(),
        ActiveGrantConfig::standard().with_max_active_grants(nzu(1)),
    );
    let other = scope(&dep("restore-unit"), "other");
    table
        .install_live(make_grant(&other, &local, 1, 50, 1))
        .expect("live grant");

    let seeded = table.seed_restored(&readiness);
    assert_eq!(seeded, Err(ActiveGrantError::CapacityExhausted));
    assert_eq!(table.scope_high_water(&restored_scope()), None);
    assert_eq!(table.high_water_epoch(), Some(epoch(1)));
}

#[tokio::test]
async fn seeding_refuses_when_an_acquiring_slot_fills_the_table() {
    let readiness = readiness_of(&backup()).await;
    let table = ActiveGrantTable::new(
        holder(NODE_A, "a-session"),
        ActiveGrantConfig::standard().with_max_active_grants(nzu(1)),
    );
    let _acquiring = table
        .reserve_scope(scope(&dep("restore-unit"), "other"))
        .expect("reserve another scope");

    let seeded = table.seed_restored(&readiness);
    assert_eq!(seeded, Err(ActiveGrantError::CapacityExhausted));
    assert_eq!(table.scope_high_water(&restored_scope()), None);
    assert_eq!(table.high_water_epoch(), None);
}

/// A restored floor holds a slot, so an unrelated grant is refused instead of losing its floor.
#[tokio::test]
async fn a_restored_floor_holds_a_slot_against_unrelated_grants() {
    let local = holder(NODE_A, "a-session");
    let table = ActiveGrantTable::new(
        local.clone(),
        ActiveGrantConfig::standard().with_max_active_grants(nzu(1)),
    );
    table
        .seed_restored(&readiness_of(&backup()).await)
        .expect("seed restored floor");
    let other = scope(&dep("restore-unit"), "other");

    let installed = table.install_live(make_grant(&other, &local, 5, 50, 1));
    assert_eq!(installed, Err(ActiveGrantError::CapacityExhausted));
    let reserved = table.reserve_scope(other.clone()).map(drop);
    assert_eq!(reserved, Err(ActiveGrantError::CapacityExhausted));
    assert_eq!(table.scope_high_water(&other), None);

    table
        .install_live(make_grant(&restored_scope(), &local, 4, 50, 1))
        .expect("the restored scope itself activates at the next epoch");
}

async fn readiness_for(restored: &PlacementScope) -> RestoreReadiness {
    let mut snapshot = backup();
    snapshot.scope = restored.clone();
    let mut head = current();
    head.scope = restored.clone();
    verify_against(&snapshot, RetainedRestore::Current(Box::new(head)))
        .await
        .expect("matching marks are ready")
}

/// An acquiring restored scope counts once, as an entry; once released it counts as a floor again.
#[tokio::test]
async fn occupancy_sums_entries_and_restored_floors_without_an_entry() {
    let local = holder(NODE_A, "a-session");
    let table = ActiveGrantTable::new(
        local.clone(),
        ActiveGrantConfig::standard().with_max_active_grants(nzu(2)),
    );
    table
        .seed_restored(&readiness_of(&backup()).await)
        .expect("seed restored floor");
    let acquiring = table
        .reserve_scope(restored_scope())
        .expect("reserve the restored scope");

    let second = scope(&dep("restore-unit"), "second");
    let installed = table.install_live(make_grant(&second, &local, 1, 50, 1));
    assert_eq!(installed, Ok(()));

    drop(acquiring);
    let third = scope(&dep("restore-unit"), "third");
    let installed = table.install_live(make_grant(&third, &local, 1, 50, 1));
    assert_eq!(installed, Err(ActiveGrantError::CapacityExhausted));
}

/// Each restored scope takes one pinning path alone, so no later call can re-pin it by accident.
#[tokio::test]
async fn restored_floors_survive_eviction_by_unrelated_scopes() {
    let local = holder(NODE_A, "a-session");
    let table = ActiveGrantTable::new(
        local.clone(),
        ActiveGrantConfig::standard().with_max_active_grants(nzu(4)),
    );
    let earlier = make_grant(&restored_scope(), &local, 1, 50, 1);
    table.install_live(earlier.clone()).expect("earlier grant");
    let removed = table.remove_claim(earlier.claim());
    assert_eq!(removed, Some(earlier));
    table
        .seed_restored(&readiness_of(&backup()).await)
        .expect("seed over an inactive watermark");

    let fresh = scope(&dep("restore-unit"), "fresh");
    table
        .seed_restored(&readiness_for(&fresh).await)
        .expect("seed a fresh scope");

    let reserved = scope(&dep("restore-unit"), "reserved");
    table
        .seed_restored(&readiness_for(&reserved).await)
        .expect("seed a scope that is then reserved");
    let outcome = table.reconcile_read(
        &reserved,
        &read_of(&reserved, Ownership::Vacant(epoch(3)), 2),
    );
    assert_eq!(outcome, ReconcileOutcome::Unchanged);
    drop(
        table
            .reserve_scope(reserved.clone())
            .expect("reserve a restored scope"),
    );

    for name in ["churn-1", "churn-2", "churn-3", "churn-4"] {
        let churn = make_grant(&scope(&dep("restore-unit"), name), &local, 9, 50, 1);
        table.install_live(churn.clone()).expect("unrelated grant");
        let removed = table.remove_claim(churn.claim());
        assert_eq!(removed, Some(churn));
    }

    for restored in [restored_scope(), fresh, reserved] {
        assert_eq!(table.scope_high_water(&restored), Some(epoch(3)));
        let reinstall = table.install_live(make_grant(&restored, &local, 3, 50, 1));
        assert_eq!(
            reinstall,
            Err(ActiveGrantError::StaleEpoch {
                observed: epoch(3),
                high_water: epoch(3),
            })
        );
    }
}

#[tokio::test]
async fn a_restored_floor_turns_ordinary_once_a_higher_epoch_merges_over_it() {
    let local = holder(NODE_A, "a-session");
    let table = ActiveGrantTable::new(
        local.clone(),
        ActiveGrantConfig::standard().with_max_active_grants(nzu(2)),
    );
    table
        .seed_restored(&readiness_of(&backup()).await)
        .expect("seed restored floor");
    let outcome = table.reconcile_read(
        &restored_scope(),
        &read_of(&restored_scope(), Ownership::Vacant(epoch(5)), 2),
    );
    assert_eq!(outcome, ReconcileOutcome::Unchanged);
    assert_eq!(table.scope_high_water(&restored_scope()), Some(epoch(5)));

    for name in ["churn-1", "churn-2"] {
        let churn = make_grant(&scope(&dep("restore-unit"), name), &local, 9, 50, 1);
        table.install_live(churn.clone()).expect("unrelated grant");
        let removed = table.remove_claim(churn.claim());
        assert_eq!(removed, Some(churn));
    }
    assert_eq!(table.scope_high_water(&restored_scope()), None);
}

#[cfg(feature = "conformance")]
fn reference(
    placement: InMemoryPlacementAuthority,
    history: OwnedExternalHistory,
) -> ReferenceRetainedAuthority {
    let head = current();
    ReferenceRetainedAuthority::new(placement, head.node, head.stream, head.credential, history)
}

/// `C-09`: a restored host re-reads retained authority, refuses a stale backup and unresolved
/// effects, and fences a renewed copy of the pre-backup grant once a matching backup is ready.
#[cfg(feature = "conformance")]
#[tokio::test]
async fn c09_a_restored_host_fences_the_pre_backup_grant() {
    let d = dep("restore-unit");
    let local = holder(NODE_A, "restored-session");
    let membership = StaticMembership::standard();
    membership
        .set_member(d.clone(), local.clone(), MemberEligibility::Eligible)
        .expect("member");
    let placement =
        InMemoryPlacementAuthority::new(membership, InMemoryPlacementConfig::standard())
            .with_initial_time(AuthorityTime(1));
    let reconciled = reference(
        placement.clone(),
        OwnedExternalHistory::Reconciled {
            manifest: manifest(MANIFEST),
        },
    );

    let pre_backup = placement
        .acquire(sample_acquisition(
            restored_scope(),
            local.clone(),
            10,
            GrantAcquisitionMode::Acquire,
        ))
        .await
        .expect("pre-backup grant");
    let mut snapshot = backup();
    snapshot.last_issued = Some(pre_backup.claim().epoch);
    let released = placement
        .release(pre_backup.claim())
        .await
        .expect("release before restore");
    assert_eq!(released, epoch(1));

    let unresolved = reference(placement.clone(), OwnedExternalHistory::Unresolved);
    let verdict = verify_restore(&unresolved, &snapshot).await;
    assert!(
        matches!(
            verdict,
            Err(RestoreGateError::Refused(RestoreRefusal::UnresolvedHistory))
        ),
        "{verdict:?}"
    );

    let readiness = verify_restore(&reconciled, &snapshot)
        .await
        .expect("matching backup is ready");
    assert_eq!(readiness.last_issued(), Some(epoch(1)));
    let table = ActiveGrantTable::standard(local.clone());
    table
        .seed_restored(&readiness)
        .expect("seed restored floor");

    let renewed_pre_backup = make_grant(&restored_scope(), &local, 1, 50, 2);
    let reinstall = table.install_live(renewed_pre_backup);
    assert_eq!(
        reinstall,
        Err(ActiveGrantError::StaleEpoch {
            observed: epoch(1),
            high_water: epoch(1),
        })
    );
    let fresh = placement
        .acquire(sample_acquisition(
            restored_scope(),
            local,
            10,
            GrantAcquisitionMode::Acquire,
        ))
        .await
        .expect("fresh grant");
    assert_eq!(fresh.claim().epoch, epoch(2));
    table.install_live(fresh).expect("fresh grant installs");

    let verdict = verify_restore(&reconciled, &snapshot).await;
    assert!(
        matches!(
            verdict,
            Err(RestoreGateError::Refused(RestoreRefusal::PlacementEpoch {
                restored: Some(restored),
                current: Some(current),
            })) if restored == epoch(1) && current == epoch(2)
        ),
        "{verdict:?}"
    );
}

#[cfg(feature = "conformance")]
#[tokio::test]
async fn reference_binds_the_restore_to_its_retained_node() {
    let head = current();
    let retained = ReferenceRetainedAuthority::new(
        InMemoryPlacementAuthority::standard(StaticMembership::standard()),
        NODE_B.parse().expect("node aid"),
        head.stream,
        head.credential,
        head.history,
    );
    let mut snapshot = backup();
    snapshot.last_issued = None;
    let verdict = verify_restore(&retained, &snapshot).await;
    assert!(
        matches!(
            verdict,
            Err(RestoreGateError::Refused(RestoreRefusal::WrongScope))
        ),
        "{verdict:?}"
    );
}

#[cfg(feature = "conformance")]
#[tokio::test]
async fn reference_reads_an_unassigned_scope_as_never_issued() {
    let placement = InMemoryPlacementAuthority::standard(StaticMembership::standard());
    let mut snapshot = backup();
    snapshot.last_issued = None;
    let readiness = verify_restore(
        &reference(
            placement,
            OwnedExternalHistory::Reconciled {
                manifest: manifest(MANIFEST),
            },
        ),
        &snapshot,
    )
    .await
    .expect("never-issued scope is ready");
    assert_eq!(readiness.last_issued(), None);
}

#[cfg(feature = "conformance")]
#[tokio::test]
async fn a_failed_placement_read_surfaces_as_retained_unavailability() {
    let faulty = FaultyPlacementAuthority::new(InMemoryPlacementAuthority::standard(
        StaticMembership::standard(),
    ));
    faulty.set_mode(PlacementFaultMode::Unavailable);
    let head = current();
    let retained = ReferenceRetainedAuthority::new(
        faulty,
        head.node,
        head.stream,
        head.credential,
        head.history,
    );
    let verdict = verify_restore(&retained, &backup()).await;
    assert!(
        matches!(
            verdict,
            Err(RestoreGateError::Retained(PlacementPortError::Unavailable(
                PlacementFaultError::InjectedUnavailable
            )))
        ),
        "{verdict:?}"
    );
}

/// Placement authority that answers every read with one fixed [`PlacementRead`].
#[cfg(feature = "conformance")]
struct FixedRead(PlacementRead);

#[cfg(feature = "conformance")]
impl PlacementAuthorityPort for FixedRead {
    type Error = Infallible;

    fn acquire(
        &self,
        _request: GrantAcquisition,
    ) -> impl Future<Output = Result<PlacementGrant, PlacementPortError<Self::Error>>> + Send + '_
    {
        ready(Err(PlacementPortError::CapacityExhausted))
    }

    fn renew(
        &self,
        _request: GrantRenewal,
    ) -> impl Future<Output = Result<PlacementGrant, PlacementPortError<Self::Error>>> + Send + '_
    {
        ready(Err(PlacementPortError::CapacityExhausted))
    }

    fn release<'a>(
        &'a self,
        _claim: &'a PlacementClaim,
    ) -> impl Future<Output = Result<OwnershipEpoch, PlacementPortError<Self::Error>>> + Send + 'a
    {
        ready(Err(PlacementPortError::CapacityExhausted))
    }

    fn observe<'a>(
        &'a self,
        _scope: &'a PlacementScope,
    ) -> impl Future<Output = Result<PlacementRead, PlacementPortError<Self::Error>>> + Send + 'a
    {
        ready(Ok(self.0.clone()))
    }
}

#[cfg(feature = "conformance")]
#[tokio::test]
async fn a_read_without_a_row_is_unavailable_retained_authority() {
    let verdict = verify_restore(&fixed(PlacementRead::unavailable()), &backup()).await;
    assert!(
        matches!(
            verdict,
            Err(RestoreGateError::Refused(RestoreRefusal::Unavailable))
        ),
        "{verdict:?}"
    );
}

#[cfg(feature = "conformance")]
#[tokio::test]
async fn reference_binds_the_restore_to_the_observed_scope() {
    let elsewhere = scope(&dep("restore-unit"), "elsewhere");
    let read = read_of(&elsewhere, Ownership::Vacant(epoch(3)), 2);
    let verdict = verify_restore(&fixed(read), &backup()).await;
    assert!(
        matches!(
            verdict,
            Err(RestoreGateError::Refused(RestoreRefusal::WrongScope))
        ),
        "{verdict:?}"
    );
}

#[cfg(feature = "conformance")]
fn fixed(read: PlacementRead) -> ReferenceRetainedAuthority<FixedRead> {
    let head = current();
    ReferenceRetainedAuthority::new(
        FixedRead(read),
        head.node,
        head.stream,
        head.credential,
        head.history,
    )
}
