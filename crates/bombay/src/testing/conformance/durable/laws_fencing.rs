//! Fencing, recovery-survival, and read-your-writes durable conformance laws:
//! `DUR-13`, `PLACE-07`, `DUR-17`, and `DUR-18`.

use core::num::NonZeroU32;
use core::pin::pin;
use std::sync::Arc;

use futures_util::TryStreamExt;
use mnesis::Version;
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandLookup, GuardedCommit, GuardedWrite,
    PolicyInbox,
};
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::{
    AppendError, JsonCodec, PersistedEnvelope, RawEventStore, Repository, Store, StreamKey,
};
use tokio::runtime::Handle as TokioHandle;
use tokio::sync::mpsc;

use crate::address::ApplicationAddresses;
use crate::application::MailboxCapacity;
use crate::durable::mnesis_port::Mnesis;
use crate::durable::placement::Holder;
use crate::durable::{
    Accepted, AssignedKeys, AuthorityError, CommandOffer, Decision, EntityError, EntityRef,
    Handled, HostingEpoch, OrdinaryCommandId, Recorded, Resolution, StoreConfig, ledger,
};
use crate::entity::durable::DurableEntity;
use crate::entity::{
    DirectoryConfig, EntityCapacity, EntityHost, EntityId, HostIdentity, InstalledEntityFamily,
};
use crate::topology::AppSpaces;

use super::laws_core::{
    ResolutionLabel, command_lookup_label, guarded_commit_label, map_entity_error,
    map_fault_entity_error, read_stream_envelopes, version_two,
};
use super::model::{
    AccountState, CommitFaultController, CommitFaultMode, CommitFaultStore,
    ConformancePlacementAuthority, Credit, FailingSnapshotStore, LedgerAccount, NoOpCommand,
    SnapshotFault, conformance_holder, conformance_namespace, extract_commit_fault_error,
};
use super::{
    DurableConformanceFailure, DurableInstance, LawResult, check_invariant, check_outcome_eq,
    invariant_violated, setup_failure, store_failure, unexpected_outcome, with_app,
    with_commit_fault_apps, with_two_apps,
};

// =============================================================================
// DUR-13: Storage-Level Monotonic HostingEpoch Writer Fencing
// =============================================================================

struct Dur13FencedContext {
    stream: StreamKey,
    stale_cmd_id: OrdinaryCommandId,
    epoch_a: HostingEpoch,
    epoch_b: HostingEpoch,
}

const DUR13_STALE_PAYLOAD: &[u8] = b"dur-13-stale-write";

pub(super) async fn verify_dur13<Instance: DurableInstance>(
    instance: &Instance,
) -> LawResult<Instance> {
    with_two_apps(instance, async |app_a, app_b, store| {
        let write_id = String::from("dur-13-write");
        let entity_a = app_a.entity::<LedgerAccount, _>(write_id.clone());
        let entity_b = app_b.entity::<LedgerAccount, _>(write_id.clone());
        let fenced =
            dur13_fence_mutating_writer::<Instance>(&entity_a, &entity_b, &write_id).await?;

        let noop_id = String::from("dur-13-noop");
        let noop_writer_a = app_a.entity::<LedgerAccount, _>(noop_id.clone());
        let noop_writer_b = app_b.entity::<LedgerAccount, _>(noop_id);
        dur13_fence_noop_writer::<Instance>(&noop_writer_a, &noop_writer_b).await?;

        dur13_verify_storage_probes::<Instance>(store, &entity_b, &fenced).await
    })
    .await
}

async fn dur13_fence_mutating_writer<Instance: DurableInstance>(
    entity_a: &EntityRef<LedgerAccount, Instance::Backend>,
    entity_b: &EntityRef<LedgerAccount, Instance::Backend>,
    write_id: &str,
) -> LawResult<Instance, Dur13FencedContext> {
    let _ = entity_a
        .handle(Credit(10))
        .await
        .map_err(|err| map_entity_error("DUR-13 host A Credit(10)", err))?;
    let epoch_a = entity_a
        .hosting_epoch()
        .await
        .map_err(|err| map_entity_error("DUR-13 epoch_a", err))?
        .ok_or_else(|| invariant_violated("DUR-13 host A missing epoch"))?;

    let _ = entity_b
        .handle(Credit(20))
        .await
        .map_err(|err| map_entity_error("DUR-13 host B Credit(20)", err))?;
    let epoch_b = entity_b
        .hosting_epoch()
        .await
        .map_err(|err| map_entity_error("DUR-13 epoch_b", err))?
        .ok_or_else(|| invariant_violated("DUR-13 host B missing epoch"))?;
    check_invariant(epoch_b > epoch_a, || {
        format!("DUR-13 takeover epoch did not advance: {epoch_b:?} <= {epoch_a:?}")
    })?;

    let stale_cmd_id = entity_a
        .issue_command_id()
        .await
        .map_err(|err| map_entity_error("DUR-13 issue stale cmd id", err))?;
    let stale_write = entity_a
        .handle_with_id(stale_cmd_id, DUR13_STALE_PAYLOAD, Credit(30))
        .await;
    assert_stale_authority(stale_write, epoch_a, epoch_b)?;

    Ok(Dur13FencedContext {
        stream: StreamKey::from_slice(write_id.as_bytes()),
        stale_cmd_id,
        epoch_a,
        epoch_b,
    })
}

async fn dur13_fence_noop_writer<Instance: DurableInstance>(
    noop_writer_a: &EntityRef<LedgerAccount, Instance::Backend>,
    noop_writer_b: &EntityRef<LedgerAccount, Instance::Backend>,
) -> LawResult<Instance> {
    let _ = noop_writer_a
        .handle(Credit(10))
        .await
        .map_err(|err| map_entity_error("DUR-13 noop host A Credit(10)", err))?;
    let noop_epoch_a = noop_writer_a
        .hosting_epoch()
        .await
        .map_err(|err| map_entity_error("DUR-13 noop_epoch_a", err))?
        .ok_or_else(|| invariant_violated("DUR-13 noop host A missing epoch"))?;
    let _ = noop_writer_b
        .handle(Credit(20))
        .await
        .map_err(|err| map_entity_error("DUR-13 noop host B Credit(20)", err))?;
    let noop_epoch_b = noop_writer_b
        .hosting_epoch()
        .await
        .map_err(|err| map_entity_error("DUR-13 noop_epoch_b", err))?
        .ok_or_else(|| invariant_violated("DUR-13 noop host B missing epoch"))?;
    check_invariant(noop_epoch_b > noop_epoch_a, || {
        format!("DUR-13 second entity epoch did not advance: {noop_epoch_b:?} <= {noop_epoch_a:?}")
    })?;
    let stale_noop = noop_writer_a.handle(NoOpCommand).await;
    assert_stale_authority(stale_noop, noop_epoch_a, noop_epoch_b)
}

async fn dur13_verify_storage_probes<Instance: DurableInstance>(
    store: &Store<Instance::Backend>,
    entity_b: &EntityRef<LedgerAccount, Instance::Backend>,
    fenced: &Dur13FencedContext,
) -> LawResult<Instance> {
    let expected_mismatch = AuthorityChange::Mismatch {
        current: Some(fenced.epoch_b.get()),
    };
    let cas_none = store
        .raw()
        .transfer_authority(&fenced.stream, None)
        .await
        .map_err(store_failure)?;
    check_outcome_eq(
        &cas_none,
        &expected_mismatch,
        "AuthorityChange::Mismatch { current: Some(epoch_b) } on None CAS",
    )?;
    let cas_stale = store
        .raw()
        .transfer_authority(&fenced.stream, Some(fenced.epoch_a.get()))
        .await
        .map_err(store_failure)?;
    check_outcome_eq(
        &cas_stale,
        &expected_mismatch,
        "AuthorityChange::Mismatch { current: Some(epoch_b) } on stale CAS",
    )?;

    probe_direct_stale_guarded_commit::<Instance>(
        store,
        &fenced.stream,
        fenced.stale_cmd_id,
        fenced.epoch_a,
        fenced.epoch_b,
    )
    .await?;

    let current_b = entity_b
        .state()
        .await
        .map_err(|err| map_entity_error("DUR-13 entity_b state", err))?;
    check_invariant(
        current_b
            == (AccountState {
                balance: 30,
                applied: 2,
            }),
        || format!("DUR-13 stale write mutated state: expected (30, 2), observed {current_b:?}"),
    )?;
    let stale_rec = entity_b
        .recover(fenced.stale_cmd_id, DUR13_STALE_PAYLOAD)
        .await
        .map_err(|err| map_entity_error("DUR-13 recover stale cmd", err))?;
    check_invariant(stale_rec.is_none(), || {
        format!("DUR-13 stale write left receipt: {stale_rec:?}")
    })
}

fn assert_stale_authority<SetupError, StoreError, Output, Backend, Authority>(
    result: Result<Output, EntityError<Backend, LedgerAccount, JsonCodec, Authority>>,
    expected_offered: HostingEpoch,
    expected_current: HostingEpoch,
) -> Result<(), DurableConformanceFailure<SetupError, StoreError>>
where
    Output: core::fmt::Debug,
    Backend: RawEventStore<Error = StoreError>,
    Authority: crate::durable::placement::Assignments<String>,
{
    match result {
        Err(EntityError::Store(resolution)) => match resolution.as_ref() {
            Resolution::Authority(AuthorityError::Stale { offered, current })
                if *offered == expected_offered && *current == Some(expected_current) =>
            {
                Ok(())
            }
            other => Err(unexpected_outcome(
                "Resolution::Authority(AuthorityError::Stale { offered: epoch_a, current: Some(epoch_b) })",
                other.variant_label(),
            )),
        },
        other => Err(unexpected_outcome(
            "Err(EntityError::Store(Resolution::Authority(AuthorityError::Stale)))",
            other,
        )),
    }
}

async fn probe_direct_stale_guarded_commit<Instance: DurableInstance>(
    store: &Store<Instance::Backend>,
    stream: &StreamKey,
    cmd_id: OrdinaryCommandId,
    stale_epoch: HostingEpoch,
    current_epoch: HostingEpoch,
) -> LawResult<Instance> {
    let policy_read = store
        .raw()
        .read_policy(stream, None)
        .await
        .map_err(store_failure)?;
    let policy_rev = policy_read
        .policy
        .as_ref()
        .map(|policy| policy.revision)
        .ok_or_else(|| invariant_violated("missing stream policy for stale commit probe"))?;
    let offer = CommandOffer::new(cmd_id, Bytes::from_static(b"direct-stale-probe"));
    let key = ledger::key(stream, &offer);
    let write = GuardedWrite {
        key,
        epoch: stale_epoch.get(),
        expected: policy_read.head,
        events: None,
        record: None,
    };
    match store
        .raw()
        .commit_guarded(stream, Some(policy_rev), write)
        .await
    {
        Ok(GuardedCommit::Checked(CommandCommit::StaleAuthority { current }))
            if current == Some(current_epoch.get()) =>
        {
            Ok(())
        }
        Err(AppendError::Store(err)) => Err(store_failure(err)),
        Ok(other) => Err(unexpected_outcome(
            "Ok(GuardedCommit::Checked(CommandCommit::StaleAuthority { current: Some(epoch_b) }))",
            guarded_commit_label(&other),
        )),
        Err(other) => Err(unexpected_outcome(
            "Ok(GuardedCommit::Checked(CommandCommit::StaleAuthority { current: Some(epoch_b) }))",
            other,
        )),
    }
}

// =============================================================================
// PLACE-07: Placement-Authority Supersession & Assigned-Mode Epoch Fencing
// =============================================================================

type AssignedEntityRef<Backend> =
    EntityRef<LedgerAccount, Backend, JsonCodec, ConformancePlacementAuthority>;

pub(super) async fn verify_place07<Instance: DurableInstance>(
    instance: &Instance,
) -> LawResult<Instance> {
    let entity_id = String::from("place-07-account");
    let namespace = conformance_namespace().map_err(invariant_violated)?;
    let entity_key = EntityId::new(entity_id.clone());
    let scope = namespace
        .placement(&entity_key)
        .map_err(|err| invariant_violated(format!("PLACE-07 scope build failed: {err}")))?;
    let assigned_stream = namespace.stream(&entity_key);
    let holder_a = conformance_holder("place-07-host-a").map_err(invariant_violated)?;
    let holder_b = conformance_holder("place-07-host-b").map_err(invariant_violated)?;
    let authority =
        ConformancePlacementAuthority::new(entity_id.clone(), scope, namespace.family().clone());

    let backend = instance.open().await.map_err(setup_failure)?;
    let store = Store::new(backend);
    let configured = StoreConfig::new(store.clone())
        .assigned(namespace.clone(), authority.clone(), AssignedKeys::Shared)
        .configure();

    let allocations_a = ApplicationAddresses::new();
    let allocations_b = ApplicationAddresses::new();
    let port_a =
        Mnesis::<Instance::Backend, LedgerAccount, JsonCodec, ConformancePlacementAuthority>::hosted(
            Arc::clone(&configured.family),
        );
    let port_b =
        Mnesis::<Instance::Backend, LedgerAccount, JsonCodec, ConformancePlacementAuthority>::hosted(
            Arc::clone(&configured.family),
        );
    let family_a = install_assigned_family(&port_a, &namespace, holder_a.clone(), &allocations_a);
    let family_b = install_assigned_family(&port_b, &namespace, holder_b.clone(), &allocations_b);

    let ref_a = EntityRef::new(
        family_a.entities(),
        port_a,
        EntityId::new(entity_id.clone()),
        allocations_a,
    );
    let ref_b = EntityRef::new(
        family_b.entities(),
        port_b,
        EntityId::new(entity_id),
        allocations_b,
    );

    let outcome = place07_exercise_fencing::<Instance>(
        &store,
        &assigned_stream,
        &authority,
        &ref_a,
        &ref_b,
        &holder_a,
        &holder_b,
    )
    .await;

    drop(ref_b);
    drop(ref_a);
    drop(family_b.retire().await);
    drop(family_a.retire().await);
    drop(configured);
    drop(store);
    let closed = instance.close().await;
    outcome?;
    closed.map_err(setup_failure)
}

fn install_assigned_family<Backend: PolicyInbox + 'static>(
    port: &Mnesis<Backend, LedgerAccount, JsonCodec, ConformancePlacementAuthority>,
    namespace: &crate::durable::Namespace,
    holder: Holder,
    allocations: &ApplicationAddresses,
) -> InstalledEntityFamily<
    DurableEntity<Mnesis<Backend, LedgerAccount, JsonCodec, ConformancePlacementAuthority>>,
> {
    let host = EntityHost {
        allocations: allocations.clone(),
        executor: TokioHandle::current(),
        mailbox_capacity: MailboxCapacity::default(),
        identity: Some(Arc::new(HostIdentity {
            deployment: namespace.deployment().clone(),
            holder,
        })),
    };
    InstalledEntityFamily::install(
        DurableEntity::new(port.clone()),
        DirectoryConfig::default(),
        EntityCapacity::standard(),
        Arc::new(AppSpaces::default()),
        &host,
    )
}

async fn place07_exercise_fencing<Instance: DurableInstance>(
    store: &Store<Instance::Backend>,
    assigned_stream: &StreamKey,
    authority: &ConformancePlacementAuthority,
    ref_a: &AssignedEntityRef<Instance::Backend>,
    ref_b: &AssignedEntityRef<Instance::Backend>,
    holder_a: &Holder,
    holder_b: &Holder,
) -> LawResult<Instance> {
    let initial = ref_a
        .handle(Credit(15))
        .await
        .map_err(|err| map_entity_error("PLACE-07 host A initial Credit(15)", err))?;
    check_outcome_eq(
        &initial,
        &Decision::Changed(AccountState {
            balance: 15,
            applied: 1,
        }),
        "Decision::Changed(15, 1)",
    )?;
    let epoch_a = ref_a
        .hosting_epoch()
        .await
        .map_err(|err| map_entity_error("PLACE-07 host A epoch", err))?
        .ok_or_else(|| invariant_violated("PLACE-07 host A missing active epoch"))?;
    let stale_snapshot = authority
        .capture_stale_observation_for(holder_a.clone())
        .ok_or_else(|| invariant_violated("PLACE-07 failed to capture host A stale snapshot"))?;

    // Sub-case A: Frozen placement read BEFORE supersession blocks admission while host A stays warm.
    authority.freeze_for(holder_b.clone());
    match ref_a.handle(Credit(99)).await {
        Err(EntityError::Store(resolution))
            if matches!(
                resolution.as_ref(),
                Resolution::Authority(AuthorityError::Blocked { .. })
            ) => {}
        other => {
            return Err(unexpected_outcome(
                "Err(EntityError::Store(Resolution::Authority(AuthorityError::Blocked)))",
                other,
            ));
        }
    }
    let warm_epoch = ref_a
        .hosting_epoch()
        .await
        .map_err(|err| map_entity_error("PLACE-07 host A warm epoch after freeze", err))?;
    check_invariant(warm_epoch == Some(epoch_a), || {
        format!(
            "PLACE-07 host A lost warm epoch on Blocked: expected {epoch_a:?}, observed {warm_epoch:?}"
        )
    })?;

    // Sub-case B: Authorized successor host B supersedes host A; partitioned host A hits Stale.
    let taken_over = ref_b
        .handle(Credit(25))
        .await
        .map_err(|err| map_entity_error("PLACE-07 host B superseding Credit(25)", err))?;
    check_outcome_eq(
        &taken_over,
        &Decision::Changed(AccountState {
            balance: 40,
            applied: 2,
        }),
        "Decision::Changed(40, 2)",
    )?;
    let epoch_b = ref_b
        .hosting_epoch()
        .await
        .map_err(|err| map_entity_error("PLACE-07 host B epoch", err))?
        .ok_or_else(|| invariant_violated("PLACE-07 host B missing active epoch"))?;
    check_invariant(epoch_b > epoch_a, || {
        format!("PLACE-07 supersession epoch did not advance: {epoch_b:?} <= {epoch_a:?}")
    })?;

    authority.install_stale_observation(stale_snapshot);
    let stale_cmd_id = ref_a
        .issue_command_id()
        .await
        .map_err(|err| map_entity_error("PLACE-07 issue stale cmd id", err))?;
    let stale_attempt = ref_a
        .handle_with_id(stale_cmd_id, b"place-07-stale", Credit(99))
        .await;
    assert_stale_authority(stale_attempt, epoch_a, epoch_b)?;

    // Sub-case C: Direct storage TOCTOU probe on the assigned StreamKey.
    probe_direct_stale_guarded_commit::<Instance>(
        store,
        assigned_stream,
        stale_cmd_id,
        epoch_a,
        epoch_b,
    )
    .await?;

    let final_b = ref_b
        .state()
        .await
        .map_err(|err| map_entity_error("PLACE-07 host B final state", err))?;
    check_invariant(
        final_b
            == (AccountState {
                balance: 40,
                applied: 2,
            }),
        || format!("PLACE-07 host B state corrupted after supersession: {final_b:?}"),
    )
}

// =============================================================================
// DUR-17: Survival Across Best-Effort Snapshot, Wake & Cache Failures
// =============================================================================

const DUR17_CMD2_PAYLOAD: &[u8] = b"dur-17-second-credit";

pub(super) async fn verify_dur17<Instance: DurableInstance>(
    instance: &Instance,
) -> LawResult<Instance> {
    let entity_id = String::from("dur-17-account");
    let v2 = version_two().map_err(invariant_violated)?;
    let snapshot_store = FailingSnapshotStore::new(SnapshotFault::FailBoth);
    let cmd2_id = dur17_seed_with_faults(instance, &entity_id, v2, &snapshot_store).await?;
    dur17_verify_recovery(instance, &entity_id, v2, cmd2_id, &snapshot_store).await
}

async fn dur17_seed_with_faults<Instance: DurableInstance>(
    instance: &Instance,
    entity_id: &str,
    v2: Version,
    snapshot_store: &FailingSnapshotStore,
) -> LawResult<Instance, OrdinaryCommandId> {
    with_app(instance, async |app, _store| {
        let entity = app.entity::<LedgerAccount, _>(entity_id.to_owned());
        let first = entity
            .handle(Credit(10))
            .await
            .map_err(|err| map_entity_error("DUR-17 Credit(10)", err))?;
        check_outcome_eq(
            &first,
            &Decision::Changed(AccountState {
                balance: 10,
                applied: 1,
            }),
            "Decision::Changed(10, 1)",
        )?;
        let cmd2_id = entity
            .issue_command_id()
            .await
            .map_err(|err| map_entity_error("DUR-17 issue cmd2", err))?;
        let second = entity
            .handle_with_id(cmd2_id, DUR17_CMD2_PAYLOAD, Credit(25))
            .await
            .map_err(|err| map_entity_error("DUR-17 Credit(25)", err))?;
        let expected = AccountState {
            balance: 35,
            applied: 2,
        };
        check_outcome_eq(
            &second,
            &Handled::Decided(Decision::Changed(expected.clone())),
            "Handled::Decided(Changed(35, 2))",
        )?;

        let id_owned = entity_id.to_owned();
        let snapshot_err = snapshot_store
            .commit(&id_owned, NonZeroU32::MIN, v2, &expected)
            .await;
        check_invariant(snapshot_err.is_err(), || {
            String::from("DUR-17 FailingSnapshotStore::commit unexpectedly succeeded")
        })?;

        let (wake_tx, wake_rx) = mpsc::channel::<Version>(1);
        drop(wake_rx);
        check_invariant(wake_tx.try_send(v2).is_err(), || {
            String::from("DUR-17 dropped wake channel unexpectedly accepted send")
        })?;

        entity
            .retire()
            .await
            .map_err(|err| invariant_violated(format!("DUR-17 retire failed: {err:?}")))?;
        Ok(cmd2_id)
    })
    .await
}

async fn dur17_verify_recovery<Instance: DurableInstance>(
    instance: &Instance,
    entity_id: &str,
    v2: Version,
    cmd2_id: OrdinaryCommandId,
    snapshot_store: &FailingSnapshotStore,
) -> LawResult<Instance> {
    with_app(instance, async |app, store| {
        let entity = app.entity::<LedgerAccount, _>(entity_id.to_owned());
        let expected = AccountState {
            balance: 35,
            applied: 2,
        };
        let cold_state = entity
            .state()
            .await
            .map_err(|err| map_entity_error("DUR-17 cold state after reopen", err))?;
        check_invariant(cold_state == expected, || {
            format!(
                "DUR-17 cold state mismatch after snapshot/wake failure: expected {expected:?}, observed {cold_state:?}"
            )
        })?;

        let recovered = entity
            .recover(cmd2_id, DUR17_CMD2_PAYLOAD)
            .await
            .map_err(|err| map_entity_error("DUR-17 recover cmd2", err))?;
        check_outcome_eq(
            &recovered,
            &Some(Recorded {
                accepted: Accepted::Changed(()),
                version: Some(v2),
            }),
            "Some(Recorded { accepted: Changed(()), version: Some(2) })",
        )?;

        let id_owned = entity_id.to_owned();
        for mode in [SnapshotFault::FailBoth, SnapshotFault::StaleHydrate] {
            snapshot_store.set_mode(mode);
            let hydrated = snapshot_store.hydrate(&id_owned, NonZeroU32::MIN).await;
            let fallback_needed = matches!(
                hydrated,
                Err(_) | Ok(Hydrated::Stale { .. } | Hydrated::Absent)
            );
            check_invariant(fallback_needed, || {
                String::from("DUR-17 FailingSnapshotStore::hydrate unexpectedly returned Found")
            })?;
            let repo = store.repository::<LedgerAccount>().json().build();
            let root = repo.load(id_owned.clone()).await.map_err(|err| {
                invariant_violated(format!("DUR-17 repository fallback load failed: {err}"))
            })?;
            let replayed = root.state().map_err(|err| {
                invariant_violated(format!("DUR-17 repository root state failed: {err}"))
            })?;
            check_invariant(replayed == &expected && root.version() == Some(v2), || {
                format!(
                    "DUR-17 repository replay mismatch: state={replayed:?}, version={:?}",
                    root.version()
                )
            })?;
        }

        let follow = entity
            .handle(Credit(5))
            .await
            .map_err(|err| map_entity_error("DUR-17 follow-up Credit(5)", err))?;
        check_outcome_eq(
            &follow,
            &Decision::Changed(AccountState {
                balance: 40,
                applied: 3,
            }),
            "Decision::Changed(40, 3)",
        )
    })
    .await
}

// =============================================================================
// DUR-18: Post-Commit Read-Your-Writes & Stale-Read Regression Refusal
// =============================================================================

pub(super) async fn verify_dur18<Instance: DurableInstance>(
    instance: &Instance,
) -> LawResult<Instance> {
    let v2 = version_two().map_err(invariant_violated)?;

    with_commit_fault_apps(
        instance,
        async |fault_app, cold_app, controller, raw_store| {
            let primary_id = String::from("dur-18-primary");
            let primary_stream = StreamKey::from_slice(primary_id.as_bytes());
            let primary = fault_app.entity::<LedgerAccount, _>(primary_id.clone());
            let cold = cold_app.entity::<LedgerAccount, _>(primary_id);
            let follow = cold_app.entity::<LedgerAccount, _>(String::from("dur-18-all-follow"));

            dur18_verify_ryw::<Instance>(&primary, &cold, &follow, raw_store, &primary_stream, v2)
                .await?;
            dur18_verify_regression_probes::<Instance>(&primary, controller, v2).await
        },
    )
    .await
}

async fn dur18_verify_ryw<Instance: DurableInstance>(
    primary: &EntityRef<LedgerAccount, CommitFaultStore<Instance::Backend>>,
    cold: &EntityRef<LedgerAccount, Instance::Backend>,
    follow: &EntityRef<LedgerAccount, Instance::Backend>,
    raw_store: &Store<Instance::Backend>,
    primary_stream: &StreamKey,
    v2: Version,
) -> LawResult<Instance> {
    let _ = primary
        .handle(Credit(10))
        .await
        .map_err(|err| map_fault_entity_error("DUR-18 Credit(10)", err))?;
    let cmd2_id = primary
        .issue_command_id()
        .await
        .map_err(|err| map_fault_entity_error("DUR-18 issue cmd2", err))?;
    let payload2 = b"dur-18-second";
    let second = primary
        .handle_with_id(cmd2_id, payload2, Credit(20))
        .await
        .map_err(|err| map_fault_entity_error("DUR-18 Credit(20)", err))?;
    let expected = AccountState {
        balance: 30,
        applied: 2,
    };
    check_outcome_eq(
        &second,
        &Handled::Decided(Decision::Changed(expected.clone())),
        "Handled::Decided(Changed(30, 2))",
    )?;

    let warm_state = primary
        .state()
        .await
        .map_err(|err| map_fault_entity_error("DUR-18 warm state", err))?;
    check_invariant(warm_state == expected, || {
        format!("DUR-18 warm state mismatch: expected {expected:?}, observed {warm_state:?}")
    })?;

    let cold_state = cold
        .state()
        .await
        .map_err(|err| map_entity_error("DUR-18 cold state", err))?;
    check_invariant(cold_state == expected, || {
        format!(
            "DUR-18 cold state lagged behind commit: expected {expected:?}, observed {cold_state:?}"
        )
    })?;

    let envelopes = read_stream_envelopes::<Instance>(raw_store, primary_stream).await?;
    let versions: Vec<Version> = envelopes.iter().map(PersistedEnvelope::version).collect();
    check_invariant(versions == vec![Version::INITIAL, v2], || {
        format!("DUR-18 read_stream lagged: expected [1, 2], observed {versions:?}")
    })?;

    let offer2 = CommandOffer::new(cmd2_id, Bytes::from_static(payload2));
    dur18_verify_all_stream_ryw::<Instance>(follow, raw_store, primary_stream, &offer2, v2).await
}

async fn dur18_verify_all_stream_ryw<Instance: DurableInstance>(
    follow: &EntityRef<LedgerAccount, Instance::Backend>,
    raw_store: &Store<Instance::Backend>,
    primary_stream: &StreamKey,
    offer2: &CommandOffer,
    v2: Version,
) -> LawResult<Instance> {
    let key2 = ledger::key(primary_stream, offer2);
    let lookup = raw_store
        .raw()
        .lookup_command(primary_stream, key2)
        .await
        .map_err(store_failure)?;
    let commit_pos = match lookup {
        CommandLookup::Recorded(recorded) => recorded
            .receipt
            .position
            .ok_or_else(|| invariant_violated("DUR-18 committed receipt missing $all position"))?,
        other => {
            return Err(unexpected_outcome(
                "CommandLookup::Recorded with receipt.position",
                command_lookup_label(&other),
            ));
        }
    };

    let mut seen_commit_pos = false;
    let all_from_start = raw_store
        .raw()
        .read_all(None)
        .await
        .map_err(store_failure)?;
    let mut all_from_start = pin!(all_from_start);
    while let Some((pos, stream, env)) = all_from_start.try_next().await.map_err(store_failure)? {
        if pos == commit_pos && &stream == primary_stream && env.version() == v2 {
            seen_commit_pos = true;
            break;
        }
    }
    check_invariant(seen_commit_pos, || {
        format!("DUR-18 read_all(None) omitted committed event at position {commit_pos:?}")
    })?;

    let follow_stream = StreamKey::from_slice(b"dur-18-all-follow");
    let _ = follow
        .handle(Credit(5))
        .await
        .map_err(|err| map_entity_error("DUR-18 follow stream Credit(5)", err))?;

    let mut seen_follow = false;
    let all_after = raw_store
        .raw()
        .read_all(Some(commit_pos))
        .await
        .map_err(store_failure)?;
    let mut all_after = pin!(all_after);
    while let Some((pos, stream, _env)) = all_after.try_next().await.map_err(store_failure)? {
        if stream == follow_stream && pos > commit_pos {
            seen_follow = true;
            break;
        }
    }
    check_invariant(seen_follow, || {
        String::from("DUR-18 read_all(Some(commit_pos)) omitted subsequent commit on follow stream")
    })
}

async fn dur18_verify_regression_probes<Instance: DurableInstance>(
    primary: &EntityRef<LedgerAccount, CommitFaultStore<Instance::Backend>>,
    controller: &CommitFaultController,
    v2: Version,
) -> LawResult<Instance> {
    let v1 = Version::INITIAL;

    controller.arm(CommitFaultMode::LagPolicyHead {
        lagged_head: Some(v1),
    });
    let lagged_read = primary.state().await;
    controller.disarm();
    assert_regressed(lagged_read, v2, v1)?;

    let cmd3_id = primary
        .issue_command_id()
        .await
        .map_err(|err| map_fault_entity_error("DUR-18 issue cmd3", err))?;
    controller.arm(CommitFaultMode::ReturnCommitHeadRegressed { actual: Some(v1) });
    let lagged_commit = primary
        .handle_with_id(cmd3_id, b"dur-18-regressed-commit", Credit(1))
        .await;
    controller.disarm();
    assert_regressed(lagged_commit, v2, v1)
}

fn assert_regressed<SetupError, StoreError, Output, Backend>(
    result: Result<
        Output,
        EntityError<CommitFaultStore<Backend>, LedgerAccount, JsonCodec, core::convert::Infallible>,
    >,
    expected_floor: Version,
    expected_actual: Version,
) -> Result<(), DurableConformanceFailure<SetupError, StoreError>>
where
    Output: core::fmt::Debug,
    Backend: RawEventStore<Error = StoreError> + 'static,
{
    match result {
        Err(EntityError::Store(resolution)) => match *resolution {
            Resolution::Regressed { floor, actual }
                if floor == Some(expected_floor) && actual == Some(expected_actual) =>
            {
                Ok(())
            }
            Resolution::Read(cause) | Resolution::ReplayRead { cause, .. } => {
                Err(extract_commit_fault_error(cause))
            }
            other => Err(unexpected_outcome(
                "Resolution::Regressed { floor: Some(2), actual: Some(1) }",
                other.variant_label(),
            )),
        },
        other => Err(unexpected_outcome(
            "Err(EntityError::Store(Resolution::Regressed))",
            other,
        )),
    }
}
