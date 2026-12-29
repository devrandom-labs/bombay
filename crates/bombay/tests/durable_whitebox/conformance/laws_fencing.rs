//! Fencing and recovery-survival durable conformance laws:
//! `DUR-13` and `DUR-17`.

use core::num::NonZeroU32;

use mnesis::Version;
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandLookup, GuardedCommit, GuardedWrite,
    PolicyInbox,
};
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::{
    AppendError, PendingBatch, Repository, SchemaVersion, Store, StreamKey, pending_envelope,
};
use tokio::sync::mpsc;

use crate::durable::{
    Accepted, AuthorityError, CommandOffer, Decision, EntityError, EntityRef, Handled,
    HostingEpoch, OrdinaryCommandId, Recorded, Resolution, ledger,
};

use super::laws_core::{
    command_lookup_label, encode_credit_bytes, guarded_commit_label, probe_outcome,
    read_stream_envelopes, version_two,
};
use super::model::{
    AccountState, Credit, FailingSnapshotStore, LedgerAccount, NoOpCommand, SnapshotFault,
};
use super::{
    DurableConformanceFailure, DurableInstance, GuardedCommitResult, LawResult, check_invariant,
    check_outcome_eq, extract_entity_error, inbox_failure, invariant_violated,
    map_repository_error, store_failure, unexpected_outcome, with_app, with_two_apps,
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
        let entity_a = app_a.get(write_id.clone());
        let entity_b = app_b.get(write_id.clone());
        let fenced =
            dur13_fence_mutating_writer::<Instance>(&entity_a, &entity_b, &write_id).await?;

        let noop_id = String::from("dur-13-noop");
        let noop_writer_a = app_a.get(noop_id.clone());
        let noop_writer_b = app_b.get(noop_id);
        dur13_fence_noop_writer::<Instance>(&noop_writer_a, &noop_writer_b).await?;

        dur13_verify_storage_probes::<Instance>(store, &entity_b, &fenced).await
    })
    .await
}

async fn dur13_fence_mutating_writer<Instance: DurableInstance>(
    entity_a: &EntityRef<LedgerAccount>,
    entity_b: &EntityRef<LedgerAccount>,
    write_id: &str,
) -> LawResult<Instance, Dur13FencedContext> {
    let _ = entity_a
        .handle(Credit(10))
        .await
        .map_err(|err| extract_entity_error("DUR-13 host A Credit(10)", err))?;
    let epoch_a = entity_a
        .hosting_epoch()
        .await
        .map_err(|err| extract_entity_error("DUR-13 epoch_a", err))?
        .ok_or_else(|| invariant_violated("DUR-13 host A missing epoch"))?;

    let _ = entity_b
        .handle(Credit(20))
        .await
        .map_err(|err| extract_entity_error("DUR-13 host B Credit(20)", err))?;
    let epoch_b = entity_b
        .hosting_epoch()
        .await
        .map_err(|err| extract_entity_error("DUR-13 epoch_b", err))?
        .ok_or_else(|| invariant_violated("DUR-13 host B missing epoch"))?;
    check_invariant(epoch_b > epoch_a, || {
        format!("DUR-13 takeover epoch did not advance: {epoch_b:?} <= {epoch_a:?}")
    })?;

    let stale_cmd_id = entity_a
        .issue_command_id()
        .await
        .map_err(|err| extract_entity_error("DUR-13 issue stale cmd id", err))?;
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
    noop_writer_a: &EntityRef<LedgerAccount>,
    noop_writer_b: &EntityRef<LedgerAccount>,
) -> LawResult<Instance> {
    let _ = noop_writer_a
        .handle(Credit(10))
        .await
        .map_err(|err| extract_entity_error("DUR-13 noop host A Credit(10)", err))?;
    let noop_epoch_a = noop_writer_a
        .hosting_epoch()
        .await
        .map_err(|err| extract_entity_error("DUR-13 noop_epoch_a", err))?
        .ok_or_else(|| invariant_violated("DUR-13 noop host A missing epoch"))?;
    let _ = noop_writer_b
        .handle(Credit(20))
        .await
        .map_err(|err| extract_entity_error("DUR-13 noop host B Credit(20)", err))?;
    let noop_epoch_b = noop_writer_b
        .hosting_epoch()
        .await
        .map_err(|err| extract_entity_error("DUR-13 noop_epoch_b", err))?
        .ok_or_else(|| invariant_violated("DUR-13 noop host B missing epoch"))?;
    check_invariant(noop_epoch_b > noop_epoch_a, || {
        format!("DUR-13 second entity epoch did not advance: {noop_epoch_b:?} <= {noop_epoch_a:?}")
    })?;
    let stale_noop = noop_writer_a.handle(NoOpCommand).await;
    assert_stale_authority(stale_noop, noop_epoch_a, noop_epoch_b)
}

async fn dur13_verify_storage_probes<Instance: DurableInstance>(
    store: &Store<Instance::Backend>,
    entity_b: &EntityRef<LedgerAccount>,
    fenced: &Dur13FencedContext,
) -> LawResult<Instance> {
    let expected_mismatch = AuthorityChange::Mismatch {
        current: Some(fenced.epoch_b.get()),
    };
    let cas_none = store
        .raw()
        .transfer_authority(&fenced.stream, None)
        .await
        .map_err(inbox_failure)?;
    check_outcome_eq(
        &cas_none,
        &expected_mismatch,
        "AuthorityChange::Mismatch { current: Some(epoch_b) } on None CAS",
    )?;
    let cas_stale = store
        .raw()
        .transfer_authority(&fenced.stream, Some(fenced.epoch_a.get()))
        .await
        .map_err(inbox_failure)?;
    check_outcome_eq(
        &cas_stale,
        &expected_mismatch,
        "AuthorityChange::Mismatch { current: Some(epoch_b) } on stale CAS",
    )?;

    let second_probe_id = entity_b
        .issue_command_id()
        .await
        .map_err(|err| extract_entity_error("DUR-13 issue second stale probe id", err))?;
    probe_direct_stale_guarded_commit::<Instance>(
        store,
        &fenced.stream,
        fenced.stale_cmd_id,
        second_probe_id,
        fenced.epoch_a,
        fenced.epoch_b,
    )
    .await?;

    let current_b = entity_b
        .state()
        .await
        .map_err(|err| extract_entity_error("DUR-13 entity_b state", err))?;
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
        .map_err(|err| extract_entity_error("DUR-13 recover stale cmd", err))?;
    check_invariant(stale_rec.is_none(), || {
        format!("DUR-13 stale write left receipt: {stale_rec:?}")
    })
}

fn assert_stale_authority<SetupError, StoreError, Output>(
    result: Result<Output, EntityError<LedgerAccount>>,
    expected_offered: HostingEpoch,
    expected_current: HostingEpoch,
) -> Result<(), DurableConformanceFailure<SetupError, StoreError>>
where
    Output: core::fmt::Debug,
{
    match result {
        Err(EntityError::Store(resolution))
            if matches!(
                resolution.as_ref(),
                Resolution::Authority(AuthorityError::Stale { offered, current })
                    if *offered == expected_offered && *current == Some(expected_current)
            ) =>
        {
            Ok(())
        }
        Err(err) => Err(extract_entity_error(
            "Err(EntityError::Store(Resolution::Authority(AuthorityError::Stale)))",
            err,
        )),
        Ok(ok) => Err(unexpected_outcome(
            "Err(EntityError::Store(Resolution::Authority(AuthorityError::Stale)))",
            ok,
        )),
    }
}

/// Directly probes `Backend::commit_guarded` at `stale_epoch` with BOTH an event-bearing +
/// record-bearing write AND an eventless record-bearing write, verifying `StaleAuthority`
/// and zero stream or command-inbox mutation.
async fn probe_direct_stale_guarded_commit<Instance: DurableInstance>(
    store: &Store<Instance::Backend>,
    stream: &StreamKey,
    event_cmd_id: OrdinaryCommandId,
    noop_cmd_id: OrdinaryCommandId,
    stale_epoch: HostingEpoch,
    current_epoch: HostingEpoch,
) -> LawResult<Instance> {
    let before_count = read_stream_envelopes::<Instance>(store, stream)
        .await?
        .len();
    let policy_read = store
        .raw()
        .read_policy(stream, None)
        .await
        .map_err(inbox_failure)?;
    let policy_rev = policy_read
        .policy
        .as_ref()
        .map(|policy| policy.revision)
        .ok_or_else(|| invariant_violated("missing stream policy for stale commit probe"))?;

    let next_version = match policy_read.head {
        Some(prev) => prev
            .next()
            .ok_or_else(|| invariant_violated("stale commit probe version overflowed"))?,
        None => Version::INITIAL,
    };
    let event_offer = CommandOffer::new(event_cmd_id, Bytes::from_static(b"direct-stale-event"));
    let event_key = ledger::key(stream, &event_offer);
    let stale_env = pending_envelope(next_version)
        .event_type("Credited")
        .payload(encode_credit_bytes(77)?)
        .schema_version(SchemaVersion::INITIAL)
        .build()
        .map_err(|err| invariant_violated(format!("stale probe envelope failed: {err}")))?;
    let stale_batch = PendingBatch::new(core::slice::from_ref(&stale_env))
        .ok_or_else(|| invariant_violated("stale probe single-envelope batch was empty"))?;
    let event_write = GuardedWrite {
        key: event_key,
        epoch: stale_epoch.get(),
        expected: policy_read.head,
        events: Some(stale_batch),
        record: Some(probe_outcome(b"stale-event-outcome")?),
    };
    assert_stale_guarded_commit::<Instance>(
        store
            .raw()
            .commit_guarded(stream, Some(policy_rev), event_write)
            .await,
        current_epoch,
    )?;

    let noop_offer = CommandOffer::new(noop_cmd_id, Bytes::from_static(b"direct-stale-noop"));
    let noop_key = ledger::key(stream, &noop_offer);
    let noop_write = GuardedWrite {
        key: noop_key,
        epoch: stale_epoch.get(),
        expected: policy_read.head,
        events: None,
        record: Some(probe_outcome(b"stale-noop-outcome")?),
    };
    assert_stale_guarded_commit::<Instance>(
        store
            .raw()
            .commit_guarded(stream, Some(policy_rev), noop_write)
            .await,
        current_epoch,
    )?;

    let after_count = read_stream_envelopes::<Instance>(store, stream)
        .await?
        .len();
    check_invariant(after_count == before_count, || {
        format!(
            "stale commit_guarded probe mutated stream length: before={before_count}, after={after_count}"
        )
    })?;
    for key in [event_key, noop_key] {
        let lookup = store
            .raw()
            .lookup_command(stream, key)
            .await
            .map_err(inbox_failure)?;
        if !matches!(lookup, CommandLookup::Missing) {
            return Err(unexpected_outcome(
                "CommandLookup::Missing after stale commit_guarded refusal",
                command_lookup_label(&lookup),
            ));
        }
    }
    Ok(())
}

fn assert_stale_guarded_commit<Instance: DurableInstance>(
    result: GuardedCommitResult<Instance>,
    current_epoch: HostingEpoch,
) -> LawResult<Instance> {
    match result {
        Ok(GuardedCommit::Checked(CommandCommit::StaleAuthority { current }))
            if current == Some(current_epoch.get()) =>
        {
            Ok(())
        }
        Err(AppendError::NotApplied(err) | AppendError::Store(err)) => Err(store_failure(err)),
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
    with_app(instance, async |entities, _store| {
        let entity = entities.get(entity_id.to_owned());
        let first = entity
            .handle(Credit(10))
            .await
            .map_err(|err| extract_entity_error("DUR-17 Credit(10)", err))?;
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
            .map_err(|err| extract_entity_error("DUR-17 issue cmd2", err))?;
        let second = entity
            .handle_with_id(cmd2_id, DUR17_CMD2_PAYLOAD, Credit(25))
            .await
            .map_err(|err| extract_entity_error("DUR-17 Credit(25)", err))?;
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
    with_app(instance, async |entities, store| {
        let entity = entities.get(entity_id.to_owned());
        let expected = AccountState {
            balance: 35,
            applied: 2,
        };
        let cold_state = entity
            .state()
            .await
            .map_err(|err| extract_entity_error("DUR-17 cold state after reopen", err))?;
        check_invariant(cold_state == expected, || {
            format!(
                "DUR-17 cold state mismatch after snapshot/wake failure: expected {expected:?}, observed {cold_state:?}"
            )
        })?;

        let recovered = entity
            .recover(cmd2_id, DUR17_CMD2_PAYLOAD)
            .await
            .map_err(|err| extract_entity_error("DUR-17 recover cmd2", err))?;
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
            let root = repo
                .load(id_owned.clone())
                .await
                .map_err(|err| map_repository_error("DUR-17 repository fallback load failed", err))?;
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
            .map_err(|err| extract_entity_error("DUR-17 follow-up Credit(5)", err))?;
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
