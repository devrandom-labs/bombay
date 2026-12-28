//! Read-after-commit durable conformance law `DUR-18`.

use core::pin::pin;

use futures_util::TryStreamExt;
use mnesis::Version;
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::{CommandInbox, CommandLookup};
use mnesis_store::{PersistedEnvelope, RawEventStore, Store, StreamKey};

use crate::durable::{CommandOffer, Decision, EntityError, EntityRef, Handled, Resolution, ledger};

use super::commit_fault::{CommitFaultController, CommitFaultMode};
use super::laws_core::{command_lookup_label, read_stream_envelopes, version_two};
use super::model::{AccountState, Credit, LedgerAccount};
use super::{
    DurableInstance, LawResult, check_invariant, check_outcome_eq, extract_entity_error,
    extract_fault_entity_error, inbox_failure, invariant_violated, store_failure,
    unexpected_outcome, with_commit_fault_apps,
};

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
    primary: &EntityRef<LedgerAccount>,
    cold: &EntityRef<LedgerAccount>,
    follow: &EntityRef<LedgerAccount>,
    raw_store: &Store<Instance::Backend>,
    primary_stream: &StreamKey,
    v2: Version,
) -> LawResult<Instance> {
    let _ = primary
        .handle(Credit(10))
        .await
        .map_err(|err| extract_fault_entity_error("DUR-18 Credit(10)", err))?;
    let cmd2_id = primary
        .issue_command_id()
        .await
        .map_err(|err| extract_fault_entity_error("DUR-18 issue cmd2", err))?;
    let payload2 = b"dur-18-second";
    let second = primary
        .handle_with_id(cmd2_id, payload2, Credit(20))
        .await
        .map_err(|err| extract_fault_entity_error("DUR-18 Credit(20)", err))?;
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
        .map_err(|err| extract_fault_entity_error("DUR-18 warm state", err))?;
    check_invariant(warm_state == expected, || {
        format!("DUR-18 warm state mismatch: expected {expected:?}, observed {warm_state:?}")
    })?;

    let cold_state = cold
        .state()
        .await
        .map_err(|err| extract_entity_error("DUR-18 cold state", err))?;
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
    follow: &EntityRef<LedgerAccount>,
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
        .map_err(inbox_failure)?;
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
        .map_err(|err| extract_entity_error("DUR-18 follow stream Credit(5)", err))?;

    let mut seen_follow = false;
    let all_after = raw_store
        .raw()
        .read_all(Some(commit_pos))
        .await
        .map_err(store_failure)?;
    let mut all_after = pin!(all_after);
    while let Some((pos, stream, _env)) = all_after.try_next().await.map_err(store_failure)? {
        check_invariant(pos >= commit_pos, || {
            format!(
                "DUR-18 read_all(Some(commit_pos)) ignored cursor and yielded {pos:?} < {commit_pos:?}"
            )
        })?;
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
    primary: &EntityRef<LedgerAccount>,
    controller: &CommitFaultController,
    v2: Version,
) -> LawResult<Instance> {
    let v1 = Version::INITIAL;

    controller.arm(CommitFaultMode::LagPolicyHead {
        lagged_head: Some(v1),
    });
    let lagged_read = primary.state().await;
    controller.disarm();
    assert_regressed::<Instance, _>(lagged_read, v2, v1)?;

    let cmd3_id = primary
        .issue_command_id()
        .await
        .map_err(|err| extract_fault_entity_error("DUR-18 issue cmd3", err))?;
    controller.arm(CommitFaultMode::ReturnCommitHeadRegressed { actual: Some(v1) });
    let lagged_commit = primary
        .handle_with_id(cmd3_id, b"dur-18-regressed-commit", Credit(1))
        .await;
    controller.disarm();
    assert_regressed::<Instance, _>(lagged_commit, v2, v1)
}

fn assert_regressed<Instance: DurableInstance, Output: core::fmt::Debug>(
    result: Result<Output, EntityError<LedgerAccount>>,
    expected_floor: Version,
    expected_actual: Version,
) -> LawResult<Instance> {
    match result {
        Err(EntityError::Store(resolution))
            if matches!(
                resolution.as_ref(),
                Resolution::Regressed { floor, actual }
                    if *floor == Some(expected_floor) && *actual == Some(expected_actual)
            ) =>
        {
            Ok(())
        }
        Err(err) => Err(extract_fault_entity_error(
            "Err(EntityError::Store(Resolution::Regressed { floor: Some(2), actual: Some(1) }))",
            err,
        )),
        Ok(ok) => Err(unexpected_outcome(
            "Err(EntityError::Store(Resolution::Regressed { floor: Some(2), actual: Some(1) }))",
            ok,
        )),
    }
}
