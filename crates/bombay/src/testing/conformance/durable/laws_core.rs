//! Core durable storage and runtime conformance laws:
//! `DUR-05` (atomic batch persistence) and `DUR-07` (conflicts, uncertainty, and fingerprints).

use core::num::NonZeroU64;
use core::pin::pin;

use futures_util::TryStreamExt;
use mnesis::Version;
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::{
    CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome, GuardedCommit,
    GuardedWrite, PolicyInbox, PolicyRevision,
};
use mnesis_store::{
    AppendError, Encode, JsonCodec, Payload, PendingBatch, PersistedEnvelope, RawEventStore,
    SchemaVersion, Store, StreamKey, pending_envelope,
};

use crate::durable::{
    Accepted, CommandOffer, Decision, DeduplicationStop, EntityError, EntityRef, Handled,
    OrdinaryCommandId, Recorded, Resolution, SharedError, Uncertainty, ledger,
};

use super::commit_fault::{CommitFaultController, CommitFaultError, CommitFaultMode};
use super::model::{
    AccountState, Credit, Debit, DoubleCredit, InsufficientBalance, LedgerAccount, LedgerEvent,
    NoOpCommand,
};
use super::{
    DurableConformanceFailure, DurableInstance, GuardedCommitResult, LawResult, check_invariant,
    check_outcome_eq, extract_entity_error, extract_fault_entity_error, inbox_failure,
    invariant_violated, store_failure, unexpected_outcome, with_app, with_commit_fault_apps,
};

pub(super) fn version_two() -> Result<Version, String> {
    Version::INITIAL
        .next()
        .ok_or_else(|| String::from("Version::INITIAL overflowed"))
}

pub(super) fn version_three() -> Result<Version, String> {
    version_two()?
        .next()
        .ok_or_else(|| String::from("Version 2 overflowed"))
}

pub(super) async fn read_stream_envelopes<Instance: DurableInstance>(
    store: &Store<Instance::Backend>,
    stream: &StreamKey,
) -> LawResult<Instance, Vec<PersistedEnvelope>> {
    let raw_stream = store
        .raw()
        .read_stream(stream, Version::INITIAL)
        .await
        .map_err(store_failure)?;
    let mut raw_stream = pin!(raw_stream);
    let mut envelopes = Vec::new();
    while let Some(envelope) = raw_stream.try_next().await.map_err(store_failure)? {
        envelopes.push(envelope);
    }
    Ok(envelopes)
}

pub(super) fn command_lookup_label<Position>(lookup: &CommandLookup<Position>) -> &'static str {
    match lookup {
        CommandLookup::Missing => "CommandLookup::Missing",
        CommandLookup::Recorded(_) => "CommandLookup::Recorded",
        CommandLookup::FingerprintMismatch => "CommandLookup::FingerprintMismatch",
    }
}

pub(super) fn guarded_commit_label<Position>(commit: &GuardedCommit<Position>) -> &'static str {
    match commit {
        GuardedCommit::Checked(CommandCommit::Committed(_)) => "GuardedCommit::Committed",
        GuardedCommit::Checked(CommandCommit::Replayed(_)) => "GuardedCommit::Replayed",
        GuardedCommit::Checked(CommandCommit::FingerprintMismatch) => {
            "GuardedCommit::FingerprintMismatch"
        }
        GuardedCommit::Checked(CommandCommit::StaleAuthority { .. }) => {
            "GuardedCommit::StaleAuthority"
        }
        GuardedCommit::StalePolicy(_) => "GuardedCommit::StalePolicy",
        GuardedCommit::HeadRegressed { .. } => "GuardedCommit::HeadRegressed",
    }
}

pub(super) fn encode_credit_bytes<SetupError, StoreError>(
    amount: u64,
) -> Result<Bytes, DurableConformanceFailure<SetupError, StoreError>> {
    JsonCodec::default()
        .encode(&LedgerEvent::Credited(amount))
        .map_err(|err| invariant_violated(format!("encode credit failed: {err}")))
}

pub(super) fn probe_outcome<SetupError, StoreError>(
    bytes: &'static [u8],
) -> Result<CommandOutcome, DurableConformanceFailure<SetupError, StoreError>> {
    let payload = Payload::from_bytes(Bytes::from_static(bytes))
        .map_err(|err| invariant_violated(format!("probe CommandOutcome payload failed: {err}")))?;
    Ok(CommandOutcome {
        schema: SchemaVersion::INITIAL,
        payload,
    })
}

// =============================================================================
// DUR-05: Atomic Batch Persistence & Receipt/Event Consistency
// =============================================================================

pub(super) async fn verify_dur05<Instance: DurableInstance>(
    instance: &Instance,
) -> LawResult<Instance> {
    let v2 = version_two().map_err(invariant_violated)?;
    with_app(instance, async |app, store| {
        let entity_id = String::from("dur-05-account");
        let stream = StreamKey::from_slice(entity_id.as_bytes());
        let entity = app.entity::<LedgerAccount, _>(entity_id);
        let expected_state = AccountState {
            balance: 30,
            applied: 2,
        };
        dur05_verify_batch::<Instance>(&entity, store, &stream, v2, &expected_state).await?;
        dur05_verify_noop_and_rejection::<Instance>(&entity, store, &stream, v2, &expected_state)
            .await
    })
    .await
}

async fn dur05_verify_batch<Instance: DurableInstance>(
    entity: &EntityRef<LedgerAccount>,
    store: &Store<Instance::Backend>,
    stream: &StreamKey,
    v2: Version,
    expected_state: &AccountState,
) -> LawResult<Instance> {
    let cmd_id = entity
        .issue_command_id()
        .await
        .map_err(|err| extract_entity_error("DUR-05 issue command id", err))?;
    let payload = b"dur-05-double-credit";
    let outcome = entity
        .handle_with_id(
            cmd_id,
            payload,
            DoubleCredit {
                first: 10,
                second: 20,
            },
        )
        .await
        .map_err(|err| extract_entity_error("DUR-05 handle DoubleCredit", err))?;
    check_outcome_eq(
        &outcome,
        &Handled::Decided(Decision::Changed(expected_state.clone())),
        "Handled::Decided(Decision::Changed(balance=30, applied=2))",
    )?;

    entity
        .retire()
        .await
        .map_err(|err| invariant_violated(format!("DUR-05 entity retire failed: {err:?}")))?;
    let envelopes = read_stream_envelopes::<Instance>(store, stream).await?;
    let versions: Vec<Version> = envelopes.iter().map(PersistedEnvelope::version).collect();
    check_invariant(versions == vec![Version::INITIAL, v2], || {
        format!("DUR-05 expected exact stream versions [1, 2], observed {versions:?}")
    })?;

    let cold_state = entity
        .state()
        .await
        .map_err(|err| extract_entity_error("DUR-05 cold state read", err))?;
    check_invariant(&cold_state == expected_state, || {
        format!("DUR-05 cold state {cold_state:?} disagreed with {expected_state:?}")
    })?;

    let expected_recorded = Recorded {
        accepted: Accepted::Changed(()),
        version: Some(v2),
    };
    let recovered = entity
        .recover(cmd_id, payload)
        .await
        .map_err(|err| extract_entity_error("DUR-05 recover committed batch", err))?;
    check_outcome_eq(
        &recovered,
        &Some(expected_recorded),
        "Some(Recorded { accepted: Changed(()), version: Some(2) })",
    )?;

    let retry = entity
        .handle_with_id(
            cmd_id,
            payload,
            DoubleCredit {
                first: 10,
                second: 20,
            },
        )
        .await
        .map_err(|err| extract_entity_error("DUR-05 retry committed batch", err))?;
    check_outcome_eq(
        &retry,
        &Handled::Recorded(expected_recorded),
        "Handled::Recorded on retry",
    )?;
    let after_retry = read_stream_envelopes::<Instance>(store, stream).await?;
    check_invariant(after_retry.len() == 2, || {
        format!(
            "DUR-05 retry duplicated events: expected 2, observed {}",
            after_retry.len()
        )
    })?;

    dur05_probe_direct_exact_key_replay::<Instance>(store, stream, cmd_id, payload, v2).await
}

/// Directly probes `PolicyInbox::commit_guarded` with an already-committed exact `CommandKey`
/// and a new candidate event, proving the storage layer returns `CommandCommit::Replayed`
/// without appending a duplicate event (catching write-path deduplication defects).
async fn dur05_probe_direct_exact_key_replay<Instance: DurableInstance>(
    store: &Store<Instance::Backend>,
    stream: &StreamKey,
    cmd_id: OrdinaryCommandId,
    payload: &'static [u8],
    v2: Version,
) -> LawResult<Instance> {
    let policy_read = store
        .raw()
        .read_policy(stream, None)
        .await
        .map_err(inbox_failure)?;
    let policy_rev = policy_read
        .policy
        .as_ref()
        .map(|policy| policy.revision)
        .ok_or_else(|| invariant_violated("DUR-05 missing policy for direct replay probe"))?;
    let live_epoch = policy_read
        .epoch
        .ok_or_else(|| invariant_violated("DUR-05 missing epoch for direct replay probe"))?;
    let next_version = v2
        .next()
        .ok_or_else(|| invariant_violated("DUR-05 version overflowed for direct replay probe"))?;
    let exact_key = ledger::key(
        stream,
        &CommandOffer::new(cmd_id, Bytes::from_static(payload)),
    );
    let dup_env = pending_envelope(next_version)
        .event_type("Credited")
        .payload(encode_credit_bytes(99)?)
        .schema_version(SchemaVersion::INITIAL)
        .build()
        .map_err(|err| invariant_violated(format!("DUR-05 replay probe envelope failed: {err}")))?;
    let dup_batch = PendingBatch::of(&dup_env);
    let replay_write = GuardedWrite {
        key: exact_key,
        epoch: live_epoch,
        expected: policy_read.head,
        events: Some(dup_batch),
        record: Some(probe_outcome(b"dur-05-direct-replay-probe")?),
    };
    match store
        .raw()
        .commit_guarded(stream, Some(policy_rev), replay_write)
        .await
    {
        Ok(GuardedCommit::Checked(CommandCommit::Replayed(_))) => {}
        Err(AppendError::NotApplied(err) | AppendError::Store(err)) => {
            return Err(store_failure(err));
        }
        Ok(other) => {
            return Err(unexpected_outcome(
                "Ok(GuardedCommit::Checked(CommandCommit::Replayed(_)))",
                guarded_commit_label(&other),
            ));
        }
        Err(other) => {
            return Err(unexpected_outcome(
                "Ok(GuardedCommit::Checked(CommandCommit::Replayed(_)))",
                other,
            ));
        }
    }
    let after_probe = read_stream_envelopes::<Instance>(store, stream).await?;
    check_invariant(after_probe.len() == 2, || {
        format!(
            "DUR-05 direct exact-key replay probe mutated stream length: expected 2, observed {}",
            after_probe.len()
        )
    })
}

async fn dur05_verify_noop_and_rejection<Instance: DurableInstance>(
    entity: &EntityRef<LedgerAccount>,
    store: &Store<Instance::Backend>,
    stream: &StreamKey,
    v2: Version,
    expected_state: &AccountState,
) -> LawResult<Instance> {
    let noop_id = entity
        .issue_command_id()
        .await
        .map_err(|err| extract_entity_error("DUR-05 issue noop id", err))?;
    let noop_payload = b"dur-05-noop";
    let noop_outcome = entity
        .handle_with_id(noop_id, noop_payload, NoOpCommand)
        .await
        .map_err(|err| extract_entity_error("DUR-05 handle NoOp", err))?;
    check_outcome_eq(
        &noop_outcome,
        &Handled::Decided(Decision::NoOp(expected_state.clone())),
        "Handled::Decided(Decision::NoOp(balance=30, applied=2))",
    )?;
    let after_noop = read_stream_envelopes::<Instance>(store, stream).await?;
    check_invariant(after_noop.len() == 2, || {
        format!(
            "DUR-05 NoOp appended unexpected events: observed {}",
            after_noop.len()
        )
    })?;
    let noop_retry = entity
        .handle_with_id(noop_id, noop_payload, NoOpCommand)
        .await
        .map_err(|err| extract_entity_error("DUR-05 retry NoOp", err))?;
    check_outcome_eq(
        &noop_retry,
        &Handled::Recorded(Recorded {
            accepted: Accepted::NoOp(()),
            version: Some(v2),
        }),
        "Handled::Recorded(NoOp, Some(2))",
    )?;

    let reject_id = entity
        .issue_command_id()
        .await
        .map_err(|err| extract_entity_error("DUR-05 issue reject id", err))?;
    let reject_payload = b"dur-05-reject";
    let reject_outcome = entity
        .handle_with_id(reject_id, reject_payload, Debit(999))
        .await
        .map_err(|err| extract_entity_error("DUR-05 handle rejected Debit", err))?;
    check_outcome_eq(
        &reject_outcome,
        &Handled::Decided(Decision::Rejected(InsufficientBalance {
            balance: 30,
            requested: 999,
        })),
        "Handled::Decided(Decision::Rejected(InsufficientBalance))",
    )?;
    let reject_recovered = entity
        .recover(reject_id, reject_payload)
        .await
        .map_err(|err| extract_entity_error("DUR-05 recover rejected command", err))?;
    check_invariant(reject_recovered.is_none(), || {
        format!("DUR-05 domain rejection persisted a receipt: {reject_recovered:?}")
    })?;
    let after_reject = read_stream_envelopes::<Instance>(store, stream).await?;
    check_invariant(after_reject.len() == 2, || {
        format!(
            "DUR-05 rejected command appended events: observed {}",
            after_reject.len()
        )
    })
}

// =============================================================================
// DUR-07: Conflict Handling, Uncertain Commits & Fingerprint Enforcement
// =============================================================================

pub(super) async fn verify_dur07<Instance: DurableInstance>(
    instance: &Instance,
) -> LawResult<Instance> {
    let v2 = version_two().map_err(invariant_violated)?;
    let v3 = version_three().map_err(invariant_violated)?;

    with_commit_fault_apps(
        instance,
        async |fault_app, _cold_app, controller, raw_store| {
            let entity_id = String::from("dur-07-account");
            let stream = StreamKey::from_slice(entity_id.as_bytes());
            let entity = fault_app.entity::<LedgerAccount, _>(entity_id);
            let payload1 = b"dur-07-commit-then-fail";

            let cmd1_id =
                dur07_verify_uncertainty::<Instance>(&entity, controller, payload1).await?;
            dur07_verify_conflicts::<Instance>(&entity, controller, raw_store, &stream, v2, v3)
                .await?;
            dur07_verify_fingerprints::<Instance>(&entity, raw_store, &stream, cmd1_id, payload1)
                .await
        },
    )
    .await
}

async fn dur07_verify_uncertainty<Instance: DurableInstance>(
    entity: &EntityRef<LedgerAccount>,
    controller: &CommitFaultController,
    payload1: &[u8],
) -> LawResult<Instance, OrdinaryCommandId> {
    let cmd1_id = entity
        .issue_command_id()
        .await
        .map_err(|err| extract_fault_entity_error("DUR-07 issue cmd1", err))?;
    controller.arm(CommitFaultMode::CommitThenFail);
    let uncertain1 = entity.handle_with_id(cmd1_id, payload1, Credit(11)).await;
    controller.disarm();
    assert_uncertain_store::<Instance, _>(uncertain1, cmd1_id)?;

    let expected_rec1 = Recorded {
        accepted: Accepted::Changed(()),
        version: Some(Version::INITIAL),
    };
    let rec1 = entity
        .recover(cmd1_id, payload1)
        .await
        .map_err(|err| extract_fault_entity_error("DUR-07 recover CommitThenFail", err))?;
    check_outcome_eq(
        &rec1,
        &Some(expected_rec1),
        "Some(Recorded { accepted: Changed(()), version: Some(1) })",
    )?;
    let retry1 = entity
        .handle_with_id(cmd1_id, payload1, Credit(11))
        .await
        .map_err(|err| extract_fault_entity_error("DUR-07 retry CommitThenFail", err))?;
    check_outcome_eq(
        &retry1,
        &Handled::Recorded(expected_rec1),
        "Handled::Recorded after CommitThenFail",
    )?;
    entity
        .retire()
        .await
        .map_err(|err| invariant_violated(format!("DUR-07 retire failed: {err:?}")))?;
    let cold1 = entity
        .state()
        .await
        .map_err(|err| extract_fault_entity_error("DUR-07 cold state after cmd1", err))?;
    check_invariant(
        cold1
            == (AccountState {
                balance: 11,
                applied: 1,
            }),
        || format!("DUR-07 expected (balance=11, applied=1), observed {cold1:?}"),
    )?;

    let cmd2_id = entity
        .issue_command_id()
        .await
        .map_err(|err| extract_fault_entity_error("DUR-07 issue cmd2", err))?;
    let payload2 = b"dur-07-fail-before-commit";
    controller.arm(CommitFaultMode::FailBeforeCommit);
    let uncertain2 = entity.handle_with_id(cmd2_id, payload2, Credit(13)).await;
    controller.disarm();
    assert_uncertain_store::<Instance, _>(uncertain2, cmd2_id)?;

    let rec2 = entity
        .recover(cmd2_id, payload2)
        .await
        .map_err(|err| extract_fault_entity_error("DUR-07 recover FailBeforeCommit", err))?;
    check_invariant(rec2.is_none(), || {
        format!("DUR-07 FailBeforeCommit unexpectedly recorded a receipt: {rec2:?}")
    })?;
    let retry2 = entity
        .handle_with_id(cmd2_id, payload2, Credit(13))
        .await
        .map_err(|err| extract_fault_entity_error("DUR-07 retry FailBeforeCommit", err))?;
    check_outcome_eq(
        &retry2,
        &Handled::Decided(Decision::Changed(AccountState {
            balance: 24,
            applied: 2,
        })),
        "Handled::Decided(Decision::Changed(balance=24, applied=2))",
    )?;
    Ok(cmd1_id)
}

async fn dur07_verify_conflicts<Instance: DurableInstance>(
    entity: &EntityRef<LedgerAccount>,
    controller: &CommitFaultController,
    raw_store: &Store<Instance::Backend>,
    stream: &StreamKey,
    v2: Version,
    v3: Version,
) -> LawResult<Instance> {
    let cmd3_id = entity
        .issue_command_id()
        .await
        .map_err(|err| extract_fault_entity_error("DUR-07 issue cmd3", err))?;
    let payload3 = b"dur-07-toctou-conflict";
    controller.arm(CommitFaultMode::InjectExternalConflict { amount: 7 });
    let conflict_outcome = entity.handle_with_id(cmd3_id, payload3, Credit(19)).await;
    controller.disarm();
    match conflict_outcome {
        Err(EntityError::Store(resolution))
            if matches!(
                resolution.as_ref(),
                Resolution::Conflict {
                    expected: Some(exp),
                    actual,
                } if *exp == v2 && actual.is_none_or(|act| act == v3)
            ) => {}
        Err(err) => {
            return Err(extract_fault_entity_error(
                "Err(EntityError::Store(Resolution::Conflict { expected: Some(2), actual: None | Some(3) }))",
                err,
            ));
        }
        Ok(ok) => {
            return Err(unexpected_outcome(
                "Err(EntityError::Store(Resolution::Conflict { expected: Some(2), actual: None | Some(3) }))",
                ok,
            ));
        }
    }
    let rec3 = entity
        .recover(cmd3_id, payload3)
        .await
        .map_err(|err| extract_fault_entity_error("DUR-07 recover conflicted cmd3", err))?;
    check_invariant(rec3.is_none(), || {
        format!("DUR-07 conflicted command persisted receipt: {rec3:?}")
    })?;
    entity
        .retire()
        .await
        .map_err(|err| invariant_violated(format!("DUR-07 retire after conflict: {err:?}")))?;
    let state_after = entity
        .state()
        .await
        .map_err(|err| extract_fault_entity_error("DUR-07 state after conflict", err))?;
    check_invariant(
        state_after
            == (AccountState {
                balance: 31,
                applied: 3,
            }),
        || format!("DUR-07 expected (balance=31, applied=3), observed {state_after:?}"),
    )?;

    let stale_payload = encode_credit_bytes(1)?;
    let stale_env = pending_envelope(v2)
        .event_type("Credited")
        .payload(stale_payload)
        .schema_version(SchemaVersion::INITIAL)
        .build()
        .map_err(|err| invariant_violated(format!("DUR-07 envelope build failed: {err}")))?;
    let stale_batch = PendingBatch::new(core::slice::from_ref(&stale_env))
        .ok_or_else(|| invariant_violated("DUR-07 non-empty batch failed"))?;
    match raw_store
        .raw()
        .append(stream, Some(Version::INITIAL), stale_batch)
        .await
    {
        Err(AppendError::Conflict {
            expected, actual, ..
        }) if expected == Some(Version::INITIAL) && actual.is_none_or(|act| act == v3) => Ok(()),
        Err(AppendError::NotApplied(err) | AppendError::Store(err)) => Err(store_failure(err)),
        Err(other) => Err(unexpected_outcome(
            "Err(AppendError::Conflict { expected: Some(1), actual: None | Some(3) })",
            other,
        )),
        Ok(pos) => Err(unexpected_outcome(
            "Err(AppendError::Conflict { expected: Some(1), actual: None | Some(3) })",
            format!("Ok({pos:?})"),
        )),
    }
}

async fn dur07_verify_fingerprints<Instance: DurableInstance>(
    entity: &EntityRef<LedgerAccount>,
    raw_store: &Store<Instance::Backend>,
    stream: &StreamKey,
    cmd1_id: OrdinaryCommandId,
    payload1: &'static [u8],
) -> LawResult<Instance> {
    match entity
        .handle_with_id(cmd1_id, b"dur-07-altered-payload", Credit(11))
        .await
    {
        Err(EntityError::Store(resolution))
            if matches!(
                resolution.as_ref(),
                Resolution::Retention(DeduplicationStop::ConflictingPayload)
            ) => {}
        Err(err) => {
            return Err(extract_fault_entity_error(
                "Err(EntityError::Store(Resolution::Retention(DeduplicationStop::ConflictingPayload)))",
                err,
            ));
        }
        Ok(ok) => {
            return Err(unexpected_outcome(
                "Err(EntityError::Store(Resolution::Retention(DeduplicationStop::ConflictingPayload)))",
                ok,
            ));
        }
    }
    let state_after_conflict = entity
        .state()
        .await
        .map_err(|err| extract_fault_entity_error("DUR-07 state after conflicting payload", err))?;
    check_invariant(
        state_after_conflict
            == (AccountState {
                balance: 31,
                applied: 3,
            }),
        || {
            format!(
                "DUR-07 conflicting payload mutated state: expected (31, 3), observed {state_after_conflict:?}"
            )
        },
    )?;

    let live_policy = raw_store
        .raw()
        .read_policy(stream, None)
        .await
        .map_err(inbox_failure)?;
    let policy_rev = live_policy
        .policy
        .as_ref()
        .map(|policy| policy.revision)
        .ok_or_else(|| invariant_violated("DUR-07 missing stream policy"))?;
    let live_epoch = live_policy
        .epoch
        .ok_or_else(|| invariant_violated("DUR-07 missing stream authority epoch"))?;

    let offer1 = CommandOffer::new(cmd1_id, Bytes::from_static(payload1));
    let exact_key = ledger::key(stream, &offer1);
    let mut wrong_fp_key = exact_key;
    wrong_fp_key.fingerprint[0] ^= 0xFF;

    dur07_probe_direct_fingerprint_and_replay::<Instance>(
        raw_store,
        stream,
        policy_rev,
        live_epoch,
        live_policy.head,
        exact_key,
        wrong_fp_key,
    )
    .await
}

async fn dur07_probe_direct_fingerprint_and_replay<Instance: DurableInstance>(
    raw_store: &Store<Instance::Backend>,
    stream: &StreamKey,
    policy_rev: PolicyRevision,
    live_epoch: NonZeroU64,
    head: Option<Version>,
    exact_key: CommandKey,
    wrong_fp_key: CommandKey,
) -> LawResult<Instance> {
    let direct_lookup = raw_store
        .raw()
        .lookup_command(stream, wrong_fp_key)
        .await
        .map_err(inbox_failure)?;
    if !matches!(direct_lookup, CommandLookup::FingerprintMismatch) {
        return Err(unexpected_outcome(
            "CommandLookup::FingerprintMismatch from lookup_command",
            command_lookup_label(&direct_lookup),
        ));
    }

    let policy_with_lookup = raw_store
        .raw()
        .read_policy(stream, Some(wrong_fp_key))
        .await
        .map_err(inbox_failure)?;
    if !matches!(
        policy_with_lookup.command,
        Some(CommandLookup::FingerprintMismatch)
    ) {
        let observed = policy_with_lookup
            .command
            .as_ref()
            .map_or("None", command_lookup_label);
        return Err(unexpected_outcome(
            "Some(CommandLookup::FingerprintMismatch) from read_policy",
            observed,
        ));
    }

    // Event-bearing + receipt-bearing wrong-fingerprint guarded commit probe.
    dur07_probe_guarded_fp_commits::<Instance>(
        raw_store,
        stream,
        policy_rev,
        live_epoch,
        head,
        wrong_fp_key,
    )
    .await?;

    // Direct exact-key TOCTOU replay probe on commit_guarded.
    let exact_replay_write = GuardedWrite {
        key: exact_key,
        epoch: live_epoch,
        expected: head,
        events: None,
        record: None,
    };
    match raw_store
        .raw()
        .commit_guarded(stream, Some(policy_rev), exact_replay_write)
        .await
    {
        Ok(GuardedCommit::Checked(CommandCommit::Replayed(_))) => {}
        Err(AppendError::NotApplied(err) | AppendError::Store(err)) => {
            return Err(store_failure(err));
        }
        Ok(other) => {
            return Err(unexpected_outcome(
                "Ok(GuardedCommit::Checked(CommandCommit::Replayed(_)))",
                guarded_commit_label(&other),
            ));
        }
        Err(other) => {
            return Err(unexpected_outcome(
                "Ok(GuardedCommit::Checked(CommandCommit::Replayed(_)))",
                other,
            ));
        }
    }

    let envelopes = read_stream_envelopes::<Instance>(raw_store, stream).await?;
    check_invariant(envelopes.len() == 3, || {
        format!(
            "DUR-07 fingerprint/replay probes mutated stream length: expected 3, observed {}",
            envelopes.len()
        )
    })
}

async fn dur07_probe_guarded_fp_commits<Instance: DurableInstance>(
    raw_store: &Store<Instance::Backend>,
    stream: &StreamKey,
    policy_rev: PolicyRevision,
    live_epoch: NonZeroU64,
    head: Option<Version>,
    wrong_fp_key: CommandKey,
) -> LawResult<Instance> {
    let next_version = match head {
        Some(prev) => prev
            .next()
            .ok_or_else(|| invariant_violated("DUR-07 head version overflowed"))?,
        None => Version::INITIAL,
    };
    let probe_env = pending_envelope(next_version)
        .event_type("Credited")
        .payload(encode_credit_bytes(55)?)
        .schema_version(SchemaVersion::INITIAL)
        .build()
        .map_err(|err| invariant_violated(format!("DUR-07 fp probe envelope failed: {err}")))?;
    let probe_batch = PendingBatch::new(core::slice::from_ref(&probe_env))
        .ok_or_else(|| invariant_violated("DUR-07 fp probe batch was empty"))?;
    let outcome_bytes = probe_outcome(b"dur-07-fp-probe")?;
    let event_fp_write = GuardedWrite {
        key: wrong_fp_key,
        epoch: live_epoch,
        expected: head,
        events: Some(probe_batch),
        record: Some(outcome_bytes.clone()),
    };
    assert_guarded_fingerprint_mismatch::<Instance>(
        raw_store
            .raw()
            .commit_guarded(stream, Some(policy_rev), event_fp_write)
            .await,
    )?;

    let noop_fp_write = GuardedWrite {
        key: wrong_fp_key,
        epoch: live_epoch,
        expected: head,
        events: None,
        record: Some(outcome_bytes),
    };
    assert_guarded_fingerprint_mismatch::<Instance>(
        raw_store
            .raw()
            .commit_guarded(stream, Some(policy_rev), noop_fp_write)
            .await,
    )
}

fn assert_guarded_fingerprint_mismatch<Instance: DurableInstance>(
    result: GuardedCommitResult<Instance>,
) -> LawResult<Instance> {
    match result {
        Ok(GuardedCommit::Checked(CommandCommit::FingerprintMismatch)) => Ok(()),
        Err(AppendError::NotApplied(err) | AppendError::Store(err)) => Err(store_failure(err)),
        Ok(other) => Err(unexpected_outcome(
            "Ok(GuardedCommit::Checked(CommandCommit::FingerprintMismatch))",
            guarded_commit_label(&other),
        )),
        Err(other) => Err(unexpected_outcome(
            "Ok(GuardedCommit::Checked(CommandCommit::FingerprintMismatch))",
            other,
        )),
    }
}

fn is_injected_uncertainty(cause: &SharedError) -> bool {
    matches!(
        cause.downcast_ref::<CommitFaultError>(),
        Some(CommitFaultError::InjectedUncertainty)
    )
}

fn assert_uncertain_store<Instance: DurableInstance, Output: core::fmt::Debug>(
    result: Result<Output, EntityError<LedgerAccount>>,
    expected_cmd: OrdinaryCommandId,
) -> LawResult<Instance> {
    match result {
        Err(EntityError::Uncertain {
            command,
            cause: Uncertainty::Store(append_err),
        }) if command == expected_cmd
            && matches!(
                &*append_err,
                AppendError::Store(cause) if is_injected_uncertainty(cause)
            ) =>
        {
            Ok(())
        }
        Err(err) => Err(extract_fault_entity_error(
            "Err(EntityError::Uncertain { command, cause: Uncertainty::Store(InjectedUncertainty) })",
            err,
        )),
        Ok(ok) => Err(unexpected_outcome(
            "Err(EntityError::Uncertain { command, cause: Uncertainty::Store(InjectedUncertainty) })",
            ok,
        )),
    }
}
