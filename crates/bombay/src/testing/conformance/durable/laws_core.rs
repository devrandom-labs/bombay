//! Core durable storage and runtime conformance laws:
//! `DUR-05`, `DUR-07`, `DUR-09`, and `DUR-10`.

use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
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
    Accepted, CommandGeneration, CommandOffer, Decision, DeduplicationStop, EntityError, EntityRef,
    Handled, HostingEpoch, IncompatibleEvent, OrdinaryCommandId, Recorded, Resolution, Uncertainty,
    ledger,
};
use crate::ports::outbox::{
    OutboxDraft, OutboxPort, OutboxTime, OwnedOutboxRoute, OwnedStreamScope, PublicationAck,
};
use crate::ports::reminder::{PersistentTimestamp, ReminderDraft, ReminderPort, ReminderSchedule};

use super::model::{
    AccountState, CommitFaultController, CommitFaultError, CommitFaultMode, CommitFaultStore,
    Credit, Debit, DoubleCredit, InsufficientBalance, LedgerAccount, LedgerEvent, LegacyAccount,
    LegacyDeposit, NoOpCommand, V2UpcastCodec,
};
use super::{
    DurableConformanceFailure, DurableInstance, FaultEntityResult, GuardedCommitResult, LawResult,
    check_invariant, check_outcome_eq, extract_entity_error, extract_fault_entity_error,
    invariant_violated, map_outbox_error, map_reminder_error, store_failure, unexpected_outcome,
    with_aggregate_codec, with_app, with_commit_fault_apps,
};

const FIRST_GENERATION: CommandGeneration = CommandGeneration::new(NonZeroU64::MIN);
const SCHEMA_V2: SchemaVersion = SchemaVersion::new(const { NonZeroU32::MIN.saturating_add(1) });
const BATCH_LIMIT: NonZeroUsize = const { NonZeroUsize::MIN.saturating_add(7) };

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
    entity: &EntityRef<LedgerAccount, Instance::Backend>,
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
        .map_err(store_failure)?;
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
        Err(AppendError::Store(err)) => return Err(store_failure(err)),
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
    entity: &EntityRef<LedgerAccount, Instance::Backend>,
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
    entity: &EntityRef<LedgerAccount, CommitFaultStore<Instance::Backend>>,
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
    entity: &EntityRef<LedgerAccount, CommitFaultStore<Instance::Backend>>,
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
        Err(AppendError::Store(err)) => Err(store_failure(err)),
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
    entity: &EntityRef<LedgerAccount, CommitFaultStore<Instance::Backend>>,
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
        .map_err(store_failure)?;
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
        .map_err(store_failure)?;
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
        .map_err(store_failure)?;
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
        Err(AppendError::Store(err)) => return Err(store_failure(err)),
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
        Err(AppendError::Store(err)) => Err(store_failure(err)),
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

fn assert_uncertain_store<Instance: DurableInstance, Output: core::fmt::Debug>(
    result: FaultEntityResult<Instance, Output>,
    expected_cmd: OrdinaryCommandId,
) -> LawResult<Instance> {
    match result {
        Err(EntityError::Uncertain {
            command,
            cause: Uncertainty::Store(AppendError::Store(CommitFaultError::InjectedUncertainty)),
        }) if command == expected_cmd => Ok(()),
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

// =============================================================================
// DUR-09: Crash/Fsync Durability Across Full Store Close & Reopen
// =============================================================================

struct Dur09PhaseOne {
    cmd_id: OrdinaryCommandId,
    noop_id: OrdinaryCommandId,
    epoch_one: HostingEpoch,
    outbox_scope: OwnedStreamScope,
    reminder_scope: OwnedStreamScope,
}

const DUR09_CMD_PAYLOAD: &[u8] = b"dur-09-primary-credit";
const DUR09_NOOP_PAYLOAD: &[u8] = b"dur-09-noop-receipt";
const DUR09_OUTBOX_PAYLOAD: &[u8] = b"dur-09-outbox-body";
const DUR09_REMINDER_ID: &[u8] = b"dur-09-rem";
const DUR09_REMINDER_BODY: &[u8] = b"dur-09-rem-body";

pub(super) async fn verify_dur09<Instance: DurableInstance>(
    instance: &Instance,
) -> LawResult<Instance> {
    let entity_id = String::from("dur-09-account");
    let due_time = PersistentTimestamp::from_unix_millis(1_000);
    let phase_one = dur09_seed_phase(instance, &entity_id, due_time).await?;
    dur09_verify_reopen(instance, &entity_id, due_time, &phase_one).await
}

async fn dur09_seed_phase<Instance: DurableInstance>(
    instance: &Instance,
    entity_id: &str,
    due_time: PersistentTimestamp,
) -> LawResult<Instance, Dur09PhaseOne> {
    with_app(instance, async |app, _store| {
        let entity = app.entity::<LedgerAccount, _>(entity_id.to_owned());
        let cmd_id = entity
            .issue_command_id()
            .await
            .map_err(|err| extract_entity_error("DUR-09 issue cmd id", err))?;
        let committed = entity
            .handle_with_id(cmd_id, DUR09_CMD_PAYLOAD, Credit(40))
            .await
            .map_err(|err| extract_entity_error("DUR-09 commit Credit(40)", err))?;
        check_outcome_eq(
            &committed,
            &Handled::Decided(Decision::Changed(AccountState {
                balance: 40,
                applied: 1,
            })),
            "Handled::Decided(Decision::Changed(40, 1))",
        )?;
        let epoch_one = entity
            .hosting_epoch()
            .await
            .map_err(|err| extract_entity_error("DUR-09 hosting_epoch", err))?
            .ok_or_else(|| invariant_violated("DUR-09 active writer missing hosting epoch"))?;

        let noop_id = entity
            .issue_command_id()
            .await
            .map_err(|err| extract_entity_error("DUR-09 issue noop id", err))?;
        let noop = entity
            .handle_with_id(noop_id, DUR09_NOOP_PAYLOAD, NoOpCommand)
            .await
            .map_err(|err| extract_entity_error("DUR-09 commit NoOp", err))?;
        check_outcome_eq(
            &noop,
            &Handled::Decided(Decision::NoOp(AccountState {
                balance: 40,
                applied: 1,
            })),
            "Handled::Decided(Decision::NoOp(40, 1))",
        )?;

        let recipient = OwnedStreamScope::new("local", "", b"dur-09-recipient".as_slice());
        let draft = OutboxDraft::new(
            OwnedOutboxRoute::Durable {
                recipient,
                acknowledgement: PublicationAck::RecipientCommitted,
            },
            DUR09_OUTBOX_PAYLOAD,
        );
        let outbox_res = entity
            .handle_with_outbox(Credit(10), &[draft])
            .await
            .map_err(|err| extract_entity_error("DUR-09 commit outbox credit", err))?;
        check_outcome_eq(
            &outbox_res,
            &Decision::Changed(AccountState {
                balance: 50,
                applied: 2,
            }),
            "Decision::Changed(50, 2)",
        )?;

        let reminder_draft = ReminderDraft::upsert(
            DUR09_REMINDER_ID,
            ReminderSchedule::Once { due: due_time },
            DUR09_REMINDER_BODY,
        )
        .map_err(|err| invariant_violated(format!("DUR-09 reminder draft invalid: {err:?}")))?;
        let rem_res = entity
            .handle_with_reminders(Credit(5), &[reminder_draft])
            .await
            .map_err(|err| extract_entity_error("DUR-09 commit reminder credit", err))?;
        check_outcome_eq(
            &rem_res,
            &Decision::Changed(AccountState {
                balance: 55,
                applied: 3,
            }),
            "Decision::Changed(55, 3)",
        )?;

        Ok(Dur09PhaseOne {
            cmd_id,
            noop_id,
            epoch_one,
            outbox_scope: entity.outbox_scope(),
            reminder_scope: entity.reminder_scope(),
        })
    })
    .await
}

async fn dur09_verify_reopen<Instance: DurableInstance>(
    instance: &Instance,
    entity_id: &str,
    due_time: PersistentTimestamp,
    phase_one: &Dur09PhaseOne,
) -> LawResult<Instance> {
    with_app(instance, async |app, _store| {
        let entity = app.entity::<LedgerAccount, _>(entity_id.to_owned());
        let expected_state = AccountState {
            balance: 55,
            applied: 3,
        };
        let cold_state = entity
            .state()
            .await
            .map_err(|err| extract_entity_error("DUR-09 cold state after reopen", err))?;
        check_invariant(cold_state == expected_state, || {
            format!(
                "DUR-09 state lost across reopen: expected {expected_state:?}, observed {cold_state:?}"
            )
        })?;

        let expected_recorded = Recorded {
            accepted: Accepted::Changed(()),
            version: Some(Version::INITIAL),
        };
        let recovered = entity
            .recover(phase_one.cmd_id, DUR09_CMD_PAYLOAD)
            .await
            .map_err(|err| extract_entity_error("DUR-09 recover after reopen", err))?;
        check_outcome_eq(
            &recovered,
            &Some(expected_recorded),
            "Some(Recorded { accepted: Changed(()), version: Some(1) })",
        )?;

        let recovered_noop = entity
            .recover(phase_one.noop_id, DUR09_NOOP_PAYLOAD)
            .await
            .map_err(|err| extract_entity_error("DUR-09 recover NoOp after reopen", err))?;
        check_outcome_eq(
            &recovered_noop,
            &Some(Recorded {
                accepted: Accepted::NoOp(()),
                version: Some(Version::INITIAL),
            }),
            "Some(Recorded { accepted: NoOp(()), version: Some(1) })",
        )?;

        let retry = entity
            .handle_with_id(phase_one.cmd_id, DUR09_CMD_PAYLOAD, Credit(40))
            .await
            .map_err(|err| extract_entity_error("DUR-09 retry after reopen", err))?;
        check_outcome_eq(
            &retry,
            &Handled::Recorded(expected_recorded),
            "Handled::Recorded after reopen",
        )?;
        let state_after_retry = entity
            .state()
            .await
            .map_err(|err| extract_entity_error("DUR-09 state after retry", err))?;
        check_invariant(state_after_retry == expected_state, || {
            format!("DUR-09 retry mutated state across reopen: {state_after_retry:?}")
        })?;

        let epoch_two = entity
            .activate()
            .await
            .map_err(|err| extract_entity_error("DUR-09 activate after reopen", err))?;
        check_invariant(epoch_two > phase_one.epoch_one, || {
            format!(
                "DUR-09 epoch did not advance monotonically across reopen: {epoch_two:?} <= {:?}",
                phase_one.epoch_one
            )
        })?;

        let outbox = app.outbox_for::<LedgerAccount, _>();
        let reminders = app.reminders_for::<LedgerAccount, _>();
        dur09_verify_survived_effects::<Instance>(&outbox, &reminders, phase_one, due_time).await
    })
    .await
}

async fn dur09_verify_survived_effects<Instance: DurableInstance>(
    outbox: &crate::durable::MnesisOutbox<Instance::Backend>,
    reminders: &crate::durable::MnesisReminders<Instance::Backend>,
    phase_one: &Dur09PhaseOne,
    due_time: PersistentTimestamp,
) -> LawResult<Instance> {
    let outbox_page = outbox
        .load_actionable(
            &phase_one.outbox_scope,
            OutboxTime::from_unix_millis(10_000),
            None,
            BATCH_LIMIT,
        )
        .await
        .map_err(|err| map_outbox_error("DUR-09 load outbox failed", err))?;
    check_invariant(
        outbox_page.records().len() == 1
            && outbox_page.records()[0].intent().payload() == DUR09_OUTBOX_PAYLOAD,
        || {
            format!(
                "DUR-09 outbox intent did not survive reopen: count={}",
                outbox_page.records().len()
            )
        },
    )?;

    let reminder_page = reminders
        .load_actionable(&phase_one.reminder_scope, due_time, None, BATCH_LIMIT)
        .await
        .map_err(|err| map_reminder_error("DUR-09 load reminders failed", err))?;
    check_invariant(
        reminder_page.records().len() == 1
            && reminder_page.records()[0].payload() == DUR09_REMINDER_BODY,
        || {
            format!(
                "DUR-09 reminder did not survive reopen: count={}",
                reminder_page.records().len()
            )
        },
    )
}

// =============================================================================
// DUR-10: Deterministic Schema Upcasting & Incompatible-Event Quarantine
// =============================================================================

pub(super) async fn verify_dur10<Instance: DurableInstance>(
    instance: &Instance,
) -> LawResult<Instance> {
    dur10_verify_upcast(instance).await?;
    dur10_verify_quarantines(instance).await
}

async fn dur10_verify_upcast<Instance: DurableInstance>(
    instance: &Instance,
) -> LawResult<Instance> {
    let upcast_id = String::from("dur-10-upcast");

    with_aggregate_codec(
        instance,
        LegacyAccount,
        JsonCodec::default(),
        async |app, _store| {
            let entity = app.entity::<LegacyAccount, _>(upcast_id.clone());
            let decision = entity
                .handle(LegacyDeposit(42))
                .await
                .map_err(|err| extract_entity_error("DUR-10 commit LegacyDeposit(42)", err))?;
            if !matches!(decision, Decision::Changed(ref state) if state.balance == 42) {
                return Err(unexpected_outcome(
                    "Decision::Changed(balance=42)",
                    decision,
                ));
            }
            Ok(())
        },
    )
    .await?;

    with_aggregate_codec(
        instance,
        LedgerAccount,
        V2UpcastCodec::default(),
        async |app, _store| {
            let entity = app.entity::<LedgerAccount, _>(upcast_id.clone());
            let hydrated = entity
                .state()
                .await
                .map_err(|err| extract_entity_error("DUR-10 upcasted state read", err))?;
            check_invariant(
                hydrated
                    == (AccountState {
                        balance: 42,
                        applied: 1,
                    }),
                || format!("DUR-10 upcasted state mismatch: observed {hydrated:?}"),
            )?;
            let follow = entity
                .handle(Credit(8))
                .await
                .map_err(|err| extract_entity_error("DUR-10 post-upcast Credit(8)", err))?;
            check_outcome_eq(
                &follow,
                &Decision::Changed(AccountState {
                    balance: 50,
                    applied: 2,
                }),
                "Decision::Changed(50, 2)",
            )
        },
    )
    .await
}

async fn dur10_verify_quarantines<Instance: DurableInstance>(
    instance: &Instance,
) -> LawResult<Instance> {
    with_app(instance, async |app, store| {
        let future_id = String::from("dur-10-future");
        let future_stream = StreamKey::from_slice(future_id.as_bytes());
        let future_entity = app.entity::<LedgerAccount, _>(future_id);
        future_entity
            .advance_window(FIRST_GENERATION, None)
            .await
            .map_err(|err| extract_entity_error("DUR-10 open future window", err))?;

        let valid_json = encode_credit_bytes(99)?;
        let expected_future_bytes = valid_json.clone();
        let future_env = pending_envelope(Version::INITIAL)
            .event_type("Credited")
            .payload(valid_json)
            .schema_version(SCHEMA_V2)
            .build()
            .map_err(|err| invariant_violated(format!("DUR-10 future envelope failed: {err}")))?;
        let future_batch = PendingBatch::new(core::slice::from_ref(&future_env))
            .ok_or_else(|| invariant_violated("DUR-10 non-empty future batch"))?;
        match store.raw().append(&future_stream, None, future_batch).await {
            Ok(_) => {}
            Err(AppendError::Store(err)) => return Err(store_failure(err)),
            Err(other) => return Err(unexpected_outcome("Ok(position) on future append", other)),
        }
        assert_quarantined_future_schema(
            future_entity.state().await,
            expected_future_bytes.as_ref(),
        )?;
        assert_quarantined_future_schema(
            future_entity.handle(Credit(1)).await,
            expected_future_bytes.as_ref(),
        )?;

        let corrupt_id = String::from("dur-10-corrupt");
        let corrupt_stream = StreamKey::from_slice(corrupt_id.as_bytes());
        let corrupt_entity = app.entity::<LedgerAccount, _>(corrupt_id);
        corrupt_entity
            .advance_window(FIRST_GENERATION, None)
            .await
            .map_err(|err| extract_entity_error("DUR-10 open corrupt window", err))?;

        let corrupt_bytes = b"{not valid json";
        let corrupt_env = pending_envelope(Version::INITIAL)
            .event_type("Credited")
            .payload(Bytes::from_static(corrupt_bytes))
            .schema_version(SchemaVersion::INITIAL)
            .build()
            .map_err(|err| invariant_violated(format!("DUR-10 corrupt envelope failed: {err}")))?;
        let corrupt_batch = PendingBatch::new(core::slice::from_ref(&corrupt_env))
            .ok_or_else(|| invariant_violated("DUR-10 non-empty corrupt batch"))?;
        match store
            .raw()
            .append(&corrupt_stream, None, corrupt_batch)
            .await
        {
            Ok(_) => {}
            Err(AppendError::Store(err)) => return Err(store_failure(err)),
            Err(other) => return Err(unexpected_outcome("Ok(position) on corrupt append", other)),
        }
        assert_quarantined_decode(corrupt_entity.state().await, corrupt_bytes)?;
        assert_quarantined_decode(corrupt_entity.handle(Credit(1)).await, corrupt_bytes)
    })
    .await
}

fn assert_quarantined_future_schema<SetupError, StoreError, Output, Backend>(
    result: Result<
        Output,
        EntityError<Backend, LedgerAccount, JsonCodec, core::convert::Infallible>,
    >,
    expected_payload: &[u8],
) -> Result<(), DurableConformanceFailure<SetupError, StoreError>>
where
    Output: core::fmt::Debug,
    Backend: RawEventStore<Error = StoreError>,
{
    match result {
        Err(EntityError::Store(resolution))
            if matches!(resolution.as_ref(), Resolution::Quarantined(_)) =>
        {
            let Resolution::Quarantined(quarantine) = *resolution else {
                return Err(invariant_violated("DUR-10 quarantine match invariant"));
            };
            if !matches!(quarantine.cause(), IncompatibleEvent::FutureSchema) {
                return Err(unexpected_outcome(
                    "IncompatibleEvent::FutureSchema",
                    quarantine.cause(),
                ));
            }
            check_invariant(
                quarantine.original().schema_version() == SCHEMA_V2.get(),
                || {
                    format!(
                        "DUR-10 expected quarantined schema_version=2, observed {}",
                        quarantine.original().schema_version()
                    )
                },
            )?;
            check_invariant(quarantine.original().payload() == expected_payload, || {
                String::from("DUR-10 future-schema quarantine altered original payload bytes")
            })
        }
        Err(err) => Err(extract_entity_error(
            "Err(EntityError::Store(Resolution::Quarantined(FutureSchema)))",
            err,
        )),
        Ok(ok) => Err(unexpected_outcome(
            "Err(EntityError::Store(Resolution::Quarantined(FutureSchema)))",
            ok,
        )),
    }
}

fn assert_quarantined_decode<SetupError, StoreError, Output, Backend>(
    result: Result<
        Output,
        EntityError<Backend, LedgerAccount, JsonCodec, core::convert::Infallible>,
    >,
    expected_payload: &[u8],
) -> Result<(), DurableConformanceFailure<SetupError, StoreError>>
where
    Output: core::fmt::Debug,
    Backend: RawEventStore<Error = StoreError>,
{
    match result {
        Err(EntityError::Store(resolution))
            if matches!(resolution.as_ref(), Resolution::Quarantined(_)) =>
        {
            let Resolution::Quarantined(quarantine) = *resolution else {
                return Err(invariant_violated("DUR-10 quarantine match invariant"));
            };
            if !matches!(quarantine.cause(), IncompatibleEvent::Decode(_)) {
                return Err(unexpected_outcome(
                    "IncompatibleEvent::Decode",
                    quarantine.cause(),
                ));
            }
            check_invariant(quarantine.original().payload() == expected_payload, || {
                String::from("DUR-10 decode quarantine altered original payload bytes")
            })
        }
        Err(err) => Err(extract_entity_error(
            "Err(EntityError::Store(Resolution::Quarantined(Decode)))",
            err,
        )),
        Ok(ok) => Err(unexpected_outcome(
            "Err(EntityError::Store(Resolution::Quarantined(Decode)))",
            ok,
        )),
    }
}
