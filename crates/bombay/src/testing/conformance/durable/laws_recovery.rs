//! Recovery and schema-evolution durable conformance laws:
//! `DUR-09` (crash/reopen durability) and `DUR-10` (schema upcasting and quarantine).

use core::num::{NonZeroU32, NonZeroU64};

use mnesis::Version;
use mnesis_store::bytes::Bytes;
use mnesis_store::{
    AppendError, JsonCodec, PendingBatch, RawEventStore, SchemaVersion, StreamKey, pending_envelope,
};

use crate::durable::{
    Accepted, CommandGeneration, Decision, EntityError, Handled, HostingEpoch, IncompatibleEvent,
    OrdinaryCommandId, Recorded, Resolution,
};
use crate::ports::job::{JobId, JobOutcome, ManualPersistentClock};

use super::jobs::{
    CLOCK_START, QueueScene, QueueSetup, WorkerScript, await_jobs, conformance_clock, job_status,
    with_queue,
};
use super::laws_core::encode_credit_bytes;
use super::model::{
    AccountState, Credit, LedgerAccount, LegacyAccount, LegacyDeposit, NoOpCommand, SetTimer,
    TimerPlan, V2UpcastCodec,
};
use super::{
    DurableConformanceFailure, DurableInstance, DurableLaw, LawResult, check_invariant,
    check_outcome_eq, extract_entity_error, invariant_violated, store_failure, unexpected_outcome,
    with_aggregate_codec, with_app,
};

const FIRST_GENERATION: CommandGeneration = CommandGeneration::new(NonZeroU64::MIN);
const SCHEMA_V2: SchemaVersion = SchemaVersion::new(const { NonZeroU32::MIN.saturating_add(1) });

// =============================================================================
// DUR-09: Crash/Fsync Durability Across Full Store Close & Reopen
// =============================================================================

struct Dur09PhaseOne {
    cmd_id: OrdinaryCommandId,
    noop_id: OrdinaryCommandId,
    epoch_one: HostingEpoch,
    job: Dur09Job,
}

/// The timer job the account's event asked for.
#[derive(Debug, Eq, PartialEq)]
struct Dur09Job {
    id: JobId,
    payload: Vec<u8>,
}

const DUR09_CMD_PAYLOAD: &[u8] = b"dur-09-primary-credit";
const DUR09_NOOP_PAYLOAD: &[u8] = b"dur-09-noop-receipt";

pub(super) async fn verify_dur09<Instance: DurableInstance>(
    instance: &Instance,
) -> LawResult<Instance> {
    let entity_id = String::from("dur-09-account");
    let clock = conformance_clock();
    let phase_one = dur09_seed_phase(instance, &entity_id, &clock).await?;
    dur09_verify_reopen(instance, &entity_id, &clock, &phase_one).await
}

fn dur09_queue(clock: &ManualPersistentClock) -> QueueSetup {
    QueueSetup {
        clock: clock.clone(),
        script: WorkerScript::Report(JobOutcome::Done),
    }
}

async fn dur09_seed_phase<Instance: DurableInstance>(
    instance: &Instance,
    entity_id: &str,
    clock: &ManualPersistentClock,
) -> LawResult<Instance, Dur09PhaseOne> {
    with_queue(instance, dur09_queue(clock), async |scene| {
        let entity = scene.ledger.get(entity_id.to_owned());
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

        let timer = entity
            .handle(SetTimer {
                amount: 5,
                plan: TimerPlan::Once {
                    due: CLOCK_START + 60_000,
                },
            })
            .await
            .map_err(|err| extract_entity_error("DUR-09 set timer", err))?;
        check_outcome_eq(
            &timer,
            &Decision::Changed(AccountState {
                balance: 40,
                applied: 2,
            }),
            "Decision::Changed(40, 2)",
        )?;

        Ok(Dur09PhaseOne {
            cmd_id,
            noop_id,
            epoch_one,
            job: dur09_expect_job::<Instance>(&scene).await?,
        })
    })
    .await
}

async fn dur09_verify_reopen<Instance: DurableInstance>(
    instance: &Instance,
    entity_id: &str,
    clock: &ManualPersistentClock,
    phase_one: &Dur09PhaseOne,
) -> LawResult<Instance> {
    with_queue(instance, dur09_queue(clock), async |scene| {
        let entity = scene.ledger.get(entity_id.to_owned());
        let expected_state = AccountState {
            balance: 40,
            applied: 2,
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

        let job = dur09_expect_job::<Instance>(&scene).await?;
        check_invariant(job == phase_one.job, || {
            format!(
                "DUR-09 job did not survive reopen: expected {:?}, observed {job:?}",
                phase_one.job
            )
        })
    })
    .await
}

async fn dur09_expect_job<Instance: DurableInstance>(
    scene: &QueueScene<Instance::Backend>,
) -> LawResult<Instance, Dur09Job> {
    let ids =
        await_jobs::<Instance, _>(&scene.store, DurableLaw::Dur09CrashReopenRecovery, 1).await?;
    let [id] = <[JobId; 1]>::try_from(ids)
        .map_err(|ids| invariant_violated(format!("DUR-09 expected one job, observed {ids:?}")))?;
    let status =
        job_status::<Instance>(&scene.queue, DurableLaw::Dur09CrashReopenRecovery, &id).await?;
    let payload = status
        .payload()
        .map(<[u8]>::to_vec)
        .ok_or_else(|| invariant_violated("DUR-09 scheduled job has no payload"))?;
    Ok(Dur09Job { id, payload })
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
            Err(AppendError::NotApplied(err) | AppendError::Store(err)) => {
                return Err(store_failure(err));
            }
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
            Err(AppendError::NotApplied(err) | AppendError::Store(err)) => {
                return Err(store_failure(err));
            }
            Err(other) => return Err(unexpected_outcome("Ok(position) on corrupt append", other)),
        }
        assert_quarantined_decode(corrupt_entity.state().await, corrupt_bytes)?;
        assert_quarantined_decode(corrupt_entity.handle(Credit(1)).await, corrupt_bytes)
    })
    .await
}

fn assert_quarantined_future_schema<SetupError, StoreError, Output>(
    result: Result<Output, EntityError<LedgerAccount>>,
    expected_payload: &[u8],
) -> Result<(), DurableConformanceFailure<SetupError, StoreError>>
where
    Output: core::fmt::Debug,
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

fn assert_quarantined_decode<SetupError, StoreError, Output>(
    result: Result<Output, EntityError<LedgerAccount>>,
    expected_payload: &[u8],
) -> Result<(), DurableConformanceFailure<SetupError, StoreError>>
where
    Output: core::fmt::Debug,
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
