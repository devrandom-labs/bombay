//! Durable job conformance laws: `JOB-01` to `JOB-08`.

use core::num::{NonZeroU32, NonZeroU64};
use core::time::Duration;

use mnesis::Version;
use mnesis_store::StreamKey;
use mnesis_store::inbox::PolicyInbox;
use mnesis_store::table::TableEntry;
use tokio::time::{Instant, sleep};

use crate::domain::durable::JobPhase;
use crate::durable::{
    Accepted, Decision, DeduplicationStop, Enqueued, EntityError, EntityRef, Handled, JobDraft,
    JobQueue, JobRefusal, OrdinaryCommandId, Recorded, Resolution,
};
use crate::ports::job::{
    DiscardReason, EventOrigin, JobId, JobOrigin, JobOutcome, ManualPersistentClock, Occurrence,
    PriorAttempt,
};

use super::commit_fault::CommitFaultController;
use super::jobs::{
    AttemptLog, AwaitedPhase, CLOCK_START, LedgerQueue, LedgerTask, MAX_ATTEMPTS, QueueScene,
    QueueSetup, SeenAttempt, WorkerScript, advance_clock, await_empty_table, await_jobs,
    await_phase, conformance_clock, job_status, outlast_lease, queue_failure, refuse_stale_write,
    rows_due_at, stored_jobs, stored_row, with_held_queue, with_queue,
};
use super::model::{
    AccountState, ClearTimer, Credit, InsufficientBalance, LedgerAccount, OrderTransfers, SetTimer,
    TimerPlan,
};
use super::{
    DurableConformanceFailure, DurableInstance, DurableLaw, LawFailure, LawResult, check_invariant,
    check_outcome_eq, extract_entity_error, extract_fault_entity_error, inbox_failure,
    invariant_violated, unexpected_outcome,
};

const HANG: WorkerScript = WorkerScript::Hang;
const FINISH: WorkerScript = WorkerScript::Report(JobOutcome::Done);

fn setup(clock: &ManualPersistentClock, script: WorkerScript) -> QueueSetup {
    QueueSetup {
        clock: clock.clone(),
        script,
    }
}

/// Enqueue one independent job and return its id.
async fn enqueue_one<Instance: DurableInstance>(
    queue: &JobQueue<LedgerQueue>,
    amount: u64,
) -> LawResult<Instance, JobId> {
    match queue
        .enqueue(JobDraft::new(LedgerTask { amount }))
        .await
        .map_err(|err| queue_failure("enqueue", err))?
    {
        Enqueued::Created(id) => Ok(id),
        other => Err(unexpected_outcome("Enqueued::Created", other)),
    }
}

/// Require that the row says `attempt` is running, as the claim promised.
async fn expect_running<Instance: DurableInstance>(
    queue: &JobQueue<LedgerQueue>,
    law: DurableLaw,
    seen: &SeenAttempt,
) -> LawResult<Instance> {
    let status = job_status::<Instance>(queue, law, &seen.id).await?;
    let row = status.row().fields();
    if !matches!(row.phase, JobPhase::Running { .. }) || row.attempt != seen.attempt.get() {
        return Err(unexpected_outcome(
            "JobPhase::Running under the claim that started the attempt",
            row,
        ));
    }
    check_invariant(status.payload() == Some(seen.payload.as_slice()), || {
        format!("{law} running job does not keep the payload its worker received")
    })
}

// =============================================================================
// JOB-01: A Job Exists Exactly When Its Command Committed
// =============================================================================

const JOB01: DurableLaw = DurableLaw::Job01AtomicEnqueue;
const JOB01_PAYLOAD: &[u8] = b"job-01-order";
const JOB01_ORDER: OrderTransfers = OrderTransfers {
    first: 30,
    second: 20,
};
const JOB01_STATE: AccountState = AccountState {
    balance: 100,
    applied: 2,
};

struct Job01Seed {
    command: OrdinaryCommandId,
    /// In event order.
    attempts: [SeenAttempt; 2],
}

/// Runs one job law. Every other law belongs to a sibling module, and this refuses it.
pub(super) async fn verify<Instance: DurableInstance>(
    law: DurableLaw,
    instance: &Instance,
) -> LawResult<Instance> {
    match law {
        DurableLaw::Job01AtomicEnqueue => verify_job01(instance).await,
        DurableLaw::Job02AtomicScheduleAndCancel => verify_job02(instance).await,
        DurableLaw::Job03LapsedClaimIsRunOnce => verify_job03(instance).await,
        DurableLaw::Job04CrashSafeClaims => verify_job04(instance).await,
        DurableLaw::Job05RecipientDeduplication => verify_job05(instance).await,
        DurableLaw::Job06RetryBudgetAndDiscard => verify_job06(instance).await,
        DurableLaw::Job07SupersededSelfJobRefused => verify_job07(instance).await,
        DurableLaw::Job08MissedOccurrences => verify_job08(instance).await,
        other => Err(invariant_violated(format!("{other:?} is not a job law"))),
    }
}

async fn verify_job01<Instance: DurableInstance>(instance: &Instance) -> LawResult<Instance> {
    let clock = conformance_clock();
    let entity_id = String::from("job-01-origin");
    let seed = with_queue(instance, setup(&clock, HANG), async |mut scene| {
        let entity = scene.ledger.get(entity_id.clone());
        job01_assert_refusals::<Instance>(&entity).await?;
        job01_seed::<Instance>(&entity, &mut scene).await
    })
    .await?;
    with_queue(instance, setup(&clock, HANG), async |scene| {
        let entity = scene.ledger.get(entity_id.clone());
        job01_verify_reopen::<Instance>(&entity, scene, &seed).await
    })
    .await
}

/// A rejected command and an accepted one without events ask for no job.
async fn job01_assert_refusals<Instance: DurableInstance>(
    entity: &EntityRef<LedgerAccount>,
) -> LawResult<Instance> {
    let rejected = entity
        .handle(JOB01_ORDER)
        .await
        .map_err(|err| extract_entity_error("JOB-01 uncovered order", err))?;
    check_outcome_eq(
        &rejected,
        &Decision::Rejected(InsufficientBalance {
            balance: 0,
            requested: 30,
        }),
        "Decision::Rejected(InsufficientBalance { balance: 0, requested: 30 })",
    )?;
    let empty = entity
        .handle(OrderTransfers {
            first: 0,
            second: 0,
        })
        .await
        .map_err(|err| extract_entity_error("JOB-01 empty order", err))?;
    check_outcome_eq(
        &empty,
        &Decision::NoOp(AccountState {
            balance: 0,
            applied: 0,
        }),
        "Decision::NoOp(0, 0)",
    )
}

async fn job01_seed<Instance: DurableInstance>(
    entity: &EntityRef<LedgerAccount>,
    scene: &mut QueueScene<Instance::Backend>,
) -> LawResult<Instance, Job01Seed> {
    let _ = entity
        .handle(Credit(100))
        .await
        .map_err(|err| extract_entity_error("JOB-01 fund account", err))?;
    let command = entity
        .issue_command_id()
        .await
        .map_err(|err| extract_entity_error("JOB-01 issue command id", err))?;
    let ordered = entity
        .handle_with_id(command, JOB01_PAYLOAD, JOB01_ORDER)
        .await
        .map_err(|err| extract_entity_error("JOB-01 order transfers", err))?;
    check_outcome_eq(
        &ordered,
        &Handled::Decided(Decision::Changed(JOB01_STATE)),
        "Handled::Decided(Decision::Changed(100, 2))",
    )?;

    let jobs = await_jobs::<Instance, _>(&scene.store, JOB01, 2).await?;
    let one = scene.attempts.next(JOB01).await?;
    let other = scene.attempts.next(JOB01).await?;
    let attempts = if event_index(&one) <= event_index(&other) {
        [one, other]
    } else {
        [other, one]
    };
    let mut started = attempts.each_ref().map(|seen| seen.id);
    started.sort_unstable();
    check_invariant(jobs == started, || {
        format!("{JOB01} stored jobs {jobs:?} are not the jobs that ran {started:?}")
    })?;
    for ((index, amount), seen) in [(0, JOB01_ORDER.first), (1, JOB01_ORDER.second)]
        .into_iter()
        .zip(&attempts)
    {
        let expected = JobOrigin::Event(EventOrigin::new(
            entity_stream("job-01-origin").as_bytes(),
            const { NonZeroU64::MIN.saturating_add(1) },
            index,
        ));
        check_invariant(
            seen.origin == expected && seen.task == LedgerTask { amount },
            || format!("{JOB01} change {index} of the event became {seen:?}"),
        )?;
        expect_running::<Instance>(&scene.queue, JOB01, seen).await?;
    }
    Ok(Job01Seed { command, attempts })
}

fn event_index(seen: &SeenAttempt) -> Option<u32> {
    match &seen.origin {
        JobOrigin::Event(origin) => Some(origin.index()),
        JobOrigin::StateRow(_) | JobOrigin::Caller(_) => None,
    }
}

/// The stream of a `LedgerAccount` on a store without a namespace.
fn entity_stream(entity_id: &str) -> StreamKey {
    StreamKey::from_slice(entity_id.as_bytes())
}

async fn job01_verify_reopen<Instance: DurableInstance>(
    entity: &EntityRef<LedgerAccount>,
    mut scene: QueueScene<Instance::Backend>,
    seed: &Job01Seed,
) -> LawResult<Instance> {
    for seen in &seed.attempts {
        expect_running::<Instance>(&scene.queue, JOB01, seen).await?;
    }
    let retried = entity
        .handle_with_id(seed.command, JOB01_PAYLOAD, JOB01_ORDER)
        .await
        .map_err(|err| extract_entity_error("JOB-01 retry order", err))?;
    check_outcome_eq(
        &retried,
        &Handled::Recorded(Recorded {
            accepted: Accepted::Changed(()),
            version: Version::new(2),
        }),
        "Handled::Recorded on retry after reopen",
    )?;
    // The retry appended nothing, so the intake has no event to derive jobs from.
    let state = entity
        .state()
        .await
        .map_err(|err| extract_entity_error("JOB-01 state after retry", err))?;
    check_invariant(state == JOB01_STATE, || {
        format!("{JOB01} retry changed the account: {state:?}")
    })?;
    let jobs = stored_jobs::<Instance, _>(&scene.store).await?;
    check_invariant(jobs.len() == seed.attempts.len(), || {
        format!(
            "{JOB01} expected 2 job rows after retry, observed {}",
            jobs.len()
        )
    })?;
    scene.attempts.expect_none(JOB01)
}

// =============================================================================
// JOB-02: Atomic Schedule and Cancel of a Unique Job
// =============================================================================

const JOB02: DurableLaw = DurableLaw::Job02AtomicScheduleAndCancel;
const JOB02_PAYLOAD: &[u8] = b"job-02-timer";
const JOB02_DUE: u64 = CLOCK_START + 60_000;

const fn job02_timer() -> SetTimer {
    SetTimer {
        amount: 15,
        plan: TimerPlan::Once { due: JOB02_DUE },
    }
}

struct Job02Seed {
    command: OrdinaryCommandId,
    job: JobId,
    payload: Vec<u8>,
}

async fn verify_job02<Instance: DurableInstance>(instance: &Instance) -> LawResult<Instance> {
    let clock = conformance_clock();
    let entity_id = String::from("job-02-origin");
    let seed = with_queue(instance, setup(&clock, FINISH), async |scene| {
        let entity = scene.ledger.get(entity_id.clone());
        let command = entity
            .issue_command_id()
            .await
            .map_err(|err| extract_entity_error("JOB-02 issue command id", err))?;
        let set = entity
            .handle_with_id(command, JOB02_PAYLOAD, job02_timer())
            .await
            .map_err(|err| extract_entity_error("JOB-02 set timer", err))?;
        check_outcome_eq(
            &set,
            &Handled::Decided(Decision::Changed(AccountState {
                balance: 0,
                applied: 1,
            })),
            "Handled::Decided(Decision::Changed(0, 1))",
        )?;
        let job = only_job(await_jobs::<Instance, _>(&scene.store, JOB02, 1).await?)?;
        let payload = job02_expect_scheduled::<Instance>(&scene.queue, &job).await?;
        Ok(Job02Seed {
            command,
            job,
            payload,
        })
    })
    .await?;

    with_queue(instance, setup(&clock, FINISH), async |mut scene| {
        let entity = scene.ledger.get(entity_id.clone());
        let retried = entity
            .handle_with_id(seed.command, JOB02_PAYLOAD, job02_timer())
            .await
            .map_err(|err| extract_entity_error("JOB-02 retry timer", err))?;
        check_outcome_eq(
            &retried,
            &Handled::Recorded(Recorded {
                accepted: Accepted::Changed(()),
                version: Some(Version::INITIAL),
            }),
            "Handled::Recorded on retry after reopen",
        )?;
        let job = only_job(await_jobs::<Instance, _>(&scene.store, JOB02, 1).await?)?;
        let payload = job02_expect_scheduled::<Instance>(&scene.queue, &job).await?;
        check_invariant(job == seed.job && payload == seed.payload, || {
            format!("{JOB02} scheduled job changed across reopen: {job}")
        })?;
        let _ = entity
            .handle(ClearTimer)
            .await
            .map_err(|err| extract_entity_error("JOB-02 clear timer", err))?;
        await_empty_table::<Instance, _>(&scene.store, JOB02).await?;
        scene.attempts.expect_none(JOB02)
    })
    .await?;

    with_queue(instance, setup(&clock, FINISH), async |scene| {
        await_empty_table::<Instance, _>(&scene.store, JOB02).await
    })
    .await
}

fn only_job<SetupError, StoreError>(
    jobs: Vec<JobId>,
) -> Result<JobId, DurableConformanceFailure<SetupError, StoreError>> {
    let [job] = <[JobId; 1]>::try_from(jobs)
        .map_err(|jobs| invariant_violated(format!("expected one job, observed {jobs:?}")))?;
    Ok(job)
}

/// Require the untouched timer and return its payload.
async fn job02_expect_scheduled<Instance: DurableInstance>(
    queue: &JobQueue<LedgerQueue>,
    job: &JobId,
) -> LawResult<Instance, Vec<u8>> {
    let status = job_status::<Instance>(queue, JOB02, job).await?;
    let row = status.row().fields();
    if row.phase != JobPhase::Scheduled
        || row.due.unix_millis() != JOB02_DUE
        || row.unique.key().is_none()
    {
        return Err(unexpected_outcome(
            "JobPhase::Scheduled at the timer's due time, holding its unique key",
            row,
        ));
    }
    status
        .payload()
        .map(<[u8]>::to_vec)
        .ok_or_else(|| invariant_violated(format!("{JOB02} scheduled job has no payload")))
}

// =============================================================================
// JOB-03: A Lapsed Claim Is Run Once More
// =============================================================================

const JOB03: DurableLaw = DurableLaw::Job03LapsedClaimIsRunOnce;

/// A claim whose runner stopped, and its row as that claim wrote it.
struct OpenClaim {
    seen: SeenAttempt,
    row: TableEntry,
}

/// Enqueue one job, let a runner claim it and stop before the attempt ends.
async fn abandon_first_claim<Instance: DurableInstance>(
    instance: &Instance,
    clock: &ManualPersistentClock,
    law: DurableLaw,
) -> LawResult<Instance, OpenClaim> {
    with_queue(instance, setup(clock, HANG), async |mut scene| {
        let id = enqueue_one::<Instance>(&scene.queue, 11).await?;
        let seen = scene.attempts.next(law).await?;
        check_invariant(
            seen.id == id
                && seen.occurrence == Occurrence::Single
                && seen.attempt == NonZeroU32::MIN
                && seen.prior == PriorAttempt::Resolved,
            || format!("{law} first attempt of {id} was {seen:?}"),
        )?;
        expect_running::<Instance>(&scene.queue, law, &seen).await?;
        let row = stored_row::<Instance, _>(&scene.store, law, &id).await?;
        Ok(OpenClaim { seen, row })
    })
    .await
}

/// Require that `log` next shows attempt `number` of the abandoned job, told
/// that an earlier attempt may have had effects.
async fn expect_reclaim<Instance: DurableInstance>(
    log: &mut AttemptLog,
    law: DurableLaw,
    abandoned: &SeenAttempt,
    number: NonZeroU32,
) -> LawResult<Instance, SeenAttempt> {
    let seen = log.next(law).await?;
    check_invariant(
        seen.id == abandoned.id
            && seen.occurrence == abandoned.occurrence
            && seen.payload == abandoned.payload
            && seen.attempt == number
            && seen.prior == PriorAttempt::Unresolved,
        || format!("{law} expected unresolved attempt {number}, observed {seen:?}"),
    )?;
    Ok(seen)
}

const SECOND: NonZeroU32 = const { NonZeroU32::MIN.saturating_add(1) };

const fn settled(phase: JobPhase) -> AwaitedPhase {
    AwaitedPhase {
        phase,
        occurrence: Occurrence::Single,
    }
}

async fn verify_job03<Instance: DurableInstance>(instance: &Instance) -> LawResult<Instance> {
    let clock = conformance_clock();
    let claim = abandon_first_claim(instance, &clock, JOB03).await?;
    outlast_lease(&clock)?;
    with_queue(instance, setup(&clock, FINISH), async |mut scene| {
        expect_reclaim::<Instance>(&mut scene.attempts, JOB03, &claim.seen, SECOND).await?;
        let _ = await_phase::<Instance>(
            &scene.queue,
            JOB03,
            &claim.seen.id,
            &settled(JobPhase::Done),
        )
        .await?;
        scene.attempts.expect_none(JOB03)?;
        refuse_stale_write::<Instance, _>(&scene.store, &claim.row).await
    })
    .await
}

// =============================================================================
// JOB-04: Crash-Safe Claims and Settlements
// =============================================================================

const JOB04: DurableLaw = DurableLaw::Job04CrashSafeClaims;

async fn verify_job04<Instance: DurableInstance>(instance: &Instance) -> LawResult<Instance> {
    let clock = conformance_clock();
    let claim = abandon_first_claim(instance, &clock, JOB04).await?;

    // The lease has not lapsed, so a new runner must leave the claim alone.
    with_queue(instance, setup(&clock, FINISH), async |mut scene| {
        // A second due job proves that the runner has looked at the table.
        let probe = enqueue_one::<Instance>(&scene.queue, 1).await?;
        let seen = scene.attempts.next(JOB04).await?;
        check_invariant(seen.id == probe, || {
            format!("{JOB04} ran a job whose claim has not lapsed: {seen:?}")
        })?;
        expect_running::<Instance>(&scene.queue, JOB04, &claim.seen).await?;
        scene.attempts.expect_none(JOB04)
    })
    .await?;

    outlast_lease(&clock)?;
    with_queue(instance, setup(&clock, FINISH), async |mut scene| {
        expect_reclaim::<Instance>(&mut scene.attempts, JOB04, &claim.seen, SECOND).await?;
        await_phase::<Instance>(
            &scene.queue,
            JOB04,
            &claim.seen.id,
            &settled(JobPhase::Done),
        )
        .await
        .map(drop)
    })
    .await?;

    with_queue(instance, setup(&clock, FINISH), async |mut scene| {
        job04_expect_done::<Instance>(&scene.queue, &claim.seen.id).await?;
        // The first claim's row, offered again, would run a finished job.
        refuse_stale_write::<Instance, _>(&scene.store, &claim.row).await?;
        job04_expect_done::<Instance>(&scene.queue, &claim.seen.id).await?;
        scene.attempts.expect_none(JOB04)
    })
    .await
}

async fn job04_expect_done<Instance: DurableInstance>(
    queue: &JobQueue<LedgerQueue>,
    job: &JobId,
) -> LawResult<Instance> {
    let status = job_status::<Instance>(queue, JOB04, job).await?;
    let row = status.row().fields();
    if row.phase != JobPhase::Done {
        return Err(unexpected_outcome("JobPhase::Done after reopen", row));
    }
    check_invariant(status.payload().is_none(), || {
        format!("{JOB04} finished job still holds its payload")
    })
}

// =============================================================================
// JOB-05: A Recipient Applies One Delivery Once
// =============================================================================

const JOB05: DurableLaw = DurableLaw::Job05RecipientDeduplication;
const JOB05_ALTERED: &[u8] = b"job-05-tampered-payload";
const JOB05_STATE: AccountState = AccountState {
    balance: 25,
    applied: 1,
};
const JOB05_RECORDED: Recorded = Recorded {
    accepted: Accepted::Changed(()),
    version: Some(Version::INITIAL),
};

async fn verify_job05<Instance: DurableInstance>(instance: &Instance) -> LawResult<Instance> {
    let clock = conformance_clock();
    let recipient_id = String::from("job-05-recipient");
    let seen = with_queue(instance, setup(&clock, HANG), async |mut scene| {
        let _ = enqueue_one::<Instance>(&scene.queue, 25).await?;
        let seen = scene.attempts.next(JOB05).await?;
        let recipient = scene.ledger.get(recipient_id.clone());
        job05_deliver_warm::<Instance>(&recipient, &scene, &seen).await?;
        Ok(seen)
    })
    .await?;
    with_queue(instance, setup(&clock, HANG), async |scene| {
        job05_verify_reopen::<Instance>(&scene.ledger.get(recipient_id.clone()), &seen).await
    })
    .await
}

async fn job05_deliver_warm<Instance: DurableInstance>(
    recipient: &EntityRef<LedgerAccount>,
    scene: &QueueScene<Instance::Backend>,
    seen: &SeenAttempt,
) -> LawResult<Instance> {
    let delivery = seen.delivery(&seen.payload);
    let pristine = recipient
        .recover_job(&delivery)
        .await
        .map_err(|err| extract_entity_error("JOB-05 pristine recover", err))?;
    check_invariant(pristine.is_none(), || {
        format!("{JOB05} pristine recipient returned {pristine:?}")
    })?;
    let policy = scene
        .store
        .raw()
        .read_policy(&entity_stream("job-05-recipient"), None)
        .await
        .map_err(inbox_failure)?;
    check_invariant(
        policy.policy.is_none() && policy.epoch.is_none() && policy.head.is_none(),
        || {
            format!(
                "{JOB05} recover_job wrote to a pristine stream: epoch={:?}, head={:?}",
                policy.epoch, policy.head
            )
        },
    )?;

    let first = recipient
        .handle_job(&delivery, Credit(seen.task.amount))
        .await
        .map_err(|err| extract_entity_error("JOB-05 first delivery", err))?;
    check_outcome_eq(
        &first,
        &Handled::Decided(Decision::Changed(JOB05_STATE)),
        "Handled::Decided(Decision::Changed(25, 1))",
    )?;
    let duplicate = recipient
        .handle_job(&delivery, Credit(seen.task.amount))
        .await
        .map_err(|err| extract_entity_error("JOB-05 warm duplicate delivery", err))?;
    check_outcome_eq(
        &duplicate,
        &Handled::Recorded(JOB05_RECORDED),
        "Handled::Recorded on warm duplicate",
    )?;
    job05_expect_applied_once::<Instance>(recipient).await
}

async fn job05_verify_reopen<Instance: DurableInstance>(
    recipient: &EntityRef<LedgerAccount>,
    seen: &SeenAttempt,
) -> LawResult<Instance> {
    let delivery = seen.delivery(&seen.payload);
    let recovered = recipient
        .recover_job(&delivery)
        .await
        .map_err(|err| extract_entity_error("JOB-05 cold recover", err))?;
    check_outcome_eq(
        &recovered,
        &Some(JOB05_RECORDED),
        "Some(Recorded) for the applied delivery after reopen",
    )?;
    let duplicate = recipient
        .handle_job(&delivery, Credit(seen.task.amount))
        .await
        .map_err(|err| extract_entity_error("JOB-05 cold duplicate delivery", err))?;
    check_outcome_eq(
        &duplicate,
        &Handled::Recorded(JOB05_RECORDED),
        "Handled::Recorded on cold duplicate after reopen",
    )?;

    let refusal =
        "Err(EntityError::Store(Resolution::Retention(DeduplicationStop::ConflictingPayload)))";
    match recipient
        .handle_job(&seen.delivery(JOB05_ALTERED), Credit(seen.task.amount))
        .await
    {
        Err(EntityError::Store(resolution))
            if matches!(
                resolution.as_ref(),
                Resolution::Retention(DeduplicationStop::ConflictingPayload)
            ) => {}
        Err(err) => return Err(extract_entity_error(refusal, err)),
        Ok(applied) => return Err(unexpected_outcome(refusal, applied)),
    }
    job05_expect_applied_once::<Instance>(recipient).await
}

async fn job05_expect_applied_once<Instance: DurableInstance>(
    recipient: &EntityRef<LedgerAccount>,
) -> LawResult<Instance> {
    let state = recipient
        .state()
        .await
        .map_err(|err| extract_entity_error("JOB-05 recipient state", err))?;
    check_invariant(state == JOB05_STATE, || {
        format!("{JOB05} recipient applied the delivery again: {state:?}")
    })
}

// =============================================================================
// JOB-06: The Retry Budget Outlives Its Runners
// =============================================================================

const JOB06: DurableLaw = DurableLaw::Job06RetryBudgetAndDiscard;

async fn verify_job06<Instance: DurableInstance>(instance: &Instance) -> LawResult<Instance> {
    let clock = conformance_clock();
    let claim = abandon_first_claim(instance, &clock, JOB06).await?;
    for number in [SECOND, MAX_ATTEMPTS] {
        outlast_lease(&clock)?;
        with_queue(instance, setup(&clock, HANG), async |mut scene| {
            let seen =
                expect_reclaim::<Instance>(&mut scene.attempts, JOB06, &claim.seen, number).await?;
            expect_running::<Instance>(&scene.queue, JOB06, &seen).await
        })
        .await?;
    }

    // The budget is spent, so the next runner discards the job unrun.
    outlast_lease(&clock)?;
    with_queue(instance, setup(&clock, FINISH), async |mut scene| {
        let discarded = settled(JobPhase::Discarded(DiscardReason::AttemptsExhausted));
        let status =
            await_phase::<Instance>(&scene.queue, JOB06, &claim.seen.id, &discarded).await?;
        check_invariant(
            status.payload() == Some(claim.seen.payload.as_slice()),
            || format!("{JOB06} discarded job lost its payload"),
        )?;
        check_invariant(status.row().fields().attempt == MAX_ATTEMPTS.get(), || {
            format!(
                "{JOB06} discarded job counts {} attempts, expected {MAX_ATTEMPTS}",
                status.row().fields().attempt
            )
        })?;
        scene.attempts.expect_none(JOB06)?;
        refuse_stale_write::<Instance, _>(&scene.store, &claim.row).await
    })
    .await
}

// =============================================================================
// JOB-07: An Entity Refuses Its Own Superseded Job
// =============================================================================

const JOB07: DurableLaw = DurableLaw::Job07SupersededSelfJobRefused;
const JOB07_BEHIND: &str =
    "Err(EntityError::Store(Resolution::JobRefused(JobRefusal::IntakeBehind)))";
const JOB07_SUPERSEDED: &str =
    "Err(EntityError::Store(Resolution::JobRefused(JobRefusal::Superseded)))";

async fn verify_job07<Instance: DurableInstance>(instance: &Instance) -> LawResult<Instance> {
    let clock = conformance_clock();
    with_held_queue(
        instance,
        setup(&clock, HANG),
        async |mut scene, intake: &CommitFaultController| {
            let entity = scene.ledger.get(String::from("job-07-self"));
            let _ = entity
                .handle(SetTimer {
                    amount: 9,
                    plan: TimerPlan::Once { due: CLOCK_START },
                })
                .await
                .map_err(|err| extract_fault_entity_error("JOB-07 set timer", err))?;
            let seen = scene.attempts.next(JOB07).await?;

            // The row still says the claimed timer runs: only the held intake
            // knows that this command cancelled it.
            intake.hold_intake();
            let _ = entity
                .handle(ClearTimer)
                .await
                .map_err(|err| extract_fault_entity_error("JOB-07 clear timer", err))?;
            let behind = job07_refusal::<Instance>(&entity, &seen, JOB07_BEHIND).await?;
            check_outcome_eq(&behind, &JobRefusal::IntakeBehind, JOB07_BEHIND)?;

            intake.release_intake();
            job07_await_superseded::<Instance>(&entity, &seen).await?;
            let state = entity
                .state()
                .await
                .map_err(|err| extract_fault_entity_error("JOB-07 state", err))?;
            check_invariant(
                state
                    == AccountState {
                        balance: 0,
                        applied: 2,
                    },
                || format!("{JOB07} refused delivery changed the entity: {state:?}"),
            )
        },
    )
    .await
}

/// Deliver the timer and return how the entity refused it.
async fn job07_refusal<Instance: DurableInstance>(
    entity: &EntityRef<LedgerAccount>,
    seen: &SeenAttempt,
    expected: &'static str,
) -> LawResult<Instance, JobRefusal> {
    match entity
        .handle_job(&seen.delivery(&seen.payload), Credit(seen.task.amount))
        .await
    {
        Err(EntityError::Store(resolution)) => match *resolution {
            Resolution::JobRefused(refusal) => Ok(refusal),
            other => Err(extract_fault_entity_error(
                expected,
                EntityError::Store(Box::new(other)),
            )),
        },
        Err(err) => Err(extract_fault_entity_error(expected, err)),
        Ok(applied) => Err(unexpected_outcome(expected, applied)),
    }
}

/// Deliver again until the released intake has caught up.
async fn job07_await_superseded<Instance: DurableInstance>(
    entity: &EntityRef<LedgerAccount>,
    seen: &SeenAttempt,
) -> LawResult<Instance> {
    let released = Instant::now();
    loop {
        match job07_refusal::<Instance>(entity, seen, JOB07_SUPERSEDED).await? {
            JobRefusal::Superseded => return Ok(()),
            JobRefusal::IntakeBehind if released.elapsed() < Duration::from_secs(5) => {
                sleep(Duration::from_millis(10)).await;
            }
            JobRefusal::IntakeBehind => {
                return Err(unexpected_outcome(
                    JOB07_SUPERSEDED,
                    JobRefusal::IntakeBehind,
                ));
            }
        }
    }
}

// =============================================================================
// JOB-08: Inclusive Due Times and Missed Occurrences
// =============================================================================

const JOB08: DurableLaw = DurableLaw::Job08MissedOccurrences;
const JOB08_FIRST: u64 = CLOCK_START + 1_000;
const JOB08_PERIOD: NonZeroU64 = const { NonZeroU64::MIN.saturating_add(999) };
const JOB08_LIMIT: NonZeroU32 = SECOND;

/// The two timers after their first run.
struct Job08Timers {
    skipping: JobId,
    replaying: JobId,
}

async fn verify_job08<Instance: DurableInstance>(instance: &Instance) -> LawResult<Instance> {
    let clock = conformance_clock();
    let timers = with_queue(instance, setup(&clock, FINISH), async |mut scene| {
        job08_first_run::<Instance>(&mut scene, &clock).await
    })
    .await?;

    // Occurrences 2 to 6 of both timers fall due while nothing runs. The clock
    // stops exactly on the sixth.
    advance_clock(&clock, 5_000)?;
    with_queue(instance, setup(&clock, FINISH), async |mut scene| {
        // `Skip` runs once for all five; `Replay` runs its limit of two. Both
        // resume on the grid, at the seventh instant.
        let mut runs = Job08Runs::default();
        for _ in 0..3 {
            runs.record::<Instance>(&timers, &scene.attempts.next(JOB08).await?)?;
        }
        job08_await_next::<Instance>(&scene, &timers.skipping, 3).await?;
        job08_await_next::<Instance>(&scene, &timers.replaying, 4).await?;
        scene.attempts.expect_none(JOB08)?;

        advance_clock(&clock, 1_000)?;
        for _ in 0..2 {
            runs.record::<Instance>(&timers, &scene.attempts.next(JOB08).await?)?;
        }
        check_outcome_eq(
            &runs,
            &Job08Runs {
                skipping: vec![occurrence(2), occurrence(3)],
                replaying: vec![occurrence(2), occurrence(3), occurrence(4)],
            },
            "Skip runs occurrences [2, 3] and Replay { limit: 2 } runs [2, 3, 4]",
        )
    })
    .await
}

/// Occurrences each timer ran, in order.
#[derive(Debug, Default, Eq, PartialEq)]
struct Job08Runs {
    skipping: Vec<Occurrence>,
    replaying: Vec<Occurrence>,
}

impl Job08Runs {
    fn record<Instance: DurableInstance>(
        &mut self,
        timers: &Job08Timers,
        seen: &SeenAttempt,
    ) -> LawResult<Instance> {
        let runs = if seen.id == timers.skipping {
            &mut self.skipping
        } else if seen.id == timers.replaying {
            &mut self.replaying
        } else {
            return Err(job08_unknown_timer::<Instance>(seen));
        };
        runs.push(seen.occurrence);
        Ok(())
    }
}

fn job08_unknown_timer<Instance: DurableInstance>(seen: &SeenAttempt) -> LawFailure<Instance> {
    invariant_violated(format!("{JOB08} ran a job no timer asked for: {seen:?}"))
}

const fn occurrence(number: u64) -> Occurrence {
    match NonZeroU64::new(number) {
        Some(number) => Occurrence::Repeat(number),
        None => Occurrence::Single,
    }
}

async fn job08_first_run<Instance: DurableInstance>(
    scene: &mut QueueScene<Instance::Backend>,
    clock: &ManualPersistentClock,
) -> LawResult<Instance, Job08Timers> {
    let skipping = scene.ledger.get(String::from("job-08-skipping"));
    let replaying = scene.ledger.get(String::from("job-08-replaying"));
    for (entity, amount, plan) in [
        (
            &skipping,
            1,
            TimerPlan::SkippingMissed {
                first: JOB08_FIRST,
                period: JOB08_PERIOD,
            },
        ),
        (
            &replaying,
            2,
            TimerPlan::ReplayingMissed {
                first: JOB08_FIRST,
                period: JOB08_PERIOD,
                limit: JOB08_LIMIT,
            },
        ),
    ] {
        let _ = entity
            .handle(SetTimer { amount, plan })
            .await
            .map_err(|err| extract_entity_error("JOB-08 set timer", err))?;
    }
    let _ = await_jobs::<Instance, _>(&scene.store, JOB08, 2).await?;
    scene.attempts.expect_none(JOB08)?;

    // The due instant itself counts as due, for the store and for the queue. The
    // queue scans ahead of its clock, so only the store's own scan shows its bound.
    let due = rows_due_at::<Instance, _>(&scene.store, JOB08_FIRST).await?;
    check_invariant(due == 2, || {
        format!("{JOB08} expected 2 rows due at their own instant, observed {due}")
    })?;
    advance_clock(clock, JOB08_FIRST - CLOCK_START)?;
    let one = scene.attempts.next(JOB08).await?;
    let other = scene.attempts.next(JOB08).await?;
    check_invariant(
        one.occurrence == occurrence(1) && other.occurrence == occurrence(1),
        || format!("{JOB08} first runs were {one:?} and {other:?}"),
    )?;
    let timers = if one.task.amount == 1 {
        Job08Timers {
            skipping: one.id,
            replaying: other.id,
        }
    } else {
        Job08Timers {
            skipping: other.id,
            replaying: one.id,
        }
    };
    job08_await_next::<Instance>(scene, &timers.skipping, 2).await?;
    job08_await_next::<Instance>(scene, &timers.replaying, 2).await?;
    Ok(timers)
}

async fn job08_await_next<Instance: DurableInstance>(
    scene: &QueueScene<Instance::Backend>,
    timer: &JobId,
    number: u64,
) -> LawResult<Instance> {
    await_phase::<Instance>(
        &scene.queue,
        JOB08,
        timer,
        &AwaitedPhase {
            phase: JobPhase::Scheduled,
            occurrence: occurrence(number),
        },
    )
    .await
    .map(drop)
}
