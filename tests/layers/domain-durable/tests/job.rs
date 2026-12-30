use std::error::Error;
use std::num::{NonZeroU32, NonZeroU64, NonZeroU128, NonZeroUsize};
use std::time::Duration;

use bombay_domain_durable::{
    AttemptEnd, Attention, ClaimToken, DiscardReason, EventOrigin, IdempotencyKey, InvalidJobRow,
    JobId, JobKeyError, JobNameError, JobOrigin, JobOutcome, JobPeriod, JobPhase, JobQueueName,
    JobRow, JobRowFields, JobSchedule, JobScheduleError, JobSettleRefusal, JobStep, JobTiming,
    JobTimings, JobTimingsError, KeyAdmission, KeyBudget, MissedTicks, Occurrence, PayloadFate,
    PersistentTimestamp, PriorAttempt, RetryPolicy, RetryPolicyError, RowFate, RowOrigin,
    ScanFloor, UniqueFate, UniqueKey, UniquePolicy,
};
use proptest::prelude::*;

const START: u64 = 1_000_000;
const NOW: PersistentTimestamp = at(START);
const DELAY: Duration = Duration::from_secs(1);
const LEASE: u64 = 60_000;
const SKEW: u64 = 5_000;
const FIRST: ClaimToken = ClaimToken::new(NonZeroU128::MIN);
const SECOND: ClaimToken = ClaimToken::new(NonZeroU128::MAX);
const DONE: AttemptEnd = AttemptEnd::Reported(JobOutcome::Done);
const MS: Duration = Duration::from_millis(1);

const fn at(millis: u64) -> PersistentTimestamp {
    PersistentTimestamp::from_unix_millis(millis)
}

fn nz(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).expect("the value is positive")
}

fn count(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).expect("the value is positive")
}

fn timings() -> JobTimings {
    JobTimings::standard(Duration::from_secs(30)).expect("30 s is a valid timeout")
}

fn policy(max_attempts: u32) -> RetryPolicy {
    RetryPolicy::new(DELAY, DELAY, 1.0, count(max_attempts)).expect("a constant delay is valid")
}

fn job(schedule: JobSchedule, max_attempts: u32, unique: UniquePolicy) -> JobRow {
    JobRow::scheduled(
        JobOrigin::Caller(IdempotencyKey::from_random([7; 16])),
        schedule,
        policy(max_attempts),
        unique,
        NOW,
    )
}

fn once(max_attempts: u32) -> JobRow {
    job(JobSchedule::Now, max_attempts, UniquePolicy::Independent)
}

fn repeating(first: PersistentTimestamp, period: u64, missed: MissedTicks) -> JobRow {
    let schedule = JobSchedule::Every {
        first,
        period: JobPeriod::from_millis(nz(period)),
        missed,
    };
    job(schedule, 5, UniquePolicy::Independent)
}

fn claimed(row: &JobRow, now: PersistentTimestamp, claim: ClaimToken) -> JobRow {
    match row.on_attention(now, &timings(), claim) {
        Ok(Attention::Run { claimed } | Attention::Reclaim { claimed }) => claimed,
        other => panic!("the row was not claimed: {other:?}"),
    }
}

fn ended_at(row: &JobRow, end: &AttemptEnd, now: PersistentTimestamp) -> JobStep {
    row.on_end(FIRST, end, DELAY, now, &timings())
        .expect("the claim holds the row")
}

fn ended(row: &JobRow, end: &AttemptEnd) -> JobStep {
    ended_at(row, end, NOW)
}

/// The row with `change` applied to its stored values.
fn restored(row: &JobRow, change: impl FnOnce(&mut JobRowFields)) -> JobRow {
    let mut fields = row.fields().clone();
    change(&mut fields);
    JobRow::restore(fields).expect("the changed fields form a row")
}

#[test]
fn a_new_job_is_first_run_at_its_due_time_and_never_before_now() {
    let every = |first| JobSchedule::Every {
        first,
        period: JobPeriod::from_millis(nz(1_000)),
        missed: MissedTicks::Skip,
    };
    let first = Occurrence::Repeat(NonZeroU64::MIN);
    for (schedule, occurrence, due, attention) in [
        (JobSchedule::Now, Occurrence::Single, NOW, NOW),
        (JobSchedule::At(at(5)), Occurrence::Single, at(5), NOW),
        (
            JobSchedule::At(at(START + 9)),
            Occurrence::Single,
            at(START + 9),
            at(START + 9),
        ),
        (every(at(5)), first, at(5), NOW),
        (every(at(START + 9)), first, at(START + 9), at(START + 9)),
    ] {
        let row = job(schedule, 3, UniquePolicy::Independent);
        let fields = row.fields();
        assert_eq!(fields.phase, JobPhase::Scheduled, "{schedule:?}");
        assert_eq!(fields.occurrence, occurrence, "{schedule:?}");
        assert_eq!(fields.due, due, "{schedule:?}");
        assert_eq!(fields.attention, attention, "{schedule:?}");
        assert_eq!(fields.attempt, 0);
        assert_eq!(fields.deferrals, 0);
        assert_eq!(fields.prior, PriorAttempt::Resolved);
    }
}

#[test]
fn a_job_runs_at_its_attention_instant_and_not_a_millisecond_before() {
    let row = job(JobSchedule::At(at(START + 9)), 3, UniquePolicy::Independent);
    assert_eq!(
        row.on_attention(at(START + 8), &timings(), FIRST),
        Ok(Attention::Wait)
    );
    let Ok(Attention::Run { claimed }) = row.on_attention(at(START + 9), &timings(), FIRST) else {
        panic!("a due job runs");
    };
    assert_eq!(claimed.fields().attempt, 1);
    assert_eq!(
        claimed.fields().phase,
        JobPhase::Running {
            claim: FIRST,
            lease_end: at(START + 9 + LEASE),
        }
    );
    assert_eq!(claimed.fields().attention, at(START + 9 + LEASE + SKEW));
    assert!(claimed.runs(Occurrence::Single));
    assert!(!claimed.runs(Occurrence::Repeat(NonZeroU64::MIN)));
}

#[test]
fn a_lapsed_lease_is_reclaimed_only_past_the_clock_skew_and_is_unresolved() {
    let running = claimed(&once(3), NOW, FIRST);
    let reclaimable = START + LEASE + SKEW;
    assert_eq!(
        running.on_attention(at(reclaimable - 1), &timings(), SECOND),
        Ok(Attention::Wait)
    );
    let Ok(Attention::Reclaim { claimed }) =
        running.on_attention(at(reclaimable), &timings(), SECOND)
    else {
        panic!("a lapsed lease is claimed again");
    };
    assert_eq!(claimed.fields().prior, PriorAttempt::Unresolved);
    assert_eq!(claimed.fields().attempt, 2);
}

#[test]
fn two_runners_whose_clocks_differ_by_the_skew_never_hold_one_job_together() {
    let running = claimed(&once(3), NOW, FIRST);
    // The other runner's clock is ahead by the whole skew.
    let holder = START + LEASE - 1;
    assert!(running.renewed(FIRST, at(holder), &timings()).is_ok());
    assert_eq!(
        running.on_attention(at(holder + SKEW), &timings(), SECOND),
        Ok(Attention::Wait)
    );
    let ended = START + LEASE;
    assert_eq!(
        running.renewed(FIRST, at(ended), &timings()),
        Err(JobSettleRefusal::LeaseEnded {
            lease_end: at(ended)
        })
    );
    assert!(matches!(
        running.on_attention(at(ended + SKEW), &timings(), SECOND),
        Ok(Attention::Reclaim { .. })
    ));
}

#[test]
fn a_renewal_moves_the_lease_and_keeps_the_attempt() {
    let running = claimed(&once(3), NOW, FIRST);
    let renewed = running
        .renewed(FIRST, at(START + 10), &timings())
        .expect("the lease still runs");
    assert_eq!(renewed.fields().attempt, 1);
    assert_eq!(renewed.fields().prior, PriorAttempt::Resolved);
    assert_eq!(renewed.fields().attention, at(START + 10 + LEASE + SKEW));
}

#[test]
fn an_earlier_claim_cannot_settle_or_renew_a_job_claimed_again() {
    let running = claimed(&once(3), NOW, FIRST);
    let retaken = claimed(&running, at(2_000_000), SECOND);
    let refused = JobSettleRefusal::OtherClaim { holder: SECOND };
    assert_eq!(
        retaken.on_end(FIRST, &DONE, DELAY, at(2_000_001), &timings()),
        Err(refused)
    );
    assert_eq!(
        retaken.renewed(FIRST, at(2_000_001), &timings()),
        Err(refused)
    );
    assert_eq!(
        once(3).on_end(FIRST, &DONE, DELAY, NOW, &timings()),
        Err(JobSettleRefusal::NotRunning)
    );
}

#[test]
fn the_last_attempt_of_the_budget_discards_the_job() {
    let first = claimed(&once(2), NOW, FIRST);
    let waiting = ended(&first, &AttemptEnd::Failed).row;
    assert_eq!(waiting.fields().phase, JobPhase::Scheduled);
    assert_eq!(waiting.fields().attention, at(START + 1_000));

    let second = claimed(&waiting, at(START + 1_000), FIRST);
    let discarded = ended(&second, &AttemptEnd::Failed).row;
    assert_eq!(
        discarded.fields().phase,
        JobPhase::Discarded(DiscardReason::AttemptsExhausted)
    );
}

#[test]
fn a_lapsed_last_attempt_is_exhausted_and_never_claimed_again() {
    let running = claimed(&once(1), NOW, FIRST);
    let lapsed = at(START + LEASE + SKEW);
    let Ok(Attention::Exhausted { step }) = running.on_attention(lapsed, &timings(), SECOND) else {
        panic!("a spent budget is not claimed");
    };
    assert_eq!(
        step.row.fields().phase,
        JobPhase::Discarded(DiscardReason::AttemptsExhausted)
    );
    assert_eq!(step.row.fields().prior, PriorAttempt::Unresolved);
    assert_eq!(step.payload, PayloadFate::Keep);
}

#[test]
fn only_an_attempt_that_reported_leaves_nothing_unresolved() {
    for (end, prior) in [
        (AttemptEnd::Failed, PriorAttempt::Unresolved),
        (
            AttemptEnd::Reported(JobOutcome::Retry),
            PriorAttempt::Resolved,
        ),
        (AttemptEnd::TimedOut, PriorAttempt::Unresolved),
        (AttemptEnd::Panicked, PriorAttempt::Unresolved),
    ] {
        let row = ended(&claimed(&once(3), NOW, FIRST), &end).row;
        assert_eq!(row.fields().prior, prior, "{end:?}");
    }
}

#[test]
fn an_unresolved_attempt_stays_unresolved_until_its_occurrence_finishes() {
    let retry = AttemptEnd::Reported(JobOutcome::Retry);
    for lost in [
        AttemptEnd::Failed,
        AttemptEnd::TimedOut,
        AttemptEnd::Panicked,
    ] {
        let mut row = repeating(NOW, 60_000, MissedTicks::Skip);
        let mut now = NOW;
        let mut priors = Vec::new();
        for end in [&lost, &retry, &DONE] {
            row = ended_at(&claimed(&row, now, FIRST), end, now).row;
            now = row.fields().attention;
            priors.push(row.fields().prior);
        }
        assert_eq!(
            priors,
            [
                PriorAttempt::Unresolved,
                PriorAttempt::Unresolved,
                PriorAttempt::Resolved
            ],
            "{lost:?}"
        );
        assert_eq!(row.fields().occurrence, Occurrence::Repeat(nz(2)));
    }

    // The last retry spends the budget, and the discarded row still says so.
    let failed = ended(&claimed(&once(2), NOW, FIRST), &AttemptEnd::Failed).row;
    let now = failed.fields().attention;
    let spent = ended_at(&claimed(&failed, now, FIRST), &retry, now).row;
    assert_eq!(
        (&spent.fields().phase, spent.fields().prior),
        (
            &JobPhase::Discarded(DiscardReason::AttemptsExhausted),
            PriorAttempt::Unresolved
        )
    );
}

#[test]
fn a_deferred_attempt_is_given_back_until_the_limit() {
    let limited = timings().with_max_deferrals(count(2));
    let later = AttemptEnd::Reported(JobOutcome::Later(Duration::from_secs(3)));
    let mut row = once(5);
    let mut seen = Vec::new();
    for _turn in 0..4 {
        let now = row.fields().attention;
        let step = claimed(&row, now, FIRST)
            .on_end(FIRST, &later, DELAY, now, &limited)
            .expect("the claim holds the row");
        row = step.row;
        let waited = row
            .fields()
            .attention
            .checked_since(now)
            .expect("a deferral waits forward");
        seen.push((row.fields().attempt, row.fields().deferrals, waited));
    }
    // The third `Later` in a row is over the limit: it costs an attempt, waits the
    // retry delay, and starts the count again.
    let deferral = Duration::from_secs(3);
    assert_eq!(
        seen,
        [
            (0, 1, deferral),
            (0, 2, deferral),
            (1, 0, DELAY),
            (1, 1, deferral)
        ]
    );
}

#[test]
fn a_deferral_leaves_an_earlier_unresolved_attempt_unresolved() {
    let timed_out = ended(&claimed(&once(5), NOW, FIRST), &AttemptEnd::TimedOut).row;
    let again = claimed(&timed_out, at(START + 1_000), FIRST);
    let later = AttemptEnd::Reported(JobOutcome::Later(DELAY));
    let deferred = ended_at(&again, &later, at(START + 1_000)).row;
    assert_eq!(deferred.fields().attempt, 1);
    assert_eq!(deferred.fields().prior, PriorAttempt::Unresolved);
}

#[test]
fn a_settled_unique_job_frees_its_key_and_only_a_finished_one_drops_its_payload() {
    let key = UniqueKey::new(*b"order-7").expect("seven bytes are a valid key");
    let unique = job(JobSchedule::Now, 3, UniquePolicy::OnePerKey(key));
    let rejected = DiscardReason::Rejected("no such order".into());
    let discard = AttemptEnd::Reported(JobOutcome::Discard(rejected.clone()));
    for (end, phase, payload) in [
        (DONE, JobPhase::Done, PayloadFate::Drop),
        (discard, JobPhase::Discarded(rejected), PayloadFate::Keep),
    ] {
        let step = ended(&claimed(&unique, NOW, FIRST), &end);
        assert_eq!(step.row.fields().phase, phase);
        assert_eq!(step.payload, payload, "{end:?}");
        assert_eq!(step.unique, UniqueFate::Release, "{end:?}");
        assert!(!step.row.is_live());

        let retained = u64::try_from(timings().retain_settled().as_millis())
            .expect("a day in milliseconds fits");
        let kept = at(START + retained - 1);
        let expired = at(START + retained);
        assert_eq!(
            step.row.on_attention(kept, &timings(), SECOND),
            Ok(Attention::Wait)
        );
        assert_eq!(
            step.row.on_attention(expired, &timings(), SECOND),
            Ok(Attention::Prune)
        );
    }
    let independent = ended(&claimed(&once(3), NOW, FIRST), &DONE);
    assert_eq!(independent.unique, UniqueFate::Untouched);
}

#[test]
fn each_occurrence_starts_with_a_budget_of_its_own() {
    let row = repeating(NOW, 60_000, MissedTicks::Skip);
    let failed = ended(&claimed(&row, NOW, FIRST), &AttemptEnd::TimedOut).row;
    let second = claimed(&failed, at(START + 1_000), FIRST);
    let later = AttemptEnd::Reported(JobOutcome::Later(DELAY));
    let deferred = ended_at(&second, &later, at(START + 1_000)).row;
    let running = claimed(&deferred, at(START + 2_000), FIRST);
    let spent = running.fields();
    assert_eq!(
        (spent.attempt, spent.deferrals, spent.prior),
        (2, 1, PriorAttempt::Unresolved)
    );

    let next = ended_at(&running, &DONE, at(START + 2_000));
    assert_eq!(next.payload, PayloadFate::Keep);
    assert_eq!(next.unique, UniqueFate::Untouched);
    let fields = next.row.fields();
    assert_eq!(fields.phase, JobPhase::Scheduled);
    assert_eq!(fields.occurrence, Occurrence::Repeat(nz(2)));
    assert_eq!(fields.due, at(START + 60_000));
    assert_eq!(fields.attention, at(START + 60_000));
    assert_eq!(
        (fields.attempt, fields.deferrals, fields.prior),
        (0, 0, PriorAttempt::Resolved)
    );
}

#[test]
fn missed_occurrences_are_skipped_to_the_next_grid_point() {
    let row = claimed(
        &repeating(NOW, 1_000, MissedTicks::Skip),
        at(START + 3_500),
        FIRST,
    );
    let next = ended_at(&row, &DONE, at(START + 3_500)).row;
    assert_eq!(next.fields().due, at(START + 4_000));
    assert_eq!(next.fields().occurrence, Occurrence::Repeat(nz(2)));
}

#[test]
fn missed_occurrences_are_replayed_at_once_up_to_the_limit() {
    let late = at(START + 10_500);
    let mut row = repeating(NOW, 1_000, MissedTicks::Replay { limit: count(3) });
    let mut due = Vec::new();
    for _run in 0..3 {
        row = ended_at(&claimed(&row, late, FIRST), &DONE, late).row;
        due.push((row.fields().due, row.fields().attention));
    }
    assert_eq!(
        due,
        [
            (at(START + 1_000), late),
            (at(START + 2_000), late),
            (at(START + 11_000), at(START + 11_000)),
        ]
    );
    assert_eq!(row.fields().backlog_runs, 0);
}

#[test]
fn an_unrepresentable_next_instant_discards_the_job_as_an_overflow() {
    let overflow = JobPhase::Discarded(DiscardReason::ScheduleOverflow);
    let once = claimed(&once(5), NOW, FIRST);
    let later = AttemptEnd::Reported(JobOutcome::Later(Duration::MAX));
    assert_eq!(ended(&once, &later).row.fields().phase, overflow);

    let retried = once
        .on_end(FIRST, &AttemptEnd::Failed, Duration::MAX, NOW, &timings())
        .expect("the claim holds the row");
    assert_eq!(retried.row.fields().phase, overflow);
    assert_eq!(retried.payload, PayloadFate::Keep);

    let far = claimed(&repeating(NOW, u64::MAX, MissedTicks::Skip), NOW, FIRST);
    assert_eq!(ended(&far, &DONE).row.fields().phase, overflow);

    let last = claimed(&repeating(NOW, 1_000, MissedTicks::Skip), NOW, FIRST);
    let last = restored(&last, |fields| {
        fields.occurrence = Occurrence::Repeat(NonZeroU64::MAX);
    });
    assert_eq!(ended(&last, &DONE).row.fields().phase, overflow);
}

#[test]
fn a_lease_or_a_retention_past_the_last_instant_is_refused() {
    let edge = at(u64::MAX);
    let refused = |delay| JobScheduleError { from: edge, delay };
    assert_eq!(
        once(3).on_attention(edge, &timings(), FIRST),
        Err(refused(timings().lease()))
    );
    assert_eq!(
        claimed(&once(3), NOW, FIRST).on_end(FIRST, &DONE, DELAY, edge, &timings()),
        Err(JobSettleRefusal::Schedule(refused(
            timings().retain_settled()
        )))
    );
}

#[test]
fn a_timestamp_rounds_up_and_refuses_what_it_cannot_represent() {
    let nanosecond = Duration::from_nanos(1);
    assert_eq!(at(0).checked_add(Duration::ZERO), Some(at(0)));
    assert_eq!(at(0).checked_add(nanosecond), Some(at(1)));
    assert_eq!(at(u64::MAX - 1).checked_add(MS), Some(at(u64::MAX)));
    assert_eq!(at(u64::MAX).checked_add(MS), None);
    assert_eq!(at(0).checked_add(Duration::MAX), None);
    assert_eq!(at(1).checked_sub(MS), Some(at(0)));
    assert_eq!(at(0).checked_sub(MS), None);
    assert_eq!(at(3).checked_since(at(1)), Some(2 * MS));
    assert_eq!(at(1).checked_since(at(3)), None);
}

#[test]
fn a_stored_row_that_no_decision_produces_is_refused() {
    let running = claimed(&once(3), NOW, FIRST);
    let refusal = |change: fn(&mut JobRowFields)| {
        let mut fields = running.fields().clone();
        change(&mut fields);
        JobRow::restore(fields)
    };
    assert_eq!(refusal(|_| {}), Ok(running.clone()));
    assert_eq!(
        refusal(|fields| fields.occurrence = Occurrence::Repeat(NonZeroU64::MIN)),
        Err(InvalidJobRow::OccurrenceOffSchedule)
    );
    assert_eq!(
        refusal(|fields| fields.attempt = 0),
        Err(InvalidJobRow::RunningWithoutAttempt)
    );
    assert_eq!(
        refusal(|fields| fields.attention = at(START + LEASE - 1)),
        Err(InvalidJobRow::AttentionBeforeLeaseEnd)
    );
}

#[test]
fn a_batch_never_exceeds_the_locks_of_the_store_or_the_ceiling() {
    let ceiling = KeyBudget::new(None);
    assert_eq!(ceiling.admit(256), KeyAdmission::Fits);
    assert_eq!(ceiling.admit(257), KeyAdmission::Exceeds);
    let narrow = KeyBudget::new(Some(NonZeroUsize::MIN));
    assert_eq!(narrow.admit(1), KeyAdmission::Fits);
    assert_eq!(narrow.admit(2), KeyAdmission::Exceeds);
    assert_eq!(
        KeyBudget::new(Some(NonZeroUsize::MAX)).get(),
        KeyBudget::CEILING
    );
}

#[test]
fn the_scan_floor_never_passes_a_row_that_stayed() {
    let mut floor = ScanFloor::new(Duration::from_secs(60), Duration::from_secs(5));
    assert_eq!(floor.begin_cycle(NOW), None);
    floor.record("a", at(1), RowFate::Left, NOW);
    floor.record("b", at(2), RowFate::Stayed, NOW);
    floor.record("c", at(3), RowFate::Left, NOW);
    assert_eq!(floor.begin_cycle(at(START + 59_999)), Some("a"));
    assert_eq!(floor.begin_cycle(at(START + 60_000)), None);
}

#[test]
fn the_scan_floor_stays_below_rows_within_the_clock_skew() {
    let cycle = |attention| {
        let mut floor = ScanFloor::new(Duration::from_secs(60), Duration::from_secs(5));
        assert_eq!(floor.begin_cycle(NOW), None);
        floor.record("a", at(attention), RowFate::Left, NOW);
        floor.begin_cycle(NOW)
    };
    assert_eq!(cycle(START - SKEW), None);
    assert_eq!(cycle(START - SKEW - 1), Some("a"));
}

#[test]
fn a_clock_that_moved_back_starts_a_full_rescan() {
    let mut floor = ScanFloor::new(Duration::from_secs(60), Duration::from_secs(5));
    assert_eq!(floor.begin_cycle(NOW), None);
    floor.record("a", at(1), RowFate::Left, NOW);
    assert_eq!(floor.begin_cycle(at(START - 1)), None);
}

#[test]
fn an_origin_differs_in_every_component() {
    let event = |stream: &[u8], version, index| {
        JobOrigin::Event(EventOrigin::new(stream, nz(version), index))
    };
    let row = |table: &[u8], key: &[u8], revision, index| {
        JobOrigin::StateRow(RowOrigin::new(table, key, nz(revision), index))
    };
    let caller =
        |key: &[u8]| JobOrigin::Caller(IdempotencyKey::new(key).expect("a short key is valid"));
    let origins = [
        event(b"s", 1, 0),
        event(b"t", 1, 0),
        event(b"s", 2, 0),
        event(b"s", 1, 1),
        row(b"ab", b"c", 1, 0),
        row(b"a", b"bc", 1, 0),
        row(b"ab", b"c", 2, 0),
        row(b"ab", b"c", 1, 1),
        caller(b"s"),
        caller(b"t"),
    ];
    for (index, origin) in origins.iter().enumerate() {
        for (other_index, other) in origins.iter().enumerate() {
            assert_eq!(
                origin == other,
                index == other_index,
                "{origin:?} {other:?}"
            );
        }
    }
}

#[test]
fn a_job_id_shows_its_whole_digest_and_seeds_from_its_first_eight_bytes() {
    let digest = core::array::from_fn(|index| u8::try_from(index).expect("32 indexes fit"));
    let id = JobId::from_bytes(digest);
    assert_eq!(id.as_bytes(), &digest);
    assert_eq!(id.seed(), 0x0001_0203_0405_0607);
    assert_eq!(
        id.to_string(),
        "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
    );
}

#[test]
fn names_and_keys_are_accepted_up_to_their_exact_limits() {
    assert_eq!(JobQueueName::new(""), Err(JobNameError::Empty));
    assert!(JobQueueName::new("a".repeat(128)).is_ok());
    assert_eq!(
        JobQueueName::new("a".repeat(129)),
        Err(JobNameError::TooLong { actual: 129 })
    );
    assert_eq!(
        JobQueueName::new("mail.Outbound"),
        Err(JobNameError::ForbiddenByte { position: 5 })
    );
    assert_eq!(IdempotencyKey::new([]), Err(JobKeyError::Empty));
    assert!(UniqueKey::new([0; 512]).is_ok());
    assert_eq!(
        UniqueKey::new([0; 513]),
        Err(JobKeyError::TooLong { actual: 513 })
    );
}

#[test]
fn a_retry_policy_refuses_each_invalid_number() {
    let build = |min, max, factor| RetryPolicy::new(min, max, factor, NonZeroU32::MIN).map(|_| ());
    assert_eq!(build(MS, MS, 1.0), Ok(()));
    assert_eq!(
        build(Duration::ZERO, MS, 1.0),
        Err(RetryPolicyError::ZeroMinDelay)
    );
    assert_eq!(
        build(2 * MS, MS, 1.0),
        Err(RetryPolicyError::MinAboveMax {
            min_delay: 2 * MS,
            max_delay: MS
        })
    );
    assert_eq!(
        build(MS, MS, 0.5),
        Err(RetryPolicyError::Factor { factor: 0.5 })
    );
    assert_eq!(
        build(MS, MS, f32::INFINITY),
        Err(RetryPolicyError::Factor {
            factor: f32::INFINITY
        })
    );
    assert!(matches!(
        build(MS, MS, f32::NAN),
        Err(RetryPolicyError::Factor { .. })
    ));
}

#[test]
fn a_lease_must_outlast_twice_the_clock_skew() {
    let skew = Duration::from_millis(SKEW);
    assert!(timings().with_lease(2 * skew + MS).is_ok());
    assert_eq!(
        timings().with_lease(2 * skew),
        Err(JobTimingsError::LeaseWithinSkew {
            lease: 2 * skew,
            max_clock_skew: skew,
        })
    );
    let half = Duration::from_millis(LEASE / 2);
    assert!(
        timings()
            .with_max_clock_skew(Duration::from_millis(LEASE / 2 - 1))
            .is_ok()
    );
    assert_eq!(
        timings().with_max_clock_skew(half),
        Err(JobTimingsError::LeaseWithinSkew {
            lease: Duration::from_millis(LEASE),
            max_clock_skew: half,
        })
    );
    assert!(timings().with_max_clock_skew(Duration::MAX).is_err());
    let below = |timing| Err(JobTimingsError::BelowOneMillisecond { timing });
    let short = Duration::from_micros(999);
    assert_eq!(
        JobTimings::standard(short),
        below(JobTiming::AttemptTimeout)
    );
    assert_eq!(timings().with_lease(short), below(JobTiming::Lease));
    assert_eq!(
        timings().with_max_clock_skew(short),
        below(JobTiming::MaxClockSkew)
    );
    assert_eq!(
        timings().with_retain_settled(short),
        below(JobTiming::RetainSettled)
    );
}

fn boundary() -> impl Strategy<Value = u64> {
    prop_oneof![
        Just(0),
        Just(1),
        Just(u64::MAX - 1),
        Just(u64::MAX),
        0..10_000_u64,
        any::<u64>(),
    ]
}

proptest! {
    #[test]
    fn a_skipping_schedule_resumes_on_its_grid_after_now(
        first in 0..1_000_000_u64,
        period in 1..100_000_u64,
        late in 0..10_000_000_u64,
    ) {
        let now = first + late;
        let row = claimed(&repeating(at(first), period, MissedTicks::Skip), NOW, FIRST);
        let next = ended_at(&row, &DONE, at(now)).row;
        let due = next.fields().due.unix_millis();
        prop_assert_eq!((due - first) % period, 0);
        prop_assert!(due > first);
        prop_assert!(due > now || due == first + period);
        prop_assert!(due - period <= now.max(first));
    }

    #[test]
    fn a_repeating_job_that_finishes_never_panics_and_never_repeats_a_due_time(
        first in boundary(),
        period in boundary().prop_filter("a period is positive", |period| *period > 0),
        now in 0..u64::MAX / 2,
    ) {
        let running = restored(&claimed(&repeating(NOW, period, MissedTicks::Skip), NOW, FIRST), |fields| {
            fields.due = at(first);
        });
        let step = ended_at(&running, &DONE, at(now));
        match step.row.fields().phase {
            JobPhase::Scheduled => prop_assert!(step.row.fields().due > at(first)),
            JobPhase::Discarded(DiscardReason::ScheduleOverflow) => {
                let following = first.checked_add(period);
                prop_assert!(following.is_none_or(|due| due <= now));
            }
            ref other => prop_assert!(false, "unexpected phase {other:?}"),
        }
    }
}

#[test]
fn unique_policy_key_and_claim_token_accessors_preserve_values() {
    let key = UniqueKey::new(*b"invoice-42").expect("valid unique key");
    assert_eq!(UniquePolicy::Independent.key(), None);
    assert_eq!(UniquePolicy::OnePerKey(key.clone()).key(), Some(&key));
    assert_eq!(FIRST.get(), NonZeroU128::MIN);
    assert_eq!(SECOND.get(), NonZeroU128::MAX);
}

#[test]
fn restore_accepts_exact_attention_at_lease_end_and_rejects_repeating_single_occurrence() {
    let running = claimed(&once(3), NOW, FIRST);
    let mut exact = running.fields().clone();
    exact.attention = at(START + LEASE);
    let restored_exact =
        JobRow::restore(exact).expect("attention equal to lease_end is valid at zero skew");
    assert_eq!(restored_exact.fields().attention, at(START + LEASE));

    let mut repeating_single = repeating(NOW, 1_000, MissedTicks::Skip).fields().clone();
    repeating_single.occurrence = Occurrence::Single;
    assert_eq!(
        JobRow::restore(repeating_single),
        Err(InvalidJobRow::OccurrenceOffSchedule)
    );
}

#[test]
fn is_live_distinguishes_scheduled_and_running_from_settled_rows() {
    let scheduled = once(3);
    assert!(scheduled.is_live());

    let running = claimed(&scheduled, NOW, FIRST);
    assert!(running.is_live());

    let done = ended(&running, &DONE).row;
    assert!(!done.is_live());

    let discarded = ended(
        &running,
        &AttemptEnd::Reported(JobOutcome::Discard(DiscardReason::Undecodable)),
    )
    .row;
    assert!(!discarded.is_live());
}

#[test]
fn settling_a_previously_deferred_job_resets_deferrals_to_zero() {
    let first = claimed(&once(3), NOW, FIRST);
    let deferred = ended(&first, &AttemptEnd::Reported(JobOutcome::Later(DELAY))).row;
    assert_eq!(deferred.fields().deferrals, 1);
    assert_eq!(deferred.fields().attempt, 0);

    let reclaim_at = deferred.fields().attention;
    let running_again = claimed(&deferred, reclaim_at, FIRST);
    assert_eq!(running_again.fields().deferrals, 1);
    assert_eq!(running_again.fields().attempt, 1);

    let finished = ended_at(&running_again, &DONE, reclaim_at).row;
    assert_eq!(finished.fields().phase, JobPhase::Done);
    assert_eq!(finished.fields().deferrals, 0);

    let discarded = ended_at(
        &running_again,
        &AttemptEnd::Reported(JobOutcome::Discard(DiscardReason::Undecodable)),
        reclaim_at,
    )
    .row;
    assert_eq!(
        discarded.fields().phase,
        JobPhase::Discarded(DiscardReason::Undecodable)
    );
    assert_eq!(discarded.fields().deferrals, 0);

    let uncertain_later = ended(
        &claimed(&once(3), NOW, FIRST),
        &AttemptEnd::Uncertain(JobOutcome::Later(DELAY)),
    )
    .row;
    assert_eq!(uncertain_later.fields().prior, PriorAttempt::Unresolved);

    let uncertain_retry = ended(
        &claimed(&once(3), NOW, FIRST),
        &AttemptEnd::Uncertain(JobOutcome::Retry),
    )
    .row;
    assert_eq!(uncertain_retry.fields().prior, PriorAttempt::Unresolved);

    let uncertain_discard = ended(
        &claimed(&once(3), NOW, FIRST),
        &AttemptEnd::Uncertain(JobOutcome::Discard(DiscardReason::Undecodable)),
    )
    .row;
    assert_eq!(uncertain_discard.fields().prior, PriorAttempt::Unresolved);
}

#[test]
fn machine_error_display_and_source_report_exact_diagnostics() {
    assert_eq!(
        InvalidJobRow::OccurrenceOffSchedule.to_string(),
        "the job's occurrence does not belong to its schedule"
    );
    assert_eq!(
        InvalidJobRow::RunningWithoutAttempt.to_string(),
        "the job is running but counts no attempt"
    );
    assert_eq!(
        InvalidJobRow::AttentionBeforeLeaseEnd.to_string(),
        "the job would be reclaimed before its lease ends"
    );

    let schedule_error = JobScheduleError {
        from: at(123),
        delay: Duration::from_secs(7),
    };
    assert_eq!(
        schedule_error.to_string(),
        "the instant 7s after 123 ms is not representable"
    );

    assert_eq!(
        JobSettleRefusal::NotRunning.to_string(),
        "the job is not running"
    );
    assert!(JobSettleRefusal::NotRunning.source().is_none());

    let other_claim = JobSettleRefusal::OtherClaim { holder: SECOND };
    assert_eq!(other_claim.to_string(), "another claim holds the job");
    assert!(other_claim.source().is_none());

    let lease_ended = JobSettleRefusal::LeaseEnded { lease_end: at(456) };
    assert_eq!(lease_ended.to_string(), "the claim's lease ended at 456 ms");
    assert!(lease_ended.source().is_none());

    let wrapped = JobSettleRefusal::from(schedule_error);
    assert_eq!(wrapped.to_string(), schedule_error.to_string());
    let source = wrapped
        .source()
        .expect("JobSettleRefusal::Schedule must expose its JobScheduleError source");
    assert_eq!(source.to_string(), schedule_error.to_string());
}

#[test]
fn identity_accessors_and_error_displays_are_exact() {
    let queue = JobQueueName::new("billing.jobs_v1-a").expect("valid queue name");
    assert_eq!(queue.as_str(), "billing.jobs_v1-a");
    assert_eq!(queue.to_string(), "billing.jobs_v1-a");
    assert_eq!(
        JobNameError::Empty.to_string(),
        "a job queue name must not be empty"
    );
    assert_eq!(
        JobNameError::TooLong { actual: 129 }.to_string(),
        "a job queue name of 129 bytes exceeds 128"
    );
    assert_eq!(
        JobNameError::ForbiddenByte { position: 5 }.to_string(),
        "a job queue name holds a byte outside `[a-z0-9._-]` at 5"
    );

    let id = JobId::from_bytes([0xab; 32]);
    assert_eq!(format!("{id:?}"), format!("JobId({id})"));
    assert_eq!(EventOrigin::new(b"s".as_slice(), nz(1), 7).index(), 7);
    assert_eq!(
        RowOrigin::new(b"t".as_slice(), b"k".as_slice(), nz(2), 9).index(),
        9
    );
    assert_eq!(
        JobKeyError::Empty.to_string(),
        "a job key must not be empty"
    );
    assert_eq!(
        JobKeyError::TooLong { actual: 513 }.to_string(),
        "a job key of 513 bytes exceeds 512"
    );
}

#[test]
fn timings_boundaries_and_error_displays_are_exact() {
    let retry = RetryPolicy::new(MS, 10 * MS, 2.5, NonZeroU32::MIN).expect("valid policy");
    assert!((retry.factor() - 2.5).abs() < f32::EPSILON);
    assert_eq!(
        RetryPolicyError::ZeroMinDelay.to_string(),
        "the smallest retry delay must not be zero"
    );
    assert_eq!(
        RetryPolicyError::MinAboveMax {
            min_delay: 2 * MS,
            max_delay: MS,
        }
        .to_string(),
        "the smallest retry delay 2ms exceeds the largest 1ms"
    );
    assert_eq!(
        RetryPolicyError::Factor { factor: 0.5 }.to_string(),
        "the retry factor 0.5 is not a finite number of at least 1"
    );

    let exact_ms = JobTimings::standard(MS)
        .expect("1 ms attempt timeout is accepted")
        .with_retain_settled(Duration::from_secs(120))
        .expect("120 s retention is accepted");
    assert_eq!(exact_ms.attempt_timeout(), MS);
    assert_eq!(exact_ms.retain_settled(), Duration::from_secs(120));
    assert_eq!(
        JobTimingsError::BelowOneMillisecond {
            timing: JobTiming::Lease,
        }
        .to_string(),
        "Lease must be at least one millisecond"
    );
    assert_eq!(
        JobTimingsError::LeaseWithinSkew {
            lease: 2 * MS,
            max_clock_skew: MS,
        }
        .to_string(),
        "a lease of 2ms is not longer than twice the clock skew 1ms"
    );
}
