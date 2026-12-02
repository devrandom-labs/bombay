use std::convert::Infallible;
use std::num::{NonZeroU64, NonZeroU128, NonZeroUsize};

use bombay_domain_durable::{
    CatchUpPolicy::{self, BoundedReplay, CoalesceLatest, SkipMissed},
    CommandDecision, CommandGeneration, CommandId, DeduplicationFence, DeduplicationKey,
    DeduplicationLookup, DeduplicationWindow, ExecuteRequest, ExecutionPolicy, HostingEpoch,
    IneligibleCommandGeneration, InvalidReminder, LoadedStream, OrdinaryCommandId, PendingWrite,
    PersistentTimestamp as Time, ReminderAuthority as Authority, ReminderClaim as Claim,
    ReminderClaimWrite as ClaimWrite, ReminderConsumption, ReminderConsumptionToken as Token,
    ReminderCursor::{Complete, Replay, Waiting},
    ReminderDecision as Decision, ReminderDelivery as Delivery, ReminderGeneration as Generation,
    ReminderHead as Head, ReminderKey as Key, ReminderLookup as Lookup, ReminderPending as Pending,
    ReminderProgress::{self as Progress, Claimed},
    ReminderRefusal as Refusal, ReminderSchedule as Schedule, ReminderScheduleMachine as Machine,
    ReminderUpdate, StreamHead, StreamScope, StreamVersion,
};
use proptest::prelude::*;

#[path = "reminder/stops.rs"]
mod stops;
#[path = "reminder/transaction.rs"]
mod transaction;

const SCOPE: StreamScope<'static> = StreamScope::new("deployment", "counter", b"one");
const OTHER: StreamScope<'static> = StreamScope::new("deployment", "counter", b"two");
const A: Key<'static> = Key::new(SCOPE, b"a");
const B: Key<'static> = Key::new(SCOPE, b"b");
const EPOCH: HostingEpoch = HostingEpoch::new(NonZeroU64::MIN);
const OWNER: HostingEpoch = HostingEpoch::new(NonZeroU64::MIN.saturating_add(1));
const ISSUED: CommandGeneration = CommandGeneration::new(NonZeroU64::MIN);
const ORIGINAL: &[u8] = b"original";
const CHANGED: &[u8] = b"changed";
const FIRST: Generation = Generation::FIRST;
const ONCE: Schedule = Schedule::Once {
    due: Time::from_unix_millis(10),
};

fn nz(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).expect("positive test input")
}

fn generation(value: u64) -> Generation {
    Generation::new(nz(value)).expect("schedule generation fits")
}

fn authority(epoch: HostingEpoch) -> Authority<'static> {
    Authority::new(SCOPE, Some(epoch))
}

fn window() -> DeduplicationWindow<'static> {
    DeduplicationWindow::new(SCOPE, ISSUED, None).expect("initial horizon")
}

fn periodic(first: u64, interval: u64, catch_up: CatchUpPolicy) -> Schedule {
    Schedule::Periodic {
        first: Time::from_unix_millis(first),
        interval_ms: nz(interval),
        catch_up,
    }
}

fn replay(cap: usize) -> CatchUpPolicy {
    BoundedReplay {
        max_ticks: NonZeroUsize::new(cap).expect("positive replay cap"),
    }
}

fn schedule(key: Key<'static>, generation: Generation, schedule: Schedule) -> Head<'static> {
    Head::scheduled(key, generation, schedule).expect("valid schedule")
}

fn restore(key: Key<'static>, schedule: Schedule, progress: Progress<'static>) -> Head<'static> {
    Head::restore(key, FIRST, schedule, progress).expect("valid fixture progress")
}

fn claimed(sequence: u64, through: u64, epoch: HostingEpoch) -> Progress<'static> {
    Claimed(Claim::new(
        Pending::new(sequence, through, ISSUED, epoch),
        ORIGINAL,
    ))
}

fn poll<'view>(
    row: &Head<'view>,
    epoch: HostingEpoch,
    now: u64,
    window: &DeduplicationWindow<'_>,
) -> Result<Decision<'static, 'view>, Refusal> {
    let key = Key::new(
        SCOPE,
        if row.key().id() == A.id() {
            A.id()
        } else {
            B.id()
        },
    );
    Machine::new(key, epoch).poll(authority(epoch), row, Time::from_unix_millis(now), window)
}

fn update<'view>(
    decision: Result<Decision<'static, 'view>, Refusal>,
) -> ReminderUpdate<'static, 'view> {
    let Decision::Write(update) = decision.expect("eligible proposal") else {
        panic!("a claim write was required");
    };
    update
}

fn dispatch<'scope, 'view>(
    decision: Result<Decision<'scope, 'view>, Refusal>,
) -> (Delivery<'scope>, &'view [u8]) {
    let Decision::Dispatch { delivery, original } = decision.expect("eligible claim") else {
        panic!("a committed claim must dispatch");
    };
    (delivery, original)
}

fn install(
    row: Head<'static>,
    update: &ReminderUpdate<'static, 'static>,
    horizon: &DeduplicationWindow<'_>,
    epoch: HostingEpoch,
    original: &'static [u8],
) -> Head<'static> {
    update
        .check(authority(epoch), Lookup::Loaded(row), horizon)
        .expect("current write");
    let claim = match update.next() {
        ClaimWrite::First { pending, .. } => Claim::new(pending, original),
        ClaimWrite::Adopt(claim) => claim,
    };
    Head::restore(
        *update.key(),
        update.generation(),
        row.schedule(),
        Claimed(claim),
    )
    .expect("valid committed claim")
}

fn fresh<'offer>(
    key: &'offer DeduplicationKey<'offer>,
    bytes: &'offer [u8],
    window: &DeduplicationWindow<'_>,
) -> DeduplicationFence<'offer> {
    window
        .classify_scoped(key, bytes, DeduplicationLookup::<()>::Missing(*key))
        .expect("fresh offer")
}

fn write<Mutation, Reply, Rejection, Command: std::fmt::Debug>(
    command: Command,
    epoch: HostingEpoch,
    version: u64,
    decision: CommandDecision<Mutation, Reply, Rejection>,
) -> PendingWrite<Command, Mutation, Reply, Rejection> {
    ExecuteRequest::new(command, epoch, ExecutionPolicy::Once)
        .admit()
        .loaded(Ok::<_, Infallible>(LoadedStream::new(
            StreamHead::new(Some(epoch), StreamVersion::new(version)),
            (),
        )))
        .expect("current stream head")
        .decide_recorded(decision)
}

fn consume<'view>(
    row: Head<'view>,
    delivery: &Delivery<'static>,
    fence: &DeduplicationFence<'_>,
) -> ReminderConsumption<'static, 'view> {
    Machine::new(*delivery.token().key(), delivery.epoch())
        .consume(
            authority(delivery.epoch()),
            Lookup::Loaded(row),
            delivery,
            fence,
        )
        .expect("current claim and command")
}

fn settle_cursor(row: Head<'static>, epoch: HostingEpoch) -> Head<'static> {
    let horizon = window();
    let (delivery, bytes) = dispatch(poll(&row, epoch, 0, &horizon));
    let key = delivery.token().deduplication_key();
    let fence = fresh(&key, bytes, &horizon);
    let consumption = consume(row, &delivery, &fence);
    let write = write(
        &fence,
        epoch,
        0,
        CommandDecision::<(), _, ()>::Change {
            mutation: (),
            reply: (),
        },
    );
    consumption
        .check(authority(epoch), Lookup::Loaded(row), &write)
        .expect("matching write");
    assert_eq!(consumption.key(), row.key());
    assert_eq!(consumption.generation(), row.generation());
    assert_eq!(consumption.expected().original(), bytes);
    let next = Progress::Cursor(consumption.next());
    Head::restore(*row.key(), row.generation(), row.schedule(), next).expect("settled cursor")
}

proptest! {
    #[test]
    fn periodic_catch_up_matches_the_enumerated_grid(
        first in 0..100_000u64,
        interval in 1..1_000_000u64,
        armed in 0..16u64,
        later in 0..48u64,
        remainder in 0..1_000_000u64,
        cap in 1..12usize,
    ) {
        let horizon = window();
        let now = first + (armed + later) * interval + remainder % interval;
        let due: Vec<_> = (armed..armed + 49)
            .map(|sequence| (sequence, first + sequence * interval))
            .take_while(|(_, deadline)| *deadline <= now)
            .collect();
        let next = due.last().expect("one due tick").0 + 1;

        for (policy, oracle) in [
            (SkipMissed, &due[..1]),
            (CoalesceLatest, &due[due.len() - 1..]),
            (replay(cap), &due[due.len().saturating_sub(cap)..]),
        ] {
            let mut row = restore(A, periodic(first, interval, policy), Progress::Cursor(Waiting { next: armed }));
            let mut observed = Vec::new();
            for _ in oracle {
                let proposal = update(poll(&row, EPOCH, now, &horizon));
                prop_assert_eq!(proposal.expected(), row.progress());
                row = install(row, &proposal, &horizon, EPOCH, ORIGINAL);
                let (delivery, _) = dispatch(poll(&row, EPOCH, now, &horizon));
                observed.push((delivery.token().sequence(), delivery.due().unix_millis()));
                row = settle_cursor(row, EPOCH);
            }
            prop_assert_eq!(observed.as_slice(), oracle);
            prop_assert_eq!(row.progress(), Progress::Cursor(Waiting { next }));
            let waiting = poll(&row, EPOCH, now, &horizon);
            prop_assert!(matches!(waiting, Ok(Decision::WaitUntil(due)) if due.unix_millis() == first + next * interval));
        }
    }

    #[test]
    fn the_id_preserves_scope_and_both_independent_generations(
        raw_generation in 1..=Generation::MAX_VALUE,
        sequence in any::<u64>(),
        retention in 1..=u64::MAX,
        scope_seed in any::<u64>(),
        discriminator in 1..=u128::MAX,
    ) {
        let scope_bytes = scope_seed.to_be_bytes();
        let scope = StreamScope::new("test", "counter", &scope_bytes);
        let other_bytes = (!scope_seed).to_be_bytes();
        let other_scope = StreamScope::new("test", "counter", &other_bytes);
        let schedule_generation = generation(raw_generation);
        let command_generation = CommandGeneration::new(nz(retention));
        let reminder = Key::new(scope, b"alarm");
        let token = Token::new(reminder, schedule_generation, sequence, command_generation);
        let id = token.command_id();
        let bits = id.discriminator().get();
        prop_assert_eq!((bits >> 65) as u64, raw_generation);
        prop_assert_eq!((bits >> 1) & u128::from(u64::MAX), u128::from(sequence));
        prop_assert_eq!(bits & 1, 1);
        prop_assert_eq!(token.command_generation(), command_generation);
        prop_assert_eq!(id.generation(), command_generation);
        prop_assert_eq!(token.deduplication_key(), DeduplicationKey::new(scope, id));
        prop_assert_ne!(token.deduplication_key(), DeduplicationKey::new(other_scope, id));
        prop_assert_eq!(token.generation(), schedule_generation);
        prop_assert_eq!(token.key(), &reminder);
        let raw = CommandId::new(command_generation, NonZeroU128::new(discriminator).expect("nonzero"));
        match OrdinaryCommandId::try_from(raw) {
            Ok(ordinary) => {
                prop_assert_eq!(discriminator % 2, 0);
                prop_assert_eq!(ordinary.get(), raw);
            }
            Err(refused) => {
                prop_assert_eq!(discriminator % 2, 1);
                prop_assert_eq!(refused.id(), raw);
            }
        }
    }
}

#[test]
fn due_time_is_inclusive_and_a_late_one_shot_completes_at_zero() {
    let horizon = window();
    for (schedule, due) in [(ONCE, 10), (periodic(100, 10, SkipMissed), 100)] {
        let row = self::schedule(A, FIRST, schedule);
        let before = poll(&row, EPOCH, due - 1, &horizon);
        assert!(matches!(before, Ok(Decision::WaitUntil(found)) if found.unix_millis() == due));
        for now in [due, due + 1, due + 9] {
            let proposal = update(poll(&row, EPOCH, now, &horizon));
            assert_eq!(
                proposal.next(),
                ClaimWrite::First {
                    pending: Pending::new(0, 0, ISSUED, EPOCH),
                    due: Time::from_unix_millis(due),
                }
            );
        }
    }
    let row = schedule(A, FIRST, ONCE);
    let proposal = update(poll(&row, EPOCH, u64::MAX, &horizon));
    let pending = install(row, &proposal, &horizon, EPOCH, ORIGINAL);
    let settled = settle_cursor(pending, EPOCH);
    assert_eq!(settled.progress(), Progress::Cursor(Complete { last: 0 }));
    let done = poll(&settled, EPOCH, u64::MAX, &horizon);
    assert!(matches!(done, Ok(Decision::Complete)));
}

#[test]
fn replay_freezes_the_frontier_through_clock_jumps_and_timestamp_exhaustion() {
    let horizon = window();
    let plan = periodic(0, 1, replay(3));
    let mut row = schedule(A, FIRST, plan);
    for (seq, now) in [
        (97, 99),
        (98, 0),
        (99, 468_000),
        (u64::MAX - 2, u64::MAX),
        (u64::MAX - 1, 0),
        (u64::MAX, 7),
    ] {
        let proposal = update(poll(&row, EPOCH, now, &horizon));
        row = install(row, &proposal, &horizon, EPOCH, ORIGINAL);
        let (delivery, _) = dispatch(poll(&row, EPOCH, 0, &horizon));
        assert_eq!(delivery.token().sequence(), seq);
        assert_eq!(delivery.due().unix_millis(), seq);
        row = settle_cursor(row, EPOCH);
        if seq == 99 {
            assert_eq!(row.progress(), Progress::Cursor(Waiting { next: 100 }));
        }
    }
    assert_eq!(
        row.progress(),
        Progress::Cursor(Complete { last: u64::MAX })
    );

    let full = schedule(A, FIRST, periodic(0, 1, replay(1)));
    let proposal = update(poll(&full, EPOCH, u64::MAX, &horizon));
    assert_eq!(
        proposal.next(),
        ClaimWrite::First {
            pending: Pending::new(u64::MAX, u64::MAX, ISSUED, EPOCH),
            due: Time::from_unix_millis(u64::MAX),
        }
    );
}

#[test]
fn skip_consumes_the_armed_tick_and_waits_past_the_frontier() {
    let horizon = window();
    let row = restore(
        A,
        periodic(5, 3, SkipMissed),
        Progress::Cursor(Waiting { next: 2 }),
    );
    let proposal = update(poll(&row, EPOCH, 20, &horizon));
    assert_eq!(
        proposal.next(),
        ClaimWrite::First {
            pending: Pending::new(2, 5, ISSUED, EPOCH),
            due: Time::from_unix_millis(11),
        }
    );
    let row = install(row, &proposal, &horizon, EPOCH, ORIGINAL);
    let row = settle_cursor(row, EPOCH);
    assert_eq!(row.progress(), Progress::Cursor(Waiting { next: 6 }));
    let decision = poll(&row, EPOCH, 20, &horizon);
    assert!(matches!(decision, Ok(Decision::WaitUntil(due)) if due.unix_millis() == 23));
}

#[test]
fn restore_rejects_invalid_ranges_and_admits_the_last_timestamp() {
    let bounded = periodic(10, 2, replay(3));
    for (schedule, progress) in [
        (ONCE, claimed(0, 1, EPOCH)),
        (ONCE, Progress::Cursor(Waiting { next: 1 })),
        (
            ONCE,
            Progress::Cursor(Replay {
                next: 1,
                through: 1,
            }),
        ),
        (ONCE, Progress::Cursor(Complete { last: 1 })),
        (
            periodic(10, 2, SkipMissed),
            Progress::Cursor(Replay {
                next: 1,
                through: 1,
            }),
        ),
        (periodic(10, 2, CoalesceLatest), claimed(1, 2, EPOCH)),
        (
            bounded,
            Progress::Cursor(Replay {
                next: 0,
                through: 0,
            }),
        ),
        (
            bounded,
            Progress::Cursor(Replay {
                next: 2,
                through: 1,
            }),
        ),
        (
            bounded,
            Progress::Cursor(Replay {
                next: 1,
                through: 3,
            }),
        ),
        (
            bounded,
            Progress::Cursor(Replay {
                next: 1,
                through: u64::MAX,
            }),
        ),
        (
            periodic(0, 1, replay(1)),
            Progress::Cursor(Replay {
                next: 1,
                through: 1,
            }),
        ),
        (bounded, claimed(1, 4, EPOCH)),
        (bounded, claimed(2, 1, EPOCH)),
        (bounded, claimed(u64::MAX, u64::MAX, EPOCH)),
        (bounded, Progress::Cursor(Waiting { next: u64::MAX })),
        (bounded, Progress::Cursor(Complete { last: 7 })),
        (periodic(u64::MAX - 1, 1, SkipMissed), claimed(0, 2, EPOCH)),
        (periodic(u64::MAX - 1, 1, replay(3)), claimed(0, 2, EPOCH)),
    ] {
        let rejected = Head::restore(A, FIRST, schedule, progress);
        assert_eq!(rejected, Err(InvalidReminder::Progress { progress }));
    }
    let horizon = window();
    for policy in [SkipMissed, CoalesceLatest, replay(3)] {
        let row = restore(A, periodic(u64::MAX - 1, 1, policy), claimed(0, 0, EPOCH));
        let row = settle_cursor(row, EPOCH);
        assert_eq!(row.progress(), Progress::Cursor(Waiting { next: 1 }));
        let proposal = update(poll(&row, EPOCH, u64::MAX, &horizon));
        let row = install(row, &proposal, &horizon, EPOCH, ORIGINAL);
        let (delivery, _) = dispatch(poll(&row, EPOCH, 0, &horizon));
        assert_eq!(delivery.due().unix_millis(), u64::MAX);
        let row = settle_cursor(row, EPOCH);
        assert_eq!(row.progress(), Progress::Cursor(Complete { last: 1 }));
    }
}

#[test]
fn replay_limit_round_trips_through_the_storage_range() {
    let max_storage = usize::try_from(u32::MAX).unwrap_or(usize::MAX);
    let schedule = periodic(0, 1, replay(max_storage));
    let scheduled = Head::scheduled(A, FIRST, schedule).expect("maximum stored limit");
    let restored =
        Head::restore(A, FIRST, schedule, scheduled.progress()).expect("maximum stored limit");
    assert_eq!(scheduled, restored);
    if let Some(above_max) = max_storage.checked_add(1) {
        let invalid = periodic(0, 1, replay(above_max));
        let refused = Head::scheduled(A, FIRST, invalid).expect_err("out of storage range");
        assert_eq!(refused.max_ticks().get(), above_max);
        let refused_restore = Head::restore(A, FIRST, invalid, scheduled.progress());
        assert_eq!(refused_restore, Err(InvalidReminder::ReplayLimit(refused)));
    }
}

#[test]
fn id_layout_and_generation_boundaries_round_trip() {
    const SECOND: Option<Generation> = FIRST.checked_next();
    assert_eq!(SECOND, Some(generation(2)));
    let below = generation(Generation::MAX_VALUE - 1);
    let max = generation(Generation::MAX_VALUE);
    assert_eq!(below.checked_next(), Some(max));
    assert_eq!(max.get().get(), (1 << 63) - 1);
    assert_eq!(max.checked_next(), None);
    assert_eq!(FIRST.get(), NonZeroU64::MIN);
    let invalid = nz(1 << 63);
    let refused = Generation::new(invalid).expect_err("too wide");
    assert_eq!(refused.value(), invalid);
    let minimum = Token::new(A, FIRST, 0, ISSUED).command_id();
    let maximum = Token::new(A, max, u64::MAX, ISSUED).command_id();
    assert_eq!(minimum.discriminator().get(), (1u128 << 65) | 1);
    assert_eq!(maximum.discriminator().get(), u128::MAX);

    for bits in [1, 2] {
        let raw = CommandId::new(ISSUED, NonZeroU128::new(bits).expect("nonzero"));
        let admitted = OrdinaryCommandId::try_from(raw);
        assert_eq!(admitted.is_ok(), bits == 2);
    }
    let admitted = OrdinaryCommandId::try_from(minimum);
    assert_eq!(admitted.expect_err("reserved command").id(), minimum);
}

#[test]
fn due_waiting_and_replay_keep_their_cursor_when_issuance_is_closed() {
    let waiting = schedule(A, FIRST, periodic(0, 1, replay(3)));
    let frozen = restore(
        A,
        waiting.schedule(),
        Progress::Cursor(Replay {
            next: 1,
            through: 2,
        }),
    );
    let final_gen = CommandGeneration::new(NonZeroU64::MAX);
    let before_final = CommandGeneration::new(nz(u64::MAX - 1));
    let open = window();
    let closed = open.advance(ISSUED, Some(ISSUED)).expect("close");
    let reopened = closed
        .advance(CommandGeneration::new(nz(2)), Some(ISSUED))
        .expect("reopen");
    let final_open = closed
        .advance(final_gen, Some(before_final))
        .expect("last eligible");
    let final_closed = final_open
        .advance(final_gen, Some(final_gen))
        .expect("exhaust");
    for row in [waiting, frozen] {
        let decision = poll(&row, EPOCH, 2, &closed);
        assert!(
            matches!(decision, Ok(Decision::AwaitIssuance { expired_through }) if expired_through == ISSUED)
        );
        let exhausted = poll(&row, EPOCH, 2, &final_closed);
        assert!(matches!(exhausted, Ok(Decision::IssuanceExhausted)));

        for horizon in [&reopened, &final_open] {
            let proposal = update(poll(&row, EPOCH, 2, horizon));
            assert_eq!(proposal.expected(), row.progress());
            let ClaimWrite::First { pending, due } = proposal.next() else {
                panic!("reopened issuance must permit a first claim");
            };
            assert_eq!(pending.command_generation(), horizon.issued_through());
            assert_eq!(pending.through(), 2);
            assert_eq!(pending.epoch(), EPOCH);
            assert_eq!(due.unix_millis(), pending.sequence());
        }
    }
    let row = restore(A, ONCE, claimed(0, 0, EPOCH));
    let refused = poll(&row, EPOCH, 1, &closed).expect_err("pending claim holds retention");
    assert_eq!(
        refused,
        Refusal::ClaimRetentionInconsistent {
            pending: Pending::new(0, 0, ISSUED, EPOCH),
            reason: IneligibleCommandGeneration::Expired { through: ISSUED },
        }
    );
}

#[test]
fn first_claim_checks_authority_key_scope_and_retention_in_order() {
    let horizon = window();
    let other = DeduplicationWindow::new(OTHER, ISSUED, None).expect("other stream");
    let next = CommandGeneration::new(nz(2));
    let closed = horizon.advance(ISSUED, Some(ISSUED)).expect("close window");
    let renewed = closed.advance(next, Some(ISSUED)).expect("renew");
    let row = schedule(A, FIRST, ONCE);
    let first = update(poll(&row, EPOCH, 10, &horizon));
    let proposed = first.check(authority(EPOCH), Lookup::Loaded(row), &closed);
    assert_eq!(
        proposed,
        Err(Refusal::ProposedGenerationIneligible {
            offered: ISSUED,
            reason: IneligibleCommandGeneration::Expired { through: ISSUED },
        })
    );
    let missing = first.check(authority(EPOCH), Lookup::Missing(A), &other);
    assert_eq!(missing, Err(Refusal::WrongCommandScope));
    let wrong_key = first.check(authority(EPOCH), Lookup::Missing(B), &other);
    assert_eq!(wrong_key, Err(Refusal::WrongReminder));
    let fenced = first.check(authority(OWNER), Lookup::Missing(B), &other);
    assert_eq!(
        fenced,
        Err(Refusal::EpochFenced(
            EPOCH.check(Some(OWNER)).expect_err("old epoch")
        ))
    );

    let reissued = update(poll(&row, EPOCH, 10, &renewed));
    let claimed = install(row, &first, &horizon, EPOCH, ORIGINAL);
    let newer_claim = install(row, &reissued, &renewed, EPOCH, ORIGINAL);
    let before = claimed.pending_token().expect("first token");
    let after = newer_claim
        .pending_token()
        .expect("second claim on stale restore");
    assert_eq!(before.sequence(), after.sequence());
    assert_eq!(before.generation(), after.generation());
    assert_ne!(before.command_id(), after.command_id());
}

#[test]
fn a_first_claim_cannot_cross_a_generation_or_cursor_change() {
    let horizon = window();
    let grid = periodic(10, 3, SkipMissed);
    let row = schedule(A, FIRST, grid);
    let proposal = update(poll(&row, EPOCH, 14, &horizon));
    let newer = schedule(A, generation(2), grid);
    let advanced = restore(A, grid, Progress::Cursor(Waiting { next: 1 }));
    for changed in [newer, advanced] {
        let check = proposal.check(authority(EPOCH), Lookup::Loaded(changed), &horizon);
        assert_eq!(check, Err(Refusal::SupersededWrite));
    }
    let check = proposal.check(authority(EPOCH), Lookup::Loaded(row), &horizon);
    assert_eq!(check, Ok(()));
}

#[test]
fn adoption_cannot_cross_a_changed_claim_stamp_with_the_same_original_bytes() {
    let horizon = window();
    let grid = periodic(10, 3, SkipMissed);
    let row = restore(A, grid, claimed(1, 2, EPOCH));
    let proposal = update(poll(&row, OWNER, 0, &horizon));
    let newer_frontier = restore(A, grid, claimed(1, 3, EPOCH));
    let different_sequence = restore(A, grid, claimed(2, 2, EPOCH));
    let adopted = restore(A, grid, claimed(1, 2, OWNER));
    let different_generation = restore(
        A,
        grid,
        Claimed(Claim::new(
            Pending::new(1, 2, CommandGeneration::new(nz(2)), EPOCH),
            ORIGINAL,
        )),
    );
    for changed in [
        newer_frontier,
        different_sequence,
        adopted,
        different_generation,
    ] {
        let check = proposal.check(authority(OWNER), Lookup::Loaded(changed), &horizon);
        assert_eq!(check, Err(Refusal::SupersededWrite));
    }
    let check = proposal.check(authority(OWNER), Lookup::Loaded(row), &horizon);
    assert_eq!(check, Ok(()));
}

#[test]
fn stale_adoption_is_retired_before_examining_retention() {
    let horizon = window();
    let closed = horizon.advance(ISSUED, Some(ISSUED)).expect("close window");
    let row = schedule(A, FIRST, ONCE);
    let first = update(poll(&row, EPOCH, 10, &horizon));
    let claimed = install(row, &first, &horizon, EPOCH, ORIGINAL);
    let adoption = update(poll(&claimed, OWNER, 0, &horizon));
    let checked = adoption.check(authority(OWNER), Lookup::Loaded(claimed), &closed);
    assert_eq!(
        checked,
        Err(Refusal::ClaimRetentionInconsistent {
            pending: Pending::new(0, 0, ISSUED, EPOCH),
            reason: IneligibleCommandGeneration::Expired { through: ISSUED },
        })
    );
    let refused = poll(&claimed, OWNER, 0, &closed);
    assert!(matches!(
        refused,
        Err(Refusal::ClaimRetentionInconsistent { .. })
    ));
    let missing = adoption.check(authority(OWNER), Lookup::Missing(A), &closed);
    assert_eq!(missing, Err(Refusal::Absent));
    let settled = settle_cursor(claimed, EPOCH);
    let changed_progress = adoption.check(authority(OWNER), Lookup::Loaded(settled), &closed);
    assert_eq!(changed_progress, Err(Refusal::SupersededWrite));

    let adopted = install(claimed, &adoption, &horizon, OWNER, ORIGINAL);
    let (original_delivery, bytes_before) = dispatch(poll(&claimed, EPOCH, 100, &horizon));
    let (reread, bytes_after) = dispatch(poll(&adopted, OWNER, 0, &horizon));
    assert_eq!(adopted.pending_token(), claimed.pending_token());
    assert_eq!(reread.token(), original_delivery.token());
    assert_eq!(reread.epoch(), OWNER);
    assert_eq!(reread.due(), original_delivery.due());
    assert!(std::ptr::eq(bytes_after, bytes_before));
    let future = first.check(authority(EPOCH), Lookup::Loaded(adopted), &closed);
    assert_eq!(
        future,
        Err(Refusal::ClaimFromFutureOwner { claim_epoch: OWNER })
    );

    let crossed = restore(
        A,
        ONCE,
        Claimed(Claim::new(Pending::new(0, 0, ISSUED, EPOCH), CHANGED)),
    );
    let refused = adoption.check(authority(OWNER), Lookup::Loaded(crossed), &closed);
    assert_eq!(refused, Err(Refusal::ConflictingCommandBytes));
}

#[test]
fn adoption_refuses_a_claim_from_an_unissued_generation() {
    let horizon = window();
    let next = CommandGeneration::new(nz(2));
    let renewed = horizon.advance(next, Some(ISSUED)).expect("renew");
    let row = schedule(A, FIRST, ONCE);
    let first = update(poll(&row, EPOCH, 10, &renewed));
    let newer_claim = install(row, &first, &renewed, EPOCH, ORIGINAL);
    let unissued = poll(&newer_claim, OWNER, 0, &horizon).expect_err("unknown command generation");
    assert_eq!(
        unissued,
        Refusal::ClaimRetentionInconsistent {
            pending: Pending::new(0, 0, next, EPOCH),
            reason: IneligibleCommandGeneration::Unissued {
                issued_through: ISSUED
            },
        }
    );
    let newer_adoption = update(poll(&newer_claim, OWNER, 0, &renewed));
    let refused = newer_adoption.check(authority(OWNER), Lookup::Loaded(newer_claim), &horizon);
    assert_eq!(refused, Err(unissued));
}

#[test]
fn concrete_views_lend_original_bytes_and_keep_their_auto_traits() {
    fn auto_traits<T: Send + Sync + Unpin>() {}
    auto_traits::<Head<'_>>();
    auto_traits::<Lookup<'_>>();
    auto_traits::<Claim<'_>>();
    auto_traits::<Authority<'_>>();
    auto_traits::<Token<'_>>();
    auto_traits::<Delivery<'_>>();
    auto_traits::<Decision<'_, '_>>();
    auto_traits::<ReminderUpdate<'_, '_>>();
    auto_traits::<ReminderConsumption<'_, '_>>();
    auto_traits::<bombay_domain_durable::ReminderStop<'_, '_, &'_ [u8]>>();

    let bytes = Box::new([1, 2, 3]);
    let scope_id = Box::new(*b"one");
    let read_scope = StreamScope::new("deployment", "counter", scope_id.as_slice());
    let key_id = Box::new(*b"a");
    let row = Head::restore(
        Key::new(read_scope, key_id.as_slice()),
        FIRST,
        ONCE,
        Claimed(Claim::new(
            Pending::new(0, 0, ISSUED, EPOCH),
            bytes.as_slice(),
        )),
    )
    .expect("decoded row");
    let horizon = window();
    let machine_key_id = Box::new(*b"a");
    let machine_key = Key::new(SCOPE, machine_key_id.as_slice());
    let machine = Machine::new(machine_key, EPOCH);
    let (delivery, original) =
        dispatch(machine.poll(authority(EPOCH), &row, Time::from_unix_millis(0), &horizon));
    assert!(std::ptr::eq(original, bytes.as_slice()));
    assert!(std::ptr::eq(
        delivery.token().key().id(),
        machine_key_id.as_slice()
    ));
    assert_eq!(delivery.token().key().scope(), &SCOPE);
}
