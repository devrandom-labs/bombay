use std::num::NonZeroU64;

use bombay_domain_durable::{
    CommandResult, CommitPosition, CommitReceipt, DeduplicationRecord, DeduplicationStop,
    ReminderMutation, ReminderReceipt, ReminderStop, ResultRetention, StreamHead, StreamVersion,
    WriteFence, WriteRefusal, WriteRefusalReason,
};
use proptest::prelude::*;

use super::{
    A, Authority, B, CHANGED, Claim, Claimed, CommandGeneration, Complete, DeduplicationFence,
    DeduplicationKey, DeduplicationLookup, DeduplicationWindow, Delivery, EPOCH, FIRST, Generation,
    Head, HostingEpoch, ISSUED, Key, Lookup, Machine, ONCE, ORIGINAL, OTHER, OWNER, Pending,
    Progress, Refusal, ReminderConsumption, ReminderUpdate, SCOPE, Schedule, SkipMissed, Time,
    Token, Waiting, authority, claimed, consume, dispatch, fresh, generation, install, nz,
    periodic, poll, restore, schedule, update, window,
};

type Answer = CommandResult<u8, u8>;
type Receipt<'view> = ReminderReceipt<'static, &'view Answer>;
type Batch = Vec<ReminderMutation<Key<'static>, &'static [u8]>>;

#[derive(Debug, Eq, PartialEq)]
enum CommitPlan {
    Change { mutation: u8, reply: u8 },
    RecordNoOp(u8),
    RecordRejection(u8),
}

struct Write<'fence, 'request> {
    command: &'fence DeduplicationFence<'request>,
    fence: WriteFence,
    plan: CommitPlan,
}

impl<'fence, 'request> Write<'fence, 'request> {
    const fn new(
        command: &'fence DeduplicationFence<'request>,
        epoch: HostingEpoch,
        version: u64,
        plan: CommitPlan,
    ) -> Self {
        Self {
            command,
            fence: WriteFence::new(epoch, StreamVersion::new(version)),
            plan,
        }
    }

    const fn fence(&self) -> &WriteFence {
        &self.fence
    }
    const fn plan(&self) -> &CommitPlan {
        &self.plan
    }
}

const VERSION: u64 = 2;

fn change<'fence, 'request>(
    fence: &'fence DeduplicationFence<'request>,
    epoch: HostingEpoch,
    version: u64,
    amount: u8,
) -> Write<'fence, 'request> {
    Write::new(
        fence,
        epoch,
        version,
        CommitPlan::Change {
            mutation: amount,
            reply: amount + 10,
        },
    )
}

fn observed(epoch: HostingEpoch, version: u64) -> StreamHead {
    StreamHead::new(Some(epoch), StreamVersion::new(version))
}

#[derive(Debug)]
enum Admission<'view, 'request> {
    Apply,
    Refused(WriteRefusal),
    Reminder(Refusal),
    Stopped(Box<ReminderStop<'static, 'request, &'view Answer>>),
}

struct Read<'view> {
    epoch: HostingEpoch,
    version: u64,
    window: &'view DeduplicationWindow<'static>,
    reminder: Lookup<'static>,
    command: DeduplicationLookup<'static, Receipt<'view>>,
}

impl<'view> Read<'view> {
    // The test interpreter orders the real checks before mutating any of its fields.
    fn admit<'request>(
        self,
        consumption: &ReminderConsumption<'static, 'static>,
        write: &Write<'_, 'request>,
    ) -> Admission<'view, 'request> {
        let version = match write.fence().check(observed(self.epoch, self.version)) {
            Err(refused) if !matches!(refused.reason(), WriteRefusalReason::Conflict(_)) => {
                return Admission::Refused(refused);
            }
            checked => checked,
        };
        let fence = match consumption.bind(write.command, write.fence.epoch()) {
            Ok(fence) => fence,
            Err(refused) => return Admission::Reminder(refused),
        };
        let authority = authority(self.epoch);
        if let Err(stop) = fence.check_scoped(self.window, self.command) {
            return Admission::Stopped(Box::new(self.reminder.classify_stop(
                &consumption.token(),
                fence.payload(),
                authority,
                stop,
            )));
        }
        if let Err(refused) =
            consumption.check(authority, self.reminder, write.command, write.fence.epoch())
        {
            return Admission::Reminder(refused);
        }
        match version {
            Ok(()) => Admission::Apply,
            Err(refused) => Admission::Refused(refused),
        }
    }
}

fn fixture_claims() -> [Head<'static>; 2] {
    let pending = Pending::new(0, 0, ISSUED, EPOCH);
    [
        restore(A, ONCE, Claimed(Claim::new(pending, ORIGINAL))),
        Head::restore(
            B,
            generation(2),
            ONCE,
            Claimed(Claim::new(pending, CHANGED)),
        )
        .expect("second reminder has distinct bytes and generation"),
    ]
}

#[test]
fn crossed_fences_refuse_before_absence() {
    let [row_a, row_b] = fixture_claims();
    let horizon = window();
    let (delivery_a, bytes_a) = dispatch(poll(&row_a, EPOCH, 0, &horizon));
    let (delivery_b, bytes_b) = dispatch(poll(&row_b, EPOCH, 0, &horizon));
    let key_a = delivery_a.token().deduplication_key();
    let key_b = delivery_b.token().deduplication_key();
    let fence_a = fresh(&key_a, bytes_a, &horizon);
    let fence_b = fresh(&key_b, bytes_b, &horizon);
    let wrong_bytes = fresh(&key_a, bytes_b, &horizon);
    let machine = Machine::new(A, EPOCH);
    let refused = machine.consume(
        authority(EPOCH),
        Lookup::Loaded(row_a),
        &delivery_a,
        &wrong_bytes,
    );
    assert_eq!(
        refused.expect_err("changed bytes"),
        Refusal::ConflictingCommandBytes
    );

    let other_window = DeduplicationWindow::new(OTHER, ISSUED, None).expect("other scope");
    let other_key = DeduplicationKey::new(OTHER, key_a.command_id());
    let other_fence = fresh(&other_key, bytes_a, &other_window);
    for (fence, expected) in [
        (&fence_b, Refusal::WrongCommand),
        (&other_fence, Refusal::WrongCommandScope),
    ] {
        for lookup in [Lookup::Loaded(row_a), Lookup::Missing(A)] {
            let refused = machine.consume(authority(EPOCH), lookup, &delivery_a, fence);
            assert_eq!(refused.expect_err("crossed fence"), expected);
        }
    }
    let missing = machine.consume(authority(EPOCH), Lookup::Missing(A), &delivery_a, &fence_a);
    assert_eq!(missing.expect_err("exact cancelled key"), Refusal::Absent);
    let crossed = machine.consume(authority(EPOCH), Lookup::Missing(B), &delivery_a, &fence_a);
    assert_eq!(
        crossed.expect_err("absence for a different key"),
        Refusal::WrongReminder
    );
}

#[test]
fn crossed_writes_refuse_before_command_effects() {
    let [row_a, row_b] = fixture_claims();
    let horizon = window();
    let (delivery_a, bytes_a) = dispatch(poll(&row_a, EPOCH, 0, &horizon));
    let (delivery_b, bytes_b) = dispatch(poll(&row_b, EPOCH, 0, &horizon));
    let key_a = delivery_a.token().deduplication_key();
    let key_b = delivery_b.token().deduplication_key();
    let fence_a = fresh(&key_a, bytes_a, &horizon);
    let fence_b = fresh(&key_b, bytes_b, &horizon);
    let consumption_a = consume(row_a, &delivery_a, &fence_a);
    let consumption_b = consume(row_b, &delivery_b, &fence_b);
    let write_a = change(&fence_a, EPOCH, VERSION, 1);
    let write_b = change(&fence_b, EPOCH, VERSION, 2);
    assert_eq!(
        write_a.plan(),
        &CommitPlan::Change {
            mutation: 1,
            reply: 11
        }
    );
    assert_eq!(
        write_b.plan(),
        &CommitPlan::Change {
            mutation: 2,
            reply: 12
        }
    );
    for (row, consumption, own, crossed, own_fence) in [
        (row_a, &consumption_a, &write_a, &write_b, &fence_a),
        (row_b, &consumption_b, &write_b, &write_a, &fence_b),
    ] {
        let bound = consumption
            .bind(own.command, own.fence.epoch())
            .expect("own command");
        assert!(std::ptr::eq(bound, own_fence));
        let bound = consumption
            .bind(crossed.command, crossed.fence.epoch())
            .expect_err("another command's valid write");
        assert_eq!(bound, Refusal::WrongCommand);
        let checked = consumption.check(
            authority(EPOCH),
            Lookup::Loaded(row),
            crossed.command,
            crossed.fence.epoch(),
        );
        assert_eq!(checked, Err(Refusal::WrongCommand));

        let mut store = Store::new();
        store.rows = [
            Some(Row::new(row_a, ORIGINAL)),
            Some(Row::new(row_b, CHANGED)),
        ];
        store.version = VERSION;
        let previous = store.snapshot();
        let result = store.settle(consumption, crossed, Vec::new(), DeliveryOutcome::Confirmed);
        assert_eq!(result, Outcome::Reminder(Refusal::WrongCommand));
        assert_eq!(store.snapshot(), previous);
    }

    let other_window = DeduplicationWindow::new(OTHER, ISSUED, None).expect("other scope");
    let other_key = DeduplicationKey::new(OTHER, key_a.command_id());
    let other_fence = fresh(&other_key, bytes_a, &other_window);
    let different_scope = change(&other_fence, EPOCH, VERSION, 3);
    let refused = consumption_a
        .bind(different_scope.command, different_scope.fence.epoch())
        .expect_err("scope");
    assert_eq!(refused, Refusal::WrongCommandScope);
    let refused = consumption_a.check(
        authority(EPOCH),
        Lookup::Missing(A),
        different_scope.command,
        different_scope.fence.epoch(),
    );
    assert_eq!(refused, Err(Refusal::WrongCommandScope));
}

#[test]
fn delivery_fences_every_part_of_the_claim() {
    let horizon = window();
    let plan = periodic(10, 5, SkipMissed);
    let row = restore(A, plan, claimed(1, 2, EPOCH));
    let (delivery, _) = dispatch(poll(&row, EPOCH, 0, &horizon));
    let key = delivery.token().deduplication_key();
    let fence = fresh(&key, ORIGINAL, &horizon);
    let machine = Machine::new(A, EPOCH);
    for altered in [
        Token::new(A, generation(2), 1, ISSUED),
        Token::new(A, FIRST, 0, ISSUED),
        Token::new(A, FIRST, 1, CommandGeneration::new(nz(2))),
        Token::new(B, FIRST, 1, ISSUED),
        Token::new(Key::new(OTHER, A.id()), FIRST, 1, ISSUED),
    ] {
        let offered_key = altered.deduplication_key();
        let offered_window = DeduplicationWindow::new(
            *offered_key.scope(),
            offered_key.command_id().generation(),
            None,
        )
        .expect("offered identity is freshly admissible");
        let offered_fence = fresh(&offered_key, ORIGINAL, &offered_window);
        let offered = Delivery::new(altered, EPOCH, delivery.due());
        let refusal = machine.consume(
            authority(EPOCH),
            Lookup::Loaded(row),
            &offered,
            &offered_fence,
        );
        assert_eq!(
            refusal.expect_err("altered identity"),
            if altered.key() == &A {
                Refusal::StaleDelivery
            } else {
                Refusal::WrongReminder
            }
        );
    }
    for offered in [
        Delivery::new(*delivery.token(), OWNER, delivery.due()),
        Delivery::new(*delivery.token(), EPOCH, Time::from_unix_millis(16)),
    ] {
        let refusal = machine.consume(authority(EPOCH), Lookup::Loaded(row), &offered, &fence);
        assert_eq!(refusal.expect_err("altered offer"), Refusal::StaleDelivery);
    }
}

#[test]
fn poll_and_delivery_validate_authority_and_row_before_dispatch() {
    let horizon = window();
    let plan = periodic(10, 5, SkipMissed);
    let row = restore(A, plan, claimed(1, 2, EPOCH));
    let (delivery, _) = dispatch(poll(&row, EPOCH, 0, &horizon));
    let key = delivery.token().deduplication_key();
    let fence = fresh(&key, ORIGINAL, &horizon);
    let machine = Machine::new(A, EPOCH);
    let foreign = Authority::new(OTHER, Some(OWNER));
    let refused = machine.consume(foreign, Lookup::Missing(B), &delivery, &fence);
    assert_eq!(
        refused.expect_err("authority scope precedes epoch and key"),
        Refusal::WrongAuthorityScope
    );
    let wrong_authority = machine.poll(foreign, &row, Time::from_unix_millis(15), &horizon);
    assert_eq!(
        wrong_authority.expect_err("authority is scoped"),
        Refusal::WrongAuthorityScope
    );
    let wrong_lookup =
        Machine::new(B, EPOCH).poll(authority(EPOCH), &row, Time::from_unix_millis(15), &horizon);
    assert_eq!(
        wrong_lookup.expect_err("crossed row"),
        Refusal::WrongReminder
    );

    let other_window = DeduplicationWindow::new(OTHER, ISSUED, None).expect("crossed window");
    let wrong_scope = poll(&row, EPOCH, 15, &other_window);
    assert_eq!(
        wrong_scope.expect_err("crossed window"),
        Refusal::WrongCommandScope
    );
    let future = restore(A, plan, claimed(1, 2, OWNER));
    let refused = machine.consume(authority(EPOCH), Lookup::Loaded(future), &delivery, &fence);
    assert_eq!(
        refused.expect_err("future claim"),
        Refusal::ClaimFromFutureOwner { claim_epoch: OWNER }
    );
    let refused = poll(&future, EPOCH, 15, &horizon);
    assert_eq!(
        refused.expect_err("future claim"),
        Refusal::ClaimFromFutureOwner { claim_epoch: OWNER }
    );

    let later_owner = Machine::new(A, OWNER);
    let late = Delivery::new(*delivery.token(), OWNER, delivery.due());
    let refused = later_owner.consume(authority(OWNER), Lookup::Loaded(row), &late, &fence);
    assert_eq!(
        refused.expect_err("unadopted claim"),
        Refusal::StaleDelivery
    );
    let fenced = machine.consume(authority(OWNER), Lookup::Loaded(future), &delivery, &fence);
    assert!(matches!(fenced, Err(Refusal::EpochFenced(_))));
    let waiting = schedule(A, FIRST, plan);
    let stale = machine.consume(authority(EPOCH), Lookup::Loaded(waiting), &delivery, &fence);
    assert_eq!(
        stale.expect_err("claim not yet committed"),
        Refusal::StaleDelivery
    );
}

#[test]
fn commit_fences_the_write_owner_and_observed_claim() {
    let horizon = window();
    let plan = periodic(10, 5, SkipMissed);
    let row = restore(A, plan, claimed(1, 2, EPOCH));
    let future = restore(A, plan, claimed(1, 2, OWNER));
    let (delivery, _) = dispatch(poll(&row, EPOCH, 0, &horizon));
    let late = Delivery::new(*delivery.token(), OWNER, delivery.due());
    let key = delivery.token().deduplication_key();
    let fence = fresh(&key, ORIGINAL, &horizon);
    let new_consumption = consume(future, &late, &fence);
    let old_write = change(&fence, EPOCH, VERSION, 1);
    let epoch_mismatch = EPOCH.check(Some(OWNER)).expect_err("old write epoch");
    let bound = new_consumption
        .bind(old_write.command, old_write.fence.epoch())
        .expect_err("old write with exact bytes");
    assert_eq!(bound, Refusal::EpochFenced(epoch_mismatch));
    let full = new_consumption.check(
        authority(OWNER),
        Lookup::Loaded(future),
        old_write.command,
        old_write.fence.epoch(),
    );
    assert_eq!(full, Err(Refusal::EpochFenced(epoch_mismatch)));

    let new_write = change(&fence, OWNER, VERSION, 1);
    let replaced = Head::restore(A, generation(2), plan, future.progress())
        .expect("replacement with the same claim stamp and bytes");
    let refused = new_consumption.check(
        authority(OWNER),
        Lookup::Loaded(replaced),
        new_write.command,
        new_write.fence.epoch(),
    );
    assert_eq!(refused, Err(Refusal::SupersededWrite));
    let changed = restore(
        A,
        plan,
        Claimed(Claim::new(Pending::new(1, 2, ISSUED, OWNER), CHANGED)),
    );
    let refused = new_consumption.check(
        authority(OWNER),
        Lookup::Loaded(changed),
        new_write.command,
        new_write.fence.epoch(),
    );
    assert_eq!(refused, Err(Refusal::ConflictingCommandBytes));
    let crossed = new_consumption.check(
        authority(OWNER),
        Lookup::Missing(B),
        new_write.command,
        new_write.fence.epoch(),
    );
    assert_eq!(crossed, Err(Refusal::WrongReminder));
    let absent = new_consumption.check(
        authority(OWNER),
        Lookup::Missing(A),
        new_write.command,
        new_write.fence.epoch(),
    );
    assert_eq!(absent, Err(Refusal::Absent));
    let fenced = new_consumption.check(
        authority(EPOCH),
        Lookup::Missing(B),
        old_write.command,
        old_write.fence.epoch(),
    );
    assert_eq!(
        fenced,
        Err(Refusal::EpochFenced(
            OWNER.check(Some(EPOCH)).expect_err("changed authority")
        ))
    );

    let previous_consumption = consume(row, &delivery, &fence);
    let future_row = previous_consumption.check(
        authority(EPOCH),
        Lookup::Loaded(future),
        old_write.command,
        old_write.fence.epoch(),
    );
    assert_eq!(
        future_row,
        Err(Refusal::ClaimFromFutureOwner { claim_epoch: OWNER })
    );
}

#[test]
fn a_version_regression_precedes_a_duplicate_and_a_duplicate_precedes_forward_conflict() {
    let [row, _] = fixture_claims();
    let horizon = window();
    let (delivery, bytes) = dispatch(poll(&row, EPOCH, 0, &horizon));
    let key = delivery.token().deduplication_key();
    let fence = fresh(&key, bytes, &horizon);
    let consumption = consume(row, &delivery, &fence);
    let write = change(&fence, EPOCH, VERSION, 1);
    let receipt = CommitReceipt::new(StreamVersion::new(3), CommitPosition::new(1));
    let result = CommandResult::Committed { reply: 11, receipt };
    let settled = restore(A, ONCE, Progress::Cursor(Complete { last: 0 }));
    for (version, reminder) in [
        (1, Lookup::Missing(B)),
        (1, Lookup::Loaded(row)),
        (3, Lookup::Loaded(settled)),
        (3, Lookup::Missing(A)),
    ] {
        let record = DeduplicationRecord::new(key, bytes, ReminderReceipt::restore(A, &result))
            .expect("committed result");
        let admission = Read {
            epoch: EPOCH,
            version,
            window: &horizon,
            reminder,
            command: DeduplicationLookup::Recorded(record),
        }
        .admit(&consumption, &write);
        match admission {
            Admission::Refused(refused) if version == 1 => {
                let WriteRefusalReason::VersionRegressed(mismatch) = refused.reason() else {
                    panic!("regression must retain its cause: {refused:?}");
                };
                assert_eq!(mismatch.expected(), StreamVersion::new(2));
                assert_eq!(mismatch.observed(), StreamVersion::new(1));
            }
            Admission::Stopped(stop) if version == 3 => {
                let ReminderStop::Command(stop) = *stop else {
                    panic!("forward conflict should retain command evidence");
                };
                let DeduplicationStop::DuplicateRecorded(stored) = stop.into_stop() else {
                    panic!("forward conflict should return exact duplicate");
                };
                assert_eq!(stored.reminder(), &A);
                assert_eq!(stored.into_recorded_result(), &result);
            }
            other => panic!("wrong precedence at version {version}: {other:?}"),
        }
    }
    let admission = Read {
        epoch: EPOCH,
        version: 3,
        window: &horizon,
        reminder: Lookup::Loaded(row),
        command: DeduplicationLookup::Missing(key),
    }
    .admit(&consumption, &write);
    assert!(matches!(admission, Admission::Refused(refused) if
        matches!(refused.reason(), WriteRefusalReason::Conflict(_))));
}

#[test]
fn bytes_are_bound_before_a_duplicate_or_expiry_can_answer_the_offer() {
    let [row, _] = fixture_claims();
    let horizon = window();
    let (delivery, bytes) = dispatch(poll(&row, EPOCH, 0, &horizon));
    let key = delivery.token().deduplication_key();
    let fence = fresh(&key, bytes, &horizon);
    let forged = fresh(&key, CHANGED, &horizon);
    let consumption = consume(row, &delivery, &fence);
    let recorded = CommandResult::Committed {
        reply: 11,
        receipt: CommitReceipt::new(StreamVersion::new(3), CommitPosition::new(1)),
    };
    let expired = horizon
        .advance(ISSUED, Some(ISSUED))
        .expect("cancelled row released hold");
    for window in [&horizon, &expired] {
        let read = || Read {
            epoch: EPOCH,
            version: 3,
            window,
            reminder: Lookup::Missing(A),
            command: if window.expired_through().is_some() {
                DeduplicationLookup::Missing(key)
            } else {
                DeduplicationLookup::Recorded(
                    DeduplicationRecord::new(key, bytes, ReminderReceipt::restore(A, &recorded))
                        .expect("original receipt"),
                )
            },
        };
        let forged_write = change(&forged, EPOCH, VERSION, 1);
        let bound = consumption
            .bind(forged_write.command, forged_write.fence.epoch())
            .expect_err("original bytes are mandatory");
        assert_eq!(bound, Refusal::ConflictingCommandBytes);
        let checked = consumption.check(
            authority(EPOCH),
            Lookup::Missing(A),
            forged_write.command,
            forged_write.fence.epoch(),
        );
        assert_eq!(checked, Err(Refusal::ConflictingCommandBytes));
        let refused = read().admit(&consumption, &forged_write);
        assert!(
            matches!(
                refused,
                Admission::Reminder(Refusal::ConflictingCommandBytes)
            ),
            "{refused:?}"
        );
        let correct = change(&fence, EPOCH, VERSION, 1);
        let result = read().admit(&consumption, &correct);
        let Admission::Stopped(stop) = result else {
            panic!("original command should return classified evidence: {result:?}");
        };
        let ReminderStop::Command(stop) = *stop else {
            panic!("matching evidence should retain the command");
        };
        match stop.into_stop() {
            DeduplicationStop::DuplicateRecorded(receipt) if window.expired_through().is_none() => {
                assert_eq!(receipt.into_recorded_result(), &recorded);
            }
            DeduplicationStop::RetentionExpired {
                through,
                recorded: None,
            } if window.expired_through() == Some(ISSUED) => {
                assert_eq!(through, ISSUED);
            }
            other => panic!("wrong admission stop: {other:?}"),
        }
    }
}

#[test]
fn commit_preserves_the_expired_refusal_and_any_inconsistent_claim() {
    let row = restore(A, ONCE, claimed(0, 0, EPOCH));
    let live = window();
    let expired = live
        .advance(ISSUED, Some(ISSUED))
        .expect("inconsistent recovery fixture");
    let (delivery, bytes) = dispatch(poll(&row, EPOCH, 0, &live));
    let key = delivery.token().deduplication_key();
    let fence = fresh(&key, bytes, &live);
    let consumption = consume(row, &delivery, &fence);
    let write = change(&fence, EPOCH, VERSION, 1);
    for reminder in [Lookup::Loaded(row), Lookup::Missing(A)] {
        let result = Read {
            epoch: EPOCH,
            version: VERSION,
            window: &expired,
            reminder,
            command: DeduplicationLookup::Missing(key),
        }
        .admit(&consumption, &write);
        let Admission::Stopped(stop) = result else {
            panic!("retention must stop execution: {result:?}");
        };
        let stop = match *stop {
            ReminderStop::Inconsistent { head, stop } if reminder == Lookup::Loaded(row) => {
                assert_eq!(head, row);
                stop
            }
            ReminderStop::Command(stop) if reminder == Lookup::Missing(A) => stop,
            other => panic!("wrong outcome for {reminder:?}: {other:?}"),
        };
        assert_eq!(stop.key(), &key);
        assert!(
            matches!(stop.stop(), DeduplicationStop::RetentionExpired { through, recorded: None } if *through == ISSUED)
        );
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeliveryOutcome {
    Confirmed,
    Aborted,
    LostCommitted,
    LostAborted,
}

#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Committed(CommitReceipt),
    Aborted,
    Uncertain,
    Exhausted,
    Reminder(Refusal),
    Version,
    Duplicate,
    Retention,
}

#[derive(Clone, Copy)]
struct Row {
    head: Head<'static>,
    original: &'static [u8],
}

impl Row {
    const fn new(head: Head<'static>, original: &'static [u8]) -> Self {
        Self { head, original }
    }
}

struct Entry {
    key: DeduplicationKey<'static>,
    reminder: Key<'static>,
    original: &'static [u8],
    answer: Answer,
}

struct Store {
    rows: [Option<Row>; 2],
    generation: Option<Generation>,
    epoch: HostingEpoch,
    window: DeduplicationWindow<'static>,
    records: Vec<Entry>,
    version: u64,
    position: u64,
    effects: u64,
}

fn index(key: Key<'_>) -> usize {
    usize::from(key == B)
}

impl Store {
    fn new() -> Self {
        Self {
            rows: [None, None],
            generation: None,
            epoch: EPOCH,
            window: window(),
            records: Vec::new(),
            version: 0,
            position: 0,
            effects: 0,
        }
    }

    fn lookup(&self, key: Key<'static>) -> Lookup<'static> {
        self.rows[index(key)].map_or(Lookup::Missing(key), |row| Lookup::Loaded(row.head))
    }

    fn read(&self, key: Key<'static>, command_key: DeduplicationKey<'static>) -> Read<'_> {
        let record = self.records.iter().find(|entry| entry.key == command_key);
        let command = if let Some(entry) = record {
            let receipt = ReminderReceipt::restore(entry.reminder, &entry.answer);
            DeduplicationLookup::Recorded(
                DeduplicationRecord::new(entry.key, entry.original, receipt)
                    .expect("committed record"),
            )
        } else {
            DeduplicationLookup::Missing(command_key)
        };
        Read {
            epoch: self.epoch,
            version: self.version,
            window: &self.window,
            reminder: self.lookup(key),
            command,
        }
    }

    fn apply(
        rows: &mut [Option<Row>; 2],
        watermark: &mut Option<Generation>,
        batch: Batch,
    ) -> Result<(), Outcome> {
        for mutation in batch {
            match mutation {
                ReminderMutation::Cancel { key } => rows[index(key)] = None,
                ReminderMutation::Upsert {
                    key,
                    schedule: plan,
                    payload,
                } => {
                    let generation = match *watermark {
                        None => FIRST,
                        Some(previous) => previous.checked_next().ok_or(Outcome::Exhausted)?,
                    };
                    rows[index(key)] = Some(Row::new(schedule(key, generation, plan), payload));
                    *watermark = Some(generation);
                }
            }
        }
        Ok(())
    }

    fn mutate(&mut self, batch: Batch) -> Result<(), Outcome> {
        let mut rows = self.rows;
        let mut generation = self.generation;
        Self::apply(&mut rows, &mut generation, batch)?;
        self.rows = rows;
        self.generation = generation;
        self.version += 1;
        self.position += 1;
        Ok(())
    }

    fn claim(&mut self, proposal: &ReminderUpdate<'static, 'static>) -> Result<(), Refusal> {
        let key = *proposal.key();
        let lookup = self.lookup(key);
        proposal.check(authority(self.epoch), lookup, &self.window)?;
        let row = self.rows[index(key)].expect("checked row is present");
        let head = install(row.head, proposal, &self.window, self.epoch, row.original);
        self.rows[index(key)] = Some(Row::new(head, row.original));
        Ok(())
    }

    fn settle(
        &mut self,
        consumption: &ReminderConsumption<'static, 'static>,
        write: &Write<'_, '_>,
        batch: Batch,
        reply: DeliveryOutcome,
    ) -> Outcome {
        let key = *consumption.key();
        let command_key = consumption.token().deduplication_key();
        match self.read(key, command_key).admit(consumption, write) {
            Admission::Apply => {}
            Admission::Reminder(refused) => return Outcome::Reminder(refused),
            Admission::Refused(_) => return Outcome::Version,
            Admission::Stopped(stop) => {
                let ReminderStop::Command(stop) = *stop else {
                    panic!("fixture diverged: {stop:?}");
                };
                return if matches!(stop.stop(), DeduplicationStop::DuplicateRecorded(_)) {
                    Outcome::Duplicate
                } else {
                    Outcome::Retention
                };
            }
        }

        let mut rows = self.rows;
        let mut generation = self.generation;
        let previous = rows[index(key)].expect("current claim");
        let progress = Progress::Cursor(consumption.next());
        let head = Head::restore(
            key,
            consumption.generation(),
            previous.head.schedule(),
            progress,
        )
        .expect("produced cursor remains valid");
        rows[index(key)] = Some(Row::new(head, previous.original));
        if let Err(refusal) = Self::apply(&mut rows, &mut generation, batch) {
            return refusal;
        }
        match reply {
            DeliveryOutcome::Aborted => return Outcome::Aborted,
            DeliveryOutcome::LostAborted => return Outcome::Uncertain,
            DeliveryOutcome::Confirmed | DeliveryOutcome::LostCommitted => {}
        }

        self.position += 1;
        let answer = match *write.plan() {
            CommitPlan::Change { mutation, reply } => {
                self.effects += u64::from(mutation);
                self.version += 1;
                CommandResult::Committed {
                    reply,
                    receipt: self.receipt(),
                }
            }
            CommitPlan::RecordNoOp(reply) => CommandResult::NoOpAccepted {
                reply,
                retention: ResultRetention::Recorded(self.receipt()),
            },
            CommitPlan::RecordRejection(rejection) => CommandResult::DomainRejected {
                rejection,
                retention: ResultRetention::Recorded(self.receipt()),
            },
        };
        self.rows = rows;
        self.generation = generation;
        self.records.push(Entry {
            key: command_key,
            reminder: key,
            original: previous.original,
            answer,
        });
        if reply == DeliveryOutcome::Confirmed {
            Outcome::Committed(self.receipt())
        } else {
            Outcome::Uncertain
        }
    }

    fn receipt(&self) -> CommitReceipt {
        CommitReceipt::new(
            StreamVersion::new(self.version),
            CommitPosition::new(self.position),
        )
    }

    fn issue(&mut self) {
        let next = self
            .window
            .issued_through()
            .checked_next()
            .expect("small test horizon");
        self.window = self
            .window
            .advance(next, self.window.expired_through())
            .expect("issue");
    }

    fn expire(&mut self) {
        let issued = self.window.issued_through();
        let expiry = self
            .rows
            .iter()
            .flatten()
            .filter_map(|row| row.head.pending_token())
            .map(|token| token.command_generation().get().get() - 1)
            .min()
            .unwrap_or_else(|| issued.get().get());
        let expired = NonZeroU64::new(expiry).map(CommandGeneration::new);
        self.window = self
            .window
            .advance(issued, expired)
            .expect("retention holds active claims");
        self.records.retain(|entry| {
            expired.is_none_or(|through| entry.key.command_id().generation() > through)
        });
    }

    fn snapshot(&self) -> Snapshot {
        Snapshot {
            rows: self.rows.map(|row| {
                row.map(|row| {
                    let phase = match row.head.progress() {
                        Progress::Cursor(Waiting { next: 0 }) => Phase::Waiting,
                        Progress::Cursor(Complete { last: 0 }) => Phase::Settled,
                        Claimed(claim) => {
                            let pending = claim.pending();
                            assert_eq!(pending.sequence(), 0);
                            assert_eq!(pending.through(), 0);
                            assert_eq!(claim.original(), row.original);
                            Phase::Claimed {
                                issue: pending.command_generation().get().get(),
                                epoch: pending.epoch(),
                            }
                        }
                        Progress::Cursor(other) => panic!("one-shot fixture: {other:?}"),
                    };
                    ModelRow {
                        generation: row.head.generation().get().get(),
                        phase,
                        original: row.original,
                    }
                })
            }),
            last: self.generation.map_or(0, |value| value.get().get()),
            epoch: self.epoch,
            issued: self.window.issued_through().get().get(),
            expired: self
                .window
                .expired_through()
                .map_or(0, |value| value.get().get()),
            version: self.version,
            position: self.position,
            effects: self.effects,
            receipts: self
                .records
                .iter()
                .map(|entry| {
                    let CommandResult::Committed { reply, receipt } = entry.answer else {
                        panic!("only mutating decisions form the generated trace");
                    };
                    Record {
                        slot: index(entry.reminder),
                        generation: (entry.key.command_id().discriminator().get() >> 65) as u64,
                        issue: entry.key.command_id().generation().get().get(),
                        original: entry.original,
                        reply,
                        receipt,
                    }
                })
                .collect(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Waiting,
    Claimed { issue: u64, epoch: HostingEpoch },
    Settled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ModelRow {
    generation: u64,
    phase: Phase,
    original: &'static [u8],
}

#[derive(Debug, PartialEq, Eq)]
struct Record {
    slot: usize,
    generation: u64,
    issue: u64,
    original: &'static [u8],
    reply: u8,
    receipt: CommitReceipt,
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    rows: [Option<ModelRow>; 2],
    last: u64,
    epoch: HostingEpoch,
    issued: u64,
    expired: u64,
    version: u64,
    position: u64,
    effects: u64,
    receipts: Vec<Record>,
}

impl Snapshot {
    fn new() -> Self {
        Self {
            rows: [None, None],
            last: 0,
            epoch: EPOCH,
            issued: 1,
            expired: 0,
            version: 0,
            position: 0,
            effects: 0,
            receipts: Vec::new(),
        }
    }

    fn replace(&mut self, slot: usize, original: &'static [u8]) {
        self.last += 1;
        self.rows[slot] = Some(ModelRow {
            generation: self.last,
            phase: Phase::Waiting,
            original,
        });
        self.version += 1;
        self.position += 1;
    }

    fn expire(&mut self) {
        while self.expired < self.issued
            && self.rows.iter().flatten().all(|row| {
                !matches!(row.phase, Phase::Claimed { issue, .. } if issue == self.expired + 1)
            })
        {
            self.expired += 1;
        }
        self.receipts.retain(|record| record.issue > self.expired);
    }

    fn prepare_claim(&self, slot: usize) -> Option<ClaimAttempt> {
        let row = self.rows[slot]?;
        let issue = match row.phase {
            Phase::Waiting if self.expired < self.issued => self.issued,
            Phase::Claimed { issue, epoch } if epoch != self.epoch => issue,
            _ => return None,
        };
        Some(ClaimAttempt {
            slot,
            row,
            issue,
            epoch: self.epoch,
        })
    }

    fn claim(&mut self, attempt: ClaimAttempt) -> Result<(), Refusal> {
        attempt
            .epoch
            .check(Some(self.epoch))
            .map_err(Refusal::EpochFenced)?;
        match self.rows[attempt.slot] {
            None => return Err(Refusal::Absent),
            Some(row) if row != attempt.row => return Err(Refusal::SupersededWrite),
            Some(_) => {}
        }
        if self.expired >= attempt.issue {
            return Err(Refusal::ProposedGenerationIneligible {
                offered: CommandGeneration::new(nz(attempt.issue)),
                reason: super::IneligibleCommandGeneration::Expired {
                    through: CommandGeneration::new(nz(self.expired)),
                },
            });
        }
        let phase = Phase::Claimed {
            issue: attempt.issue,
            epoch: self.epoch,
        };
        self.rows[attempt.slot] = Some(ModelRow {
            phase,
            ..attempt.row
        });
        Ok(())
    }

    fn prepare_run(&self, slot: usize) -> Option<RunAttempt> {
        let row = self.rows[slot]?;
        let Phase::Claimed { issue, epoch } = row.phase else {
            return None;
        };
        if epoch != self.epoch {
            return None;
        }
        Some(RunAttempt {
            slot,
            row,
            issue,
            epoch,
            version: self.version,
        })
    }

    fn run(&mut self, attempt: RunAttempt, reply: DeliveryOutcome) -> Outcome {
        if self.epoch != attempt.epoch || self.version < attempt.version {
            return Outcome::Version;
        }
        if self.expired >= attempt.issue {
            return Outcome::Retention;
        }
        if self
            .receipts
            .iter()
            .any(|entry| entry.issue == attempt.issue && entry.generation == attempt.row.generation)
        {
            return Outcome::Duplicate;
        }
        match self.rows[attempt.slot] {
            None => return Outcome::Reminder(Refusal::Absent),
            Some(row) if row != attempt.row => return Outcome::Reminder(Refusal::SupersededWrite),
            Some(_) => {}
        }
        if self.version > attempt.version {
            return Outcome::Version;
        }
        match reply {
            DeliveryOutcome::Aborted => return Outcome::Aborted,
            DeliveryOutcome::LostAborted => return Outcome::Uncertain,
            DeliveryOutcome::Confirmed | DeliveryOutcome::LostCommitted => {}
        }
        let amount = [1, 2][attempt.slot];
        self.effects += u64::from(amount);
        self.version += 1;
        self.position += 1;
        let receipt = CommitReceipt::new(
            StreamVersion::new(self.version),
            CommitPosition::new(self.position),
        );
        self.receipts.push(Record {
            slot: attempt.slot,
            generation: attempt.row.generation,
            issue: attempt.issue,
            original: attempt.row.original,
            reply: amount + 10,
            receipt,
        });
        self.rows[attempt.slot] = Some(ModelRow {
            phase: Phase::Settled,
            ..attempt.row
        });
        if reply == DeliveryOutcome::Confirmed {
            Outcome::Committed(receipt)
        } else {
            Outcome::Uncertain
        }
    }
}

#[derive(Clone, Copy)]
struct ClaimAttempt {
    slot: usize,
    row: ModelRow,
    issue: u64,
    epoch: HostingEpoch,
}

#[derive(Clone, Copy)]
struct RunAttempt {
    slot: usize,
    row: ModelRow,
    issue: u64,
    epoch: HostingEpoch,
    version: u64,
}

struct PreparedClaim {
    proposal: ReminderUpdate<'static, 'static>,
    attempt: ClaimAttempt,
}

struct PreparedRun {
    consumption: ReminderConsumption<'static, 'static>,
    attempt: RunAttempt,
    bytes: &'static [u8],
}

fn prepare_claim(store: &Store, model: &Snapshot, slot: usize) -> Option<PreparedClaim> {
    let expected = model.prepare_claim(slot);
    let actual = store.rows[slot].and_then(|row| {
        match poll(&row.head, store.epoch, 10, &store.window).expect("coherent read") {
            super::Decision::Write(proposal) => Some(proposal),
            _ => None,
        }
    });
    match (actual, expected) {
        (Some(proposal), Some(attempt)) => Some(PreparedClaim { proposal, attempt }),
        (None, None) => None,
        other => panic!(
            "claim proposal divergence: actual {:?}, expected {}",
            other.0,
            other.1.is_some()
        ),
    }
}

fn prepare_run(store: &Store, model: &Snapshot, slot: usize) -> Option<PreparedRun> {
    let expected = model.prepare_run(slot);
    let actual = store.rows[slot].and_then(|row| {
        let decision = poll(&row.head, store.epoch, 0, &store.window).expect("coherent read");
        let super::Decision::Dispatch { delivery, original } = decision else {
            return None;
        };
        let key = delivery.token().deduplication_key();
        let fence = fresh(&key, original, &store.window);
        Some((consume(row.head, &delivery, &fence), original))
    });
    match (actual, expected) {
        (Some((consumption, bytes)), Some(attempt)) => Some(PreparedRun {
            consumption,
            attempt,
            bytes,
        }),
        (None, None) => None,
        other => panic!(
            "consumption proposal divergence: actual {:?}, expected {}",
            other.0,
            other.1.is_some()
        ),
    }
}

fn apply_run(
    store: &mut Store,
    model: &mut Snapshot,
    prepared: &PreparedRun,
    reply: DeliveryOutcome,
) {
    let key = prepared.consumption.token().deduplication_key();
    let before = DeduplicationWindow::new(SCOPE, key.command_id().generation(), None)
        .expect("original read");
    let fence = fresh(&key, prepared.bytes, &before);
    let attempt = prepared.attempt;
    let write = change(&fence, attempt.epoch, attempt.version, [1, 2][attempt.slot]);
    let expected = model.run(attempt, reply);
    let actual = store.settle(&prepared.consumption, &write, Vec::new(), reply);
    assert_eq!(actual, expected);
}

const KEYS: [Key<'static>; 2] = [A, B];

fn upsert(
    key: Key<'static>,
    schedule: Schedule,
    payload: &'static [u8],
) -> ReminderMutation<Key<'static>, &'static [u8]> {
    ReminderMutation::Upsert {
        key,
        schedule,
        payload,
    }
}

proptest! {
    #[test]
    fn competing_transactions_agree_with_an_independent_two_key_model(
        steps in proptest::collection::vec((0..12u8, 0..2usize, 0..4usize), 1..85),
    ) {
        let mut store = Store::new();
        let mut model = Snapshot::new();
        let mut waiting_claim = None;
        let mut waiting_run = None;
        let replies = [DeliveryOutcome::Confirmed, DeliveryOutcome::Aborted,
            DeliveryOutcome::LostCommitted, DeliveryOutcome::LostAborted];

        for (action, slot, variant) in steps {
            let key = KEYS[slot];
            match action {
                0 | 1 => {
                    let original = if action == 0 { ORIGINAL } else { CHANGED };
                    store.mutate(vec![upsert(key, ONCE, original)]).expect("create or replace");
                    model.replace(slot, original);
                }
                2 => {
                    store.mutate(vec![ReminderMutation::Cancel { key }]).expect("cancel");
                    model.rows[slot] = None;
                    model.version += 1;
                    model.position += 1;
                }
                3 => waiting_claim = prepare_claim(&store, &model, slot),
                4 => {
                    if let Some(prepared) = waiting_claim.take() {
                        let actual = store.claim(&prepared.proposal);
                        let expected = model.claim(prepared.attempt);
                        prop_assert_eq!(actual, expected);
                    }
                }
                5 => {
                    if let Some(prepared) = prepare_claim(&store, &model, slot) {
                        let actual = store.claim(&prepared.proposal);
                        let expected = model.claim(prepared.attempt);
                        prop_assert_eq!(actual, expected);
                    }
                }
                6 => waiting_run = prepare_run(&store, &model, slot),
                7 => {
                    if let Some(prepared) = &waiting_run {
                        apply_run(&mut store, &mut model, prepared, replies[variant]);
                    }
                }
                8 => {
                    if let Some(prepared) = prepare_run(&store, &model, slot) {
                        apply_run(&mut store, &mut model, &prepared, replies[variant]);
                    }
                }
                9 => {
                    store.epoch = OWNER;
                    model.epoch = OWNER;
                }
                10 => {
                    store.issue();
                    model.issued += 1;
                }
                11 => {
                    store.expire();
                    model.expire();
                }
                _ => panic!("the operation generator is bounded"),
            }
            prop_assert_eq!(&store.snapshot(), &model);
        }
    }
}

fn claim_current(store: &mut Store, key: Key<'static>, now: u64) -> Head<'static> {
    let row = store.rows[index(key)].expect("scheduled row");
    let proposal = update(poll(&row.head, store.epoch, now, &store.window));
    store.claim(&proposal).expect("eligible claim");
    store.rows[index(key)].expect("claimed row").head
}

#[test]
fn replacement_uses_its_own_grid_and_old_periodic_deliveries_stay_fenced() {
    let mut store = Store::new();
    store
        .mutate(vec![upsert(A, periodic(0, 5, SkipMissed), ORIGINAL)])
        .expect("first plan");
    let original = claim_current(&mut store, A, 10);
    let (old_delivery, old_bytes) = dispatch(poll(&original, EPOCH, 10, &store.window));
    let old_key = old_delivery.token().deduplication_key();
    let horizon = window();
    let old_fence = fresh(&old_key, old_bytes, &horizon);
    let old_consumption = consume(original, &old_delivery, &old_fence);
    let old_write = change(&old_fence, EPOCH, store.version, 1);

    for first in [50, 7] {
        store
            .mutate(vec![upsert(
                A,
                periodic(first, 4, super::CoalesceLatest),
                CHANGED,
            )])
            .expect("replace");
        let replacement = store.rows[index(A)].expect("replacement").head;
        assert!(replacement.generation() > original.generation());
        let decision = poll(&replacement, EPOCH, first - 1, &store.window);
        assert!(
            matches!(decision, Ok(super::Decision::WaitUntil(due)) if due.unix_millis() == first)
        );
        let now = 20u64.max(first);
        let row = claim_current(&mut store, A, now);
        let (delivery, bytes) = dispatch(poll(&row, EPOCH, now, &store.window));
        assert_eq!(
            delivery.due().unix_millis(),
            if first == 50 { 50 } else { 19 }
        );
        assert_eq!(bytes, CHANGED);
        let stale = Machine::new(A, EPOCH).consume(
            authority(EPOCH),
            Lookup::Loaded(row),
            &old_delivery,
            &old_fence,
        );
        assert_eq!(stale.expect_err("old generation"), Refusal::StaleDelivery);
        let stale = old_consumption.check(
            authority(EPOCH),
            Lookup::Loaded(row),
            old_write.command,
            old_write.fence.epoch(),
        );
        assert_eq!(stale, Err(Refusal::SupersededWrite));
    }
}

#[test]
fn one_settlement_leaves_the_other_claim_and_its_retention_hold_intact() {
    let mut store = Store::new();
    store
        .mutate(vec![upsert(A, ONCE, ORIGINAL), upsert(B, ONCE, CHANGED)])
        .expect("two keys");
    let a = claim_current(&mut store, A, 10);
    let b = claim_current(&mut store, B, 10);
    let token_b = b.pending_token().expect("b is pending");
    assert_eq!(
        a.pending_token()
            .expect("a is pending")
            .command_generation(),
        token_b.command_generation()
    );
    let (delivery, bytes) = dispatch(poll(&a, EPOCH, 0, &store.window));
    let key = delivery.token().deduplication_key();
    let fence = fresh(&key, bytes, &store.window);
    let consumption = consume(a, &delivery, &fence);
    let write = change(&fence, EPOCH, store.version, 1);
    let settled = store.settle(&consumption, &write, Vec::new(), DeliveryOutcome::Confirmed);
    assert!(matches!(settled, Outcome::Committed(_)));
    store.expire();
    assert_eq!(store.window.expired_through(), None);
    let still_pending = store.rows[index(B)].expect("unrelated key").head;
    assert_eq!(still_pending.pending_token(), Some(token_b));
    let replay = store.settle(&consumption, &write, Vec::new(), DeliveryOutcome::Confirmed);
    assert_eq!(replay, Outcome::Duplicate);
    store.epoch = OWNER;
    let adopted = claim_current(&mut store, B, 0);
    assert_eq!(adopted.pending_token(), Some(token_b));
    store
        .mutate(vec![ReminderMutation::Cancel { key: B }])
        .expect("release last hold");
    store.expire();
    assert_eq!(store.window.expired_through(), Some(ISSUED));
}

#[test]
fn cursor_effect_and_authored_same_key_mutations_share_one_commit() {
    for (batch, expected_generation, expected_payload) in [
        (vec![ReminderMutation::Cancel { key: A }], None, None),
        (vec![upsert(A, ONCE, CHANGED)], Some(2), Some(CHANGED)),
        (
            vec![
                ReminderMutation::Cancel { key: A },
                upsert(A, ONCE, CHANGED),
            ],
            Some(2),
            Some(CHANGED),
        ),
        (
            vec![
                upsert(A, ONCE, CHANGED),
                ReminderMutation::Cancel { key: A },
            ],
            None,
            None,
        ),
        (
            vec![upsert(A, ONCE, ORIGINAL), upsert(A, ONCE, CHANGED)],
            Some(3),
            Some(CHANGED),
        ),
    ] {
        let count = batch
            .iter()
            .filter(|mutation| matches!(mutation, ReminderMutation::Upsert { .. }))
            .count();
        let mut store = Store::new();
        store
            .mutate(vec![upsert(A, ONCE, ORIGINAL)])
            .expect("schedule");
        let row = claim_current(&mut store, A, 10);
        let horizon = window();
        let (delivery, bytes) = dispatch(poll(&row, EPOCH, 10, &horizon));
        let key = delivery.token().deduplication_key();
        let fence = fresh(&key, bytes, &horizon);
        let consumption = consume(row, &delivery, &fence);
        let write = change(&fence, EPOCH, store.version, 1);
        let before = store.snapshot();
        let aborted = store.settle(
            &consumption,
            &write,
            vec![upsert(A, ONCE, CHANGED)],
            DeliveryOutcome::Aborted,
        );
        assert_eq!(aborted, Outcome::Aborted);
        assert_eq!(store.snapshot(), before);
        let aborted_unknown = store.settle(
            &consumption,
            &write,
            vec![upsert(A, ONCE, CHANGED)],
            DeliveryOutcome::LostAborted,
        );
        assert_eq!(aborted_unknown, Outcome::Uncertain);
        assert_eq!(store.snapshot(), before);

        let committed_unknown =
            store.settle(&consumption, &write, batch, DeliveryOutcome::LostCommitted);
        assert_eq!(committed_unknown, Outcome::Uncertain);
        let replayed = store.settle(&consumption, &write, Vec::new(), DeliveryOutcome::Confirmed);
        assert_eq!(replayed, Outcome::Duplicate);
        let after = store.snapshot();
        assert_eq!(after.effects, 1);
        assert_eq!(after.last, 1 + count as u64);
        assert_eq!(after.rows[0].map(|row| row.generation), expected_generation);
        assert_eq!(after.rows[0].map(|row| row.original), expected_payload);
        assert_eq!(
            after.rows[0].map(|row| row.phase),
            expected_generation.map(|_| Phase::Waiting)
        );
        assert_eq!(after.receipts.len(), 1);
        assert_eq!(
            after.receipts[0].receipt,
            CommitReceipt::new(StreamVersion::new(2), CommitPosition::new(2))
        );
    }
}

#[test]
fn a_failed_replacement_at_the_last_generation_keeps_the_entire_claim() {
    let mut store = Store::new();
    store.generation = Some(generation(Generation::MAX_VALUE - 1));
    store
        .mutate(vec![upsert(A, ONCE, ORIGINAL)])
        .expect("last generation");
    let row = claim_current(&mut store, A, 10);
    let horizon = window();
    let (delivery, bytes) = dispatch(poll(&row, EPOCH, 0, &horizon));
    let key = delivery.token().deduplication_key();
    let fence = fresh(&key, bytes, &horizon);
    let consumption = consume(row, &delivery, &fence);
    let write = change(&fence, EPOCH, store.version, 1);
    let before = store.snapshot();
    let exhausted = store.settle(
        &consumption,
        &write,
        vec![
            ReminderMutation::Cancel { key: A },
            upsert(A, ONCE, CHANGED),
        ],
        DeliveryOutcome::Confirmed,
    );
    assert_eq!(exhausted, Outcome::Exhausted);
    assert_eq!(store.snapshot(), before);
}

#[test]
fn transient_noops_and_rejections_settle_once_even_when_the_reply_is_lost() {
    let receipt = CommitReceipt::new(StreamVersion::new(1), CommitPosition::new(2));
    for (decision, expected) in [
        (
            CommitPlan::RecordNoOp(8),
            CommandResult::NoOpAccepted {
                reply: 8,
                retention: ResultRetention::Recorded(receipt),
            },
        ),
        (
            CommitPlan::RecordRejection(9),
            CommandResult::DomainRejected {
                rejection: 9,
                retention: ResultRetention::Recorded(receipt),
            },
        ),
    ] {
        let mut store = Store::new();
        store
            .mutate(vec![upsert(A, ONCE, ORIGINAL)])
            .expect("schedule");
        let row = claim_current(&mut store, A, 10);
        let horizon = window();
        let (delivery, bytes) = dispatch(poll(&row, EPOCH, 0, &horizon));
        let key = delivery.token().deduplication_key();
        let fence = fresh(&key, bytes, &horizon);
        let consumption = consume(row, &delivery, &fence);
        let write = Write::new(&fence, EPOCH, store.version, decision);
        let lost = store.settle(
            &consumption,
            &write,
            Vec::new(),
            DeliveryOutcome::LostCommitted,
        );
        assert_eq!(lost, Outcome::Uncertain);
        assert_eq!(store.version, 1);
        assert_eq!(store.effects, 0);
        assert_eq!(store.position, 2);
        assert_eq!(store.records.len(), 1);
        let read = store.read(A, key);
        let stop = read
            .window
            .classify_scoped(&key, bytes, read.command)
            .expect_err("durable replay");
        let outcome = read
            .reminder
            .classify_stop(delivery.token(), bytes, authority(EPOCH), stop);
        let ReminderStop::Command(original) = outcome else {
            panic!("recovery should return the exact result: {outcome:?}");
        };
        let DeduplicationStop::DuplicateRecorded(recorded) = original.into_stop() else {
            panic!("declared transient results must be durable when settling a reminder");
        };
        assert_eq!(recorded.into_recorded_result(), &expected);
        let finished = store.rows[0].expect("terminal row").head.progress();
        assert_eq!(finished, Progress::Cursor(Complete { last: 0 }));
    }
}
