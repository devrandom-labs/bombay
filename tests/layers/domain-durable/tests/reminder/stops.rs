use bombay_domain_durable::{
    CommandId, CommandResult, CommitPosition, CommitReceipt, DeduplicationRecord,
    DeduplicationRefusal, DeduplicationStop, DeduplicationVerdict, OrdinaryCommandId,
    RecordedEvidence, ReminderReceipt, ReminderStop as Stop, ResultRetention,
    ScopedDeduplicationStop,
};

use super::{
    A, Authority, B, CHANGED, Claimed, CommandGeneration, Complete, DeduplicationKey,
    DeduplicationLookup, DeduplicationWindow, EPOCH, FIRST, ISSUED, Key, Lookup, ONCE, ORIGINAL,
    OTHER, OWNER, Pending, Progress, Replay, SCOPE, SkipMissed, StreamVersion, Token, Waiting,
    authority, claimed, fresh, generation, nz, periodic, replay, restore, schedule, window,
};

type Answer = CommandResult<u8, u8>;
type Receipt = ReminderReceipt<'static, Answer>;
type ScopedStop<'command> = ScopedDeduplicationStop<'command, Receipt>;

fn answer() -> Answer {
    CommandResult::NoOpAccepted {
        reply: 42,
        retention: ResultRetention::Recorded(CommitReceipt::new(
            StreamVersion::new(2),
            CommitPosition::new(3),
        )),
    }
}

fn result_from_record<'command>(
    window: &DeduplicationWindow<'_>,
    key: &'command DeduplicationKey<'command>,
    offered: &'command [u8],
    recorded_key: Key<'static>,
) -> ScopedStop<'command> {
    let receipt = ReminderReceipt::restore(recorded_key, answer());
    let record = DeduplicationRecord::new(*key, ORIGINAL, receipt).expect("durable record");
    window
        .classify_scoped(key, offered, DeduplicationLookup::Recorded(record))
        .expect_err("a record prevents fresh execution")
}

fn matches_receipt(key: Key<'_>, stopped: &ScopedStop<'_>) {
    let DeduplicationStop::DuplicateRecorded(receipt) = stopped.stop() else {
        panic!("expected an eligible duplicate, got {stopped:?}");
    };
    matches_result(key, receipt);
}

fn matches_result(key: Key<'_>, receipt: &Receipt) {
    assert_eq!(receipt.reminder(), &key);
    let result: &Answer = std::borrow::Borrow::borrow(receipt);
    assert_eq!(result, &answer());
}

fn lower(generation: CommandGeneration) -> DeduplicationWindow<'static> {
    DeduplicationWindow::new(SCOPE, generation, None).expect("earlier valid horizon")
}

#[test]
fn ordinary_admission_cannot_lookup_a_reminder_receipt() {
    let token = Token::new(A, FIRST, 0, ISSUED);
    let key = token.deduplication_key();
    let horizon = window();
    let record = result_from_record(&horizon, &key, ORIGINAL, A);
    let mut reads = Vec::new();
    let reserved = OrdinaryCommandId::try_from(token.command_id()).map(|ordinary| {
        reads.push(ordinary.get());
    });
    assert_eq!(
        reserved
            .expect_err("reminders are refused at admission")
            .id(),
        token.command_id()
    );
    assert_eq!(reads, [] as [CommandId; 0]);
    let ordinary = CommandId::new(ISSUED, super::NonZeroU128::MIN.saturating_add(1));
    let admitted = OrdinaryCommandId::try_from(ordinary).map(|ordinary| {
        reads.push(ordinary.get());
    });
    assert_eq!(admitted, Ok(()));
    assert_eq!(reads, [ordinary]);
    let retry = Lookup::Missing(A).classify_stop(&token, ORIGINAL, authority(OWNER), record);
    let Stop::Command(stop) = retry else {
        panic!("authorized reminder duplicate should retain its original result: {retry:?}");
    };
    matches_receipt(A, &stop);
}

#[test]
fn a_scoped_stop_preserves_the_original_classification_and_offer() {
    let token = Token::new(A, FIRST, 0, ISSUED);
    let key = token.deduplication_key();
    let horizon = window();
    let scope_mismatch = DeduplicationWindow::new(OTHER, ISSUED, None).expect("other scope");
    let expired = horizon.advance(ISSUED, Some(ISSUED)).expect("expire");
    let newer = Token::new(A, FIRST, 0, CommandGeneration::new(nz(2))).deduplication_key();
    let crossed = Token::new(B, generation(2), 0, ISSUED).deduplication_key();
    let original = Vec::from(ORIGINAL);
    let offered = original.as_slice();
    for (window, key, lookup, reason) in [
        (
            &scope_mismatch,
            &key,
            key,
            DeduplicationStop::Refused(DeduplicationRefusal::ScopeMismatch),
        ),
        (
            &horizon,
            &key,
            crossed,
            DeduplicationStop::Refused(DeduplicationRefusal::LookupMismatch),
        ),
        (
            &expired,
            &key,
            key,
            DeduplicationStop::RetentionExpired {
                through: ISSUED,
                recorded: None,
            },
        ),
        (
            &horizon,
            &newer,
            newer,
            DeduplicationStop::Refused(DeduplicationRefusal::UnissuedGeneration {
                issued_through: ISSUED,
                requested: newer.command_id().generation(),
            }),
        ),
    ] {
        let previous = window.classify(key, offered, DeduplicationLookup::<()>::Missing(lookup));
        let scoped = window
            .classify_scoped(key, offered, DeduplicationLookup::<()>::Missing(lookup))
            .expect_err("refused admission");
        let DeduplicationVerdict::Stopped(previous) = previous else {
            panic!("existing classification should stop");
        };
        assert_eq!(&previous, &reason);
        assert_eq!(scoped.key(), key);
        assert!(std::ptr::eq(scoped.offered(), offered));
        assert_eq!(scoped.into_stop(), previous);
    }
    let fence = fresh(&key, offered, &horizon);
    let still_open = fence.check_scoped(&horizon, DeduplicationLookup::<()>::Missing(key));
    assert_eq!(still_open, Ok(()));
    let bare = fence.check(&expired, DeduplicationLookup::<()>::Missing(key));
    let scoped = fence
        .check_scoped(&expired, DeduplicationLookup::<()>::Missing(key))
        .expect_err("expired fence");
    assert_eq!(scoped.key(), &key);
    assert!(std::ptr::eq(scoped.offered(), offered));
    assert_eq!(
        scoped.into_stop(),
        bare.expect_err("existing check also expires")
    );
}

#[test]
fn crossed_ids_are_refused_before_lookups_even_when_packed_bits_or_reminder_keys_match() {
    let token = Token::new(A, FIRST, 0, ISSUED);
    let horizon = window();
    let waiting = schedule(A, FIRST, periodic(0, 1, SkipMissed));
    let advanced = restore(A, waiting.schedule(), Progress::Cursor(Waiting { next: 3 }));
    for alternate in [
        Token::new(B, generation(2), 0, ISSUED),
        Token::new(A, FIRST, 1, ISSUED),
        Token::new(Key::new(OTHER, A.id()), FIRST, 0, ISSUED),
    ] {
        let crossed_key = alternate.deduplication_key();
        let alternate_window = DeduplicationWindow::new(*crossed_key.scope(), ISSUED, None)
            .expect("other offer's horizon");
        for lookup in [
            Lookup::Loaded(waiting),
            Lookup::Loaded(advanced),
            Lookup::Missing(A),
        ] {
            let foreign =
                result_from_record(&alternate_window, &crossed_key, ORIGINAL, *alternate.key());
            let result = lookup.classify_stop(&token, CHANGED, authority(EPOCH), foreign);
            let Stop::WrongCommand(stop) = result else {
                panic!("crossed command must be refused first: {result:?}");
            };
            assert_eq!(stop.key(), &crossed_key);
            matches_receipt(*alternate.key(), &stop);
        }
    }
    let key = token.deduplication_key();
    let original = result_from_record(&horizon, &key, ORIGINAL, A);
    let result = Lookup::Missing(A).classify_stop(&token, CHANGED, authority(EPOCH), original);
    let Stop::WrongOfferedBytes(stop) = result else {
        panic!("another offer for the same key cannot borrow the original receipt: {result:?}");
    };
    matches_receipt(A, &stop);
    let changed = result_from_record(&horizon, &key, CHANGED, A);
    let result = Lookup::Missing(A).classify_stop(&token, CHANGED, authority(EPOCH), changed);
    let Stop::Command(stop) = result else {
        panic!("the correctly classified conflict should survive: {result:?}");
    };
    assert!(matches!(stop.stop(), DeduplicationStop::ConflictingPayload));
    assert_eq!(stop.offered(), CHANGED);
}

#[test]
fn authority_receipt_key_and_lookup_key_are_checked_in_order() {
    let original_token = Token::new(A, generation(2), 0, ISSUED);
    let forged = Token::new(B, generation(2), 0, ISSUED);
    let key = original_token.deduplication_key();
    assert_eq!(key, forged.deduplication_key());
    let horizon = window();
    let stop = result_from_record(&horizon, &key, ORIGINAL, A);
    let result = Lookup::Missing(A).classify_stop(
        &original_token,
        ORIGINAL,
        Authority::new(OTHER, Some(EPOCH)),
        stop,
    );
    let Stop::WrongAuthority { observed, stop } = result else {
        panic!("crossed authority should keep the receipt: {result:?}");
    };
    assert_eq!(observed, OTHER);
    matches_receipt(A, &stop);

    let stop = result_from_record(&horizon, &key, ORIGINAL, A);
    let result = Lookup::Missing(B).classify_stop(&forged, ORIGINAL, authority(EPOCH), stop);
    let Stop::WrongRecordedReminder(stop) = result else {
        panic!("receipt for another reminder cannot answer a same-ID offer: {result:?}");
    };
    matches_receipt(A, &stop);

    let stop = result_from_record(&horizon, &key, ORIGINAL, A);
    let result =
        Lookup::Missing(B).classify_stop(&original_token, ORIGINAL, authority(EPOCH), stop);
    let Stop::WrongLookup { observed, stop } = result else {
        panic!("a miss for another key should retain the receipt: {result:?}");
    };
    assert_eq!(observed, B);
    matches_receipt(A, &stop);

    let stop = result_from_record(&horizon, &key, ORIGINAL, A);
    let result =
        Lookup::Missing(A).classify_stop(&original_token, ORIGINAL, authority(OWNER), stop);
    let Stop::Command(stop) = result else {
        panic!("exact duplicate after cancellation and takeover: {result:?}");
    };
    let DeduplicationStop::DuplicateRecorded(receipt) = stop.into_stop() else {
        panic!("current retention should supply a duplicate receipt");
    };
    assert_eq!(receipt.reminder(), &A);
    assert_eq!(receipt.into_recorded_result(), answer());
}

#[test]
fn only_a_matching_receipt_supports_an_older_generation_comparison() {
    let command_generation = CommandGeneration::new(nz(2));
    let token = Token::new(A, generation(2), 0, command_generation);
    let forged = Token::new(B, generation(2), 0, command_generation);
    let key = token.deduplication_key();
    let open = DeduplicationWindow::new(SCOPE, command_generation, None).expect("issued");
    let expired = open
        .advance(command_generation, Some(command_generation))
        .expect("expired");
    let older = lower(ISSUED);
    for (horizon, expected) in [
        (&open, ReceiptHorizon::Open),
        (&expired, ReceiptHorizon::Expired(command_generation)),
        (
            &older,
            ReceiptHorizon::Unissued {
                issued_through: ISSUED,
                observed: command_generation,
            },
        ),
    ] {
        let old = schedule(A, FIRST, ONCE);
        let stop = result_from_record(horizon, &key, ORIGINAL, A);
        let result = Lookup::Loaded(old).classify_stop(&token, ORIGINAL, authority(EPOCH), stop);
        let Stop::Inconsistent { head, stop } = result else {
            panic!("a recorded exact result proves rollback: {result:?}");
        };
        assert_eq!(head, old);
        expected.check(&stop);

        let replacement = schedule(A, generation(3), ONCE);
        let stop = result_from_record(horizon, &key, ORIGINAL, A);
        let result =
            Lookup::Loaded(replacement).classify_stop(&token, ORIGINAL, authority(EPOCH), stop);
        let Stop::Command(stop) = result else {
            panic!("a later replacement should preserve the receipt: {result:?}");
        };
        expected.check(&stop);

        let stop = result_from_record(horizon, &key, ORIGINAL, A);
        let result = Lookup::Loaded(schedule(B, FIRST, ONCE)).classify_stop(
            &forged,
            ORIGINAL,
            authority(EPOCH),
            stop,
        );
        let Stop::WrongRecordedReminder(stop) = result else {
            panic!("retention evidence cannot borrow another reminder's receipt: {result:?}");
        };
        expected.check(&stop);

        let stop = result_from_record(horizon, &key, CHANGED, A);
        let result = Lookup::Loaded(schedule(B, FIRST, ONCE)).classify_stop(
            &forged,
            CHANGED,
            authority(EPOCH),
            stop,
        );
        let Stop::Command(stop) = result else {
            panic!("a conflict alone does not prove the old row is wrong: {result:?}");
        };
        match stop.stop() {
            DeduplicationStop::ConflictingPayload => {
                assert_eq!(horizon.issued_through(), command_generation);
                assert_eq!(horizon.expired_through(), None);
            }
            DeduplicationStop::RetentionExpired {
                through,
                recorded: Some(RecordedEvidence::ConflictingPayload),
            } => {
                assert_eq!(*through, command_generation);
                assert_eq!(horizon.expired_through(), Some(command_generation));
            }
            DeduplicationStop::InconsistentHorizon {
                issued_through,
                observed,
                recorded: RecordedEvidence::ConflictingPayload,
            } => {
                assert_eq!(*issued_through, ISSUED);
                assert_eq!(*observed, command_generation);
                assert_eq!(horizon.issued_through(), ISSUED);
            }
            other => panic!("conflict was discarded: {other:?}"),
        }
    }
}

#[derive(Clone, Copy)]
enum ReceiptHorizon {
    Open,
    Expired(CommandGeneration),
    Unissued {
        issued_through: CommandGeneration,
        observed: CommandGeneration,
    },
}

impl ReceiptHorizon {
    fn check(self, stop: &ScopedStop<'_>) {
        match (self, stop.stop()) {
            (Self::Open, DeduplicationStop::DuplicateRecorded(receipt)) => {
                matches_result(A, receipt);
            }
            (
                Self::Expired(expected),
                DeduplicationStop::RetentionExpired {
                    through,
                    recorded: Some(RecordedEvidence::Matching(receipt)),
                },
            ) => {
                assert_eq!(*through, expected);
                matches_result(A, receipt);
            }
            (
                Self::Unissued {
                    issued_through: expected_issue,
                    observed: expected_generation,
                },
                DeduplicationStop::InconsistentHorizon {
                    issued_through,
                    observed,
                    recorded: RecordedEvidence::Matching(receipt),
                },
            ) => {
                assert_eq!(*issued_through, expected_issue);
                assert_eq!(*observed, expected_generation);
                matches_result(A, receipt);
            }
            _ => panic!("recorded result lost its retention classification: {stop:?}"),
        }
    }
}

#[test]
fn the_same_generation_must_have_progress_past_any_recorded_tick() {
    let token = Token::new(A, FIRST, 2, ISSUED);
    let key = token.deduplication_key();
    let horizon = window();
    let plan = periodic(0, 1, replay(4));
    let another_command = CommandGeneration::new(nz(2));
    let reclaimed = Claimed(super::Claim::new(
        Pending::new(2, 2, another_command, EPOCH),
        ORIGINAL,
    ));
    for row in [
        restore(A, plan, Progress::Cursor(Waiting { next: 1 })),
        restore(A, plan, Progress::Cursor(Waiting { next: 2 })),
        restore(
            A,
            plan,
            Progress::Cursor(Replay {
                next: 1,
                through: 2,
            }),
        ),
        restore(
            A,
            plan,
            Progress::Cursor(Replay {
                next: 2,
                through: 2,
            }),
        ),
        restore(A, plan, claimed(1, 2, EPOCH)),
        restore(A, plan, claimed(2, 2, EPOCH)),
        restore(A, plan, reclaimed),
        restore(
            A,
            periodic(u64::MAX - 1, 1, SkipMissed),
            Progress::Cursor(Complete { last: 1 }),
        ),
    ] {
        for offered in [ORIGINAL, CHANGED] {
            let stop = result_from_record(&horizon, &key, offered, A);
            let result = Lookup::Loaded(row).classify_stop(&token, offered, authority(EPOCH), stop);
            let Stop::Inconsistent { head, stop } = result else {
                panic!("record for an unadvanced cursor or claim: {result:?}");
            };
            assert_eq!(head, row);
            assert_eq!(stop.key(), &key);
            if offered == ORIGINAL {
                matches_receipt(A, &stop);
            } else {
                assert!(matches!(stop.stop(), DeduplicationStop::ConflictingPayload));
            }
        }
    }

    for row in [
        restore(A, plan, Progress::Cursor(Waiting { next: 3 })),
        restore(
            A,
            plan,
            Progress::Cursor(Replay {
                next: 3,
                through: 3,
            }),
        ),
        restore(A, plan, claimed(3, 3, OWNER)),
        restore(
            A,
            periodic(u64::MAX - 2, 1, SkipMissed),
            Progress::Cursor(Complete { last: 2 }),
        ),
        schedule(A, generation(2), ONCE),
    ] {
        let stop = result_from_record(&horizon, &key, ORIGINAL, A);
        let result =
            Lookup::Loaded(row).classify_stop(&token, ORIGINAL, Authority::new(SCOPE, None), stop);
        let Stop::Command(stop) = result else {
            panic!("an advanced row or replacement can return the receipt: {result:?}");
        };
        matches_receipt(A, &stop);
    }

    let future = restore(A, plan, claimed(2, 2, OWNER));
    let stop = result_from_record(&horizon, &key, ORIGINAL, A);
    let result = Lookup::Loaded(future).classify_stop(&token, ORIGINAL, authority(EPOCH), stop);
    let Stop::FutureOwner { active, head, stop } = result else {
        panic!("future authority takes precedence over an apparent duplicate: {result:?}");
    };
    assert_eq!(active, EPOCH);
    assert_eq!(future, head);
    matches_receipt(A, &stop);
}

#[test]
fn only_the_exact_pending_command_contradicts_retention_without_a_record() {
    let pending = restore(A, ONCE, claimed(0, 0, EPOCH));
    let token = pending.pending_token().expect("pending identity");
    let key = token.deduplication_key();
    let open = window();
    let expired = open.advance(ISSUED, Some(ISSUED)).expect("expired");
    let fence = fresh(&key, ORIGINAL, &open);
    for lookup in [
        Lookup::Loaded(pending),
        Lookup::Missing(A),
        Lookup::Loaded(schedule(A, FIRST, ONCE)),
        Lookup::Loaded(restore(
            A,
            ONCE,
            Claimed(super::Claim::new(
                Pending::new(0, 0, CommandGeneration::new(nz(2)), EPOCH),
                ORIGINAL,
            )),
        )),
    ] {
        let stop = fence
            .check_scoped(&expired, DeduplicationLookup::<Receipt>::Missing(key))
            .expect_err("expired without a record");
        let result = lookup.classify_stop(&token, ORIGINAL, authority(EPOCH), stop);
        let stop = match result {
            Stop::Inconsistent { head, stop } if lookup == Lookup::Loaded(pending) => {
                assert_eq!(head, pending);
                stop
            }
            Stop::Command(stop) if lookup != Lookup::Loaded(pending) => stop,
            other => panic!("unexpected retention result for {lookup:?}: {other:?}"),
        };
        assert!(matches!(stop.stop(),
            DeduplicationStop::RetentionExpired { through, recorded: None } if *through == ISSUED));
    }

    let too_new = restore(
        A,
        ONCE,
        Claimed(super::Claim::new(
            Pending::new(0, 0, CommandGeneration::new(nz(2)), EPOCH),
            ORIGINAL,
        )),
    );
    let token = too_new.pending_token().expect("pending identity");
    let key = token.deduplication_key();
    let stop = open
        .classify_scoped(&key, ORIGINAL, DeduplicationLookup::<Receipt>::Missing(key))
        .expect_err("unissued");
    let result = Lookup::Loaded(too_new).classify_stop(&token, ORIGINAL, authority(EPOCH), stop);
    let Stop::Inconsistent { head, stop } = result else {
        panic!("a pending claim cannot come from an unissued generation: {result:?}");
    };
    assert_eq!(head, too_new);
    assert!(matches!(
        stop.stop(),
        DeduplicationStop::Refused(DeduplicationRefusal::UnissuedGeneration { .. })
    ));

    let other_key = Token::new(B, generation(2), 0, ISSUED).deduplication_key();
    let stop = open
        .classify_scoped(
            &key,
            ORIGINAL,
            DeduplicationLookup::<Receipt>::Missing(other_key),
        )
        .expect_err("crossed command lookup");
    let result = Lookup::Loaded(too_new).classify_stop(&token, ORIGINAL, authority(EPOCH), stop);
    let Stop::Command(stop) = result else {
        panic!("lookup mismatch is insufficient evidence of inconsistency: {result:?}");
    };
    assert!(matches!(
        stop.stop(),
        DeduplicationStop::Refused(DeduplicationRefusal::LookupMismatch)
    ));
}
