use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU64, NonZeroU128};
use std::ptr;

use bombay_domain_durable::{
    CommandGeneration, CommandId, CommandResult, CommitPosition, CommitReceipt, DeduplicationFence,
    DeduplicationKey, DeduplicationLookup, DeduplicationRecord, DeduplicationRefusal,
    DeduplicationStop, DeduplicationVerdict, DeduplicationWindow, GenerationRetention,
    HorizonError, OrdinaryCommandId, RecordedEvidence, ResultRetention, StreamScope, StreamVersion,
    TransientResult,
};
use proptest::prelude::*;

const SCOPE: StreamScope<'static> = StreamScope::new("test", "counter", b"\x00\xff");
const FIRST: CommandGeneration = CommandGeneration::new(NonZeroU64::MIN);
const ID: CommandId = CommandId::new(FIRST, NonZeroU128::MIN);
const KEY: DeduplicationKey<'static> = DeduplicationKey::new(SCOPE, ID);
const RECEIPT: CommitReceipt = CommitReceipt::new(StreamVersion::new(2), CommitPosition::new(7));

type StoredAnswer = CommandResult<u8, ()>;

fn generation(value: u64) -> CommandGeneration {
    CommandGeneration::new(NonZeroU64::new(value).expect("positive generation"))
}

fn command_id(generation: CommandGeneration, discriminator: u128) -> CommandId {
    CommandId::new(
        generation,
        NonZeroU128::new(discriminator).expect("nonzero command discriminator"),
    )
}

fn stopped<Answer>(verdict: DeduplicationVerdict<'_, Answer>) -> DeduplicationStop<Answer> {
    let DeduplicationVerdict::Stopped(stop) = verdict else {
        panic!("expected a deduplication stop");
    };
    stop
}

fn fresh<Answer>(verdict: DeduplicationVerdict<'_, Answer>) -> DeduplicationFence<'_> {
    let DeduplicationVerdict::Fresh(fence) = verdict else {
        panic!("expected a fresh command");
    };
    fence
}

#[test]
fn horizon_advances_are_validated_in_order_and_leave_the_current_view_available() {
    let second = generation(2);
    let third = generation(3);
    let invalid = DeduplicationWindow::new(SCOPE, FIRST, Some(second)).unwrap_err();
    assert_eq!(invalid, HorizonError::ExpirationBeyondIssuance);

    let window = DeduplicationWindow::new(SCOPE, third, Some(second)).unwrap();
    for (issued, expired, expected) in [
        (FIRST, Some(second), HorizonError::ExpirationBeyondIssuance),
        (second, Some(FIRST), HorizonError::IssuanceRegressed),
        (third, Some(FIRST), HorizonError::ExpirationRegressed),
        (third, None, HorizonError::ExpirationRegressed),
    ] {
        let refusal = window.advance(issued, expired).unwrap_err();
        assert_eq!(refusal, expected);
        assert_eq!(window.issued_through(), third);
        assert_eq!(window.expired_through(), Some(second));
    }

    let unchanged = window.advance(third, Some(second)).unwrap();
    assert_eq!(unchanged.issued_through(), third);
    assert_eq!(unchanged.expired_through(), Some(second));
    let proposed = window.advance(third, Some(third)).unwrap();
    assert_eq!(proposed.scope(), &SCOPE);
    let existing = window.retention(third);
    assert_eq!(existing, GenerationRetention::Eligible);
    for candidate in [FIRST, second, third] {
        let retention = proposed.retention(candidate);
        assert_eq!(retention, GenerationRetention::Expired { through: third });
    }
}

#[test]
fn generations_stop_at_exhaustion_and_expiry_can_close_the_last_one() {
    let next = FIRST.checked_next().unwrap();
    assert_eq!(next.get().get(), 2);
    let last = generation(u64::MAX - 1).checked_next().unwrap();
    assert_eq!(last.get().get(), u64::MAX);
    let exhausted = last.checked_next();
    assert_eq!(exhausted, None);

    let window = DeduplicationWindow::new(SCOPE, last, None).unwrap();
    let eligible = window.retention(last);
    assert_eq!(eligible, GenerationRetention::Eligible);
    let closed = window.advance(last, Some(last)).unwrap();
    let expired = closed.retention(last);
    assert_eq!(expired, GenerationRetention::Expired { through: last });
}

#[test]
fn classification_is_scoped_to_the_exact_request_and_lookup() {
    let window = DeduplicationWindow::new(SCOPE, FIRST, None).unwrap();
    let bytes = Vec::from(b"original");
    let key = DeduplicationKey::new(SCOPE, ID);
    let fence = fresh(window.classify(&key, &bytes, DeduplicationLookup::<()>::Missing(key)));
    assert!(ptr::eq(fence.key(), &raw const key));
    assert!(ptr::eq(fence.payload(), bytes.as_slice()));
    assert_eq!(key.scope(), &SCOPE);
    assert_eq!(key.command_id(), ID);
    assert_eq!(SCOPE.deployment(), "test");
    assert_eq!(SCOPE.family(), "counter");
    assert_eq!(SCOPE.entity_id(), b"\x00\xff");
    assert_eq!(ID.discriminator(), NonZeroU128::MIN);
    let same = fence.check(&window, DeduplicationLookup::<()>::Missing(key));
    assert_eq!(same, Ok(()));

    let different_scopes = [
        StreamScope::new("Test", SCOPE.family(), SCOPE.entity_id()),
        StreamScope::new(SCOPE.deployment(), "Counter", SCOPE.entity_id()),
        StreamScope::new(SCOPE.deployment(), SCOPE.family(), b"\xff\x00"),
        StreamScope::new("tes", "tcounter", SCOPE.entity_id()),
    ];
    let answer = CommandResult::Committed {
        reply: 1,
        receipt: RECEIPT,
    };
    for scope in different_scopes {
        let wrong = DeduplicationKey::new(scope, ID);
        let refused =
            stopped(window.classify(&wrong, &bytes, DeduplicationLookup::<()>::Missing(key)));
        assert_eq!(
            refused,
            DeduplicationStop::Refused(DeduplicationRefusal::ScopeMismatch)
        );
        check_wrong_lookup(&window, &key, &wrong, &answer);
    }
    for id in [command_id(generation(2), 1), command_id(FIRST, 2)] {
        let wrong = DeduplicationKey::new(SCOPE, id);
        check_wrong_lookup(&window, &key, &wrong, &answer);
    }
}

fn check_wrong_lookup(
    window: &DeduplicationWindow<'_>,
    key: &DeduplicationKey<'_>,
    wrong: &DeduplicationKey<'_>,
    answer: &StoredAnswer,
) {
    let record = DeduplicationRecord::new(*wrong, b"original", answer).expect("recorded answer");
    for lookup in [
        DeduplicationLookup::Missing(*wrong),
        DeduplicationLookup::Recorded(record),
    ] {
        let refused = stopped(window.classify(key, b"original", lookup));
        assert_eq!(
            refused,
            DeduplicationStop::Refused(DeduplicationRefusal::LookupMismatch)
        );
    }
}

#[test]
fn future_lookup_distinguishes_absence_from_matching_or_conflicting_evidence() {
    let window = DeduplicationWindow::new(SCOPE, FIRST, None).unwrap();
    let future = generation(2);
    let key = DeduplicationKey::new(SCOPE, command_id(future, 9));
    let absent =
        stopped(window.classify(&key, b"original", DeduplicationLookup::<()>::Missing(key)));
    assert_eq!(
        absent,
        DeduplicationStop::Refused(DeduplicationRefusal::UnissuedGeneration {
            issued_through: FIRST,
            requested: future,
        })
    );

    let answer: StoredAnswer = CommandResult::Committed {
        reply: 4,
        receipt: RECEIPT,
    };
    for (offered, expected) in [
        (&b"original"[..], RecordedEvidence::Matching(&answer)),
        (&b"original\0"[..], RecordedEvidence::ConflictingPayload),
    ] {
        let record = DeduplicationRecord::new(key, b"original", &answer).unwrap();
        let stop = stopped(window.classify(&key, offered, DeduplicationLookup::Recorded(record)));
        assert_eq!(
            stop,
            DeduplicationStop::InconsistentHorizon {
                issued_through: FIRST,
                observed: future,
                recorded: expected,
            }
        );
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Answer(Box<u64>);

#[test]
fn recorded_answers_keep_exact_ownership_and_transient_answers_can_be_recovered() {
    let window = DeduplicationWindow::new(SCOPE, FIRST, None).unwrap();
    let request_bytes = b"original";
    let owned = Answer(Box::new(19));
    let address = ptr::from_ref(owned.0.as_ref());
    let duplicate = {
        let local_entity = Vec::from(SCOPE.entity_id());
        let local_payload = Vec::from(request_bytes);
        let scope = StreamScope::new("test", "counter", &local_entity);
        let result: CommandResult<(), Answer> = CommandResult::DomainRejected {
            rejection: owned,
            retention: ResultRetention::Recorded(RECEIPT),
        };
        let record =
            DeduplicationRecord::new(DeduplicationKey::new(scope, ID), &local_payload, result)
                .unwrap();
        stopped(window.classify(&KEY, request_bytes, DeduplicationLookup::Recorded(record)))
    };
    let DeduplicationStop::DuplicateRecorded(CommandResult::DomainRejected {
        rejection,
        retention: ResultRetention::Recorded(receipt),
    }) = duplicate
    else {
        panic!("expected the owned recorded rejection");
    };
    assert_eq!(ptr::from_ref(rejection.0.as_ref()), address);
    assert_eq!(receipt, RECEIPT);

    let borrowed = CommandResult::<_, ()>::NoOpAccepted {
        reply: rejection,
        retention: ResultRetention::Recorded(RECEIPT),
    };
    let record = DeduplicationRecord::new(KEY, request_bytes, &borrowed).unwrap();
    let duplicate =
        stopped(window.classify(&KEY, request_bytes, DeduplicationLookup::Recorded(record)));
    let DeduplicationStop::DuplicateRecorded(returned) = duplicate else {
        panic!("expected the borrowed recorded no-op");
    };
    assert!(ptr::eq(returned, &raw const borrowed));

    let transient = [
        CommandResult::NoOpAccepted {
            reply: Answer(Box::new(23)),
            retention: ResultRetention::Transient,
        },
        CommandResult::DomainRejected {
            rejection: Answer(Box::new(29)),
            retention: ResultRetention::Transient,
        },
    ];
    for answer in transient {
        let original = match &answer {
            CommandResult::NoOpAccepted { reply, .. } => ptr::from_ref(reply.0.as_ref()),
            CommandResult::DomainRejected { rejection, .. } => ptr::from_ref(rejection.0.as_ref()),
            CommandResult::Committed { .. } => panic!("fixture must be transient"),
        };
        let record = DeduplicationRecord::new(KEY, request_bytes, answer);
        let returned = record.unwrap_err().into_command_result();
        let (answer, retention) = match returned {
            CommandResult::NoOpAccepted { reply, retention } => (reply, retention),
            CommandResult::DomainRejected {
                rejection,
                retention,
            } => (rejection, retention),
            CommandResult::Committed { .. } => panic!("refusal must preserve the transient answer"),
        };
        assert_eq!(retention, ResultRetention::Transient);
        assert_eq!(ptr::from_ref(answer.0.as_ref()), original);
    }
}

#[derive(Clone, Copy, Debug)]
enum Publication {
    Confirmed,
    Rejected,
    Uncertain,
}

#[derive(Clone, Copy, Debug)]
enum Selection {
    Issued,
    Expired,
    Next,
}

#[derive(Debug)]
enum Step {
    Issue(Publication),
    Expire(Publication),
    Submit {
        selection: Selection,
        discriminator: u128,
        payload: [u8; 2],
    },
    Prune,
    Restore,
}

fn steps() -> impl Strategy<Value = Vec<Step>> {
    let publication = prop_oneof![
        Just(Publication::Confirmed),
        Just(Publication::Rejected),
        Just(Publication::Uncertain),
    ];
    let selection = prop_oneof![
        Just(Selection::Issued),
        Just(Selection::Expired),
        Just(Selection::Next)
    ];
    let submit = (selection, 1..=2u128, prop::array::uniform2(0..=1u8)).prop_map(
        |(selection, discriminator, payload)| Step::Submit {
            selection,
            discriminator,
            payload,
        },
    );
    prop::collection::vec(
        prop_oneof![
            1 => publication.clone().prop_map(Step::Issue),
            1 => publication.prop_map(Step::Expire),
            4 => submit,
            1 => Just(()).prop_map(|()| Step::Prune),
            1 => Just(()).prop_map(|()| Step::Restore),
        ],
        1..48,
    )
}

#[derive(Debug)]
struct Record {
    payload: [u8; 2],
    answer: StoredAnswer,
}

struct Store {
    window: DeduplicationWindow<'static>,
    records: BTreeMap<(u64, u128), Record>,
}

impl Store {
    fn new() -> Self {
        Self {
            window: DeduplicationWindow::new(SCOPE, FIRST, None).expect("initial horizon"),
            records: BTreeMap::new(),
        }
    }

    fn restore(&mut self) {
        self.window = DeduplicationWindow::new(
            *self.window.scope(),
            self.window.issued_through(),
            self.window.expired_through(),
        )
        .expect("persisted horizon");
    }
}

struct RetentionModel {
    issued: BTreeSet<u64>,
    expired: BTreeSet<u64>,
    records: BTreeMap<(u64, u128), [u8; 2]>,
}

impl RetentionModel {
    fn new() -> Self {
        Self {
            issued: BTreeSet::from([1]),
            expired: BTreeSet::new(),
            records: BTreeMap::new(),
        }
    }

    fn issued(&self) -> u64 {
        *self.issued.last().expect("first generation is issued")
    }

    fn select(&self, selection: Selection) -> u64 {
        match selection {
            Selection::Issued => self.issued(),
            Selection::Expired => self.expired.first().copied().unwrap_or(1),
            Selection::Next => self.issued() + 1,
        }
    }
}

fn assert_submission(
    store: &mut Store,
    model: &mut RetentionModel,
    number: u64,
    discriminator: u128,
    payload: [u8; 2],
) -> Result<(), TestCaseError> {
    let key = DeduplicationKey::new(SCOPE, command_id(generation(number), discriminator));
    let lookup = store.records.get(&(number, discriminator)).map_or(
        DeduplicationLookup::Missing(key),
        |record| {
            DeduplicationLookup::Recorded(
                DeduplicationRecord::new(key, &record.payload, &record.answer)
                    .expect("committed answer"),
            )
        },
    );
    let actual = store.window.classify(&key, &payload, lookup);
    if model.expired.contains(&number) {
        let recorded = model.records.get(&(number, discriminator)).map(|stored| {
            if *stored == payload {
                RecordedEvidence::Matching(CommandResult::Committed {
                    reply: stored[0],
                    receipt: RECEIPT,
                })
            } else {
                RecordedEvidence::ConflictingPayload
            }
        });
        let stop = stopped(actual);
        prop_assert_eq!(
            stop,
            DeduplicationStop::RetentionExpired {
                through: generation(*model.expired.last().expect("observed expired generation")),
                recorded: recorded.as_ref().map(|evidence| match evidence {
                    RecordedEvidence::Matching(answer) => RecordedEvidence::Matching(answer),
                    RecordedEvidence::ConflictingPayload => RecordedEvidence::ConflictingPayload,
                    RecordedEvidence::Unreadable(answer) => RecordedEvidence::Unreadable(answer),
                }),
            }
        );
    } else if !model.issued.contains(&number) {
        let stop = stopped(actual);
        prop_assert_eq!(
            stop,
            DeduplicationStop::Refused(DeduplicationRefusal::UnissuedGeneration {
                issued_through: generation(model.issued()),
                requested: generation(number),
            })
        );
    } else if let Some(original) = model.records.get(&(number, discriminator)) {
        let expected = CommandResult::Committed {
            reply: original[0],
            receipt: RECEIPT,
        };
        let stop = stopped(actual);
        if *original == payload {
            prop_assert_eq!(stop, DeduplicationStop::DuplicateRecorded(&expected));
        } else {
            prop_assert_eq!(stop, DeduplicationStop::ConflictingPayload);
        }
    } else {
        let fence = fresh(actual);
        let check = fence.check(&store.window, DeduplicationLookup::<()>::Missing(key));
        prop_assert_eq!(check, Ok(()));
        let prior = store.records.insert(
            (number, discriminator),
            Record {
                payload,
                answer: CommandResult::Committed {
                    reply: payload[0],
                    receipt: RECEIPT,
                },
            },
        );
        prop_assert!(prior.is_none());
        model.records.insert((number, discriminator), payload);
    }
    Ok(())
}

proptest! {
    #[test]
    fn durable_horizon_matches_issued_and_expired_sets(schedule in steps()) {
        let mut store = Store::new();
        let mut model = RetentionModel::new();
        for step in schedule {
            match step {
                Step::Issue(publication) => {
                    let next = store.window.issued_through().checked_next().unwrap();
                    let proposal = store.window.advance(next, store.window.expired_through()).unwrap();
                    match publication {
                        Publication::Confirmed => {
                            store.window = proposal;
                            model.issued.insert(model.issued() + 1);
                        }
                        Publication::Rejected => {}
                        Publication::Uncertain => store.restore(),
                    }
                }
                Step::Expire(publication) => {
                    let through = store.window.issued_through();
                    let proposal = store.window.advance(through, Some(through)).unwrap();
                    match publication {
                        Publication::Confirmed => {
                            store.window = proposal;
                            model.expired.extend(&model.issued);
                        }
                        Publication::Rejected => {}
                        Publication::Uncertain => store.restore(),
                    }
                }
                Step::Submit { selection, discriminator, payload } => {
                    let number = model.select(selection);
                    assert_submission(&mut store, &mut model, number, discriminator, payload)?;
                }
                Step::Prune => {
                    store.records.retain(|&(number, _), _| {
                        !matches!(store.window.retention(generation(number)), GenerationRetention::Expired { .. })
                    });
                    model.records.retain(|&(number, _), _| !model.expired.contains(&number));
                }
                Step::Restore => store.restore(),
            }
            prop_assert_eq!(store.window.issued_through().get().get(), model.issued());
            prop_assert_eq!(
                store.window.expired_through().map(|value| value.get().get()),
                model.expired.last().copied(),
            );
            let retained = store.records.iter().map(|(key, record)| (*key, record.payload)).collect::<BTreeMap<_, _>>();
            prop_assert_eq!(&retained, &model.records);
        }
    }
}

#[test]
fn an_expired_lost_reply_stays_resolved_only_while_its_record_is_readable() {
    let mut store = Store::new();
    let mut model = RetentionModel::new();
    assert_submission(&mut store, &mut model, 1, 1, [0, 1]).unwrap();

    store.window = store.window.advance(FIRST, Some(FIRST)).unwrap();
    model.expired.insert(1);
    store.restore();
    assert_submission(&mut store, &mut model, 1, 1, [0, 1]).unwrap();
    assert_submission(&mut store, &mut model, 1, 1, [1, 1]).unwrap();

    store.records.clear();
    model.records.clear();
    assert_submission(&mut store, &mut model, 1, 1, [0, 1]).unwrap();
    assert_submission(&mut store, &mut model, 1, 37, [0, 1]).unwrap();
    assert!(store.records.is_empty());
}

#[test]
fn borrowed_contracts_and_owned_results_are_send_sync_and_unpin() {
    fn traits<Contract: Send + Sync + Unpin>() {}
    traits::<StreamScope<'_>>();
    traits::<CommandGeneration>();
    traits::<CommandId>();
    traits::<DeduplicationKey<'_>>();
    traits::<DeduplicationWindow<'_>>();
    traits::<DeduplicationFence<'_>>();
    traits::<DeduplicationLookup<'_, CommandResult<Answer, Answer>>>();
    traits::<DeduplicationVerdict<'_, &CommandResult<Answer, Answer>>>();
    traits::<DeduplicationStop<CommandResult<Answer, Answer>>>();
    traits::<TransientResult<CommandResult<Answer, Answer>>>();
}

proptest! {
    #[test]
    fn ordinary_discriminator_only_clears_the_reminder_bit(value in any::<u128>()) {
        let ordinary = OrdinaryCommandId::clear_reserved_bit(value);
        prop_assert_eq!(ordinary % 2, 0);
        prop_assert_eq!(ordinary / 2, value / 2);
    }
}

#[test]
fn ordinary_command_id_and_deduplication_fence_recheck_enforce_tag_and_horizon() {
    for even in [2_u128, 6_u128] {
        let id = command_id(FIRST, even);
        let ordinary = OrdinaryCommandId::try_from(id).expect("even discriminator is ordinary");
        assert_eq!(ordinary.get(), id);
    }
    for odd in [1_u128, 3_u128] {
        let id = command_id(FIRST, odd);
        let reserved = OrdinaryCommandId::try_from(id).expect_err("odd bit is reserved for jobs");
        assert_eq!(reserved.id(), id);
    }

    let window = DeduplicationWindow::new(SCOPE, FIRST, None).expect("initial horizon");
    let fence = fresh(window.classify(
        &KEY,
        b"ab",
        DeduplicationLookup::<StoredAnswer>::Missing(KEY),
    ));
    assert_eq!(
        fence.check(&window, DeduplicationLookup::<StoredAnswer>::Missing(KEY)),
        Ok(())
    );
    assert_eq!(
        fence.check_scoped(&window, DeduplicationLookup::<StoredAnswer>::Missing(KEY)),
        Ok(())
    );
    let expired = window.advance(FIRST, Some(FIRST)).expect("expire first");
    assert_eq!(
        fence.check(&expired, DeduplicationLookup::<StoredAnswer>::Missing(KEY)),
        Err(DeduplicationStop::RetentionExpired {
            through: FIRST,
            recorded: None,
        })
    );
    let scoped = fence
        .check_scoped(&expired, DeduplicationLookup::<StoredAnswer>::Missing(KEY))
        .expect_err("expired horizon refuses recheck");
    assert_eq!(
        scoped.stop(),
        &DeduplicationStop::RetentionExpired {
            through: FIRST,
            recorded: None,
        }
    );
}
