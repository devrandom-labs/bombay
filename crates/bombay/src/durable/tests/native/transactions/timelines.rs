//! Independent version schedules driven through the released guarded inbox.

use core::ptr;

use proptest::prelude::*;
use tokio::runtime::Builder;

use crate::domain::durable::HostingEpoch;

use super::super::inbox::{ReadReply, receipt};
use super::*;

#[derive(Clone, Copy, Debug)]
enum End {
    Commit,
    Transient,
    ReloadReadFailed,
    ReloadBehind,
    ReloadFenced,
    WriteBehind,
    WriteFenced,
    Uncertain,
    Exhausted,
}

#[derive(Debug)]
struct Timeline {
    first: u16,
    advance: u16,
    reload: u16,
    conflicts: u8,
    budget: NonZeroU8,
    end: End,
}

impl Timeline {
    fn head(&self, conflicts: u8) -> u64 {
        u64::from(self.first) + u64::from(conflicts) * u64::from(self.advance + self.reload)
    }

    fn before_final_reload(&self) -> u64 {
        self.head(self.conflicts) - u64::from(self.reload)
    }

    fn submissions(&self) -> usize {
        let final_submission = !matches!(
            self.end,
            End::ReloadReadFailed | End::ReloadBehind | End::ReloadFenced
        );
        usize::from(self.conflicts) + usize::from(final_submission)
    }

    fn request(&self) -> CommandOffer {
        let [high, low] = self.first.to_be_bytes();
        // The first decision changes state. Once a competitor adds an event,
        // the same command becomes a no-op on the freshly loaded state.
        let body = if matches!(self.end, End::Transient) {
            Bytes::from(vec![1, 4, high, low])
        } else {
            Bytes::from_static(CHANGE)
        };
        CommandOffer::new(command(CHANGE).id(), body)
    }
}

fn schedules() -> impl Strategy<Value = Timeline> {
    (2u8..=255).prop_flat_map(|budget| {
        let end = prop_oneof![
            Just(End::Commit),
            Just(End::Transient),
            Just(End::ReloadReadFailed),
            Just(End::ReloadBehind),
            Just(End::ReloadFenced),
            Just(End::WriteBehind),
            Just(End::WriteFenced),
            Just(End::Uncertain),
        ];
        let terminal = prop_oneof![(1..budget, end), Just((budget - 1, End::Exhausted)),];
        (0u16..=12, 1u16..=4, 0u16..=4, terminal).prop_map(
            move |(first, advance, reload, (conflicts, end))| Timeline {
                first,
                advance,
                reload,
                conflicts,
                end,
                budget: NonZeroU8::new(budget).expect("positive generated budget"),
            },
        )
    })
}

async fn extend(store: &InMemoryStore, stream: &StreamKey, previous: u64, end: u64) {
    let events: Vec<_> = (previous + 1..=end)
        .map(|version| event(version, b"1"))
        .collect();
    if let Some((first, rest)) = events.split_first() {
        let _position = store
            .append(
                stream,
                Version::new(previous),
                PendingBatch::from_parts(first, rest),
            )
            .await
            .expect("independent native append");
    }
}

async fn restored(service: &Service, current: u64, head: u64) -> Store<InMemoryStore> {
    let raw = InMemoryStore::new().into_store();
    let policy = service
        .raw
        .raw()
        .read_policy(&service.stream, None)
        .await
        .expect("source policy")
        .policy
        .expect("a policy exists");
    assert_eq!(
        raw.raw()
            .compare_policy(&service.stream, None, policy.value)
            .await
            .expect("restore policy"),
        PolicyChange::Applied(policy.revision)
    );
    for epoch in 1..=current {
        let advanced = raw
            .raw()
            .transfer_authority(&service.stream, NonZeroU64::new(epoch - 1))
            .await
            .expect("restore authority");
        assert_eq!(
            advanced,
            AuthorityChange::Advanced(NonZeroU64::new(epoch).expect("positive epoch"))
        );
    }
    extend(raw.raw(), &service.stream, 0, head).await;
    raw
}

async fn conflict(
    service: &Service,
    pending: Pending,
    expected: u64,
    advanced: u64,
    reload_head: u64,
) {
    let Pending { write, ack } = pending;
    assert_eq!(write.epoch, NonZeroU64::MIN);
    assert_eq!(write.expected, Version::new(expected));
    extend(service.raw.raw(), &service.stream, expected, advanced).await;
    let native = write.apply(service.raw.raw()).await;
    assert!(
        matches!(&native, Err(AppendError::Conflict { expected: before, actual, .. })
        if *before == Version::new(expected) && *actual == Version::new(advanced))
    );
    extend(service.raw.raw(), &service.stream, advanced, reload_head).await;
    assert!(ack.send(native).is_ok());
}

#[derive(Clone, Copy)]
enum Ending {
    Receipt(CommandReceipt<Cursor>),
    Refusal,
    Cause(usize),
}

async fn ending(service: &mut Service, plan: &Timeline) -> Ending {
    let head = plan.head(plan.conflicts);
    match plan.end {
        End::ReloadReadFailed => {
            let marker = Box::new(89);
            let address = ptr::from_ref(marker.as_ref()) as usize;
            service
                .reads
                .next(ReadReply::Failed(Fault::Transport(marker)));
            Ending::Cause(address)
        }
        End::ReloadBehind | End::ReloadFenced => {
            let epoch = if matches!(plan.end, End::ReloadFenced) {
                2
            } else {
                1
            };
            service.reads.next(ReadReply::Restored(
                restored(service, epoch, plan.before_final_reload() - 1).await,
            ));
            Ending::Refusal
        }
        End::Exhausted => {
            let pending = service.pending().await;
            conflict(
                service,
                pending,
                head,
                head + u64::from(plan.advance),
                head + u64::from(plan.advance),
            )
            .await;
            Ending::Refusal
        }
        _ => submit_final(service, plan, head).await,
    }
}

async fn submit_final(service: &mut Service, plan: &Timeline, head: u64) -> Ending {
    let Pending { write, ack } = service.pending().await;
    assert_eq!(write.expected, Version::new(head));
    assert_eq!(write.epoch, NonZeroU64::MIN);
    let (native, expected) = match plan.end {
        End::Commit | End::Transient => {
            let native = write.apply(service.raw.raw()).await;
            let expected = committed(&native);
            (native, Ending::Receipt(expected))
        }
        End::WriteBehind => {
            let new = restored(service, 1, head - 1).await;
            (write.apply(new.raw()).await, Ending::Refusal)
        }
        End::WriteFenced => {
            let new = restored(service, 2, head + 1).await;
            (write.apply(new.raw()).await, Ending::Refusal)
        }
        End::Uncertain => {
            // A native write finishes, but its original acknowledgement is lost.
            let native = write.apply(service.raw.raw()).await;
            let _receipt = committed(&native);
            let marker = Box::new(82);
            let address = ptr::from_ref(marker.as_ref()) as usize;
            (
                Err(AppendError::Store(Fault::Transport(marker))),
                Ending::Cause(address),
            )
        }
        unexpected => panic!("unexpected write ending {unexpected:?}"),
    };
    assert!(ack.send(native).is_ok());
    expected
}

async fn play_timeline(plan: Timeline) {
    let receipts = if matches!(plan.end, End::Transient) {
        Receipts::Omit
    } else {
        Receipts::Record
    };
    let encoding = if matches!(plan.end, End::Transient) {
        ResultEncoding::Forbidden
    } else {
        ResultEncoding::Enabled
    };
    let mut service = Service::new(encoding, receipts).await;
    extend(service.raw.raw(), &service.stream, 0, u64::from(plan.first)).await;
    let offer = plan.request();
    let pointer = offer.original().as_ptr();
    let call = visit(
        service.port.clone(),
        service.id.clone(),
        execute(offer.clone(), Retry::OnConflict(plan.budget)),
    );
    let (answer, expected) = tokio::join!(call, async {
        for turn in 0..plan.conflicts {
            let pending = service.pending().await;
            let head = plan.head(turn);
            let advanced = head + u64::from(plan.advance);
            // Install the next read fault before releasing the conflict acknowledgement.
            if turn + 1 == plan.conflicts
                && matches!(
                    plan.end,
                    End::ReloadReadFailed | End::ReloadBehind | End::ReloadFenced
                )
            {
                let expected = ending(&mut service, &plan).await;
                conflict(&service, pending, head, advanced, plan.head(turn + 1)).await;
                return expected;
            }
            conflict(&service, pending, head, advanced, plan.head(turn + 1)).await;
        }
        ending(&mut service, &plan).await
    });
    assert_eq!(answer.offer.original(), offer.original());
    assert_eq!(answer.offer.original().as_ptr(), pointer);
    assert_eq!(answer.stream, service.stream);
    assert_eq!(
        service.counts.submits.load(Ordering::Relaxed),
        plan.submissions()
    );
    assert_eq!(service.observe.decisions(), plan.submissions());
    check_ending(&service, &plan, &offer, answer.result, expected).await;
}

async fn check_ending(
    service: &Service,
    plan: &Timeline,
    offer: &CommandOffer,
    outcome: ResultKind,
    expected: Ending,
) {
    let head = plan.head(plan.conflicts);
    match expected {
        Ending::Receipt(native) => check_receipt(plan.end, head, outcome, native),
        Ending::Cause(address) => check_cause(plan.end, outcome, address),
        Ending::Refusal => check_refusal(plan, outcome),
    }
    let final_head = match plan.end {
        End::Commit | End::Uncertain => head + 1,
        End::Exhausted => head + u64::from(plan.advance),
        _ => head,
    };
    assert_eq!(service.events().await.len() as u64, final_head);
    match (plan.end, expected, service.lookup(offer).await) {
        (End::Commit, Ending::Receipt(native), CommandLookup::Recorded(saved)) => {
            assert_eq!(receipt(saved.receipt), native);
        }
        (End::Uncertain, Ending::Cause(_), CommandLookup::Recorded(saved)) => {
            assert_eq!(saved.receipt.version, Version::new(head + 1));
            assert_eq!(saved.receipt.position, InMemoryAllPos::new(head + 1));
        }
        (End::Transient, Ending::Receipt(_), CommandLookup::Missing) => {
            assert_eq!(service.observe.encodes(), 0);
        }
        (_, Ending::Refusal | Ending::Cause(_), CommandLookup::Missing)
            if !matches!(plan.end, End::Uncertain) => {}
        _ => panic!("wrong persisted evidence for {plan:?}"),
    }
}

fn check_receipt(end: End, head: u64, outcome: ResultKind, native: CommandReceipt<Cursor>) {
    let Resolution::Committed {
        answer,
        receipt_check: Ok(()),
    } = outcome
    else {
        panic!("wrong receipt evidence for {end:?}");
    };
    assert_eq!(answer.receipt, native);
    match (end, answer.decision) {
        (End::Commit, Decision::Changed(reply)) => {
            assert_eq!(u64::from(reply.get()), head + 19);
            assert_eq!(answer.receipt.version, Version::new(head + 1));
            assert_eq!(
                answer.receipt.position,
                InMemoryAllPos::new(head + 1).map(Cursor::at)
            );
        }
        (End::Transient, Decision::NoOp(reply)) => {
            assert_eq!(u64::from(reply.get()), head + 19);
            assert_eq!(answer.receipt.version, Version::new(head));
            assert!(answer.receipt.position.is_none());
        }
        _ => panic!("wrong decision for {end:?}"),
    }
}

fn check_cause(end: End, outcome: ResultKind, address: usize) {
    let (marker, value) = match (end, outcome) {
        (End::ReloadReadFailed, Resolution::Read(Fault::Transport(marker))) => (marker, 89),
        (End::Uncertain, Resolution::Uncertain(AppendError::Store(Fault::Transport(marker)))) => {
            (marker, 82)
        }
        _ => panic!("wrong evidence for {end:?}"),
    };
    assert_eq!(*marker, value);
    assert_eq!(ptr::from_ref(marker.as_ref()) as usize, address);
}

fn check_refusal(plan: &Timeline, outcome: ResultKind) {
    let head = plan.head(plan.conflicts);
    match (plan.end, outcome) {
        (End::ReloadBehind | End::WriteBehind, Resolution::Regressed { floor, actual }) => {
            let known = if matches!(plan.end, End::ReloadBehind) {
                plan.before_final_reload()
            } else {
                head
            };
            assert_eq!(floor, Version::new(known));
            assert_eq!(actual, Version::new(known - 1));
        }
        (
            End::ReloadFenced | End::WriteFenced,
            Resolution::Authority(AuthorityError::Stale { offered, current }),
        ) => {
            assert_eq!(offered.get().get(), 1);
            assert_eq!(current.map(|epoch| epoch.get().get()), Some(2));
        }
        (
            End::Exhausted,
            Resolution::Conflict {
                expected,
                actual,
                attempts,
            },
        ) => {
            assert_eq!(expected, Version::new(head));
            assert_eq!(actual, Version::new(head + u64::from(plan.advance)));
            assert_eq!(attempts, plan.budget.get());
        }
        _ => panic!("wrong refusal for {plan:?}"),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn replay_matches_the_version_timeline(plan in schedules()) {
        Builder::new_current_thread().enable_time().build().expect("native test runtime")
            .block_on(play_timeline(plan));
    }
}

#[tokio::test]
async fn retry_budget_includes_the_initial_attempt_at_the_maximum() {
    play_timeline(Timeline {
        first: 13,
        advance: 1,
        reload: 1,
        conflicts: 254,
        budget: NonZeroU8::MAX,
        end: End::Exhausted,
    })
    .await;
}

#[tokio::test]
async fn a_failed_reload_preserves_the_owned_cause() {
    play_timeline(Timeline {
        first: 3,
        advance: 2,
        reload: 1,
        conflicts: 1,
        budget: NonZeroU8::new(3).expect("three attempts"),
        end: End::ReloadReadFailed,
    })
    .await;
}

#[tokio::test]
async fn native_write_failures_stop_with_attempts_left() {
    for conflicts in [0, 1] {
        for end in [End::WriteBehind, End::WriteFenced, End::Uncertain] {
            play_timeline(Timeline {
                first: 13,
                advance: 1,
                reload: 0,
                conflicts,
                budget: NonZeroU8::new(3).expect("three attempts"),
                end,
            })
            .await;
        }
    }
}

#[tokio::test]
async fn record_only_conflicts_retry_with_the_same_fence_and_original() {
    for body in [NO_OP, REJECT] {
        let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
        let offer = command(body);
        let retry = Retry::OnConflict(NonZeroU8::new(2).expect("two attempts"));
        extend(service.raw.raw(), &service.stream, 0, 18).await;
        let call = visit(
            service.port.clone(),
            service.id.clone(),
            execute(offer.clone(), retry),
        );
        let (answer, saved) = tokio::join!(call, async {
            let first = service.pending().await;
            assert!(first.write.events.is_empty());
            assert!(first.write.record.is_some());
            let key = first.write.key;
            conflict(&service, first, 18, 21, 21).await;
            let Pending { write, ack } = service.pending().await;
            assert_eq!(write.expected, Version::new(21));
            assert_eq!(write.epoch, NonZeroU64::MIN);
            assert!(write.key == key);
            assert!(write.events.is_empty());
            assert!(write.record.is_some());
            let native = write.apply(service.raw.raw()).await;
            let saved = committed(&native);
            assert!(ack.send(native).is_ok());
            saved
        });
        assert_eq!(answer.offer.original().as_ptr(), offer.original().as_ptr());
        let Resolution::Committed {
            answer,
            receipt_check: Ok(()),
        } = answer.result
        else {
            panic!("record-only retry must settle on the authoritative head");
        };
        assert_eq!(answer.receipt, saved);
        assert_eq!(saved.version, Version::new(21));
        assert!(saved.position.is_none());
        let address = match (body, answer.decision) {
            (NO_OP, Decision::NoOp(reply)) => {
                assert_eq!(reply.get(), 40);
                ptr::from_ref(reply.as_ref()) as usize
            }
            (REJECT, Decision::Rejected(cause)) => {
                assert_eq!(*cause.0, 13);
                ptr::from_ref(cause.0.as_ref()) as usize
            }
            _ => panic!("preserve the domain decision after the retry"),
        };
        assert_eq!(address, service.observe.encoded_at.load(Ordering::Relaxed));
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 2);
        assert_eq!(service.observe.decisions(), 2);
        assert_eq!(service.events().await.len(), 21);
        assert!(
            matches!(service.lookup(&offer).await, CommandLookup::Recorded(record) if receipt(record.receipt) == saved)
        );
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum EpochAtWrite {
    Missing,
    Earlier,
    Same,
    Later,
}

impl EpochAtWrite {
    fn current(self, offered: u64) -> u64 {
        match self {
            Self::Missing => 0,
            Self::Earlier => offered - 1,
            Self::Same => offered,
            Self::Later => offered + 1,
        }
    }
}

#[tokio::test]
async fn a_conflict_reload_requires_the_exact_claim_before_deciding_again() {
    let offered = 3;
    for epoch in [
        EpochAtWrite::Missing,
        EpochAtWrite::Earlier,
        EpochAtWrite::Same,
        EpochAtWrite::Later,
    ] {
        let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
        place_epoch(service.raw.raw(), &service.stream, offered - 1).await;
        let offer = command(CHANGE);
        let retry = Retry::OnConflict(NonZeroU8::new(2).expect("two attempts"));
        let call = visit(
            service.port.clone(),
            service.id.clone(),
            execute(offer.clone(), retry),
        );
        let current = epoch.current(offered);
        let (answer, ()) = tokio::join!(call, async {
            let Pending { write, ack } = service.pending().await;
            assert_eq!(write.epoch.get(), offered);
            extend(service.raw.raw(), &service.stream, 0, 2).await;
            let refused = write.apply(service.raw.raw()).await;
            assert!(
                matches!(refused, Err(AppendError::Conflict { expected: None, actual, .. }) if actual == Version::new(2))
            );
            service
                .reads
                .next(ReadReply::Restored(restored(&service, current, 2).await));
            assert!(ack.send(refused).is_ok());
            if epoch == EpochAtWrite::Same {
                let Pending { write, ack } = service.pending().await;
                assert_eq!(write.epoch.get(), offered);
                assert_eq!(write.expected, Version::new(2));
                assert!(ack.send(write.apply(service.raw.raw()).await).is_ok());
            }
        });
        assert_eq!(answer.offer.original().as_ptr(), offer.original().as_ptr());
        check_reload(epoch, offered, current, answer.result);
        let attempts = 1 + usize::from(epoch == EpochAtWrite::Same);
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), attempts);
        assert_eq!(service.counts.scans.load(Ordering::Relaxed), attempts);
        assert_eq!(service.observe.decisions(), attempts);
        assert_eq!(service.events().await.len(), 1 + attempts);
    }
}

fn check_reload(epoch: EpochAtWrite, requested: u64, observed: u64, result: ResultKind) {
    match (epoch, result) {
        (
            EpochAtWrite::Same,
            Resolution::Committed {
                answer,
                receipt_check: Ok(()),
            },
        ) => {
            assert_eq!(answer.receipt.version, Version::new(3));
            assert!(matches!(answer.decision, Decision::Changed(reply) if reply.get() == 21));
        }
        (
            EpochAtWrite::Missing | EpochAtWrite::Earlier,
            Resolution::Authority(AuthorityError::EpochRegressed { offered, current }),
        )
        | (
            EpochAtWrite::Later,
            Resolution::Authority(AuthorityError::Stale { offered, current }),
        ) => {
            assert_eq!(offered.get().get(), requested);
            assert_eq!(current.map(HostingEpoch::get), NonZeroU64::new(observed));
        }
        _ => panic!("wrong reload evidence for {epoch:?}"),
    }
}

async fn place_epoch(store: &InMemoryStore, stream: &StreamKey, prior: u64) {
    for epoch in 1..=prior {
        let result = store
            .transfer_authority(stream, NonZeroU64::new(epoch - 1))
            .await
            .expect("seed epoch");
        assert_eq!(
            result,
            AuthorityChange::Advanced(NonZeroU64::new(epoch).expect("positive epoch"))
        );
    }
}

#[derive(Clone, Copy, Debug)]
struct HeadCase {
    auth: EpochAtWrite,
    offered: u64,
    expected: u64,
    observed: u64,
    bytes: &'static [u8],
}

async fn transaction_head(case: HeadCase) {
    let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
    extend(service.raw.raw(), &service.stream, 0, case.expected).await;
    place_epoch(service.raw.raw(), &service.stream, case.offered - 1).await;
    let present = case.auth.current(case.offered);
    let destination = restored(&service, present, case.observed).await;
    let offer = command(case.bytes);
    let call = visit(
        service.port.clone(),
        service.id.clone(),
        execute(offer.clone(), Retry::Once),
    );
    let (answer, ()) = tokio::join!(call, async {
        let Pending { write, ack } = service.pending().await;
        assert_eq!(write.expected, Version::new(case.expected));
        assert_eq!(write.epoch.get(), case.offered);
        assert!(ack.send(write.apply(destination.raw()).await).is_ok());
    });
    assert_eq!(answer.offer.original(), case.bytes);
    assert_eq!(answer.offer.original().as_ptr(), offer.original().as_ptr());
    if case.auth == EpochAtWrite::Same {
        check_head(&case, answer.result);
    } else {
        check_authority(&case, answer.result);
    }
    assert_eq!(service.observe.decisions(), 1);
    assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
    check_native_head(&destination, &service.stream, &offer, case).await;
}

async fn check_native_head(
    store: &Store<InMemoryStore>,
    stream: &StreamKey,
    offer: &CommandOffer,
    case: HeadCase,
) {
    let lookup = store
        .raw()
        .lookup_command(stream, ledger::key(stream, offer))
        .await
        .expect("independent receipt read");
    let did_commit = case.auth == EpochAtWrite::Same && case.expected == case.observed;
    assert_eq!(matches!(lookup, CommandLookup::Recorded(_)), did_commit);
    let head = store
        .raw()
        .read_policy(stream, None)
        .await
        .expect("independent head read")
        .head;
    assert_eq!(
        head,
        Version::new(case.observed + u64::from(did_commit && case.bytes == CHANGE))
    );
}

fn check_authority(case: &HeadCase, result: ResultKind) {
    let ((EpochAtWrite::Later, Resolution::Authority(AuthorityError::Stale { offered, current }))
    | (
        EpochAtWrite::Missing | EpochAtWrite::Earlier,
        Resolution::Authority(AuthorityError::EpochRegressed { offered, current }),
    )) = (case.auth, result)
    else {
        panic!("wrong authority for {case:?}");
    };
    assert_eq!(offered.get().get(), case.offered);
    assert_eq!(
        current.map(HostingEpoch::get),
        NonZeroU64::new(case.auth.current(case.offered))
    );
}

fn check_head(case: &HeadCase, result: ResultKind) {
    match result {
        Resolution::Regressed { floor, actual } => {
            assert!(case.observed < case.expected);
            assert_eq!(floor, Version::new(case.expected));
            assert_eq!(actual, Version::new(case.observed));
        }
        Resolution::Conflict {
            expected,
            actual,
            attempts,
        } => {
            assert!(case.observed > case.expected);
            assert_eq!(expected, Version::new(case.expected));
            assert_eq!(actual, Version::new(case.observed));
            assert_eq!(attempts, 1);
        }
        Resolution::Committed {
            answer,
            receipt_check: Ok(()),
        } => {
            assert_eq!(case.observed, case.expected);
            let new_head = case.expected + u64::from(case.bytes == CHANGE);
            assert_eq!(answer.receipt.version, Version::new(new_head));
            assert_eq!(
                answer.receipt.position,
                if case.bytes == CHANGE {
                    InMemoryAllPos::new(new_head).map(Cursor::at)
                } else {
                    None
                }
            );
        }
        _ => panic!("wrong head or receipt for {case:?}"),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn entity_transaction_evidence_follows_authoritative_head(
        offered in 2u64..=8,
        authority in 0usize..=3,
        expected in 0u64..=16,
        observed in 0u64..=16,
        exact in any::<bool>(),
        kind in 0usize..=2,
    ) {
        let auth = [EpochAtWrite::Missing, EpochAtWrite::Earlier, EpochAtWrite::Same, EpochAtWrite::Later][authority];
        let head = if exact { expected } else { observed };
        let bytes = [CHANGE, NO_OP, REJECT][kind];
        Builder::new_current_thread().enable_time().build().expect("native test runtime")
            .block_on(transaction_head(HeadCase { auth, offered, expected, observed: head, bytes }));
    }
}

#[tokio::test]
async fn epoch_precedes_all_head_relations_including_record_only_writes() {
    for auth in [
        EpochAtWrite::Missing,
        EpochAtWrite::Earlier,
        EpochAtWrite::Same,
        EpochAtWrite::Later,
    ] {
        for head in [1, 2, 3] {
            for bytes in [CHANGE, NO_OP, REJECT] {
                transaction_head(HeadCase {
                    auth,
                    offered: 3,
                    expected: 2,
                    observed: head,
                    bytes,
                })
                .await;
            }
        }
    }
}

#[tokio::test]
async fn warm_execute_checks_head_and_epoch_before_a_duplicate_but_recovery_still_answers() {
    for change in [WarmPoint::Regressed, WarmPoint::Stale] {
        let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
        let mirror = restored(&service, 1, 0).await;
        let app = Application::with_topology(Root.stop_on_shutdown(), topology::Topology::new())
            .entities(Wallets, DurableEntity::new(service.port.clone()));
        let run = app.run_with(move |live| async move {
            let wallet = live.entities(Wallets).entity("wallet".to_owned());
            let original_offer = command(CHANGE);
            let first = wallet.call(&live, |reply| {
                DurableCall::new(execute(original_offer.clone(), Retry::Once), reply)
            });
            let (first, saved) = tokio::join!(first, async {
                let Pending { write, ack } = service.pending().await;
                let stored = write.apply(service.raw.raw()).await;
                let saved = committed(&stored);
                assert_eq!(committed(&write.apply(mirror.raw()).await), saved);
                assert!(ack.send(stored).is_ok());
                saved
            });
            original(
                settle(first.expect("initial Entity command")).result,
                CHANGE,
                0,
                saved,
            );
            let next = wallet.call(&live, |reply| {
                DurableCall::new(execute(offer(FIRST, 10, CHANGE), Retry::Once), reply)
            });
            let (next, ()) = tokio::join!(next, async {
                let Pending { write, ack } = service.pending().await;
                assert_eq!(write.expected, Some(Version::INITIAL));
                assert!(ack.send(write.apply(service.raw.raw()).await).is_ok());
            });
            assert!(matches!(
                settle(next.expect("second Entity command")).result,
                Resolution::Committed { .. }
            ));
            check_warm_point(&service, &mirror, change).await;
            let recovered = wallet
                .call(&live, |reply| {
                    DurableCall::new(DurableRequest::Recover(original_offer.clone()), reply)
                })
                .await
                .expect("warm recovery");
            original(settle(recovered).result, CHANGE, 0, saved);
            if matches!(change, WarmPoint::Regressed) {
                service.reads.next(ReadReply::Restored(mirror));
            }
            let duplicate = wallet
                .call(&live, |reply| {
                    DurableCall::new(execute(original_offer, Retry::Once), reply)
                })
                .await
                .expect("warm duplicate");
            assert_warm_refusal(change, settle(duplicate).result);
            assert_eq!(service.observe.decisions(), 2);
            assert_eq!(service.counts.submits.load(Ordering::Relaxed), 2);
            assert_eq!(service.events().await.len(), 2);
            assert_eq!(live.shutdown(), Ok(()));
        });
        assert!(
            timeout(DEADLINE, run)
                .await
                .expect("the warm Entity completes")
                .is_ok()
        );
    }
}

#[derive(Clone, Copy)]
enum WarmPoint {
    Regressed,
    Stale,
}

async fn check_warm_point(service: &Service, mirror: &Store<InMemoryStore>, change: WarmPoint) {
    match change {
        WarmPoint::Regressed => service.reads.next(ReadReply::Restored(mirror.clone())),
        WarmPoint::Stale => {
            let advanced = service
                .raw
                .raw()
                .transfer_authority(&service.stream, Some(NonZeroU64::MIN))
                .await
                .expect("independent successor");
            assert_eq!(
                advanced,
                AuthorityChange::Advanced(NonZeroU64::MIN.saturating_add(1))
            );
        }
    }
}

fn assert_warm_refusal(change: WarmPoint, result: ResultKind) {
    match (change, result) {
        (WarmPoint::Regressed, Resolution::Regressed { floor, actual }) => {
            assert_eq!(floor, Version::new(2));
            assert_eq!(actual, Some(Version::INITIAL));
        }
        (WarmPoint::Stale, Resolution::Authority(AuthorityError::Stale { offered, current })) => {
            assert_eq!(offered.get(), NonZeroU64::MIN);
            assert_eq!(current.map(HostingEpoch::get), NonZeroU64::new(2));
        }
        _ => panic!(
            "a saved reply cannot hide stale authority or a regressed head on warm execution"
        ),
    }
}

#[tokio::test]
async fn a_proven_conflict_without_a_returned_head_does_not_retry_or_report_regression() {
    let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
    extend(service.raw.raw(), &service.stream, 0, 2).await;
    let call = visit(
        service.port.clone(),
        service.id.clone(),
        execute(
            command(CHANGE),
            Retry::OnConflict(NonZeroU8::new(2).expect("two attempts")),
        ),
    );
    let (answer, ()) = tokio::time::timeout(DEADLINE, async {
        tokio::join!(call, async {
            let Pending { write, ack } = service.pending().await;
            extend(service.raw.raw(), &service.stream, 2, 3).await;
            let native = write.apply(service.raw.raw()).await;
            let Err(AppendError::Conflict {
                stream_id,
                expected,
                actual,
            }) = native
            else {
                panic!("the native store refused the write")
            };
            assert_eq!(expected, Version::new(2));
            assert_eq!(actual, Version::new(3));
            assert!(
                ack.send(Err(AppendError::Conflict {
                    stream_id,
                    expected,
                    actual: None
                }))
                .is_ok()
            );
        })
    })
    .await
    .expect("a conflict without returned head proof must settle without another write");
    assert!(
        matches!(answer.result, Resolution::Conflict { expected, actual: None, attempts: 1 } if expected == Version::new(2))
    );
    assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
    assert_eq!(service.observe.decisions(), 1);
    assert!(matches!(
        service.lookup(&command(CHANGE)).await,
        CommandLookup::Missing
    ));
    assert_eq!(service.events().await.len(), 3);
}

#[tokio::test]
async fn a_warm_forward_hit_keeps_its_receipt_when_the_cached_aggregate_panics_on_drop() {
    let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
    let app = Application::with_topology(Root.stop_on_shutdown(), topology::Topology::new())
        .entities(Wallets, DurableEntity::new(service.port.clone()));
    let run = app.run_with(|live| async move {
        let wallet = live.entities(Wallets).entity("wallet".to_owned());
        let offered = command(CHANGE);
        let (initial, saved) = tokio::join!(
            wallet.call(&live, |reply| DurableCall::new(
                execute(offered.clone(), Retry::Once),
                reply
            )),
            commit_next(&mut service)
        );
        original(
            settle(initial.expect("warm command")).result,
            CHANGE,
            0,
            saved,
        );
        extend(service.raw.raw(), &service.stream, 1, 2).await;
        super::super::super::CACHE_DROP_PANIC.with(|armed| armed.set(Some(1)));

        let recovered = wallet
            .call(&live, |reply| {
                DurableCall::new(DurableRequest::Recover(offered.clone()), reply)
            })
            .await
            .expect("warm Recover preserves the prior receipt");
        original(settle(recovered).result, CHANGE, 0, saved);
        super::super::super::CACHE_DROP_PANIC.with(|armed| assert_eq!(armed.get(), Some(1)));

        let duplicate = wallet
            .call(&live, |reply| {
                DurableCall::new(execute(offered, Retry::Once), reply)
            })
            .await
            .expect("the warm duplicate still answers");
        original(settle(duplicate).result, CHANGE, 0, saved);
        super::super::super::CACHE_DROP_PANIC.with(|armed| assert_eq!(armed.get(), None));
        assert_eq!(service.observe.decisions(), 1);
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
        assert_eq!(live.shutdown(), Ok(()));
    });
    let Ok(ended) = timeout(DEADLINE, run).await.expect("native family joins") else {
        panic!("application starts");
    };
    assert!(
        ended.work_output().is_some(),
        "the original caller assertions ran"
    );
    let (family, ()) = ended.into_parts().families;
    let (_, family) = family.expect("cache panic reaches the family owner");
    let (shutdown, _, _) = family.into_parts();
    assert_detached_panic(shutdown, "cached aggregate disposal");
}

#[derive(Clone, Copy)]
enum WarmRefusal {
    Fingerprint,
    Regression,
    Cutoff,
}

#[tokio::test]
async fn definitive_write_refusals_survive_panicking_cached_aggregate_disposal() {
    for refused in [
        WarmRefusal::Fingerprint,
        WarmRefusal::Regression,
        WarmRefusal::Cutoff,
    ] {
        let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
        let mirror = restored(&service, 1, 0).await;
        let app = Application::with_topology(Root.stop_on_shutdown(), topology::Topology::new())
            .entities(Wallets, DurableEntity::new(service.port.clone()));
        let run = app.run_with(move |live| async move {
            let wallet = live.entities(Wallets).entity("wallet".to_owned());
            let (initial, saved) = tokio::join!(
                wallet.call(&live, |reply| DurableCall::new(
                    execute(command(CHANGE), Retry::Once),
                    reply
                )),
                commit_next(&mut service)
            );
            original(
                settle(initial.expect("warm command")).result,
                CHANGE,
                0,
                saved,
            );
            let offered = offer(FIRST, 10, NO_OP);
            let call = wallet.call(&live, |reply| {
                DurableCall::new(execute(offered.clone(), Retry::Once), reply)
            });
            let (answer, ()) =
                tokio::join!(call, refuse_and_arm_cache(&mut service, &mirror, refused));
            let settled = settle(answer.expect("definitive native refusal reaches the caller"));
            assert_refusal_after_cache_panic(refused, settled.result);
            assert_eq!(settled.offer.original(), offered.original());
            assert_eq!(service.observe.decisions(), 2);
            assert_eq!(service.counts.submits.load(Ordering::Relaxed), 2);
            assert_eq!(live.shutdown(), Ok(()));
        });
        let Ok(ended) = timeout(DEADLINE, run).await.expect("native family joins") else {
            panic!("application starts");
        };
        assert!(
            ended.work_output().is_some(),
            "the original caller assertions ran"
        );
        let (family, ()) = ended.into_parts().families;
        let (_, family) = family.expect("cache panic reaches the family owner");
        let (shutdown, _, _) = family.into_parts();
        assert_detached_panic(shutdown, "cached aggregate disposal");
    }
}

async fn commit_next(service: &mut Service) -> CommandReceipt<Cursor> {
    let Pending { write, ack } = service.pending().await;
    let native = write.apply(service.raw.raw()).await;
    let saved = committed(&native);
    assert!(ack.send(native).is_ok());
    saved
}

#[tokio::test]
async fn replay_regression_survives_panicking_replayed_root_disposal() {
    let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
    let ahead = restored(&service, 1, 3).await;
    let app = Application::with_topology(Root.stop_on_shutdown(), topology::Topology::new())
        .entities(Wallets, DurableEntity::new(service.port.clone()));
    let run = app.run_with(move |live| async move {
        let wallet = live.entities(Wallets).entity("wallet".to_owned());
        let (initial, saved) = tokio::join!(
            wallet.call(&live, |reply| DurableCall::new(
                execute(command(CHANGE), Retry::Once),
                reply
            )),
            commit_next(&mut service)
        );
        original(
            settle(initial.expect("warm command")).result,
            CHANGE,
            0,
            saved,
        );
        extend(service.raw.raw(), &service.stream, 1, 2).await;
        service.reads.next(ReadReply::Restored(ahead));
        // The old cached state is 1. Only the newly replayed state of 2 panics.
        super::super::super::CACHE_DROP_PANIC.with(|armed| armed.set(Some(2)));
        let offered = offer(FIRST, 10, CHANGE);
        let answer = wallet
            .call(&live, |reply| {
                DurableCall::new(execute(offered.clone(), Retry::Once), reply)
            })
            .await
            .expect("typed replay regression reaches the caller");
        let settled = settle(answer);
        assert!(
            matches!(settled.result, Resolution::Regressed { floor, actual }
            if floor == Version::new(3) && actual == Version::new(2))
        );
        assert_eq!(settled.offer.original(), offered.original());
        assert_eq!(service.counts.scans.load(Ordering::Relaxed), 2);
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
        let stopped = live.shutdown();
        assert_eq!(stopped, Ok(()));
    });
    let Ok(ended) = timeout(DEADLINE, run).await.expect("native family joins") else {
        panic!("application starts");
    };
    assert!(
        ended.work_output().is_some(),
        "the replay regression was observed"
    );
    let (family, ()) = ended.into_parts().families;
    let (_, family) = family.expect("replayed root panic reaches the family owner");
    let (shutdown, _, _) = family.into_parts();
    assert_detached_panic(shutdown, "cached aggregate disposal");
}

async fn refuse_and_arm_cache(
    service: &mut Service,
    mirror: &Store<InMemoryStore>,
    refused: WarmRefusal,
) {
    let Pending { write, ack } = service.pending().await;
    assert_eq!(write.expected, Some(Version::INITIAL));
    let native = match refused {
        WarmRefusal::Fingerprint => {
            save_alternate_fingerprint(service, &write).await;
            let returned = write.apply(service.raw.raw()).await;
            assert!(matches!(
                &returned,
                Ok(GuardedCommit::Checked(CommandCommit::FingerprintMismatch))
            ));
            returned
        }
        WarmRefusal::Regression => {
            let returned = write.apply(mirror.raw()).await;
            assert!(matches!(
                &returned,
                Ok(GuardedCommit::HeadRegressed { actual: None })
            ));
            returned
        }
        WarmRefusal::Cutoff => cutoff_after_prepare(service, &write).await,
    };
    super::super::super::CACHE_DROP_PANIC.with(|armed| armed.set(Some(1)));
    assert!(ack.send(native).is_ok());
}

async fn cutoff_after_prepare(
    service: &Service,
    write: &super::super::inbox::StoredWrite,
) -> Commit {
    extend(service.raw.raw(), &service.stream, 1, 2).await;
    let second = FIRST.checked_next().expect("second generation");
    let revision = service
        .port
        .advance(&service.id, second, Some(FIRST))
        .await
        .expect("retire first generation");
    let returned = write.apply(service.raw.raw()).await;
    assert!(matches!(&returned, Ok(GuardedCommit::StalePolicy(point))
        if point.head == Version::new(2) && point.policy.as_ref().is_some_and(|policy| policy.revision == revision)));
    returned
}

async fn save_alternate_fingerprint(service: &Service, write: &super::super::inbox::StoredWrite) {
    let original = offer(FIRST, 10, REJECT);
    let key = ledger::key(&service.stream, &original);
    assert_eq!(key.id, write.key.id);
    assert_ne!(key.fingerprint, write.key.fingerprint);
    let saved = WalletModel::default()
        .encode_result(&Decision::Rejected(super::super::Rejection(Box::new(13))))
        .expect("original refusal bytes");
    let result = service
        .raw
        .raw()
        .commit_guarded(
            &service.stream,
            write.revision,
            GuardedWrite {
                key,
                epoch: write.epoch,
                expected: write.expected,
                events: None,
                record: Some(record::encode(&original, &saved).expect("independent record")),
            },
        )
        .await
        .expect("native alternate commit");
    assert!(matches!(
        result,
        GuardedCommit::Checked(CommandCommit::Committed(_))
    ));
}

fn assert_refusal_after_cache_panic(refused: WarmRefusal, result: ResultKind) {
    assert!(matches!(
        (refused, result),
        (
            WarmRefusal::Fingerprint,
            Resolution::Retention(DeduplicationStop::ConflictingPayload)
        ) | (
            WarmRefusal::Regression,
            Resolution::Regressed {
                floor: Some(Version::INITIAL),
                actual: None
            }
        ) | (
            WarmRefusal::Cutoff,
            Resolution::Retention(DeduplicationStop::RetentionExpired {
                through: FIRST,
                recorded: None
            })
        )
    ));
}

fn assert_detached_panic(
    shutdown: crate::entity::EntityShutdown<
        tokio::task::JoinError,
        crate::entity::EntityRetirementFailure,
        String,
    >,
    expected: &str,
) {
    let crate::entity::EntityShutdown::Unsettled { mut failures, .. } = shutdown else {
        panic!("the detached job must retain the actual panic");
    };
    assert_eq!(failures.len(), 1);
    let payload = failures.pop().expect("one native task panic").into_panic();
    let panic = payload
        .downcast::<Arc<crate::entity::durable::DurablePanic>>()
        .expect("original panic custody");
    panic.inspect(|payload| {
        let message = payload
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| payload.downcast_ref::<String>().map(String::as_str));
        assert_eq!(message, Some(expected));
    });
}

#[derive(Clone, Copy)]
enum RetryPanic {
    LosingReply,
    RefreshReplay,
}

#[tokio::test]
async fn a_retry_clears_its_conflict_only_after_the_losing_proposal_is_disposed() {
    for fault in [RetryPanic::LosingReply, RetryPanic::RefreshReplay] {
        let (encoding, message) = match fault {
            RetryPanic::LosingReply => (
                ResultEncoding::PanickingReply,
                "losing model reply disposal",
            ),
            RetryPanic::RefreshReplay => (ResultEncoding::Enabled, "actual aggregate apply"),
        };
        let mut service = Service::new(encoding, Receipts::Omit).await;
        service.append(1).await;
        let app = Application::with_topology(Root.stop_on_shutdown(), topology::Topology::new())
            .entities(Wallets, DurableEntity::new(service.port.clone()));
        let run = app.run_with(move |live| async move {
            let wallet = live.entities(Wallets).entity("wallet".to_owned());
            let offered = command(NO_OP);
            let retry = Retry::OnConflict(NonZeroU8::new(2).expect("one retry"));
            let call = wallet.call(&live, |reply| DurableCall::new(execute(offered.clone(), retry), reply));
            let (answer, ()) = tokio::join!(call, async {
                let Pending { write, ack } = service.pending().await;
                extend(service.raw.raw(), &service.stream, 1, 2).await;
                let native = write.apply(service.raw.raw()).await;
                assert!(matches!(&native, Err(AppendError::Conflict { expected, actual, .. })
                    if *expected == Version::new(1) && *actual == Version::new(2)));
                if matches!(fault, RetryPanic::RefreshReplay) {
                    super::super::super::APPLY_PANIC.with(|armed| armed.set(Some(())));
                }
                assert!(ack.send(native).is_ok());
            });
            match (fault, answer.expect("the native job answers after panicking")) {
                (RetryPanic::LosingReply, Answer::Outcome(outcome)) => {
                    assert_eq!(outcome.offer.original(), offered.original());
                    assert!(matches!(outcome.result, Resolution::Conflict { expected, actual, attempts: 1 }
                        if expected == Version::new(1) && actual == Version::new(2)));
                }
                (RetryPanic::RefreshReplay, Answer::Interrupted(crate::entity::durable::Interruption::BeforeSubmission(
                    crate::entity::durable::InterruptedBy::Panic(cause)
                ))) => {
                    cause.inspect(|payload| assert_eq!(payload.downcast_ref::<&str>().copied(), Some(message)));
                }
                _ => panic!("an elected retry must report the before-submission panic, while disposal retains its conflict"),
            }
            assert_eq!(service.observe.decisions(), 1);
            assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
            assert!(matches!(service.lookup(&offered).await, CommandLookup::Missing));
            assert_eq!(live.shutdown(), Ok(()));
        });
        let Ok(ended) = timeout(DEADLINE, run).await.expect("native family joins") else {
            panic!("application starts");
        };
        assert!(
            ended.work_output().is_some(),
            "the original caller assertions ran"
        );
        let (family, ()) = ended.into_parts().families;
        let (_, family) = family.expect("retry panic reaches the family owner");
        let (shutdown, _, _) = family.into_parts();
        assert_detached_panic(shutdown, message);
    }
}
