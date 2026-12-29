//! Version and epoch schedules driven through the released guarded inbox.

use core::ptr;

use proptest::prelude::*;
use tokio::runtime::Builder;

use crate::domain::durable::HostingEpoch;

use super::super::inbox::{ReadReply, receipt};
use super::*;

#[derive(Clone, Copy, Debug)]
enum End {
    Commit,
    ReadFailed,
    WriteBehind,
    WriteFenced,
    Uncertain,
}

#[derive(Clone, Copy)]
enum Ending {
    Receipt(CommandReceipt<Cursor>),
    Refusal,
    Cause(usize),
}

/// One command on a stream of `head` events whose single attempt ends at `end`.
async fn play_ending(head: u64, end: End) {
    let mut service = Service::new(Receipts::Record).await;
    extend(service.raw.raw(), &service.stream, 0, head).await;
    let offer = command(CHANGE);
    if let End::ReadFailed = end {
        let marker = Box::new(89);
        let address = ptr::from_ref(marker.as_ref()) as usize;
        service
            .reads
            .next(ReadReply::Failed(Fault::Transport(marker)));
        let answer = visit(
            service.port.clone(),
            service.id.clone(),
            service.execute(offer.clone()),
        )
        .await;
        check_ending(&service, head, end, &offer, answer, Ending::Cause(address)).await;
        return;
    }
    let call = visit(
        service.port.clone(),
        service.id.clone(),
        service.execute(offer.clone()),
    );
    let (answer, expected) = tokio::join!(call, submit_final(&mut service, head, end));
    check_ending(&service, head, end, &offer, answer, expected).await;
}

async fn submit_final(service: &mut Service, head: u64, end: End) -> Ending {
    let Pending { write, ack } = service.pending().await;
    assert_eq!(write.expected, Version::new(head));
    assert_eq!(write.epoch, NonZeroU64::MIN);
    let (native, expected) = match end {
        End::Commit => {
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
        End::ReadFailed => panic!("a failed point read submits nothing"),
    };
    assert!(ack.send(native).is_ok());
    expected
}

async fn check_ending(
    service: &Service,
    head: u64,
    end: End,
    offer: &CommandOffer,
    outcome: ResultKind,
    expected: Ending,
) {
    let submissions = usize::from(!matches!(end, End::ReadFailed));
    assert_eq!(service.counts.submits.load(Ordering::Relaxed), submissions);
    assert_eq!(service.observe.decisions(), submissions);
    match expected {
        Ending::Receipt(native) => {
            original(
                outcome,
                CHANGE,
                u32::try_from(head).expect("small head"),
                native,
            );
            assert_eq!(native.version, Version::new(head + 1));
            assert_eq!(
                native.position,
                InMemoryAllPos::new(head + 1).map(Cursor::at)
            );
        }
        Ending::Cause(address) => check_cause(end, outcome, address),
        Ending::Refusal => check_refusal(end, head, outcome),
    }
    let final_head = match end {
        End::Commit | End::Uncertain => head + 1,
        End::ReadFailed | End::WriteBehind | End::WriteFenced => head,
    };
    assert_eq!(service.events().await.len() as u64, final_head);
    match (end, expected, service.lookup(offer).await) {
        (End::Commit, Ending::Receipt(native), CommandLookup::Recorded(saved)) => {
            assert_eq!(receipt(saved.receipt), native);
        }
        (End::Uncertain, Ending::Cause(_), CommandLookup::Recorded(saved)) => {
            assert_eq!(saved.receipt.version, Version::new(head + 1));
            assert_eq!(saved.receipt.position, InMemoryAllPos::new(head + 1));
        }
        (
            End::ReadFailed | End::WriteBehind | End::WriteFenced,
            Ending::Refusal | Ending::Cause(_),
            CommandLookup::Missing,
        ) => {}
        _ => panic!("wrong persisted evidence for {end:?}"),
    }
}

fn check_cause(end: End, outcome: ResultKind, address: usize) {
    let (cause, value) = match (end, outcome) {
        (End::ReadFailed, Resolution::Read(cause)) => (cause, 89),
        (End::Uncertain, Resolution::Uncertain(AppendError::Store(cause))) => (cause, 82),
        _ => panic!("wrong evidence for {end:?}"),
    };
    let Some(Fault::Transport(marker)) = cause.downcast_ref() else {
        panic!("wrong evidence for {end:?}");
    };
    assert_eq!(**marker, value);
    assert_eq!(ptr::from_ref(marker.as_ref()) as usize, address);
}

fn check_refusal(end: End, head: u64, outcome: ResultKind) {
    match (end, outcome) {
        (End::WriteBehind, Resolution::Regressed { floor, actual }) => {
            assert_eq!(floor, Version::new(head));
            assert_eq!(actual, Version::new(head - 1));
        }
        (End::WriteFenced, Resolution::Authority(AuthorityError::Stale { offered, current })) => {
            assert_eq!(offered.get().get(), 1);
            assert_eq!(current.map(|epoch| epoch.get().get()), Some(2));
        }
        _ => panic!("wrong refusal for {end:?}"),
    }
}

#[tokio::test]
async fn a_single_attempt_keeps_the_exact_evidence_of_its_ending() {
    for head in [1, 13] {
        for end in [
            End::Commit,
            End::ReadFailed,
            End::WriteBehind,
            End::WriteFenced,
            End::Uncertain,
        ] {
            play_ending(head, end).await;
        }
    }
}

#[tokio::test]
async fn a_record_only_conflict_surfaces_and_the_next_call_keeps_the_same_fence_and_key() {
    let mut service = Service::new(Receipts::Record).await;
    let offer = command(NO_OP);
    extend(service.raw.raw(), &service.stream, 0, 18).await;
    let definition = DurableEntity::new(service.port.clone());
    let first = service.execute(offer.clone());
    let retry = service.execute(offer.clone());
    let calls = async move {
        let live = Live::start(definition).await;
        let wallet = live.family().entity("wallet".to_owned());
        let conflicted = settle(
            wallet
                .call(&live, |reply| DurableCall::new(first, reply))
                .await
                .expect("original native call"),
        );
        let retried = settle(
            wallet
                .call(&live, |reply| DurableCall::new(retry, reply))
                .await
                .expect("retried native call"),
        );
        live.shut_down().await;
        (conflicted, retried)
    };
    let ((conflicted, retried), saved) = tokio::join!(calls, async {
        let first = service.pending().await;
        assert!(first.write.events.is_empty());
        assert!(first.write.record.is_some());
        let key = first.write.key;
        conflict(&service, first, 18, 21).await;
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
    assert!(matches!(
        conflicted,
        Resolution::Conflict { expected, actual }
            if expected == Version::new(18) && actual == Version::new(21)
    ));
    original(retried, NO_OP, 21, saved);
    assert_eq!(saved.version, Version::new(21));
    assert!(saved.position.is_none());
    assert_eq!(service.counts.submits.load(Ordering::Relaxed), 2);
    assert_eq!(service.observe.decisions(), 2);
    assert_eq!(service.events().await.len(), 21);
    assert!(
        matches!(service.lookup(&offer).await, CommandLookup::Recorded(record) if receipt(record.receipt) == saved)
    );
}

async fn conflict(service: &Service, pending: Pending, expected: u64, advanced: u64) {
    let Pending { write, ack } = pending;
    assert_eq!(write.epoch, NonZeroU64::MIN);
    assert_eq!(write.expected, Version::new(expected));
    extend(service.raw.raw(), &service.stream, expected, advanced).await;
    let native = write.apply(service.raw.raw()).await;
    assert!(
        matches!(&native, Err(AppendError::Conflict { expected: before, actual, .. })
        if *before == Version::new(expected) && *actual == Version::new(advanced))
    );
    assert!(ack.send(native).is_ok());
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
async fn the_call_after_a_conflict_requires_the_exact_claim_before_deciding_again() {
    let offered = 3;
    for epoch in [
        EpochAtWrite::Missing,
        EpochAtWrite::Earlier,
        EpochAtWrite::Same,
        EpochAtWrite::Later,
    ] {
        let mut service = Service::new(Receipts::Record).await;
        place_epoch(service.raw.raw(), &service.stream, offered - 1).await;
        let definition = DurableEntity::new(service.port.clone());
        let first = service.execute(command(CHANGE));
        let retry = service.execute(command(CHANGE));
        let calls = async move {
            let live = Live::start(definition).await;
            let wallet = live.family().entity("wallet".to_owned());
            let conflicted = settle(
                wallet
                    .call(&live, |reply| DurableCall::new(first, reply))
                    .await
                    .expect("original native call"),
            );
            let retried = settle(
                wallet
                    .call(&live, |reply| DurableCall::new(retry, reply))
                    .await
                    .expect("retried native call"),
            );
            live.shut_down().await;
            (conflicted, retried)
        };
        let current = epoch.current(offered);
        let ((conflicted, answer), ()) = tokio::join!(calls, async {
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
        assert!(matches!(
            conflicted,
            Resolution::Conflict { expected: None, actual } if actual == Version::new(2)
        ));
        check_reload(epoch, offered, current, answer);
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
                accepted,
                version,
                receipt_check: Ok(()),
            },
        ) => {
            assert_eq!(version, Version::new(3));
            assert_eq!(accepted, Accepted::Changed(Counter(3)));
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
    let mut service = Service::new(Receipts::Record).await;
    extend(service.raw.raw(), &service.stream, 0, case.expected).await;
    place_epoch(service.raw.raw(), &service.stream, case.offered - 1).await;
    let present = case.auth.current(case.offered);
    let destination = restored(&service, present, case.observed).await;
    let offer = command(case.bytes);
    let call = visit(
        service.port.clone(),
        service.id.clone(),
        service.execute(offer.clone()),
    );
    let (answer, ()) = tokio::join!(call, async {
        let Pending { write, ack } = service.pending().await;
        assert_eq!(write.expected, Version::new(case.expected));
        assert_eq!(write.epoch.get(), case.offered);
        assert!(ack.send(write.apply(destination.raw()).await).is_ok());
    });
    if case.auth == EpochAtWrite::Same {
        check_head(&case, &answer);
    } else {
        check_authority(&case, answer);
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
    if let CommandLookup::Recorded(saved) = lookup {
        assert_eq!(
            saved.receipt.position,
            if case.bytes == CHANGE {
                InMemoryAllPos::new(case.expected + 1)
            } else {
                None
            }
        );
    }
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

fn check_head(case: &HeadCase, result: &ResultKind) {
    match result {
        Resolution::Regressed { floor, actual } => {
            assert!(case.observed < case.expected);
            assert_eq!(*floor, Version::new(case.expected));
            assert_eq!(*actual, Version::new(case.observed));
        }
        Resolution::Conflict { expected, actual } => {
            assert!(case.observed > case.expected);
            assert_eq!(*expected, Version::new(case.expected));
            assert_eq!(*actual, Version::new(case.observed));
        }
        Resolution::Committed {
            version,
            receipt_check: Ok(()),
            ..
        } => {
            assert_eq!(case.observed, case.expected);
            let new_head = case.expected + u64::from(case.bytes == CHANGE);
            assert_eq!(*version, Version::new(new_head));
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
        kind in 0usize..=1,
    ) {
        let auth = [EpochAtWrite::Missing, EpochAtWrite::Earlier, EpochAtWrite::Same, EpochAtWrite::Later][authority];
        let head = if exact { expected } else { observed };
        let bytes = [CHANGE, NO_OP][kind];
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
            for bytes in [CHANGE, NO_OP] {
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
        let mut service = Service::new(Receipts::Record).await;
        let mirror = restored(&service, 1, 0).await;
        let definition = DurableEntity::new(service.port.clone());
        let original_offer = command(CHANGE);
        let initial = service.execute(original_offer.clone());
        let next = service.execute(offer(FIRST, 10, CHANGE));
        let duplicate = service.execute(original_offer.clone());
        let run = async move {
            let live = Live::start(definition).await;
            let wallet = live.family().entity("wallet".to_owned());
            let first = wallet.call(&live, |reply| DurableCall::new(initial, reply));
            let (first, saved) = tokio::join!(first, async {
                let Pending { write, ack } = service.pending().await;
                let stored = write.apply(service.raw.raw()).await;
                let saved = committed(&stored);
                assert_eq!(committed(&write.apply(mirror.raw()).await), saved);
                assert!(ack.send(stored).is_ok());
                saved
            });
            original(
                settle(first.expect("initial Entity command")),
                CHANGE,
                0,
                saved,
            );
            let next = wallet.call(&live, |reply| DurableCall::new(next, reply));
            let (next, ()) = tokio::join!(next, async {
                let Pending { write, ack } = service.pending().await;
                assert_eq!(write.expected, Some(Version::INITIAL));
                assert!(ack.send(write.apply(service.raw.raw()).await).is_ok());
            });
            assert!(matches!(
                settle(next.expect("second Entity command")),
                Resolution::Committed { .. }
            ));
            check_warm_point(&service, &mirror, change).await;
            let recovered = wallet
                .call(&live, |reply| {
                    DurableCall::new(DurableRequest::Recover(original_offer.clone()), reply)
                })
                .await
                .expect("warm recovery");
            original(settle(recovered), CHANGE, 0, saved);
            if matches!(change, WarmPoint::Regressed) {
                service.reads.next(ReadReply::Restored(mirror));
            }
            let duplicate = wallet
                .call(&live, |reply| DurableCall::new(duplicate, reply))
                .await
                .expect("warm duplicate");
            assert_warm_refusal(change, settle(duplicate));
            assert_eq!(service.observe.decisions(), 2);
            assert_eq!(service.counts.submits.load(Ordering::Relaxed), 2);
            assert_eq!(service.events().await.len(), 2);
            live.shut_down().await;
        };
        timeout(DEADLINE, run)
            .await
            .expect("the warm Entity completes");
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
async fn a_proven_conflict_without_a_returned_head_does_not_report_regression() {
    let mut service = Service::new(Receipts::Record).await;
    extend(service.raw.raw(), &service.stream, 0, 2).await;
    let call = Box::pin(visit(
        service.port.clone(),
        service.id.clone(),
        service.execute(command(CHANGE)),
    ));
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
        matches!(answer, Resolution::Conflict { expected, actual: None } if expected == Version::new(2))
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
    let mut service = Service::new(Receipts::Record).await;
    let definition = DurableEntity::new(service.port.clone());
    let offered = command(CHANGE);
    let initial = service.execute(offered.clone());
    let duplicate = service.execute(offered.clone());
    let run = async move {
        let live = Live::start(definition).await;
        let wallet = live.family().entity("wallet".to_owned());
        let (initial, saved) = tokio::join!(
            wallet.call(&live, |reply| DurableCall::new(initial, reply)),
            commit_next(&mut service)
        );
        original(settle(initial.expect("warm command")), CHANGE, 0, saved);
        extend(service.raw.raw(), &service.stream, 1, 2).await;
        super::super::super::CACHE_DROP_PANIC.with(|armed| armed.set(Some(1)));

        let recovered = wallet
            .call(&live, |reply| {
                DurableCall::new(DurableRequest::Recover(offered.clone()), reply)
            })
            .await
            .expect("warm Recover preserves the prior receipt");
        original(settle(recovered), CHANGE, 0, saved);
        super::super::super::CACHE_DROP_PANIC.with(|armed| assert_eq!(armed.get(), Some(1)));

        let duplicate = wallet
            .call(&live, |reply| DurableCall::new(duplicate, reply))
            .await
            .expect("the warm duplicate still answers");
        original(settle(duplicate), CHANGE, 0, saved);
        super::super::super::CACHE_DROP_PANIC.with(|armed| assert_eq!(armed.get(), None));
        assert_eq!(service.observe.decisions(), 1);
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
        live.retire().await
    };
    let family = timeout(DEADLINE, run).await.expect("native family joins");
    let shutdown = family.into_parts().shutdown;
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
        let mut service = Service::new(Receipts::Record).await;
        let mirror = restored(&service, 1, 0).await;
        let definition = DurableEntity::new(service.port.clone());
        let initial = service.execute(command(CHANGE));
        let refusable = service.execute(offer(FIRST, 10, NO_OP));
        let run = async move {
            let live = Live::start(definition).await;
            let wallet = live.family().entity("wallet".to_owned());
            let (initial, saved) = tokio::join!(
                wallet.call(&live, |reply| DurableCall::new(initial, reply)),
                commit_next(&mut service)
            );
            original(settle(initial.expect("warm command")), CHANGE, 0, saved);
            let call = wallet.call(&live, |reply| DurableCall::new(refusable, reply));
            let (answer, ()) =
                tokio::join!(call, refuse_and_arm_cache(&mut service, &mirror, refused));
            let settled = settle(answer.expect("definitive native refusal reaches the caller"));
            assert_refusal_after_cache_panic(refused, settled);
            assert_eq!(service.observe.decisions(), 2);
            assert_eq!(service.counts.submits.load(Ordering::Relaxed), 2);
            live.retire().await
        };
        let family = timeout(DEADLINE, run).await.expect("native family joins");
        let shutdown = family.into_parts().shutdown;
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
    let mut service = Service::new(Receipts::Record).await;
    let ahead = restored(&service, 1, 3).await;
    let definition = DurableEntity::new(service.port.clone());
    let initial = service.execute(command(CHANGE));
    let next = service.execute(offer(FIRST, 10, CHANGE));
    let run = async move {
        let live = Live::start(definition).await;
        let wallet = live.family().entity("wallet".to_owned());
        let (initial, saved) = tokio::join!(
            wallet.call(&live, |reply| DurableCall::new(initial, reply)),
            commit_next(&mut service)
        );
        original(settle(initial.expect("warm command")), CHANGE, 0, saved);
        extend(service.raw.raw(), &service.stream, 1, 2).await;
        service.reads.next(ReadReply::Restored(ahead));
        // The old cached state is 1. Only the newly replayed state of 2 panics.
        super::super::super::CACHE_DROP_PANIC.with(|armed| armed.set(Some(2)));
        let answer = wallet
            .call(&live, |reply| DurableCall::new(next, reply))
            .await
            .expect("typed replay regression reaches the caller");
        let settled = settle(answer);
        assert!(matches!(settled, Resolution::Regressed { floor, actual }
            if floor == Version::new(3) && actual == Version::new(2)));
        assert_eq!(service.counts.scans.load(Ordering::Relaxed), 2);
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
        live.retire().await
    };
    let family = timeout(DEADLINE, run).await.expect("native family joins");
    let shutdown = family.into_parts().shutdown;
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
    let saved = record::outcome(Accepted::NoOp(()));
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
