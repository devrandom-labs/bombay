use std::future::{Future, ready};
use std::io;
use std::num::{NonZeroU64, NonZeroU128, NonZeroUsize};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::time::Duration;

use super::{ActiveAttempt, ConfirmReservation, OriginCursor, OutboxRelay};
use crate::ports::outbox::{
    ActionableOutbox, CommandGeneration, CommandId, HostingEpoch, OutboxClaimWrite, OutboxCommit,
    OutboxDispatch, OutboxPort, OutboxProgressWrite, OutboxRecord, OutboxRefusal,
    OutboxRelayConfig, OutboxSnapshot, OutboxTime, OutboxTransportPort, OwnedDeliveryToken,
    OwnedOutboxHead, OwnedOutboxIntent, OwnedOutboxRoute, OwnedOutboxStamp, OwnedStreamScope,
    PublicationAck, PublicationConfirmation, PublicationOutcome,
};

fn test_epoch(value: u64) -> HostingEpoch {
    HostingEpoch::new(NonZeroU64::new(value).expect("non-zero epoch"))
}

fn test_token(origin: &OwnedStreamScope, ordinal: u32) -> OwnedDeliveryToken {
    OwnedDeliveryToken::new(
        origin.clone(),
        CommandId::new(
            CommandGeneration::new(NonZeroU64::new(1).expect("non-zero gen")),
            NonZeroU128::new(7).expect("non-zero disc"),
        ),
        ordinal,
    )
}

struct MidBatchFenceStore {
    origin: OwnedStreamScope,
    fenced_on_claim: AtomicBool,
}

impl OutboxPort for MidBatchFenceStore {
    type Error = io::Error;

    fn load_actionable(
        &self,
        origin: &OwnedStreamScope,
        _now: OutboxTime,
        _after: Option<&OwnedDeliveryToken>,
        _limit: NonZeroUsize,
    ) -> impl Future<Output = Result<ActionableOutbox, Self::Error>> + Send {
        let token = test_token(origin, 1);
        let intent = OwnedOutboxIntent::new(
            token.clone(),
            OwnedOutboxRoute::Durable {
                recipient: OwnedStreamScope::new("prod", "ledger", b"r1".as_slice()),
                acknowledgement: PublicationAck::RecipientCommitted,
            },
            b"p".as_slice(),
        );
        let record = OutboxRecord::new(
            intent,
            OwnedOutboxHead::ready(token.clone(), test_epoch(1)),
            0,
        )
        .expect("valid ready");
        ready(Ok(ActionableOutbox::new(
            Some(test_epoch(1)),
            vec![record],
            Some(token),
        )))
    }

    fn load_record(
        &self,
        _token: &OwnedDeliveryToken,
    ) -> impl Future<Output = Result<OutboxSnapshot, Self::Error>> + Send {
        ready(Ok(OutboxSnapshot::new(Some(test_epoch(2)), None)))
    }

    fn commit_claim(
        &self,
        write: &OutboxClaimWrite,
    ) -> impl Future<Output = Result<OutboxCommit, Self::Error>> + Send {
        self.fenced_on_claim.store(true, AtomicOrdering::Release);
        match write.next_epoch().check(Some(test_epoch(2))) {
            Ok(()) => ready(Ok(OutboxCommit::Applied)),
            Err(mismatch) => ready(Ok(OutboxCommit::Refused(OutboxRefusal::EpochFenced(
                mismatch,
            )))),
        }
    }

    fn commit_progress(
        &self,
        _write: &OutboxProgressWrite,
    ) -> impl Future<Output = Result<OutboxCommit, Self::Error>> + Send {
        ready(Ok(OutboxCommit::Applied))
    }
}

struct ReadyTransport;

impl OutboxTransportPort for ReadyTransport {
    type Error = io::Error;

    fn publish(
        &self,
        _dispatch: &OutboxDispatch,
    ) -> impl Future<Output = Result<PublicationOutcome, Self::Error>> + Send {
        ready(Ok(PublicationOutcome::Confirmed(
            PublicationConfirmation::RecipientCommitted,
        )))
    }
}

#[tokio::test]
async fn mid_batch_fence_immediately_prunes_stale_epoch_state_and_keeps_newer_epoch() {
    let origin = OwnedStreamScope::new("prod", "orders", b"whitebox-fence".as_slice());
    let store = Arc::new(MidBatchFenceStore {
        origin: origin.clone(),
        fenced_on_claim: AtomicBool::new(false),
    });
    let config = OutboxRelayConfig::standard()
        .with_ack_timeout(Duration::from_secs(60))
        .expect("non-zero ack timeout");
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::new(ReadyTransport), config);

    let stale_token = test_token(&origin, 0);
    let live_token = test_token(&origin, 2);
    {
        let mut active = relay.active.lock();
        active.insert(
            stale_token.clone(),
            ActiveAttempt::AwaitingAck {
                epoch: test_epoch(1),
                revision: 1,
                deadline: OutboxTime::from_unix_millis(60_000),
                inserted_seq: 1,
            },
        );
        active.insert(
            live_token.clone(),
            ActiveAttempt::AwaitingAck {
                epoch: test_epoch(2),
                revision: 1,
                deadline: OutboxTime::from_unix_millis(60_000),
                inserted_seq: 2,
            },
        );
    }

    let report = relay
        .drain_origin(
            &store.origin,
            test_epoch(1),
            OutboxTime::from_unix_millis(100),
        )
        .await
        .expect("mid-batch fence returns report");
    assert!(store.fenced_on_claim.load(AtomicOrdering::Acquire));
    assert_eq!(report.fenced, 1);
    assert_eq!(report.fenced_by, Some(Some(test_epoch(2))));

    {
        let active = relay.active.lock();
        assert!(!active.contains_key(&stale_token));
        assert!(active.contains_key(&live_token));
    }
    {
        let cursors = relay.cursors.lock();
        assert_eq!(cursors.get(&origin), None);
    }

    // Pre-batch fence of epoch 1 also preserves an epoch 2 cursor.
    {
        let mut cursors = relay.cursors.lock();
        cursors.insert(
            origin.clone(),
            OriginCursor {
                epoch: test_epoch(2),
                token: live_token.clone(),
            },
        );
    }
    relay.clear_origin_on_fence(&origin, test_epoch(1), Some(test_epoch(2)));
    {
        let cursors = relay.cursors.lock();
        assert_eq!(
            cursors.get(&origin),
            Some(&OriginCursor {
                epoch: test_epoch(2),
                token: live_token,
            })
        );
    }
}

#[test]
fn retain_awaiting_unowned_never_overwrites_newer_epoch_or_revision() {
    let origin = OwnedStreamScope::new("prod", "orders", b"whitebox-retain".as_slice());
    let store = Arc::new(MidBatchFenceStore {
        origin: origin.clone(),
        fenced_on_claim: AtomicBool::new(false),
    });
    let relay = OutboxRelay::standard(store, Arc::new(ReadyTransport));
    let token = test_token(&origin, 0);

    // Insert live (epoch 2, rev 3) with deadline 61_000.
    relay.retain_awaiting(
        &OwnedOutboxStamp::new(token.clone(), test_epoch(2), 3),
        ConfirmReservation::Unowned,
        OutboxTime::from_unix_millis(61_000),
    );

    // Stale (epoch 1, rev 9) and stale (epoch 2, rev 2) must NOT overwrite (epoch 2, rev 3).
    relay.retain_awaiting(
        &OwnedOutboxStamp::new(token.clone(), test_epoch(1), 9),
        ConfirmReservation::Unowned,
        OutboxTime::from_unix_millis(5_000),
    );
    relay.retain_awaiting(
        &OwnedOutboxStamp::new(token.clone(), test_epoch(2), 2),
        ConfirmReservation::Unowned,
        OutboxTime::from_unix_millis(5_000),
    );
    // Equal (epoch 2, rev 3) with an earlier deadline preserves max(deadline) = 61_000.
    relay.retain_awaiting(
        &OwnedOutboxStamp::new(token.clone(), test_epoch(2), 3),
        ConfirmReservation::Unowned,
        OutboxTime::from_unix_millis(10_000),
    );
    {
        let active = relay.active.lock();
        assert!(matches!(
            active.get(&token),
            Some(ActiveAttempt::AwaitingAck {
                epoch,
                revision: 3,
                deadline,
                ..
            }) if *epoch == test_epoch(2) && *deadline == OutboxTime::from_unix_millis(61_000)
        ));
    }

    // Equal (epoch 2, rev 3) with a later deadline extends to 70_000.
    relay.retain_awaiting(
        &OwnedOutboxStamp::new(token.clone(), test_epoch(2), 3),
        ConfirmReservation::Unowned,
        OutboxTime::from_unix_millis(70_000),
    );
    {
        let active = relay.active.lock();
        assert!(matches!(
            active.get(&token),
            Some(ActiveAttempt::AwaitingAck {
                epoch,
                revision: 3,
                deadline,
                ..
            }) if *epoch == test_epoch(2) && *deadline == OutboxTime::from_unix_millis(70_000)
        ));
    }
}
