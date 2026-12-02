use std::collections::BTreeSet;
use std::num::{NonZeroU64, NonZeroU128};

use bombay_domain_durable::{CommandResult, CommitReceipt};
use proptest::collection::vec;
use proptest::prelude::*;

use super::recipient::{DeliveryResult, Recipient, Transaction, offer};
use super::{
    Authority, Clear, CommandGeneration, CommandId, Confirmed, DUE, DURABLE, Decision,
    DeduplicationKey, EPOCH, Event, Head, HostingEpoch, Intent, NOW, ORIGIN, ORIGIN_KEY, PAYLOAD,
    Progress, RecipientCommitted, Refusal, Relay, Stamp, StreamScope, TOKEN, Token,
    TransportAccepted, UncertainPublication, Unresolved, Update, claim,
};

#[derive(Clone, Copy, Debug)]
enum Action {
    Claim(Transaction),
    TakeOverDuringClaim,
    Dispatch,
    Arrive(Transaction),
    Recover(Transaction),
    Receipt(Transaction),
    TransportAck,
    Restart,
    ReplaceOwner,
}

fn transaction() -> impl Strategy<Value = Transaction> {
    prop_oneof![
        Just(Transaction::Commit),
        Just(Transaction::Abort),
        Just(Transaction::LoseCommitReply),
        Just(Transaction::LoseAbortReply),
    ]
}

fn schedule() -> impl Strategy<Value = Vec<(usize, usize, Action)>> {
    let action = prop_oneof![
        5 => transaction().prop_map(Action::Claim),
        1 => Just(Action::TakeOverDuringClaim),
        3 => Just(Action::Dispatch),
        4 => transaction().prop_map(Action::Arrive),
        4 => transaction().prop_map(Action::Recover),
        4 => transaction().prop_map(Action::Receipt),
        2 => Just(Action::TransportAck),
        1 => Just(Action::Restart),
        1 => Just(Action::ReplaceOwner),
    ];
    vec((0..3usize, 0..3usize, action), 1..160)
}

fn token(ordinal: u32) -> Token<'static> {
    Token::new(ORIGIN_KEY, ordinal)
}

struct Row {
    intent: Intent<'static>,
    head: Head<'static>,
    send: Option<Stamp<'static>>,
    in_transit: Vec<Stamp<'static>>,
    receipts: Vec<Stamp<'static>>,
}

impl Row {
    fn new(token: Token<'static>) -> Self {
        Self {
            intent: Intent::new(token, DURABLE, PAYLOAD),
            head: Head::ready(token, EPOCH),
            send: None,
            in_transit: Vec::new(),
            receipts: Vec::new(),
        }
    }

    fn decide(&self, owner: HostingEpoch, event: Event<'_>) -> Result<Decision<'static>, Refusal> {
        Relay::new(&self.intent, owner).decide(
            Authority::new(ORIGIN, Some(owner)),
            &self.head,
            event,
        )
    }

    fn persist(
        &mut self,
        owner: HostingEpoch,
        update: &Update<'static>,
        tx: Transaction,
    ) -> Result<(), Refusal> {
        update.check(Authority::new(ORIGIN, Some(owner)), &self.head)?;
        if tx.committed() {
            self.head = *update.next();
            self.send = None;
        }
        Ok(())
    }

    fn dispatch(&mut self, owner: HostingEpoch) -> Option<Stamp<'static>> {
        let proposed = self.send.take()?;
        if proposed == *self.head.stamp() && proposed.epoch() == owner {
            self.in_transit.push(proposed);
            Some(proposed)
        } else {
            None
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Milestone {
    Created,
    Claimed,
    Rescheduled,
    Acknowledged,
}

struct EntryModel {
    revision: u64,
    epoch: HostingEpoch,
    milestone: Milestone,
    reply: Option<CommitReceipt>,
    ticket: Option<u64>,
    admitted: BTreeSet<u64>,
}

impl EntryModel {
    fn claims_available(&self) -> bool {
        matches!(self.milestone, Milestone::Created | Milestone::Rescheduled)
    }

    fn new() -> Self {
        Self {
            revision: 0,
            epoch: EPOCH,
            milestone: Milestone::Created,
            reply: None,
            ticket: None,
            admitted: BTreeSet::new(),
        }
    }

    fn advance(&mut self, epoch: HostingEpoch, milestone: Milestone, tx: Transaction) {
        if tx.committed() {
            self.revision += 1;
            self.epoch = epoch;
            self.milestone = milestone;
            self.ticket = None;
        }
    }

    fn check(&self, row: &Row, index: usize) {
        let token = token(u32::try_from(index).expect("bounded index"));
        let progress = match self.milestone {
            Milestone::Created => Progress::Ready,
            Milestone::Claimed if self.revision == 1 => Progress::Publishing(Clear),
            Milestone::Claimed => Progress::Publishing(Unresolved),
            Milestone::Rescheduled => Progress::RetryAt {
                due: DUE,
                prior: Unresolved,
            },
            Milestone::Acknowledged => Progress::Published(RecipientCommitted),
        };
        assert_eq!(
            row.head,
            Head::new(Stamp::new(token, self.epoch, self.revision), progress)
        );
        assert_eq!(row.intent.token(), &token);
        assert!(std::ptr::eq(row.intent.payload(), PAYLOAD));
        assert_eq!(row.send.map(|stamp| stamp.revision()), self.ticket);
        assert_eq!(row.in_transit.len(), self.admitted.len());
    }
}

fn acquire(row: &mut Row, expected: &mut EntryModel, owner: HostingEpoch, tx: Transaction) {
    let winner = claim(row.decide(owner, NOW));
    let competitor = claim(row.decide(owner, NOW));
    let persisted = row.persist(owner, winner.update(), tx);
    assert_eq!(persisted, Ok(()));
    expected.advance(owner, Milestone::Claimed, tx);
    let check = competitor
        .update()
        .check(Authority::new(ORIGIN, Some(owner)), &row.head);
    if tx.committed() {
        assert_eq!(check, Err(Refusal::SupersededWrite));
    } else {
        assert_eq!(check, Ok(()));
    }
    if matches!(tx, Transaction::Commit) {
        row.send = Some(*row.head.stamp());
        expected.ticket = Some(expected.revision);
    }
}

fn recover(row: &mut Row, expected: &mut EntryModel, owner: HostingEpoch, tx: Transaction) {
    let event = Event::Recover {
        attempt: *row.head.stamp(),
        disposition: UncertainPublication::RetryAt(DUE),
    };
    // The former sender (including a same-epoch sender) has lost its send ticket.
    row.send = None;
    expected.ticket = None;
    let Decision::Write(update) = row.decide(owner, event).expect("stored attempt") else {
        panic!("recovery must persist a retry");
    };
    let written = row.persist(owner, &update, tx);
    assert_eq!(written, Ok(()));
    expected.advance(owner, Milestone::Rescheduled, tx);
}

fn arrive(
    row: &mut Row,
    expected: &mut EntryModel,
    recipient: &mut Recipient,
    pick: usize,
    tx: Transaction,
    expected_total: u64,
) {
    if row.in_transit.is_empty() {
        return;
    }
    let stamp = row.in_transit[pick % row.in_transit.len()];
    assert!(expected.admitted.contains(&stamp.revision()));
    let delivered = recipient.deliver(offer(*stamp.token()), tx);
    let receipt = match delivered {
        DeliveryResult::Recorded(CommandResult::Committed { receipt, .. })
        | DeliveryResult::Replayed(CommandResult::Committed { receipt, .. }) => Some(*receipt),
        DeliveryResult::Aborted | DeliveryResult::Unknown => None,
        unexpected => panic!("admitted change intent: {unexpected:?}"),
    };
    if let Some(saved) = expected.reply {
        assert_eq!(receipt, Some(saved));
    } else if tx.committed() {
        let observed = recipient.deliver(offer(*stamp.token()), Transaction::Commit);
        let DeliveryResult::Replayed(CommandResult::Committed {
            receipt: persisted, ..
        }) = observed
        else {
            panic!("authoritative reread after commit: {observed:?}");
        };
        assert_eq!(persisted.version().get(), expected_total + 1);
        expected.reply = Some(*persisted);
        assert_eq!(
            receipt,
            if matches!(tx, Transaction::Commit) {
                Some(*persisted)
            } else {
                None
            }
        );
    } else {
        assert_eq!(receipt, None);
    }
    if receipt.is_some() {
        row.receipts.push(stamp);
    }
}

fn observe(
    row: &mut Row,
    expected: &mut EntryModel,
    owner: HostingEpoch,
    stamp: Stamp<'static>,
    tx: Transaction,
) {
    let event = Event::Publication {
        attempt: stamp,
        observation: Confirmed(RecipientCommitted),
    };
    let decision = row.decide(owner, event);
    if expected.milestone != Milestone::Claimed {
        assert_eq!(
            decision,
            Err(Refusal::WrongPhase {
                progress: row.head.progress()
            })
        );
    } else if stamp.token() == row.intent.token()
        && stamp.revision() == expected.revision
        && stamp.epoch() == owner
        && expected.epoch == owner
    {
        let Decision::Write(update) = decision.expect("correlated recipient commit") else {
            panic!("correlated recipient commit must persist a checkpoint");
        };
        assert!(expected.reply.is_some());
        let written = row.persist(owner, &update, tx);
        assert_eq!(written, Ok(()));
        expected.advance(owner, Milestone::Acknowledged, tx);
    } else {
        assert_eq!(decision, Err(Refusal::StaleAttempt));
    }
}

fn simulate(steps: &[(usize, usize, Action)]) {
    let mut rows = std::array::from_fn::<_, 3, _>(|index| {
        Row::new(token(u32::try_from(index).expect("bounded index")))
    });
    let mut model = std::array::from_fn::<_, 3, _>(|_| EntryModel::new());
    let mut owner = EPOCH;
    let mut recipient = Recipient::new(rows.len());
    for &(index, pick, action) in steps {
        let expected_total = model.iter().filter(|entry| entry.reply.is_some()).count() as u64;
        let offered_receipt = rows[pick].receipts.last().copied();
        let row = &mut rows[index];
        let expected = &mut model[index];

        match action {
            Action::Claim(tx) | Action::Recover(tx) if expected.claims_available() => {
                acquire(row, expected, owner, tx);
            }
            Action::TakeOverDuringClaim if expected.claims_available() => {
                let first = claim(row.decide(owner, NOW));
                let retired = owner;
                owner = owner.checked_next().expect("bounded model");
                let current = Authority::new(ORIGIN, Some(owner));
                let stale = Relay::new(&row.intent, retired).decide(current, &row.head, NOW);
                let mismatch = retired.check(Some(owner)).expect_err("replacement owner");
                assert_eq!(stale, Err(Refusal::EpochFenced(mismatch)));
                let refused = row.persist(owner, first.update(), Transaction::Commit);
                assert!(matches!(refused, Err(Refusal::EpochFenced(_))));
            }
            Action::Dispatch => dispatch(row, expected, owner),
            Action::Arrive(tx) => arrive(row, expected, &mut recipient, pick, tx, expected_total),
            Action::Recover(tx) | Action::Claim(tx) if expected.milestone == Milestone::Claimed => {
                recover(row, expected, owner, tx);
            }
            Action::Receipt(tx) => {
                if let Some(stamp) = offered_receipt {
                    observe(row, expected, owner, stamp, tx);
                }
            }
            Action::TransportAck
                if expected.milestone == Milestone::Claimed && expected.epoch == owner =>
            {
                let report = Event::Publication {
                    attempt: *row.head.stamp(),
                    observation: Confirmed(TransportAccepted),
                };
                assert_eq!(
                    row.decide(owner, report),
                    Ok(Decision::AwaitAcknowledgement)
                );
            }
            Action::Restart => {
                for (row, expected) in rows.iter_mut().zip(&mut model) {
                    row.send = None;
                    expected.ticket = None;
                }
            }
            Action::ReplaceOwner => owner = owner.checked_next().expect("bounded model"),
            _ => {}
        }

        for (index, (row, expected)) in rows.iter().zip(&model).enumerate() {
            expected.check(row, index);
        }
        assert_eq!(
            recipient.mutations(),
            model.iter().filter(|entry| entry.reply.is_some()).count() as u64
        );
    }
}

proptest! {
    #[test]
    fn conditional_relay_schedules_agree_with_the_model(steps in schedule()) {
        simulate(&steps);
    }
}

#[test]
fn schedule_covers_crashes_before_and_after_dispatch_recipient_commit_and_checkpoint() {
    simulate(&[
        (0, 0, Action::TakeOverDuringClaim),
        (0, 0, Action::Claim(Transaction::LoseAbortReply)),
        (0, 0, Action::Claim(Transaction::LoseCommitReply)),
        (0, 0, Action::Restart),
        (0, 0, Action::Dispatch),
        (0, 0, Action::Recover(Transaction::Commit)),
        (0, 0, Action::Claim(Transaction::Commit)),
        (0, 0, Action::Dispatch),
        (0, 0, Action::Restart),
        (0, 0, Action::Arrive(Transaction::Abort)),
        (0, 0, Action::Arrive(Transaction::LoseCommitReply)),
        (0, 0, Action::Restart),
        (0, 0, Action::TransportAck),
        (0, 0, Action::ReplaceOwner),
        (0, 0, Action::Recover(Transaction::Commit)),
        (0, 0, Action::Claim(Transaction::Commit)),
        (0, 0, Action::Dispatch),
        (0, 0, Action::Arrive(Transaction::Commit)),
        (0, 0, Action::Receipt(Transaction::Commit)),
        (0, 1, Action::Arrive(Transaction::Commit)),
        (0, 0, Action::Receipt(Transaction::LoseAbortReply)),
        (0, 0, Action::Receipt(Transaction::LoseCommitReply)),
        (0, 0, Action::Restart),
        (0, 0, Action::Receipt(Transaction::Commit)),
        (1, 1, Action::Claim(Transaction::Commit)),
        (1, 1, Action::Dispatch),
        (1, 1, Action::Arrive(Transaction::Commit)),
        (1, 0, Action::Receipt(Transaction::Commit)),
        (1, 1, Action::Receipt(Transaction::Commit)),
    ]);
}

#[test]
fn delivery_identity_distinguishes_every_origin_component() {
    let identities = [
        TOKEN,
        token(1),
        Token::new(
            DeduplicationKey::new(
                StreamScope::new("other", "order", b"one"),
                ORIGIN_KEY.command_id(),
            ),
            0,
        ),
        Token::new(
            DeduplicationKey::new(
                StreamScope::new("source", "invoice", b"one"),
                ORIGIN_KEY.command_id(),
            ),
            0,
        ),
        Token::new(
            DeduplicationKey::new(
                StreamScope::new("source", "order", b"two"),
                ORIGIN_KEY.command_id(),
            ),
            0,
        ),
        Token::new(
            DeduplicationKey::new(
                ORIGIN,
                CommandId::new(
                    CommandGeneration::new(NonZeroU64::MIN.saturating_add(1)),
                    NonZeroU128::MIN,
                ),
            ),
            0,
        ),
        Token::new(
            DeduplicationKey::new(
                ORIGIN,
                CommandId::new(
                    ORIGIN_KEY.command_id().generation(),
                    NonZeroU128::MIN.saturating_add(1),
                ),
            ),
            0,
        ),
    ];
    let mut recipient = Recipient::new(identities.len());
    for (index, token) in identities.into_iter().enumerate() {
        for other in &identities[..index] {
            assert_ne!(*other, token);
        }
        let delivered = recipient.deliver(offer(token), Transaction::Commit);
        assert!(matches!(delivered, DeliveryResult::Recorded(_)));
    }
    for token in identities {
        let replayed = recipient.deliver(offer(token), Transaction::Commit);
        assert!(matches!(replayed, DeliveryResult::Replayed(_)));
    }
    assert_eq!(recipient.mutations(), identities.len() as u64);
}

fn dispatch(row: &mut Row, expected: &mut EntryModel, owner: HostingEpoch) {
    let sent = row.dispatch(owner);
    if let Some(revision) = expected.ticket.take().filter(|_| expected.epoch == owner) {
        let inserted = expected.admitted.insert(revision);
        assert!(inserted);
        assert_eq!(sent, Some(Stamp::new(*row.intent.token(), owner, revision)));
    } else {
        assert_eq!(sent, None);
    }
}
