use std::convert::Infallible;
use std::num::{NonZeroU64, NonZeroU128};

use bombay_domain_durable::{
    CommandDecision, CommandGeneration, CommandId, CommandResult, CommitFailure, CommitPlan,
    CommitPosition, CommitReceipt, Decision as CommandPlan, DeduplicationKey, DeduplicationLookup,
    DeduplicationRecord, DeduplicationStop, DeduplicationVerdict, DeduplicationWindow,
    ExecuteRequest, ExecutionPolicy, LoadedStream, NoOpDisposition, RecordedEvidence,
    ResultRetention, Settlement, StreamHead, StreamVersion, WriteObservation,
};

use super::{
    Confirmed, DUE, DURABLE, EPOCH, HostingEpoch, Intent, NEXT_EPOCH, ORIGIN, ORIGIN_KEY, PAYLOAD,
    Progress, RECIPIENT, RecipientCommitted, RecordedRejection, Refusal, Refused, RetryAfter,
    StreamScope, TOKEN, Token, check_write, decide, publish,
};

const SECOND: Token<'static> = Token::new(ORIGIN_KEY, 1);
const ALTERED: &[u8] = b"reserve three";
const ISSUED: CommandGeneration = CommandGeneration::new(NonZeroU64::MIN.saturating_add(1));

fn command(generation: u64, discriminator: u128) -> CommandId {
    CommandId::new(
        CommandGeneration::new(NonZeroU64::new(generation).expect("issued")),
        NonZeroU128::new(discriminator).expect("positive discriminator"),
    )
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Transaction {
    Commit,
    Abort,
    LoseCommitReply,
    LoseAbortReply,
}

impl Transaction {
    pub(super) fn committed(self) -> bool {
        matches!(self, Self::Commit | Self::LoseCommitReply)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Delivery {
    recipient: StreamScope<'static>,
    token: Token<'static>,
}

#[derive(Clone, Copy)]
pub(super) struct Offer {
    delivery: Delivery,
    publisher: StreamScope<'static>,
    epoch: HostingEpoch,
    proposed: CommandId,
    bytes: &'static [u8],
    decision: Business,
}

struct ProposedDelivery(Offer);

pub(super) fn offer(token: Token<'static>) -> Offer {
    Offer {
        delivery: Delivery {
            recipient: RECIPIENT,
            token,
        },
        publisher: *token.origin().scope(),
        epoch: EPOCH,
        proposed: command(1, 1),
        bytes: PAYLOAD,
        decision: Business::Change,
    }
}

#[derive(Clone, Copy)]
enum Business {
    Change,
    NoOp,
    Reject,
    TechnicalFailure,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Defect {
    None,
    RegisterBeforeCommit,
    IgnoreEpoch,
    ResolveByProposedId,
    TimeoutMeansMissing,
    IgnorePublisher,
}

#[derive(Clone, Copy)]
enum Lookup {
    Authoritative,
    TimedOut,
}

type Answer = CommandResult<u64, u64>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Registration {
    delivery: Delivery,
    id: CommandId,
}

#[derive(Debug, PartialEq, Eq)]
struct Record {
    id: CommandId,
    bytes: &'static [u8],
    answer: Answer,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum DeliveryResult<'store> {
    Recorded(&'store Answer),
    Replayed(&'store Answer),
    Expired(Option<RecordedEvidence<&'store Answer>>),
    Conflict,
    Unknown,
    Aborted,
    EpochFenced,
    Unauthorized,
    Capacity,
    Reserved,
    MissingEligibleRecord,
    TechnicalFailure,
}

pub(super) struct Recipient {
    epoch: HostingEpoch,
    scope: StreamScope<'static>,
    window: DeduplicationWindow<'static>,
    registrations: Vec<Registration>,
    records: Vec<Record>,
    version: u64,
    executions: u64,
    capacity: usize,
    defect: Defect,
}

impl Recipient {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            epoch: EPOCH,
            scope: RECIPIENT,
            window: DeduplicationWindow::new(RECIPIENT, ISSUED, None).expect("issued window"),
            registrations: Vec::new(),
            records: Vec::new(),
            version: 0,
            executions: 0,
            capacity,
            defect: Defect::None,
        }
    }

    pub(super) fn mutations(&self) -> u64 {
        self.version
    }

    fn propose(&self, request: Offer) -> Option<ProposedDelivery> {
        if request.delivery.recipient != self.scope
            || request.publisher != *request.delivery.token.origin().scope()
            || request.epoch != self.epoch
            || self.registration(request.delivery).is_some()
            || self.occupied(request.proposed)
            || !self.eligible_id(request.proposed)
        {
            return None;
        }
        Some(ProposedDelivery(request))
    }

    fn submit(&mut self, proposal: &ProposedDelivery, tx: Transaction) -> DeliveryResult<'_> {
        self.deliver(proposal.0, tx)
    }

    pub(super) fn deliver(
        &mut self,
        request: Offer,
        transaction: Transaction,
    ) -> DeliveryResult<'_> {
        self.receive(request, Lookup::Authoritative, transaction)
    }

    fn receive(
        &mut self,
        request: Offer,
        lookup: Lookup,
        transaction: Transaction,
    ) -> DeliveryResult<'_> {
        if request.delivery.recipient != self.scope
            || (request.publisher != *request.delivery.token.origin().scope()
                && self.defect != Defect::IgnorePublisher)
        {
            return DeliveryResult::Unauthorized;
        }
        let epoch = if self.defect == Defect::IgnoreEpoch {
            request.epoch
        } else {
            self.epoch
        };
        if request.epoch.check(Some(epoch)).is_err() {
            return DeliveryResult::EpochFenced;
        }

        let known = match lookup {
            Lookup::Authoritative => self.registration(request.delivery),
            Lookup::TimedOut if self.defect == Defect::TimeoutMeansMissing => None,
            Lookup::TimedOut => return DeliveryResult::Unknown,
        };
        if let Some(known) = known {
            return self.replay(known.id, request.bytes);
        }
        if self.defect == Defect::ResolveByProposedId && self.occupied(request.proposed) {
            return self.replay(request.proposed, request.bytes);
        }
        if self.registrations.len() >= self.capacity {
            return DeliveryResult::Capacity;
        }
        let candidates = std::iter::once(request.proposed)
            .chain((1..=16).map(|discriminator| command(2, discriminator)));
        let Some(id) = candidates
            .into_iter()
            .find(|id| self.eligible_id(*id) && !self.occupied(*id))
        else {
            return DeliveryResult::Capacity;
        };
        let registration = Registration {
            delivery: request.delivery,
            id,
        };
        self.record(request, id, Some(registration), transaction)
    }

    fn registration(&self, delivery: Delivery) -> Option<&Registration> {
        self.registrations
            .iter()
            .find(|row| row.delivery == delivery)
    }

    fn occupied(&self, id: CommandId) -> bool {
        self.records.iter().any(|record| record.id == id)
            || self.registrations.iter().any(|row| row.id == id)
    }

    fn ordinary(&mut self, request: Offer, transaction: Transaction) -> DeliveryResult<'_> {
        if self
            .registrations
            .iter()
            .any(|row| row.id == request.proposed)
        {
            return DeliveryResult::Reserved;
        }
        if self
            .records
            .iter()
            .any(|record| record.id == request.proposed)
            || !self.eligible_id(request.proposed)
        {
            return self.replay(request.proposed, request.bytes);
        }
        self.record(request, request.proposed, None, transaction)
    }

    fn eligible_id(&self, id: CommandId) -> bool {
        let key = DeduplicationKey::new(self.scope, id);
        matches!(
            self.window
                .classify::<&Answer>(&key, b"", DeduplicationLookup::Missing(key)),
            DeduplicationVerdict::Fresh(_)
        )
    }

    fn replay(&self, id: CommandId, bytes: &[u8]) -> DeliveryResult<'_> {
        let key = DeduplicationKey::new(self.scope, id);
        let stored = match self.records.iter().find(|record| record.id == id) {
            Some(record) => DeduplicationLookup::Recorded(
                DeduplicationRecord::new(key, record.bytes, &record.answer)
                    .expect("durable result"),
            ),
            None => DeduplicationLookup::Missing(key),
        };
        match self.window.classify(&key, bytes, stored) {
            DeduplicationVerdict::Stopped(DeduplicationStop::DuplicateRecorded(answer)) => {
                DeliveryResult::Replayed(answer)
            }
            DeduplicationVerdict::Stopped(DeduplicationStop::ConflictingPayload) => {
                DeliveryResult::Conflict
            }
            DeduplicationVerdict::Stopped(DeduplicationStop::RetentionExpired {
                recorded, ..
            }) => DeliveryResult::Expired(recorded),
            DeduplicationVerdict::Fresh(_) => DeliveryResult::MissingEligibleRecord,
            unexpected @ DeduplicationVerdict::Stopped(_) => {
                panic!("invalid registered command: {unexpected:?}")
            }
        }
    }

    fn record(
        &mut self,
        request: Offer,
        id: CommandId,
        registration: Option<Registration>,
        tx: Transaction,
    ) -> DeliveryResult<'_> {
        if self.defect == Defect::RegisterBeforeCommit {
            self.registrations.extend(registration);
        }
        if matches!(request.decision, Business::TechnicalFailure) {
            return DeliveryResult::TechnicalFailure;
        }
        self.executions += 1;
        let command = match request.decision {
            Business::Change => CommandDecision::Change {
                mutation: (),
                reply: self.executions,
            },
            Business::NoOp => CommandDecision::NoOp {
                reply: self.executions,
                disposition: NoOpDisposition::Recorded,
            },
            Business::Reject => CommandDecision::Reject {
                rejection: self.executions,
                disposition: NoOpDisposition::Recorded,
            },
            Business::TechnicalFailure => panic!("technical failure has no command decision"),
        };
        let epoch = if self.defect == Defect::IgnoreEpoch {
            request.epoch
        } else {
            self.epoch
        };
        let head = StreamHead::new(Some(epoch), StreamVersion::new(self.version));
        let loaded = ExecuteRequest::new((), request.epoch, ExecutionPolicy::Once)
            .admit()
            .loaded(Ok::<_, Infallible>(LoadedStream::new(head, ())))
            .expect("authorized recipient epoch");
        let CommandPlan::Write(write) = loaded.decide(command) else {
            panic!("every completed delivery requires a record");
        };
        let admitted = write.fence().check(head);
        assert_eq!(admitted, Ok(()));
        if !tx.committed() {
            let observed = match tx {
                Transaction::Abort => WriteObservation::NotCommitted("aborted"),
                Transaction::LoseAbortReply => WriteObservation::Uncertain("reply lost"),
                _ => panic!("expected an abort"),
            };
            let settlement = write.settle(observed);
            return match settlement {
                Settlement::Finished(Err(CommitFailure::NotCommitted("aborted"))) => {
                    DeliveryResult::Aborted
                }
                Settlement::Finished(Err(CommitFailure::UncertainCommit("reply lost"))) => {
                    DeliveryResult::Unknown
                }
                unexpected => panic!("wrong abort settlement: {unexpected:?}"),
            };
        }
        // Store one batch after the fences. A lost reply does not change this batch.
        self.version += u64::from(matches!(write.plan(), CommitPlan::Change { .. }));
        let position = (self.records.len() + 1) as u64;
        let receipt = CommitReceipt::new(
            StreamVersion::new(self.version),
            CommitPosition::new(position),
        );
        let Settlement::Finished(Ok(answer)) =
            write.settle(WriteObservation::<Infallible>::Committed(receipt))
        else {
            panic!("confirmed store result");
        };
        if self.defect != Defect::RegisterBeforeCommit {
            self.registrations.extend(registration);
        }
        self.records.push(Record {
            id,
            bytes: request.bytes,
            answer,
        });
        match tx {
            Transaction::Commit => {
                DeliveryResult::Recorded(&self.records.last().expect("just recorded").answer)
            }
            Transaction::LoseCommitReply => DeliveryResult::Unknown,
            _ => panic!("expected a commit"),
        }
    }
}

fn recorded(result: DeliveryResult<'_>) -> &Answer {
    match result {
        DeliveryResult::Recorded(answer) | DeliveryResult::Replayed(answer) => answer,
        unexpected => panic!("expected exact recorded answer, got {unexpected:?}"),
    }
}

#[derive(Default)]
struct Origin {
    batch: Option<OriginBatch>,
}
struct OriginBatch {
    bytes: &'static [u8],
    answer: Answer,
    intents: [Intent<'static>; 2],
}
#[derive(Debug, PartialEq, Eq)]
enum OriginReply<'store> {
    Committed(&'store Answer),
    Aborted,
    Unknown,
}
impl Origin {
    fn commit(&mut self, tx: Transaction, effects: [&'static [u8]; 2]) -> OriginReply<'_> {
        if self.batch.is_none() && tx.committed() {
            let head = StreamHead::new(Some(EPOCH), StreamVersion::EMPTY);
            let loaded = ExecuteRequest::new((), EPOCH, ExecutionPolicy::Once)
                .admit()
                .loaded(Ok::<_, Infallible>(LoadedStream::new(head, ())))
                .expect("current origin");
            let CommandPlan::Write(write) = loaded.decide(CommandDecision::<_, _, u64>::Change {
                reply: 42,
                mutation: (),
            }) else {
                panic!("origin write");
            };
            let receipt = CommitReceipt::new(StreamVersion::new(1), CommitPosition::new(1));
            let Settlement::Finished(Ok(answer)) =
                write.settle(WriteObservation::<Infallible>::Committed(receipt))
            else {
                panic!("atomic origin commit");
            };
            self.batch = Some(OriginBatch {
                bytes: b"place order",
                answer,
                intents: std::array::from_fn(|ordinal| {
                    let token =
                        Token::new(ORIGIN_KEY, u32::try_from(ordinal).expect("two effects"));
                    Intent::new(token, DURABLE, effects[ordinal])
                }),
            });
        }
        match tx {
            Transaction::Commit => {
                OriginReply::Committed(&self.batch.as_ref().expect("committed batch").answer)
            }
            Transaction::Abort => OriginReply::Aborted,
            Transaction::LoseAbortReply | Transaction::LoseCommitReply => OriginReply::Unknown,
        }
    }

    fn reread(&self) -> DeduplicationVerdict<'static, &Answer> {
        let window = DeduplicationWindow::new(ORIGIN, ORIGIN_KEY.command_id().generation(), None)
            .expect("origin generation");
        let lookup = match &self.batch {
            Some(batch) => DeduplicationLookup::Recorded(
                DeduplicationRecord::new(ORIGIN_KEY, batch.bytes, &batch.answer)
                    .expect("origin record"),
            ),
            None => DeduplicationLookup::Missing(ORIGIN_KEY),
        };
        window.classify(&ORIGIN_KEY, b"place order", lookup)
    }
}

fn assert_intent(intent: &Intent<'static>, ordinal: u32, payload: &[u8]) {
    assert_eq!(intent.token(), &Token::new(ORIGIN_KEY, ordinal));
    assert_eq!(intent.token().origin(), &ORIGIN_KEY);
    assert_eq!(intent.token().ordinal(), ordinal);
    assert_eq!(intent.payload(), payload);
    assert_eq!(intent.route(), &DURABLE);
}

#[test]
fn two_origin_intents_share_the_command_commit_and_replay_its_original_bytes() {
    for tx in [
        Transaction::Commit,
        Transaction::Abort,
        Transaction::LoseCommitReply,
        Transaction::LoseAbortReply,
    ] {
        let mut origin = Origin::default();
        let expected = CommandResult::Committed {
            reply: 42,
            receipt: CommitReceipt::new(StreamVersion::new(1), CommitPosition::new(1)),
        };
        let reply = origin.commit(tx, [PAYLOAD, b"bill"]);
        assert_eq!(
            reply,
            match tx {
                Transaction::Commit => OriginReply::Committed(&expected),
                Transaction::Abort => OriginReply::Aborted,
                Transaction::LoseCommitReply | Transaction::LoseAbortReply => OriginReply::Unknown,
            }
        );
        let Some(batch) = &origin.batch else {
            assert!(!tx.committed());
            assert!(matches!(origin.reread(), DeduplicationVerdict::Fresh(_)));
            continue;
        };
        assert!(tx.committed());
        let DeduplicationVerdict::Stopped(stop) = origin.reread() else {
            panic!("committed batch must replay its result");
        };
        assert_eq!(stop, DeduplicationStop::DuplicateRecorded(&expected));
        let original = batch.intents;
        assert_intent(&original[0], 0, PAYLOAD);
        assert_intent(&original[1], 1, b"bill");
        let duplicate = origin.commit(Transaction::Commit, [b"later reserve", b"later bill"]);
        assert_eq!(duplicate, OriginReply::Committed(&expected));
        assert_eq!(
            origin.batch.as_ref().expect("retained origin").intents,
            original
        );
    }
}

#[test]
fn competing_proposals_resolve_the_exact_pair_and_other_pairs_get_distinct_ids() {
    let mut recipient = Recipient::new(2);
    let same = offer(TOKEN);
    let first = recipient.propose(offer(TOKEN)).expect("unused pair and ID");
    let duplicate = recipient.propose(same).expect("same read before commit");
    let other = recipient
        .propose(offer(SECOND))
        .expect("separate pair on the same read");
    let lost = recipient.submit(&first, Transaction::LoseCommitReply);
    assert_eq!(lost, DeliveryResult::Unknown);
    let winner = &recipient.records[0].answer;
    let expected = CommandResult::Committed {
        reply: 1,
        receipt: CommitReceipt::new(StreamVersion::new(1), CommitPosition::new(1)),
    };
    assert_eq!(winner, &expected);
    let replayed = recipient.submit(&duplicate, Transaction::Commit);
    assert_eq!(replayed, DeliveryResult::Replayed(&expected));
    let conflicting = recipient.deliver(
        Offer {
            bytes: ALTERED,
            ..same
        },
        Transaction::Commit,
    );
    assert_eq!(conflicting, DeliveryResult::Conflict);
    let other_committed = recorded(recipient.submit(&other, Transaction::Commit));
    assert_ne!(other_committed, &expected);
    assert_eq!(recipient.version, 2);
    assert_eq!(recipient.executions, 2);
    assert_ne!(recipient.registrations[0].id, recipient.registrations[1].id);
    let reserved = recipient.ordinary(same, Transaction::Commit);
    assert_eq!(reserved, DeliveryResult::Reserved);
}

#[test]
fn an_ordinary_command_and_delivery_cannot_share_an_id() {
    let mut recipient = Recipient::new(1);
    let first = offer(TOKEN);
    let other = offer(SECOND);
    let delivery = recipient
        .propose(first)
        .expect("delivery also sees free ID");
    let expected = CommandResult::Committed {
        reply: 1,
        receipt: CommitReceipt::new(StreamVersion::new(1), CommitPosition::new(1)),
    };
    let ordinary = recipient.ordinary(first, Transaction::Commit);
    assert_eq!(ordinary, DeliveryResult::Recorded(&expected));
    let delivered = recipient.submit(&delivery, Transaction::Commit);
    assert_ne!(recorded(delivered), &expected);
    assert_eq!(recipient.version, 2);
    assert_ne!(recipient.records[0].id, recipient.registrations[0].id);
    let rejected = recipient.deliver(other, Transaction::Commit);
    assert_eq!(rejected, DeliveryResult::Capacity);
    let still_replayable = recipient.deliver(first, Transaction::Commit);
    assert!(matches!(still_replayable, DeliveryResult::Replayed(_)));
}

#[test]
fn a_replacement_recipient_fences_a_prepared_delivery() {
    let mut recipient = Recipient::new(1);
    let prior = offer(TOKEN);
    let proposal = recipient.propose(prior).expect("old owner can propose");
    recipient.epoch = NEXT_EPOCH;
    let rejected = recipient.submit(&proposal, Transaction::Commit);
    assert_eq!(rejected, DeliveryResult::EpochFenced);
    assert_eq!(recipient.executions, 0);
    assert_eq!(recipient.registrations, []);
    assert_eq!(recipient.records, []);
    let accepted = recipient.deliver(
        Offer {
            epoch: NEXT_EPOCH,
            ..prior
        },
        Transaction::Commit,
    );
    assert!(matches!(accepted, DeliveryResult::Recorded(_)));
    assert_eq!(recipient.mutations(), 1);
}

#[test]
fn expiry_prevents_reexecution_even_when_the_registered_result_has_been_removed() {
    let mut recipient = Recipient::new(1);
    let old = offer(TOKEN);
    let applied = recipient.deliver(old, Transaction::Commit);
    assert!(matches!(applied, DeliveryResult::Recorded(_)));
    recipient.window = recipient
        .window
        .advance(ISSUED, Some(old.proposed.generation()))
        .expect("expire issued ID");
    let expired = recipient.deliver(old, Transaction::Commit);
    assert!(matches!(
        expired,
        DeliveryResult::Expired(Some(RecordedEvidence::Matching(_)))
    ));
    recipient.records.clear();
    let expired = recipient.deliver(old, Transaction::Commit);
    assert_eq!(expired, DeliveryResult::Expired(None));
    let full = recipient.deliver(offer(SECOND), Transaction::Commit);
    assert_eq!(full, DeliveryResult::Capacity);
    assert_eq!(recipient.registrations[0].id, old.proposed);
    assert_eq!(recipient.version, 1);
    assert_eq!(recipient.executions, 1);

    let mut recipient = Recipient::new(1);
    let applied = recipient.deliver(old, Transaction::Commit);
    assert!(matches!(applied, DeliveryResult::Recorded(_)));
    recipient.records.clear();
    let broken = recipient.deliver(old, Transaction::Commit);
    assert_eq!(broken, DeliveryResult::MissingEligibleRecord);
}

#[test]
fn no_op_and_rejection_replay_the_saved_decision_without_mutating_the_stream() {
    for business in [Business::NoOp, Business::Reject] {
        let mut recipient = Recipient::new(1);
        let request = Offer {
            decision: business,
            ..offer(TOKEN)
        };
        let lost = recipient.deliver(request, Transaction::LoseCommitReply);
        assert_eq!(lost, DeliveryResult::Unknown);
        let replay = recipient.deliver(
            Offer {
                decision: Business::Change,
                ..request
            },
            Transaction::Commit,
        );
        let receipt = CommitReceipt::new(StreamVersion::EMPTY, CommitPosition::new(1));
        let retention = ResultRetention::Recorded(receipt);
        let expected = match business {
            Business::NoOp => CommandResult::NoOpAccepted {
                reply: 1,
                retention,
            },
            Business::Reject => CommandResult::DomainRejected {
                rejection: 1,
                retention,
            },
            _ => panic!("record-only business result"),
        };
        assert_eq!(replay, DeliveryResult::Replayed(&expected));
        let observation = match recorded(replay) {
            CommandResult::NoOpAccepted {
                retention: ResultRetention::Recorded(_),
                ..
            } => Confirmed(RecipientCommitted),
            CommandResult::DomainRejected {
                retention: ResultRetention::Recorded(_),
                ..
            } => Refused {
                evidence: RecordedRejection,
                disposition: RetryAfter(DUE),
            },
            unexpected => panic!("expected an exact, durable, record-only result: {unexpected:?}"),
        };
        let head = super::restored(EPOCH, 1, Progress::Publishing(super::Clear));
        let decision = decide(DURABLE, EPOCH, &head, publish(&head, observation));
        if matches!(business, Business::NoOp) {
            let _saved = check_write(
                decision,
                &head,
                EPOCH,
                Progress::Published(RecipientCommitted),
            );
        } else {
            assert_eq!(decision, Err(Refusal::RecordedRejectionCannotRetry));
        }
        assert_eq!(recipient.version, 0);
        assert_eq!(recipient.executions, 1);
    }
}

#[test]
fn an_uncommitted_recipient_has_no_registration_or_mutation() {
    for (request, tx, outcome) in [
        (offer(TOKEN), Transaction::Abort, DeliveryResult::Aborted),
        (
            offer(TOKEN),
            Transaction::LoseAbortReply,
            DeliveryResult::Unknown,
        ),
        (
            Offer {
                decision: Business::TechnicalFailure,
                ..offer(TOKEN)
            },
            Transaction::Commit,
            DeliveryResult::TechnicalFailure,
        ),
        (
            Offer {
                epoch: NEXT_EPOCH,
                ..offer(TOKEN)
            },
            Transaction::Commit,
            DeliveryResult::EpochFenced,
        ),
        (
            Offer {
                publisher: RECIPIENT,
                ..offer(TOKEN)
            },
            Transaction::Commit,
            DeliveryResult::Unauthorized,
        ),
    ] {
        let mut recipient = Recipient::new(1);
        let refused = recipient.deliver(request, tx);
        assert_eq!(refused, outcome);
        assert_eq!(recipient.registrations, []);
        assert_eq!(recipient.records, []);
        assert_eq!(recipient.version, 0);
        let later = recipient.deliver(offer(TOKEN), Transaction::Commit);
        assert!(matches!(later, DeliveryResult::Recorded(_)));
    }
    let mut recipient = Recipient::new(1);
    let missing = recipient.receive(offer(TOKEN), Lookup::TimedOut, Transaction::Commit);
    assert_eq!(missing, DeliveryResult::Unknown);
    assert_eq!(recipient.records, []);
    assert_eq!(recipient.executions, 0);
}

#[test]
fn recipient_contract_witness_detects_the_required_transaction_defects() {
    let mut recipient = Recipient::new(2);
    recipient.defect = Defect::RegisterBeforeCommit;
    let aborted = recipient.deliver(offer(TOKEN), Transaction::Abort);
    assert_eq!(aborted, DeliveryResult::Aborted);
    let orphan = recipient.deliver(offer(TOKEN), Transaction::Commit);
    assert_eq!(orphan, DeliveryResult::MissingEligibleRecord);
    assert_eq!(recipient.registrations.len(), 1);
    assert_eq!(recipient.records, []);

    for (defect, request) in [
        (
            Defect::IgnoreEpoch,
            Offer {
                epoch: NEXT_EPOCH,
                ..offer(TOKEN)
            },
        ),
        (
            Defect::IgnorePublisher,
            Offer {
                publisher: RECIPIENT,
                ..offer(TOKEN)
            },
        ),
    ] {
        let mut recipient = Recipient::new(2);
        recipient.defect = defect;
        let applied = recipient.deliver(request, Transaction::Commit);
        assert!(matches!(applied, DeliveryResult::Recorded(_)));
        assert_eq!(recipient.mutations(), 1);
    }

    let mut recipient = Recipient::new(2);
    recipient.defect = Defect::ResolveByProposedId;
    let first = recipient.propose(offer(TOKEN)).expect("free ID");
    let second = recipient.propose(offer(SECOND)).expect("same free ID");
    let applied = recipient.submit(&first, Transaction::Commit);
    assert!(matches!(applied, DeliveryResult::Recorded(_)));
    let confused = recipient.submit(&second, Transaction::Commit);
    assert!(matches!(
        confused,
        DeliveryResult::Replayed(CommandResult::Committed { reply: 1, .. })
    ));
    assert_eq!(recipient.registrations.len(), 1);
    assert_eq!(recipient.mutations(), 1);
}

#[test]
fn treating_a_timed_out_lookup_as_a_miss_can_repeat_a_committed_delivery() {
    let mut recipient = Recipient::new(2);
    let first = recipient.deliver(offer(TOKEN), Transaction::LoseCommitReply);
    assert_eq!(first, DeliveryResult::Unknown);
    let uncertain = recipient.receive(offer(TOKEN), Lookup::TimedOut, Transaction::Commit);
    assert_eq!(uncertain, DeliveryResult::Unknown);
    assert_eq!(recipient.mutations(), 1);
    assert_eq!(recipient.registrations.len(), 1);

    recipient.defect = Defect::TimeoutMeansMissing;
    let applied = recipient.receive(offer(TOKEN), Lookup::TimedOut, Transaction::Commit);
    assert!(matches!(applied, DeliveryResult::Recorded(_)));
    assert_eq!(recipient.mutations(), 2);
    assert_eq!(
        recipient.registrations[0].delivery,
        recipient.registrations[1].delivery
    );
}
