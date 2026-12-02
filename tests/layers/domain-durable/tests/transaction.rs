use std::convert::Infallible;
use std::num::{NonZeroU8, NonZeroU64, NonZeroU128};

use bombay_domain_durable::{
    Attempt, CommandDecision, CommandGeneration, CommandId, CommandResult, CommitFailure,
    CommitPlan, CommitPosition, CommitReceipt, Decision, DeduplicationFence, DeduplicationKey,
    DeduplicationLookup, DeduplicationRecord, DeduplicationStop, DeduplicationVerdict,
    DeduplicationWindow, ExecuteRequest, ExecutionPolicy, HostingEpoch, Loaded, LoadedStream,
    NoOpDisposition, PendingWrite, ResultRetention, Settlement, StreamHead, StreamScope,
    StreamVersion, VersionMismatch, WriteObservation, WriteRefusal, WriteRefusalReason,
};

const GENERATION: CommandGeneration = CommandGeneration::new(NonZeroU64::MIN);
const SCOPE: StreamScope<'static> = StreamScope::new("test", "counter", b"one");
const KEY: DeduplicationKey<'static> =
    DeduplicationKey::new(SCOPE, CommandId::new(GENERATION, NonZeroU128::MIN));
const PAYLOAD: &[u8] = b"original";
const EPOCH: HostingEpoch = HostingEpoch::new(NonZeroU64::MIN);

type Answer = CommandResult<u8, u8>;
type Write = PendingWrite<(), u8, u8, u8>;
type CheckedRead = (Loaded<(), ()>, DeduplicationFence<'static>);

struct Store {
    epoch: HostingEpoch,
    version: u64,
    window: DeduplicationWindow<'static>,
    record: Option<(&'static [u8], Answer)>,
    writes: u64,
    mutations: u64,
}

enum Admission<'store> {
    Ready,
    Refused(WriteRefusal),
    Stopped(DeduplicationStop<&'store Answer>),
}

impl Store {
    fn new() -> Self {
        Self {
            epoch: EPOCH,
            version: 0,
            window: DeduplicationWindow::new(SCOPE, GENERATION, None).expect("initial horizon"),
            record: None,
            writes: 0,
            mutations: 0,
        }
    }

    fn head(&self) -> StreamHead {
        StreamHead::new(Some(self.epoch), StreamVersion::new(self.version))
    }

    fn lookup(&self) -> DeduplicationLookup<'_, &Answer> {
        match &self.record {
            None => DeduplicationLookup::Missing(KEY),
            Some((bytes, answer)) => DeduplicationLookup::Recorded(
                DeduplicationRecord::new(KEY, bytes, answer).expect("committed answer"),
            ),
        }
    }

    fn read(&self, attempt: Attempt<()>) -> Result<CheckedRead, DeduplicationStop<&Answer>> {
        let loaded = attempt
            .loaded(Ok::<_, Infallible>(LoadedStream::new(self.head(), ())))
            .expect("consistent stream head");
        let verdict = self.window.classify(&KEY, PAYLOAD, self.lookup());
        match verdict {
            DeduplicationVerdict::Fresh(fence) => Ok((loaded, fence)),
            DeduplicationVerdict::Stopped(stop) => Err(stop),
        }
    }

    fn admit(&self, write: &Write, dedup: &DeduplicationFence<'_>) -> Admission<'_> {
        let head = match write.fence().check(self.head()) {
            Err(refusal)
                if matches!(
                    refusal.reason(),
                    WriteRefusalReason::EpochFenced(_) | WriteRefusalReason::VersionRegressed(_)
                ) =>
            {
                return Admission::Refused(refusal);
            }
            checked => checked,
        };

        if let Err(stop) = dedup.check(&self.window, self.lookup()) {
            return Admission::Stopped(stop);
        }

        match head {
            Ok(()) => Admission::Ready,
            Err(refusal) => Admission::Refused(refusal),
        }
    }

    fn commit(&mut self, plan: &CommitPlan<u8, u8, u8>, bytes: &'static [u8]) -> CommitReceipt {
        self.writes += 1;
        if matches!(plan, CommitPlan::Change { .. }) {
            self.mutations += 1;
            self.version += 1;
        }

        let receipt = CommitReceipt::new(
            StreamVersion::new(self.version),
            CommitPosition::new(self.writes),
        );
        let retention = ResultRetention::Recorded(receipt);
        let answer = match *plan {
            CommitPlan::Change { reply, .. } => CommandResult::Committed { reply, receipt },
            CommitPlan::RecordNoOp(reply) => CommandResult::NoOpAccepted { reply, retention },
            CommitPlan::RecordRejection(rejection) => CommandResult::DomainRejected {
                rejection,
                retention,
            },
        };
        self.record = Some((bytes, answer));
        receipt
    }
}

fn attempt(limit: u8) -> Attempt<()> {
    let policy = ExecutionPolicy::ReplayOnConflict {
        max_attempts: NonZeroU8::new(limit).expect("positive attempt limit"),
    };
    ExecuteRequest::new((), EPOCH, policy).admit()
}

fn change() -> CommandDecision<u8, u8, u8> {
    CommandDecision::Change {
        mutation: 1,
        reply: 7,
    }
}

fn write(loaded: Loaded<(), ()>, decision: CommandDecision<u8, u8, u8>) -> Write {
    let Decision::Write(write) = loaded.decide(decision) else {
        panic!("the fixture must require a write");
    };
    write
}

fn lose_reply(original: Write) -> CommitPlan<u8, u8, u8> {
    let queued = match *original.plan() {
        CommitPlan::Change { mutation, reply } => CommitPlan::Change { mutation, reply },
        CommitPlan::RecordNoOp(reply) => CommitPlan::RecordNoOp(reply),
        CommitPlan::RecordRejection(rejection) => CommitPlan::RecordRejection(rejection),
    };
    let observation = original.settle(WriteObservation::Uncertain("reply lost"));
    assert!(matches!(
        observation,
        Settlement::Finished(Err(CommitFailure::UncertainCommit("reply lost")))
    ));
    queued
}

#[derive(Clone, Copy, Debug)]
enum RecordedCommand {
    Change,
    NoOp,
    Rejection,
}

impl RecordedCommand {
    fn decision(self) -> CommandDecision<u8, u8, u8> {
        match self {
            Self::Change => change(),
            Self::NoOp => CommandDecision::NoOp {
                reply: 11,
                disposition: NoOpDisposition::Recorded,
            },
            Self::Rejection => CommandDecision::Reject {
                rejection: 13,
                disposition: NoOpDisposition::Recorded,
            },
        }
    }

    fn answer(self, receipt: CommitReceipt) -> Answer {
        match self {
            Self::Change => CommandResult::Committed { reply: 7, receipt },
            Self::NoOp => CommandResult::NoOpAccepted {
                reply: 11,
                retention: ResultRetention::Recorded(receipt),
            },
            Self::Rejection => CommandResult::DomainRejected {
                rejection: 13,
                retention: ResultRetention::Recorded(receipt),
            },
        }
    }
}

#[test]
fn a_commit_after_an_uncertain_reply_beats_a_retry_even_at_its_last_attempt() {
    for (command, mutations) in [
        (RecordedCommand::Change, 1),
        (RecordedCommand::NoOp, 0),
        (RecordedCommand::Rejection, 0),
    ] {
        let mut store = Store::new();
        let (loaded, dedup) = store.read(attempt(1)).unwrap();
        let original = write(loaded, command.decision());
        let admission = store.admit(&original, &dedup);
        assert!(matches!(admission, Admission::Ready));
        let queued = lose_reply(original);

        let (loaded, dedup) = store.read(attempt(1)).unwrap();
        let retry = write(loaded, command.decision());
        let receipt = store.commit(&queued, PAYLOAD);

        let head = retry.fence().check(store.head());
        if mutations == 0 {
            assert_eq!(head, Ok(()));
        } else {
            let refusal = head.unwrap_err();
            assert!(matches!(refusal.reason(), WriteRefusalReason::Conflict(_)));
        }
        let admission = store.admit(&retry, &dedup);
        let Admission::Stopped(DeduplicationStop::DuplicateRecorded(answer)) = admission else {
            panic!("retry must stop with the prior answer for {command:?}");
        };
        assert_eq!(answer, &command.answer(receipt));
        assert_eq!(receipt.position(), CommitPosition::new(1));
        assert_eq!(receipt.version(), StreamVersion::new(mutations));
        assert_eq!(store.writes, 1);
        assert_eq!(store.mutations, mutations);
    }
}

#[test]
fn a_commit_time_recheck_stops_on_intervening_expiry_or_different_bytes() {
    let mut store = Store::new();
    let (loaded, dedup) = store.read(attempt(2)).unwrap();
    let pending = write(loaded, change());
    store.window = store.window.advance(GENERATION, Some(GENERATION)).unwrap();
    let admission = store.admit(&pending, &dedup);
    assert!(matches!(
        admission,
        Admission::Stopped(DeduplicationStop::RetentionExpired {
            through: GENERATION,
            recorded: None
        })
    ));
    assert_eq!(store.writes, 0);

    let mut store = Store::new();
    let (loaded, dedup) = store.read(attempt(2)).unwrap();
    let pending = write(loaded, change());
    let plan = CommitPlan::RecordNoOp(3);
    let receipt = store.commit(&plan, b"changed");
    let admission = store.admit(&pending, &dedup);
    assert!(matches!(
        admission,
        Admission::Stopped(DeduplicationStop::ConflictingPayload)
    ));
    assert_eq!(receipt.version(), StreamVersion::EMPTY);
    assert_eq!(store.writes, 1);
    assert_eq!(store.mutations, 0);
}

fn conflict(store: &mut Store) -> (Attempt<()>, VersionMismatch) {
    let (loaded, dedup) = store.read(attempt(2)).expect("initial eligible miss");
    let pending = write(loaded, change());
    store.version = 3;
    let Admission::Refused(refusal) = store.admit(&pending, &dedup) else {
        panic!("an eligible miss must report the confirmed head conflict");
    };
    let observation = pending.settle(WriteObservation::<Infallible>::Refused(refusal));
    let Settlement::Retry { attempt, conflict } = observation else {
        panic!("a confirmed conflict may retry within the limit");
    };
    (attempt, conflict)
}

#[test]
fn a_confirmed_version_conflict_without_a_record_reloads_and_reclassifies() {
    let mut store = Store::new();
    let (attempt, conflict) = conflict(&mut store);
    assert_eq!(attempt.number().get(), 2);
    assert_eq!(conflict.expected(), StreamVersion::EMPTY);
    assert_eq!(conflict.observed(), StreamVersion::new(3));

    let (loaded, dedup) = store.read(attempt).unwrap();
    let pending = write(loaded, change());
    let admission = store.admit(&pending, &dedup);
    assert!(matches!(admission, Admission::Ready));
    let receipt = store.commit(pending.plan(), PAYLOAD);
    let completed = pending.settle(WriteObservation::<Infallible>::Committed(receipt));
    let Settlement::Finished(result) = completed else {
        panic!("a confirmed write must finish");
    };
    assert_eq!(result, Ok(RecordedCommand::Change.answer(receipt)));
    assert_eq!(receipt.version(), StreamVersion::new(4));
    assert_eq!(store.writes, 1);
    assert_eq!(store.mutations, 1);
}

#[test]
fn a_conflict_retry_reads_expiry_before_it_can_decide() {
    let mut store = Store::new();
    let (attempt, _) = conflict(&mut store);
    store.window = store.window.advance(GENERATION, Some(GENERATION)).unwrap();
    let stop = store.read(attempt).unwrap_err();
    assert_eq!(
        stop,
        DeduplicationStop::RetentionExpired {
            through: GENERATION,
            recorded: None,
        },
    );
    assert_eq!(store.writes, 0);
    assert_eq!(store.mutations, 0);
    assert!(store.record.is_none());
}

#[test]
fn stale_authority_and_version_regression_keep_their_write_refusals() {
    let mut store = Store::new();
    store.version = 2;
    let (loaded, dedup) = store.read(attempt(2)).unwrap();
    let pending = write(loaded, change());
    let plan = CommitPlan::RecordNoOp(3);
    let receipt = store.commit(&plan, PAYLOAD);
    assert_eq!(receipt.version(), StreamVersion::new(2));

    store.version = 1;
    let Admission::Refused(regressed) = store.admit(&pending, &dedup) else {
        panic!("a regressed head must be reconciled");
    };
    assert!(matches!(
        regressed.reason(),
        WriteRefusalReason::VersionRegressed(_)
    ));

    store.epoch = EPOCH.checked_next().unwrap();
    let Admission::Refused(fenced) = store.admit(&pending, &dedup) else {
        panic!("the previous hosting epoch must be fenced");
    };
    assert!(matches!(
        fenced.reason(),
        WriteRefusalReason::EpochFenced(_)
    ));
}
