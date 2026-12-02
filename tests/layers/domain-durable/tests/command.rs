use std::convert::Infallible;
use std::num::{NonZeroU8, NonZeroU64};
use std::ptr;
use std::sync::Arc;

use bombay_domain_durable::{
    Attempt, CommandDecision, CommandResult, CommitFailure, CommitOutcome, CommitPlan,
    CommitPosition, CommitReceipt, Decision, ExecuteRequest, ExecutionPolicy, HostingEpoch, Loaded,
    LoadedStream, NoOpDisposition, PendingWrite, RefusedLoad, ResultRetention, Settlement,
    StreamHead, StreamVersion, WriteFence, WriteObservation, WriteRefusal, WriteRefusalReason,
};
use proptest::prelude::*;

#[derive(Debug, PartialEq, Eq)]
struct Token(Box<u64>);

impl Token {
    fn new(value: u64) -> Self {
        Self(Box::new(value))
    }
}

#[derive(Debug)]
struct Snapshot(Arc<u64>);

type CommandWrite = PendingWrite<Token, u16, Token, Token>;
type CommandSettlement = Settlement<Token, Token, Token, Token>;

fn epoch(value: u64) -> HostingEpoch {
    HostingEpoch::new(NonZeroU64::new(value).expect("nonzero hosting epoch"))
}

fn replay(limit: u8) -> ExecutionPolicy {
    ExecutionPolicy::ReplayOnConflict {
        max_attempts: NonZeroU8::new(limit).expect("nonzero replay limit"),
    }
}

fn head(current: Option<HostingEpoch>, version: u64) -> StreamHead {
    StreamHead::new(current, StreamVersion::new(version))
}

#[test]
fn stream_head_exposes_the_observed_epoch_and_version_independently() {
    let recovered = head(Some(epoch(3)), 11);
    assert_eq!(recovered.epoch(), Some(epoch(3)));
    assert_eq!(recovered.version(), StreamVersion::new(11));

    let empty_authority = head(None, 7);
    assert_eq!(empty_authority.epoch(), None);
    assert_eq!(empty_authority.version(), StreamVersion::new(7));
}

fn change(attempt: Attempt<Token>, version: u64, command_address: *const u64) -> CommandWrite {
    let current = attempt.epoch();
    let snapshot = Arc::new(version);
    let lifetime = Arc::downgrade(&snapshot);
    let loaded = attempt
        .loaded(Ok::<_, Infallible>(LoadedStream::new(
            head(Some(current), version),
            Snapshot(snapshot),
        )))
        .expect("consistent load");
    assert_eq!(ptr::from_ref(loaded.command().0.as_ref()), command_address);
    assert_eq!(*loaded.snapshot().0, version);
    let reply = Token::new(*loaded.snapshot().0);
    let decision = loaded.decide(CommandDecision::Change {
        mutation: 71,
        reply,
    });
    assert_eq!(lifetime.strong_count(), 0, "snapshot must drop at decision");
    let Decision::Write(write) = decision else {
        panic!("a change must require a write");
    };
    let fence = write.fence();
    assert_eq!(fence.epoch(), current);
    assert_eq!(fence.expected().get(), version);
    write
}

fn first_change(policy: ExecutionPolicy, version: u64) -> CommandWrite {
    let command = Token::new(19);
    let address = ptr::from_ref(command.0.as_ref());
    let attempt = ExecuteRequest::new(command, epoch(3), policy).admit();
    change(attempt, version, address)
}

fn finished(
    settlement: CommandSettlement,
) -> Result<CommandResult<Token, Token>, CommitFailure<Token>> {
    let Settlement::Finished(result) = settlement else {
        panic!("expected a terminal result");
    };
    result
}

#[test]
fn admission_and_first_commit_are_distinct_reports() {
    let report: CommitOutcome<Token, Token> = CommitOutcome::Admitted;
    assert!(matches!(report, CommitOutcome::Admitted));
    let write = first_change(ExecutionPolicy::Once, 0);
    assert_eq!(
        write.plan(),
        &CommitPlan::Change {
            mutation: 71,
            reply: Token::new(0),
        }
    );
    let accepted = write.fence().check(head(Some(epoch(3)), 0));
    assert_eq!(accepted, Ok(()));
    let receipt = CommitReceipt::new(StreamVersion::new(4), CommitPosition::new(23));
    let completion = write.settle(WriteObservation::Committed(receipt));
    let result = finished(completion).expect("committed change");
    let CommandResult::Committed {
        reply,
        receipt: returned,
    } = result
    else {
        panic!("a confirmed change must report its own receipt");
    };
    assert_eq!(reply, Token::new(0));
    assert_eq!(returned.version().get(), 4);
    assert_eq!(returned.position().get(), 23);
    assert_eq!(returned, receipt);
    let report: CommitOutcome<Token, Token> =
        CommitOutcome::Finished(Ok(CommandResult::Committed {
            reply,
            receipt: returned,
        }));
    assert!(matches!(
        report,
        CommitOutcome::Finished(Ok(CommandResult::Committed { .. }))
    ));
}

#[test]
fn successor_stops_at_the_last_epoch() {
    assert_eq!(epoch(1).get().get(), 1);
    let last = epoch(u64::MAX - 1).checked_next().expect("last epoch");
    assert_eq!(last.get().get(), u64::MAX);
    let exhausted = last.checked_next();
    assert_eq!(exhausted, None);
}

#[test]
fn load_requires_the_exact_authority_and_returns_the_command_on_refusal() {
    let offered = epoch(3);
    for current in [None, Some(epoch(2)), Some(offered), Some(epoch(4))] {
        let command = Token::new(91);
        let command_address = ptr::from_ref(command.0.as_ref());
        let attempt = ExecuteRequest::new(command, offered, replay(2)).admit();
        let snapshot = Arc::new(50);
        let lifetime = Arc::downgrade(&snapshot);
        let loaded = attempt.loaded(Ok::<_, Infallible>(LoadedStream::new(
            head(current, 50),
            Snapshot(snapshot),
        )));
        if current == Some(offered) {
            let loaded = loaded.expect("issued epoch");
            assert_eq!(*loaded.snapshot().0, 50);
        } else {
            let refusal = loaded.expect_err("different or missing epoch");
            let (returned, failure) = refusal.into_parts();
            assert_eq!(ptr::from_ref(returned.0.as_ref()), command_address);
            let CommitFailure::EpochFenced(mismatch) = failure else {
                panic!("load must report loss of authority");
            };
            assert_eq!(mismatch.offered(), offered);
            assert_eq!(mismatch.current(), current);
            assert_eq!(lifetime.strong_count(), 0);
        }
    }
}

#[test]
fn cutover_fences_pending_writes_and_preserves_confirmed_commits() {
    let old = epoch(3);
    let current = epoch(4);
    let older_write = first_change(replay(2), 42);
    let pre_cutover = older_write.fence().check(head(Some(old), 42));
    assert_eq!(pre_cutover, Ok(()));
    let after_cutover = older_write.fence().check(head(Some(current), 43));
    let fenced = after_cutover.expect_err("old epoch lost authority");
    let receipt = CommitReceipt::new(StreamVersion::new(43), CommitPosition::new(91));
    let confirmed = older_write.settle(WriteObservation::Committed(receipt));
    let result = finished(confirmed);
    assert_eq!(
        result,
        Ok(CommandResult::Committed {
            reply: Token::new(42),
            receipt,
        })
    );

    let pending_at_cutover = first_change(replay(2), 42);
    let refused = pending_at_cutover.fence().check(head(Some(current), 43));
    let refused = refused.expect_err("no old-epoch write after cutover");
    assert_eq!(refused, fenced);
    let completion = pending_at_cutover.settle(WriteObservation::Refused(refused));
    let failure = finished(completion).expect_err("fenced write");
    let CommitFailure::EpochFenced(mismatch) = failure else {
        panic!("the refusal must remain fenced");
    };
    assert_eq!(mismatch.offered(), old);
    assert_eq!(mismatch.current(), Some(current));
}

#[derive(Clone, Copy, Debug)]
enum Disposition {
    NoOp,
    Rejection,
}

fn outcome(
    disposition: Disposition,
    result: Token,
    retention: ResultRetention,
) -> CommandResult<Token, Token> {
    match disposition {
        Disposition::NoOp => CommandResult::NoOpAccepted {
            reply: result,
            retention,
        },
        Disposition::Rejection => CommandResult::DomainRejected {
            rejection: result,
            retention,
        },
    }
}

fn decide_disposition(
    attempt: Attempt<Token>,
    version: u64,
    disposition: Disposition,
    retention: NoOpDisposition,
    result: Token,
) -> Decision<Token, u16, Token, Token> {
    let offered = attempt.epoch();
    let snapshot = Arc::new(version);
    let lifetime = Arc::downgrade(&snapshot);
    let loaded = attempt
        .loaded(Ok::<_, Infallible>(LoadedStream::new(
            head(Some(offered), version),
            Snapshot(snapshot),
        )))
        .expect("consistent snapshot");
    assert_eq!(*loaded.snapshot().0, version);
    let decision = match disposition {
        Disposition::NoOp => CommandDecision::NoOp {
            reply: result,
            disposition: retention,
        },
        Disposition::Rejection => CommandDecision::Reject {
            rejection: result,
            disposition: retention,
        },
    };
    let decision = loaded.decide(decision);
    assert_eq!(lifetime.strong_count(), 0);
    decision
}

#[test]
fn transient_results_finish_without_a_write() {
    for disposition in [Disposition::NoOp, Disposition::Rejection] {
        let attempt = ExecuteRequest::new(Token::new(12), epoch(9), ExecutionPolicy::Once).admit();
        let decision = decide_disposition(
            attempt,
            18,
            disposition,
            NoOpDisposition::Transient,
            Token::new(73),
        );
        let Decision::Finished(result) = decision else {
            panic!("a transient result must finish without submission");
        };
        assert_eq!(
            result,
            outcome(disposition, Token::new(73), ResultRetention::Transient)
        );
    }
}

#[test]
fn recorded_results_require_confirmation_and_preserve_failures() {
    let receipt = CommitReceipt::new(StreamVersion::new(18), CommitPosition::new(44));
    for disposition in [Disposition::NoOp, Disposition::Rejection] {
        for observation in [
            WriteObservation::Committed(receipt),
            WriteObservation::NotCommitted(Token::new(39)),
            WriteObservation::Uncertain(Token::new(92)),
        ] {
            let expected = match &observation {
                WriteObservation::Committed(_) => Ok(outcome(
                    disposition,
                    Token::new(73),
                    ResultRetention::Recorded(receipt),
                )),
                WriteObservation::NotCommitted(_) => {
                    Err(CommitFailure::NotCommitted(Token::new(39)))
                }
                WriteObservation::Uncertain(_) => {
                    Err(CommitFailure::UncertainCommit(Token::new(92)))
                }
                WriteObservation::Refused(reason) => {
                    panic!("unexpected refusal fixture: {reason:?}")
                }
            };

            let result = Token::new(73);
            let address = ptr::from_ref(result.0.as_ref());
            let attempt = ExecuteRequest::new(Token::new(12), epoch(9), replay(2)).admit();
            let decision =
                decide_disposition(attempt, 18, disposition, NoOpDisposition::Recorded, result);
            let Decision::Write(write) = decision else {
                panic!("record-only results require submission");
            };
            let offered = match (disposition, write.plan()) {
                (Disposition::NoOp, CommitPlan::RecordNoOp(reply)) => reply,
                (Disposition::Rejection, CommitPlan::RecordRejection(rejection)) => rejection,
                (_, other) => panic!("wrong record-only plan: {other:?}"),
            };
            assert_eq!(ptr::from_ref(offered.0.as_ref()), address);
            let fence = write.fence();
            assert_eq!(fence.epoch(), epoch(9));
            assert_eq!(fence.expected(), receipt.version());
            let settlement = write.settle(observation);
            let result = finished(settlement);
            assert_eq!(result, expected);
            match result {
                Ok(
                    CommandResult::NoOpAccepted { reply, retention }
                    | CommandResult::DomainRejected {
                        rejection: reply,
                        retention,
                    },
                ) => {
                    assert_eq!(ptr::from_ref(reply.0.as_ref()), address);
                    let ResultRetention::Recorded(returned) = retention else {
                        panic!("the confirmed result must be recorded");
                    };
                    assert_eq!(returned.version().get(), 18);
                    assert_eq!(returned.position().get(), 44);
                }
                Ok(other) => panic!("wrong recorded outcome: {other:?}"),
                Err(_) => {}
            }
        }
    }
}

#[test]
fn refused_record_only_writes_follow_the_same_fence_and_replay_rules() {
    let offered = epoch(9);
    for disposition in [Disposition::NoOp, Disposition::Rejection] {
        for current in [offered, epoch(10)] {
            let attempt = ExecuteRequest::new(Token::new(97), offered, replay(2)).admit();
            let decision = decide_disposition(
                attempt,
                18,
                disposition,
                NoOpDisposition::Recorded,
                Token::new(73),
            );
            let Decision::Write(write) = decision else {
                panic!("a record-only result requires a write");
            };
            let refusal = write
                .fence()
                .check(head(Some(current), 21))
                .expect_err("record was refused");
            let settlement: CommandSettlement = write.settle(WriteObservation::Refused(refusal));
            if current == offered {
                let Settlement::Retry {
                    attempt: retry,
                    conflict,
                } = settlement
                else {
                    panic!("a current-epoch conflict permits a fresh attempt");
                };
                assert_eq!(retry.number().get(), 2);
                assert_eq!(retry.epoch(), offered);
                assert_eq!(conflict.expected().get(), 18);
                assert_eq!(conflict.observed().get(), 21);
            } else {
                let failure = finished(settlement).expect_err("loss of authority is terminal");
                let CommitFailure::EpochFenced(mismatch) = failure else {
                    panic!("lost authority fences record-only writes");
                };
                assert_eq!(mismatch.offered(), offered);
                assert_eq!(mismatch.current(), Some(current));
            }
        }
    }
}

#[test]
fn durable_contracts_follow_their_payloads_thread_traits() {
    fn check<T: Send + Sync + Unpin>() {}
    check::<ExecuteRequest<Token>>();
    check::<Attempt<Token>>();
    check::<LoadedStream<Snapshot>>();
    check::<Loaded<Token, Snapshot>>();
    check::<RefusedLoad<Token, Token>>();
    check::<CommandWrite>();
    check::<CommandSettlement>();
    check::<WriteFence>();
    check::<WriteRefusal>();
    check::<WriteObservation<Token>>();
    check::<CommitOutcome<Token, Token, Token>>();
}

#[derive(Clone, Copy, Debug)]
enum End {
    Commit,
    Transient,
    ReadFailed,
    ReloadBehind,
    ReloadFenced,
    WriteBehind,
    WriteFenced,
    Uncertain,
    NotCommitted,
    Exhausted,
}

struct Versions {
    first: u64,
    conflict_advance: u64,
    reload_advance: u64,
}

impl Versions {
    fn loaded(&self, preceding_conflicts: u64) -> u64 {
        self.first + preceding_conflicts * (self.conflict_advance + self.reload_advance)
    }
}

fn check_timeline(policy: ExecutionPolicy, conflicts: u8, versions: &Versions, end: End) {
    let offered = epoch(3);
    let command = Token::new(257);
    let command_address = ptr::from_ref(command.0.as_ref());
    let mut attempt = ExecuteRequest::new(command, offered, policy).admit();
    let initial_number = attempt.number();
    assert_eq!(initial_number.get(), 1);
    for turn in 0..u64::from(conflicts) {
        let version = versions.loaded(turn);
        let competing_version = version + versions.conflict_advance;
        let write = change(attempt, version, command_address);
        let refusal = write
            .fence()
            .check(head(Some(offered), competing_version))
            .expect_err("competing write advanced the stream");
        let completion: CommandSettlement = write.settle(WriteObservation::Refused(refusal));
        let Settlement::Retry {
            attempt: next,
            conflict,
        } = completion
        else {
            panic!("conflict {turn} still has room under the limit");
        };
        assert_eq!(conflict.expected().get(), version);
        assert_eq!(conflict.observed().get(), competing_version);
        assert_eq!(u64::from(next.number().get()), turn + 2);
        assert_eq!(next.epoch(), offered);
        attempt = next;
    }

    let version = versions.loaded(u64::from(conflicts));
    match end {
        End::ReadFailed | End::ReloadBehind | End::ReloadFenced => {
            let last_conflict = version - versions.reload_advance;
            check_refused_reload(attempt, last_conflict, command_address, end);
        }
        End::Transient => {
            let snapshot = Arc::new(version);
            let lifetime = Arc::downgrade(&snapshot);
            let loaded = attempt
                .loaded(Ok::<_, Infallible>(LoadedStream::new(
                    head(Some(offered), version),
                    Snapshot(snapshot),
                )))
                .expect("reloaded through the confirmed version");
            assert_eq!(ptr::from_ref(loaded.command().0.as_ref()), command_address);
            let reply = Token::new(*loaded.snapshot().0);
            let decision = loaded.decide::<u16, _, Token>(CommandDecision::NoOp {
                reply,
                disposition: NoOpDisposition::Transient,
            });
            assert_eq!(lifetime.strong_count(), 0);
            let Decision::Finished(result) = decision else {
                panic!("new snapshot can make a retry transient");
            };
            assert_eq!(
                result,
                CommandResult::NoOpAccepted {
                    reply: Token::new(version),
                    retention: ResultRetention::Transient
                }
            );
        }
        _ => check_final_write(attempt, version, command_address, end),
    }
}

fn check_refused_reload(
    attempt: Attempt<Token>,
    last_conflict: u64,
    command_address: *const u64,
    end: End,
) {
    let offered = attempt.epoch();
    let cause = Token::new(89);
    let cause_address = ptr::from_ref(cause.0.as_ref());
    let stale_version = last_conflict - 1;
    let snapshot = Arc::new(stale_version);
    let lifetime = Arc::downgrade(&snapshot);
    let observation = match end {
        End::ReadFailed => Err(cause),
        End::ReloadBehind => Ok(LoadedStream::new(
            head(Some(offered), stale_version),
            Snapshot(snapshot),
        )),
        End::ReloadFenced => Ok(LoadedStream::new(
            head(Some(epoch(4)), stale_version),
            Snapshot(snapshot),
        )),
        _ => panic!("unexpected load ending {end:?}"),
    };
    let refusal = attempt
        .loaded(observation)
        .expect_err("terminal load failure");
    let (returned, failure) = refusal.into_parts();
    assert_eq!(ptr::from_ref(returned.0.as_ref()), command_address);
    match (end, failure) {
        (End::ReadFailed, CommitFailure::NotCommitted(cause)) => {
            assert_eq!(ptr::from_ref(cause.0.as_ref()), cause_address);
            assert_eq!(cause, Token::new(89));
        }
        (End::ReloadBehind, CommitFailure::VersionRegressed(mismatch)) => {
            assert_eq!(mismatch.expected().get(), last_conflict);
            assert_eq!(mismatch.observed().get(), stale_version);
            assert_eq!(lifetime.strong_count(), 0);
        }
        (End::ReloadFenced, CommitFailure::EpochFenced(mismatch)) => {
            assert_eq!(mismatch.offered(), offered);
            assert_eq!(mismatch.current(), Some(epoch(4)));
            assert_eq!(lifetime.strong_count(), 0);
        }
        (_, other) => panic!("incorrect load failure for {end:?}: {other:?}"),
    }
}

fn check_final_write(attempt: Attempt<Token>, version: u64, command_address: *const u64, end: End) {
    let number = attempt.number();
    let current = attempt.epoch();
    let write = change(attempt, version, command_address);
    let receipt = CommitReceipt::new(
        StreamVersion::new(version + 11),
        CommitPosition::new(version + 1000),
    );
    let observation = match end {
        End::Commit => WriteObservation::Committed(receipt),
        End::Uncertain => WriteObservation::Uncertain(Token::new(82)),
        End::NotCommitted => WriteObservation::NotCommitted(Token::new(46)),
        End::WriteBehind | End::WriteFenced | End::Exhausted => {
            let authoritative_head = match end {
                End::WriteBehind => head(Some(current), version - 1),
                End::WriteFenced => head(Some(epoch(4)), version + 1),
                End::Exhausted => head(Some(current), version + 1),
                _ => panic!("unexpected transaction refusal fixture {end:?}"),
            };
            let refusal = write
                .fence()
                .check(authoritative_head)
                .expect_err("write refused");
            WriteObservation::Refused(refusal)
        }
        _ => panic!("unexpected write ending {end:?}"),
    };
    let completion = write.settle(observation);
    let result = finished(completion);
    match (end, result) {
        (
            End::Commit,
            Ok(CommandResult::Committed {
                reply,
                receipt: returned,
            }),
        ) => {
            assert_eq!(reply, Token::new(version));
            assert_eq!(returned, receipt);
        }
        (End::Uncertain, Err(CommitFailure::UncertainCommit(cause))) => {
            assert_eq!(cause, Token::new(82));
        }
        (End::NotCommitted, Err(CommitFailure::NotCommitted(cause))) => {
            assert_eq!(cause, Token::new(46));
        }
        (End::WriteBehind, Err(CommitFailure::VersionRegressed(mismatch))) => {
            assert_eq!(mismatch.expected().get(), version);
            assert_eq!(mismatch.observed().get(), version - 1);
        }
        (End::WriteFenced, Err(CommitFailure::EpochFenced(mismatch))) => {
            assert_eq!(mismatch.offered(), current);
            assert_eq!(mismatch.current(), Some(epoch(4)));
        }
        (End::Exhausted, Err(CommitFailure::ConflictExhausted { attempts, conflict })) => {
            assert_eq!(attempts, number);
            assert_eq!(conflict.expected().get(), version);
            assert_eq!(conflict.observed().get(), version + 1);
        }
        (_, other) => panic!("incorrect write result for {end:?}: {other:?}"),
    }
}

#[test]
fn replay_budget_counts_initial_attempt_and_never_wraps() {
    let versions = Versions {
        first: 13,
        conflict_advance: 1,
        reload_advance: 1,
    };
    check_timeline(ExecutionPolicy::Once, 0, &versions, End::Exhausted);
    for limit in [1, 2, u8::MAX] {
        check_timeline(replay(limit), limit - 1, &versions, End::Exhausted);
    }
}

#[test]
fn fresh_load_uses_the_conflict_floor_and_can_change_the_decision() {
    let versions = Versions {
        first: 13,
        conflict_advance: 7,
        reload_advance: 0,
    };
    for end in [
        End::Commit,
        End::Transient,
        End::ReloadBehind,
        End::ReloadFenced,
        End::ReadFailed,
    ] {
        check_timeline(replay(2), 1, &versions, end);
    }
}

#[test]
fn write_failures_end_the_execution_with_budget_left() {
    let versions = Versions {
        first: 13,
        conflict_advance: 1,
        reload_advance: 0,
    };
    for prior_conflicts in [0, 1] {
        for end in [
            End::WriteBehind,
            End::WriteFenced,
            End::Uncertain,
            End::NotCommitted,
        ] {
            check_timeline(replay(3), prior_conflicts, &versions, end);
        }
    }
}

fn timeline() -> impl Strategy<Value = (u8, u8, End)> {
    (2u8..=u8::MAX).prop_flat_map(|limit| {
        let after_conflict = prop_oneof![
            Just(End::Commit),
            Just(End::Transient),
            Just(End::ReadFailed),
            Just(End::ReloadBehind),
            Just(End::ReloadFenced),
            Just(End::WriteBehind),
            Just(End::WriteFenced),
            Just(End::Uncertain),
            Just(End::NotCommitted),
        ];
        prop_oneof![
            (Just(limit), 1..limit, after_conflict),
            Just((limit, limit - 1, End::Exhausted)),
        ]
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn replay_matches_the_version_timeline(
        (limit, conflicts, end) in timeline(),
        first in 0u64..1_000_000,
        conflict_advance in 1u64..16,
        reload_advance in 0u64..16,
    ) {
        let versions = Versions { first, conflict_advance, reload_advance };
        check_timeline(replay(limit), conflicts, &versions, end);
    }

    #[test]
    fn transaction_check_matches_authoritative_head(
        offered in 2u64..u64::MAX,
        authority in 0u8..=3,
        expected in any::<u64>(),
        candidate in any::<u64>(),
        version in 0u8..=1,
    ) {
        let matched = epoch(offered);
        let current = [None, Some(epoch(offered - 1)), Some(matched), Some(epoch(offered + 1))]
            [usize::from(authority)];
        let observed = [expected, candidate][usize::from(version)];
        let command = Token::new(257);
        let address = ptr::from_ref(command.0.as_ref());
        let attempt = ExecuteRequest::new(command, matched, ExecutionPolicy::Once).admit();
        let write = change(attempt, expected, address);
        let checked = write.fence().check(head(current, observed));
        let distance = i128::from(observed) - i128::from(expected);
        match (authority, distance) {
            (2, 0) => prop_assert_eq!(checked, Ok(())),
            (2, _) => {
                let refusal = checked.expect_err("different version");
                let (mismatch, direction) = match refusal.reason() {
                    WriteRefusalReason::Conflict(mismatch) => (mismatch, 1),
                    WriteRefusalReason::VersionRegressed(mismatch) => (mismatch, -1),
                    other @ WriteRefusalReason::EpochFenced(_) => {
                        panic!("unexpected refusal: {other:?}");
                    }
                };
                prop_assert_eq!(i128::from(direction), distance.signum());
                prop_assert_eq!(mismatch.expected().get(), expected);
                prop_assert_eq!(mismatch.observed().get(), observed);
            }
            _ => {
                let refusal = checked.expect_err("nonmatching authority");
                let WriteRefusalReason::EpochFenced(mismatch) = refusal.reason() else {
                    panic!("epoch must take priority");
                };
                prop_assert_eq!(mismatch.offered(), matched);
                prop_assert_eq!(mismatch.current(), current);
            }
        }
    }
}
