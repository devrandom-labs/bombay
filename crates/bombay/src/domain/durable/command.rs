use std::cmp::Ordering;
use std::convert::Infallible;
use std::num::NonZeroU8;

use super::epoch::{EpochMismatch, HostingEpoch};

/// A version within one stream.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct StreamVersion(u64);

impl StreamVersion {
    pub const EMPTY: Self = Self(0);

    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// A store-issued cursor within its commit position scope.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CommitPosition(u64);

impl CommitPosition {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Authority and version observed together for one stream.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamHead {
    epoch: Option<HostingEpoch>,
    version: StreamVersion,
}

impl StreamHead {
    pub const fn new(epoch: Option<HostingEpoch>, version: StreamVersion) -> Self {
        Self { epoch, version }
    }

    #[must_use]
    pub const fn epoch(&self) -> Option<HostingEpoch> {
        self.epoch
    }

    pub const fn version(&self) -> StreamVersion {
        self.version
    }
}

/// Authority and expected version to check in the same transaction as the write.
#[must_use]
#[derive(Debug)]
pub struct WriteFence {
    epoch: HostingEpoch,
    expected: StreamVersion,
}

impl WriteFence {
    pub const fn epoch(&self) -> HostingEpoch {
        self.epoch
    }

    pub const fn expected(&self) -> StreamVersion {
        self.expected
    }

    /// Check the authoritative head for the exact stream being written.
    ///
    /// # Errors
    /// An epoch mismatch takes precedence over a version conflict or regression.
    pub fn check(&self, head: StreamHead) -> Result<(), WriteRefusal> {
        self.epoch
            .check(head.epoch)
            .map_err(|mismatch| WriteRefusal(WriteRefusalReason::EpochFenced(mismatch)))?;
        let mismatch = VersionMismatch {
            expected: self.expected,
            observed: head.version,
        };
        match head.version.cmp(&self.expected) {
            Ordering::Equal => Ok(()),
            Ordering::Greater => Err(WriteRefusal(WriteRefusalReason::Conflict(mismatch))),
            Ordering::Less => Err(WriteRefusal(WriteRefusalReason::VersionRegressed(mismatch))),
        }
    }
}

/// The expected version and the different version the store observed.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VersionMismatch {
    expected: StreamVersion,
    observed: StreamVersion,
}

impl VersionMismatch {
    pub const fn expected(&self) -> StreamVersion {
        self.expected
    }

    pub const fn observed(&self) -> StreamVersion {
        self.observed
    }
}

/// A refusal produced by checking a pending write against the authoritative head.
///
/// ```compile_fail,E0423
/// fn turn_regression_into_conflict(refusal: bombay_domain_durable::WriteRefusal) {
///     if let bombay_domain_durable::WriteRefusalReason::VersionRegressed(mismatch) = refusal.reason() {
///         let _forged = bombay_domain_durable::WriteRefusal(
///             bombay_domain_durable::WriteRefusalReason::Conflict(*mismatch),
///         );
///     }
/// }
/// ```
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub struct WriteRefusal(WriteRefusalReason);

impl WriteRefusal {
    #[must_use]
    pub const fn reason(&self) -> &WriteRefusalReason {
        &self.0
    }
}

/// The result of a failed transaction check.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum WriteRefusalReason {
    EpochFenced(EpochMismatch),
    Conflict(VersionMismatch),
    VersionRegressed(VersionMismatch),
}

/// Whether a confirmed conflict can start a new attempt.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionPolicy {
    Once,
    /// The limit counts the initial attempt.
    ReplayOnConflict {
        max_attempts: NonZeroU8,
    },
}

/// Whether to persist a no-op or rejection.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoOpDisposition {
    Transient,
    Recorded,
}

/// A command offered under one hosting epoch.
#[must_use]
#[derive(Debug)]
pub struct ExecuteRequest<Command> {
    command: Command,
    epoch: HostingEpoch,
    policy: ExecutionPolicy,
}

impl<Command> ExecuteRequest<Command> {
    pub const fn new(command: Command, epoch: HostingEpoch, policy: ExecutionPolicy) -> Self {
        Self {
            command,
            epoch,
            policy,
        }
    }

    /// Start the first attempt at the empty stream version floor.
    pub fn admit(self) -> Attempt<Command> {
        Attempt {
            request: self,
            number: NonZeroU8::MIN,
            minimum_version: StreamVersion::EMPTY,
        }
    }
}

/// One attempt awaiting a consistent store read.
#[must_use]
#[derive(Debug)]
pub struct Attempt<Command> {
    request: ExecuteRequest<Command>,
    number: NonZeroU8,
    minimum_version: StreamVersion,
}

impl<Command> Attempt<Command> {
    pub const fn epoch(&self) -> HostingEpoch {
        self.request.epoch
    }

    #[must_use]
    pub const fn number(&self) -> NonZeroU8 {
        self.number
    }

    /// Accept a snapshot only under the offered epoch and at or above the version floor.
    ///
    /// # Errors
    /// Returns the original command and the cause of a refused or failed load.
    pub fn loaded<Snapshot, StoreError>(
        self,
        observation: Result<LoadedStream<Snapshot>, StoreError>,
    ) -> Result<Loaded<Command, Snapshot>, RefusedLoad<Command, StoreError>> {
        let checked = observation
            .map_err(CommitFailure::NotCommitted)
            .and_then(|stream| {
                self.epoch()
                    .check(stream.head.epoch)
                    .map_err(CommitFailure::EpochFenced)?;
                if stream.head.version < self.minimum_version {
                    return Err(CommitFailure::VersionRegressed(VersionMismatch {
                        expected: self.minimum_version,
                        observed: stream.head.version,
                    }));
                }
                Ok(stream)
            });

        match checked {
            Ok(stream) => Ok(Loaded {
                attempt: self,
                version: stream.head.version,
                snapshot: stream.snapshot,
            }),
            Err(failure) => Err(RefusedLoad {
                command: self.request.command,
                failure,
            }),
        }
    }

    fn after_conflict<Reply, Rejection, StoreError>(
        self,
        conflict: VersionMismatch,
    ) -> Settlement<Command, Reply, Rejection, StoreError> {
        let next = match self.request.policy {
            ExecutionPolicy::Once => None,
            ExecutionPolicy::ReplayOnConflict { max_attempts } => self
                .number
                .checked_add(1)
                .filter(|next| *next <= max_attempts),
        };
        match next {
            Some(number) => Settlement::Retry {
                attempt: Self {
                    request: self.request,
                    number,
                    minimum_version: conflict.observed,
                },
                conflict,
            },
            None => Settlement::Finished(Err(CommitFailure::ConflictExhausted {
                attempts: self.number,
                conflict,
            })),
        }
    }
}

/// The command and terminal cause returned by an unsuccessful load.
#[must_use]
#[derive(Debug)]
pub struct RefusedLoad<Command, StoreError> {
    command: Command,
    failure: CommitFailure<StoreError>,
}

impl<Command, StoreError> RefusedLoad<Command, StoreError> {
    pub fn into_parts(self) -> (Command, CommitFailure<StoreError>) {
        (self.command, self.failure)
    }
}

/// The head and snapshot from one consistent read of the scoped stream.
#[must_use]
#[derive(Debug)]
pub struct LoadedStream<Snapshot> {
    head: StreamHead,
    snapshot: Snapshot,
}

impl<Snapshot> LoadedStream<Snapshot> {
    pub const fn new(head: StreamHead, snapshot: Snapshot) -> Self {
        Self { head, snapshot }
    }
}

/// A checked attempt that lends the command and its current snapshot.
#[must_use]
#[derive(Debug)]
pub struct Loaded<Command, Snapshot> {
    attempt: Attempt<Command>,
    version: StreamVersion,
    snapshot: Snapshot,
}

impl<Command, Snapshot> Loaded<Command, Snapshot> {
    pub const fn command(&self) -> &Command {
        &self.attempt.request.command
    }

    pub const fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    /// Consume the checked snapshot and produce a write plan or a transient result.
    pub fn decide<Mutation, Reply, Rejection>(
        self,
        decision: CommandDecision<Mutation, Reply, Rejection>,
    ) -> Decision<Command, Mutation, Reply, Rejection> {
        match decision {
            CommandDecision::NoOp {
                reply,
                disposition: NoOpDisposition::Transient,
            } => Decision::Finished(CommandResult::NoOpAccepted {
                reply,
                retention: ResultRetention::Transient,
            }),
            CommandDecision::Reject {
                rejection,
                disposition: NoOpDisposition::Transient,
            } => Decision::Finished(CommandResult::DomainRejected {
                rejection,
                retention: ResultRetention::Transient,
            }),
            recorded => Decision::Write(self.decide_recorded(recorded)),
        }
    }

    /// Plan a durable result for every admitted decision, including no-ops and rejections.
    pub fn decide_recorded<Mutation, Reply, Rejection>(
        self,
        decision: CommandDecision<Mutation, Reply, Rejection>,
    ) -> PendingWrite<Command, Mutation, Reply, Rejection> {
        let plan = match decision {
            CommandDecision::Change { mutation, reply } => CommitPlan::Change { mutation, reply },
            CommandDecision::NoOp { reply, .. } => CommitPlan::RecordNoOp(reply),
            CommandDecision::Reject { rejection, .. } => CommitPlan::RecordRejection(rejection),
        };
        PendingWrite {
            attempt: self.attempt,
            expected: self.version,
            plan,
        }
    }
}

/// A pure command decision against the checked snapshot.
#[must_use]
#[derive(Debug)]
pub enum CommandDecision<Mutation, Reply, Rejection> {
    Change {
        mutation: Mutation,
        reply: Reply,
    },
    NoOp {
        reply: Reply,
        disposition: NoOpDisposition,
    },
    Reject {
        rejection: Rejection,
        disposition: NoOpDisposition,
    },
}

/// A decision that either requires a write or is already final.
#[must_use]
#[derive(Debug)]
pub enum Decision<Command, Mutation, Reply, Rejection> {
    Write(PendingWrite<Command, Mutation, Reply, Rejection>),
    Finished(CommandResult<Reply, Rejection>),
}

/// The contents of one atomic submission. Record-only plans leave the stream unchanged.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum CommitPlan<Mutation, Reply, Rejection> {
    Change { mutation: Mutation, reply: Reply },
    RecordNoOp(Reply),
    RecordRejection(Rejection),
}

impl<Mutation, Reply, Rejection> CommitPlan<Mutation, Reply, Rejection> {
    fn committed(self, receipt: CommitReceipt) -> CommandResult<Reply, Rejection> {
        match self {
            Self::Change { reply, .. } => CommandResult::Committed { reply, receipt },
            Self::RecordNoOp(reply) => CommandResult::NoOpAccepted {
                reply,
                retention: ResultRetention::Recorded(receipt),
            },
            Self::RecordRejection(rejection) => CommandResult::DomainRejected {
                rejection,
                retention: ResultRetention::Recorded(receipt),
            },
        }
    }
}

/// A write ready to submit. The interpreter binds the exact stream and the
/// corresponding store completion to this value.
#[must_use]
#[derive(Debug)]
pub struct PendingWrite<Command, Mutation, Reply, Rejection> {
    attempt: Attempt<Command>,
    expected: StreamVersion,
    plan: CommitPlan<Mutation, Reply, Rejection>,
}

impl<Command, Mutation, Reply, Rejection> PendingWrite<Command, Mutation, Reply, Rejection> {
    pub const fn command(&self) -> &Command {
        &self.attempt.request.command
    }

    pub fn fence(&self) -> WriteFence {
        WriteFence {
            epoch: self.attempt.epoch(),
            expected: self.expected,
        }
    }

    pub const fn plan(&self) -> &CommitPlan<Mutation, Reply, Rejection> {
        &self.plan
    }

    /// Consume the pending write and handle its authoritative store observation.
    ///
    /// ```compile_fail,E0382
    /// fn settle_twice(write: bombay_domain_durable::PendingWrite<(), (), (), ()>) {
    ///     let _first = write.settle(bombay_domain_durable::WriteObservation::Uncertain(()));
    ///     let _second = write.settle(bombay_domain_durable::WriteObservation::Uncertain(()));
    /// }
    /// ```
    pub fn settle<StoreError>(
        self,
        observation: WriteObservation<StoreError>,
    ) -> Settlement<Command, Reply, Rejection, StoreError> {
        let failure = match observation {
            WriteObservation::Committed(receipt) => {
                return Settlement::Finished(Ok(self.plan.committed(receipt)));
            }
            WriteObservation::Refused(refusal) => match refusal.0 {
                WriteRefusalReason::Conflict(conflict) => {
                    return self.attempt.after_conflict(conflict);
                }
                WriteRefusalReason::EpochFenced(mismatch) => CommitFailure::EpochFenced(mismatch),
                WriteRefusalReason::VersionRegressed(mismatch) => {
                    CommitFailure::VersionRegressed(mismatch)
                }
            },
            WriteObservation::NotCommitted(error) => CommitFailure::NotCommitted(error),
            WriteObservation::Uncertain(error) => CommitFailure::UncertainCommit(error),
        };
        Settlement::Finished(Err(failure))
    }
}

/// A store-confirmed version and observation cursor.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommitReceipt {
    version: StreamVersion,
    position: CommitPosition,
}

impl CommitReceipt {
    pub const fn new(version: StreamVersion, position: CommitPosition) -> Self {
        Self { version, position }
    }

    pub const fn version(&self) -> StreamVersion {
        self.version
    }

    pub const fn position(&self) -> CommitPosition {
        self.position
    }
}

/// What the store or interpreter knows about this submission.
#[must_use]
#[derive(Debug)]
pub enum WriteObservation<StoreError> {
    Committed(CommitReceipt),
    Refused(WriteRefusal),
    NotCommitted(StoreError),
    Uncertain(StoreError),
}

/// The next fresh attempt or the final disposition of the command.
#[must_use]
#[derive(Debug)]
pub enum Settlement<Command, Reply, Rejection, StoreError> {
    Retry {
        attempt: Attempt<Command>,
        conflict: VersionMismatch,
    },
    Finished(Result<CommandResult<Reply, Rejection>, CommitFailure<StoreError>>),
}

/// How the command result was retained.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum ResultRetention {
    Transient,
    Recorded(CommitReceipt),
}

/// An admission report or the final outcome of an admitted command.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum CommitOutcome<Reply, Rejection, StoreError = Infallible> {
    Admitted,
    Finished(Result<CommandResult<Reply, Rejection>, CommitFailure<StoreError>>),
}

/// The business result and its durability.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum CommandResult<Reply, Rejection> {
    Committed {
        reply: Reply,
        receipt: CommitReceipt,
    },
    NoOpAccepted {
        reply: Reply,
        retention: ResultRetention,
    },
    DomainRejected {
        rejection: Rejection,
        retention: ResultRetention,
    },
}

/// A terminal technical cause. Only uncertainty leaves this write's disposition unknown.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum CommitFailure<StoreError> {
    ConflictExhausted {
        attempts: NonZeroU8,
        conflict: VersionMismatch,
    },
    EpochFenced(EpochMismatch),
    VersionRegressed(VersionMismatch),
    NotCommitted(StoreError),
    UncertainCommit(StoreError),
}
