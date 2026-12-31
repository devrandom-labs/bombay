//! Pure durable command, hydration and job decisions (`ADR 0001` Layer 2a).

mod dedup;
mod epoch;
mod job;
mod receipt;

pub use dedup::{
    CommandGeneration, CommandId, DeduplicationFence, DeduplicationKey, DeduplicationLookup,
    DeduplicationRecord, DeduplicationRefusal, DeduplicationStop, DeduplicationVerdict,
    DeduplicationWindow, GenerationRetention, Horizon, HorizonError, OrdinaryCommandId,
    RecordedEvidence, ReservedJobCommand, ScopedDeduplicationStop, StreamScope, TransientResult,
};
pub use epoch::{
    EpochMismatch, HostingEpoch, StreamHead, StreamVersion, VersionMismatch, WriteFence,
    WriteRefusal, WriteRefusalReason,
};
pub use job::{
    AttemptEnd, Attention, ClaimToken, DiscardReason, EventOrigin, IdempotencyKey, InvalidJobRow,
    JobId, JobKeyError, JobNameError, JobOrigin, JobOutcome, JobPeriod, JobPhase, JobQueueName,
    JobRow, JobRowFields, JobSchedule, JobScheduleError, JobSettleRefusal, JobStep, JobTiming,
    JobTimings, JobTimingsError, KeyAdmission, KeyBudget, MissedTicks, Occurrence, PayloadFate,
    PersistentTimestamp, PriorAttempt, RetryPolicy, RetryPolicyError, RowFate, RowOrigin,
    ScanFloor, UniqueFate, UniqueKey, UniquePolicy,
};
pub use receipt::{CommandResult, CommitPosition, CommitReceipt, ResultRetention};
