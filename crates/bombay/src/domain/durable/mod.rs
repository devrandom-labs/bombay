//! Pure durable command and hydration decisions (`ADR 0001` Layer 2a).

mod command;
mod dedup;
mod epoch;
mod schema;

pub use command::{
    Attempt, CommandDecision, CommandResult, CommitFailure, CommitOutcome, CommitPlan,
    CommitPosition, CommitReceipt, Decision, ExecuteRequest, ExecutionPolicy, Loaded, LoadedStream,
    NoOpDisposition, PendingWrite, RefusedLoad, ResultRetention, Settlement, StreamHead,
    StreamVersion, VersionMismatch, WriteFence, WriteObservation, WriteRefusal, WriteRefusalReason,
};
pub use dedup::{
    CommandGeneration, CommandId, DeduplicationFence, DeduplicationKey, DeduplicationLookup,
    DeduplicationRecord, DeduplicationRefusal, DeduplicationStop, DeduplicationVerdict,
    DeduplicationWindow, GenerationRetention, HorizonError, RecordedEvidence, StreamScope,
    TransientResult,
};
pub use epoch::{EpochMismatch, HostingEpoch};
pub use schema::{
    HydrationCompatibility, Incompatibility, InvalidSchemaChain, Quarantine, SchemaUpcaster,
    SchemaVersion, StoredRecord, Upcast,
};
