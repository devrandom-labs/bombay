//! Pure durable command and hydration decisions (`ADR 0001` Layer 2a).

mod command;
mod dedup;
mod epoch;
mod outbox;
mod reminder;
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
    DeduplicationWindow, GenerationRetention, HorizonError, OrdinaryCommandId, RecordedEvidence,
    ReservedReminderCommand, ScopedDeduplicationStop, StreamScope, TransientResult,
};
pub use epoch::{EpochMismatch, HostingEpoch};
pub use outbox::{
    ExternalEffectContract, OutboxAuthority, OutboxClaim, OutboxDecision, OutboxDeliveryToken,
    OutboxEvent, OutboxHead, OutboxIntent, OutboxProgress, OutboxQuarantine, OutboxRefusal,
    OutboxRelayMachine, OutboxRoute, OutboxStamp, OutboxTime, OutboxUpdate, PoisonDisposition,
    PriorPublication, PublicationAck, PublicationConfirmation, PublicationObservation,
    PublicationRefusal, ReconciliationObservation, UncertainPublication,
};
pub use reminder::{
    CatchUpPolicy, IneligibleCommandGeneration, InvalidReminder, InvalidReminderGeneration,
    PersistentTimestamp, ReminderAuthority, ReminderClaim, ReminderClaimWrite, ReminderConsumption,
    ReminderConsumptionToken, ReminderCursor, ReminderDecision, ReminderDelivery,
    ReminderGeneration, ReminderHead, ReminderKey, ReminderLookup, ReminderMutation,
    ReminderPending, ReminderProgress, ReminderReceipt, ReminderRefusal, ReminderSchedule,
    ReminderScheduleMachine, ReminderStop, ReminderUpdate, ReplayLimitOutOfRange,
};
pub use schema::{
    HydrationCompatibility, Incompatibility, InvalidSchemaChain, Quarantine, SchemaUpcaster,
    SchemaVersion, StoredRecord, Upcast,
};
