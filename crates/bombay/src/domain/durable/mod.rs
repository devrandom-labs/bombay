//! Pure durable command and hydration decisions (`ADR 0001` Layer 2a).

mod dedup;
mod epoch;
mod outbox;
mod receipt;
mod reminder;

pub mod schema;

pub use dedup::{
    CommandGeneration, CommandId, DeduplicationFence, DeduplicationKey, DeduplicationLookup,
    DeduplicationRecord, DeduplicationRefusal, DeduplicationStop, DeduplicationVerdict,
    DeduplicationWindow, GenerationRetention, Horizon, HorizonError, OrdinaryCommandId,
    RecordedEvidence, ReservedReminderCommand, ScopedDeduplicationStop, StreamScope,
    TransientResult,
};
pub use epoch::{
    EpochMismatch, HostingEpoch, StreamHead, StreamVersion, VersionMismatch, WriteFence,
    WriteRefusal, WriteRefusalReason,
};
pub use outbox::{
    ExternalEffectContract, OutboxAuthority, OutboxClaim, OutboxDecision, OutboxDeliveryToken,
    OutboxEvent, OutboxHead, OutboxIntent, OutboxProgress, OutboxQuarantine, OutboxRefusal,
    OutboxRelayMachine, OutboxRoute, OutboxStamp, OutboxTime, OutboxUpdate, PoisonDisposition,
    PriorPublication, PublicationAck, PublicationConfirmation, PublicationObservation,
    PublicationRefusal, ReconciliationObservation, UncertainPublication,
};
pub use receipt::{CommandResult, CommitPosition, CommitReceipt, ResultRetention};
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
