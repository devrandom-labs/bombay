//! Pure durable command and hydration decisions (`ADR 0001` Layer 2a).

mod command;
mod dedup;
mod epoch;
mod outbox;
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
pub use outbox::{
    Authority as OutboxAuthority, Claim as OutboxClaim, Decision as OutboxDecision,
    DeliveryToken as OutboxDeliveryToken, Event as OutboxEvent, ExternalEffectContract,
    Head as OutboxHead, Intent as OutboxIntent, OutboxUpdate, PoisonDisposition, PriorPublication,
    Progress as OutboxProgress, PublicationAck, PublicationConfirmation, PublicationObservation,
    PublicationRefusal, Quarantine as OutboxQuarantine, ReconciliationObservation,
    Refusal as OutboxRefusal, Relay as OutboxRelayMachine, Route as OutboxRoute,
    Stamp as OutboxStamp, Time as OutboxTime, UncertainPublication,
};
pub use schema::{
    HydrationCompatibility, Incompatibility, InvalidSchemaChain, Quarantine, SchemaUpcaster,
    SchemaVersion, StoredRecord, Upcast,
};
