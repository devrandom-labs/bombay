//! Driver-free durable Entity authoring and Mnesis contracts.

use core::borrow::Borrow;
use core::error::Error;
use core::num::NonZeroU8;

use mnesis::{Aggregate, EventOf, Events, Handle};
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::CommandOutcome;
use mnesis_store::{
    Decode, Encode, EventMorsel, MetadataProvider, PersistedEnvelope, SchemaVersion,
};

pub use crate::domain::durable::{
    CommandGeneration, CommandId, HostingEpoch, OrdinaryCommandId, ReservedReminderCommand,
};
pub use crate::entity::durable::{
    Answer, DurableCall, DurableDescriptor, DurableEntity, DurableProtocol, DurableTarget,
};
pub use command::record::{EncodeFailure, MalformedRecord, MatchingRecord, UnreadableRecord};
pub use command::{ConfirmedAnswer, PrepareError, ReceiptMismatch};

pub(crate) mod command;
pub(crate) mod ledger;
mod mnesis_port;
mod replay;
mod target;

pub mod placement;
pub use crate::domain::durable::schema;

impl From<SchemaVersion> for schema::SchemaVersion {
    fn from(version: SchemaVersion) -> Self {
        Self::new(core::num::NonZeroU32::new(version.get()).expect("native schema is positive"))
    }
}

impl From<schema::SchemaVersion> for SchemaVersion {
    fn from(version: schema::SchemaVersion) -> Self {
        Self::new(version.get())
    }
}
pub use crate::domain::durable::{
    DeduplicationRefusal, DeduplicationStop, HorizonError, RecordedEvidence,
};
pub use ledger::{
    AdoptionError, AdvanceError, InboxViolation, IssueError, LegacyIssuance, LegacyObservation,
    LegacyPolicy, LegacyStream, PolicyError, PolicyValueEvidence, TransferError,
};
pub use mnesis_port::{Assigned, AssignedKeys, Mnesis, Namespace, Outcome, ResultOf, ScopeError};
pub use mnesis_port::{AuthorityError, Evidence, RecordError, Resolution};

#[cfg(test)]
pub(crate) mod tests;

/// The application-owned operations used for verified event replay and command execution.
pub trait Model<const EXTRA: usize = 0>: Send + Sync + 'static {
    type Aggregate: Aggregate + Handle<Self::Command, EXTRA> + 'static;
    type Command: Send + 'static;
    type Reply: Send + 'static;
    type Codec: Encode<EventOf<Self::Aggregate>>
        + for<'event> Decode<
            EventOf<Self::Aggregate>,
            Output<'event>: Borrow<EventOf<Self::Aggregate>>,
        >;
    type Metadata: MetadataProvider<EventOf<Self::Aggregate>>;
    type VerifyError: Error + Send + Sync + 'static;
    type UpcastError: Error + Send + Sync + 'static;
    type CommandError: Error + Send + Sync + 'static;
    type ResultError: Error + Send + Sync + 'static;

    fn codec(&self) -> &Self::Codec;
    fn metadata(&self) -> &Self::Metadata;
    fn event_schema(&self, event_type: &str) -> SchemaVersion;

    /// Verify the original persisted envelope before upcasting.
    ///
    /// # Errors
    /// Returns the application's verification error if the original envelope
    /// fails its integrity or provenance checks.
    fn verify(&self, original: &PersistedEnvelope) -> Result<(), Self::VerifyError>;

    /// Transform the verified event to the schema used by the current decoder.
    ///
    /// # Errors
    /// Returns the application's upcast error if the stored type, schema, or
    /// payload cannot be transformed.
    fn upcast<'event>(
        &self,
        event: EventMorsel<'event>,
    ) -> Result<EventMorsel<'event>, Self::UpcastError>;

    /// Decode the canonical offer into the aggregate's owned command.
    ///
    /// # Errors
    /// Returns the application's command error for invalid or unsupported
    /// command bytes.
    fn decode_command(&self, original: &[u8]) -> Result<Self::Command, Self::CommandError>;
    fn reply(
        &self,
        prior: &StateOf<Self::Aggregate>,
        original: &[u8],
        events: Option<&Events<EventOf<Self::Aggregate>, EXTRA>>,
    ) -> Self::Reply;

    /// Encode the decision with the application's result schema.
    ///
    /// # Errors
    /// Returns the application's result error if the decision cannot be
    /// represented in a bounded store payload for that schema.
    fn encode_result(
        &self,
        value: &DecisionOf<Self::Aggregate, Self::Reply>,
    ) -> Result<CommandOutcome, Self::ResultError>;

    /// Decode the application's result using its recorded schema.
    ///
    /// # Errors
    /// Returns the application's result error if the schema is unsupported or
    /// the payload cannot be decoded under that schema.
    fn decode_result(
        &self,
        record: &CommandOutcome,
    ) -> Result<DecisionOf<Self::Aggregate, Self::Reply>, Self::ResultError>;
}

pub type StateOf<Family> = <Family as Aggregate>::State;
pub type DecisionOf<Family, Reply> = Decision<Reply, <Family as Aggregate>::Error>;

/// The application decision that a recorded result can encode.
pub enum Decision<Reply, Rejection> {
    Changed(Reply),
    NoOp(Reply),
    Rejected(Rejection),
}

/// One ordinary command identity and its complete canonical representation.
#[derive(Clone, Debug)]
pub struct CommandOffer {
    id: OrdinaryCommandId,
    original: Bytes,
}

impl CommandOffer {
    #[must_use]
    pub const fn new(id: OrdinaryCommandId, original: Bytes) -> Self {
        Self { id, original }
    }

    pub const fn id(&self) -> OrdinaryCommandId {
        self.id
    }

    #[must_use]
    pub fn original(&self) -> &[u8] {
        &self.original
    }
}

/// The caller's operation for the selected entity.
pub enum DurableRequest {
    Execute { offer: CommandOffer, retry: Retry },
    Recover(CommandOffer),
}

impl DurableRequest {
    /// Execute an offer with one submission attempt.
    #[must_use]
    pub const fn execute(offer: CommandOffer) -> Self {
        Self::Execute {
            offer,
            retry: Retry::Once,
        }
    }
}

/// The maximum attempts including the initial submission.
pub enum Retry {
    Once,
    OnConflict(NonZeroU8),
}

/// Whether a new outcome should be recorded for later recovery.
#[derive(Clone, Copy)]
pub enum Receipts {
    Record,
    Omit,
}

/// Where writer assignment is decided.
pub enum DurabilityMode<Authority = core::convert::Infallible> {
    Local,
    Assigned(Authority),
}

pub use replay::{IncompatibleEvent, Quarantine};
