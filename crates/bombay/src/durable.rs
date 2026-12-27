//! Driver-free hosting of `#[mnesis::aggregate]` types over any Mnesis store.
//!
//! [`App::store`](crate::App::store) attaches one event store and
//! [`App::actor`](crate::App::actor) hosts each aggregate as one serialized
//! actor per ID. [`EntityRef`] runs typed commands through the epoch-fenced
//! guarded inbox and keeps uncertain commits explicit.

use core::borrow::Borrow;
use core::convert::Infallible;
use std::sync::Arc;

use mnesis::{Aggregate, AggregateState, EventOf, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::{Decode, Encode};

use command::DecidedEvents;
use family_port::ErasedCommand;
use saga::reaction::ReactionOrigin;

pub use crate::application::{
    AggregateHosting, ConfiguredOutboxDriver, ConfiguredReminderDriver, NoOutboxDriver,
    NoReminderDriver,
};
pub use crate::domain::durable::{
    CommandGeneration, CommandId, DeduplicationRefusal, DeduplicationStop, HorizonError,
    HostingEpoch, OrdinaryCommandId, RecordedEvidence, ReservedReminderCommand,
};
pub use crate::entity::durable::{BarrierPending, DurablePanic, InterruptedBy};
pub use crate::ports::identity::ProtocolName;
use crate::ports::outbox::{OutboxDraft, OwnedDeliveryToken};
pub use crate::ports::reminder::ReminderRefusal;
use crate::ports::reminder::{OwnedReminderToken, ReminderDispatch, ReminderDraft};
pub use aggregate::{
    EntityError, EntityRef, Handled, OutboxDelivery, ReadOnly, ReadOnlyEntityRef, ReadWrite,
    Recorded, Uncertainty,
};
pub use command::record::{EncodeFailure, MalformedRecord, MatchingRecord, UnreadableRecord};
pub use command::{PrepareError, ReceiptMismatch};
pub use entities::{Entities, ReadOnlyEntities};
pub use error_cause::{RecordedPosition, SharedError};
pub use event_store::{
    ConfiguredStore, FromBackend, FromConfig, FromStore, IntoEventStore, StoreConfig, StoreOf,
};
pub use fault_escalation::StoreFaultEscalation;
pub use ledger::{
    AdvanceError, InboxViolation, IssueError, PolicyError, PolicyValueEvidence, TransferError,
};
pub use migration::{NoMigration, QuiesceError, WithMigration};
pub use mnesis_port::{
    AssignedKeys, AuthorityError, Evidence, Namespace, RecordError, Resolution, ScopeError,
};
pub use mnesis_store::table::{
    CommittedBatch, ExpectedEntry, ExpiredCursor, ExpiredPage, ExpiryTick, KeyCondition,
    MAX_TABLE_BATCH_CONDITIONS, MAX_TABLE_BATCH_MUTATIONS, MAX_TABLE_ID_LEN, MAX_TABLE_KEY_LEN,
    MAX_TABLE_SCAN_BYTES, MAX_TABLE_SCAN_LIMIT, ScanLimit, ScanLimitError, TableBatch,
    TableBatchBuildError, TableBatchBuilder, TableEntry, TableIdError, TableKey, TableKeyError,
    TableMutation, TablePage, TableRange, TableRangeError, TableRejection,
};
pub use outbox::{MnesisOutbox, MnesisOutboxError, OutboxMetadataError, OutboxStreamAddressing};
pub use projection::{
    ProjectionBackend, ProjectionCodec, ProjectionHosting, ProjectionOwner, ProjectionRef,
    ProjectionSchemaPolicy, ProjectionStatus, ProjectionStreamFilter, ProjectionView,
};
pub use projection_sink::{
    ProjectedEvent, ProjectionProgress, ProjectionSink, ProjectionSinkBackend, ProjectionSinkCodec,
    ProjectionSinkHosting, SinkCatchUpError, SinkRef,
};
pub use reminder::{
    MnesisReminders, MnesisRemindersError, ReminderMetadataError, ReminderStreamAddressing,
};
pub use replay::{BackendSnapshots, CustomSnapshots, IncompatibleEvent, NoSnapshots, Quarantine};
pub use saga::{
    DurableStoreBackend, FamilySagaRouter, IdentityCorrelator, SagaCorrelator, SagaCursorStatus,
    SagaCursorView, SagaHosting, SagaReactionArm, SagaRef, SagaRefusalSummary, SagaRouter,
};
pub use state_table::{
    ReadOnlyStateTable, StateTable, StateTableError, StateTableHosting, StateTableReadError,
    StateTableSchema,
};
pub use stream_source::MnesisStreamSource;
pub use table_projection::{
    DeclaredProjectionTables, HasDeclaredTable, ProjectionTables, SingleTable, TableChangeset,
    TableProjectionBackend, TableProjectionCodec, TableProjectionHosting, TableProjectionOwner,
    TableProjector, TableSlot0, TableSlot1, TableSlot2, TableSlot3,
};

mod aggregate;
pub(crate) mod command;
mod entities;
mod error_cause;
mod event_store;
pub(crate) mod family_port;
pub(crate) mod fault_escalation;
pub(crate) mod ledger;
pub(crate) mod migration;
mod mnesis_claim;
pub(crate) mod mnesis_port;
pub(crate) mod mnesis_types;
pub(crate) mod namespace;
pub(crate) mod outbox;
pub(crate) mod projection;
pub(crate) mod projection_sink;
pub(crate) mod reminder;
pub(crate) mod replay;
pub(crate) mod saga;
pub(crate) mod state_table;
mod stream_source;
pub(crate) mod table_projection;

pub mod placement;

#[cfg(test)]
#[path = "../tests/durable_whitebox/mod.rs"]
pub(crate) mod tests;

/// How a hosted aggregate answered one command.
///
/// `Changed` and `NoOp` carry the state the command left behind. A domain
/// rejection is returned as `Rejected` and is never written to the store.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Decision<State, Rejection> {
    /// The command's events were committed.
    Changed(State),
    /// The command was accepted without events; its receipt was committed.
    NoOp(State),
    /// The aggregate refused the command; nothing was written.
    Rejected(Rejection),
}

/// An aggregate state and the stream version it was read at, both from one turn.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VersionedState<State> {
    /// The state folded from every event through `version`.
    pub state: State,
    /// The last event folded into `state`, or `None` for a pristine stream.
    pub version: Option<Version>,
}

/// A command the store accepted, with or without events.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Accepted<Value> {
    /// The command appended events.
    Changed(Value),
    /// The command appended no events.
    NoOp(Value),
}

impl<Value> Accepted<Value> {
    pub(crate) fn into_decision<Rejection>(self) -> Decision<Value, Rejection> {
        match self {
            Self::Changed(value) => Decision::Changed(value),
            Self::NoOp(value) => Decision::NoOp(value),
        }
    }

    pub(crate) const fn kind(&self) -> Accepted<()> {
        match self {
            Self::Changed(_) => Accepted::Changed(()),
            Self::NoOp(_) => Accepted::NoOp(()),
        }
    }
}

/// A store-confirmed answer and the native receipt that proves it.
pub(crate) struct ConfirmedAnswer<Value, Position> {
    /// Whether the command appended events, and its value.
    pub(crate) accepted: Accepted<Value>,
    /// The native receipt of the guarded commit.
    pub(crate) receipt: mnesis_store::inbox::CommandReceipt<Position>,
}

/// An aggregate Bombay can host: each answer carries a clone of its state.
pub trait Hosted: Aggregate<State: Clone> + Send + Sync + 'static {
    /// Customize this aggregate's family name, namespace, directory or
    /// resident capacity before passing it to [`App::actor`](crate::App::actor).
    #[must_use]
    fn hosting(self) -> AggregateHosting<Self> {
        AggregateHosting::new(self)
    }

    /// Give this aggregate its own stable family name in the application's
    /// store so its stream keys, writer epochs and placement scopes stay
    /// isolated from every other aggregate on the same store.
    #[must_use]
    fn family(self, family: crate::domain::auth::ProtocolName) -> AggregateHosting<Self> {
        AggregateHosting::new(self).family(family)
    }

    /// Override this aggregate's full [`Namespace`] on the application's store.
    #[must_use]
    fn namespace(self, namespace: Namespace) -> AggregateHosting<Self> {
        AggregateHosting::new(self).namespace(namespace)
    }

    /// Override this aggregate's resident and concurrent-hydration capacity.
    #[must_use]
    fn capacity(self, capacity: crate::entity::EntityCapacity) -> AggregateHosting<Self> {
        AggregateHosting::new(self).capacity(capacity)
    }

    /// Override this aggregate's sharded directory configuration.
    #[must_use]
    fn directory(self, directory: crate::entity::DirectoryConfig) -> AggregateHosting<Self> {
        AggregateHosting::new(self).directory(directory)
    }
}

impl<A: Aggregate<State: Clone> + Send + Sync + 'static> Hosted for A {}

/// A codec that writes and reads back every event of aggregate `A`.
pub trait EventCodec<A: Aggregate>:
    Encode<EventOf<A>> + for<'event> Decode<EventOf<A>, Output<'event>: Borrow<EventOf<A>>>
{
}

impl<A, Codec> EventCodec<A> for Codec
where
    A: Aggregate,
    Codec: Encode<EventOf<A>> + for<'event> Decode<EventOf<A>, Output<'event>: Borrow<EventOf<A>>>,
{
}

/// One typed command, decided against the hosted aggregate's current state.
///
/// Each `Handle<Cmd, N>` implementation of an aggregate erases into this one
/// shape so the per-ID actor accepts any of them.
pub(crate) trait Decide<A: Aggregate>: Send {
    fn decide(
        self: Box<Self>,
        state: &A::State,
    ) -> Result<Option<DecidedTurn<EventOf<A>>>, DecideError<A::Error>>;
}

/// What one decided command commits: its events and the outbox intents derived from them.
pub(crate) struct DecidedTurn<Event> {
    pub(crate) events: DecidedEvents<Event>,
    pub(crate) derived_outbox: Vec<OutboxDraft>,
}

impl<Event> DecidedTurn<Event> {
    /// Events that derive no outbox intent.
    pub(crate) const fn without_outbox(events: DecidedEvents<Event>) -> Self {
        Self {
            events,
            derived_outbox: Vec::new(),
        }
    }
}

/// Why a command decided nothing.
pub(crate) enum DecideError<Rejection> {
    /// The aggregate refused the command.
    Domain(Rejection),
    /// An outbox intent derived from the decided events could not be encoded.
    IntentEncode(SharedError),
}

/// The typed command of one `Handle<Cmd, N>` implementation.
pub(crate) struct Typed<Cmd, const N: usize>(pub(crate) Cmd);

impl<A, Cmd, const N: usize> Decide<A> for Typed<Cmd, N>
where
    A: mnesis::Handle<Cmd, N>,
    Cmd: Send,
{
    fn decide(
        self: Box<Self>,
        state: &A::State,
    ) -> Result<Option<DecidedTurn<EventOf<A>>>, DecideError<A::Error>> {
        A::handle(state, self.0)
            .map(|events| {
                events
                    .and_then(DecidedEvents::from_events)
                    .map(DecidedTurn::without_outbox)
            })
            .map_err(DecideError::Domain)
    }
}

/// The state a decided change leaves behind, folded without touching the root.
pub(crate) fn folded<'event, A>(
    prior: &A::State,
    events: impl Iterator<Item = &'event EventOf<A>>,
) -> A::State
where
    A: Aggregate<State: Clone> + 'event,
{
    events.fold(prior.clone(), |state, event| {
        AggregateState::apply(state, event)
    })
}

/// Atomic event-metadata attachment carried by an ordinary durable command.
#[derive(Clone, Debug)]
pub(crate) enum CommandAttachment {
    None,
    Outbox(Arc<[OutboxDraft]>),
    Reminders(Arc<[ReminderDraft]>),
}

/// Identity of one durable command, inbound outbox delivery, claimed reminder delivery, or
/// saga reaction to one upstream event.
#[derive(Clone, Debug)]
pub(crate) enum CommandIdentity {
    Ordinary {
        id: OrdinaryCommandId,
        attachment: CommandAttachment,
    },
    OutboxDelivery(Box<OwnedDeliveryToken>),
    ReminderDelivery(Box<OwnedReminderToken>),
    SagaReaction(Box<ReactionOrigin>),
}

/// One command or delivery identity and its complete canonical representation.
#[derive(Clone, Debug)]
pub(crate) struct CommandOffer {
    identity: CommandIdentity,
    original: Bytes,
}

impl CommandOffer {
    pub(crate) const fn new(id: OrdinaryCommandId, original: Bytes) -> Self {
        Self {
            identity: CommandIdentity::Ordinary {
                id,
                attachment: CommandAttachment::None,
            },
            original,
        }
    }

    pub(crate) fn with_outbox(
        id: OrdinaryCommandId,
        payload: &[u8],
        drafts: &[OutboxDraft],
    ) -> Self {
        if drafts.is_empty() {
            return Self::new(id, Bytes::copy_from_slice(payload));
        }
        let original = Bytes::from(outbox::canonical_command_with_outbox_bytes(payload, drafts));
        Self {
            identity: CommandIdentity::Ordinary {
                id,
                attachment: CommandAttachment::Outbox(Arc::from(drafts)),
            },
            original,
        }
    }

    pub(crate) fn with_reminders(
        id: OrdinaryCommandId,
        payload: &[u8],
        drafts: &[ReminderDraft],
    ) -> Self {
        if drafts.is_empty() {
            return Self::new(id, Bytes::copy_from_slice(payload));
        }
        let original = Bytes::from(reminder::canonical_command_with_reminders_bytes(
            payload, drafts,
        ));
        Self {
            identity: CommandIdentity::Ordinary {
                id,
                attachment: CommandAttachment::Reminders(Arc::from(drafts)),
            },
            original,
        }
    }

    pub(crate) fn outbox_delivery(token: OwnedDeliveryToken, payload: &[u8]) -> Self {
        let original = Bytes::from(outbox::canonical_outbox_delivery_bytes(&token, payload));
        Self {
            identity: CommandIdentity::OutboxDelivery(Box::new(token)),
            original,
        }
    }

    pub(crate) fn reminder_delivery(token: OwnedReminderToken, original: &[u8]) -> Self {
        Self {
            identity: CommandIdentity::ReminderDelivery(Box::new(token)),
            original: Bytes::copy_from_slice(original),
        }
    }

    /// The reaction to one upstream event. Its canonical representation is the origin's
    /// fingerprint, so a replay of the same event offers the same command.
    pub(crate) fn saga_reaction(origin: ReactionOrigin) -> Self {
        let original = Bytes::copy_from_slice(origin.fingerprint());
        Self {
            identity: CommandIdentity::SagaReaction(Box::new(origin)),
            original,
        }
    }

    #[cfg(test)]
    pub(crate) fn id(&self) -> OrdinaryCommandId {
        match &self.identity {
            CommandIdentity::Ordinary { id, .. } => *id,
            CommandIdentity::OutboxDelivery(_)
            | CommandIdentity::ReminderDelivery(_)
            | CommandIdentity::SagaReaction(_) => {
                panic!("CommandOffer::id() called on a delivery offer")
            }
        }
    }

    pub(crate) const fn identity(&self) -> &CommandIdentity {
        &self.identity
    }

    pub(crate) const fn is_outbox_delivery(&self) -> bool {
        matches!(self.identity, CommandIdentity::OutboxDelivery(_))
    }

    pub(crate) const fn is_reminder_delivery(&self) -> bool {
        matches!(self.identity, CommandIdentity::ReminderDelivery(_))
    }

    pub(crate) const fn is_saga_reaction(&self) -> bool {
        matches!(self.identity, CommandIdentity::SagaReaction(_))
    }

    /// The command generation whose window retains this offer's receipt, or `None` for an
    /// offer whose receipt never expires and whose pristine stream opens its own first window.
    pub(crate) fn retention_generation(&self) -> Option<CommandGeneration> {
        match &self.identity {
            CommandIdentity::Ordinary { id, .. } => Some(id.get().generation()),
            CommandIdentity::ReminderDelivery(token) => Some(token.command_generation()),
            CommandIdentity::OutboxDelivery(_) | CommandIdentity::SagaReaction(_) => None,
        }
    }

    pub(crate) const fn has_outbox_drafts(&self) -> bool {
        matches!(
            self.identity,
            CommandIdentity::Ordinary {
                attachment: CommandAttachment::Outbox(_),
                ..
            }
        )
    }

    pub(crate) const fn has_reminder_drafts(&self) -> bool {
        matches!(
            self.identity,
            CommandIdentity::Ordinary {
                attachment: CommandAttachment::Reminders(_),
                ..
            }
        )
    }

    pub(crate) const fn has_event_metadata(&self) -> bool {
        self.has_outbox_drafts() || self.has_reminder_drafts() || self.is_saga_reaction()
    }

    pub(crate) fn original(&self) -> &[u8] {
        &self.original
    }

    pub(crate) fn delivery_payload(&self) -> &[u8] {
        debug_assert!(self.is_outbox_delivery());
        let prefix = self
            .original
            .get(..8)
            .and_then(|bytes| <[u8; 8]>::try_from(bytes).ok())
            .map(u64::from_be_bytes)
            .and_then(|len| usize::try_from(len).ok())
            .and_then(|len| 8usize.checked_add(len));
        match prefix {
            Some(offset) if offset <= self.original.len() => &self.original[offset..],
            _ => &[],
        }
    }

    pub(crate) const fn record_tag(&self) -> &'static str {
        match &self.identity {
            CommandIdentity::Ordinary {
                attachment: CommandAttachment::None,
                ..
            } => "bombay.durable.command-result",
            CommandIdentity::Ordinary {
                attachment: CommandAttachment::Outbox(_),
                ..
            } => "bombay.durable.command-with-outbox-result",
            CommandIdentity::Ordinary {
                attachment: CommandAttachment::Reminders(_),
                ..
            } => "bombay.durable.command-with-reminders-result",
            CommandIdentity::OutboxDelivery(_) => "bombay.durable.outbox-delivery-result",
            CommandIdentity::ReminderDelivery(_) => reminder::REMINDER_DELIVERY_RECORD_TAG,
            CommandIdentity::SagaReaction(_) => "bombay.durable.saga-reaction-result",
        }
    }
}

/// The operation one call asks of a hosted aggregate.
pub(crate) enum DurableRequest<A: Aggregate> {
    /// Decide and commit one typed command.
    Execute {
        offer: CommandOffer,
        command: ErasedCommand<A>,
    },
    /// Verify an active claimed reminder and commit its correlated delivery command (`REM-05`, `REM-06`).
    DeliverReminder {
        dispatch: Box<ReminderDispatch>,
        command: ErasedCommand<A>,
    },
    /// Read the recorded outcome of an earlier command.
    Recover(CommandOffer),
    /// Ensure this activation holds an active writer claim and hydrated root (`REM-03`, `REM-06`).
    Activate,
    /// Read the current state and its version without writing.
    Read,
    /// Read the current stream version without writing, and without replay when cold.
    Version,
    /// Read the currently held writer `HostingEpoch`, if active, without writing or acquiring one.
    HostingEpoch,
}

/// Whether a new outcome should be recorded for later recovery.
#[derive(Clone, Copy)]
pub(crate) enum Receipts {
    Record,
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "exercised by the omission suites")
    )]
    Omit,
}

/// Where writer assignment is decided.
pub(crate) enum DurabilityMode<Authority = Infallible> {
    Local,
    Assigned(Authority),
}
