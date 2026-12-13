//! Driver-free hosting of `#[mnesis::aggregate]` types over any Mnesis store.
//!
//! [`App::store`](crate::App::store) attaches one event store and
//! [`App::actor`](crate::App::actor) hosts each aggregate as one serialized
//! actor per ID. [`EntityRef`] runs typed commands through the epoch-fenced
//! guarded inbox and keeps uncertain commits explicit.

use core::borrow::Borrow;
use core::convert::Infallible;

use mnesis::{Aggregate, AggregateState, EventOf};
use mnesis_store::bytes::Bytes;
use mnesis_store::{Decode, Encode};

use command::DecidedEvents;

pub use crate::application::AggregateHosting;
pub use crate::domain::durable::{
    CommandGeneration, CommandId, DeduplicationRefusal, DeduplicationStop, HorizonError,
    HostingEpoch, OrdinaryCommandId, RecordedEvidence, ReservedReminderCommand,
};
pub use crate::entity::durable::{DurablePanic, InterruptedBy};
pub use crate::ports::identity::ProtocolName;
pub use aggregate::{EntityError, EntityRef, Handled, Recorded, Uncertainty};
pub use command::record::{EncodeFailure, MalformedRecord, MatchingRecord, UnreadableRecord};
pub use command::{PrepareError, ReceiptMismatch};
pub use event_store::{
    ConfiguredStore, FromBackend, FromConfig, FromStore, IntoEventStore, StoreConfig, StoreOf,
};
pub use ledger::{
    AdvanceError, InboxViolation, IssueError, PolicyError, PolicyValueEvidence, TransferError,
};
pub use mnesis_port::{
    AssignedKeys, AuthorityError, Evidence, Namespace, RecordError, Resolution, ScopeError,
};
pub use replay::{IncompatibleEvent, Quarantine};

mod aggregate;
pub(crate) mod command;
mod event_store;
pub(crate) mod ledger;
pub(crate) mod mnesis_port;
mod replay;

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
pub struct ConfirmedAnswer<Value, Position> {
    /// Whether the command appended events, and its value.
    pub accepted: Accepted<Value>,
    /// The native receipt of the guarded commit.
    pub receipt: mnesis_store::inbox::CommandReceipt<Position>,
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
    ) -> Result<Option<DecidedEvents<EventOf<A>>>, A::Error>;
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
    ) -> Result<Option<DecidedEvents<EventOf<A>>>, A::Error> {
        A::handle(state, self.0).map(|events| events.and_then(DecidedEvents::from_events))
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

/// One ordinary command identity and its complete canonical representation.
#[derive(Clone, Debug)]
pub(crate) struct CommandOffer {
    id: OrdinaryCommandId,
    original: Bytes,
}

impl CommandOffer {
    pub(crate) const fn new(id: OrdinaryCommandId, original: Bytes) -> Self {
        Self { id, original }
    }

    pub(crate) const fn id(&self) -> OrdinaryCommandId {
        self.id
    }

    pub(crate) fn original(&self) -> &[u8] {
        &self.original
    }
}

/// The operation one call asks of a hosted aggregate.
pub(crate) enum DurableRequest<A: Aggregate> {
    /// Decide and commit one typed command.
    Execute {
        offer: CommandOffer,
        command: Box<dyn Decide<A>>,
    },
    /// Read the recorded outcome of an earlier command.
    Recover(CommandOffer),
    /// Read the current state without writing.
    Read,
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
