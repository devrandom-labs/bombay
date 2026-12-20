//! Thin Layer 2b contracts for credit-paced [`StreamSubscription`](crate::StreamSubscription) (`B6`).
//!
//! `src/ports/stream.rs` defines only pure value types, the [`StreamSource`]
//! trait, and typed actor commands/events (zero `tokio`, zero `zenoh`, zero
//! `mnesis`). Credit pacing and `D-RETIRE-1` retirement cancellation live in
//! `src/local/stream_port.rs`.

use core::fmt;
use core::future::Future;
use core::num::NonZeroU32;

use behavior::{Here, InterpreterRequest, Never, NoBirthProtocols, OwnedItem, ReturnsToEmitter};

/// One step yielded by a [`StreamSource`].
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StreamStep<Item, SourceError> {
    /// One delivered item (consumes one unit of actor demand credit).
    Item(Item),
    /// Historical catch-up completed and the source is now tailing live events.
    ///
    /// Control milestone only: does not consume item demand credit.
    ReachedLiveTail,
    /// The stream terminated cleanly with no further items.
    Completed,
    /// The underlying stream failed with its conserved source error.
    Failed(SourceError),
}

/// Narrow Layer 2b pull source driven under explicit demand credit (`B6`).
pub trait StreamSource: Send + 'static {
    /// Application item delivered to the actor via [`StreamEvent::Item`].
    type Item: Send + 'static;

    /// Conserved error surfaced on source failure.
    type Error: fmt::Display + Send + 'static;

    /// Pull the next step when the actor has granted positive demand credit.
    fn next_step(&mut self) -> impl Future<Output = StreamStep<Self::Item, Self::Error>> + Send;
}

/// Why a [`StreamSubscription`](crate::StreamSubscription) stream ended.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StreamEndReason {
    /// The underlying source completed cleanly.
    Completed,
    /// The owning actor explicitly cancelled the stream.
    Cancelled,
    /// The underlying source reported a fatal error.
    SourceFailed {
        /// Conserved diagnostic detail from the source error.
        message: Box<str>,
    },
}

/// Immediate local rejection returned when a [`StreamCommand`] cannot be accepted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StreamCommandRejection {
    /// A stream with the same logical `id` is already open on this actor.
    DuplicateId,
    /// No open stream matches `id`.
    UnknownId,
    /// The actor's bounded activation-task capacity is full.
    CapacityFull,
}

/// Pure actor commands interpreted by [`StreamSubscription`](crate::StreamSubscription) (`B6`).
#[derive(Debug)]
pub enum StreamCommand<Id, Source> {
    /// Open a new credit-paced stream under `id` with bounded initial item demand.
    Open {
        /// Actor-chosen logical stream identifier.
        id: Id,
        /// Concrete stream source pulled only while credit is positive.
        source: Source,
        /// Initial number of [`StreamStep::Item`] deliveries the interpreter may pull.
        initial_credit: NonZeroU32,
    },
    /// Grant additional `GenStage` demand credit to an open stream.
    GrantCredit {
        /// Logical stream identifier.
        id: Id,
        /// Additional item credits to grant (saturates at `u32::MAX`).
        items: NonZeroU32,
    },
    /// Cancel an open stream and drop its underlying source promptly.
    Cancel {
        /// Logical stream identifier.
        id: Id,
    },
}

impl<Id: Send, Source: Send> OwnedItem for StreamCommand<Id, Source> {
    type Accepted = ();
    type Rejection = StreamCommandRejection;
    type Prerequisite = Never;
}

impl<Id: Send, Source: StreamSource> InterpreterRequest for StreamCommand<Id, Source> {
    type ReturnToEmitter = ReturnsToEmitter<StreamEvent<Id, Source::Item>, Here>;
    type LogicalProtocols = NoBirthProtocols;
}

/// Events injected back into an actor's `Behavior::Event` lane by
/// [`StreamSubscription`](crate::StreamSubscription) (`B6`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StreamEvent<Id, Item> {
    /// One item pulled under actor demand credit.
    Item {
        /// Logical stream identifier.
        id: Id,
        /// Delivered item.
        item: Item,
    },
    /// Historical catch-up finished and the source is now tailing live events.
    ReachedLiveTail {
        /// Logical stream identifier.
        id: Id,
    },
    /// Stream reached a terminal state and will emit no further events.
    Ended {
        /// Logical stream identifier.
        id: Id,
        /// Exact terminal reason.
        reason: StreamEndReason,
    },
}
