//! Prepare a durable command and retain its state update until storage confirms it.

use mnesis::{Aggregate, AggregateRoot, DomainEvent, EventOf, Events, KernelError, Version};
use mnesis_store::envelope::EnvelopeError;
use mnesis_store::inbox::{CommandOutcome, CommandReceipt};
use mnesis_store::{
    Encode, Payload, PendingBatch, PendingEnvelope, SchemaVersion, pending_envelope,
};

use super::error_cause::SharedError;
use super::family_port::ErasedCommand;
use super::{Accepted, CommandOffer, ConfirmedAnswer, Receipts, folded};

pub(crate) mod record;

#[cfg(test)]
#[path = "../../tests/durable_whitebox/command.rs"]
mod tests;

/// Why a decided command could not be prepared for the guarded inbox.
#[derive(Debug, thiserror::Error)]
pub enum PrepareError {
    #[error("aggregate command preparation failed")]
    Kernel(#[source] KernelError),
    #[error("unable to encode the domain event")]
    Event(#[source] SharedError),
    #[error("unable to prepare the event envelope")]
    Envelope(#[source] EnvelopeError),
    #[error("unable to encode the command for the node that serves the Entity")]
    Forward(#[source] SharedError),
    #[error("unable to prepare the command record")]
    Record(#[source] record::EncodeFailure),
    #[error("the state of the aggregate is not loaded")]
    Unloaded,
}

/// The nonempty events of one decided change.
pub(crate) struct DecidedEvents<Event> {
    pub(crate) first: Event,
    pub(crate) rest: Vec<Event>,
}

impl<Event: DomainEvent> DecidedEvents<Event> {
    /// Split mnesis's nonempty event batch; `None` only for an empty iterator.
    pub(crate) fn from_events<const N: usize>(events: Events<Event, N>) -> Option<Self> {
        let mut events = events.into_iter();
        let first = events.next()?;
        Some(Self {
            first,
            rest: events.collect(),
        })
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &Event> {
        core::iter::once(&self.first).chain(&self.rest)
    }
}

struct EventBatch<Event> {
    events: DecidedEvents<Event>,
    first: PendingEnvelope,
    rest: Vec<PendingEnvelope>,
    version: Version,
}

/// The aggregate's answer: a write to submit, or a rejection that writes nothing.
pub(super) type Preparation<'attempt, A> = Result<Prepared<'attempt, A>, <A as Aggregate>::Error>;

pub(super) struct Prepared<'attempt, A: Aggregate> {
    root: &'attempt mut AggregateRoot<A>,
    offer: &'attempt CommandOffer,
    accepted: Accepted<A::State>,
    change: Option<EventBatch<EventOf<A>>>,
    result: Option<CommandOutcome>,
}

/// Retain the losing decision without borrowing the root. Destroy it only
/// after the authoritative return has been recorded by the interpreter.
pub(super) struct Discarded<A: Aggregate> {
    _accepted: Accepted<A::State>,
    _change: Option<EventBatch<EventOf<A>>>,
    _result: Option<CommandOutcome>,
}

/// Values needed by the guarded inbox. A recorded outcome owns the complete
/// original command and the engine's recorded decision.
pub(super) struct PreparedWrite<'attempt> {
    pub(super) offer: &'attempt CommandOffer,
    pub(super) expected: Option<Version>,
    pub(super) events: Option<PendingBatch<'attempt>>,
    pub(super) result: Option<&'attempt CommandOutcome>,
}

/// Cohesive inputs for [`prepare`] keeping the function arity compact.
pub(super) struct PrepareInput<'attempt, A: Aggregate, Codec> {
    pub(super) root: &'attempt mut AggregateRoot<A>,
    pub(super) codec: &'attempt Codec,
    pub(super) offer: &'attempt CommandOffer,
    pub(super) command: ErasedCommand<A>,
    pub(super) receipts: Receipts,
}

pub(super) fn prepare<A, Codec>(
    input: PrepareInput<'_, A, Codec>,
) -> Result<Preparation<'_, A>, PrepareError>
where
    A: Aggregate<State: Clone>,
    Codec: Encode<EventOf<A>>,
{
    let PrepareInput {
        root,
        codec,
        offer,
        command,
        receipts,
    } = input;
    let prior = root.state().map_err(PrepareError::Kernel)?;
    let decided = match command.decide(prior) {
        Ok(decided) => decided,
        Err(rejection) => return Ok(Err(rejection)),
    };
    let (accepted, change) = if let Some(events) = decided {
        let state = folded::<A>(prior, events.iter());
        let change = encode_change::<A, Codec>(codec, root, events)?;
        (Accepted::Changed(state), Some(change))
    } else {
        (Accepted::NoOp(prior.clone()), None)
    };
    let result = match receipts {
        Receipts::Record => Some(
            record::encode(offer, &record::outcome(accepted.kind()))
                .map_err(PrepareError::Record)?,
        ),
        Receipts::Omit => None,
    };
    Ok(Ok(Prepared {
        root,
        offer,
        accepted,
        change,
        result,
    }))
}

// Mnesis's repository save_events combines this envelope preparation with
// append and aggregate mutation. Use its public primitives so the inbox still
// owns submission and the caller can acquire its receipt before applying events.
fn encode_change<A: Aggregate, Codec: Encode<EventOf<A>>>(
    codec: &Codec,
    root: &AggregateRoot<A>,
    events: DecidedEvents<EventOf<A>>,
) -> Result<EventBatch<EventOf<A>>, PrepareError> {
    let overflow = || PrepareError::Kernel(KernelError::VersionOverflow);
    root.state().map_err(PrepareError::Kernel)?;
    let start = match root.version() {
        Some(current) => current.next().ok_or_else(overflow)?,
        None => Version::INITIAL,
    };
    let count = events.rest.len().checked_add(1).ok_or_else(overflow)?;
    let versions: Vec<Version> = Version::run(start, count).ok_or_else(overflow)?.collect();
    let (&first_version, rest_versions) = versions.split_first().ok_or_else(overflow)?;
    let version = versions.last().copied().ok_or_else(overflow)?;
    let first = encode_event::<A, Codec>(codec, &events.first, first_version)?;
    let rest = rest_versions
        .iter()
        .zip(&events.rest)
        .map(|(version, event)| encode_event::<A, Codec>(codec, event, *version))
        .collect::<Result<_, _>>()?;
    Ok(EventBatch {
        events,
        first,
        rest,
        version,
    })
}

fn encode_event<A: Aggregate, Codec: Encode<EventOf<A>>>(
    codec: &Codec,
    event: &EventOf<A>,
    version: Version,
) -> Result<PendingEnvelope, PrepareError> {
    let bytes = codec
        .encode(event)
        .map_err(|cause| PrepareError::Event(SharedError::new(cause)))?;
    let payload =
        Payload::from_bytes(bytes).map_err(|cause| PrepareError::Envelope(cause.into()))?;
    pending_envelope(version)
        .event(event)
        .payload(payload.into_bytes())
        .schema_version(SchemaVersion::INITIAL)
        .build()
        .map_err(PrepareError::Envelope)
}

impl<'attempt, A: Aggregate> Prepared<'attempt, A> {
    pub(super) fn discard(self) -> Discarded<A> {
        Discarded {
            _accepted: self.accepted,
            _change: self.change,
            _result: self.result,
        }
    }

    pub(super) fn write(&self) -> PreparedWrite<'_> {
        PreparedWrite {
            offer: self.offer,
            expected: self.root.version(),
            events: self
                .change
                .as_ref()
                .map(|change| PendingBatch::from_parts(&change.first, &change.rest)),
            result: self.result.as_ref(),
        }
    }

    /// Hand over the definitive answer and the independent cache update.
    /// Store the answer before applying events, whose application may panic.
    pub(super) fn confirm<Position>(
        self,
        receipt: CommandReceipt<Position>,
    ) -> Confirmed<'attempt, A, Position> {
        let expected = self
            .change
            .as_ref()
            .map_or(self.root.version(), |change| Some(change.version));
        let cache = if receipt.version == expected {
            match (self.change, receipt.position.as_ref()) {
                (Some(change), Some(_)) => Ok(Apply::Events {
                    root: self.root,
                    events: change.events,
                }),
                (None, None) => Ok(Apply::Unchanged),
                (Some(_), None) => Err(ReceiptMismatch::MissingPosition),
                (None, Some(_)) => Err(ReceiptMismatch::UnexpectedPosition),
            }
        } else {
            Err(ReceiptMismatch::Version { expected })
        };
        Confirmed {
            answer: ConfirmedAnswer {
                accepted: self.accepted,
                receipt,
            },
            cache,
        }
    }
}

/// A confirmed result is available even if the local root needs to reload.
#[must_use = "retain the native answer before deciding whether to update the root"]
pub(super) struct Confirmed<'attempt, A: Aggregate, Position> {
    pub(super) answer: ConfirmedAnswer<A::State, Position>,
    pub(super) cache: Result<Apply<'attempt, A>, ReceiptMismatch>,
}

/// Why a store receipt does not match the prepared write.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReceiptMismatch {
    Version { expected: Option<Version> },
    MissingPosition,
    UnexpectedPosition,
}

#[must_use = "apply the confirmed events or discard the root and reload"]
pub(super) enum Apply<'attempt, A: Aggregate> {
    Unchanged,
    Events {
        root: &'attempt mut AggregateRoot<A>,
        events: DecidedEvents<EventOf<A>>,
    },
}

impl<A: Aggregate> Apply<'_, A> {
    pub(super) fn apply(self) -> Result<(), KernelError> {
        match self {
            Self::Unchanged => Ok(()),
            Self::Events { root, events } => {
                let DecidedEvents { first, rest } = events;
                core::iter::once(first)
                    .chain(rest)
                    .try_for_each(|event| root.commit_persisted(&Events::<_, 0>::new(event)))
            }
        }
    }
}
