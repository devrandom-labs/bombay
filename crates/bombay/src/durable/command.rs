//! Prepare a durable command and retain its state update until storage confirms it.

use mnesis::{AggregateRoot, DecisionError, DomainEvent, EventOf, Events, KernelError, Version};
use mnesis_store::envelope::EnvelopeError;
use mnesis_store::inbox::{CommandOutcome, CommandReceipt};
use mnesis_store::{
    Encode, MetadataProvider, Payload, PendingBatch, PendingEnvelope, pending_envelope,
};

use super::{CommandOffer, Decision, DecisionOf, Model, Receipts};

pub(crate) mod record;

#[cfg(test)]
mod tests;

pub(super) type FamilyDecision<Family, const EXTRA: usize> =
    DecisionOf<<Family as Model<EXTRA>>::Aggregate, <Family as Model<EXTRA>>::Reply>;
type FamilyEvent<Family, const EXTRA: usize> = EventOf<<Family as Model<EXTRA>>::Aggregate>;
type EncodeError<Family, const EXTRA: usize> =
    <<Family as Model<EXTRA>>::Codec as Encode<FamilyEvent<Family, EXTRA>>>::Error;
pub(super) type Failure<Family, const EXTRA: usize> = PrepareError<
    <Family as Model<EXTRA>>::CommandError,
    EncodeError<Family, EXTRA>,
    <Family as Model<EXTRA>>::ResultError,
>;
type Preparation<'attempt, Family, const EXTRA: usize> =
    Result<Prepared<'attempt, Family, EXTRA>, Failure<Family, EXTRA>>;

#[derive(Debug, thiserror::Error)]
pub enum PrepareError<CommandError, EventError, ResultError> {
    #[error("unable to decode the original command")]
    Command(#[source] CommandError),
    #[error("aggregate command preparation failed")]
    Kernel(#[source] KernelError),
    #[error("unable to encode the domain event")]
    Event(#[source] EventError),
    #[error("unable to prepare the event envelope")]
    Envelope(#[source] EnvelopeError),
    #[error("unable to encode the application result")]
    Result(#[source] ResultError),
    #[error("unable to prepare the command record")]
    Record(#[source] record::EncodeFailure),
}

struct EventBatch<Event: DomainEvent, const EXTRA: usize> {
    events: Events<Event, EXTRA>,
    first: PendingEnvelope,
    rest: Vec<PendingEnvelope>,
    version: Version,
}

pub(super) struct Prepared<'attempt, Family: Model<EXTRA>, const EXTRA: usize> {
    root: &'attempt mut AggregateRoot<Family::Aggregate>,
    offer: &'attempt CommandOffer,
    decision: FamilyDecision<Family, EXTRA>,
    change: Option<EventBatch<FamilyEvent<Family, EXTRA>, EXTRA>>,
    result: Option<CommandOutcome>,
}

/// Retain the losing decision without borrowing the root. Destroy it only
/// after the authoritative return has been recorded by the interpreter.
pub(super) struct Discarded<Family: Model<EXTRA>, const EXTRA: usize> {
    _decision: FamilyDecision<Family, EXTRA>,
    _change: Option<EventBatch<FamilyEvent<Family, EXTRA>, EXTRA>>,
    _result: Option<CommandOutcome>,
}

/// Values needed by the guarded inbox. A recorded outcome owns the complete
/// original command and the application's independently versioned result.
pub(super) struct PreparedWrite<'attempt> {
    pub(super) offer: &'attempt CommandOffer,
    pub(super) expected: Option<Version>,
    pub(super) events: Option<PendingBatch<'attempt>>,
    pub(super) result: Option<&'attempt CommandOutcome>,
}

pub(super) fn prepare<'attempt, Family: Model<EXTRA>, const EXTRA: usize>(
    root: &'attempt mut AggregateRoot<Family::Aggregate>,
    model: &Family,
    offer: &'attempt CommandOffer,
    receipts: Receipts,
) -> Preparation<'attempt, Family, EXTRA> {
    let original = offer.original();
    let command = model
        .decode_command(original)
        .map_err(PrepareError::Command)?;
    let (decision, change) = match root.handle::<Family::Command, EXTRA>(command) {
        Ok(events) => {
            let change = events
                .map(|events| encode_change::<Family, EXTRA>(model, root, events))
                .transpose()?;
            let prior = root.state().map_err(PrepareError::Kernel)?;
            let reply = model.reply(prior, original, change.as_ref().map(|batch| &batch.events));
            let decision = match &change {
                Some(_) => Decision::Changed(reply),
                None => Decision::NoOp(reply),
            };
            (decision, change)
        }
        Err(DecisionError::Domain(cause)) => (Decision::Rejected(cause), None),
        Err(DecisionError::Kernel(cause)) => return Err(PrepareError::Kernel(cause)),
    };
    let result = match receipts {
        Receipts::Record => {
            let outcome = model
                .encode_result(&decision)
                .map_err(PrepareError::Result)?;
            Some(record::encode(offer, &outcome).map_err(PrepareError::Record)?)
        }
        Receipts::Omit => None,
    };
    Ok(Prepared {
        root,
        offer,
        decision,
        change,
        result,
    })
}

// Mnesis's repository save_events combines this envelope preparation with
// append and aggregate mutation. Use its public primitives so the inbox still
// owns submission and the caller can acquire its receipt before applying events.
fn encode_change<Family: Model<EXTRA>, const EXTRA: usize>(
    model: &Family,
    root: &AggregateRoot<Family::Aggregate>,
    events: Events<FamilyEvent<Family, EXTRA>, EXTRA>,
) -> Result<EventBatch<FamilyEvent<Family, EXTRA>, EXTRA>, Failure<Family, EXTRA>> {
    let version = root.commit_version(&events).map_err(PrepareError::Kernel)?;
    let overflow = || PrepareError::Kernel(KernelError::VersionOverflow);
    let start = match root.version() {
        Some(current) => current.next().ok_or_else(overflow)?,
        None => Version::INITIAL,
    };
    let mut versions = Version::run(start, events.len()).ok_or_else(overflow)?;
    let first = encode_event::<Family, EXTRA>(
        model,
        events.first(),
        versions.next().ok_or_else(overflow)?,
    )?;
    let rest = versions
        .zip(events.rest())
        .map(|(version, event)| encode_event::<Family, EXTRA>(model, event, version))
        .collect::<Result<_, _>>()?;
    Ok(EventBatch {
        events,
        first,
        rest,
        version,
    })
}

fn encode_event<Family: Model<EXTRA>, const EXTRA: usize>(
    model: &Family,
    event: &FamilyEvent<Family, EXTRA>,
    version: Version,
) -> Result<PendingEnvelope, Failure<Family, EXTRA>> {
    let bytes = model.codec().encode(event).map_err(PrepareError::Event)?;
    let payload =
        Payload::from_bytes(bytes).map_err(|cause| PrepareError::Envelope(cause.into()))?;
    let metadata = model.metadata().metadata(version, event, &payload);
    let builder = pending_envelope(version)
        .event(event)
        .payload(payload.into_bytes())
        .schema_version(model.event_schema(event.name()));
    match metadata {
        Some(metadata) => builder.metadata(metadata.into_bytes()).build(),
        None => builder.build(),
    }
    .map_err(PrepareError::Envelope)
}

impl<'attempt, Family: Model<EXTRA>, const EXTRA: usize> Prepared<'attempt, Family, EXTRA> {
    pub(super) fn discard(self) -> Discarded<Family, EXTRA> {
        Discarded {
            _decision: self.decision,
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
    ) -> Confirmed<'attempt, Family, Position, EXTRA> {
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
                decision: self.decision,
                receipt,
            },
            cache,
        }
    }
}

/// A confirmed result is available even if the local root needs to reload.
#[must_use = "retain the native answer before deciding whether to update the root"]
pub(super) struct Confirmed<'attempt, Family: Model<EXTRA>, Position, const EXTRA: usize> {
    pub(super) answer: ConfirmedAnswer<FamilyDecision<Family, EXTRA>, Position>,
    pub(super) cache: Result<Apply<'attempt, Family, EXTRA>, ReceiptMismatch>,
}

pub struct ConfirmedAnswer<Outcome, Position> {
    pub decision: Outcome,
    pub receipt: CommandReceipt<Position>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReceiptMismatch {
    Version { expected: Option<Version> },
    MissingPosition,
    UnexpectedPosition,
}

#[must_use = "apply the confirmed events or discard the root and reload"]
pub(super) enum Apply<'attempt, Family: Model<EXTRA>, const EXTRA: usize> {
    Unchanged,
    Events {
        root: &'attempt mut AggregateRoot<Family::Aggregate>,
        events: Events<FamilyEvent<Family, EXTRA>, EXTRA>,
    },
}

impl<Family: Model<EXTRA>, const EXTRA: usize> Apply<'_, Family, EXTRA> {
    pub(super) fn apply(self) -> Result<(), KernelError> {
        match self {
            Self::Unchanged => Ok(()),
            Self::Events { root, events } => root.commit_persisted(&events),
        }
    }
}
