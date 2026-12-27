//! Prepare a durable command and retain its state update until storage confirms it.

use mnesis::{Aggregate, AggregateRoot, DomainEvent, EventOf, Events, KernelError, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::envelope::EnvelopeError;
use mnesis_store::inbox::{CommandOutcome, CommandReceipt};
use mnesis_store::{
    Encode, Payload, PendingBatch, PendingEnvelope, SchemaVersion, pending_envelope,
};

use crate::ports::outbox::{OutboxDraft, OwnedStreamScope};
use crate::ports::reminder::ReminderDraft;

use super::error_cause::SharedError;
use super::family_port::ErasedCommand;
use super::outbox::{self, OutboxMetadataError};
use super::reminder::{self, ReminderMetadataError};
use super::{
    Accepted, CommandAttachment, CommandId, CommandIdentity, CommandOffer, ConfirmedAnswer,
    DecideError, DecidedTurn, HostingEpoch, Receipts, folded,
};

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
    #[error("unable to prepare the command record")]
    Record(#[source] record::EncodeFailure),
    #[error("outbox draft count exceeds u32 ordinal bounds")]
    TooManyOutboxIntents,
    #[error("emitting outbox intents requires the aggregate command to append at least one event")]
    OutboxRequiresEvents,
    #[error("unable to encode outbox intent metadata")]
    OutboxMetadata(#[source] OutboxMetadataError),
    #[error("outbox drafts require an ordinary command offer with outbox context")]
    OutboxContextMissing,
    #[error("unable to encode an outbox intent derived from the decided events")]
    IntentEncode(#[source] SharedError),
    #[error(
        "persisting reminder mutations requires the aggregate command to append at least one event"
    )]
    ReminderRequiresEvents,
    #[error("unable to encode reminder mutation metadata")]
    ReminderMetadata(#[source] ReminderMetadataError),
    #[error("reminder drafts require an ordinary command offer with reminder context")]
    ReminderContextMissing,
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

/// Origin scope and committed epoch supplied when preparing a command with outbox drafts.
pub(super) struct OutboxPrepareContext<'attempt> {
    pub(super) origin_scope: &'attempt OwnedStreamScope,
    pub(super) epoch: HostingEpoch,
}

/// Cohesive inputs for [`prepare`] keeping the function arity compact.
pub(super) struct PrepareInput<'attempt, A: Aggregate, Codec> {
    pub(super) root: &'attempt mut AggregateRoot<A>,
    pub(super) codec: &'attempt Codec,
    pub(super) offer: &'attempt CommandOffer,
    pub(super) command: ErasedCommand<A>,
    pub(super) receipts: Receipts,
    pub(super) outbox: Option<OutboxPrepareContext<'attempt>>,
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
        outbox,
    } = input;
    let prior = root.state().map_err(PrepareError::Kernel)?;
    let decided = match command.decide(prior) {
        Ok(decided) => decided,
        Err(DecideError::Domain(rejection)) => return Ok(Err(rejection)),
        Err(DecideError::IntentEncode(cause)) => return Err(PrepareError::IntentEncode(cause)),
    };
    let (accepted, change) = if let Some(DecidedTurn {
        events,
        derived_outbox,
    }) = decided
    {
        let event_metadata = event_metadata(offer, outbox, &derived_outbox)?;
        let state = folded::<A>(prior, events.iter());
        let change = encode_change::<A, Codec>(codec, root, events, event_metadata)?;
        (Accepted::Changed(state), Some(change))
    } else {
        if offer.has_outbox_drafts() {
            return Err(PrepareError::OutboxRequiresEvents);
        }
        if offer.has_reminder_drafts() {
            return Err(PrepareError::ReminderRequiresEvents);
        }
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

/// The metadata the last event of a decided change carries: the outbox intents or reminder
/// mutations the same commit persists.
fn event_metadata(
    offer: &CommandOffer,
    outbox: Option<OutboxPrepareContext<'_>>,
    derived_outbox: &[OutboxDraft],
) -> Result<Option<Bytes>, PrepareError> {
    let (origin_command, drafts): (CommandId, &[OutboxDraft]) = match offer.identity() {
        CommandIdentity::Ordinary {
            id,
            attachment: CommandAttachment::Outbox(drafts),
        } => (id.get(), drafts),
        CommandIdentity::SagaReaction(origin) => (origin.outbox_command(), derived_outbox),
        CommandIdentity::Ordinary {
            attachment: CommandAttachment::Reminders(drafts),
            ..
        } => return reminder_metadata(outbox, drafts),
        CommandIdentity::Ordinary {
            attachment: CommandAttachment::None,
            ..
        }
        | CommandIdentity::OutboxDelivery(_)
        | CommandIdentity::ReminderDelivery(_) => return Ok(None),
    };
    if drafts.is_empty() {
        return Ok(None);
    }
    let context = outbox.ok_or(PrepareError::OutboxContextMissing)?;
    if u32::try_from(drafts.len()).is_err() {
        return Err(PrepareError::TooManyOutboxIntents);
    }
    outbox::encode_outbox_intents_metadata(
        context.origin_scope,
        origin_command,
        context.epoch,
        drafts,
    )
    .map(|metadata| Some(metadata.into_bytes()))
    .map_err(PrepareError::OutboxMetadata)
}

fn reminder_metadata(
    outbox: Option<OutboxPrepareContext<'_>>,
    drafts: &[ReminderDraft],
) -> Result<Option<Bytes>, PrepareError> {
    if drafts.is_empty() {
        return Ok(None);
    }
    let context = outbox.ok_or(PrepareError::ReminderContextMissing)?;
    reminder::encode_reminder_mutations_metadata(context.origin_scope, drafts)
        .map(|metadata| Some(metadata.into_bytes()))
        .map_err(PrepareError::ReminderMetadata)
}

// Mnesis's repository save_events combines this envelope preparation with
// append and aggregate mutation. Use its public primitives so the inbox still
// owns submission and the caller can acquire its receipt before applying events.
fn encode_change<A: Aggregate, Codec: Encode<EventOf<A>>>(
    codec: &Codec,
    root: &AggregateRoot<A>,
    events: DecidedEvents<EventOf<A>>,
    outbox_metadata: Option<Bytes>,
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
    let (first_meta, last_rest_meta) = if events.rest.is_empty() {
        (outbox_metadata, None)
    } else {
        (None, outbox_metadata)
    };
    let first = encode_event::<A, Codec>(codec, &events.first, first_version, first_meta)?;
    let last_rest_index = events.rest.len().saturating_sub(1);
    let mut last_rest_meta = last_rest_meta;
    let rest = rest_versions
        .iter()
        .zip(&events.rest)
        .enumerate()
        .map(|(index, (version, event))| {
            let meta = if index == last_rest_index {
                last_rest_meta.take()
            } else {
                None
            };
            encode_event::<A, Codec>(codec, event, *version, meta)
        })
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
    metadata: Option<Bytes>,
) -> Result<PendingEnvelope, PrepareError> {
    let bytes = codec
        .encode(event)
        .map_err(|cause| PrepareError::Event(SharedError::new(cause)))?;
    let payload =
        Payload::from_bytes(bytes).map_err(|cause| PrepareError::Envelope(cause.into()))?;
    let builder = pending_envelope(version)
        .event(event)
        .payload(payload.into_bytes())
        .schema_version(SchemaVersion::INITIAL);
    let builder = match metadata {
        Some(meta) => builder.metadata(meta),
        None => builder,
    };
    builder.build().map_err(PrepareError::Envelope)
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
