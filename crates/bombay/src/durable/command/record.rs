//! The versioned value stored in a native command receipt.

use core::ops::Range;

use mnesis_store::inbox::{CommandLookup, CommandOutcome, CommandReceipt, RecordedCommand};
use mnesis_store::wire::{self, DecodeError, WireError};
use mnesis_store::{AllPosition, EventType, Metadata, Payload, SchemaVersion, ValueError};

use mnesis_store::bytes::Bytes;

use super::super::error_cause::RecordedPosition;
use super::{Accepted, CommandOffer, ConfirmedAnswer};

const FORMAT: SchemaVersion = SchemaVersion::INITIAL;
const TAG: &str = "bombay.durable.command-result";
const CHANGED: u8 = 1;
const NO_OP: u8 = 2;

/// The engine's recorded decision: whether the command appended events.
pub(crate) fn outcome(accepted: Accepted<()>) -> CommandOutcome {
    let tag = match accepted {
        Accepted::Changed(()) => CHANGED,
        Accepted::NoOp(()) => NO_OP,
    };
    CommandOutcome {
        schema: SchemaVersion::INITIAL,
        payload: Payload::from_bytes(Bytes::copy_from_slice(&[tag]))
            .expect("one byte fits every payload bound"),
    }
}

#[derive(Debug, thiserror::Error)]
pub enum EncodeFailure {
    #[error("original command does not fit the record metadata")]
    Original(#[source] ValueError),
    #[error("original command and result do not fit one frame")]
    Frame(#[source] WireError),
    #[error("command record does not fit the outcome payload")]
    Outcome(#[source] ValueError),
}

pub(crate) fn encode(
    offer: &CommandOffer,
    result: &CommandOutcome,
) -> Result<CommandOutcome, EncodeFailure> {
    let original = if offer.original().is_empty() {
        None
    } else {
        Some(Metadata::from_bytes(offer.original.clone()).map_err(EncodeFailure::Original)?)
    };
    // The native encoder checks the complete padded layout and u32 end offset
    // before it allocates. That end offset also bounds the outer Payload.
    let frame = wire::encode_frame(
        result.schema,
        &EventType::from_static_str(offer.record_tag()),
        &result.payload,
        original.as_ref(),
    )
    .map_err(EncodeFailure::Frame)?;
    let payload = Payload::from_bytes(frame.value).map_err(EncodeFailure::Outcome)?;
    Ok(CommandOutcome {
        schema: FORMAT,
        payload,
    })
}

/// A point observation after checking exact bytes. The guarded caller still
/// needs the coherent retention decision before it decodes a matching record.
#[must_use]
pub(in crate::durable) enum RecordedLookup<Position> {
    Missing,
    ConflictingPayload,
    Matching(MatchingRecord<Position>),
    Unreadable(UnreadableRecord<Position, MalformedRecord>),
}

#[derive(Debug, thiserror::Error)]
pub enum MalformedRecord {
    #[error("unsupported command record format {0:?}")]
    Format(SchemaVersion),
    #[error("unexpected command record tag")]
    Tag,
    #[error("empty original command must use absent metadata")]
    EmptyMetadata,
    #[error("invalid command record frame")]
    Frame(#[source] DecodeError),
    #[error("recorded result does not fit the application payload")]
    ResultPayload(#[source] ValueError),
    #[error("unknown recorded decision")]
    Decision,
}

pub struct UnreadableRecord<Position, Cause> {
    pub record: RecordedCommand<Position>,
    pub cause: Cause,
}

pub struct MatchingRecord<Position> {
    record: RecordedCommand<Position>,
    result: CommandOutcome,
}

pub(in crate::durable) fn classify<Position>(
    offer: &CommandOffer,
    lookup: CommandLookup<Position>,
) -> RecordedLookup<Position> {
    match lookup {
        CommandLookup::Missing => RecordedLookup::Missing,
        CommandLookup::FingerprintMismatch => RecordedLookup::ConflictingPayload,
        CommandLookup::Recorded(record) => {
            match inspect_tagged(&record.outcome, offer.original(), offer.record_tag()) {
                Ok(Some(result)) => RecordedLookup::Matching(MatchingRecord { record, result }),
                Ok(None) => RecordedLookup::ConflictingPayload,
                Err(cause) => RecordedLookup::Unreadable(UnreadableRecord { record, cause }),
            }
        }
    }
}

/// The recorded command with its store position kept for diagnosis only.
pub(in crate::durable) fn diagnostic<Position: AllPosition>(
    record: RecordedCommand<Position>,
) -> RecordedCommand<RecordedPosition> {
    let RecordedCommand { outcome, receipt } = record;
    RecordedCommand {
        outcome,
        receipt: CommandReceipt {
            version: receipt.version,
            position: receipt.position.as_ref().map(RecordedPosition::new),
        },
    }
}

impl<Position: AllPosition, Cause> UnreadableRecord<Position, Cause> {
    pub(in crate::durable) fn diagnostic(self) -> UnreadableRecord<RecordedPosition, Cause> {
        UnreadableRecord {
            record: diagnostic(self.record),
            cause: self.cause,
        }
    }
}

impl<Position: AllPosition> MatchingRecord<Position> {
    pub(in crate::durable) fn diagnostic(self) -> MatchingRecord<RecordedPosition> {
        MatchingRecord {
            record: diagnostic(self.record),
            result: self.result,
        }
    }
}

type DecodedResult<Position> =
    Result<ConfirmedAnswer<(), Position>, UnreadableRecord<Position, MalformedRecord>>;

impl<Position> MatchingRecord<Position> {
    pub fn recorded(&self) -> &RecordedCommand<Position> {
        &self.record
    }

    pub fn into_recorded(self) -> RecordedCommand<Position> {
        self.record
    }

    pub(in crate::durable) fn decode(self) -> DecodedResult<Position> {
        let accepted = match verify_decision(&self.result) {
            Ok(accepted) => accepted,
            Err(cause) => {
                return Err(UnreadableRecord {
                    record: self.record,
                    cause,
                });
            }
        };
        Ok(ConfirmedAnswer {
            accepted,
            receipt: self.record.receipt,
        })
    }
}

pub(in crate::durable) fn verify_decision(
    result: &CommandOutcome,
) -> Result<Accepted<()>, MalformedRecord> {
    let current = result.schema == SchemaVersion::INITIAL;
    match result.payload.as_slice() {
        [CHANGED] if current => Ok(Accepted::Changed(())),
        [NO_OP] if current => Ok(Accepted::NoOp(())),
        _ => Err(MalformedRecord::Decision),
    }
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "exercised by whitebox record inspection tests")
)]
pub(in crate::durable) fn inspect(
    outcome: &CommandOutcome,
    original: &[u8],
) -> Result<Option<CommandOutcome>, MalformedRecord> {
    inspect_tagged(outcome, original, TAG)
}

pub(in crate::durable) fn inspect_tagged(
    outcome: &CommandOutcome,
    original: &[u8],
    expected_tag: &str,
) -> Result<Option<CommandOutcome>, MalformedRecord> {
    if outcome.schema != FORMAT {
        return Err(MalformedRecord::Format(outcome.schema));
    }
    let value = outcome.payload.as_slice();
    let frame = wire::decode_frame(value).map_err(MalformedRecord::Frame)?;
    if &value[indices(frame.offsets.event_type)] != expected_tag.as_bytes() {
        return Err(MalformedRecord::Tag);
    }
    let recorded = match frame.offsets.metadata {
        Some(range) if range.is_empty() => return Err(MalformedRecord::EmptyMetadata),
        Some(range) => &value[indices(range)],
        None => &[],
    };
    if recorded != original {
        return Ok(None);
    }

    let shared = outcome.payload.clone().into_bytes();
    let payload = Payload::from_bytes(shared.slice(indices(frame.offsets.payload)))
        .map_err(MalformedRecord::ResultPayload)?;
    Ok(Some(CommandOutcome {
        schema: frame.schema_version,
        payload,
    }))
}

fn indices(range: Range<u32>) -> Range<usize> {
    // The decoder starts with usize offsets into the supplied slice.
    usize::try_from(range.start).expect("decoded offset fits usize")
        ..usize::try_from(range.end).expect("decoded offset fits usize")
}
