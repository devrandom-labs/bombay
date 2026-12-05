//! The versioned value stored in a native command receipt.

use core::ops::Range;

use mnesis_store::inbox::{CommandLookup, CommandOutcome, RecordedCommand};
use mnesis_store::wire::{self, DecodeError, WireError};
use mnesis_store::{EventType, Metadata, Payload, SchemaVersion, ValueError};

use super::{CommandOffer, ConfirmedAnswer, FamilyDecision, Model};

const FORMAT: SchemaVersion = SchemaVersion::INITIAL;
const TAG: &str = "bombay.durable.command-result";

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
        &EventType::from_static_str(TAG),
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
        CommandLookup::Recorded(record) => match inspect(&record.outcome, offer.original()) {
            Ok(Some(result)) => RecordedLookup::Matching(MatchingRecord { record, result }),
            Ok(None) => RecordedLookup::ConflictingPayload,
            Err(cause) => RecordedLookup::Unreadable(UnreadableRecord { record, cause }),
        },
    }
}

type DecodedResult<Family, Position, const EXTRA: usize> = Result<
    ConfirmedAnswer<FamilyDecision<Family, EXTRA>, Position>,
    UnreadableRecord<Position, <Family as Model<EXTRA>>::ResultError>,
>;

impl<Position> MatchingRecord<Position> {
    pub fn recorded(&self) -> &RecordedCommand<Position> {
        &self.record
    }

    pub fn into_recorded(self) -> RecordedCommand<Position> {
        self.record
    }

    pub(in crate::durable) fn decode<Family: Model<EXTRA>, const EXTRA: usize>(
        self,
        model: &Family,
    ) -> DecodedResult<Family, Position, EXTRA> {
        match model.decode_result(&self.result) {
            Ok(decision) => Ok(ConfirmedAnswer {
                decision,
                receipt: self.record.receipt,
            }),
            Err(cause) => Err(UnreadableRecord {
                record: self.record,
                cause,
            }),
        }
    }
}

pub(in crate::durable) fn inspect(
    outcome: &CommandOutcome,
    original: &[u8],
) -> Result<Option<CommandOutcome>, MalformedRecord> {
    if outcome.schema != FORMAT {
        return Err(MalformedRecord::Format(outcome.schema));
    }
    let value = outcome.payload.as_slice();
    let frame = wire::decode_frame(value).map_err(MalformedRecord::Frame)?;
    if &value[indices(frame.offsets.event_type)] != TAG.as_bytes() {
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
