//! Canonical byte layouts, disjoint `CommandKey` derivations, and compact `mnesis-store` wire
//! framing for durable reminder mutation batches and claim/cursor transition slots
//! (`REM-02`, `REM-03`, `REM-05`).

use core::num::{NonZeroU64, NonZeroUsize};
use core::ops::Range;
use std::sync::Arc;

use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::{CommandKey, CommandOutcome};
use mnesis_store::wire::{self, DecodeError, WireError};
use mnesis_store::{EventType, Metadata, Payload, SchemaVersion, StreamKey, ValueError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::ports::reminder::{
    CatchUpPolicy, CommandGeneration, HostingEpoch, OwnedReminderClaim, OwnedReminderHead,
    OwnedReminderKey, OwnedReminderProgress, OwnedReminderToken, OwnedStreamScope,
    PersistentTimestamp, ReminderCursor, ReminderDraft, ReminderGeneration, ReminderMutation,
    ReminderPending, ReminderSchedule,
};

pub(crate) const REMINDER_MUTATIONS_EVENT_TYPE: &str = "bombay.durable.reminder-mutations";
const REMINDER_SLOT_EVENT_TYPE: &str = "bombay.durable.reminder-slot";
const REMINDER_DELIVERY_DOMAIN: &[u8] = b"bombay/durable/reminder-delivery/v1\0";
pub(crate) const REMINDER_DELIVERY_RECORD_TAG: &str = "bombay.durable.reminder-delivery-result";
const REMINDER_SLOT_ID_DOMAIN: &[u8] = b"bombay/durable/reminder-slot-id/v1\0";
const REMINDER_SLOT_FP_DOMAIN: &[u8] = b"bombay/durable/reminder-slot-fp/v1\0";
const REMINDER_SLOT_NAMESPACE_TAG: u8 = 0x04;

const MUTATION_TAG_UPSERT: u8 = 0x01;
const MUTATION_TAG_CANCEL: u8 = 0x02;
const SCHEDULE_TAG_ONCE: u8 = 0x01;
const SCHEDULE_TAG_PERIODIC: u8 = 0x02;
const CATCH_UP_TAG_SKIP_MISSED: u8 = 0x01;
const CATCH_UP_TAG_COALESCE_LATEST: u8 = 0x02;
const CATCH_UP_TAG_BOUNDED_REPLAY: u8 = 0x03;

/// Failure encoding reminder mutation batch metadata for an atomic command commit (`REM-02`).
#[derive(Debug, thiserror::Error)]
pub enum ReminderMetadataError {
    /// Combined raw binary blobs exceeded the `u32` offset range.
    #[error("reminder mutation binary blob exceeds u32 offset bounds")]
    BlobOverflow,
    /// A periodic schedule replay limit exceeded the 32-bit wire encoding bound.
    #[error("reminder replay limit exceeds u32 wire bounds")]
    ReplayLimitOverflow,
    /// The JSON header failed to serialize.
    #[error("unable to serialize reminder mutation metadata header")]
    HeaderSerialize(#[source] serde_json::Error),
    /// A frame slot failed native `mnesis-store` value validation.
    #[error("reminder mutation metadata violates native value bounds")]
    Value(#[source] ValueError),
    /// Native wire framing failed to pack the mutation batch.
    #[error("reminder mutation batch does not fit one native wire frame")]
    Wire(#[source] WireError),
}

fn push_len_prefixed(buf: &mut Vec<u8>, bytes: &[u8]) {
    buf.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
    buf.extend_from_slice(bytes);
}

fn encode_canonical_schedule(out: &mut Vec<u8>, schedule: ReminderSchedule) {
    match schedule {
        ReminderSchedule::Once { due } => {
            out.push(SCHEDULE_TAG_ONCE);
            out.extend_from_slice(&due.unix_millis().to_be_bytes());
        }
        ReminderSchedule::Periodic {
            first,
            interval_ms,
            catch_up,
        } => {
            out.push(SCHEDULE_TAG_PERIODIC);
            out.extend_from_slice(&first.unix_millis().to_be_bytes());
            out.extend_from_slice(&interval_ms.get().to_be_bytes());
            match catch_up {
                CatchUpPolicy::SkipMissed => out.push(CATCH_UP_TAG_SKIP_MISSED),
                CatchUpPolicy::CoalesceLatest => out.push(CATCH_UP_TAG_COALESCE_LATEST),
                CatchUpPolicy::BoundedReplay { max_ticks } => {
                    out.push(CATCH_UP_TAG_BOUNDED_REPLAY);
                    let bounded = u32::try_from(max_ticks.get())
                        .expect("ReminderDraft validates BoundedReplay max_ticks <= u32::MAX");
                    out.extend_from_slice(&bounded.to_be_bytes());
                }
            }
        }
    }
}

/// Deterministic canonical bytes binding an ordinary command payload with its reminder drafts
/// so retrying with altered reminder mutations is refused as `ConflictingPayload`.
pub(crate) fn canonical_command_with_reminders_bytes(
    payload: &[u8],
    drafts: &[ReminderDraft],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(16 + payload.len() + drafts.len() * 32);
    push_len_prefixed(&mut out, payload);
    out.extend_from_slice(&(drafts.len() as u64).to_be_bytes());
    for draft in drafts {
        match draft.as_mutation() {
            ReminderMutation::Upsert {
                key,
                schedule,
                payload: reminder_payload,
            } => {
                out.push(MUTATION_TAG_UPSERT);
                push_len_prefixed(&mut out, key);
                encode_canonical_schedule(&mut out, schedule);
                push_len_prefixed(&mut out, reminder_payload);
            }
            ReminderMutation::Cancel { key } => {
                out.push(MUTATION_TAG_CANCEL);
                push_len_prefixed(&mut out, key);
            }
        }
    }
    out
}

/// Derive the native 32-byte inbox command ID for a reminder delivery occurrence.
///
/// Uses `id[0] = 0x00` with `id[31] & 1 == 1` (`REMINDER_DISCRIMINATOR_TAG`), strictly disjoint
/// from `OrdinaryCommandId` (`id[31] & 1 == 0`) and outbox/slot namespaces (`0x02`/`0x03`/`0x04`).
pub(crate) fn reminder_delivery_command_id(token: &OwnedReminderToken) -> [u8; 32] {
    let command = token.command_id();
    let mut id = [0u8; 32];
    id[8..16].copy_from_slice(&command.generation().get().get().to_be_bytes());
    id[16..].copy_from_slice(&command.discriminator().get().to_be_bytes());
    id
}

/// Derive the native `CommandKey` for a reminder delivery occurrence bound to `(stream, token, original)`.
pub(crate) fn reminder_delivery_command_key(
    stream: &StreamKey,
    token: &OwnedReminderToken,
    original: &[u8],
) -> CommandKey {
    let id = reminder_delivery_command_id(token);
    let stream_bytes = stream.as_bytes();
    let mut digest = Sha256::new();
    digest.update(REMINDER_DELIVERY_DOMAIN);
    digest.update((stream_bytes.len() as u64).to_be_bytes());
    digest.update(stream_bytes);
    digest.update(id);
    digest.update(original);
    CommandKey {
        id,
        fingerprint: digest.finalize().into(),
    }
}

/// Derive the disjoint `0x04`-namespaced `CommandKey` for one dense monotonic reminder transition slot.
///
/// The fingerprint depends solely on `(stream, id)` so concurrent writes to the same slot resolve
/// as `CommandCommit::Replayed` (`SupersededWrite`) rather than `FingerprintMismatch`.
pub(super) fn reminder_slot_key(
    stream: &StreamKey,
    key: &OwnedReminderKey,
    generation: ReminderGeneration,
    slot_index: u64,
) -> CommandKey {
    let scope = key.scope();
    let mut id_digest = Sha256::new();
    id_digest.update(REMINDER_SLOT_ID_DOMAIN);
    id_digest.update((scope.deployment().len() as u64).to_be_bytes());
    id_digest.update(scope.deployment().as_bytes());
    id_digest.update((scope.family().len() as u64).to_be_bytes());
    id_digest.update(scope.family().as_bytes());
    id_digest.update((scope.entity_id().len() as u64).to_be_bytes());
    id_digest.update(scope.entity_id());
    id_digest.update((key.id().len() as u64).to_be_bytes());
    id_digest.update(key.id());
    id_digest.update(generation.get().get().to_be_bytes());
    id_digest.update(slot_index.to_be_bytes());
    let mut id: [u8; 32] = id_digest.finalize().into();
    id[0] = REMINDER_SLOT_NAMESPACE_TAG;

    let stream_bytes = stream.as_bytes();
    let mut fp_digest = Sha256::new();
    fp_digest.update(REMINDER_SLOT_FP_DOMAIN);
    fp_digest.update((stream_bytes.len() as u64).to_be_bytes());
    fp_digest.update(stream_bytes);
    fp_digest.update(id);
    CommandKey {
        id,
        fingerprint: fp_digest.finalize().into(),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ByteRange {
    start: u32,
    end: u32,
}

impl ByteRange {
    fn slice(self, blob: &[u8]) -> Result<&[u8], String> {
        let Ok(start) = usize::try_from(self.start) else {
            return Err(format!("byte range start {} exceeds usize", self.start));
        };
        let Ok(end) = usize::try_from(self.end) else {
            return Err(format!("byte range end {} exceeds usize", self.end));
        };
        if start > end || end > blob.len() {
            return Err(format!(
                "byte range {start}..{end} out of bounds for blob len {}",
                blob.len()
            ));
        }
        Ok(&blob[start..end])
    }
}

fn append_blob(blob: &mut Vec<u8>, bytes: &[u8]) -> Result<ByteRange, ReminderMetadataError> {
    let Ok(start) = u32::try_from(blob.len()) else {
        return Err(ReminderMetadataError::BlobOverflow);
    };
    let Ok(len) = u32::try_from(bytes.len()) else {
        return Err(ReminderMetadataError::BlobOverflow);
    };
    let end = start
        .checked_add(len)
        .ok_or(ReminderMetadataError::BlobOverflow)?;
    blob.extend_from_slice(bytes);
    Ok(ByteRange { start, end })
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScopeHeader {
    deployment: String,
    family: String,
    entity_id_range: ByteRange,
}

impl ScopeHeader {
    fn encode(scope: &OwnedStreamScope, blob: &mut Vec<u8>) -> Result<Self, ReminderMetadataError> {
        let entity_id_range = append_blob(blob, scope.entity_id())?;
        Ok(Self {
            deployment: scope.deployment().to_owned(),
            family: scope.family().to_owned(),
            entity_id_range,
        })
    }

    fn decode(self, blob: &[u8]) -> Result<OwnedStreamScope, String> {
        let entity_id = self.entity_id_range.slice(blob)?;
        Ok(OwnedStreamScope::new(
            self.deployment,
            self.family,
            entity_id,
        ))
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum WireCatchUpPolicy {
    SkipMissed,
    CoalesceLatest,
    BoundedReplay { max_ticks: u32 },
}

impl TryFrom<CatchUpPolicy> for WireCatchUpPolicy {
    type Error = ReminderMetadataError;

    fn try_from(value: CatchUpPolicy) -> Result<Self, Self::Error> {
        match value {
            CatchUpPolicy::SkipMissed => Ok(Self::SkipMissed),
            CatchUpPolicy::CoalesceLatest => Ok(Self::CoalesceLatest),
            CatchUpPolicy::BoundedReplay { max_ticks } => {
                let Ok(bounded) = u32::try_from(max_ticks.get()) else {
                    return Err(ReminderMetadataError::ReplayLimitOverflow);
                };
                Ok(Self::BoundedReplay { max_ticks: bounded })
            }
        }
    }
}

impl TryFrom<WireCatchUpPolicy> for CatchUpPolicy {
    type Error = String;

    fn try_from(value: WireCatchUpPolicy) -> Result<Self, Self::Error> {
        match value {
            WireCatchUpPolicy::SkipMissed => Ok(Self::SkipMissed),
            WireCatchUpPolicy::CoalesceLatest => Ok(Self::CoalesceLatest),
            WireCatchUpPolicy::BoundedReplay { max_ticks } => {
                let Ok(raw) = usize::try_from(max_ticks) else {
                    return Err(format!(
                        "bounded replay max_ticks {max_ticks} exceeds usize"
                    ));
                };
                let bounded = NonZeroUsize::new(raw)
                    .ok_or_else(|| "bounded replay max_ticks cannot be zero".to_owned())?;
                Ok(Self::BoundedReplay { max_ticks: bounded })
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum WireReminderSchedule {
    Once {
        due_unix_millis: u64,
    },
    Periodic {
        first_unix_millis: u64,
        interval_ms: u64,
        catch_up: WireCatchUpPolicy,
    },
}

impl TryFrom<ReminderSchedule> for WireReminderSchedule {
    type Error = ReminderMetadataError;

    fn try_from(value: ReminderSchedule) -> Result<Self, Self::Error> {
        match value {
            ReminderSchedule::Once { due } => Ok(Self::Once {
                due_unix_millis: due.unix_millis(),
            }),
            ReminderSchedule::Periodic {
                first,
                interval_ms,
                catch_up,
            } => Ok(Self::Periodic {
                first_unix_millis: first.unix_millis(),
                interval_ms: interval_ms.get(),
                catch_up: catch_up.try_into()?,
            }),
        }
    }
}

impl TryFrom<WireReminderSchedule> for ReminderSchedule {
    type Error = String;

    fn try_from(value: WireReminderSchedule) -> Result<Self, Self::Error> {
        match value {
            WireReminderSchedule::Once { due_unix_millis } => Ok(Self::Once {
                due: PersistentTimestamp::from_unix_millis(due_unix_millis),
            }),
            WireReminderSchedule::Periodic {
                first_unix_millis,
                interval_ms,
                catch_up,
            } => {
                let interval_ms = NonZeroU64::new(interval_ms)
                    .ok_or_else(|| "periodic reminder interval_ms cannot be zero".to_owned())?;
                Ok(Self::Periodic {
                    first: PersistentTimestamp::from_unix_millis(first_unix_millis),
                    interval_ms,
                    catch_up: catch_up.try_into()?,
                })
            }
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum ReminderMutationHeader {
    Upsert {
        id_range: ByteRange,
        schedule: WireReminderSchedule,
        payload_range: ByteRange,
    },
    Cancel {
        id_range: ByteRange,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReminderMutationsHeader {
    origin_scope: ScopeHeader,
    mutations: Vec<ReminderMutationHeader>,
}

/// Encode a non-empty batch of reminder drafts into one validated native `Metadata` frame.
pub(crate) fn encode_reminder_mutations_metadata(
    origin_scope: &OwnedStreamScope,
    drafts: &[ReminderDraft],
) -> Result<Metadata, ReminderMetadataError> {
    let mut blob_buf = Vec::new();
    let encoded_origin = ScopeHeader::encode(origin_scope, &mut blob_buf)?;
    let mut mutations = Vec::with_capacity(drafts.len());
    for draft in drafts {
        match draft.as_mutation() {
            ReminderMutation::Upsert {
                key,
                schedule,
                payload,
            } => {
                let id_range = append_blob(&mut blob_buf, key)?;
                let wire_schedule = WireReminderSchedule::try_from(schedule)?;
                let payload_range = append_blob(&mut blob_buf, payload)?;
                mutations.push(ReminderMutationHeader::Upsert {
                    id_range,
                    schedule: wire_schedule,
                    payload_range,
                });
            }
            ReminderMutation::Cancel { key } => {
                let id_range = append_blob(&mut blob_buf, key)?;
                mutations.push(ReminderMutationHeader::Cancel { id_range });
            }
        }
    }
    let header = ReminderMutationsHeader {
        origin_scope: encoded_origin,
        mutations,
    };
    let header_json =
        serde_json::to_vec(&header).map_err(ReminderMetadataError::HeaderSerialize)?;
    // Place guaranteed-non-empty JSON header in `metadata` and potentially-empty raw bytes in `payload`.
    let metadata_slot =
        Metadata::from_bytes(Bytes::from(header_json)).map_err(ReminderMetadataError::Value)?;
    let payload_slot =
        Payload::from_bytes(Bytes::from(blob_buf)).map_err(ReminderMetadataError::Value)?;
    let frame = wire::encode_frame(
        SchemaVersion::INITIAL,
        &EventType::from_static_str(REMINDER_MUTATIONS_EVENT_TYPE),
        &payload_slot,
        Some(&metadata_slot),
    )
    .map_err(ReminderMetadataError::Wire)?;
    Metadata::from_bytes(frame.value).map_err(ReminderMetadataError::Value)
}

pub(super) enum DecodedReminderMutation {
    Upsert {
        id: Arc<[u8]>,
        schedule: ReminderSchedule,
        payload: Arc<[u8]>,
    },
    Cancel {
        id: Arc<[u8]>,
    },
}

fn range_to_usize(range: Range<u32>) -> Range<usize> {
    usize::try_from(range.start).expect("decoded frame start fits usize")
        ..usize::try_from(range.end).expect("decoded frame end fits usize")
}

/// Decode event metadata if it carries a Bombay reminder-mutation batch.
///
/// Non-reminder metadata (not a wire frame or a different `event_type`, including outbox intents)
/// returns `Ok(None)`. Once `event_type == "bombay.durable.reminder-mutations"`, any structural
/// error returns `Err`.
pub(super) fn decode_reminder_mutations_metadata(
    meta: &[u8],
    expected_scope: &OwnedStreamScope,
) -> Result<Option<Vec<DecodedReminderMutation>>, String> {
    let Ok(frame) = wire::decode_frame(meta) else {
        return Ok(None);
    };
    let event_type = &meta[range_to_usize(frame.offsets.event_type)];
    if event_type != REMINDER_MUTATIONS_EVENT_TYPE.as_bytes() {
        return Ok(None);
    }
    if frame.schema_version != SchemaVersion::INITIAL {
        return Err(format!(
            "unsupported reminder-mutations schema version {}",
            frame.schema_version.get()
        ));
    }
    let Some(header_range) = frame.offsets.metadata else {
        return Err("reminder-mutations frame missing metadata header".to_owned());
    };
    let header_bytes = &meta[range_to_usize(header_range)];
    let blob_bytes = &meta[range_to_usize(frame.offsets.payload)];
    let header: ReminderMutationsHeader = serde_json::from_slice(header_bytes)
        .map_err(|cause| format!("invalid reminder-mutations header json: {cause}"))?;
    let origin_scope = header.origin_scope.decode(blob_bytes)?;
    if &origin_scope != expected_scope {
        return Err(format!(
            "reminder-mutations scope ({}/{}/{:?}) does not match stream scope ({}/{}/{:?})",
            origin_scope.deployment(),
            origin_scope.family(),
            origin_scope.entity_id(),
            expected_scope.deployment(),
            expected_scope.family(),
            expected_scope.entity_id()
        ));
    }
    if header.mutations.is_empty() {
        return Err("reminder-mutations header contains zero mutations".to_owned());
    }
    let mut decoded = Vec::with_capacity(header.mutations.len());
    for entry in header.mutations {
        match entry {
            ReminderMutationHeader::Upsert {
                id_range,
                schedule,
                payload_range,
            } => {
                let id: Arc<[u8]> = Arc::from(id_range.slice(blob_bytes)?);
                let schedule = ReminderSchedule::try_from(schedule)?;
                let key = OwnedReminderKey::new(origin_scope.clone(), Arc::clone(&id));
                let _validated =
                    OwnedReminderHead::scheduled(key, ReminderGeneration::FIRST, schedule)
                        .map_err(|limit| {
                            format!("invalid reminder schedule replay limit: {limit:?}")
                        })?;
                let payload = Arc::from(payload_range.slice(blob_bytes)?);
                decoded.push(DecodedReminderMutation::Upsert {
                    id,
                    schedule,
                    payload,
                });
            }
            ReminderMutationHeader::Cancel { id_range } => {
                let id = Arc::from(id_range.slice(blob_bytes)?);
                decoded.push(DecodedReminderMutation::Cancel { id });
            }
        }
    }
    Ok(Some(decoded))
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum WireReminderCursor {
    Waiting { next: u64 },
    Replay { next: u64, through: u64 },
    Complete { last: u64 },
}

impl From<ReminderCursor> for WireReminderCursor {
    fn from(value: ReminderCursor) -> Self {
        match value {
            ReminderCursor::Waiting { next } => Self::Waiting { next },
            ReminderCursor::Replay { next, through } => Self::Replay { next, through },
            ReminderCursor::Complete { last } => Self::Complete { last },
        }
    }
}

impl From<WireReminderCursor> for ReminderCursor {
    fn from(value: WireReminderCursor) -> Self {
        match value {
            WireReminderCursor::Waiting { next } => Self::Waiting { next },
            WireReminderCursor::Replay { next, through } => Self::Replay { next, through },
            WireReminderCursor::Complete { last } => Self::Complete { last },
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum WireReminderSlotKind {
    Claimed {
        sequence: u64,
        through: u64,
        command_generation: u64,
        epoch: u64,
    },
    Cursor(WireReminderCursor),
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReminderSlotHeader {
    slot_index: u64,
    generation: u64,
    kind: WireReminderSlotKind,
}

/// Encode one dense monotonic reminder transition slot (`Claimed` or `Cursor`) into a native
/// `CommandOutcome` wire frame with JSON header in `metadata` and verbatim `original` (or empty)
/// bytes in `payload`.
pub(super) fn encode_reminder_slot(
    slot_index: u64,
    generation: ReminderGeneration,
    progress: &OwnedReminderProgress,
) -> Result<CommandOutcome, String> {
    if slot_index == 0 {
        return Err("reminder-slot cannot store slot_index 0".to_owned());
    }
    let (kind, payload_bytes): (WireReminderSlotKind, &[u8]) = match progress {
        OwnedReminderProgress::Claimed(claim) => {
            let pending = claim.pending();
            (
                WireReminderSlotKind::Claimed {
                    sequence: pending.sequence(),
                    through: pending.through(),
                    command_generation: pending.command_generation().get().get(),
                    epoch: pending.epoch().get().get(),
                },
                claim.original(),
            )
        }
        OwnedReminderProgress::Cursor(cursor) => {
            (WireReminderSlotKind::Cursor((*cursor).into()), &[])
        }
    };
    let header = ReminderSlotHeader {
        slot_index,
        generation: generation.get().get(),
        kind,
    };
    let header_json = serde_json::to_vec(&header)
        .map_err(|cause| format!("unable to serialize reminder-slot header: {cause}"))?;
    let metadata_slot = Metadata::from_bytes(Bytes::from(header_json))
        .map_err(|cause| format!("reminder-slot header invalid: {cause}"))?;
    let payload_slot = Payload::from_bytes(Bytes::copy_from_slice(payload_bytes))
        .map_err(|cause| format!("reminder-slot payload invalid: {cause}"))?;
    let frame = wire::encode_frame(
        SchemaVersion::INITIAL,
        &EventType::from_static_str(REMINDER_SLOT_EVENT_TYPE),
        &payload_slot,
        Some(&metadata_slot),
    )
    .map_err(|cause| format!("reminder-slot wire encode failed: {cause}"))?;
    let outcome_payload = Payload::from_bytes(frame.value)
        .map_err(|cause| format!("reminder-slot outcome invalid: {cause}"))?;
    Ok(CommandOutcome {
        schema: SchemaVersion::INITIAL,
        payload: outcome_payload,
    })
}

/// Decode and validate one reminder transition slot against `(slot_index, generation, key, schedule)`
/// through Layer 2a [`OwnedReminderHead::restore`].
pub(super) fn decode_reminder_slot(
    outcome: &CommandOutcome,
    expected_slot_index: u64,
    expected_generation: ReminderGeneration,
    key: &OwnedReminderKey,
    schedule: ReminderSchedule,
) -> Result<OwnedReminderProgress, String> {
    if outcome.schema != SchemaVersion::INITIAL {
        return Err(format!(
            "unsupported reminder-slot outcome schema {}",
            outcome.schema.get()
        ));
    }
    let raw = outcome.payload.as_slice();
    let frame = wire::decode_frame(raw)
        .map_err(|cause: DecodeError| format!("corrupt reminder-slot frame: {cause}"))?;
    if frame.schema_version != SchemaVersion::INITIAL {
        return Err(format!(
            "unsupported reminder-slot frame schema {}",
            frame.schema_version.get()
        ));
    }
    if &raw[range_to_usize(frame.offsets.event_type)] != REMINDER_SLOT_EVENT_TYPE.as_bytes() {
        return Err("unexpected reminder-slot event type".to_owned());
    }
    let Some(header_range) = frame.offsets.metadata else {
        return Err("reminder-slot frame missing metadata header".to_owned());
    };
    let header: ReminderSlotHeader = serde_json::from_slice(&raw[range_to_usize(header_range)])
        .map_err(|cause| format!("invalid reminder-slot header json: {cause}"))?;
    if header.slot_index != expected_slot_index || header.slot_index == 0 {
        return Err(format!(
            "reminder-slot index mismatch: expected {expected_slot_index}, got {}",
            header.slot_index
        ));
    }
    if header.generation != expected_generation.get().get() {
        return Err(format!(
            "reminder-slot generation mismatch: expected {}, got {}",
            expected_generation.get(),
            header.generation
        ));
    }
    let payload_bytes = &raw[range_to_usize(frame.offsets.payload)];
    let progress = match header.kind {
        WireReminderSlotKind::Claimed {
            sequence,
            through,
            command_generation,
            epoch,
        } => {
            let command_generation = NonZeroU64::new(command_generation)
                .map(CommandGeneration::new)
                .ok_or_else(|| "reminder-slot Claimed has zero command_generation".to_owned())?;
            let epoch = NonZeroU64::new(epoch)
                .map(HostingEpoch::new)
                .ok_or_else(|| "reminder-slot Claimed has zero epoch".to_owned())?;
            let pending = ReminderPending::new(sequence, through, command_generation, epoch);
            OwnedReminderProgress::Claimed(OwnedReminderClaim::new(pending, payload_bytes))
        }
        WireReminderSlotKind::Cursor(cursor) => {
            if !payload_bytes.is_empty() {
                return Err("reminder-slot Cursor must carry empty payload bytes".to_owned());
            }
            OwnedReminderProgress::Cursor(cursor.into())
        }
    };
    let _validated =
        OwnedReminderHead::restore(key.clone(), expected_generation, schedule, progress.clone())
            .map_err(|cause| {
                format!("reminder-slot at index {expected_slot_index} violates schedule: {cause}")
            })?;
    Ok(progress)
}
