//! Canonical byte layouts, disjoint `CommandKey` derivations, and compact `mnesis-store` wire
//! framing for outbox intent batches and checkpoint heads (`OUT-01`, `OUT-04`, `OUT-05`).

use core::num::{NonZeroU64, NonZeroU128};
use core::ops::Range;
use std::sync::Arc;

use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::{CommandKey, CommandOutcome};
use mnesis_store::wire::{self, DecodeError, WireError};
use mnesis_store::{EventType, Metadata, Payload, SchemaVersion, StreamKey, ValueError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::ports::outbox::{
    CommandGeneration, CommandId, ExternalEffectContract, HostingEpoch, OutboxDraft,
    OutboxProgress, OutboxQuarantine, OutboxTime, OwnedDeliveryToken, OwnedOutboxHead,
    OwnedOutboxIntent, OwnedOutboxRoute, OwnedOutboxStamp, OwnedStreamScope, PriorPublication,
    PublicationAck, PublicationConfirmation,
};

pub(crate) const OUTBOX_INTENTS_EVENT_TYPE: &str = "bombay.durable.outbox-intents";
const OUTBOX_HEAD_EVENT_TYPE: &str = "bombay.durable.outbox-head";
const OUTBOX_HEAD_ID_DOMAIN: &[u8] = b"bombay/durable/outbox-head-id/v1\0";
const OUTBOX_HEAD_SLOT_DOMAIN: &[u8] = b"bombay/durable/outbox-head-slot/v1\0";
const OUTBOX_DELIVERY_ID_DOMAIN: &[u8] = b"bombay/durable/outbox-delivery-id/v1\0";
const OUTBOX_DELIVERY_FP_DOMAIN: &[u8] = b"bombay/durable/outbox-delivery-fp/v1\0";
pub(crate) const OUTBOX_HEAD_NAMESPACE_TAG: u8 = 0x02;
pub(crate) const OUTBOX_DELIVERY_NAMESPACE_TAG: u8 = 0x03;
const ROUTE_TAG_DURABLE: u8 = 0x01;
const ROUTE_TAG_EXTERNAL: u8 = 0x02;
const ACK_TAG_TRANSPORT_ACCEPTED: u8 = 0x01;
const ACK_TAG_RECIPIENT_COMMITTED: u8 = 0x02;
const CONTRACT_TAG_IDEMPOTENT: u8 = 0x01;
const CONTRACT_TAG_RECONCILED: u8 = 0x02;

/// Failure encoding outbox intent batch metadata for an atomic command commit (`OUT-01`).
#[derive(Debug, thiserror::Error)]
pub enum OutboxMetadataError {
    /// Combined raw binary blobs exceeded the `u32` offset range.
    #[error("outbox intent binary blob exceeds u32 offset bounds")]
    BlobOverflow,
    /// The JSON header failed to serialize.
    #[error("unable to serialize outbox intent metadata header")]
    HeaderSerialize(#[source] serde_json::Error),
    /// A frame slot failed native `mnesis-store` value validation.
    #[error("outbox intent metadata violates native value bounds")]
    Value(#[source] ValueError),
    /// Native wire framing failed to pack the intent batch.
    #[error("outbox intent batch does not fit one native wire frame")]
    Wire(#[source] WireError),
}

fn push_len_prefixed(buf: &mut Vec<u8>, bytes: &[u8]) {
    buf.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
    buf.extend_from_slice(bytes);
}

pub(crate) fn canonical_token_bytes(token: &OwnedDeliveryToken) -> Vec<u8> {
    let scope = token.origin_scope();
    let capacity = 3 * 8
        + scope.deployment().len()
        + scope.family().len()
        + scope.entity_id().len()
        + 8
        + 16
        + 4;
    let mut out = Vec::with_capacity(capacity);
    push_len_prefixed(&mut out, scope.deployment().as_bytes());
    push_len_prefixed(&mut out, scope.family().as_bytes());
    push_len_prefixed(&mut out, scope.entity_id());
    out.extend_from_slice(
        &token
            .origin_command()
            .generation()
            .get()
            .get()
            .to_be_bytes(),
    );
    out.extend_from_slice(&token.origin_command().discriminator().get().to_be_bytes());
    out.extend_from_slice(&token.ordinal().to_be_bytes());
    out
}

pub(crate) fn canonical_drafts_bytes(drafts: &[OutboxDraft]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(drafts.len() as u64).to_be_bytes());
    for draft in drafts {
        match draft.route() {
            OwnedOutboxRoute::Durable {
                recipient,
                acknowledgement,
            } => {
                out.push(ROUTE_TAG_DURABLE);
                push_len_prefixed(&mut out, recipient.deployment().as_bytes());
                push_len_prefixed(&mut out, recipient.family().as_bytes());
                push_len_prefixed(&mut out, recipient.entity_id());
                out.push(match acknowledgement {
                    PublicationAck::TransportAccepted => ACK_TAG_TRANSPORT_ACCEPTED,
                    PublicationAck::RecipientCommitted => ACK_TAG_RECIPIENT_COMMITTED,
                });
                push_len_prefixed(&mut out, draft.payload());
            }
            OwnedOutboxRoute::External {
                destination,
                contract,
            } => {
                out.push(ROUTE_TAG_EXTERNAL);
                push_len_prefixed(&mut out, destination);
                out.push(match contract {
                    ExternalEffectContract::Idempotent => CONTRACT_TAG_IDEMPOTENT,
                    ExternalEffectContract::Reconciled => CONTRACT_TAG_RECONCILED,
                });
                push_len_prefixed(&mut out, draft.payload());
            }
        }
    }
    out
}

pub(crate) fn canonical_command_with_outbox_bytes(
    payload: &[u8],
    drafts: &[OutboxDraft],
) -> Vec<u8> {
    let drafts_bytes = canonical_drafts_bytes(drafts);
    let mut out = Vec::with_capacity(8 + payload.len() + drafts_bytes.len());
    push_len_prefixed(&mut out, payload);
    out.extend_from_slice(&drafts_bytes);
    out
}

pub(crate) fn canonical_outbox_delivery_bytes(
    token: &OwnedDeliveryToken,
    payload: &[u8],
) -> Vec<u8> {
    let token_bytes = canonical_token_bytes(token);
    let mut out = Vec::with_capacity(8 + token_bytes.len() + payload.len());
    push_len_prefixed(&mut out, &token_bytes);
    out.extend_from_slice(payload);
    out
}

pub(crate) fn outbox_delivery_command_id(token: &OwnedDeliveryToken) -> [u8; 32] {
    let token_bytes = canonical_token_bytes(token);
    let mut digest = Sha256::new();
    digest.update(OUTBOX_DELIVERY_ID_DOMAIN);
    digest.update(&token_bytes);
    let mut id: [u8; 32] = digest.finalize().into();
    id[0] = OUTBOX_DELIVERY_NAMESPACE_TAG;
    id
}

pub(crate) fn outbox_delivery_command_key(
    recipient_stream: &StreamKey,
    token: &OwnedDeliveryToken,
    payload: &[u8],
) -> CommandKey {
    let id = outbox_delivery_command_id(token);
    let token_bytes = canonical_token_bytes(token);
    let stream_bytes = recipient_stream.as_bytes();
    let mut digest = Sha256::new();
    digest.update(OUTBOX_DELIVERY_FP_DOMAIN);
    digest.update((stream_bytes.len() as u64).to_be_bytes());
    digest.update(stream_bytes);
    digest.update(&token_bytes);
    digest.update(payload);
    CommandKey {
        id,
        fingerprint: digest.finalize().into(),
    }
}

pub(super) fn outbox_head_key(
    stream: &StreamKey,
    token: &OwnedDeliveryToken,
    revision: u64,
) -> CommandKey {
    let token_bytes = canonical_token_bytes(token);
    let mut id_digest = Sha256::new();
    id_digest.update(OUTBOX_HEAD_ID_DOMAIN);
    id_digest.update(&token_bytes);
    id_digest.update(revision.to_be_bytes());
    let mut id: [u8; 32] = id_digest.finalize().into();
    id[0] = OUTBOX_HEAD_NAMESPACE_TAG;

    let stream_bytes = stream.as_bytes();
    let mut fp_digest = Sha256::new();
    fp_digest.update(OUTBOX_HEAD_SLOT_DOMAIN);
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

fn append_blob(blob: &mut Vec<u8>, bytes: &[u8]) -> Result<ByteRange, OutboxMetadataError> {
    let Ok(start) = u32::try_from(blob.len()) else {
        return Err(OutboxMetadataError::BlobOverflow);
    };
    let Ok(len) = u32::try_from(bytes.len()) else {
        return Err(OutboxMetadataError::BlobOverflow);
    };
    let end = start
        .checked_add(len)
        .ok_or(OutboxMetadataError::BlobOverflow)?;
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
    fn encode(scope: &OwnedStreamScope, blob: &mut Vec<u8>) -> Result<Self, OutboxMetadataError> {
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

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CommandIdHeader {
    generation: u64,
    discriminator: u128,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum WirePublicationAck {
    TransportAccepted,
    RecipientCommitted,
}

impl From<PublicationAck> for WirePublicationAck {
    fn from(value: PublicationAck) -> Self {
        match value {
            PublicationAck::TransportAccepted => Self::TransportAccepted,
            PublicationAck::RecipientCommitted => Self::RecipientCommitted,
        }
    }
}

impl From<WirePublicationAck> for PublicationAck {
    fn from(value: WirePublicationAck) -> Self {
        match value {
            WirePublicationAck::TransportAccepted => Self::TransportAccepted,
            WirePublicationAck::RecipientCommitted => Self::RecipientCommitted,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum WireExternalContract {
    Idempotent,
    Reconciled,
}

impl From<ExternalEffectContract> for WireExternalContract {
    fn from(value: ExternalEffectContract) -> Self {
        match value {
            ExternalEffectContract::Idempotent => Self::Idempotent,
            ExternalEffectContract::Reconciled => Self::Reconciled,
        }
    }
}

impl From<WireExternalContract> for ExternalEffectContract {
    fn from(value: WireExternalContract) -> Self {
        match value {
            WireExternalContract::Idempotent => Self::Idempotent,
            WireExternalContract::Reconciled => Self::Reconciled,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum RouteHeader {
    Durable {
        recipient: ScopeHeader,
        acknowledgement: WirePublicationAck,
    },
    External {
        destination_range: ByteRange,
        contract: WireExternalContract,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IntentEntryHeader {
    ordinal: u32,
    route_header: RouteHeader,
    payload_range: ByteRange,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OutboxIntentsHeader {
    epoch: u64,
    origin_scope: ScopeHeader,
    origin_command: CommandIdHeader,
    intents: Vec<IntentEntryHeader>,
}

/// Encode a non-empty batch of outbox drafts into one validated native `Metadata` frame.
pub(crate) fn encode_outbox_intents_metadata(
    origin_scope: &OwnedStreamScope,
    origin_command: CommandId,
    epoch: HostingEpoch,
    drafts: &[OutboxDraft],
) -> Result<Metadata, OutboxMetadataError> {
    let mut blob_buf = Vec::new();
    let encoded_origin = ScopeHeader::encode(origin_scope, &mut blob_buf)?;
    let mut intents = Vec::with_capacity(drafts.len());
    for (idx, draft) in drafts.iter().enumerate() {
        let Ok(ordinal) = u32::try_from(idx) else {
            return Err(OutboxMetadataError::BlobOverflow);
        };
        let route_header = match draft.route() {
            OwnedOutboxRoute::Durable {
                recipient,
                acknowledgement,
            } => RouteHeader::Durable {
                recipient: ScopeHeader::encode(recipient, &mut blob_buf)?,
                acknowledgement: (*acknowledgement).into(),
            },
            OwnedOutboxRoute::External {
                destination,
                contract,
            } => RouteHeader::External {
                destination_range: append_blob(&mut blob_buf, destination)?,
                contract: (*contract).into(),
            },
        };
        let payload_range = append_blob(&mut blob_buf, draft.payload())?;
        intents.push(IntentEntryHeader {
            ordinal,
            route_header,
            payload_range,
        });
    }
    let header = OutboxIntentsHeader {
        epoch: epoch.get().get(),
        origin_scope: encoded_origin,
        origin_command: CommandIdHeader {
            generation: origin_command.generation().get().get(),
            discriminator: origin_command.discriminator().get(),
        },
        intents,
    };
    let header_json = serde_json::to_vec(&header).map_err(OutboxMetadataError::HeaderSerialize)?;
    // Place guaranteed-non-empty JSON header in `metadata` and potentially-empty raw bytes in `payload`.
    let metadata_slot =
        Metadata::from_bytes(Bytes::from(header_json)).map_err(OutboxMetadataError::Value)?;
    let payload_slot =
        Payload::from_bytes(Bytes::from(blob_buf)).map_err(OutboxMetadataError::Value)?;
    let frame = wire::encode_frame(
        SchemaVersion::INITIAL,
        &EventType::from_static_str(OUTBOX_INTENTS_EVENT_TYPE),
        &payload_slot,
        Some(&metadata_slot),
    )
    .map_err(OutboxMetadataError::Wire)?;
    Metadata::from_bytes(frame.value).map_err(OutboxMetadataError::Value)
}

pub(super) struct DecodedIntentBatch {
    pub(super) epoch: HostingEpoch,
    pub(super) intents: Vec<OwnedOutboxIntent>,
}

fn range_to_usize(range: Range<u32>) -> Range<usize> {
    usize::try_from(range.start).expect("decoded frame start fits usize")
        ..usize::try_from(range.end).expect("decoded frame end fits usize")
}

/// Decode event metadata if it carries a Bombay outbox-intent batch.
///
/// Non-Bombay user/test metadata (not a wire frame or a different `event_type`) returns `Ok(None)`.
/// Once `event_type == "bombay.durable.outbox-intents"`, any structural error returns `Err`.
pub(super) fn decode_outbox_intents_metadata(
    meta: &[u8],
    expected_origin: &OwnedStreamScope,
) -> Result<Option<DecodedIntentBatch>, String> {
    let Ok(frame) = wire::decode_frame(meta) else {
        return Ok(None);
    };
    let event_type = &meta[range_to_usize(frame.offsets.event_type)];
    if event_type != OUTBOX_INTENTS_EVENT_TYPE.as_bytes() {
        return Ok(None);
    }
    if frame.schema_version != SchemaVersion::INITIAL {
        return Err(format!(
            "unsupported outbox-intents schema version {}",
            frame.schema_version.get()
        ));
    }
    let Some(header_range) = frame.offsets.metadata else {
        return Err("outbox-intents frame missing metadata header".to_owned());
    };
    let header_bytes = &meta[range_to_usize(header_range)];
    let blob_bytes = &meta[range_to_usize(frame.offsets.payload)];
    let header: OutboxIntentsHeader = serde_json::from_slice(header_bytes)
        .map_err(|cause| format!("invalid outbox-intents header json: {cause}"))?;
    let epoch = NonZeroU64::new(header.epoch)
        .map(HostingEpoch::new)
        .ok_or_else(|| "outbox-intents header has zero epoch".to_owned())?;
    let origin_scope = header.origin_scope.decode(blob_bytes)?;
    if &origin_scope != expected_origin {
        return Err(format!(
            "outbox-intents origin scope ({}/{}/{:?}) does not match stream origin ({}/{}/{:?})",
            origin_scope.deployment(),
            origin_scope.family(),
            origin_scope.entity_id(),
            expected_origin.deployment(),
            expected_origin.family(),
            expected_origin.entity_id()
        ));
    }
    let generation = NonZeroU64::new(header.origin_command.generation)
        .map(CommandGeneration::new)
        .ok_or_else(|| "outbox-intents header has zero command generation".to_owned())?;
    let discriminator = NonZeroU128::new(header.origin_command.discriminator)
        .ok_or_else(|| "outbox-intents header has zero command discriminator".to_owned())?;
    let origin_command = CommandId::new(generation, discriminator);
    if header.intents.is_empty() {
        return Err("outbox-intents header contains zero intents".to_owned());
    }
    let mut intents = Vec::with_capacity(header.intents.len());
    for (idx, entry) in header.intents.into_iter().enumerate() {
        let Ok(expected_ordinal) = u32::try_from(idx) else {
            return Err("outbox-intents ordinal overflow".to_owned());
        };
        if entry.ordinal != expected_ordinal {
            return Err(format!(
                "outbox-intents ordinal mismatch: expected {expected_ordinal}, got {}",
                entry.ordinal
            ));
        }
        let route = match entry.route_header {
            RouteHeader::Durable {
                recipient,
                acknowledgement,
            } => OwnedOutboxRoute::Durable {
                recipient: recipient.decode(blob_bytes)?,
                acknowledgement: acknowledgement.into(),
            },
            RouteHeader::External {
                destination_range,
                contract,
            } => OwnedOutboxRoute::External {
                destination: Arc::from(destination_range.slice(blob_bytes)?),
                contract: contract.into(),
            },
        };
        let payload = entry.payload_range.slice(blob_bytes)?;
        let token = OwnedDeliveryToken::new(origin_scope.clone(), origin_command, entry.ordinal);
        intents.push(OwnedOutboxIntent::new(token, route, payload));
    }
    Ok(Some(DecodedIntentBatch { epoch, intents }))
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum WirePriorPublication {
    NoUnresolvedAttempt,
    Unresolved,
}

impl From<PriorPublication> for WirePriorPublication {
    fn from(value: PriorPublication) -> Self {
        match value {
            PriorPublication::NoUnresolvedAttempt => Self::NoUnresolvedAttempt,
            PriorPublication::Unresolved => Self::Unresolved,
        }
    }
}

impl From<WirePriorPublication> for PriorPublication {
    fn from(value: WirePriorPublication) -> Self {
        match value {
            WirePriorPublication::NoUnresolvedAttempt => Self::NoUnresolvedAttempt,
            WirePriorPublication::Unresolved => Self::Unresolved,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum WirePublicationConfirmation {
    TransportAccepted,
    RecipientCommitted,
    ExternalEffectConfirmed,
}

impl From<PublicationConfirmation> for WirePublicationConfirmation {
    fn from(value: PublicationConfirmation) -> Self {
        match value {
            PublicationConfirmation::TransportAccepted => Self::TransportAccepted,
            PublicationConfirmation::RecipientCommitted => Self::RecipientCommitted,
            PublicationConfirmation::ExternalEffectConfirmed => Self::ExternalEffectConfirmed,
        }
    }
}

impl From<WirePublicationConfirmation> for PublicationConfirmation {
    fn from(value: WirePublicationConfirmation) -> Self {
        match value {
            WirePublicationConfirmation::TransportAccepted => Self::TransportAccepted,
            WirePublicationConfirmation::RecipientCommitted => Self::RecipientCommitted,
            WirePublicationConfirmation::ExternalEffectConfirmed => Self::ExternalEffectConfirmed,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum WireOutboxQuarantine {
    Poison(WirePriorPublication),
    Unresolved,
    RevisionExhausted(WirePriorPublication),
}

impl From<OutboxQuarantine> for WireOutboxQuarantine {
    fn from(value: OutboxQuarantine) -> Self {
        match value {
            OutboxQuarantine::Poison(prior) => Self::Poison(prior.into()),
            OutboxQuarantine::Unresolved => Self::Unresolved,
            OutboxQuarantine::RevisionExhausted(prior) => Self::RevisionExhausted(prior.into()),
        }
    }
}

impl From<WireOutboxQuarantine> for OutboxQuarantine {
    fn from(value: WireOutboxQuarantine) -> Self {
        match value {
            WireOutboxQuarantine::Poison(prior) => Self::Poison(prior.into()),
            WireOutboxQuarantine::Unresolved => Self::Unresolved,
            WireOutboxQuarantine::RevisionExhausted(prior) => Self::RevisionExhausted(prior.into()),
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum WireOutboxProgress {
    Ready,
    Publishing(WirePriorPublication),
    RetryAt {
        due_unix_millis: u64,
        prior: WirePriorPublication,
    },
    Reconciling,
    Published(WirePublicationConfirmation),
    Quarantined(WireOutboxQuarantine),
    DeadLettered,
}

impl From<OutboxProgress> for WireOutboxProgress {
    fn from(value: OutboxProgress) -> Self {
        match value {
            OutboxProgress::Ready => Self::Ready,
            OutboxProgress::Publishing(prior) => Self::Publishing(prior.into()),
            OutboxProgress::RetryAt { due, prior } => Self::RetryAt {
                due_unix_millis: due.unix_millis(),
                prior: prior.into(),
            },
            OutboxProgress::Reconciling => Self::Reconciling,
            OutboxProgress::Published(conf) => Self::Published(conf.into()),
            OutboxProgress::Quarantined(q) => Self::Quarantined(q.into()),
            OutboxProgress::DeadLettered => Self::DeadLettered,
        }
    }
}

impl From<WireOutboxProgress> for OutboxProgress {
    fn from(value: WireOutboxProgress) -> Self {
        match value {
            WireOutboxProgress::Ready => Self::Ready,
            WireOutboxProgress::Publishing(prior) => Self::Publishing(prior.into()),
            WireOutboxProgress::RetryAt {
                due_unix_millis,
                prior,
            } => Self::RetryAt {
                due: OutboxTime::from_unix_millis(due_unix_millis),
                prior: prior.into(),
            },
            WireOutboxProgress::Reconciling => Self::Reconciling,
            WireOutboxProgress::Published(conf) => Self::Published(conf.into()),
            WireOutboxProgress::Quarantined(q) => Self::Quarantined(q.into()),
            WireOutboxProgress::DeadLettered => Self::DeadLettered,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OutboxHeadHeader {
    epoch: u64,
    revision: u64,
    progress: WireOutboxProgress,
    attempts: u32,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct DecodedHead {
    pub(super) epoch: HostingEpoch,
    pub(super) revision: u64,
    pub(super) progress: OutboxProgress,
    pub(super) attempts: u32,
}

impl DecodedHead {
    pub(super) fn to_owned_head(self, token: OwnedDeliveryToken) -> OwnedOutboxHead {
        OwnedOutboxHead::new(
            OwnedOutboxStamp::new(token, self.epoch, self.revision),
            self.progress,
        )
    }
}

pub(super) fn validate_checkpoint_head(
    revision: u64,
    progress: OutboxProgress,
    attempts: u32,
) -> Result<(), String> {
    if revision == 0 {
        return Err("outbox-head cannot store revision 0".to_owned());
    }
    if matches!(progress, OutboxProgress::Ready) {
        return Err(format!(
            "outbox-head cannot store Ready progress at revision {revision}"
        ));
    }
    if attempts == 0 {
        return Err(format!(
            "outbox-head requires attempts >= 1 at revision {revision}"
        ));
    }
    if matches!(
        progress,
        OutboxProgress::Quarantined(OutboxQuarantine::RevisionExhausted(_))
    ) && revision != u64::MAX
    {
        return Err(format!(
            "outbox-head RevisionExhausted requires revision {}, got {revision}",
            u64::MAX
        ));
    }
    Ok(())
}

pub(super) fn encode_outbox_head(
    epoch: HostingEpoch,
    revision: u64,
    progress: OutboxProgress,
    attempts: u32,
) -> Result<CommandOutcome, String> {
    validate_checkpoint_head(revision, progress, attempts)?;
    let header = OutboxHeadHeader {
        epoch: epoch.get().get(),
        revision,
        progress: progress.into(),
        attempts,
    };
    let json = serde_json::to_vec(&header)
        .map_err(|cause| format!("unable to serialize outbox-head header: {cause}"))?;
    let payload = Payload::from_bytes(Bytes::from(json))
        .map_err(|cause| format!("outbox-head payload invalid: {cause}"))?;
    let frame = wire::encode_frame(
        SchemaVersion::INITIAL,
        &EventType::from_static_str(OUTBOX_HEAD_EVENT_TYPE),
        &payload,
        None,
    )
    .map_err(|cause| format!("outbox-head wire encode failed: {cause}"))?;
    let outcome_payload = Payload::from_bytes(frame.value)
        .map_err(|cause| format!("outbox-head outcome invalid: {cause}"))?;
    Ok(CommandOutcome {
        schema: SchemaVersion::INITIAL,
        payload: outcome_payload,
    })
}

pub(super) fn decode_outbox_head(
    outcome: &CommandOutcome,
    expected_revision: u64,
) -> Result<DecodedHead, String> {
    if outcome.schema != SchemaVersion::INITIAL {
        return Err(format!(
            "unsupported outbox-head outcome schema {}",
            outcome.schema.get()
        ));
    }
    let raw = outcome.payload.as_slice();
    let frame = wire::decode_frame(raw)
        .map_err(|cause: DecodeError| format!("corrupt outbox-head frame: {cause}"))?;
    if frame.schema_version != SchemaVersion::INITIAL {
        return Err(format!(
            "unsupported outbox-head frame schema {}",
            frame.schema_version.get()
        ));
    }
    if &raw[range_to_usize(frame.offsets.event_type)] != OUTBOX_HEAD_EVENT_TYPE.as_bytes() {
        return Err("unexpected outbox-head event type".to_owned());
    }
    if frame.offsets.metadata.is_some() {
        return Err("outbox-head frame must not carry metadata".to_owned());
    }
    let header: OutboxHeadHeader =
        serde_json::from_slice(&raw[range_to_usize(frame.offsets.payload)])
            .map_err(|cause| format!("invalid outbox-head json: {cause}"))?;
    let epoch = NonZeroU64::new(header.epoch)
        .map(HostingEpoch::new)
        .ok_or_else(|| "outbox-head has zero epoch".to_owned())?;
    if header.revision != expected_revision || header.revision == 0 {
        return Err(format!(
            "outbox-head revision mismatch: slot expected {expected_revision}, got {}",
            header.revision
        ));
    }
    let progress: OutboxProgress = header.progress.into();
    validate_checkpoint_head(header.revision, progress, header.attempts)?;
    Ok(DecodedHead {
        epoch,
        revision: header.revision,
        progress,
        attempts: header.attempts,
    })
}
