//! Signatures by an identifier whose current keys its key event log establishes.

use bytes::Bytes;
use cesr::core::indexer::IndexerBuilder;
use cesr::core::primitives::{Number, Siger};
use cesr_stream::FrameLimits;
use keri::{Authority, KeyState, Rejection, Signed};
use keri_codec::{EventMessage, EventMessageError, JsonLimits, MessageLimits};

use crate::domain::auth::{AidSignature, AidSignatureRefusal, MAX_TRANSPORT_BINDING_BYTES};

/// Signatures of one event or statement.
const MAX_SIGNATURES: usize = 64;

const LIMITS: MessageLimits = MessageLimits::new(
    FrameLimits {
        max_body_bytes: MAX_TRANSPORT_BINDING_BYTES,
        max_attachment_bytes: MAX_TRANSPORT_BINDING_BYTES,
        max_attachment_groups: 8,
        max_group_elements: MAX_SIGNATURES,
        max_signatures: MAX_SIGNATURES,
        max_nested_groups: 8,
        max_nesting_depth: 4,
    },
    JsonLimits::new(1_024, 16),
);

/// Why a key event log does not establish its identifier's current keys.
#[derive(Debug, thiserror::Error)]
pub(super) enum KeyLogRefusal {
    #[error("the log has {actual} bytes; at most {MAX_TRANSPORT_BINDING_BYTES} are read")]
    TooLarge { actual: usize },
    #[error("the log has no events")]
    Empty,
    #[error("the log cannot be read")]
    Malformed(#[from] EventMessageError),
    /// Also an event that needs evidence the log does not hold, such as a delegation.
    #[error("the log has an event that is not accepted")]
    Rejected(#[from] Rejection),
    #[error("the log is that of another identifier")]
    OtherIdentifier,
    /// The keys it establishes may have been rotated away since.
    #[error("the log ends before event {observed:?}, which this node has seen")]
    RolledBack { observed: Number },
    #[error("the log has another event {at:?} than the one this node has seen")]
    Duplicitous { at: Number },
}

impl From<KeyLogRefusal> for AidSignatureRefusal {
    fn from(refusal: KeyLogRefusal) -> Self {
        Self::KeyEvents(Box::new(refusal))
    }
}

/// Verify one or more concatenated qualified Base64 indexed signatures by the keys and the
/// threshold that `key_events`, a complete key event log, leave `claimed.signer` with.
pub(super) fn verify_established(
    claimed: AidSignature<'_>,
    key_events: &Bytes,
) -> Result<(), AidSignatureRefusal> {
    let messages = parse(key_events)?;
    let state = replay(&messages)?;
    if *state.prefix() != *claimed.signer.as_ref() {
        return Err(KeyLogRefusal::OtherIdentifier.into());
    }
    let signatures = indexed(claimed.signature)?;
    match Authority::new(state.keys(), state.threshold()).verify(claimed.message, &signatures) {
        Ok(_verified) => Ok(()),
        Err(_unsatisfied) => Err(AidSignatureRefusal::Mismatch),
    }
}

pub(super) fn parse(key_events: &[u8]) -> Result<Vec<EventMessage<'_>>, KeyLogRefusal> {
    if key_events.len() > MAX_TRANSPORT_BINDING_BYTES {
        return Err(KeyLogRefusal::TooLarge {
            actual: key_events.len(),
        });
    }
    let mut messages = Vec::new();
    let mut rest = key_events;
    while !rest.is_empty() {
        let (message, following) = EventMessage::parse(rest, LIMITS)?;
        messages.push(message);
        rest = following;
    }
    Ok(messages)
}

/// The key state after every event, each verified against the one before it.
fn replay<'log>(messages: &'log [EventMessage<'log>]) -> Result<KeyState<'log>, KeyLogRefusal> {
    let (inception, later) = messages.split_first().ok_or(KeyLogRefusal::Empty)?;
    let inception = KeyState::incept(&Signed::from(inception))?;
    later
        .iter()
        .try_fold(inception, |state, event| state.ingest(&Signed::from(event)))
        .map_err(KeyLogRefusal::from)
}

fn indexed(signature: &[u8]) -> Result<Vec<Siger<'static>>, AidSignatureRefusal> {
    let mut signatures = Vec::new();
    let mut rest = signature;
    while !rest.is_empty() {
        if signatures.len() == MAX_SIGNATURES {
            return Err(AidSignatureRefusal::Mismatch);
        }
        let (indexed, consumed) = IndexerBuilder::new()
            .from_qb64(rest)
            .map_err(|_malformed| AidSignatureRefusal::Mismatch)?;
        signatures.push(Siger::new(indexed));
        rest = rest.get(consumed..).unwrap_or_default();
    }
    Ok(signatures)
}
