//! Pure Layer 2b deterministic canonical reminder command bytes codec.
//!
//! Binds `(key, generation, sequence, due, payload)` injectively into `ReminderClaim::original`
//! using length-prefixed big-endian encoding with zero `serde` dependencies (`ADR 0001`).

use std::num::NonZeroU64;
use std::sync::Arc;

use super::{OwnedReminderKey, OwnedStreamScope, PersistentTimestamp, ReminderGeneration};

const CANONICAL_REMINDER_COMMAND_PREFIX: &[u8] = b"bombay/durable/reminder-command/v1\0";

/// Encode the deterministic canonical command bytes for one claimed reminder firing:
/// `b"bombay/durable/reminder-command/v1\0" || lp(deployment) || lp(family) || lp(entity_id)
///  || lp(reminder_id) || be64(generation) || be64(sequence) || be64(due_ms) || lp(payload)`.
#[must_use]
pub fn canonical_reminder_command_bytes(
    key: &OwnedReminderKey,
    generation: ReminderGeneration,
    sequence: u64,
    due: PersistentTimestamp,
    payload: &[u8],
) -> Vec<u8> {
    let deployment = key.scope().deployment().as_bytes();
    let family = key.scope().family().as_bytes();
    let entity_id = key.scope().entity_id();
    let reminder_id = key.id();

    let capacity = CANONICAL_REMINDER_COMMAND_PREFIX
        .len()
        .saturating_add(8 * 8)
        .saturating_add(deployment.len())
        .saturating_add(family.len())
        .saturating_add(entity_id.len())
        .saturating_add(reminder_id.len())
        .saturating_add(payload.len());
    let mut out = Vec::with_capacity(capacity);
    out.extend_from_slice(CANONICAL_REMINDER_COMMAND_PREFIX);
    push_len_prefixed(&mut out, deployment);
    push_len_prefixed(&mut out, family);
    push_len_prefixed(&mut out, entity_id);
    push_len_prefixed(&mut out, reminder_id);
    out.extend_from_slice(&generation.get().get().to_be_bytes());
    out.extend_from_slice(&sequence.to_be_bytes());
    out.extend_from_slice(&due.unix_millis().to_be_bytes());
    push_len_prefixed(&mut out, payload);
    out
}

fn push_len_prefixed(out: &mut Vec<u8>, slice: &[u8]) {
    let len = u64::try_from(slice.len()).unwrap_or(u64::MAX);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(slice);
}

/// Decoded metadata extracted from canonical reminder command bytes.
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedReminderCommand {
    /// Decoded reminder key `(scope, id)`.
    pub key: OwnedReminderKey,
    /// Decoded stream-wide schedule generation.
    pub generation: ReminderGeneration,
    /// Decoded zero-based occurrence sequence on the schedule grid.
    pub sequence: u64,
    /// Decoded scheduled deadline timestamp for this occurrence.
    pub due: PersistentTimestamp,
    /// Decoded immutable reminder payload bytes.
    pub payload: Arc<[u8]>,
}

/// Parse failure returned by [`decode_reminder_command_bytes`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ReminderCommandDecodeError {
    /// The input did not begin with the canonical v1 domain prefix.
    #[error("missing or unsupported reminder command domain prefix")]
    Prefix,
    /// A length prefix, fixed integer field, or slice body ended before its declared bound.
    #[error("reminder command bytes truncated")]
    Truncated,
    /// Deployment or family bytes were not valid UTF-8.
    #[error("reminder command contains invalid UTF-8 deployment or family")]
    InvalidUtf8,
    /// The schedule generation was zero or exceeded the 63-bit namespace.
    #[error("reminder command contains invalid schedule generation")]
    InvalidGeneration,
    /// Unparsed bytes remained after the payload slice.
    #[error("reminder command contains unexpected trailing bytes")]
    TrailingBytes,
}

/// Decode canonical reminder command bytes produced by [`canonical_reminder_command_bytes`].
///
/// # Errors
///
/// Returns [`ReminderCommandDecodeError`] when the prefix, framing lengths, UTF-8 scope fields,
/// schedule generation, or trailing length checks fail.
pub fn decode_reminder_command_bytes(
    bytes: &[u8],
) -> Result<DecodedReminderCommand, ReminderCommandDecodeError> {
    let mut cursor = bytes
        .strip_prefix(CANONICAL_REMINDER_COMMAND_PREFIX)
        .ok_or(ReminderCommandDecodeError::Prefix)?;

    let deployment_bytes = take_len_prefixed(&mut cursor)?;
    let Ok(deployment) = core::str::from_utf8(deployment_bytes) else {
        return Err(ReminderCommandDecodeError::InvalidUtf8);
    };
    let family_bytes = take_len_prefixed(&mut cursor)?;
    let Ok(family) = core::str::from_utf8(family_bytes) else {
        return Err(ReminderCommandDecodeError::InvalidUtf8);
    };
    let entity_id = take_len_prefixed(&mut cursor)?;
    let reminder_id = take_len_prefixed(&mut cursor)?;
    let raw_generation = take_be_u64(&mut cursor)?;
    let generation = NonZeroU64::new(raw_generation)
        .and_then(|value| ReminderGeneration::new(value).ok())
        .ok_or(ReminderCommandDecodeError::InvalidGeneration)?;
    let sequence = take_be_u64(&mut cursor)?;
    let due = PersistentTimestamp::from_unix_millis(take_be_u64(&mut cursor)?);
    let payload = take_len_prefixed(&mut cursor)?;

    if !cursor.is_empty() {
        return Err(ReminderCommandDecodeError::TrailingBytes);
    }

    let scope = OwnedStreamScope::new(deployment, family, entity_id);
    let key = OwnedReminderKey::new(scope, reminder_id);
    Ok(DecodedReminderCommand {
        key,
        generation,
        sequence,
        due,
        payload: Arc::from(payload),
    })
}

fn take_be_u64(cursor: &mut &[u8]) -> Result<u64, ReminderCommandDecodeError> {
    let (head, rest) = cursor
        .split_at_checked(8)
        .ok_or(ReminderCommandDecodeError::Truncated)?;
    let Ok(array): Result<[u8; 8], _> = head.try_into() else {
        return Err(ReminderCommandDecodeError::Truncated);
    };
    *cursor = rest;
    Ok(u64::from_be_bytes(array))
}

fn take_len_prefixed<'a>(cursor: &mut &'a [u8]) -> Result<&'a [u8], ReminderCommandDecodeError> {
    let len_u64 = take_be_u64(cursor)?;
    let Ok(len) = usize::try_from(len_u64) else {
        return Err(ReminderCommandDecodeError::Truncated);
    };
    let (body, rest) = cursor
        .split_at_checked(len)
        .ok_or(ReminderCommandDecodeError::Truncated)?;
    *cursor = rest;
    Ok(body)
}
