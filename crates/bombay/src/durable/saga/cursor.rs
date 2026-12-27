//! The durable identity and checkpoint state of one saga cursor.

use core::num::NonZeroU32;

use mnesis_store::StreamKey;

use crate::ports::identity::ProtocolName;

use super::super::mnesis_port::Streams;
use super::super::projection::{CheckpointId, family_partition, push_framed};

const LOCK_STREAM_PREFIX: &[u8] = b"bombay/durable/saga-cursor-lock/v1\0";
const CHECKPOINT_KEY_PREFIX: &[u8] = b"bombay/durable/saga-cursor/v1\0";
const COUNTS_FORMAT: u8 = 1;
const COUNTS_SIZE: usize = 25;

/// The schema of the cursor checkpoint's state.
pub(crate) const CURSOR_SCHEMA: NonZeroU32 = NonZeroU32::MIN;

/// Where one saga family's cursor keeps its ownership epoch and its checkpoint.
///
/// Both keys name the stream partition of the saga family and nothing else, so two
/// processes share a cursor exactly when they write the same saga streams. A store's
/// default family is not part of that partition, and neither are the reactions: a new
/// version of the saga fences the previous owner and resumes from its position instead
/// of replaying history against later state.
#[derive(Clone, Debug)]
pub(crate) struct CursorKeys {
    /// The stream whose writer epoch names the cursor's single owner.
    pub(crate) lock: StreamKey,
    pub(crate) checkpoint: CheckpointId,
}

impl CursorKeys {
    pub(crate) fn of<Authority>(streams: &Streams<Authority>, family: &ProtocolName) -> Self {
        let partition = family_partition(streams, family).stream_key_for_entity_id(&[]);
        let scoped = |prefix: &[u8]| {
            let mut key = prefix.to_vec();
            push_framed(&mut key, partition.as_bytes());
            key
        };
        Self {
            lock: StreamKey::from_bytes(scoped(LOCK_STREAM_PREFIX)),
            checkpoint: CheckpointId::new(family, scoped(CHECKPOINT_KEY_PREFIX)),
        }
    }
}

/// What a cursor has done with the upstream events it observed, kept in its checkpoint
/// so the counts survive a restart and a takeover.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct CursorCounts {
    pub(crate) processed: u64,
    pub(crate) rejected: u64,
    pub(crate) unmapped: u64,
}

/// A stored cursor state this version cannot read.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("the saga cursor checkpoint holds {found} bytes in an unknown layout")]
pub(crate) struct MalformedCursorState {
    found: usize,
}

impl CursorCounts {
    pub(crate) fn encode(self) -> Vec<u8> {
        let mut state = Vec::with_capacity(COUNTS_SIZE);
        state.push(COUNTS_FORMAT);
        state.extend_from_slice(&self.processed.to_be_bytes());
        state.extend_from_slice(&self.rejected.to_be_bytes());
        state.extend_from_slice(&self.unmapped.to_be_bytes());
        state
    }

    pub(crate) fn decode(state: &[u8]) -> Result<Self, MalformedCursorState> {
        let malformed = MalformedCursorState { found: state.len() };
        let Some((&COUNTS_FORMAT, counts)) = state.split_first() else {
            return Err(malformed);
        };
        let ([processed, rejected, unmapped], []) = counts.as_chunks::<8>() else {
            return Err(malformed);
        };
        Ok(Self {
            processed: u64::from_be_bytes(*processed),
            rejected: u64::from_be_bytes(*rejected),
            unmapped: u64::from_be_bytes(*unmapped),
        })
    }
}
