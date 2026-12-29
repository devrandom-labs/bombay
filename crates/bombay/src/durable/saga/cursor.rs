//! The durable identity, ownership and checkpoint state of one saga cursor.

use core::num::NonZeroU32;

use mnesis_store::inbox::{PolicyChange, PolicyValue};
use mnesis_store::{Store, StreamKey};

use crate::ports::identity::ProtocolName;

use super::super::follow::store_backoff;
use super::super::ledger::{self, InboxFailure, TransferError};
use super::super::mnesis_port::Streams;
use super::super::projection::{CheckpointId, family_partition, push_framed};
use super::super::{DurableStoreBackend, HostingEpoch};
use super::worker::{CursorError, CursorFailure, CursorFailureOrigin};

const LOCK_STREAM_PREFIX: &[u8] = b"bombay/durable/saga-cursor-lock/v1\0";
const CHECKPOINT_KEY_PREFIX: &[u8] = b"bombay/durable/saga-cursor/v1\0";
const COUNTS_FORMAT: u8 = 1;
const COUNTS_SIZE: usize = 25;
const VACATED_FORMAT: u8 = 1;
const VACATED_SIZE: usize = 9;

/// How often a claim retries after another owner advanced the epoch underneath it.
const MAX_CLAIM_ATTEMPTS: usize = 8;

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

/// Advance the cursor's ownership epoch past whatever owner holds it now.
pub(crate) async fn claim_cursor<Backend: DurableStoreBackend>(
    store: &Store<Backend>,
    lock: &StreamKey,
) -> Result<HostingEpoch, CursorFailure> {
    let mut backoff = store_backoff();
    let mut prior = None;
    let mut lost = 0;
    while lost < MAX_CLAIM_ATTEMPTS {
        match ledger::transfer(store.raw(), lock, prior).await {
            Ok(epoch) => return Ok(epoch),
            // The epoch is unchanged, so the same claim is still the right one.
            Err(TransferError::NotApplied(_)) => tokio::time::sleep(backoff.failed()).await,
            Err(TransferError::Mismatch { current }) => {
                prior = current;
                lost += 1;
            }
            Err(refused) => return Err(claim_failure(refused)),
        }
    }
    Err(CursorFailure::store(CursorError::OwnershipContended))
}

fn claim_failure(refused: TransferError) -> CursorFailure {
    match refused {
        TransferError::NotApplied(cause) | TransferError::Uncertain(cause) => CursorFailure {
            origin: CursorFailureOrigin::Store,
            cause,
        },
        TransferError::Mismatch { .. } => CursorFailure::store(CursorError::OwnershipContended),
        TransferError::Exhausted => CursorFailure::store(CursorError::OwnershipExhausted),
        TransferError::Invalid { returned } => {
            CursorFailure::store(CursorError::OwnershipClaimInvalid { returned })
        }
    }
}

/// Claim the cursor if its last owner gave it up; `None` while an owner still holds it or
/// the store did not answer.
pub(super) async fn reclaim_vacated_cursor<Backend: DurableStoreBackend>(
    store: &Store<Backend>,
    lock: &StreamKey,
) -> Result<Option<HostingEpoch>, CursorFailure> {
    let read = match ledger::read_policy(store.raw(), lock, None).await {
        Ok(read) => read,
        Err(InboxFailure::NotApplied(_)) => return Ok(None),
        Err(InboxFailure::Store(cause)) => {
            return Err(CursorFailure {
                origin: CursorFailureOrigin::Store,
                cause,
            });
        }
    };
    let Some(held) = read.epoch.map(HostingEpoch::new) else {
        return Ok(None);
    };
    if read.policy.map(|policy| policy.value) != Some(vacated_mark(held)) {
        return Ok(None);
    }
    match ledger::transfer(store.raw(), lock, Some(held)).await {
        Ok(epoch) => Ok(Some(epoch)),
        // Another cursor claimed it first, or the next look asks again.
        Err(TransferError::Mismatch { .. } | TransferError::NotApplied(_)) => Ok(None),
        Err(refused) => Err(claim_failure(refused)),
    }
}

/// Record that the owner of `epoch` stopped driving the cursor, unless a later one holds it.
///
/// The mark names the epoch, so it means nothing once another owner advanced it.
pub(crate) async fn vacate_cursor<Backend: DurableStoreBackend>(
    store: &Store<Backend>,
    lock: &StreamKey,
    epoch: HostingEpoch,
) -> Result<(), InboxFailure> {
    let mark = vacated_mark(epoch);
    loop {
        let read = ledger::read_policy(store.raw(), lock, None).await?;
        let (revision, value) = read
            .policy
            .map(|policy| (policy.revision, policy.value))
            .unzip();
        if read.epoch != Some(epoch.get()) || value.as_ref() == Some(&mark) {
            return Ok(());
        }
        match store
            .raw()
            .compare_policy(lock, revision, mark.clone())
            .await?
        {
            // An earlier owner's late mark moved the revision; this one still stands.
            PolicyChange::Mismatch { .. } => {}
            PolicyChange::Applied(_) | PolicyChange::Exhausted => return Ok(()),
        }
    }
}

fn vacated_mark(epoch: HostingEpoch) -> PolicyValue {
    let mut mark = [0; VACATED_SIZE];
    mark[0] = VACATED_FORMAT;
    mark[1..].copy_from_slice(&epoch.get().get().to_be_bytes());
    PolicyValue::from_slice(&mark).expect("a fixed mark fits the native inbox limit")
}
