//! The stored row of one entity, and what a decision writes to it.

use core::num::NonZeroU64;
use std::sync::Arc;

use mnesis_store::bytes::Bytes;
use mnesis_store::table::{
    ExpectedEntry, ExpiryTick, TableBatch, TableBatchBuildError, TableEntry, TableKey,
};

use super::super::error_cause::SharedError;
use super::super::job::codec::{VersionedError, decode_versioned, encode_versioned, expiry_of};
use super::effect::StateChange;
use super::{DurableState, DurableStateError};
use crate::ports::job::PersistentTimestamp;

/// A row at `revision`. It may have expired; it still occupies the key.
pub(super) struct PresentRow<M> {
    pub(super) state: Arc<M>,
    pub(super) revision: NonZeroU64,
    pub(super) expires_at: Option<ExpiryTick>,
}

/// What an entity last read or wrote at its key.
pub(super) enum StoredRow<M> {
    Absent,
    Present(PresentRow<M>),
}

/// Whether a row counted when a command was decided.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Liveness {
    /// The command saw the state, or there was no row at all.
    Current,
    /// The row had expired, so the command was decided as if there were none.
    Expired,
}

impl<M: DurableState> StoredRow<M> {
    pub(super) fn decode(entry: Option<TableEntry>) -> Result<Self, DurableStateError<M::Error>> {
        let Some(entry) = entry else {
            return Ok(Self::Absent);
        };
        let state =
            decode_versioned(M::SCHEMA_VERSION, &entry.value).map_err(|error| match error {
                VersionedError::Malformed(cause) => DurableStateError::Decode(cause),
                VersionedError::OtherVersion { stored } => DurableStateError::SchemaMismatch {
                    stored,
                    expected: M::SCHEMA_VERSION,
                },
            })?;
        Ok(Self::Present(PresentRow {
            state: Arc::new(state),
            revision: entry.revision,
            expires_at: entry.expires_at,
        }))
    }

    /// The row as it is stored at `key`.
    pub(super) fn entry(&self, key: &TableKey) -> Result<Option<TableEntry>, SharedError> {
        let Self::Present(row) = self else {
            return Ok(None);
        };
        Ok(Some(TableEntry {
            key: key.clone(),
            revision: row.revision,
            expires_at: row.expires_at,
            value: encode_versioned(M::SCHEMA_VERSION, &*row.state)?,
        }))
    }
}

impl<M> StoredRow<M> {
    pub(super) fn liveness(&self, now: ExpiryTick) -> Liveness {
        match self {
            Self::Present(PresentRow {
                expires_at: Some(expires_at),
                ..
            }) if *expires_at <= now => Liveness::Expired,
            Self::Present(_) | Self::Absent => Liveness::Current,
        }
    }

    /// The state a command decided at this liveness sees.
    pub(super) const fn seen(&self, liveness: Liveness) -> Option<&Arc<M>> {
        match (self, liveness) {
            (Self::Present(row), Liveness::Current) => Some(&row.state),
            (Self::Present(_), Liveness::Expired) | (Self::Absent, _) => None,
        }
    }

    /// The state, unless it has expired at `now`.
    pub(super) fn live(&self, now: ExpiryTick) -> Option<&Arc<M>> {
        self.seen(self.liveness(now))
    }

    /// As [`Self::live`], giving up the row.
    pub(super) fn into_live(self, now: ExpiryTick) -> Option<Arc<M>> {
        match (self.liveness(now), self) {
            (Liveness::Current, Self::Present(row)) => Some(row.state),
            (Liveness::Expired, _) | (Liveness::Current, Self::Absent) => None,
        }
    }

    /// The revision a write must replace, expired or not.
    pub(super) const fn revision(&self) -> Option<NonZeroU64> {
        match self {
            Self::Present(row) => Some(row.revision),
            Self::Absent => None,
        }
    }
}

/// How a decision changes the row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum RowWrite {
    /// The row stays as it is. The write only requires that nobody changed it.
    Unchanged,
    Put {
        value: Bytes,
        expires_at: Option<ExpiryTick>,
    },
    Delete,
}

impl RowWrite {
    /// What `change` writes over `row`, seen by the command at `liveness`.
    pub(super) fn of<M: DurableState>(
        change: &StateChange<M>,
        expires_at: Option<PersistentTimestamp>,
        seen: Option<&M>,
    ) -> Result<Self, SharedError> {
        let expires_at = expires_at.map(expiry_of);
        let state = match (change, expires_at, seen) {
            (StateChange::Persist(state), _, _) | (StateChange::Keep, Some(_), Some(state)) => {
                state
            }
            (StateChange::Keep, _, _) => return Ok(Self::Unchanged),
            (StateChange::Delete, _, _) => return Ok(Self::Delete),
        };
        encode_versioned(M::SCHEMA_VERSION, state).map(|value| Self::Put { value, expires_at })
    }

    /// The batch that writes the row at `key` while it is still at `replaced`.
    pub(super) fn batch(
        &self,
        key: &TableKey,
        replaced: Option<NonZeroU64>,
    ) -> Result<TableBatch, TableBatchBuildError> {
        let mut batch = TableBatch::builder();
        batch.expect(
            key.clone(),
            replaced.map_or(ExpectedEntry::Absent, ExpectedEntry::Revision),
        );
        match self {
            Self::Unchanged => {}
            Self::Put { value, expires_at } => {
                batch.put(key.clone(), value.clone(), *expires_at);
            }
            Self::Delete => {
                batch.delete(key.clone());
            }
        }
        batch.build()
    }

    /// Whether the row at `replaced` differs after this write.
    pub(super) const fn changes(&self, replaced: Option<NonZeroU64>) -> RowEffect {
        match (self, replaced) {
            (Self::Unchanged, _) | (Self::Delete, None) => RowEffect::Same,
            (Self::Put { .. }, _) | (Self::Delete, Some(_)) => RowEffect::Changed,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RowEffect {
    Same,
    Changed,
}

impl<M> StoredRow<M> {
    /// What a write that replaced the row at `replaced` found: the known row, or none
    /// when a sweeper had deleted it.
    pub(super) fn replaced_at(self, replaced: Option<NonZeroU64>) -> Self {
        match replaced {
            Some(_) => self,
            None => Self::Absent,
        }
    }

    /// The row after `change` was written as `written` at `revision`, or `None` when it has
    /// to be read again.
    pub(super) fn after(
        self,
        change: StateChange<M>,
        written: &RowWrite,
        revision: Option<NonZeroU64>,
    ) -> Option<Self> {
        let RowWrite::Put { expires_at, .. } = written else {
            return Some(match written {
                RowWrite::Delete => Self::Absent,
                RowWrite::Unchanged | RowWrite::Put { .. } => self,
            });
        };
        let state = match (change, self) {
            (StateChange::Persist(state), _) => Arc::new(state),
            (StateChange::Keep, Self::Present(row)) => row.state,
            (StateChange::Keep | StateChange::Delete, _) => return None,
        };
        Some(Self::Present(PresentRow {
            state,
            revision: revision?,
            expires_at: *expires_at,
        }))
    }
}

#[cfg(test)]
#[path = "../../../tests/durable_whitebox/durable_state_row.rs"]
mod tests;
