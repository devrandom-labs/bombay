//! Entities whose whole state is one stored row
//! ([`OpenApp::durable_state`](crate::OpenApp::durable_state)).
//!
//! One resident per ID runs its commands in order and replaces the row under the revision
//! it last read or wrote. A row another writer changed therefore fails the write instead of
//! being overwritten.

use core::error::Error;
use core::hash::Hash;
use core::num::{NonZeroU32, NonZeroU64};
use std::borrow::Cow;

use mnesis_store::table::TableKey;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::error_cause::SharedError;
use super::sharding::ShardRefusal;
use crate::entity::Refusal;
use crate::entity::durable::InterruptedBy;
use crate::interface::ExternalActorError;

pub use effect::{StateCommand, StateEffect};
pub use entities::{StateEntities, StateEntityRef};
pub use forward::RoutedStateCommand;
pub use hosting::DurableStateHosting;

pub(crate) use hosting::{OpenedDurableState, StateParts};
#[cfg(test)]
pub(crate) use port::StateTablePort;
pub(crate) use sweeper::StateSweeper;

mod effect;
mod entities;
mod forward;
mod hosting;
mod port;
mod row;
mod sweeper;
mod turn;

/// The state of an entity that is stored whole.
///
/// A row records [`Self::SCHEMA_VERSION`]. This release has no migration for these rows: one
/// written under another version is refused as [`DurableStateError::SchemaMismatch`].
///
/// A command is not deduplicated: one that is sent again runs again. Keep an idempotency key
/// in the state where that matters.
pub trait DurableState: Serialize + DeserializeOwned + Send + Sync + Sized + 'static {
    /// Stable name of the family and of its state table. It must parse as a
    /// [`ProtocolName`](super::ProtocolName).
    const NAME: &'static str;
    /// Version written with every row.
    const SCHEMA_VERSION: NonZeroU32 = NonZeroU32::MIN;
    type Id: Clone + Eq + Hash + Send + Sync + 'static;
    /// Why a command is refused.
    type Error: Error + Send + Sync + 'static;

    /// The row of `id`. Different IDs must give different keys.
    fn key(id: &Self::Id) -> TableKey;

    /// What decides the virtual shard of `id`: entities with equal shard keys, also of
    /// different families, are placed together and may take part in one transaction.
    ///
    /// By default it is the row key, which places every entity by itself. Return a common
    /// prefix, such as the tenant, to keep entities together. It may never change for an
    /// existing entity.
    fn shard_key(id: &Self::Id) -> Cow<'_, [u8]> {
        Cow::Owned(Self::key(id).as_bytes().to_vec())
    }
}

/// Why a call to a [`StateEntityRef`] failed.
#[derive(Debug, thiserror::Error)]
pub enum DurableStateError<E: Error + 'static> {
    /// The command refused. Nothing was written.
    #[error(transparent)]
    Rejected(E),
    /// Another writer changed the row; this resident was retired. Nothing was written.
    #[error("durable state was written by another owner at revision {found:?}")]
    Superseded { found: Option<NonZeroU64> },
    #[error("stored durable state could not be decoded")]
    Decode(#[source] SharedError),
    #[error("stored durable state has schema version {stored}, this binary expects {expected}")]
    SchemaMismatch {
        stored: NonZeroU32,
        expected: NonZeroU32,
    },
    /// Storage failed a read. Nothing was written.
    #[error("durable state could not be read: {0}")]
    Read(#[source] SharedError),
    /// What the command decided can never be stored: it does not encode, or it exceeds a
    /// limit of the store. Nothing was written.
    #[error("durable state cannot be stored: {0}")]
    Unstorable(#[source] SharedError),
    /// Nothing was written, for a passing cause. The same call may be repeated.
    #[error("durable state call was not applied: {0}")]
    NotApplied(#[source] SharedError),
    /// The command did not run to an answer. Nothing was written.
    #[error("the entity did not run the command: {0}")]
    NotRun(#[source] StateCallRefusal),
    /// The write may have committed.
    #[error("durable state write outcome is uncertain: {0}")]
    Uncertain(#[source] SharedError),
    /// This node does not serve the entity. Nothing was written.
    #[error(transparent)]
    Shard(#[from] ShardRefusal),
    #[error("the application stopped before the command was admitted")]
    Stopped,
}

/// Why an entity did not run a command to its answer.
#[derive(Debug, thiserror::Error)]
pub enum StateCallRefusal {
    #[error("no caller identity could be allocated")]
    Allocation(#[source] ExternalActorError),
    #[error("the entity refused admission: {0:?}")]
    Refused(Refusal),
    #[error("activation identities are exhausted")]
    ActivationIdsExhausted,
    #[error("dispatch identities are exhausted")]
    DispatchIdsExhausted,
    /// The entity retired with the command unread.
    #[error("the entity discarded the command")]
    Declined,
    /// The entity was already running a command.
    #[error("the entity was busy")]
    Busy,
    /// The command panicked, or its task was lost, before any write.
    #[error("the command was interrupted before any write: {0:?}")]
    Interrupted(InterruptedBy),
}

/// The task that ran a command was lost after it may have written.
#[derive(Debug, thiserror::Error)]
#[error("the command was interrupted after it may have written: {0:?}")]
struct WriteInterrupted(InterruptedBy);
