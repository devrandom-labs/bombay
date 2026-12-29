//! Atomic changes of several entities, tables and job queues of one store.
//!
//! A transaction names its participants first. It then takes one turn of each entity in
//! table and key order, so two transactions over the same entities cannot wait on each
//! other, decides synchronously over all of their rows, and writes everything in one store
//! commit (Eldeeb et al., Snapper, SIGMOD 2022).

use core::num::NonZeroU32;

use mnesis_store::StreamKey;
use mnesis_store::table::{TableBatchBuildError, TableKey};

use super::error_cause::SharedError;
use super::job::PlanStop;
use super::sharding::{ShardMetaError, ShardRefusal};
use super::state_table::StateTableReadError;
use crate::domain::placement::ShardId;
use crate::ports::identity::ProtocolName;

pub use entities::{Transaction, TxWorkspace};
pub use rows::WorkspaceError;
pub use tables::{TableRow, TableTransaction, TableWorkspace};

pub(crate) use entities::{LeaseRefusal, TransactionScope};
pub(crate) use lease::{LeaseSettlement, TurnGrant, TurnLeaseRequest};
pub(crate) use rows::RowName;

mod commit;
mod entities;
mod lease;
mod rows;
mod tables;

/// Why a transaction did not commit.
///
/// Only after [`Self::Uncertain`] may it have written anything.
#[derive(Debug, thiserror::Error)]
pub enum TransactionError<E: core::error::Error + 'static> {
    /// The transaction's own code refused.
    #[error(transparent)]
    Rejected(E),
    /// The entities are on different virtual shards, so they need not be on one node. Give
    /// them the same [`DurableState::shard_key`](crate::durable::DurableState::shard_key).
    ///
    /// A single node refuses this as well, so that a transaction does not start to fail when
    /// its store is later shared by a cluster.
    #[error("a transaction cannot span shards {first} and {second}")]
    CrossShardUnsupported { first: ShardId, second: ShardId },
    /// The entities' families are placed by different shard groups.
    #[error("a transaction cannot span shard groups `{}` and `{}`", first.as_str(), second.as_str())]
    CrossGroupUnsupported {
        first: ProtocolName,
        second: ProtocolName,
    },
    #[error("the participants belong to different stores")]
    DifferentStores,
    /// The store's shards could not be verified, or are not the configured ones. Nothing was
    /// written.
    #[error("the transaction cannot rely on the store's shards: {0}")]
    Layout(#[from] ShardMetaError),
    /// An entity stayed busy for too long. The turns taken before it were given back.
    #[error("no turn of entity {key:?} in table {table} within the lease timeout")]
    LeaseTimeout { table: StreamKey, key: TableKey },
    /// This node does not serve the entities.
    #[error(transparent)]
    Shard(#[from] ShardRefusal),
    /// An entity gave the transaction no turn.
    #[error("a participant refused its turn: {0}")]
    Participant(#[source] SharedError),
    /// Other writers changed the same rows in every try.
    #[error("the transaction lost {tries} races for its rows")]
    Conflict { tries: NonZeroU32 },
    #[error("a row of the transaction could not be read: {0}")]
    Read(#[source] SharedError),
    /// What the transaction decided can never be stored: it exceeds a limit of the store or
    /// does not encode.
    #[error("the transaction cannot be stored: {0}")]
    Unstorable(#[source] SharedError),
    /// Nothing was written, for a passing cause. The transaction may be repeated.
    #[error("the transaction was not applied: {0}")]
    NotApplied(#[source] SharedError),
    /// The transaction may have committed.
    #[error("the transaction's outcome is uncertain: {0}")]
    Uncertain(#[source] SharedError),
    #[error("the application stopped before the transaction was admitted")]
    Stopped,
}

impl<E: core::error::Error + 'static> From<StateTableReadError> for TransactionError<E> {
    fn from(error: StateTableReadError) -> Self {
        match error {
            StateTableReadError::Rejected(cause) => Self::Read(SharedError::new(cause)),
            StateTableReadError::NotApplied(cause) => Self::NotApplied(cause),
            StateTableReadError::Store(cause) => Self::Read(cause),
            StateTableReadError::Stopped => Self::Stopped,
        }
    }
}

impl<E: core::error::Error + 'static> From<PlanStop> for TransactionError<E> {
    fn from(stop: PlanStop) -> Self {
        match stop {
            PlanStop::NotApplied(cause) => Self::NotApplied(cause),
            PlanStop::Store(cause) => Self::Read(cause),
            PlanStop::Row(cause) => Self::Read(SharedError::new(cause)),
            PlanStop::Encode(cause) => Self::Unstorable(cause),
            PlanStop::Unbuildable(cause) => cause.into(),
            PlanStop::Rejected(cause) => Self::Unstorable(SharedError::new(cause)),
            PlanStop::Stopped => Self::Stopped,
        }
    }
}

impl<E: core::error::Error + 'static> From<TableBatchBuildError> for TransactionError<E> {
    fn from(error: TableBatchBuildError) -> Self {
        Self::Unstorable(SharedError::new(error))
    }
}
