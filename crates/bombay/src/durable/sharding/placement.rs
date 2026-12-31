//! How one hosted family relates to the shards of its store.

use core::num::NonZeroU64;

use super::super::state_table::RoutedBatch;
use super::ShardRefusal;
use super::clerk::{ShardClerk, ShardGuard};
use super::layout::ShardLayout;
use crate::domain::placement::ShardId;
use mnesis_store::table::TableBatchBuildError;

/// Where the entities of one family are served.
#[derive(Clone)]
pub(crate) enum ShardPlacement {
    /// All of them here. The store has no other writer of this family.
    Local(ShardLayout),
    /// Each at the node that holds its shard.
    Clustered(ShardClerk),
}

/// An entity's right to run one turn.
pub(crate) enum TurnSeat {
    Local,
    Sharded(ShardGuard),
}

impl ShardPlacement {
    pub(crate) fn shard_of(&self, key: &[u8]) -> Option<ShardId> {
        match self {
            Self::Local(layout) => layout.shard_of(key),
            Self::Clustered(clerk) => Some(clerk.shard_of(key)),
        }
    }

    pub(crate) const fn clerk(&self) -> Option<&ShardClerk> {
        match self {
            Self::Local(_) => None,
            Self::Clustered(clerk) => Some(clerk),
        }
    }

    pub(crate) async fn admit(&self, shard: Option<ShardId>) -> Result<TurnSeat, ShardRefusal> {
        match (self, shard) {
            (Self::Clustered(clerk), Some(shard)) => {
                clerk.admit(shard).await.map(TurnSeat::Sharded)
            }
            (Self::Local(_), _) | (Self::Clustered(_), None) => Ok(TurnSeat::Local),
        }
    }
}

impl TurnSeat {
    pub(crate) const fn fence(&self) -> Option<NonZeroU64> {
        match self {
            Self::Local => None,
            Self::Sharded(guard) => Some(guard.fence()),
        }
    }

    pub(crate) const fn guard(&self) -> Option<&ShardGuard> {
        match self {
            Self::Local => None,
            Self::Sharded(guard) => Some(guard),
        }
    }

    pub(crate) fn precondition(&self) -> Result<Option<RoutedBatch>, TableBatchBuildError> {
        self.guard().map(ShardGuard::precondition).transpose()
    }

    /// As [`ShardGuard::confirm`]. A local family has no other writer to rule out.
    pub(crate) async fn confirm(&self) -> Result<(), ShardRefusal> {
        match self {
            Self::Local => Ok(()),
            Self::Sharded(guard) => guard.confirm().await,
        }
    }
}
