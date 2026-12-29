//! How a store's keys are divided into shards, recorded in the store itself.

use core::num::{NonZeroU16, NonZeroU32};

use std::sync::Arc;

use mnesis_store::StreamKey;
use mnesis_store::table::{ExpectedEntry, TableBatch, TableKey};
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;

use super::super::error_cause::SharedError;
use super::super::job::codec::{VersionedError, decode_versioned, encode_versioned};
use super::super::mnesis_port::Streams;
use super::super::projection::{push_framed, store_scoped_key};
use super::super::state_table::TableRoute;
use crate::domain::placement::{ShardCount, ShardId, shard_for_key};

const SYSTEM_TABLE_KEY_PREFIX: &[u8] = b"bombay/durable/system_table/v1\0";
const META_VERSION: NonZeroU32 = NonZeroU32::MIN;
const META_KEY: &[u8] = b"layout";

/// The tables Bombay keeps for itself. No application table can have their keys.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum SystemTable {
    ShardMeta,
    ShardLeases,
    ClusterMembers,
    ShardAssigner,
    ProjectionLeases,
}

impl SystemTable {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::ShardMeta => "__bombay_shard_meta",
            Self::ShardLeases => "__bombay_shard_leases",
            Self::ClusterMembers => "__bombay_cluster_members",
            Self::ShardAssigner => "__bombay_shard_assigner",
            Self::ProjectionLeases => "__bombay_projection_leases",
        }
    }

    /// The table's key in a store addressed by `streams`.
    pub(crate) fn key<Authority>(self, streams: &Streams<Authority>) -> StreamKey {
        let mut key = store_scoped_key(SYSTEM_TABLE_KEY_PREFIX, streams);
        push_framed(&mut key, self.name().as_bytes());
        StreamKey::from_bytes(key)
    }
}

/// Whether one store's entities are divided into shards.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(from = "StoredLayout", into = "StoredLayout")]
pub(crate) enum ShardLayout {
    Sharded(ShardCount),
    /// The store will only ever have one node, so its entities need not be placed together.
    UnshardedSingleton,
}

/// A [`ShardLayout`] as the store records it.
#[derive(Serialize, Deserialize)]
enum StoredLayout {
    Sharded(NonZeroU16),
    UnshardedSingleton,
}

impl From<ShardLayout> for StoredLayout {
    fn from(layout: ShardLayout) -> Self {
        match layout {
            ShardLayout::Sharded(count) => Self::Sharded(count.get()),
            ShardLayout::UnshardedSingleton => Self::UnshardedSingleton,
        }
    }
}

impl From<StoredLayout> for ShardLayout {
    fn from(stored: StoredLayout) -> Self {
        match stored {
            StoredLayout::Sharded(count) => Self::Sharded(ShardCount::new(count)),
            StoredLayout::UnshardedSingleton => Self::UnshardedSingleton,
        }
    }
}

impl ShardLayout {
    /// The shard of `key`, or `None` in a store without shards.
    pub(crate) fn shard_of(self, key: &[u8]) -> Option<ShardId> {
        match self {
            Self::Sharded(count) => Some(shard_for_key(key, count)),
            Self::UnshardedSingleton => None,
        }
    }

    pub(crate) const fn count(self) -> Option<ShardCount> {
        match self {
            Self::Sharded(count) => Some(count),
            Self::UnshardedSingleton => None,
        }
    }
}

impl Default for ShardLayout {
    fn default() -> Self {
        Self::Sharded(ShardCount::standard())
    }
}

fn described(layout: Option<ShardCount>) -> String {
    layout.map_or_else(|| "unsharded".to_owned(), |count| format!("{count} shards"))
}

/// Why a store's shard layout could not be recorded or does not match.
#[derive(Debug, thiserror::Error)]
pub enum ShardMetaError {
    /// The store was laid out differently. A count is `None` for an unsharded store.
    ///
    /// Configure the recorded layout. Another one would send entities to other shards.
    #[error("the store has {}, this binary is configured for {}", described(*stored), described(*configured))]
    Mismatch {
        stored: Option<ShardCount>,
        configured: Option<ShardCount>,
    },
    #[error("the recorded shard layout could not be read")]
    Unreadable(#[source] SharedError),
    /// The store refused or failed the call. Starting again is safe.
    #[error("the shard layout could not be verified: {0}")]
    Store(#[source] SharedError),
}

/// Record `layout` in the store of `meta` if it has none, or check that it has the same one.
///
/// Nodes that start together agree: one records its layout and the others check theirs
/// against it.
pub(crate) async fn verify_shard_meta(
    meta: &TableRoute,
    layout: ShardLayout,
) -> Result<(), ShardMetaError> {
    let key = TableKey::try_from_slice(META_KEY).map_err(unverified)?;
    if let Some(stored) = recorded(meta, &key).await? {
        return matching(stored, layout);
    }
    let value = encode_versioned(META_VERSION, &layout).map_err(ShardMetaError::Store)?;
    let mut batch = TableBatch::builder();
    batch.expect(key.clone(), ExpectedEntry::Absent);
    batch.put(key.clone(), value, None);
    let batch = batch.build().map_err(unverified)?;
    match meta.commit(batch).await {
        Ok(_recorded) => Ok(()),
        // Another node recorded its layout first, or this write's outcome is unknown.
        Err(raced) => match recorded(meta, &key).await? {
            Some(stored) => matching(stored, layout),
            None => Err(unverified(raced)),
        },
    }
}

/// The layout of a store whose entities are all served here.
///
/// It is recorded by the first transaction, which is the first to rely on it: what one node
/// may change in one transaction must stay together when a cluster shares the store.
#[derive(Clone, Debug)]
pub(crate) struct LayoutRecord {
    meta: TableRoute,
    layout: ShardLayout,
    verified: Arc<OnceCell<()>>,
}

impl LayoutRecord {
    pub(crate) fn new(meta: TableRoute, layout: ShardLayout) -> Self {
        Self {
            meta,
            layout,
            verified: Arc::new(OnceCell::new()),
        }
    }

    /// Record the layout, or check it against the recorded one, unless that was done before.
    pub(in crate::durable) async fn verify(&self) -> Result<(), ShardMetaError> {
        self.verified
            .get_or_try_init(|| verify_shard_meta(&self.meta, self.layout))
            .await?;
        Ok(())
    }
}

fn unverified<E: core::error::Error + Send + Sync + 'static>(cause: E) -> ShardMetaError {
    ShardMetaError::Store(SharedError::new(cause))
}

fn matching(stored: ShardLayout, configured: ShardLayout) -> Result<(), ShardMetaError> {
    if stored == configured {
        Ok(())
    } else {
        Err(ShardMetaError::Mismatch {
            stored: stored.count(),
            configured: configured.count(),
        })
    }
}

async fn recorded(
    meta: &TableRoute,
    key: &TableKey,
) -> Result<Option<ShardLayout>, ShardMetaError> {
    meta.get(key)
        .await
        .map_err(unverified)?
        .map(|entry| decode_versioned(META_VERSION, &entry.value))
        .transpose()
        .map_err(|cause: VersionedError| ShardMetaError::Unreadable(SharedError::new(cause)))
}
