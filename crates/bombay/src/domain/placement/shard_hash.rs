//! The deterministic map from a shard key to its virtual shard.

use core::fmt;
use core::num::NonZeroU16;

use jumphash::JumpHasher;

/// Separates this use of BLAKE3 from every other one. Changing it moves every key.
const SHARD_KEY_CONTEXT: &str = "bombay.placement.shard.v1";

/// How many virtual shards one store is divided into.
///
/// It is fixed for the life of the store's data: another count maps keys to other shards.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ShardCount(NonZeroU16);

impl ShardCount {
    #[must_use]
    pub const fn new(count: NonZeroU16) -> Self {
        Self(count)
    }

    /// 256 shards.
    #[must_use]
    pub const fn standard() -> Self {
        Self(const { NonZeroU16::new(256).expect("256 is not zero") })
    }

    #[must_use]
    pub const fn get(self) -> NonZeroU16 {
        self.0
    }

    /// Every shard, in order.
    pub fn shards(self) -> impl Iterator<Item = ShardId> {
        (0..self.0.get()).map(ShardId)
    }

    /// The shard numbered `index`, or `None` when there are not that many.
    #[must_use]
    pub const fn shard(self, index: u16) -> Option<ShardId> {
        if index < self.0.get() {
            Some(ShardId(index))
        } else {
            None
        }
    }
}

impl Default for ShardCount {
    fn default() -> Self {
        Self::standard()
    }
}

impl fmt::Display for ShardCount {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, formatter)
    }
}

/// One virtual shard. Entities whose shard keys map to it are placed together.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ShardId(u16);

impl ShardId {
    #[must_use]
    pub const fn get(self) -> u16 {
        self.0
    }
}

impl fmt::Display for ShardId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, formatter)
    }
}

/// The shard of `key` among `count`.
///
/// Every node of a cluster, on every platform and in every release, must agree on it.
///
/// # Panics
///
/// Only if the jump hash breaks its own contract and returns a slot at or above the
/// slot count, which is a `u16`.
#[must_use]
pub fn shard_for_key(key: &[u8], count: ShardCount) -> ShardId {
    let mut hasher = blake3::Hasher::new_derive_key(SHARD_KEY_CONTEXT);
    hasher.update(key);
    let mut seed = [0; 8];
    hasher.finalize_xof().fill(&mut seed);
    let slot = JumpHasher::new_with_keys(0, 0)
        .slot(&u64::from_le_bytes(seed), u32::from(count.get().get()));
    // The slot is below the count, which is a `u16`.
    ShardId(u16::try_from(slot).expect("a jump hash slot is below its slot count"))
}
