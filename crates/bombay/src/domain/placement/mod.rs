//! Pure `sans-IO` shard hashing, seat assignment and lease terms (`ADR 0001` Layer 2a).

#[cfg(feature = "durable")]
mod shard_assignment;
#[cfg(feature = "durable")]
mod shard_hash;
#[cfg(feature = "durable")]
mod shard_lease;

#[cfg(feature = "durable")]
pub use shard_assignment::{MemberId, ShardSeat, ShardSeats};
#[cfg(feature = "durable")]
pub use shard_hash::{ShardCount, ShardId, shard_for_key};
#[cfg(feature = "durable")]
pub use shard_lease::{LeaseTerm, LeaseTermError};
