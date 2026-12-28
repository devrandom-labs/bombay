//! Narrow runtime port contracts (`ADR 0001` Layer 2b).

/// Identity proof and live authorization ports.
pub mod identity;

/// Durable job queue storage, clock, and worker contracts.
pub mod job;

/// Placement authority, cluster membership, migration, restore, and storm-limit ports.
pub mod placement;

/// Thin Erlang-Port-style OS child process group value types, commands, and events (`B7`).
pub mod process;

/// Thin credit-paced stream subscription contracts, commands, and events (`B6`).
pub mod stream;

/// Distributed topic checkpoint port, validated configs, and `OwnedItem` effects.
pub mod topic;

/// Bounded submission of protected datagrams between runtime sessions.
pub mod transport;
