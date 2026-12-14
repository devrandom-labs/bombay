//! Narrow runtime port contracts (`ADR 0001` Layer 2b).

/// Identity proof and live authorization ports.
pub mod identity;

/// Durable outbox persistence, transport, and bounded relay ports.
pub mod outbox;

/// Placement authority, cluster membership, storm limiter, and active grant ports.
pub mod placement;

/// Durable reminder persistence, clock, delivery, and bounded dispatcher ports.
pub mod reminder;

/// Distributed topic checkpoint port, validated configs, and `OwnedItem` effects.
pub mod topic;

/// Bounded submission of protected datagrams between runtime sessions.
pub mod transport;
