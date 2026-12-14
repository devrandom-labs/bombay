//! Narrow runtime port contracts (`ADR 0001` Layer 2b).

/// Identity proof and live authorization ports.
pub mod identity;

/// Durable outbox persistence, transport, and bounded relay ports.
pub mod outbox;

/// Bounded submission of protected datagrams between runtime sessions.
pub mod transport;
