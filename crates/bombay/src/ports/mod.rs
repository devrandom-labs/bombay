//! Narrow runtime port contracts (`ADR 0001` Layer 2b).

/// Identity proof and live authorization ports.
pub mod identity;

/// Bounded submission of protected datagrams between runtime sessions.
pub mod transport;
