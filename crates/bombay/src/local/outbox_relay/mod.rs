//! Layer 2b outbox relay runtime implementation (`ADR 0001`).

mod config;
mod decisions;
mod relay;

pub use config::{
    OutboxConfigError, OutboxCycleReport, OutboxItemFailure, OutboxRelayConfig, OutboxRelayError,
    OutboxRelayHandle, OutboxRetryPolicy, OutboxShutdownReason, OutboxShutdownReport,
    TerminalPoisonDisposition,
};
pub use relay::OutboxRelay;
