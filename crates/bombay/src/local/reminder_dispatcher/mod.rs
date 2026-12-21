//! Layer 2b reminder dispatcher runtime implementation (`ADR 0001`).

mod config;
mod dispatcher;

pub use config::{
    PaginationStatus, ReminderConfigError, ReminderCycleReport, ReminderDispatcherConfig,
    ReminderDispatcherError, ReminderDispatcherHandle, ReminderItemFailure, ReminderShutdownReason,
    ReminderShutdownReport,
};
pub use dispatcher::ReminderDispatcher;
