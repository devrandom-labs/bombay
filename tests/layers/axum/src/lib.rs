//! Compile the Axum adapter over the shared local IPC kernel, without the actor runtime.

#[path = "../../../../crates/bombay/src/http/mod.rs"]
pub mod http;
mod local;
