//! The part of the local runtime that the HTTP adapter builds on.

#[cfg(unix)]
#[path = "../../../../crates/bombay/src/local/ipc/mod.rs"]
#[allow(
    dead_code,
    unused_imports,
    reason = "the HTTP adapter uses the socket custody, not the framed exchanges"
)]
pub(crate) mod ipc;
#[path = "../../../../crates/bombay/src/local/ipc_types.rs"]
pub(crate) mod ipc_types;
