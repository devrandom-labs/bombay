//! Concrete TLS inputs shared by every Adapters-owned remote test root.
#![allow(
    dead_code,
    reason = "each compile root mounts the whole fixture and consumes only part of it"
)]

pub(crate) mod certificates;
pub(crate) mod network;
pub(crate) mod silent_peer;
pub(crate) mod startup;
