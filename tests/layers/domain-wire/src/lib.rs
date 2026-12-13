//! Compile the wire domain with its sibling auth domain under sans-IO rules.

pub(crate) mod domain {
    pub(crate) use bombay_domain_auth as auth;
}

#[path = "../../../../crates/bombay/src/domain/wire/mod.rs"]
mod wire;

pub use wire::{Metadata, discovery, json, key};
