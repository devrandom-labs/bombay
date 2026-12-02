//! Protected wire declarations, concrete query keys, and bounded JSON validation.

pub mod json;
#[allow(dead_code, reason = "the remote adapter adopts query keys in #471")]
pub mod key;
mod metadata;

pub use metadata::Metadata;
