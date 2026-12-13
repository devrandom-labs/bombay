//! Protected wire declarations, concrete query keys, bounded JSON validation,
//! and pinned discovery advertisement/withdrawal codecs.

pub mod discovery;
pub mod json;
pub mod key;
mod metadata;

pub use metadata::Metadata;
