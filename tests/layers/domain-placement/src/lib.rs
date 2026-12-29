//! Compile the shared shard-placement domain on its own.

#[path = "../../../../crates/bombay/src/domain/placement/mod.rs"]
pub mod placement;

#[cfg(test)]
mod tests;
