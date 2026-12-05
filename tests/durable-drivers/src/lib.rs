//! Storage fixtures for Bombay's durable tests.

#[cfg(feature = "durable")]
pub use mnesis_fjall as fjall;
#[cfg(feature = "durable")]
pub use mnesis_inmemory as memory;
#[cfg(feature = "durable")]
pub use tempfile::tempdir;
