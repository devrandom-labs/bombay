//! Isolated model-checking boundary for Bombay's private observation code.

#[cfg(any(not(test), loom))]
#[path = "../../../crates/bombay/src/observe/mod.rs"]
pub mod observe;

#[cfg(any(not(test), loom))]
pub use observe::*;

#[cfg(not(test))]
#[path = "test_support/mod.rs"]
pub mod probe;
