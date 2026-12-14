//! Portable upstream conformance suites for Bombay ports.

#[cfg(all(feature = "conformance", feature = "durable", not(bombay_layer_check)))]
pub mod durable;
#[cfg(feature = "conformance")]
pub mod identity;
#[cfg(feature = "conformance")]
pub mod placement;
