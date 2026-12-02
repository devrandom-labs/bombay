//! Pure `sans-IO` domain state machines (`ADR 0001` Layer 2a).

#[allow(
    dead_code,
    unused_imports,
    reason = "the standalone auth layer verifies identity before the port wiring in #505 step 2"
)]
pub(crate) mod auth;
#[allow(
    dead_code,
    unused_imports,
    reason = "the standalone durable layer verifies the command algebra before port wiring in #479"
)]
pub(crate) mod durable;
pub(crate) mod placement;
#[cfg(all(feature = "remote", not(bombay_runtime_layer_check)))]
pub(crate) mod wire;
