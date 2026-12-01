//! Pure `sans-IO` domain state machines (`ADR 0001` Layer 2a).

#[cfg_attr(
    not(feature = "remote"),
    allow(dead_code, reason = "the remote adapter consumes the replay decision")
)]
pub(crate) mod auth;
#[cfg(all(feature = "remote", not(bombay_runtime_layer_check)))]
pub(crate) mod wire;
