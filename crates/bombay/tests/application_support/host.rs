use tokio::runtime::{Builder, Runtime};

/// The explicit current-thread host a synchronous caller owns.
#[allow(
    dead_code,
    reason = "integration tests compile their shared support independently"
)]
pub(crate) fn current_thread_host() -> Runtime {
    Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the synchronous caller owns its explicit current-thread host")
}
