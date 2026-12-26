//! Delays and deadlines for external adapters and tests.
//!
//! This module is an isolation boundary: it takes [`Duration`] and
//! [`std::time::Instant`], so no `tokio::time` type reaches an application that
//! has no `tokio` dependency.
//!
//! Never call it inside a pure `Behavior` transition, which must not read a
//! clock. An actor schedules its own time through [`timing`](crate::timing) or
//! [`PeriodicActor`](crate::PeriodicActor), which simulation can control.
//!
//! Every function panics when called outside a runtime.

use core::future::{Future, IntoFuture};
use core::time::Duration;
use std::time::Instant;

use tokio::time::error;

/// Wait until `duration` has passed, counted from this call.
///
/// # Panics
/// Panics when called outside a runtime.
pub fn sleep(duration: Duration) -> impl Future<Output = ()> + Send + Sync + use<> {
    tokio::time::sleep(duration)
}

/// Wait until `deadline`. A past deadline completes at once.
///
/// # Panics
/// Panics when called outside a runtime.
pub fn sleep_until(deadline: Instant) -> impl Future<Output = ()> + Send + Sync + use<> {
    tokio::time::sleep_until(deadline.into())
}

/// Wait for `future`, at most `limit` counted from this call.
///
/// Expiry drops `future`. It does not prove that work the future started
/// elsewhere, such as an actor call or [`blocking`](crate::blocking) work,
/// did not run.
///
/// ```
/// use core::future::pending;
/// use core::time::Duration;
///
/// # bombay::run_test(async {
/// assert_eq!(bombay::time::timeout(Duration::from_secs(5), async { 7 }).await, Ok(7));
/// assert!(bombay::time::timeout(Duration::ZERO, pending::<()>()).await.is_err());
/// # });
/// ```
///
/// # Errors
/// The returned future resolves to [`Elapsed`] when the limit passes first.
///
/// # Panics
/// Panics when called outside a runtime.
pub fn timeout<Awaited: IntoFuture>(
    limit: Duration,
    future: Awaited,
) -> impl Future<Output = Result<Awaited::Output, Elapsed>> + use<Awaited> {
    let bounded = tokio::time::timeout(limit, future);
    async move { bounded.await.map_err(Elapsed) }
}

/// Wait for `future`, at most until `deadline`, like [`timeout`].
///
/// # Errors
/// The returned future resolves to [`Elapsed`] when the deadline passes first.
///
/// # Panics
/// Panics when called outside a runtime.
pub fn timeout_at<Awaited: IntoFuture>(
    deadline: Instant,
    future: Awaited,
) -> impl Future<Output = Result<Awaited::Output, Elapsed>> + use<Awaited> {
    let bounded = tokio::time::timeout_at(deadline.into(), future);
    async move { bounded.await.map_err(Elapsed) }
}

/// The deadline passed before the future finished.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("the deadline passed before the future finished")]
pub struct Elapsed(#[source] error::Elapsed);
