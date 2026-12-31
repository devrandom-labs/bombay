//! Torture harnesses that verification suites share: cancellation at every
//! await point, and heap budgets for untrusted input.

mod allocation;
mod cancellation;

pub use allocation::BoundedAllocTracker;
pub use cancellation::assert_cancellation_safe;
