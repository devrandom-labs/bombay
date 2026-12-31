//! Pure job identity, schedule, lease and settlement decisions.
//!
//! A job is one stored row. This module decides what that row becomes when a
//! runner finds it, when its attempt ends and when its lease is renewed. It
//! reads no clock and no store: the caller passes every instant in and commits
//! every returned step under the revision it read.

mod identity;
mod machine;
mod scan;
mod schedule;
mod timings;

pub use identity::{
    EventOrigin, IdempotencyKey, JobId, JobKeyError, JobNameError, JobOrigin, JobQueueName,
    RowOrigin, UniqueKey,
};
pub use machine::{
    AttemptEnd, Attention, ClaimToken, DiscardReason, InvalidJobRow, JobOutcome, JobPhase, JobRow,
    JobRowFields, JobScheduleError, JobSettleRefusal, JobStep, PayloadFate, PriorAttempt,
    UniqueFate, UniquePolicy,
};
pub use scan::{KeyAdmission, KeyBudget, RowFate, ScanFloor};
pub use schedule::{JobPeriod, JobSchedule, MissedTicks, Occurrence, PersistentTimestamp};
pub use timings::{JobTiming, JobTimings, JobTimingsError, RetryPolicy, RetryPolicyError};
