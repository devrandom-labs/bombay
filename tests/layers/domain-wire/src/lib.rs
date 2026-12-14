//! Compile the wire domain with its sibling auth and durable domains under sans-IO rules.
//!
//! Compile-time static safety proofs (`QUERY-01`, `QUERY-06`):
//!
//! Single-target [`query::QueryKind::Command`] cannot accept a [`query::FanOutTargetPolicy`]:
//!
//! ```compile_fail
//! use bombay_domain_wire::query::{FanOutTargetPolicy, QueryKind};
//!
//! let _invalid = QueryKind::Command {
//!     target: FanOutTargetPolicy::AllMatching,
//! };
//! ```
//!
//! Single-target [`query::QueryWireDirective::Command`] cannot accept [`query::ExpectedEpoch::AtLeast`]:
//!
//! ```compile_fail
//! use std::num::NonZeroU64;
//! use bombay_domain_wire::query::{
//!     DuplicateResponderPolicy, ExpectedEpoch, MilestoneMode, OwnershipEpoch, QueryWireDirective,
//! };
//!
//! let epoch = OwnershipEpoch::new(NonZeroU64::MIN);
//! let _invalid = QueryWireDirective::Command {
//!     milestones: MilestoneMode::FinalOnly,
//!     duplicates: DuplicateResponderPolicy::FirstAuthoritative,
//!     expected_epoch: ExpectedEpoch::AtLeast(epoch),
//! };
//! ```

pub(crate) mod domain {
    pub(crate) use {bombay_domain_auth as auth, bombay_domain_durable as durable};
}

#[path = "../../../../crates/bombay/src/domain/wire/mod.rs"]
mod wire;

pub use wire::{discovery, json, key, query};
