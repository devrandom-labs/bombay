//! Pure `sans-IO` ownership-grant, eligibility, and failover state machines (`ADR 0001` Layer 2a).

#![allow(
    dead_code,
    unused_imports,
    reason = "the standalone placement layer verifies the decisions before the authority wiring in #483"
)]

mod constraints;
mod failover;
mod grant;
#[cfg(feature = "durable")]
mod shard_assignment;
#[cfg(feature = "durable")]
mod shard_hash;
#[cfg(feature = "durable")]
mod shard_lease;

pub use crate::domain::durable::HostingEpoch as OwnershipEpoch;
pub use constraints::{
    Affinity, Candidacy, Candidate, Durability, EligibilityRefusal, FamilyPolicy, PlacementMode,
    PlacementPolicy, ReplicationMode, Resources,
};
pub(crate) use failover::migration::{
    CutoverProposal, CutoverRefusal, CutoverView, MigrationCutover, MigrationImage,
    MigrationRecovery, QuiescedMigration, Quiescence, QuiescenceProgress,
};
pub use failover::migration::{MigrationGateRefusal, MigrationStartRefusal, QuiescenceRefusal};
pub use failover::restore::RestoreRefusal;
pub(crate) use failover::restore::{
    CredentialHead, CredentialScope, ExternalHistory, RestoreCredential, RestoreHead,
    RestoreRequest, RestoreScope, RestoreSnapshot, RestoreStream, SnapshotId, SnapshotRestoreFence,
};
pub(crate) use failover::{
    AcquireIntent, BoundPrior, LeaseLossRestriction, MigrationAttempt, OwnershipLoss, PeerContact,
    PeerFollowUp, PeerHealth, PeerHealthState, PeerObservation, PeerObservationResult,
    PeerOwnershipObservation, PeerReport, PeerReportRefusal, RetirementEvidence, SourceGate,
    VolatileDecision, VolatileLossEvidence, VolatileLossPolicy, VolatilePrior, VolatileRecovery,
};
pub use failover::{
    AdmissionRefusal, MigrationId, PriorIdentity, PriorRefusal, VolatileRefusal, VolatileState,
};
pub use grant::{
    AuthorityView, FenceRefusal, Holder, Lease, Ownership, PlacementClaim, PlacementGrant,
    PlacementRefusal, PlacementRequest, PlacementScope,
};
#[cfg(feature = "durable")]
pub use shard_assignment::{MemberId, ShardSeat, ShardSeats};
#[cfg(feature = "durable")]
pub use shard_hash::{ShardCount, ShardId, shard_for_key};
#[cfg(feature = "durable")]
pub use shard_lease::{LeaseTerm, LeaseTermError};
