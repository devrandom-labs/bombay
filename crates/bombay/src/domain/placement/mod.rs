//! Pure `sans-IO` ownership-grant, eligibility, and failover state machines (`ADR 0001` Layer 2a).

#![allow(
    dead_code,
    unused_imports,
    reason = "the standalone placement layer verifies the decisions before the authority wiring in #483"
)]

mod constraints;
mod failover;
mod grant;

pub use crate::domain::durable::HostingEpoch as OwnershipEpoch;
pub use constraints::{
    Affinity, Candidacy, Candidate, Durability, EligibilityRefusal, FamilyPolicy, PlacementMode,
    PlacementPolicy, ReplicationMode, Resources,
};
pub(crate) use failover::migration::{
    CutoverProposal, CutoverRefusal, CutoverView, MigrationCutover, MigrationGateRefusal,
    MigrationImage, MigrationRecovery, MigrationStartRefusal, QuiescedMigration, Quiescence,
    QuiescenceProgress, QuiescenceRefusal,
};
pub(crate) use failover::restore::{
    CredentialHead, CredentialScope, ExternalHistory, RestoreCredential, RestoreHead,
    RestoreRefusal, RestoreRequest, RestoreScope, RestoreSnapshot, RestoreStream, SnapshotId,
    SnapshotRestoreFence,
};
pub use failover::{AdmissionRefusal, MigrationId};
pub(crate) use failover::{
    LeaseLossRestriction, MigrationAttempt, OwnershipLoss, PeerContact, PeerFollowUp, PeerHealth,
    PeerHealthState, PeerObservation, PeerObservationResult, PeerOwnershipObservation, PeerReport,
    PeerReportRefusal, RetirementEvidence, SourceGate, VolatileDecision, VolatileLossEvidence,
    VolatileLossPolicy, VolatileRecovery, VolatileRefusal, VolatileState,
};
pub use grant::{
    AuthorityView, FenceRefusal, Holder, Lease, Ownership, PlacementClaim, PlacementGrant,
    PlacementRefusal, PlacementRequest, PlacementScope,
};
