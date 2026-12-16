//! Attempt-bound planned-migration authority protocol (`FAIL-07`, `FAIL-08`).

use core::convert::Infallible;
use core::error::Error;
use core::future::Future;
use std::sync::Arc;

use crate::domain::durable::StreamVersion;
use crate::domain::placement::{
    FenceRefusal, MigrationId, OwnershipEpoch, PlacementClaim, PlacementScope,
};

use super::snapshot::SourceFreeze;
use super::{
    PlacementAuthorityMode, PlacementAuthorityPort, PlacementPortError, lift_infallible_port_error,
};

/// The settled final durable image of one entity under one attempt. `recovery` is a lower
/// bound: an uncertain write may still land until the store epoch moves.
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QuiescedImage {
    pub migration: MigrationId,
    pub recovery: StreamVersion,
}

/// Authority-side state of the one active planned migration on a scope (`FAIL-07`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MigrationStanding {
    Frozen(SourceFreeze),
    Quiesced {
        freeze: SourceFreeze,
        recovery: StreamVersion,
    },
}

impl MigrationStanding {
    /// The freeze this standing holds, whether or not quiescence was recorded.
    #[must_use]
    pub const fn freeze(&self) -> &SourceFreeze {
        match self {
            Self::Frozen(freeze) | Self::Quiesced { freeze, .. } => freeze,
        }
    }
}

/// A committed planned handoff.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HandoffRecord {
    pub migration: MigrationId,
    pub source: PlacementClaim,
    pub claim: PlacementClaim,
    pub recovery: StreamVersion,
}

impl HandoffRecord {
    /// Whether this record is the cutover of exactly `freeze`: same id, source claim and target.
    #[must_use]
    pub fn matches(&self, freeze: &SourceFreeze) -> bool {
        self.migration == freeze.id()
            && self.source == *freeze.source()
            && self.claim.holder == *freeze.target()
    }
}

/// The planned handoff a target commit binds against a live quiesced source (`FAIL-07`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlannedHandoff {
    pub migration: MigrationId,
    pub source: PlacementClaim,
    pub recovery: StreamVersion,
}

impl PlannedHandoff {
    /// The committed handoff once the target holds `claim`.
    #[must_use]
    pub fn commit(self, claim: PlacementClaim) -> HandoffRecord {
        HandoffRecord {
            migration: self.migration,
            source: self.source,
            claim,
            recovery: self.recovery,
        }
    }
}

/// How the last attempt on a scope ended.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AttemptEnd {
    Aborted(SourceFreeze),
    CutOver(Box<HandoffRecord>),
    /// A commit outside the attempt ended it: the source released, or a lapse failover committed.
    Overtaken {
        freeze: SourceFreeze,
        epoch: OwnershipEpoch,
    },
}

/// What a committed `abort` established.
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AbortOutcome {
    /// The freeze is gone and the exact source lease passes the fence.
    Reopened,
    /// The freeze is gone, but the source lease no longer passes the fence: the source must not reopen.
    SourceEnded(FenceRefusal),
    /// The cutover committed first (`F-41`, `FAIL-08`).
    CutOver(Box<HandoffRecord>),
}

/// Why the authority refused a migration call.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MigrationRefusal {
    /// Another attempt is active.
    AlreadyActive { active: MigrationId },
    /// Attempt ids strictly increase per scope; this one is not above the high-water mark.
    StaleAttempt { high_water: MigrationId },
    /// The call names an attempt the authority cannot act on: `abort` of any attempt while another
    /// is active, or of one neither active nor the last ended; `record_quiescence` of one that is
    /// not active and has no committed cutover. `active` names the active attempt, if any.
    WrongAttempt { active: Option<MigrationId> },
    /// A retry offered a version below the one already recorded.
    QuiescenceRegressed {
        recorded: StreamVersion,
        offered: StreamVersion,
    },
    /// A two-phase transfer is in flight on the scope.
    TransferPending,
    /// The attempt's exact source lease does not pass the fence.
    Fence(FenceRefusal),
}

/// Typed migration port error preserving `Uncertain` mutation outcomes (`ADR 0001` Law 2).
#[must_use]
#[derive(Debug, thiserror::Error)]
pub enum MigrationPortError<Cause: Error + Send + Sync + 'static = Infallible> {
    #[error("migration refused: {0:?}")]
    Refused(MigrationRefusal),
    #[error(transparent)]
    Placement(#[from] PlacementPortError<Cause>),
}

/// The authority's migration state for one scope.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct MigrationRead {
    pub active: Option<MigrationStanding>,
    pub last: Option<AttemptEnd>,
    /// The committed handoff, kept until a commit at a higher epoch.
    pub handoff: Option<HandoffRecord>,
}

/// Attempt-bound planned-migration protocol (`FAIL-07`, `FAIL-08`). Every method is serialized
/// with `acquire`, `renew`, `release`, durable `reserve`/`confirm` and each other on the same scope.
///
/// # Protocol
///
/// - [`Self::freeze`] installs the one active attempt. It refuses
///   [`MigrationRefusal::TransferPending`] first, while a two-phase transfer is in flight. An
///   exact retry of the active attempt then succeeds and changes nothing. Otherwise it refuses
///   [`MigrationRefusal::AlreadyActive`], then [`MigrationRefusal::StaleAttempt`] (attempt ids
///   strictly increase per scope), then [`MigrationRefusal::Fence`] for a source that fails the
///   fence.
/// - [`Self::record_quiescence`] records the source's final version once per attempt; the first
///   record wins, and a later retry at or above it returns the recorded image.
/// - [`Self::abort`] ends the attempt and reports whether the exact source lease may reopen. In
///   order: it returns the cutover when one committed first; refuses
///   [`MigrationRefusal::WrongAttempt`] while another attempt is active; refuses
///   [`MigrationRefusal::TransferPending`] while a two-phase transfer is in flight; repeats the
///   outcome for the last ended attempt (an idempotent retry); ends the active attempt; and
///   otherwise refuses [`MigrationRefusal::WrongAttempt`]. It never reports
///   [`AbortOutcome::Reopened`] while another attempt is active or a transfer is pending.
/// - While the source lease is live, a supersede of it is refused (`MIG-04`): a non-target's
///   always, and the target's until quiescence is recorded. The target's commit against a live
///   [`MigrationStanding::Quiesced`] source is planned: it ends the attempt as
///   [`AttemptEnd::CutOver`] and records the [`HandoffRecord`]. A durable reservation binds its
///   [`PlannedHandoff`] at reserve time, and `confirm` records the authority's saved handoff.
/// - Every other committed `acquire`, durable `confirm` or `release` that changes the scope's
///   holder or epoch ends the active attempt as [`AttemptEnd::Overtaken`]. `renew` does not end it.
/// - While the successor holds exactly the handed-off claim live, the handoff fences the source
///   (`MIG-05`, `F-41`): every holder on the source node when the handoff crossed nodes, otherwise
///   exactly the source session. The target of an active freeze is not fenced. A commit at a higher
///   epoch clears the handoff.
pub trait MigrationAuthorityPort: PlacementAuthorityPort {
    /// Freeze `freeze.source()` for a handoff to `freeze.target()`.
    fn freeze(
        &self,
        freeze: SourceFreeze,
    ) -> impl Future<Output = Result<(), MigrationPortError<Self::Error>>> + Send + '_;

    /// Record `recovery` once per attempt and return the recorded image.
    fn record_quiescence<'a>(
        &'a self,
        freeze: &'a SourceFreeze,
        recovery: StreamVersion,
    ) -> impl Future<Output = Result<QuiescedImage, MigrationPortError<Self::Error>>> + Send + 'a;

    /// End `freeze`'s attempt without a cutover.
    fn abort<'a>(
        &'a self,
        freeze: &'a SourceFreeze,
    ) -> impl Future<Output = Result<AbortOutcome, MigrationPortError<Self::Error>>> + Send + 'a;

    /// Read the migration state of `scope`.
    fn migration<'a>(
        &'a self,
        scope: &'a PlacementScope,
    ) -> impl Future<Output = Result<MigrationRead, PlacementPortError<Self::Error>>> + Send + 'a;
}

impl<Authority: MigrationAuthorityPort> MigrationAuthorityPort for Arc<Authority> {
    fn freeze(
        &self,
        freeze: SourceFreeze,
    ) -> impl Future<Output = Result<(), MigrationPortError<Self::Error>>> + Send + '_ {
        (**self).freeze(freeze)
    }

    fn record_quiescence<'a>(
        &'a self,
        freeze: &'a SourceFreeze,
        recovery: StreamVersion,
    ) -> impl Future<Output = Result<QuiescedImage, MigrationPortError<Self::Error>>> + Send + 'a
    {
        (**self).record_quiescence(freeze, recovery)
    }

    fn abort<'a>(
        &'a self,
        freeze: &'a SourceFreeze,
    ) -> impl Future<Output = Result<AbortOutcome, MigrationPortError<Self::Error>>> + Send + 'a
    {
        (**self).abort(freeze)
    }

    fn migration<'a>(
        &'a self,
        scope: &'a PlacementScope,
    ) -> impl Future<Output = Result<MigrationRead, PlacementPortError<Self::Error>>> + Send + 'a
    {
        (**self).migration(scope)
    }
}

impl<Authority: MigrationAuthorityPort> MigrationAuthorityPort
    for PlacementAuthorityMode<Authority>
{
    async fn freeze(&self, freeze: SourceFreeze) -> Result<(), MigrationPortError<Self::Error>> {
        match self {
            Self::Local(local) => local
                .freeze(freeze)
                .await
                .map_err(lift_infallible_migration_error),
            Self::Authoritative(authority) => authority.freeze(freeze).await,
        }
    }

    async fn record_quiescence(
        &self,
        freeze: &SourceFreeze,
        recovery: StreamVersion,
    ) -> Result<QuiescedImage, MigrationPortError<Self::Error>> {
        match self {
            Self::Local(local) => local
                .record_quiescence(freeze, recovery)
                .await
                .map_err(lift_infallible_migration_error),
            Self::Authoritative(authority) => authority.record_quiescence(freeze, recovery).await,
        }
    }

    async fn abort(
        &self,
        freeze: &SourceFreeze,
    ) -> Result<AbortOutcome, MigrationPortError<Self::Error>> {
        match self {
            Self::Local(local) => local
                .abort(freeze)
                .await
                .map_err(lift_infallible_migration_error),
            Self::Authoritative(authority) => authority.abort(freeze).await,
        }
    }

    async fn migration(
        &self,
        scope: &PlacementScope,
    ) -> Result<MigrationRead, PlacementPortError<Self::Error>> {
        match self {
            Self::Local(local) => local
                .migration(scope)
                .await
                .map_err(lift_infallible_port_error),
            Self::Authoritative(authority) => authority.migration(scope).await,
        }
    }
}

fn lift_infallible_migration_error<Cause: Error + Send + Sync + 'static>(
    error: MigrationPortError<Infallible>,
) -> MigrationPortError<Cause> {
    match error {
        MigrationPortError::Refused(refusal) => MigrationPortError::Refused(refusal),
        MigrationPortError::Placement(placement) => {
            MigrationPortError::Placement(lift_infallible_port_error(placement))
        }
    }
}
