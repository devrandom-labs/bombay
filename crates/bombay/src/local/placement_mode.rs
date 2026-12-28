//! Single-node or authoritative-cluster placement selection (`ADR 0001` Layer 2b).

use core::convert::Infallible;
use core::error::Error;

use crate::domain::auth::{AuthorityTime, DeploymentId};
use crate::domain::durable::StreamVersion;
use crate::domain::placement::{
    Holder, OwnershipEpoch, PlacementClaim, PlacementGrant, PlacementScope,
};
use crate::local::placement_memory::InMemoryPlacementAuthority;
use crate::ports::placement::{
    AbortOutcome, AuthorityClock, GrantAcquisition, GrantRenewal, MigrationAuthorityPort,
    MigrationPortError, MigrationRead, PlacementAuthorityPort, PlacementPortError, PlacementRead,
    QuiescedImage, SourceFreeze,
};

/// Unified single-node vs authoritative-cluster placement mode (`mnesis` DX pattern).
///
/// `Local` wraps a real fail-closed single-node [`InMemoryPlacementAuthority`]
/// rather than bypassing placement checks.
#[derive(Debug)]
pub enum PlacementAuthorityMode<Authority = InMemoryPlacementAuthority> {
    Local(InMemoryPlacementAuthority),
    Authoritative(Authority),
}

impl PlacementAuthorityMode<InMemoryPlacementAuthority> {
    /// Construct a fail-closed single-node placement mode for `(deployment, holder)`.
    #[must_use]
    pub fn local(deployment: DeploymentId, holder: Holder) -> Self {
        Self::Local(InMemoryPlacementAuthority::local(deployment, holder))
    }
}

impl<Authority: AuthorityClock> AuthorityClock for PlacementAuthorityMode<Authority> {
    fn now(&self) -> AuthorityTime {
        match self {
            Self::Local(local) => local.now(),
            Self::Authoritative(authority) => authority.now(),
        }
    }
}

impl<Authority: PlacementAuthorityPort> PlacementAuthorityPort
    for PlacementAuthorityMode<Authority>
{
    type Error = Authority::Error;

    async fn acquire(
        &self,
        request: GrantAcquisition,
    ) -> Result<PlacementGrant, PlacementPortError<Self::Error>> {
        match self {
            Self::Local(local) => local
                .acquire(request)
                .await
                .map_err(lift_infallible_port_error),
            Self::Authoritative(authority) => authority.acquire(request).await,
        }
    }

    async fn renew(
        &self,
        request: GrantRenewal,
    ) -> Result<PlacementGrant, PlacementPortError<Self::Error>> {
        match self {
            Self::Local(local) => local
                .renew(request)
                .await
                .map_err(lift_infallible_port_error),
            Self::Authoritative(authority) => authority.renew(request).await,
        }
    }

    async fn release(
        &self,
        claim: &PlacementClaim,
    ) -> Result<OwnershipEpoch, PlacementPortError<Self::Error>> {
        match self {
            Self::Local(local) => local
                .release(claim)
                .await
                .map_err(lift_infallible_port_error),
            Self::Authoritative(authority) => authority.release(claim).await,
        }
    }

    async fn observe(
        &self,
        scope: &PlacementScope,
    ) -> Result<PlacementRead, PlacementPortError<Self::Error>> {
        match self {
            Self::Local(local) => local
                .observe(scope)
                .await
                .map_err(lift_infallible_port_error),
            Self::Authoritative(authority) => authority.observe(scope).await,
        }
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

fn lift_infallible_port_error<Cause: Error + Send + Sync + 'static>(
    error: PlacementPortError<Infallible>,
) -> PlacementPortError<Cause> {
    match error {
        PlacementPortError::Membership(refusal) => PlacementPortError::Membership(refusal),
        PlacementPortError::Refused(refusal) => PlacementPortError::Refused(refusal),
        PlacementPortError::Fence(fence) => PlacementPortError::Fence(fence),
        PlacementPortError::CapacityExhausted => PlacementPortError::CapacityExhausted,
        PlacementPortError::Unavailable(impossible) | PlacementPortError::Uncertain(impossible) => {
            match impossible {}
        }
    }
}
