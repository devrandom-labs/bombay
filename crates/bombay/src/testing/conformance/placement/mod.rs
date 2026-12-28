//! Portable placement authority conformance suite (`PLACE1`: `PLACE-02`, `03`,
//! `03-LAPSE`, `03-RELEASE`, `03-SUCCESSOR`, `05`, `06`, `07`, `10`, `11`).
//!
//! Downstream placement backends (such as `selo`) implement [`PlacementFixture`]
//! and run [`run_placement_conformance`] or [`run_placement_law`]. Backends that also
//! implement `MigrationAuthorityPort` run [`run_migration_conformance`] (`MIG-01`, `02`,
//! `03`, `06`).

mod counting_port;
#[cfg(all(feature = "conformance", feature = "durable", not(bombay_layer_check)))]
mod durable_handoff;
mod faults;
mod laws;
mod laws_runtime;
mod migration;
mod reference;
mod retained;
mod write_store;

use core::error::Error;
use core::fmt;
use core::future::{Future, ready};
use core::num::NonZeroU64;

use crate::ports::placement::{
    AuthorityClock, AuthorityTime, DeploymentId, Holder, MemberEligibility, PlacementAuthorityPort,
    PlacementPortError,
};

#[cfg(all(feature = "conformance", feature = "durable", not(bombay_layer_check)))]
pub use durable_handoff::run_placement_durable_handoff_law;
pub use faults::{FaultyPlacementAuthority, PlacementFaultError, PlacementFaultMode};
pub use migration::{
    MigrationConformanceFailure, MigrationLaw, run_migration_conformance, run_migration_law,
};
pub use reference::{
    ReferencePlacementAuthority, ReferencePlacementConfig, ReferencePlacementFixture,
    ReferencePlacementFixtureError,
};
pub use retained::ReferenceRetainedAuthority;

/// The ten placement laws verified by the portable conformance suite (`PLACE1`).
#[must_use]
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub enum PlacementLaw {
    Place02WrongHostAdmission,
    Place03MonotonicEpochAndSplitBrain,
    Place03LapseStaysVisible,
    Place03VacantOnlyByRelease,
    Place03ConsecutiveIssuance,
    Place05GrantGatedActivation,
    Place06EpochFencedAdmission,
    Place07DurableWriteFenceHandoff,
    Place10ActivationStormBounds,
    Place11RouteCacheNonAuthority,
}

impl PlacementLaw {
    /// All ten placement laws in canonical execution order.
    pub const ALL: [Self; 10] = [
        Self::Place02WrongHostAdmission,
        Self::Place03MonotonicEpochAndSplitBrain,
        Self::Place03LapseStaysVisible,
        Self::Place03VacantOnlyByRelease,
        Self::Place03ConsecutiveIssuance,
        Self::Place05GrantGatedActivation,
        Self::Place06EpochFencedAdmission,
        Self::Place07DurableWriteFenceHandoff,
        Self::Place10ActivationStormBounds,
        Self::Place11RouteCacheNonAuthority,
    ];

    /// Stable law identifier (e.g. `"PLACE-02"`, `"PLACE-05"`).
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::Place02WrongHostAdmission => "PLACE-02",
            Self::Place03MonotonicEpochAndSplitBrain => "PLACE-03",
            Self::Place03LapseStaysVisible => "PLACE-03-LAPSE",
            Self::Place03VacantOnlyByRelease => "PLACE-03-RELEASE",
            Self::Place03ConsecutiveIssuance => "PLACE-03-SUCCESSOR",
            Self::Place05GrantGatedActivation => "PLACE-05",
            Self::Place06EpochFencedAdmission => "PLACE-06",
            Self::Place07DurableWriteFenceHandoff => "PLACE-07",
            Self::Place10ActivationStormBounds => "PLACE-10",
            Self::Place11RouteCacheNonAuthority => "PLACE-11",
        }
    }
}

impl fmt::Display for PlacementLaw {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.code())
    }
}

/// Portable fixture trait implemented by downstream placement backends.
///
/// `Fixture::Authority` does not need to implement `Clone`: the conformance
/// runner wraps `open()` in `Arc`, explicitly drops all runtime handles, and
/// reclaims ownership via `Arc::try_unwrap` before calling [`Self::close`].
pub trait PlacementFixture: Send + Sync + 'static {
    type Authority: PlacementAuthorityPort;
    type Clock: AuthorityClock;
    type Error: Error + Send + Sync + 'static;

    /// Open a fresh isolated placement authority instance for one law run.
    fn open(&self) -> impl Future<Output = Result<Self::Authority, Self::Error>> + Send;

    /// Obtain an [`AuthorityClock`] handle synchronized with `authority`.
    fn clock(&self, authority: &Self::Authority) -> Self::Clock;

    /// Advance the monotonic authority clock by `delta` ticks.
    fn advance_clock_by(
        &self,
        authority: &Self::Authority,
        delta: NonZeroU64,
    ) -> impl Future<Output = Result<AuthorityTime, Self::Error>> + Send;

    /// Configure cluster membership eligibility for `(deployment, holder)`.
    fn set_member_eligibility(
        &self,
        authority: &Self::Authority,
        deployment: &DeploymentId,
        holder: &Holder,
        eligibility: MemberEligibility,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Release resources owned by `authority` after a law completes.
    fn close(
        &self,
        _authority: Self::Authority,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        ready(Ok(()))
    }
}

/// Summary returned when a fixture satisfies every placement conformance law.
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlacementConformanceReport {
    verified: Vec<PlacementLaw>,
}

impl PlacementConformanceReport {
    /// Laws verified in execution order.
    #[must_use]
    pub fn verified(&self) -> &[PlacementLaw] {
        &self.verified
    }

    /// Number of verified laws.
    #[must_use]
    pub fn len(&self) -> usize {
        self.verified.len()
    }

    /// Whether zero laws were verified.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.verified.is_empty()
    }
}

/// Typed failure returned by [`run_placement_conformance`] and [`run_placement_law`].
#[must_use]
#[derive(Debug, thiserror::Error)]
pub enum PlacementConformanceFailure<FixtureError, PortError>
where
    FixtureError: Error + Send + Sync + 'static,
    PortError: Error + Send + Sync + 'static,
{
    #[error("placement fixture setup or teardown failed")]
    Fixture(#[source] Box<FixtureError>),
    #[error("placement authority port returned unexpected error")]
    Port(#[source] Box<PlacementPortError<PortError>>),
    #[error("placement law {law} violated: {detail}")]
    InvariantViolated { law: PlacementLaw, detail: String },
}

/// Execute all ten placement laws in [`PlacementLaw::ALL`] against `fixture`.
///
/// # Errors
/// Returns the first [`PlacementConformanceFailure`] encountered.
pub async fn run_placement_conformance<Fixture: PlacementFixture>(
    fixture: &Fixture,
) -> Result<
    PlacementConformanceReport,
    PlacementConformanceFailure<
        Fixture::Error,
        <Fixture::Authority as PlacementAuthorityPort>::Error,
    >,
> {
    let mut verified = Vec::with_capacity(PlacementLaw::ALL.len());
    for law in PlacementLaw::ALL {
        run_placement_law(fixture, law).await?;
        verified.push(law);
    }
    Ok(PlacementConformanceReport { verified })
}

/// Execute one specific [`PlacementLaw`] against `fixture`.
///
/// # Errors
/// Returns [`PlacementConformanceFailure`] if the fixture or authority violates `law`.
pub async fn run_placement_law<Fixture: PlacementFixture>(
    fixture: &Fixture,
    law: PlacementLaw,
) -> Result<
    (),
    PlacementConformanceFailure<
        Fixture::Error,
        <Fixture::Authority as PlacementAuthorityPort>::Error,
    >,
> {
    laws::run_law(fixture, law).await
}
