//! Generic fault-injecting decorator implementing [`PlacementAuthorityPort`] over any `Authority`.

use core::error::Error;
use core::future::Future;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::ports::placement::{
    AbortOutcome, AuthorityClock, AuthorityTime, GrantAcquisition, GrantRenewal,
    MigrationAuthorityPort, MigrationPortError, MigrationRead, OwnershipEpoch,
    PlacementAuthorityPort, PlacementClaim, PlacementGrant, PlacementPortError, PlacementRead,
    PlacementScope, QuiescedImage, SourceFreeze, StreamVersion,
};

/// Portable fault-injection modes exercisable against any [`PlacementAuthorityPort`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum PlacementFaultMode {
    #[default]
    PassThrough,
    Unavailable,
    UncertainBeforeCommit,
    UncertainAfterCommit,
}

/// Typed fault-wrapper error conserving inner authority errors (`ADR 0001` Law 2).
#[derive(Debug, thiserror::Error)]
pub enum PlacementFaultError<InnerError: Error + Send + Sync + 'static> {
    #[error("inner placement authority failed")]
    Inner(#[source] InnerError),
    #[error("injected placement authority unavailability")]
    InjectedUnavailable,
    #[error("injected uncertain placement authority outcome")]
    InjectedUncertainty,
}

/// Generic fault-injecting decorator over any [`PlacementAuthorityPort`].
///
/// Fault semantics:
/// - `Unavailable`: fails `acquire`, `renew`, `release`, and `observe` with
///   [`PlacementPortError::Unavailable`].
/// - `UncertainBeforeCommit`: fails mutating calls (`acquire`/`renew`/`release`)
///   before delegating with [`PlacementPortError::Uncertain`]; `observe` passes
///   through so callers can re-observe.
/// - `UncertainAfterCommit`: delegates mutating calls to `inner`, then returns
///   [`PlacementPortError::Uncertain`] on `Ok` (preserving inner errors as-is);
///   `observe` passes through so callers can re-observe the committed state.
///
/// [`MigrationAuthorityPort`] follows the same rules: `freeze`, `record_quiescence` and
/// `abort` are mutating calls, and `migration` is a read like `observe`.
#[derive(Clone, Debug)]
pub struct FaultyPlacementAuthority<Authority> {
    inner: Authority,
    mode: Arc<Mutex<PlacementFaultMode>>,
}

impl<Authority> FaultyPlacementAuthority<Authority> {
    /// Wrap `inner` starting in [`PlacementFaultMode::PassThrough`].
    #[must_use]
    pub fn new(inner: Authority) -> Self {
        Self {
            inner,
            mode: Arc::new(Mutex::new(PlacementFaultMode::PassThrough)),
        }
    }

    /// Set the active fault-injection mode for subsequent port calls.
    pub fn set_mode(&self, mode: PlacementFaultMode) {
        let mut guard = self.mode.lock();
        *guard = mode;
    }

    /// Read the active fault-injection mode.
    #[must_use]
    pub fn mode(&self) -> PlacementFaultMode {
        let guard = self.mode.lock();
        *guard
    }

    /// Borrow the wrapped authority.
    #[must_use]
    pub const fn inner(&self) -> &Authority {
        &self.inner
    }

    /// Unwrap and return the inner authority.
    #[must_use]
    pub fn into_inner(self) -> Authority {
        self.inner
    }
}

impl<Authority: AuthorityClock> AuthorityClock for FaultyPlacementAuthority<Authority> {
    fn now(&self) -> AuthorityTime {
        self.inner.now()
    }
}

fn map_port_error<InnerError: Error + Send + Sync + 'static>(
    error: PlacementPortError<InnerError>,
) -> PlacementPortError<PlacementFaultError<InnerError>> {
    match error {
        PlacementPortError::Membership(refusal) => PlacementPortError::Membership(refusal),
        PlacementPortError::Refused(refusal) => PlacementPortError::Refused(refusal),
        PlacementPortError::Fence(fence) => PlacementPortError::Fence(fence),
        PlacementPortError::CapacityExhausted => PlacementPortError::CapacityExhausted,
        PlacementPortError::Unavailable(cause) => {
            PlacementPortError::Unavailable(PlacementFaultError::Inner(cause))
        }
        PlacementPortError::Uncertain(cause) => {
            PlacementPortError::Uncertain(PlacementFaultError::Inner(cause))
        }
    }
}

impl<Authority: PlacementAuthorityPort> PlacementAuthorityPort
    for FaultyPlacementAuthority<Authority>
{
    type Error = PlacementFaultError<Authority::Error>;

    async fn acquire(
        &self,
        request: GrantAcquisition,
    ) -> Result<PlacementGrant, PlacementPortError<Self::Error>> {
        match self.mode() {
            PlacementFaultMode::PassThrough => {
                self.inner.acquire(request).await.map_err(map_port_error)
            }
            PlacementFaultMode::Unavailable => Err(PlacementPortError::Unavailable(
                PlacementFaultError::InjectedUnavailable,
            )),
            PlacementFaultMode::UncertainBeforeCommit => Err(PlacementPortError::Uncertain(
                PlacementFaultError::InjectedUncertainty,
            )),
            PlacementFaultMode::UncertainAfterCommit => {
                let _ = self.inner.acquire(request).await.map_err(map_port_error)?;
                Err(PlacementPortError::Uncertain(
                    PlacementFaultError::InjectedUncertainty,
                ))
            }
        }
    }

    async fn renew(
        &self,
        request: GrantRenewal,
    ) -> Result<PlacementGrant, PlacementPortError<Self::Error>> {
        match self.mode() {
            PlacementFaultMode::PassThrough => {
                self.inner.renew(request).await.map_err(map_port_error)
            }
            PlacementFaultMode::Unavailable => Err(PlacementPortError::Unavailable(
                PlacementFaultError::InjectedUnavailable,
            )),
            PlacementFaultMode::UncertainBeforeCommit => Err(PlacementPortError::Uncertain(
                PlacementFaultError::InjectedUncertainty,
            )),
            PlacementFaultMode::UncertainAfterCommit => {
                let _ = self.inner.renew(request).await.map_err(map_port_error)?;
                Err(PlacementPortError::Uncertain(
                    PlacementFaultError::InjectedUncertainty,
                ))
            }
        }
    }

    async fn release(
        &self,
        claim: &PlacementClaim,
    ) -> Result<OwnershipEpoch, PlacementPortError<Self::Error>> {
        match self.mode() {
            PlacementFaultMode::PassThrough => {
                self.inner.release(claim).await.map_err(map_port_error)
            }
            PlacementFaultMode::Unavailable => Err(PlacementPortError::Unavailable(
                PlacementFaultError::InjectedUnavailable,
            )),
            PlacementFaultMode::UncertainBeforeCommit => Err(PlacementPortError::Uncertain(
                PlacementFaultError::InjectedUncertainty,
            )),
            PlacementFaultMode::UncertainAfterCommit => {
                let _released = self.inner.release(claim).await.map_err(map_port_error)?;
                Err(PlacementPortError::Uncertain(
                    PlacementFaultError::InjectedUncertainty,
                ))
            }
        }
    }

    async fn observe(
        &self,
        scope: &PlacementScope,
    ) -> Result<PlacementRead, PlacementPortError<Self::Error>> {
        match self.mode() {
            PlacementFaultMode::Unavailable => Err(PlacementPortError::Unavailable(
                PlacementFaultError::InjectedUnavailable,
            )),
            PlacementFaultMode::PassThrough
            | PlacementFaultMode::UncertainBeforeCommit
            | PlacementFaultMode::UncertainAfterCommit => {
                self.inner.observe(scope).await.map_err(map_port_error)
            }
        }
    }
}

fn map_migration_error<InnerError: Error + Send + Sync + 'static>(
    error: MigrationPortError<InnerError>,
) -> MigrationPortError<PlacementFaultError<InnerError>> {
    match error {
        MigrationPortError::Refused(refusal) => MigrationPortError::Refused(refusal),
        MigrationPortError::Placement(placement) => {
            MigrationPortError::Placement(map_port_error(placement))
        }
    }
}

impl<Authority: MigrationAuthorityPort> FaultyPlacementAuthority<Authority> {
    /// Apply the active fault mode to one migration mutation. `commit` is only called when the
    /// mode lets the mutation reach the inner authority, because a ready future commits when built.
    async fn mutate<Output, Commit>(
        &self,
        commit: impl FnOnce() -> Commit,
    ) -> Result<Output, MigrationPortError<PlacementFaultError<Authority::Error>>>
    where
        Commit: Future<Output = Result<Output, MigrationPortError<Authority::Error>>>,
    {
        match self.mode() {
            PlacementFaultMode::PassThrough => commit().await.map_err(map_migration_error),
            PlacementFaultMode::Unavailable => Err(MigrationPortError::Placement(
                PlacementPortError::Unavailable(PlacementFaultError::InjectedUnavailable),
            )),
            PlacementFaultMode::UncertainBeforeCommit => Err(MigrationPortError::Placement(
                PlacementPortError::Uncertain(PlacementFaultError::InjectedUncertainty),
            )),
            PlacementFaultMode::UncertainAfterCommit => {
                let _committed = commit().await.map_err(map_migration_error)?;
                Err(MigrationPortError::Placement(
                    PlacementPortError::Uncertain(PlacementFaultError::InjectedUncertainty),
                ))
            }
        }
    }
}

impl<Authority: MigrationAuthorityPort> MigrationAuthorityPort
    for FaultyPlacementAuthority<Authority>
{
    async fn freeze(&self, freeze: SourceFreeze) -> Result<(), MigrationPortError<Self::Error>> {
        self.mutate(|| self.inner.freeze(freeze)).await
    }

    async fn record_quiescence(
        &self,
        freeze: &SourceFreeze,
        recovery: StreamVersion,
    ) -> Result<QuiescedImage, MigrationPortError<Self::Error>> {
        self.mutate(|| self.inner.record_quiescence(freeze, recovery))
            .await
    }

    async fn abort(
        &self,
        freeze: &SourceFreeze,
    ) -> Result<AbortOutcome, MigrationPortError<Self::Error>> {
        self.mutate(|| self.inner.abort(freeze)).await
    }

    async fn migration(
        &self,
        scope: &PlacementScope,
    ) -> Result<MigrationRead, PlacementPortError<Self::Error>> {
        match self.mode() {
            PlacementFaultMode::Unavailable => Err(PlacementPortError::Unavailable(
                PlacementFaultError::InjectedUnavailable,
            )),
            PlacementFaultMode::PassThrough
            | PlacementFaultMode::UncertainBeforeCommit
            | PlacementFaultMode::UncertainAfterCommit => {
                self.inner.migration(scope).await.map_err(map_port_error)
            }
        }
    }
}
