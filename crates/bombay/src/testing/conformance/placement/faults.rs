//! Generic fault-injecting decorator implementing [`PlacementAuthorityPort`] over any `Authority`.

use core::error::Error;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::ports::placement::{
    AuthorityClock, AuthorityTime, GrantAcquisition, GrantRenewal, OwnershipEpoch,
    PlacementAuthorityPort, PlacementClaim, PlacementGrant, PlacementPortError, PlacementRead,
    PlacementScope,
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
