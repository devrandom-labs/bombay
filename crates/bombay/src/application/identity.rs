//! What an application's identity opens at start and closes at shutdown.

use core::future::{Future, ready};
#[cfg(feature = "durable")]
use std::sync::Arc;

use super::Retired;
#[cfg(feature = "durable")]
use super::registration::StartupRefusal;
use super::registration::{StartRegistrations, StartupError};
#[cfg(feature = "durable")]
use crate::entity::HostIdentity;

/// Why a mesh did not withdraw and close; uninhabited without `remote`.
#[cfg(feature = "remote")]
pub(crate) type CloseFailure = crate::remote_adapter::MeshCloseError;
/// Why a mesh did not withdraw and close; uninhabited without `remote`.
#[cfg(not(feature = "remote"))]
pub(crate) type CloseFailure = core::convert::Infallible;
/// Why an exposed route was not declared; uninhabited without `remote`.
#[cfg(feature = "remote")]
pub(crate) type ExposeFailure = crate::remote_adapter::MeshStartupError;
/// Why an exposed route was not declared; uninhabited without `remote`.
#[cfg(not(feature = "remote"))]
pub(crate) type ExposeFailure = core::convert::Infallible;

/// An application's identity: none, or with `remote` a configured mesh identity.
pub(crate) trait AppIdentity: Send + 'static {
    /// What the started application keeps until shutdown.
    type Running: Send + Sync + 'static;

    /// Open whatever this identity runs, before any actor starts.
    fn open(self) -> impl Future<Output = Result<Self::Running, StartupError>> + Send;

    /// The placement identity hosted aggregate families write under.
    #[cfg(feature = "durable")]
    fn host_identity(running: &Self::Running) -> Option<Arc<HostIdentity>>;

    /// Optional fail-closed discovery withdrawal trigger for fatal store faults (`B5`).
    #[cfg(feature = "durable")]
    fn fault_withdraw_hook(
        _running: &Self::Running,
        _custody: &mut super::Custody,
    ) -> impl Future<Output = Result<Option<tokio::sync::mpsc::Sender<()>>, StartupRefusal>> + Send
    {
        ready(Ok(None))
    }

    /// Mark whether exposure is deferred (`App::start_unexposed`), refusing
    /// dynamic verified topic admission gates until `expose` runs.
    fn set_exposure_deferred(_running: &Self::Running, _deferred: bool) {}

    /// Declare every exposed registration's route, once all actors started.
    fn expose<'a, Actors: StartRegistrations>(
        running: &'a mut Self::Running,
        actors: &'a Actors::Running,
    ) -> impl Future<Output = Result<(), ExposeFailure>> + Send + 'a;

    /// Withdraw every route, answering its accepted calls, before any actor
    /// retires. The actors still reach their peers until [`Self::close`],
    /// which reports a failure of this.
    fn withdraw(_running: &mut Self::Running) -> impl Future<Output = ()> + Send + '_ {
        ready(())
    }

    /// Close, after every actor retired. Withdraws first whatever
    /// [`Self::withdraw`] has not.
    fn close(running: Self::Running) -> impl Future<Output = Result<(), CloseFailure>> + Send;
}

/// The identity of an [`App`](super::App) as generic code names it: `()`, or
/// with `remote` the identity `App::identity` set.
///
/// Sealed: every identity an application accepts implements it, and no other
/// type can. Bound a generic [`StartupBuilder`](super::StartupBuilder) or
/// [`AppSubsystem`](super::AppSubsystem) on it.
#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
pub trait ApplicationIdentity: AppIdentity {}

impl<Identity: AppIdentity> ApplicationIdentity for Identity {}

impl AppIdentity for () {
    type Running = ();

    fn open(self) -> impl Future<Output = Result<(), StartupError>> + Send {
        ready(Ok(()))
    }

    #[cfg(feature = "durable")]
    fn host_identity(_running: &()) -> Option<Arc<HostIdentity>> {
        None
    }

    fn expose<'a, Actors: StartRegistrations>(
        _running: &'a mut (),
        _actors: &'a Actors::Running,
    ) -> impl Future<Output = Result<(), ExposeFailure>> + Send + 'a {
        ready(Ok(()))
    }

    fn close(_running: ()) -> impl Future<Output = Result<(), CloseFailure>> + Send {
        ready(Ok(()))
    }
}

/// The startup error for a route that was not declared, after every started
/// actor retired.
#[cfg_attr(
    not(feature = "remote"),
    expect(
        clippy::needless_pass_by_value,
        reason = "without `remote` no route can be refused"
    )
)]
pub(crate) fn exposure_refused(
    refusal: ExposeFailure,
    #[cfg_attr(
        not(feature = "remote"),
        expect(unused_variables, reason = "without `remote` no route can be refused")
    )]
    retired: Retired,
) -> StartupError {
    #[cfg(feature = "remote")]
    return StartupError::Mesh {
        error: refusal,
        started: retired.into_report(),
    };
    #[cfg(not(feature = "remote"))]
    match refusal {}
}
