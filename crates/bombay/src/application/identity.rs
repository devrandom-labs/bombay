//! What an application's identity opens, serves and exposes.

use core::future::{Future, ready};
#[cfg(feature = "durable")]
use std::sync::Arc;

use super::registration::{StartupError, StartupRefusal};
use super::{Custody, Retired};
#[cfg(feature = "durable")]
use crate::durable::sharding::ShardGroups;
#[cfg(feature = "durable")]
use crate::entity::HostIdentity;
use crate::termination::ActorFailureAssessment;

#[cfg(feature = "remote")]
pub(crate) use super::mesh_pool::MeshLease;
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

/// An application's hold on its running mesh; uninhabited without `remote`.
#[cfg(not(feature = "remote"))]
pub(crate) enum MeshLease {}

#[cfg(not(feature = "remote"))]
impl MeshLease {
    #[expect(
        clippy::unused_async,
        clippy::unused_async_trait_impl,
        reason = "an uninhabited lease has nothing to await"
    )]
    pub(crate) async fn withdraw(&self) {
        match *self {}
    }

    #[expect(
        clippy::unused_async,
        clippy::unused_async_trait_impl,
        reason = "an uninhabited lease has nothing to await"
    )]
    pub(crate) async fn close(self) -> MeshClosure {
        match self {}
    }

    #[expect(
        clippy::unused_async,
        clippy::unused_async_trait_impl,
        reason = "an uninhabited lease has nothing to await"
    )]
    pub(crate) async fn cut(self) -> MeshClosure {
        match self {}
    }
}

/// The name of an application's mesh in its shutdown evidence.
pub(crate) const MESH_LABEL: &str = "MeshCustodian";

/// What closing a mesh left.
pub(crate) struct MeshClosure {
    pub(crate) closed: Result<(), CloseFailure>,
    /// How the custodian that hosted the mesh retired.
    pub(crate) custodian: ActorFailureAssessment,
}

/// The identity of an [`App`](super::App) that joins no mesh.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoIdentity;

/// An application's identity: none, or with `remote` a configured mesh identity.
pub(crate) trait AppIdentity: Send + 'static {
    /// What an open application keeps until its routes are declared.
    type Opened: Send + 'static;

    /// Open whatever this identity runs, before any actor starts.
    fn open(self) -> impl Future<Output = Result<Self::Opened, StartupError>> + Send;

    /// The placement identity hosted aggregate families write under.
    #[cfg(feature = "durable")]
    fn host_identity(opened: &Self::Opened) -> Option<Arc<HostIdentity>>;

    /// Hand the opened identity to a custodian of its own, which sends the application's
    /// outbound calls and closes the mesh. A refusal closes it before returning.
    fn host<'a>(
        opened: &'a mut Self::Opened,
        custody: &'a mut Custody,
    ) -> impl Future<Output = Result<Option<MeshLease>, StartupRefusal>> + Send + 'a;

    /// Let the other nodes of this application's shard groups reach it, once every family
    /// joined its group.
    #[cfg(feature = "durable")]
    fn expose_shards(opened: &mut Self::Opened, groups: &ShardGroups)
    -> Result<(), StartupRefusal>;

    /// Declare every exposed route and publish the node, once all actors started.
    fn expose<'a>(
        opened: &'a mut Self::Opened,
        mesh: Option<&'a mut MeshLease>,
    ) -> impl Future<Output = Result<(), ExposeFailure>> + Send + 'a;
}

/// The identity of an application as generic code names it: [`NoIdentity`], or with
/// `remote` the `HasIdentity` that `App::identity` set.
///
/// Sealed: every identity an application accepts implements it, and no other type can.
#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
pub trait ApplicationIdentity: AppIdentity {}

impl<Identity: AppIdentity> ApplicationIdentity for Identity {}

impl AppIdentity for NoIdentity {
    type Opened = Self;

    fn open(self) -> impl Future<Output = Result<Self, StartupError>> + Send {
        ready(Ok(self))
    }

    #[cfg(feature = "durable")]
    fn host_identity(_opened: &Self) -> Option<Arc<HostIdentity>> {
        None
    }

    fn host<'a>(
        _opened: &'a mut Self,
        _custody: &'a mut Custody,
    ) -> impl Future<Output = Result<Option<MeshLease>, StartupRefusal>> + Send + 'a {
        ready(Ok(None))
    }

    #[cfg(feature = "durable")]
    fn expose_shards(_opened: &mut Self, _groups: &ShardGroups) -> Result<(), StartupRefusal> {
        Ok(())
    }

    fn expose<'a>(
        _opened: &'a mut Self,
        _mesh: Option<&'a mut MeshLease>,
    ) -> impl Future<Output = Result<(), ExposeFailure>> + Send + 'a {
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
