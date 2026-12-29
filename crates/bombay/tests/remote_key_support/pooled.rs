//! Callers over a bare mesh, whose pool the application would otherwise run.

use core::future::pending;
use std::sync::Arc;

use crate::remote_adapter::query_execution::MeshCall;
use crate::remote_adapter::{Mesh, MeshIdentity, OutboundMesh, OutboundMeshPool, RemoteCaller};

/// A route to `mesh` whose pool runs until the test's runtime ends.
pub(crate) fn pooled<Id: MeshIdentity>(mesh: &Arc<Mesh<Id>>) -> OutboundMesh {
    let (outbound, pool) = OutboundMeshPool::over(Arc::clone(mesh));
    tokio::spawn(pool.serve_until(pending()));
    outbound
}

/// The steps the pool of `mesh` takes for a call of `caller`.
pub(crate) const fn steps<'a, Id: MeshIdentity>(
    mesh: &'a Arc<Mesh<Id>>,
    caller: &'a RemoteCaller,
) -> MeshCall<'a, Id> {
    MeshCall {
        mesh,
        terms: caller.terms(),
    }
}
