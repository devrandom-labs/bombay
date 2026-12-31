//! Carries the frames of clustered shard groups between the nodes of one mesh.

use core::future::Future;
use core::num::{NonZeroU64, NonZeroUsize};
use core::pin::pin;

use mnesis_store::bytes::Bytes;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use super::follower::{FollowerEnd, LogFollower, StopTurn};
use crate::durable::SharedError;
use crate::durable::sharding::{
    ForwardFailure, MemberAddress, ReachableGroups, ShardDispatch, ShardGroups, ShardInlet,
    ShardOwner,
};
use crate::ports::identity::{IdentifierError, NodeAid, OperationPermission};
use crate::remote_adapter::{
    BinaryWireError, CallOutput, ExposedProtocol, ExposureReach, InboundCall, OutboundMesh,
    RemoteCallError, RemoteCaller, Responder, WireEncoding,
};

/// The protocol under which a node takes frames. No actor may claim it.
const PROTOCOL: &str = "bombay-shard-group";
const DELIVER: &str = "deliver";

/// Frames on their way to other nodes at once.
const IN_FLIGHT: NonZeroUsize = NonZeroUsize::new(256).expect("256 is not zero");

/// Why a frame was not sent.
#[derive(Debug, thiserror::Error)]
enum Unaddressed {
    #[error("the node that serves the shard joined no mesh")]
    Unreachable,
    #[error("the node that serves the shard published no node AID")]
    NoNode(#[source] IdentifierError),
    #[error("the application is stopping")]
    Stopping,
}

/// Sends the frames of this node's shard groups over its mesh.
pub(crate) struct ShardTransport {
    mesh: OutboundMesh,
    dispatches: mpsc::Receiver<ShardDispatch>,
}

/// The groups of a mesh node, and what must run to reach the others.
pub(super) struct MeshedGroups {
    pub(super) groups: ShardGroups,
    pub(super) transport: ShardTransport,
}

impl MeshedGroups {
    pub(super) fn of(address: MemberAddress, mesh: OutboundMesh) -> Self {
        let ReachableGroups { groups, dispatches } = ShardGroups::reachable_at(address, IN_FLIGHT);
        Self {
            groups,
            transport: ShardTransport { mesh, dispatches },
        }
    }
}

impl ShardTransport {
    fn start(&self, running: &mut JoinSet<()>, dispatch: ShardDispatch) {
        let mesh = self.mesh.clone();
        running.spawn(async move {
            let ShardDispatch { to, request, reply } = dispatch;
            let answer = send(mesh, &to, request).await;
            if let Some(reply) = reply {
                let _caller_gone = reply.send(answer);
            }
        });
    }
}

async fn send(
    mesh: OutboundMesh,
    to: &ShardOwner,
    request: Bytes,
) -> Result<Bytes, ForwardFailure> {
    let node = to
        .endpoint()
        .ok_or(Unaddressed::Unreachable)
        .and_then(|node| node.parse::<NodeAid>().map_err(Unaddressed::NoNode))
        .map_err(unaddressed)?;
    RemoteCaller::new(mesh, node, PROTOCOL)
        .with_schema_version(NonZeroU64::MIN)
        .with_wire_encoding(WireEncoding::Binary)
        .call_with_permission(DELIVER, OperationPermission::Send, request)
        .await
        .map_err(|error| match error {
            RemoteCallError::Uncertain(_) => ForwardFailure::Lost(SharedError::new(error)),
            RemoteCallError::Protection(_)
            | RemoteCallError::Refused(_)
            | RemoteCallError::Denied(_)
            | RemoteCallError::Overloaded => ForwardFailure::NotSent(SharedError::new(error)),
        })
}

fn unaddressed(cause: Unaddressed) -> ForwardFailure {
    ForwardFailure::NotSent(SharedError::new(cause))
}

impl LogFollower for ShardTransport {
    /// A group that leaves hands its shards off through this transport.
    const STOP_TURN: StopTurn = StopTurn::AfterLater;

    async fn follow_until(mut self, stopped: impl Future<Output = ()> + Send) -> FollowerEnd {
        let mut stopped = pin!(stopped);
        let mut running = JoinSet::new();
        loop {
            tokio::select! {
                biased;
                () = stopped.as_mut() => break,
                // A lost task dropped its reply, which its caller reads as lost.
                Some(_ended) = running.join_next() => {}
                dispatched = self.dispatches.recv(), if running.len() < IN_FLIGHT.get() => {
                    match dispatched {
                        Some(dispatch) => self.start(&mut running, dispatch),
                        None => break,
                    }
                }
            }
        }
        self.dispatches.close();
        while let Some(ShardDispatch { reply, .. }) = self.dispatches.recv().await {
            if let Some(reply) = reply {
                let _caller_gone = reply.send(Err(unaddressed(Unaddressed::Stopping)));
            }
        }
        while running.join_next().await.is_some() {}
        FollowerEnd::StopRequested
    }
}

/// Takes the frames that other nodes send to this one.
pub(super) struct ShardResponder {
    inlet: ShardInlet,
}

impl ShardResponder {
    pub(super) const ACTOR: &'static str = "bombay shard group";

    pub(super) fn new(groups: &ShardGroups) -> Self {
        Self {
            inlet: groups.inlet(),
        }
    }

    pub(super) const fn protocol() -> ExposedProtocol {
        ExposedProtocol {
            name: PROTOCOL,
            schema_version: NonZeroU64::MIN,
            reach: ExposureReach::Cluster,
        }
    }
}

impl Responder for ShardResponder {
    type Error = BinaryWireError;

    fn required_permission(&self, method: &str) -> Option<OperationPermission> {
        (method == DELIVER).then_some(OperationPermission::Send)
    }

    async fn respond(&self, call: InboundCall) -> Result<CallOutput, BinaryWireError> {
        let request: Bytes = call.binary_arguments()?;
        let sender = call.caller().principal.to_qb64();
        CallOutput::encode_binary(&self.inlet.deliver(&sender, &request).await)
    }
}
