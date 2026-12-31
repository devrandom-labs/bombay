//! The one task that sends remote calls for an application.
//!
//! Only this task and the inbound routes name the application's identity provider. Everything an
//! application keeps, such as a `RemoteRef<A>`, holds an [`OutboundMesh`]: a bounded channel of
//! plain requests. The pool runs a bounded number of requests at once and drops one whose caller
//! stopped waiting.

use core::fmt;
use core::future::Future;
use core::pin::pin;
use std::sync::Arc;

use behavior::Never;
use communication::{Channel, Config, Consumer, Received, UserSender, channel};
use tokio::sync::oneshot;
use tokio::task::JoinSet;

use super::dial::{DialError, DialedSession};
use super::envelope::EncodedReply;
use super::mesh::{Mesh, MeshIdentity, RemoteCallError, RemoteRefusal, RemoteUncertainty};
use super::query_execution::{
    CallTerms, CommandOperation, FanOutOperation, FanOutReadOutcome, MeshCall, ReadOperation,
};
use super::tls::CarrierError;
use crate::domain::wire::query::{CollectedCommand, CollectedRead, QueryLimits};
use crate::ports::identity::NodeAid;

/// Requests one pool runs at once, and as many again that it accepts before a caller waits.
const POOL_REQUESTS: usize = 256;

/// The route from a remote reference to the pool that owns the mesh session.
#[derive(Clone)]
pub(crate) enum OutboundMesh {
    Pooled(PooledMesh),
    /// The application configured no identity, so it has no mesh to call over.
    NoIdentity,
}

/// A running pool's request channel and the bounds it checks before sending.
#[derive(Clone)]
pub(crate) struct PooledMesh {
    requests: UserSender<OutboundRequest>,
    limits: QueryLimits,
    node: NodeAid,
}

enum OutboundRequest {
    Command {
        terms: CallTerms,
        operation: CommandOperation,
        reply: oneshot::Sender<Result<CollectedCommand<EncodedReply>, RemoteCallError>>,
    },
    Read {
        terms: CallTerms,
        operation: ReadOperation,
        reply: oneshot::Sender<Result<CollectedRead<EncodedReply>, RemoteCallError>>,
    },
    FanOut {
        operation: FanOutOperation,
        reply: oneshot::Sender<Result<FanOutReadOutcome<EncodedReply>, RemoteRefusal>>,
    },
    Dial {
        locator: Box<str>,
        node: NodeAid,
        reply: oneshot::Sender<Result<Arc<DialedSession>, DialError>>,
    },
    RotateCarrier {
        reply: oneshot::Sender<Result<(), CarrierError>>,
    },
}

/// Why the TLS key and certificate of a running application were not replaced.
#[derive(Debug, thiserror::Error)]
pub enum CarrierRotationError {
    /// This application has no identity, so it has no TLS carrier.
    #[error("this application has no mesh identity")]
    NoIdentity,
    /// The application has closed its mesh.
    #[error("the mesh of this node has closed")]
    Closed,
    /// No carrier could be issued. The former one stays in use.
    #[error("the new TLS carrier was not issued")]
    Carrier(#[from] CarrierError),
}

/// A request the pool did not answer.
enum Unanswered {
    /// The pool never accepted it.
    Unsent(RemoteRefusal),
    /// The pool stopped after it accepted the request.
    Lost,
}

impl From<Unanswered> for RemoteCallError {
    fn from(unanswered: Unanswered) -> Self {
        match unanswered {
            Unanswered::Unsent(refusal) => Self::Refused(refusal),
            Unanswered::Lost => Self::Uncertain(RemoteUncertainty::PoolStopped),
        }
    }
}

impl OutboundMesh {
    pub(crate) const fn pooled(&self) -> Result<&PooledMesh, RemoteRefusal> {
        match self {
            Self::Pooled(pooled) => Ok(pooled),
            Self::NoIdentity => Err(RemoteRefusal::NoIdentity),
        }
    }

    async fn ask<Answer>(
        &self,
        request: impl FnOnce(oneshot::Sender<Answer>) -> OutboundRequest,
    ) -> Result<Answer, Unanswered> {
        let pooled = self.pooled().map_err(Unanswered::Unsent)?;
        let (reply, answered) = oneshot::channel();
        if pooled.requests.send(request(reply)).await.is_err() {
            return Err(Unanswered::Unsent(RemoteRefusal::PoolStopped));
        }
        answered.await.map_err(|_stopped| Unanswered::Lost)
    }

    pub(super) async fn command(
        &self,
        terms: CallTerms,
        operation: CommandOperation,
    ) -> Result<CollectedCommand<EncodedReply>, RemoteCallError> {
        self.ask(|reply| OutboundRequest::Command {
            terms,
            operation,
            reply,
        })
        .await?
    }

    pub(super) async fn read(
        &self,
        terms: CallTerms,
        operation: ReadOperation,
    ) -> Result<CollectedRead<EncodedReply>, RemoteCallError> {
        self.ask(|reply| OutboundRequest::Read {
            terms,
            operation,
            reply,
        })
        .await?
    }

    pub(super) async fn fan_out(
        &self,
        operation: FanOutOperation,
    ) -> Result<FanOutReadOutcome<EncodedReply>, RemoteRefusal> {
        let peers = operation.peers.clone();
        match self
            .ask(|reply| OutboundRequest::FanOut { operation, reply })
            .await
        {
            Ok(outcome) => outcome,
            Err(Unanswered::Unsent(refusal)) => Err(refusal),
            Err(Unanswered::Lost) => Ok(FanOutReadOutcome::unanswered(&peers)),
        }
    }
}

impl OutboundMesh {
    /// Link with `node` at `locator`, or return the open session to it.
    pub(crate) async fn dial(
        &self,
        locator: &str,
        node: NodeAid,
    ) -> Result<Arc<DialedSession>, DialError> {
        if matches!(self, Self::NoIdentity) {
            return Err(DialError::NoIdentity);
        }
        self.ask(|reply| OutboundRequest::Dial {
            locator: locator.into(),
            node,
            reply,
        })
        .await
        .unwrap_or(Err(DialError::Closed))
    }

    pub(crate) async fn rotate_tls_carrier(&self) -> Result<(), CarrierRotationError> {
        if matches!(self, Self::NoIdentity) {
            return Err(CarrierRotationError::NoIdentity);
        }
        match self
            .ask(|reply| OutboundRequest::RotateCarrier { reply })
            .await
        {
            Ok(rotated) => Ok(rotated?),
            Err(Unanswered::Unsent(_) | Unanswered::Lost) => Err(CarrierRotationError::Closed),
        }
    }
}

impl PooledMesh {
    pub(crate) const fn limits(&self) -> QueryLimits {
        self.limits
    }
}

impl fmt::Debug for OutboundMesh {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pooled(pooled) => formatter
                .debug_struct("OutboundMesh")
                .field("node", &pooled.node)
                .finish_non_exhaustive(),
            Self::NoIdentity => formatter.write_str("OutboundMesh::NoIdentity"),
        }
    }
}

impl OutboundRequest {
    async fn run<Id: MeshIdentity>(self, mesh: Arc<Mesh<Id>>) {
        match self {
            Self::Command {
                terms,
                operation,
                reply,
            } => {
                let call = MeshCall {
                    mesh: &mesh,
                    terms: &terms,
                };
                answer(reply, call.command(&operation)).await;
                mesh.dialed_ref().close_idle().await;
            }
            Self::Read {
                terms,
                operation,
                reply,
            } => {
                let call = MeshCall {
                    mesh: &mesh,
                    terms: &terms,
                };
                answer(reply, call.read(&operation)).await;
                mesh.dialed_ref().close_idle().await;
            }
            Self::FanOut { operation, reply } => answer(reply, operation.run(&mesh)).await,
            Self::Dial {
                locator,
                node,
                reply,
            } => answer(reply, mesh.dial(&locator, node)).await,
            Self::RotateCarrier { reply } => drop(reply.send(mesh.rotate_tls_carrier())),
        }
    }
}

/// Send what `work` returns, or drop `work` once nobody waits for it.
async fn answer<Answer>(mut reply: oneshot::Sender<Answer>, work: impl Future<Output = Answer>) {
    let mut work = Box::pin(work);
    let outcome = tokio::select! {
        outcome = &mut work => outcome,
        () = reply.closed() => return,
    };
    // A caller that stopped waiting just now needs no answer.
    drop(reply.send(outcome));
}

/// The pool's side of the request channel, for a mesh with identity `Id`.
pub(crate) struct OutboundMeshPool<Id: MeshIdentity> {
    mesh: Arc<Mesh<Id>>,
    requests: Consumer<Never, OutboundRequest>,
}

impl<Id: MeshIdentity> OutboundMeshPool<Id> {
    /// The pool of `mesh`, and the route that reaches it.
    pub(crate) fn over(mesh: Arc<Mesh<Id>>) -> (OutboundMesh, Self) {
        let Channel {
            control: _,
            user: requests,
            consumer,
        } = channel::<Never, OutboundRequest>(Config::new(POOL_REQUESTS));
        let route = OutboundMesh::Pooled(PooledMesh {
            requests,
            limits: mesh.identity_ref().query_limits(),
            node: mesh.identity_ref().node_aid().clone(),
        });
        (
            route,
            Self {
                mesh,
                requests: consumer,
            },
        )
    }

    /// Run requests until `stopped` resolves or no route to this pool is left.
    ///
    /// Stopping drops the running requests: their callers learn that the pool stopped.
    pub(crate) async fn serve_until(self, stopped: impl Future<Output = ()>) {
        let Self { mesh, mut requests } = self;
        let mut stopped = pin!(stopped);
        let mut running = JoinSet::new();
        loop {
            tokio::select! {
                () = &mut stopped => return,
                received = requests.recv(), if running.len() < POOL_REQUESTS => match received {
                    Some(Received::User { item: request, .. }) => {
                        running.spawn(request.run(Arc::clone(&mesh)));
                    }
                    Some(Received::Control(never)) => match never {},
                    Some(Received::UserLaneClosed) | None => return,
                },
                // An unwound request leaves only its own caller uncertain.
                Some(_answered) = running.join_next(), if !running.is_empty() => {}
            }
        }
    }
}
