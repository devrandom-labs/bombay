//! Runs a request at whichever node of the group serves its shard.

use core::future::Future;
use core::num::{NonZeroU32, NonZeroUsize};
use core::pin::Pin;
use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;

use futures_util::FutureExt;
use mnesis_store::bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;

use super::super::error_cause::SharedError;
use super::super::job::codec::{decode_versioned, encode_versioned};
use super::super::projection::worker::{FollowEnd, ProjectionFailure};
use super::clerk::{ShardClerk, ShardLocation};
use super::forward::{
    CommandFrame, ForwardOffer, ForwardRefusal, ForwardStop, ForwardedCommand, encode_answer,
    encode_command,
};
use super::{ShardOwner, ShardRefusal};
use crate::domain::placement::{MemberId, ShardId};
use crate::ports::identity::ProtocolName;

const BODY_VERSION: NonZeroU32 = NonZeroU32::MIN;

/// How often one request is sent over the network, each time to a node it has not tried.
const MAX_ROUTED_REDIRECT_HOPS: usize = 2;

/// Names a family's linearizable read between nodes.
pub(in crate::durable) const ROUTED_READ: &str = "__bombay_read";

/// What another node reported about a forwarded request.
#[derive(Debug, thiserror::Error)]
#[error("the node that serves the entity reported: {0}")]
struct ReportedByOwner(Box<str>);

/// The nodes of the group do not list the same commands or families.
#[derive(Debug, thiserror::Error)]
#[error("the node that serves the entity does not accept `{0}` from other nodes")]
struct RequestNotRouted(Box<str>);

pub(in crate::durable) fn encode_part<Part: Serialize>(
    part: &Part,
) -> Result<Vec<u8>, SharedError> {
    encode_versioned(BODY_VERSION, part).map(Vec::from)
}

pub(in crate::durable) fn decode_part<Part: DeserializeOwned>(
    bytes: &[u8],
) -> Result<Part, SharedError> {
    decode_versioned(BODY_VERSION, bytes).map_err(SharedError::new)
}

/// Where a routed request is to run, or what it was answered.
pub(in crate::durable) enum Routed {
    /// The shard has come to this node. The request was not run.
    Here,
    /// The encoded reply of the node that ran it.
    Replied(Vec<u8>),
}

/// Why a routed request has no reply.
#[derive(Debug)]
pub(in crate::durable) enum RouteStop {
    /// The request did not run, because no node was found that serves the shard.
    Shard(ShardRefusal),
    /// Nothing was written, for a passing cause.
    NotApplied(SharedError),
    /// The request may have run.
    Uncertain(SharedError),
    /// The request does not encode. Nothing was sent.
    Unencodable(SharedError),
    /// The request failed at its node and wrote nothing.
    Failed(SharedError),
}

impl RouteStop {
    fn refused(refusal: ForwardRefusal, command: Box<str>) -> Self {
        let reported = |detail| SharedError::new(ReportedByOwner(detail));
        match refusal {
            ForwardRefusal::NotApplied(detail) => Self::NotApplied(reported(detail)),
            ForwardRefusal::Uncertain(detail) => Self::Uncertain(reported(detail)),
            ForwardRefusal::Failed(detail) | ForwardRefusal::Unreadable(detail) => {
                Self::Failed(reported(detail))
            }
            ForwardRefusal::UnknownCommand => {
                Self::NotApplied(SharedError::new(RequestNotRouted(command)))
            }
            ForwardRefusal::NotOwned | ForwardRefusal::Stopped => {
                Self::NotApplied(reported("it stopped serving the entity".into()))
            }
        }
    }
}

/// The way of one request to the node that serves its shard.
///
/// It leads to no node twice, this one included: nodes whose rosters disagree cannot send a
/// request back and forth.
pub(in crate::durable) struct ShardRoute<'clerk> {
    clerk: &'clerk ShardClerk,
    shard: ShardId,
    tried: Vec<MemberId>,
}

impl ShardClerk {
    /// The way to `shard`, unless this node reaches no other one and so has to run every
    /// request itself.
    pub(in crate::durable) fn route(&self, shard: ShardId) -> Option<ShardRoute<'_>> {
        self.outbound()?;
        Some(ShardRoute {
            clerk: self,
            shard,
            tried: Vec::with_capacity(MAX_ROUTED_REDIRECT_HOPS),
        })
    }
}

impl ShardRoute<'_> {
    pub(in crate::durable) const fn group(&self) -> &ProtocolName {
        self.clerk.group()
    }

    /// The node to send the request to, if another one serves the shard as far as this node
    /// knows.
    pub(in crate::durable) fn elsewhere(&self) -> Option<ShardOwner> {
        match self.clerk.location(self.shard) {
            ShardLocation::Elsewhere(owner) => Some(owner),
            ShardLocation::Here | ShardLocation::Unassigned => None,
        }
    }

    /// Send `frame` to `owner`, and on to the next node only when one proved that it had not
    /// run the request because it does not serve the shard.
    pub(in crate::durable) async fn send(
        &mut self,
        mut owner: ShardOwner,
        frame: CommandFrame,
    ) -> Result<Routed, RouteStop> {
        let shard = self.shard;
        let command = frame.command.clone();
        let request = encode_command(frame).map_err(RouteStop::Unencodable)?;
        while self.tried.len() < MAX_ROUTED_REDIRECT_HOPS && !self.tried.contains(&owner.member()) {
            self.tried.push(owner.member());
            match self.clerk.forward(owner.clone(), request.clone()).await {
                Ok(reply) => return Ok(Routed::Replied(reply)),
                Err(ForwardStop::Refused(ForwardRefusal::NotOwned)) => self.clerk.refreshed().await,
                Err(ForwardStop::Refused(refusal)) => {
                    return Err(RouteStop::refused(refusal, command));
                }
                Err(ForwardStop::NoTransport) => {
                    return Err(RouteStop::Shard(ShardRefusal::NotOwned {
                        shard,
                        owner: Some(owner),
                    }));
                }
                Err(ForwardStop::NotSent(cause)) => return Err(RouteStop::NotApplied(cause)),
                Err(ForwardStop::Lost(cause)) => return Err(RouteStop::Uncertain(cause)),
            }
            owner = match self.elsewhere() {
                Some(owner) => owner,
                None => return Ok(Routed::Here),
            };
        }
        Err(RouteStop::Shard(ShardRefusal::Moved { shard }))
    }

    /// Send `frame` to `owner`, which this node named when it refused to run the request.
    pub(in crate::durable) async fn redirect(
        mut self,
        owner: ShardOwner,
        frame: CommandFrame,
    ) -> Result<Vec<u8>, RouteStop> {
        match self.send(owner, frame).await? {
            Routed::Replied(reply) => Ok(reply),
            // This node has refused the request already.
            Routed::Here => Err(RouteStop::Shard(ShardRefusal::Moved { shard: self.shard })),
        }
    }
}

/// A request that other nodes may send to a family, which runs it here.
pub(in crate::durable) trait ForwardedRequest<Family> {
    const WIRE_NAME: &'static str;

    /// Run the request that `frame` carries and encode its reply.
    fn answer(
        family: Family,
        frame: CommandFrame,
    ) -> impl Future<Output = Result<Vec<u8>, ForwardRefusal>> + Send;
}

/// Starts one forwarded request of a fixed type.
type ServeForwarded<Family> = fn(&mut JoinSet<()>, Family, ForwardedCommand);

fn start_request<Family: Send + 'static, Request: ForwardedRequest<Family> + 'static>(
    running: &mut JoinSet<()>,
    family: Family,
    ForwardedCommand { frame, reply }: ForwardedCommand,
) {
    running.spawn(async move {
        let answer = Request::answer(family, frame).await;
        let _caller_gone = reply.send(encode_answer(&answer));
    });
}

/// The requests of one family that other nodes may send.
pub(crate) struct ForwardedCommands<Family> {
    served: BTreeMap<&'static str, ServeForwarded<Family>>,
}

impl<Family> ForwardedCommands<Family> {
    pub(crate) const fn none() -> Self {
        Self {
            served: BTreeMap::new(),
        }
    }

    pub(in crate::durable) fn list<Request: ForwardedRequest<Family> + 'static>(&mut self)
    where
        Family: Send + 'static,
    {
        self.served
            .insert(Request::WIRE_NAME, start_request::<Family, Request>);
    }

    pub(crate) fn names(&self) -> impl Iterator<Item = &'static str> {
        self.served.keys().copied()
    }
}

/// Runs the requests other nodes send to one family.
pub(crate) struct ForwardServer<Family> {
    family: Family,
    commands: ForwardedCommands<Family>,
    inbox: mpsc::Receiver<ForwardedCommand>,
    limit: NonZeroUsize,
}

/// A family's [`ForwardServer`] and what to register with the groups of the node.
pub(crate) struct OfferedFamily<Family> {
    pub(crate) server: ForwardServer<Family>,
    pub(crate) offer: ForwardOffer,
}

/// How the nodes of a group name one family, and how much of it they may use at once.
pub(crate) struct ForwardTerms {
    pub(crate) group: ProtocolName,
    pub(crate) family: Box<str>,
    pub(crate) limit: NonZeroUsize,
}

impl<Family: Clone + Send + Sync> ForwardServer<Family> {
    /// Serve as many requests of `family` at once as `terms` allow; as many more wait.
    /// `None` when the family lists no request.
    pub(crate) fn open(
        terms: ForwardTerms,
        family: Family,
        commands: ForwardedCommands<Family>,
    ) -> Option<OfferedFamily<Family>> {
        commands.names().next()?;
        let ForwardTerms {
            group,
            family: name,
            limit,
        } = terms;
        let (inbox, requests) = mpsc::channel(limit.get());
        Some(OfferedFamily {
            offer: ForwardOffer {
                group,
                family: name,
                inbox,
            },
            server: Self {
                family,
                commands,
                inbox: requests,
                limit,
            },
        })
    }

    /// Serve until `stop` completes, then finish the requests already started.
    pub(crate) async fn run<Stop: Future<Output = ()> + Send>(
        self,
        stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, ProjectionFailure> {
        AssertUnwindSafe(self.run_until(stop))
            .catch_unwind()
            .await
            .unwrap_or_else(|payload| Err(ProjectionFailure::worker_panicked(&*payload)))
    }

    async fn run_until<Stop: Future<Output = ()> + Send>(
        mut self,
        mut stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, ProjectionFailure> {
        let mut running = JoinSet::new();
        loop {
            tokio::select! {
                biased;
                () = stop.as_mut() => break,
                // A request that panicked dropped its reply, which its caller reads as
                // uncertain.
                Some(_ended) = running.join_next() => {}
                received = self.inbox.recv(), if running.len() < self.limit.get() => {
                    match received {
                        Some(forwarded) => self.start(&mut running, forwarded),
                        None => break,
                    }
                }
            }
        }
        self.inbox.close();
        while let Some(ForwardedCommand { reply, .. }) = self.inbox.recv().await {
            refuse(reply, ForwardRefusal::Stopped);
        }
        while running.join_next().await.is_some() {}
        Ok(FollowEnd::StopRequested)
    }

    fn start(&self, running: &mut JoinSet<()>, forwarded: ForwardedCommand) {
        match self.commands.served.get(&*forwarded.frame.command) {
            Some(serve) => serve(running, self.family.clone(), forwarded),
            None => refuse(forwarded.reply, ForwardRefusal::UnknownCommand),
        }
    }
}

/// Decode one part of a request that another node sent.
pub(in crate::durable) fn received<Part: DeserializeOwned>(
    bytes: &[u8],
) -> Result<Part, ForwardRefusal> {
    decode_part(bytes).map_err(|cause| ForwardRefusal::Unreadable(cause.to_string().into()))
}

fn refuse(reply: oneshot::Sender<Bytes>, refusal: ForwardRefusal) {
    let _caller_gone = reply.send(encode_answer(&Err(refusal)));
}
