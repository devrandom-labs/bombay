//! Commands and reads of a clustered family that run at the node which serves the entity.

use core::marker::PhantomData;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::super::sharding::{
    CommandFrame, ForwardRefusal, ForwardedRequest, ROUTED_READ, RouteStop, Routed, ShardRefusal,
    ShardRoute, decode_part, encode_part, received,
};
use super::entities::{StateEntities, StateEntityRef};
use super::{DurableState, DurableStateError, StateCommand};

/// A command that may run at another node of the cluster.
///
/// List it with [`DurableStateHosting::routes`](super::DurableStateHosting::routes) on every
/// node and send it with [`StateEntityRef::ask_routed`].
pub trait RoutedStateCommand<M>:
    StateCommand<M, Reply: Serialize + DeserializeOwned> + Serialize + DeserializeOwned
where
    M: DurableState<Id: Serialize + DeserializeOwned, Error: Serialize + DeserializeOwned>,
{
    /// Names the command between nodes. It may never name another command of the family.
    const WIRE_NAME: &'static str;
}

/// What the entity answered to a forwarded request.
#[derive(Serialize, Deserialize)]
enum ForwardedReply<Reply, E> {
    Replied(Reply),
    Rejected(E),
}

impl<M> StateEntityRef<M>
where
    M: DurableState<Id: Serialize + DeserializeOwned, Error: Serialize + DeserializeOwned>,
{
    /// As [`Self::ask`], at whichever node of the cluster serves the entity.
    ///
    /// The command goes to another node only when the one before, this node included, proved
    /// that it had not run it because it does not serve the entity's shard. It reaches no
    /// node twice and is sent over the network at most twice.
    ///
    /// # Errors
    /// As [`Self::ask`]. A lost answer is [`DurableStateError::Uncertain`].
    pub async fn ask_routed<Command: RoutedStateCommand<M>>(
        &self,
        command: Command,
    ) -> Result<Command::Reply, DurableStateError<M::Error>> {
        let Some(mut route) = self.route() else {
            return self.ask(command).await;
        };
        // Running the command here consumes it, and this node may refuse it unrun.
        let body = encode_part(&command).map_err(DurableStateError::Unstorable)?;
        if let Some(owner) = route.elsewhere() {
            let frame = self.frame(&route, Command::WIRE_NAME, body.clone())?;
            if let Routed::Replied(bytes) = route.send(owner, frame).await.map_err(stopped)? {
                return replied(&bytes);
            }
        }
        match self.ask(command).await {
            Err(DurableStateError::Shard(ShardRefusal::NotOwned {
                owner: Some(owner), ..
            })) => {
                let frame = self.frame(&route, Command::WIRE_NAME, body)?;
                let reply = route.redirect(owner, frame).await.map_err(stopped)?;
                replied(&reply)
            }
            answer => answer,
        }
    }

    /// As [`Self::read_linearizable`], at whichever node of the cluster serves the entity.
    ///
    /// The read finds its node as the command of [`Self::ask_routed`] does.
    ///
    /// # Errors
    /// As [`Self::read_linearizable`]. A lost answer is [`DurableStateError::Read`], because
    /// a read changes nothing and may be repeated.
    pub async fn read_linearizable_routed(&self) -> Result<Option<M>, DurableStateError<M::Error>> {
        let Some(mut route) = self.route() else {
            return self.read_copied().await;
        };
        let lost = |stop| unread(stopped(stop));
        if let Some(owner) = route.elsewhere() {
            let frame = self.frame(&route, ROUTED_READ, Vec::new())?;
            if let Routed::Replied(bytes) = route.send(owner, frame).await.map_err(lost)? {
                return replied(&bytes).map_err(unread);
            }
        }
        match self.read_copied().await {
            Err(DurableStateError::Shard(ShardRefusal::NotOwned {
                owner: Some(owner), ..
            })) => {
                let frame = self.frame(&route, ROUTED_READ, Vec::new())?;
                let reply = route.redirect(owner, frame).await.map_err(lost)?;
                replied(&reply).map_err(unread)
            }
            read => read,
        }
    }

    async fn read_copied(&self) -> Result<Option<M>, DurableStateError<M::Error>> {
        let state = self.read_linearizable().await?;
        state.as_deref().map(copied).transpose()
    }

    /// The way to the node that serves the entity, if this node reaches others.
    fn route(&self) -> Option<ShardRoute<'_>> {
        let shard = self.family().shard_of(self.id())?;
        self.family().placement().clerk()?.route(shard)
    }

    fn frame(
        &self,
        route: &ShardRoute<'_>,
        name: &'static str,
        body: Vec<u8>,
    ) -> Result<CommandFrame, DurableStateError<M::Error>> {
        Ok(CommandFrame {
            group: route.group().as_str().into(),
            family: M::NAME.into(),
            command: name.into(),
            id: encode_part(self.id()).map_err(DurableStateError::Unstorable)?,
            body,
        })
    }
}

/// A read may be repeated, so a lost answer leaves nothing uncertain.
fn unread<E: core::error::Error + 'static>(error: DurableStateError<E>) -> DurableStateError<E> {
    match error {
        DurableStateError::Uncertain(cause) => DurableStateError::Read(cause),
        other => other,
    }
}

/// A state of its own for a caller, made the way a stored one is.
fn copied<M: DurableState>(state: &M) -> Result<M, DurableStateError<M::Error>> {
    encode_part(state)
        .and_then(|bytes| decode_part(&bytes))
        .map_err(DurableStateError::Read)
}

fn replied<Reply, E>(bytes: &[u8]) -> Result<Reply, DurableStateError<E>>
where
    Reply: DeserializeOwned,
    E: core::error::Error + DeserializeOwned + 'static,
{
    match decode_part::<ForwardedReply<Reply, E>>(bytes) {
        Ok(ForwardedReply::Replied(reply)) => Ok(reply),
        Ok(ForwardedReply::Rejected(rejection)) => Err(DurableStateError::Rejected(rejection)),
        // The command ran, and its reply is lost.
        Err(cause) => Err(DurableStateError::Uncertain(cause)),
    }
}

fn stopped<E: core::error::Error + 'static>(stop: RouteStop) -> DurableStateError<E> {
    match stop {
        RouteStop::Shard(refusal) => DurableStateError::Shard(refusal),
        RouteStop::NotApplied(cause) => DurableStateError::NotApplied(cause),
        RouteStop::Uncertain(cause) => DurableStateError::Uncertain(cause),
        RouteStop::Unencodable(cause) => DurableStateError::Unstorable(cause),
        RouteStop::Failed(cause) => DurableStateError::Read(cause),
    }
}

/// A `Command` sent by another node.
pub(super) struct ForwardedAsk<Command>(PhantomData<fn(Command)>);

impl<M, Command> ForwardedRequest<StateEntities<M>> for ForwardedAsk<Command>
where
    M: DurableState<Id: Serialize + DeserializeOwned, Error: Serialize + DeserializeOwned>,
    Command: RoutedStateCommand<M>,
{
    const WIRE_NAME: &'static str = Command::WIRE_NAME;

    async fn answer(
        family: StateEntities<M>,
        frame: CommandFrame,
    ) -> Result<Vec<u8>, ForwardRefusal> {
        let id = received::<M::Id>(&frame.id)?;
        let command = received::<Command>(&frame.body)?;
        answer_of(family.get(id).ask(command).await)
    }
}

/// A linearizable read sent by another node.
pub(super) struct ForwardedRead;

impl<M> ForwardedRequest<StateEntities<M>> for ForwardedRead
where
    M: DurableState<Id: Serialize + DeserializeOwned, Error: Serialize + DeserializeOwned>,
{
    const WIRE_NAME: &'static str = ROUTED_READ;

    async fn answer(
        family: StateEntities<M>,
        frame: CommandFrame,
    ) -> Result<Vec<u8>, ForwardRefusal> {
        let id = received::<M::Id>(&frame.id)?;
        match family.get(id).read_linearizable().await {
            Ok(state) => answer_of::<_, M::Error>(Ok(state.as_deref())),
            Err(error) => answer_of::<(), _>(Err(error)),
        }
    }
}

fn answer_of<Reply, E>(
    answer: Result<Reply, DurableStateError<E>>,
) -> Result<Vec<u8>, ForwardRefusal>
where
    Reply: Serialize,
    E: core::error::Error + Serialize + 'static,
{
    let reply = match answer {
        Ok(reply) => ForwardedReply::Replied(reply),
        Err(DurableStateError::Rejected(rejection)) => ForwardedReply::Rejected(rejection),
        Err(error) => return Err(refusal_of(&error)),
    };
    // The command ran, so a reply that does not encode leaves its caller uncertain.
    encode_part(&reply).map_err(|cause| ForwardRefusal::Uncertain(cause.to_string().into()))
}

fn refusal_of<E: core::error::Error + 'static>(error: &DurableStateError<E>) -> ForwardRefusal {
    match error {
        DurableStateError::Shard(ShardRefusal::Stopped { .. }) | DurableStateError::Stopped => {
            ForwardRefusal::Stopped
        }
        DurableStateError::Shard(ShardRefusal::NotOwned { .. } | ShardRefusal::Moved { .. }) => {
            ForwardRefusal::NotOwned
        }
        DurableStateError::Uncertain(cause) => ForwardRefusal::Uncertain(cause.to_string().into()),
        DurableStateError::NotApplied(_)
        | DurableStateError::NotRun(_)
        | DurableStateError::Superseded { .. }
        | DurableStateError::Shard(ShardRefusal::Unconfirmed { .. }) => {
            ForwardRefusal::NotApplied(error.to_string().into())
        }
        DurableStateError::Rejected(_)
        | DurableStateError::Decode(_)
        | DurableStateError::SchemaMismatch { .. }
        | DurableStateError::Read(_)
        | DurableStateError::Unstorable(_) => ForwardRefusal::Failed(error.to_string().into()),
    }
}
