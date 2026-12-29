//! Commands and reads of a clustered aggregate that run at the node which serves the Entity.

use core::any::type_name;
use core::marker::PhantomData;
use core::num::{NonZeroU64, NonZeroU128};

use mnesis::Handle;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::super::entities::Entities;
use super::super::error_cause::SharedError;
use super::super::namespace::StreamAddressing;
use super::super::sharding::{
    CommandFrame, ForwardRefusal, ForwardedCommands, ForwardedRequest, ROUTED_READ, RouteStop,
    Routed, ShardOwner, ShardRefusal, ShardRoute, decode_part, encode_part, received,
};
use super::super::{
    AuthorityError, CommandGeneration, CommandId, Decision, Hosted, OrdinaryCommandId,
    PrepareError, Resolution,
};
use super::{EntityError, EntityRef, Handled, ReadWrite, Uncertainty};

/// A hosted aggregate whose ID, state and rejection can go to another node.
pub trait RoutedAggregate:
    Hosted<
        Id: Serialize + DeserializeOwned,
        State: Serialize + DeserializeOwned,
        Error: Serialize + DeserializeOwned,
    >
{
}

impl<A> RoutedAggregate for A where
    A: Hosted<
            Id: Serialize + DeserializeOwned,
            State: Serialize + DeserializeOwned,
            Error: Serialize + DeserializeOwned,
        >
{
}

/// A command of aggregate `A` that may run at another node of the cluster.
///
/// List it with [`AggregateHosting::route`](crate::durable::AggregateHosting::route) on every
/// node and send it with [`EntityRef::handle_routed`].
pub trait RoutedCommand<A: RoutedAggregate>: Serialize + DeserializeOwned + Send + 'static {
    /// Names the command between nodes. It may never name another command of the aggregate.
    const WIRE_NAME: &'static str;
}

/// One command under the identity its caller issued.
#[derive(Serialize, Deserialize)]
struct IdentifiedCommand<Command> {
    generation: NonZeroU64,
    discriminator: NonZeroU128,
    command: Command,
}

impl<Command> IdentifiedCommand<Command> {
    fn new(id: OrdinaryCommandId, command: Command) -> Self {
        let id = id.get();
        Self {
            generation: id.generation().get(),
            discriminator: id.discriminator(),
            command,
        }
    }

    fn id(&self) -> Option<OrdinaryCommandId> {
        let generation = CommandGeneration::new(self.generation);
        OrdinaryCommandId::try_from(CommandId::new(generation, self.discriminator)).ok()
    }
}

/// A [`Decision`] on its way back to the caller.
#[derive(Serialize, Deserialize)]
enum ForwardedDecision<State, Rejection> {
    Changed(State),
    NoOp(State),
    Rejected(Rejection),
}

impl<State, Rejection> From<ForwardedDecision<State, Rejection>> for Decision<State, Rejection> {
    fn from(forwarded: ForwardedDecision<State, Rejection>) -> Self {
        match forwarded {
            ForwardedDecision::Changed(state) => Self::Changed(state),
            ForwardedDecision::NoOp(state) => Self::NoOp(state),
            ForwardedDecision::Rejected(rejection) => Self::Rejected(rejection),
        }
    }
}

impl<State, Rejection> From<Decision<State, Rejection>> for ForwardedDecision<State, Rejection> {
    fn from(decision: Decision<State, Rejection>) -> Self {
        match decision {
            Decision::Changed(state) => Self::Changed(state),
            Decision::NoOp(state) => Self::NoOp(state),
            Decision::Rejected(rejection) => Self::Rejected(rejection),
        }
    }
}

/// How the nodes of a cluster name the hosted aggregate `A`.
pub(crate) fn wire_family<A: Hosted>(addressing: &StreamAddressing) -> Box<str> {
    let name = match addressing {
        StreamAddressing::DedicatedFamily(name) => name.as_str(),
        StreamAddressing::Dedicated
        | StreamAddressing::Namespaced(_)
        | StreamAddressing::AssignedExisting => type_name::<A>(),
    };
    // No durable state has such a name, because a slash does not parse as a `ProtocolName`.
    format!("aggregate/{name}").into()
}

impl<A: RoutedAggregate> EntityRef<A, ReadWrite> {
    /// As [`handle`](Self::handle), at whichever node of the cluster serves the Entity.
    ///
    /// The command goes to another node only when the one before, this node included, proved
    /// that it had not run it because it does not serve the Entity's shard. It reaches no
    /// node twice and is sent over the network at most twice.
    ///
    /// # Errors
    /// As [`handle`](Self::handle). A lost answer is [`EntityError::Uncertain`] with the
    /// `command` identity under which the Entity may have run it; [`recover`](Self::recover)
    /// resolves it at the node that serves the Entity.
    pub async fn handle_routed<Command, const EXTRA: usize>(
        &self,
        command: Command,
    ) -> Result<Decision<A::State, A::Error>, EntityError<A>>
    where
        A: Handle<Command, EXTRA>,
        Command: RoutedCommand<A>,
    {
        let Some(mut route) = self.route() else {
            return self.handle(command).await;
        };
        // Running the command here consumes it, and this node may refuse it unrun.
        let kept = encode_part(&command).map_err(unencodable)?;
        let command = match route.elsewhere() {
            None => command,
            Some(owner) => {
                let offer = self.offered(&route, command).await?;
                match route.send(owner, offer.frame).await {
                    Ok(Routed::Replied(bytes)) => return decided(offer.issued, &bytes),
                    Ok(Routed::Here) => decode_part(&kept).map_err(unencodable)?,
                    Err(stop) => return Err(unanswered(offer.issued, stop)),
                }
            }
        };
        let answer = self.handle(command).await;
        let Some(owner) = answer.as_ref().err().and_then(named_owner) else {
            return answer;
        };
        let command: Command = decode_part(&kept).map_err(unencodable)?;
        let offer = self.offered(&route, command).await?;
        match route.redirect(owner, offer.frame).await {
            Ok(bytes) => decided(offer.issued, &bytes),
            Err(stop) => Err(unanswered(offer.issued, stop)),
        }
    }

    /// `command` for another node, under an identity of its own.
    async fn offered<Command: RoutedCommand<A>>(
        &self,
        route: &ShardRoute<'_>,
        command: Command,
    ) -> Result<OfferedCommand, EntityError<A>> {
        let issued = self.issue_command_id().await?;
        let identified = IdentifiedCommand::new(issued, command);
        Ok(OfferedCommand {
            issued,
            frame: CommandFrame {
                group: route.group().as_str().into(),
                family: self.wire_family(),
                command: Command::WIRE_NAME.into(),
                id: encode_part(self.id.get()).map_err(unencodable)?,
                body: encode_part(&identified).map_err(unencodable)?,
            },
        })
    }
}

/// A command on its way to another node, and the identity it may have run under there.
struct OfferedCommand {
    issued: OrdinaryCommandId,
    frame: CommandFrame,
}

fn decided<A: RoutedAggregate>(
    issued: OrdinaryCommandId,
    bytes: &[u8],
) -> Result<Decision<A::State, A::Error>, EntityError<A>> {
    decode_part::<ForwardedDecision<A::State, A::Error>>(bytes)
        .map(Decision::from)
        .map_err(|cause| uncertain(issued, cause))
}

fn unanswered<A: Hosted>(issued: OrdinaryCommandId, stop: RouteStop) -> EntityError<A> {
    match stop {
        RouteStop::Uncertain(cause) => uncertain(issued, cause),
        stop => stopped(stop),
    }
}

fn uncertain<A: Hosted>(issued: OrdinaryCommandId, cause: SharedError) -> EntityError<A> {
    EntityError::Uncertain {
        command: issued,
        cause: Uncertainty::Forwarded(Box::new(cause)),
    }
}

/// The node that serves the Entity, when this one refused a request because it does not.
fn named_owner<A: Hosted>(error: &EntityError<A>) -> Option<ShardOwner> {
    let EntityError::Store(stopped) = error else {
        return None;
    };
    match &**stopped {
        Resolution::Authority(AuthorityError::Shard(ShardRefusal::NotOwned { owner, .. })) => {
            owner.clone()
        }
        _ => None,
    }
}

impl<A: RoutedAggregate, Access> EntityRef<A, Access> {
    /// As [`state`](Self::state), at whichever node of the cluster serves the Entity.
    ///
    /// The read finds its node as a routed command does. A node answers it if it lists any
    /// command with
    /// [`AggregateHosting::route`](crate::durable::AggregateHosting::route).
    ///
    /// # Errors
    /// As [`state`](Self::state). A lost answer is a failed read, which may be repeated.
    pub async fn state_routed(&self) -> Result<A::State, EntityError<A>> {
        let Some(mut route) = self.route() else {
            return self.state().await;
        };
        if let Some(owner) = route.elsewhere() {
            let frame = self.read_frame(&route)?;
            if let Routed::Replied(bytes) = route.send(owner, frame).await.map_err(stopped)? {
                return decode_part(&bytes).map_err(unread);
            }
        }
        let state = self.state().await;
        let Some(owner) = state.as_ref().err().and_then(named_owner) else {
            return state;
        };
        let frame = self.read_frame(&route)?;
        let reply = route.redirect(owner, frame).await.map_err(stopped)?;
        decode_part(&reply).map_err(unread)
    }

    fn read_frame(&self, route: &ShardRoute<'_>) -> Result<CommandFrame, EntityError<A>> {
        Ok(CommandFrame {
            group: route.group().as_str().into(),
            family: self.wire_family(),
            command: ROUTED_READ.into(),
            id: encode_part(self.id.get()).map_err(unencodable)?,
            body: Vec::new(),
        })
    }

    /// The way to the node that serves the Entity, if this node reaches others.
    fn route(&self) -> Option<ShardRoute<'_>> {
        let placement = self.family.dispatch().placement();
        let shard = placement.shard_of(self.id.get().as_ref())?;
        placement.clerk()?.route(shard)
    }

    fn wire_family(&self) -> Box<str> {
        wire_family::<A>(self.family.dispatch().addressing())
    }
}

fn unencodable<A: Hosted>(cause: SharedError) -> EntityError<A> {
    EntityError::Store(Box::new(Resolution::Prepare(PrepareError::Forward(cause))))
}

fn unread<A: Hosted>(cause: SharedError) -> EntityError<A> {
    EntityError::Store(Box::new(Resolution::Read(cause)))
}

/// Why a request without a reply stopped. The caller of a command keeps its uncertainty.
fn stopped<A: Hosted>(stop: RouteStop) -> EntityError<A> {
    match stop {
        RouteStop::Shard(refusal) => EntityError::Store(Box::new(Resolution::Authority(
            AuthorityError::Shard(refusal),
        ))),
        RouteStop::NotApplied(cause) => EntityError::NotApplied(cause),
        RouteStop::Unencodable(cause) => unencodable(cause),
        RouteStop::Uncertain(cause) | RouteStop::Failed(cause) => unread(cause),
    }
}

/// Accept `Command`, and reads of the state, for `commands` from other nodes.
pub(crate) fn list_aggregate_command<A, Command, const EXTRA: usize>(
    commands: &mut ForwardedCommands<Entities<A>>,
) where
    A: RoutedAggregate + Handle<Command, EXTRA>,
    Command: RoutedCommand<A>,
{
    commands.list::<ForwardedState>();
    commands.list::<ForwardedHandle<Command, EXTRA>>();
}

/// A `Command` sent by another node, which `A` handles with up to `EXTRA` more events.
struct ForwardedHandle<Command, const EXTRA: usize>(PhantomData<fn(Command)>);

impl<A, Command, const EXTRA: usize> ForwardedRequest<Entities<A>>
    for ForwardedHandle<Command, EXTRA>
where
    A: RoutedAggregate + Handle<Command, EXTRA>,
    Command: RoutedCommand<A>,
{
    const WIRE_NAME: &'static str = Command::WIRE_NAME;

    async fn answer(family: Entities<A>, frame: CommandFrame) -> Result<Vec<u8>, ForwardRefusal> {
        let id = received::<A::Id>(&frame.id)?;
        let identified = received::<IdentifiedCommand<Command>>(&frame.body)?;
        run::<A, Command, EXTRA>(&family.get(id), identified).await
    }
}

/// A read of the state sent by another node.
struct ForwardedState;

impl<A: RoutedAggregate> ForwardedRequest<Entities<A>> for ForwardedState {
    const WIRE_NAME: &'static str = ROUTED_READ;

    async fn answer(family: Entities<A>, frame: CommandFrame) -> Result<Vec<u8>, ForwardRefusal> {
        let id = received::<A::Id>(&frame.id)?;
        match family.get(id).state().await {
            Ok(state) => encoded(&state),
            Err(error) => Err(refusal_of(&error)),
        }
    }
}

async fn run<A, Command, const EXTRA: usize>(
    entity: &EntityRef<A>,
    identified: IdentifiedCommand<Command>,
) -> Result<Vec<u8>, ForwardRefusal>
where
    A: RoutedAggregate + Handle<Command, EXTRA>,
    Command: RoutedCommand<A>,
{
    let Some(id) = identified.id() else {
        return Err(ForwardRefusal::Unreadable(
            "the command has an identity reserved for jobs".into(),
        ));
    };
    match entity.handle_with_id(id, &[], identified.command).await {
        Ok(Handled::Decided(decision)) => encoded(&ForwardedDecision::from(decision)),
        Ok(Handled::Recorded(_)) => Err(ForwardRefusal::Failed(
            "an earlier command holds this command identity".into(),
        )),
        Err(error) => Err(refusal_of(&error)),
    }
}

/// The request ran, so a reply that does not encode leaves its caller uncertain.
fn encoded<Reply: Serialize>(reply: &Reply) -> Result<Vec<u8>, ForwardRefusal> {
    encode_part(reply).map_err(|cause| ForwardRefusal::Uncertain(cause.to_string().into()))
}

fn refusal_of<A: Hosted>(error: &EntityError<A>) -> ForwardRefusal {
    let detail = || error.to_string().into();
    match error {
        EntityError::Store(stopped) => match &**stopped {
            Resolution::Authority(AuthorityError::Shard(refusal)) => match refusal {
                ShardRefusal::NotOwned { .. } | ShardRefusal::Moved { .. } => {
                    ForwardRefusal::NotOwned
                }
                ShardRefusal::Stopped { .. } => ForwardRefusal::Stopped,
                ShardRefusal::Unconfirmed { .. } => {
                    ForwardRefusal::NotApplied(refusal.to_string().into())
                }
            },
            Resolution::Uncertain(_) => ForwardRefusal::Uncertain(detail()),
            resolution => ForwardRefusal::Failed(resolution.to_string().into()),
        },
        EntityError::Uncertain { .. }
        | EntityError::UncertainJob { .. }
        | EntityError::UncertainReaction { .. }
        | EntityError::ReceiptMismatch { .. } => ForwardRefusal::Uncertain(detail()),
        EntityError::Allocation(_)
        | EntityError::Refused(_)
        | EntityError::ActivationIdsExhausted
        | EntityError::DispatchIdsExhausted
        | EntityError::Declined
        | EntityError::Busy
        | EntityError::Interrupted(_)
        | EntityError::NotApplied(_) => ForwardRefusal::NotApplied(detail()),
        EntityError::Duplicate(_)
        | EntityError::Issue(_)
        | EntityError::Advance(_)
        | EntityError::StorePoisoned => ForwardRefusal::Failed(detail()),
    }
}
