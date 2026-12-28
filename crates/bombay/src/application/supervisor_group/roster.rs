//! The actor types of one supervisor group and how each member is reached.

use core::any::TypeId;
use core::marker::PhantomData;

use behavior::{EstablishedRecipient, Here, Inside, Protocol, SumMessage, SumProtocol};
use behavior_actors::supervisor::roster::EstablishedRoster;

use crate::address::{ApplicationAddresses, MailAddr};
use crate::application::actor::{
    ActorRef, CallLanes, LocalClient, LocalTrySendError, MessageOf, ProtocolOf, RegisteredActor,
    closed,
};
use crate::application::actor_name;
use crate::application::custody::{MailboxProbe, MemberNode, mailbox_probe};
use crate::application::registration::Started;
use crate::application::routed::{AttemptTarget, CallSubmission, RoutedSubmission, RoutedTarget};
use crate::interface::exact_endpoint;
use crate::local::endpoint::ExtractLocalEndpoint;
use crate::observe::Observation;
use crate::termination::Termination;

/// The roster of a group with exactly one member, actor `A`.
pub struct OnePeer<A> {
    peer: PhantomData<fn() -> A>,
}

/// The roster of a group whose newest member is actor `A`, declared after
/// every member of `Earlier`.
pub struct MorePeers<A, Earlier> {
    peers: PhantomData<fn(Earlier) -> A>,
}

/// The actor types of one [`SupervisorGroup`](super::SupervisorGroup), in
/// declaration order.
///
/// Every member's stable proxy speaks the one protocol the whole group
/// shares: the sum of its members' protocols.
#[allow(
    private_bounds,
    reason = "only the runtime derives a group's shared protocol; applications name a roster through `GroupContext`"
)]
pub trait GroupRoster: SharedProtocol {}

impl<All: SharedProtocol> GroupRoster for All {}

pub(crate) trait SharedProtocol: Send + Sync + 'static {
    /// What every member's stable proxy receives.
    type Protocol: Protocol<Addr = MailAddr, Msg: Send + 'static> + 'static;

    /// How many members the group has.
    const SIZE: usize;

    /// The user lanes the members' mailboxes need: the high lane when any
    /// member has high-priority calls.
    const LANES: CallLanes;

    /// Whether `actor` is one of the members.
    fn holds(actor: TypeId) -> bool;

    /// The first member, oldest first, that `earlier` already holds or that
    /// an older member of this group repeats.
    fn repeated(earlier: fn(TypeId) -> bool) -> Option<&'static str>;
}

impl<A: RegisteredActor> SharedProtocol for OnePeer<A> {
    type Protocol = ProtocolOf<A>;

    const SIZE: usize = 1;

    const LANES: CallLanes = A::MAILBOX_LANES;

    fn holds(actor: TypeId) -> bool {
        actor == TypeId::of::<A>()
    }

    fn repeated(earlier: fn(TypeId) -> bool) -> Option<&'static str> {
        earlier(TypeId::of::<A>()).then(actor_name::<A>)
    }
}

impl<A, Earlier> SharedProtocol for MorePeers<A, Earlier>
where
    A: RegisteredActor,
    Earlier: SharedProtocol,
{
    type Protocol = SumProtocol<ProtocolOf<A>, Earlier::Protocol>;

    const SIZE: usize = Earlier::SIZE + 1;

    const LANES: CallLanes = match (A::MAILBOX_LANES, Earlier::LANES) {
        (CallLanes::Single, CallLanes::Single) => CallLanes::Single,
        (CallLanes::Prioritized, _) | (_, CallLanes::Prioritized) => CallLanes::Prioritized,
    };

    fn holds(actor: TypeId) -> bool {
        actor == TypeId::of::<A>() || Earlier::holds(actor)
    }

    fn repeated(earlier: fn(TypeId) -> bool) -> Option<&'static str> {
        Earlier::repeated(earlier).or_else(|| {
            let newest = TypeId::of::<A>();
            (earlier(newest) || Earlier::holds(newest)).then(actor_name::<A>)
        })
    }
}

/// What every member's stable proxy receives.
pub(crate) type GroupProtocol<All> = <All as SharedProtocol>::Protocol;
type GroupMessage<All> = <GroupProtocol<All> as Protocol>::Msg;

/// A roster that includes actor `A` at position `Index`:
/// [`Here`](behavior::Here) for the newest member, [`Inside`](behavior::Inside)
/// for an earlier one.
///
/// The compiler infers `Index`; write `group.actor::<A, _>()`.
#[diagnostic::on_unimplemented(
    message = "actor `{A}` is not a member of this supervisor group",
    label = "`{A}` is not among this group's members",
    note = "add it with `.actor(...)`, `.actor_factory(...)` or `.actor_with(...)`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime routes a member's messages through the group's shared protocol"
)]
pub trait HasPeer<A: RegisteredActor, Index>: PeerAt<A, Index> {}

impl<A, Index, All> HasPeer<A, Index> for All
where
    A: RegisteredActor,
    All: PeerAt<A, Index>,
{
}

pub(crate) trait PeerAt<A: RegisteredActor, Index>: SharedProtocol {
    /// The member's declaration order, from zero.
    const ROLE: usize;

    /// Address `message` to this member within the group's shared protocol.
    fn inject(message: MessageOf<A>) -> GroupMessage<Self>;

    /// Take back a message [`Self::inject`] addressed and the member's proxy
    /// refused.
    fn recover(refused: GroupMessage<Self>) -> MessageOf<A>;
}

impl<A: RegisteredActor> PeerAt<A, Here> for OnePeer<A> {
    const ROLE: usize = 0;

    fn inject(message: MessageOf<A>) -> MessageOf<A> {
        message
    }

    fn recover(refused: MessageOf<A>) -> MessageOf<A> {
        refused
    }
}

impl<A, Earlier> PeerAt<A, Here> for MorePeers<A, Earlier>
where
    A: RegisteredActor,
    Earlier: SharedProtocol,
{
    const ROLE: usize = Earlier::SIZE;

    fn inject(message: MessageOf<A>) -> GroupMessage<Self> {
        SumMessage::Left(message)
    }

    fn recover(refused: GroupMessage<Self>) -> MessageOf<A> {
        match refused {
            SumMessage::Left(message) => message,
            SumMessage::Right(_) => {
                unreachable!("a member's client addresses only that member's branch")
            }
        }
    }
}

impl<A, Newer, Earlier, Index> PeerAt<A, Inside<Index>> for MorePeers<Newer, Earlier>
where
    A: RegisteredActor,
    Newer: RegisteredActor,
    Earlier: PeerAt<A, Index>,
{
    const ROLE: usize = Earlier::ROLE;

    fn inject(message: MessageOf<A>) -> GroupMessage<Self> {
        SumMessage::Right(Earlier::inject(message))
    }

    fn recover(refused: GroupMessage<Self>) -> MessageOf<A> {
        match refused {
            SumMessage::Right(message) => Earlier::recover(message),
            SumMessage::Left(_) => {
                unreachable!("a member's client addresses only that member's branch")
            }
        }
    }
}

/// Delivers actor `A`'s messages to its member's stable proxy, addressed to
/// `A`'s branch of the group's shared protocol.
///
/// The proxy outlives every restart of the member, so this target, and the
/// [`ActorRef`] holding it, stays valid across them. No actor sits between
/// the caller and the proxy.
struct PeerRoute<All: SharedProtocol, A, Index> {
    proxy: EstablishedRecipient<GroupProtocol<All>>,
    peer: PhantomData<fn(Index) -> A>,
}

impl<All, A, Index> RoutedTarget<MessageOf<A>> for PeerRoute<All, A, Index>
where
    A: RegisteredActor,
    All: PeerAt<A, Index>,
    Index: 'static,
{
    fn submit(&self, submission: CallSubmission<MessageOf<A>>) -> RoutedSubmission<'_> {
        // The proxy decides nothing after admission, so no later refusal is
        // ever published: the unobserved side ends when this token drops.
        let CallSubmission {
            origin,
            priority,
            call,
            refusal: _,
        } = submission;
        Box::pin(async move {
            exact_endpoint(&self.proxy)
                .send_at(priority, origin, All::inject(call))
                .await
                .map_err(closed)
        })
    }
}

impl<All, A, Index> AttemptTarget<MessageOf<A>> for PeerRoute<All, A, Index>
where
    A: RegisteredActor,
    All: PeerAt<A, Index>,
    Index: 'static,
{
    fn try_submit(
        &self,
        submission: CallSubmission<MessageOf<A>>,
    ) -> Result<(), LocalTrySendError<MessageOf<A>>> {
        let CallSubmission {
            origin,
            priority,
            call,
            refusal: _,
        } = submission;
        exact_endpoint(&self.proxy)
            .try_send_at(priority, origin, All::inject(call))
            .map_err(|refused| LocalTrySendError::from(refused).map_message(All::recover))
    }
}

/// The stable proxy of every member of one group, in declaration order, and
/// what a member's client needs to reach its peers through them.
pub(crate) struct PeerProxies<'a, All: SharedProtocol> {
    proxies: &'a [EstablishedRecipient<GroupProtocol<All>>],
    allocations: &'a ApplicationAddresses,
}

/// A member has no stable proxy, so no peer can be given a reference to it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("member {role} of the supervisor group has no stable proxy")]
pub(crate) struct AbsentPeer {
    pub(crate) role: usize,
}

/// Every member's stable proxy in declaration order, or the first member
/// that has none because its proxy is retiring or retired.
pub(crate) fn every_proxy<All: SharedProtocol>(
    roster: &EstablishedRoster<usize, GroupProtocol<All>>,
) -> Result<Vec<EstablishedRecipient<GroupProtocol<All>>>, AbsentPeer> {
    (0..All::SIZE)
        .map(|role| roster.get(&role).cloned().ok_or(AbsentPeer { role }))
        .collect()
}

impl<'a, All: SharedProtocol> PeerProxies<'a, All> {
    /// `None` unless `proxies` holds exactly one proxy per member.
    pub(crate) fn of(
        proxies: &'a [EstablishedRecipient<GroupProtocol<All>>],
        allocations: &'a ApplicationAddresses,
    ) -> Option<Self> {
        (proxies.len() == All::SIZE).then_some(Self {
            proxies,
            allocations,
        })
    }

    fn proxy<A, Index>(&self) -> &EstablishedRecipient<GroupProtocol<All>>
    where
        A: RegisteredActor,
        All: PeerAt<A, Index>,
    {
        self.proxies
            .get(All::ROLE)
            .expect("a member's role is below the group's size, which `Self::of` checked")
    }

    pub(crate) fn client<A, Index>(&self) -> A::Client
    where
        A: RegisteredActor,
        All: PeerAt<A, Index>,
        Index: 'static,
    {
        let route = PeerRoute::<All, A, Index> {
            proxy: self.proxy::<A, Index>().clone(),
            peer: PhantomData,
        };
        LocalClient::<A>::routed(route, self.allocations.clone()).into()
    }

    fn node<A, Index>(&self) -> MemberNode
    where
        A: RegisteredActor,
        All: PeerAt<A, Index>,
    {
        let endpoint = self
            .proxy::<A, Index>()
            .clone()
            .interpret(&mut ExtractLocalEndpoint);
        let address = endpoint.address();
        let mailbox: MailboxProbe = mailbox_probe(endpoint);
        MemberNode {
            name: actor_name::<A>(),
            address,
            mailbox,
        }
    }
}

/// The members of the group an actor is being built for.
///
/// Passed to the closure given to
/// [`SupervisorGroup::actor_with`](super::SupervisorGroup::actor_with), on
/// the first start and on every restart. Each member is reached at its
/// stable proxy, which exists before any member starts and outlives every
/// restart, so a reference taken here to any member, including one declared
/// later or one that refers back, stays valid for as long as the group runs.
pub struct GroupContext<'a, All: GroupRoster> {
    pub(crate) peers: PeerProxies<'a, All>,
}

impl<All: GroupRoster> GroupContext<'_, All> {
    /// A reference to member `A` of this group.
    ///
    /// Calls it carries while that member has no ready worker end as
    /// [`LocalCallError::Unanswered`].
    #[must_use]
    pub fn actor<A, Index>(&self) -> ActorRef<A>
    where
        A: RegisteredActor,
        All: HasPeer<A, Index>,
        Index: 'static,
    {
        self.peers.client::<A, Index>()
    }
}

impl<All: GroupRoster> core::fmt::Debug for GroupContext<'_, All> {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("GroupContext")
            .field("members", &All::SIZE)
            .finish_non_exhaustive()
    }
}

/// The started client of the newest member and of every earlier one.
///
/// A group of one member is started as this type too, never as a bare
/// [`Started`], so that a member lookup and a lookup of an actor registered
/// on its own never both apply to one registration.
pub(crate) struct StartedPeers<A: RegisteredActor, Earlier> {
    newest: Started<A>,
    earlier: Earlier,
}

/// What a group's oldest member follows.
pub(crate) struct NoEarlierPeer;

/// Builds the started entry of every member of `Self`, a suffix of roster
/// `All` whose newest member sits at `Depth` in `All`.
pub(crate) trait StartPeers<All: SharedProtocol, Depth>: SharedProtocol {
    type Started: Send + Sync + 'static;

    fn started(
        peers: &PeerProxies<'_, All>,
        termination: &Observation<Termination<MailAddr>>,
    ) -> Self::Started;

    /// Describe every member, oldest first.
    fn describe(peers: &PeerProxies<'_, All>, members: &mut Vec<MemberNode>);
}

impl<A, All, Depth> StartPeers<All, Depth> for OnePeer<A>
where
    A: RegisteredActor,
    All: PeerAt<A, Depth>,
    Depth: 'static,
{
    type Started = StartedPeers<A, NoEarlierPeer>;

    fn started(
        peers: &PeerProxies<'_, All>,
        termination: &Observation<Termination<MailAddr>>,
    ) -> Self::Started {
        StartedPeers {
            newest: Started {
                client: peers.client::<A, Depth>(),
                termination: termination.clone(),
            },
            earlier: NoEarlierPeer,
        }
    }

    fn describe(peers: &PeerProxies<'_, All>, members: &mut Vec<MemberNode>) {
        members.push(peers.node::<A, Depth>());
    }
}

impl<A, Earlier, All, Depth> StartPeers<All, Depth> for MorePeers<A, Earlier>
where
    A: RegisteredActor,
    All: PeerAt<A, Depth>,
    Earlier: StartPeers<All, Inside<Depth>>,
    Depth: 'static,
{
    type Started = StartedPeers<A, Earlier::Started>;

    fn started(
        peers: &PeerProxies<'_, All>,
        termination: &Observation<Termination<MailAddr>>,
    ) -> Self::Started {
        StartedPeers {
            newest: Started {
                client: peers.client::<A, Depth>(),
                termination: termination.clone(),
            },
            earlier: Earlier::started(peers, termination),
        }
    }

    fn describe(peers: &PeerProxies<'_, All>, members: &mut Vec<MemberNode>) {
        Earlier::describe(peers, members);
        members.push(peers.node::<A, Depth>());
    }
}

/// Reads member `A`'s started entry out of a group's started members.
pub(crate) trait SelectMember<A: RegisteredActor, Index> {
    fn member(&self) -> &Started<A>;
}

impl<A: RegisteredActor, Earlier> SelectMember<A, Here> for StartedPeers<A, Earlier> {
    fn member(&self) -> &Started<A> {
        &self.newest
    }
}

impl<A, Newer, Earlier, Index> SelectMember<A, Inside<Index>> for StartedPeers<Newer, Earlier>
where
    A: RegisteredActor,
    Newer: RegisteredActor,
    Earlier: SelectMember<A, Index>,
{
    fn member(&self) -> &Started<A> {
        self.earlier.member()
    }
}
