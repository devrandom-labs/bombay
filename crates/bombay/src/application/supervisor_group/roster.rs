//! The actor types of one supervisor group and how each member is reached.

use core::marker::PhantomData;
use std::sync::Arc;

use behavior::{EstablishedRecipient, Here, Inside, Protocol, SumMessage, SumProtocol};
use behavior_actors::supervisor::roster::EstablishedRoster;

use crate::address::{ApplicationAddresses, MailAddr};
use crate::application::actor::{
    ActorRef, CallLanes, LocalClient, LocalTrySendError, MessageOf, ProtocolOf, RegisteredActor,
    closed, takes_single_calls,
};
use crate::application::actor_name;
use crate::application::custody::{MailboxProbe, MemberNode, mailbox_probe};
use crate::application::registration::EntryKey;
use crate::application::routed::{AttemptTarget, CallSubmission, RoutedSubmission, RoutedTarget};
use crate::application::vital_signs::RosterVitalSigns;
use crate::interface::exact_endpoint;
use crate::local::endpoint::ExtractLocalEndpoint;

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

    /// Every member's actor type, oldest first.
    fn members() -> Vec<EntryKey>;
}

impl<A: RegisteredActor> SharedProtocol for OnePeer<A> {
    type Protocol = ProtocolOf<A>;

    const SIZE: usize = 1;

    const LANES: CallLanes = A::MAILBOX_LANES;

    fn members() -> Vec<EntryKey> {
        const { takes_single_calls::<A>() };
        vec![EntryKey::of::<A>()]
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

    fn members() -> Vec<EntryKey> {
        const { takes_single_calls::<A>() };
        let mut members = Earlier::members();
        members.push(EntryKey::of::<A>());
        members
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
    fn recover(refused: GroupMessage<Self>) -> Option<MessageOf<A>>;
}

impl<A: RegisteredActor> PeerAt<A, Here> for OnePeer<A> {
    const ROLE: usize = 0;

    fn inject(message: MessageOf<A>) -> MessageOf<A> {
        message
    }

    fn recover(refused: MessageOf<A>) -> Option<MessageOf<A>> {
        Some(refused)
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

    fn recover(refused: GroupMessage<Self>) -> Option<MessageOf<A>> {
        match refused {
            SumMessage::Left(message) => Some(message),
            SumMessage::Right(_) => None,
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

    fn recover(refused: GroupMessage<Self>) -> Option<MessageOf<A>> {
        match refused {
            SumMessage::Right(message) => Earlier::recover(message),
            SumMessage::Left(_) => None,
        }
    }
}

/// Delivers actor `A`'s messages to its member's stable proxy, addressed to
/// `A`'s branch of the group's shared protocol.
///
/// The proxy outlives every restart of the member, so this target, and the
/// [`ActorRef`] holding it, stays valid across them. No actor sits between
/// the caller and the proxy.
///
/// A member whose replacement is on its way takes no call: its proxy would
/// hand the call to the worker that is about to be replaced.
struct PeerRoute<All: SharedProtocol, A, Index> {
    proxy: EstablishedRecipient<GroupProtocol<All>>,
    signs: Arc<RosterVitalSigns>,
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
            if self.signs.admit(All::ROLE).is_err() {
                // The refusal a non-waiting attempt reports for the same member: a
                // one-way send has no reply to learn from that its message went nowhere.
                return Err(LocalTrySendError::Full(call).shed());
            }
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
        if self.signs.admit(All::ROLE).is_err() {
            return Err(LocalTrySendError::Full(call));
        }
        exact_endpoint(&self.proxy)
            .try_send_at(priority, origin, All::inject(call))
            .map_err(|refused| {
                LocalTrySendError::from(refused).map_message(|refused| {
                    All::recover(refused)
                        .expect("a mailbox returns the member's message it was given")
                })
            })
    }
}

/// The stable proxy of every member of one group, in declaration order, and
/// what a member's client needs to reach its peers through them.
pub(crate) struct PeerProxies<'a, All: SharedProtocol> {
    proxies: &'a [EstablishedRecipient<GroupProtocol<All>>],
    allocations: &'a ApplicationAddresses,
    signs: &'a Arc<RosterVitalSigns>,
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
        signs: &'a Arc<RosterVitalSigns>,
    ) -> Option<Self> {
        (proxies.len() == All::SIZE).then_some(Self {
            proxies,
            allocations,
            signs,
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
            signs: Arc::clone(self.signs),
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
    /// Calls it carries while that member has no ready worker, or while its
    /// replacement is on its way, end as [`LocalCallError::Unanswered`](crate::LocalCallError::Unanswered).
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

/// Describes every member of `Self`, a suffix of roster `All` whose newest member sits at
/// `Depth` in `All`.
pub(crate) trait DescribePeers<All: SharedProtocol, Depth>: SharedProtocol {
    /// Describe every member, oldest first.
    fn describe(peers: &PeerProxies<'_, All>, members: &mut Vec<MemberNode>);
}

impl<A, All, Depth> DescribePeers<All, Depth> for OnePeer<A>
where
    A: RegisteredActor,
    All: PeerAt<A, Depth>,
{
    fn describe(peers: &PeerProxies<'_, All>, members: &mut Vec<MemberNode>) {
        members.push(peers.node::<A, Depth>());
    }
}

impl<A, Earlier, All, Depth> DescribePeers<All, Depth> for MorePeers<A, Earlier>
where
    A: RegisteredActor,
    All: PeerAt<A, Depth>,
    Earlier: DescribePeers<All, Inside<Depth>>,
{
    fn describe(peers: &PeerProxies<'_, All>, members: &mut Vec<MemberNode>) {
        Earlier::describe(peers, members);
        members.push(peers.node::<A, Depth>());
    }
}

/// The members of one started [`SupervisorGroup`](super::SupervisorGroup).
///
/// Every reference taken from it stays valid across the restarts of its member.
pub struct SupervisorGroupRef<All: GroupRoster> {
    /// One stable proxy per member, in declaration order.
    proxies: Vec<EstablishedRecipient<GroupProtocol<All>>>,
    allocations: ApplicationAddresses,
    signs: Arc<RosterVitalSigns>,
}

impl<All: GroupRoster> SupervisorGroupRef<All> {
    /// `None` unless `proxies` holds exactly one proxy per member.
    pub(crate) fn of(
        proxies: Vec<EstablishedRecipient<GroupProtocol<All>>>,
        allocations: ApplicationAddresses,
        signs: Arc<RosterVitalSigns>,
    ) -> Option<Self> {
        (proxies.len() == All::SIZE).then_some(Self {
            proxies,
            allocations,
            signs,
        })
    }

    pub(crate) fn peers(&self) -> PeerProxies<'_, All> {
        PeerProxies {
            proxies: &self.proxies,
            allocations: &self.allocations,
            signs: &self.signs,
        }
    }

    /// A reference to member `A` of this group.
    ///
    /// Name the member in the call and the compiler infers its place:
    /// `group.actor::<Cache, _>()`. An actor that is not a member does not compile.
    #[must_use]
    pub fn actor<A, Index>(&self) -> ActorRef<A>
    where
        A: RegisteredActor,
        All: HasPeer<A, Index>,
        Index: 'static,
    {
        self.peers().client::<A, Index>()
    }
}

impl<All: GroupRoster> Clone for SupervisorGroupRef<All> {
    fn clone(&self) -> Self {
        Self {
            proxies: self.proxies.clone(),
            allocations: self.allocations.clone(),
            signs: Arc::clone(&self.signs),
        }
    }
}

impl<All: GroupRoster> core::fmt::Debug for SupervisorGroupRef<All> {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("SupervisorGroupRef")
            .field("members", &All::SIZE)
            .finish_non_exhaustive()
    }
}
