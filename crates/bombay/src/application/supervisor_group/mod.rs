//! Several actors supervised together under one restart strategy.

mod roster;
mod start;

use core::any::type_name;
use core::fmt;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use core::time::Duration;

use behavior::{Behavior, Here, Inside, Never, NoBirths, SumBehavior};
use behavior_actors::StopOnShutdown;
pub use behavior_actors::supervisor::roster::Strategy as SupervisionStrategy;

use roster::SharedProtocol;
pub use roster::{GroupContext, GroupRoster, HasPeer, MorePeers, OnePeer, SupervisorGroupRef};

use super::actor::{ActorRef, BehaviorOf, MethodActor, MethodCalls, ProtocolOf, RegisteredActor};
use super::periodic::{PeriodicActor, PeriodicMember, TickAction};
use super::registration::StartupRefusal;
use super::supervision::RestartBudget;
use crate::address::MailAddr;

/// A supervisor group that has no members yet.
///
/// Begin one with [`SupervisorGroup::one_for_one`],
/// [`SupervisorGroup::one_for_all`] or [`SupervisorGroup::rest_for_one`], then
/// add its first member. Only a group with at least one member can be
/// registered.
#[derive(Clone, Copy, Debug)]
#[must_use = "a supervisor group runs nothing until it has a member and is registered"]
pub struct EmptySupervisorGroup {
    strategy: SupervisionStrategy,
    restarts: DeclaredRestarts,
}

/// Several actors restarted together, registered with
/// [`OpenApp::supervisor`](crate::OpenApp::supervisor).
///
/// Members start and recover one at a time in declaration order, so an
/// earlier member is ready before the next member begins starting. Each is
/// reached through its own [`ActorRef`](crate::ActorRef), which stays valid
/// across restarts. When a member stops, the group's [`SupervisionStrategy`]
/// selects which members are replaced:
///
/// - [`one_for_one`](Self::one_for_one): only the member that stopped.
/// - [`one_for_all`](Self::one_for_all): every member.
/// - [`rest_for_one`](Self::rest_for_one): the member that stopped and every
///   member declared after it. Members declared before it keep running, with
///   their state.
///
/// A member is replaced after it stops for any reason, including a method
/// that panics. Calls a member received and did not answer, and calls that
/// arrive while it has no ready replacement, end as
/// [`LocalCallError::Unanswered`](crate::LocalCallError::Unanswered). Every
/// member one recovery replaces stops taking calls once its replacement is
/// built, also one whose turn has not come, so a replacement never reaches
/// the worker of a peer that is replaced with it. When
/// restarts exceed the limit the whole group stops, which
/// [`RunningApp::stopped`](crate::RunningApp::stopped) observes. The limit
/// is checked once the replacements are built, so a factory or
/// [`actor_with`](Self::actor_with) closure also runs for the replacement
/// the limit refuses; that member is dropped without starting.
///
/// ```
/// # use bombay::prelude::*;
/// #[derive(Clone)]
/// struct Sessions;
///
/// #[bombay::actor]
/// impl Sessions {
///     fn open(&mut self) -> u64 {
///         7
///     }
/// }
///
/// struct Cache {
///     sessions: ActorRef<Sessions>,
/// }
///
/// #[bombay::actor]
/// impl Cache {
///     fn warm(&mut self) {}
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let mut app = App::begin().open().await?;
/// let group = app
///     .supervisor(
///         SupervisorGroup::rest_for_one()
///             .actor(Sessions)
///             .actor_with(|group| Cache {
///                 sessions: group.actor::<Sessions, _>(),
///             }),
///     )
///     .await?;
/// let sessions = group.actor::<Sessions, _>();
/// let app = app.ready().await?;
/// assert_eq!(sessions.open().await?, 7);
/// app.shutdown().await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
#[must_use = "a supervisor group runs nothing until it is registered"]
pub struct SupervisorGroup<Members> {
    strategy: SupervisionStrategy,
    restarts: DeclaredRestarts,
    members: Members,
}

/// The restarts a group was declared to admit within one sliding window.
#[derive(Clone, Copy, Debug)]
enum DeclaredRestarts {
    /// Three within five seconds.
    Default,
    Limited {
        max_restarts: NonZeroUsize,
        window: Duration,
    },
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct GroupRestarts {
    /// Declared recovery limit reported by [`ActorNodeKind::SupervisorGroup`](crate::ActorNodeKind::SupervisorGroup).
    pub(crate) declared: RestartBudget,
    /// Per-worker replacement budget enforced by the underlying fixed roster.
    pub(crate) enforced: RestartBudget,
}

impl DeclaredRestarts {
    const fn configured_restarts(self) -> NonZeroUsize {
        match self {
            Self::Default => match NonZeroUsize::new(RestartBudget::DEFAULT.maximum as usize) {
                Some(default) => default,
                None => NonZeroUsize::MIN,
            },
            Self::Limited { max_restarts, .. } => max_restarts,
        }
    }

    /// The declared and enforced budgets of the group named `actor`, refused
    /// when its supervisor cannot count the scaled replacement budget.
    pub(crate) fn budgets(
        self,
        strategy: SupervisionStrategy,
        size: usize,
        actor: &'static str,
    ) -> Result<GroupRestarts, StartupRefusal> {
        let configured = self.configured_restarts();
        let declared = match self {
            Self::Default => RestartBudget::DEFAULT,
            Self::Limited {
                max_restarts,
                window,
            } => {
                let maximum = u32::try_from(max_restarts.get()).map_err(|_beyond_u32| {
                    StartupRefusal::UncountableRestarts {
                        actor,
                        max_restarts,
                    }
                })?;
                RestartBudget { maximum, window }
            }
        };
        let factor = match strategy {
            SupervisionStrategy::OneForOne => 1,
            SupervisionStrategy::OneForAll | SupervisionStrategy::RestForOne => size,
        };
        let enforced_maximum = usize::try_from(declared.maximum)
            .ok()
            .and_then(|restarts| restarts.checked_mul(factor))
            .and_then(|replacements| u32::try_from(replacements).ok())
            .ok_or(StartupRefusal::UncountableRestarts {
                actor,
                max_restarts: configured,
            })?;
        Ok(GroupRestarts {
            declared,
            enforced: RestartBudget {
                maximum: enforced_maximum,
                window: declared.window,
            },
        })
    }
}

impl EmptySupervisorGroup {
    const fn new(strategy: SupervisionStrategy) -> Self {
        Self {
            strategy,
            restarts: DeclaredRestarts::Default,
        }
    }

    /// Begin a group that replaces only the member that stopped.
    pub const fn one_for_one() -> Self {
        Self::new(SupervisionStrategy::OneForOne)
    }

    /// Begin a group that replaces every member when one stops.
    pub const fn one_for_all() -> Self {
        Self::new(SupervisionStrategy::OneForAll)
    }

    /// Begin a group that replaces the member that stopped and every member
    /// declared after it.
    pub const fn rest_for_one() -> Self {
        Self::new(SupervisionStrategy::RestForOne)
    }

    /// Allow at most `max_restarts` recoveries within any `window` (default:
    /// three within five seconds).
    ///
    /// For `one_for_one` and `one_for_all`, the limit admits `max_restarts`
    /// recoveries; for `rest_for_one`, the underlying replacement budget
    /// scales by the group's member count (`max_restarts * size`), admitting
    /// at least `max_restarts` full-cascade recoveries from the first member
    /// and at most `max_restarts * size` tail replacements.
    ///
    /// When the scaled replacement count exceeds [`u32::MAX`], startup fails
    /// with [`StartupError::UncountableRestarts`](crate::StartupError::UncountableRestarts).
    pub const fn restart_limit(mut self, max_restarts: NonZeroUsize, window: Duration) -> Self {
        self.restarts = DeclaredRestarts::Limited {
            max_restarts,
            window,
        };
        self
    }

    /// Add the first member, restarted from a clone of `member`.
    pub fn actor<Member>(self, member: Member) -> SupervisorGroup<FirstMember<Declared<Member>>>
    where
        Member: GroupMember + Clone,
    {
        self.first(Declared { member })
    }

    /// Add the first member, built by `factory` on the first start and on
    /// every restart.
    pub fn actor_factory<Member, Factory>(
        self,
        factory: Factory,
    ) -> SupervisorGroup<FirstMember<FromFactory<Member, Factory>>>
    where
        Member: GroupMember,
        Factory: Fn() -> Member + Send + Sync + 'static,
    {
        self.first(FromFactory {
            factory,
            member: PhantomData,
        })
    }

    /// Add the first member, built by `build` from references to the group's
    /// members on the first start and on every restart.
    ///
    /// `build` may refer to any member of the finished group, including one
    /// added after this one.
    pub fn actor_with<Member, Build, All>(
        self,
        build: Build,
    ) -> SupervisorGroup<FirstMember<FromGroup<Member, Build, All>>>
    where
        Member: GroupMember,
        All: GroupRoster,
        Build: Fn(&GroupContext<'_, All>) -> Member + Send + Sync + 'static,
    {
        self.first(FromGroup {
            build,
            member: PhantomData,
        })
    }

    const fn first<Recipe>(self, recipe: Recipe) -> SupervisorGroup<FirstMember<Recipe>> {
        SupervisorGroup {
            strategy: self.strategy,
            restarts: self.restarts,
            members: FirstMember { recipe },
        }
    }
}

impl SupervisorGroup<NoMembers> {
    /// Begin a group that replaces only the member that stopped.
    pub const fn one_for_one() -> EmptySupervisorGroup {
        EmptySupervisorGroup::one_for_one()
    }

    /// Begin a group that replaces every member when one stops.
    pub const fn one_for_all() -> EmptySupervisorGroup {
        EmptySupervisorGroup::one_for_all()
    }

    /// Begin a group that replaces the member that stopped and every member
    /// declared after it.
    pub const fn rest_for_one() -> EmptySupervisorGroup {
        EmptySupervisorGroup::rest_for_one()
    }
}

impl<Members> SupervisorGroup<Members> {
    /// Allow at most `max_restarts` recoveries within any `window` (default:
    /// three within five seconds).
    ///
    /// For `one_for_one` and `one_for_all`, the limit admits `max_restarts`
    /// recoveries; for `rest_for_one`, the underlying replacement budget
    /// scales by the group's member count (`max_restarts * size`), admitting
    /// at least `max_restarts` full-cascade recoveries from the first member
    /// and at most `max_restarts * size` tail replacements.
    ///
    /// When the scaled replacement count exceeds [`u32::MAX`], startup fails
    /// with [`StartupError::UncountableRestarts`](crate::StartupError::UncountableRestarts).
    pub const fn restart_limit(mut self, max_restarts: NonZeroUsize, window: Duration) -> Self {
        self.restarts = DeclaredRestarts::Limited {
            max_restarts,
            window,
        };
        self
    }

    /// Add a member, restarted from a clone of `member`.
    pub fn actor<Member>(
        self,
        member: Member,
    ) -> SupervisorGroup<NextMember<Declared<Member>, Members>>
    where
        Member: GroupMember + Clone,
    {
        self.next(Declared { member })
    }

    /// Add a member, built by `factory` on the first start and on every
    /// restart.
    pub fn actor_factory<Member, Factory>(
        self,
        factory: Factory,
    ) -> SupervisorGroup<NextMember<FromFactory<Member, Factory>, Members>>
    where
        Member: GroupMember,
        Factory: Fn() -> Member + Send + Sync + 'static,
    {
        self.next(FromFactory {
            factory,
            member: PhantomData,
        })
    }

    /// Add a member, built by `build` from references to the group's members
    /// on the first start and on every restart.
    ///
    /// `build` may refer to any member of the finished group: one added
    /// before this one, one added after it, or one that refers back to this
    /// one.
    pub fn actor_with<Member, Build, All>(
        self,
        build: Build,
    ) -> SupervisorGroup<NextMember<FromGroup<Member, Build, All>, Members>>
    where
        Member: GroupMember,
        All: GroupRoster,
        Build: Fn(&GroupContext<'_, All>) -> Member + Send + Sync + 'static,
    {
        self.next(FromGroup {
            build,
            member: PhantomData,
        })
    }

    fn next<Recipe>(self, recipe: Recipe) -> SupervisorGroup<NextMember<Recipe, Members>> {
        SupervisorGroup {
            strategy: self.strategy,
            restarts: self.restarts,
            members: NextMember {
                recipe,
                earlier: self.members,
            },
        }
    }
}

/// The member list of the [`SupervisorGroup`] the entry constructors are
/// named on; no group has it.
#[derive(Clone, Copy, Debug)]
pub enum NoMembers {}

/// The member list of a group with one member.
#[derive(Clone, Debug)]
pub struct FirstMember<Recipe> {
    recipe: Recipe,
}

/// The member list of a group whose newest member follows `Earlier`.
#[derive(Clone, Debug)]
pub struct NextMember<Recipe, Earlier> {
    recipe: Recipe,
    earlier: Earlier,
}

/// A member restarted from a clone of its registered value.
#[derive(Clone, Debug)]
pub struct Declared<Member> {
    member: Member,
}

/// A member built by a factory on every start.
pub struct FromFactory<Member, Factory> {
    factory: Factory,
    member: PhantomData<fn() -> Member>,
}

impl<Member, Factory> fmt::Debug for FromFactory<Member, Factory> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FromFactory")
            .field("member", &type_name::<Member>())
            .finish_non_exhaustive()
    }
}

/// A member built from the group's members on every start.
pub struct FromGroup<Member, Build, All> {
    build: Build,
    member: PhantomData<fn(&All) -> Member>,
}

impl<Member, Build, All> fmt::Debug for FromGroup<Member, Build, All> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FromGroup")
            .field("member", &type_name::<Member>())
            .finish_non_exhaustive()
    }
}

/// A member built from a reference to its `Peer` at `Index` on every start.
pub(crate) struct FromPeer<Member, Peer, Index, Build> {
    build: Build,
    member: PhantomData<fn(Peer, Index) -> Member>,
}

impl<Member, Peer, Index, Build> FromPeer<Member, Peer, Index, Build> {
    const fn new(build: Build) -> Self {
        Self {
            build,
            member: PhantomData,
        }
    }
}

/// The members of two actors that each hold a reference to the other.
pub(crate) type CyclicMembers<First, Second, BuildFirst, BuildSecond> = NextMember<
    FromPeer<Second, First, Inside<Here>, BuildSecond>,
    FirstMember<FromPeer<First, Second, Here, BuildFirst>>,
>;

/// The roster of two actors that each hold a reference to the other.
pub(crate) type CyclicRoster<First, Second> = MorePeers<Second, OnePeer<First>>;

/// The group of two actors built from references to each other.
pub(crate) const fn cyclic<First, Second, BuildFirst, BuildSecond>(
    first: BuildFirst,
    second: BuildSecond,
) -> SupervisorGroup<CyclicMembers<First, Second, BuildFirst, BuildSecond>> {
    let EmptySupervisorGroup { strategy, restarts } = EmptySupervisorGroup::one_for_one();
    SupervisorGroup {
        strategy,
        restarts,
        members: NextMember {
            recipe: FromPeer::new(second),
            earlier: FirstMember {
                recipe: FromPeer::new(first),
            },
        },
    }
}

/// What [`SupervisorGroup::actor`] accepts as one member: a `#[bombay::actor]`
/// method actor or a [`PeriodicActor`], which keeps its timer.
///
/// Raw `FinalizeOnShutdown` behaviors can register directly on an [`OpenApp`](crate::OpenApp),
///
/// ```no_run
/// use bombay::behavior::{Actions, BehaviorActed, Never};
/// use bombay::prelude::*;
///
/// struct Raw;
///
/// #[bombay::actor]
/// impl Raw {
///     fn receive(&mut self, message: Never) -> BehaviorActed<Self> {
///         match message {}
///     }
/// }
///
/// # async fn register(app: &mut OpenApp) -> Result<(), StartupError> {
/// app.actor(Raw.finalize_on_shutdown(|_raw, _req| Actions::stop()))
///     .await?;
/// # Ok(())
/// # }
/// ```
///
/// whereas [`SupervisorGroup`] rejects them at compile time because a group's
/// stable proxies stop members through `StopOnShutdown`:
///
/// ```compile_fail,E0277
/// use bombay::behavior::{Actions, BehaviorActed, Never};
/// use bombay::prelude::*;
/// use bombay::SupervisorGroup;
///
/// struct Raw;
///
/// #[bombay::actor]
/// impl Raw {
///     fn receive(&mut self, message: Never) -> BehaviorActed<Self> {
///         match message {}
///     }
/// }
///
/// let _group = SupervisorGroup::one_for_one()
///     .actor_factory(|| Raw.finalize_on_shutdown(|_raw, _req| Actions::stop()));
/// ```
///
/// A periodic member is restarted by the group's strategy and limit; its own
/// supervision setting is not used.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be a member of a supervisor group",
    label = "not a `#[bombay::actor]` or a periodic actor"
)]
pub trait GroupMember {
    /// The actor type this member is looked up by.
    type Actor: RegisteredActor;
}

pub(crate) trait StartMember: GroupMember + Send + 'static {
    /// The behavior one start of this member runs.
    type Member: Behavior<Protocol = ProtocolOf<Self::Actor>, Ph = Never, Birth = NoBirths>
        + Send
        + 'static;

    fn into_member(self) -> Self::Member;
}

impl<A> GroupMember for A
where
    A: MethodCalls + RegisteredActor<Behavior = StopOnShutdown<MethodActor<Self>>>,
    BehaviorOf<Self>: Behavior<Ph = Never, Birth = NoBirths>,
{
    type Actor = Self;
}

impl<A> StartMember for A
where
    A: MethodCalls + RegisteredActor<Behavior = StopOnShutdown<MethodActor<Self>>>,
    BehaviorOf<Self>: Behavior<Ph = Never, Birth = NoBirths>,
{
    type Member = BehaviorOf<Self>;

    fn into_member(self) -> BehaviorOf<Self> {
        self.into_behavior()
    }
}

impl<A, Tick> GroupMember for PeriodicActor<A, Tick>
where
    A: MethodCalls + RegisteredActor,
    Tick: TickAction<A>,
    PeriodicMember<A, Tick>: Behavior<Protocol = ProtocolOf<A>, Ph = Never, Birth = NoBirths>,
{
    type Actor = A;
}

impl<A, Tick> StartMember for PeriodicActor<A, Tick>
where
    A: MethodCalls + RegisteredActor,
    Tick: TickAction<A>,
    PeriodicMember<A, Tick>: Behavior<Protocol = ProtocolOf<A>, Ph = Never, Birth = NoBirths>,
{
    type Member = PeriodicMember<A, Tick>;

    fn into_member(self) -> PeriodicMember<A, Tick> {
        self.into_ticking_member()
    }
}

/// Names the member a recipe builds without naming the group it is built
/// for, so a group's roster is known before any recipe is checked against it.
pub trait RecipeOf: Send + 'static {
    type Member: GroupMember;
}

impl<Member: StartMember + Clone> RecipeOf for Declared<Member> {
    type Member = Member;
}

impl<Member, Factory> RecipeOf for FromFactory<Member, Factory>
where
    Member: StartMember,
    Factory: Send + 'static,
{
    type Member = Member;
}

impl<Member, Build, All> RecipeOf for FromGroup<Member, Build, All>
where
    Member: StartMember,
    Build: Send + 'static,
    All: 'static,
{
    type Member = Member;
}

impl<Member, Peer, Index, Build> RecipeOf for FromPeer<Member, Peer, Index, Build>
where
    Member: StartMember,
    Peer: 'static,
    Index: 'static,
    Build: Send + 'static,
{
    type Member = Member;
}

/// Builds one member for a group whose roster is `All`.
pub(crate) trait MemberRecipe<All: GroupRoster>: RecipeOf<Member: StartMember> {
    fn fresh(&self, group: &GroupContext<'_, All>) -> Self::Member;
}

impl<Member, All> MemberRecipe<All> for Declared<Member>
where
    Member: StartMember + Clone,
    All: GroupRoster,
{
    fn fresh(&self, _group: &GroupContext<'_, All>) -> Member {
        self.member.clone()
    }
}

impl<Member, Factory, All> MemberRecipe<All> for FromFactory<Member, Factory>
where
    Member: StartMember,
    Factory: Fn() -> Member + Send + 'static,
    All: GroupRoster,
{
    fn fresh(&self, _group: &GroupContext<'_, All>) -> Member {
        (self.factory)()
    }
}

impl<Member, Build, All> MemberRecipe<All> for FromGroup<Member, Build, All>
where
    Member: StartMember,
    Build: Fn(&GroupContext<'_, All>) -> Member + Send + 'static,
    All: GroupRoster,
{
    fn fresh(&self, group: &GroupContext<'_, All>) -> Member {
        (self.build)(group)
    }
}

impl<Member, Peer, Index, Build, All> MemberRecipe<All> for FromPeer<Member, Peer, Index, Build>
where
    Member: StartMember,
    Peer: RegisteredActor,
    Index: 'static,
    Build: Fn(ActorRef<Peer>) -> Member + Send + 'static,
    All: GroupRoster + HasPeer<Peer, Index>,
{
    fn fresh(&self, group: &GroupContext<'_, All>) -> Member {
        (self.build)(group.actor::<Peer, Index>())
    }
}

pub type ActorOf<Recipe> = <<Recipe as RecipeOf>::Member as GroupMember>::Actor;
type MemberOf<Recipe> = <<Recipe as RecipeOf>::Member as StartMember>::Member;

/// The roster a member list declares.
pub trait MemberList: Send + 'static {
    type Roster: GroupRoster;
}

impl<Recipe: RecipeOf> MemberList for FirstMember<Recipe> {
    type Roster = OnePeer<ActorOf<Recipe>>;
}

impl<Recipe, Earlier> MemberList for NextMember<Recipe, Earlier>
where
    Recipe: RecipeOf,
    Earlier: MemberList,
{
    type Roster = MorePeers<ActorOf<Recipe>, Earlier::Roster>;
}

/// The roster a member list declares.
pub type RosterOf<Members> = <Members as MemberList>::Roster;

/// Builds the behavior of any one role of a group whose roster is `All`.
///
/// Every role's worker has the same type: the member itself in a group of
/// one, and otherwise the sum of every member's behavior with exactly the
/// role's own branch live.
pub(crate) trait GroupRecipes<All: GroupRoster>: MemberList {
    type Composed: Behavior<
            Protocol = <Self::Roster as SharedProtocol>::Protocol,
            Ph = Never,
            Birth = NoBirths,
        > + Send
        + 'static;

    fn compose(&self, role: usize, group: &GroupContext<'_, All>) -> Self::Composed;
}

impl<Recipe, All> GroupRecipes<All> for FirstMember<Recipe>
where
    Recipe: MemberRecipe<All>,
    All: GroupRoster,
{
    type Composed = MemberOf<Recipe>;

    fn compose(&self, _role: usize, group: &GroupContext<'_, All>) -> Self::Composed {
        self.recipe.fresh(group).into_member()
    }
}

impl<Recipe, Earlier, All> GroupRecipes<All> for NextMember<Recipe, Earlier>
where
    Recipe: MemberRecipe<All>,
    Earlier: GroupRecipes<All>,
    All: GroupRoster,
    <Earlier::Composed as Behavior>::Protocol: behavior::Protocol<Addr = MailAddr>,
{
    type Composed = SumBehavior<MemberOf<Recipe>, Earlier::Composed>;

    fn compose(&self, role: usize, group: &GroupContext<'_, All>) -> Self::Composed {
        if role == <Earlier::Roster as SharedProtocol>::SIZE {
            SumBehavior::Left(self.recipe.fresh(group).into_member())
        } else {
            SumBehavior::Right(self.earlier.compose(role, group))
        }
    }
}
