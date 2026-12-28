//! Starting one supervisor group and looking its members up.

use core::any::TypeId;
use core::future::Future;
use core::marker::PhantomData;
use std::sync::Arc;

use behavior::{Behavior, BirthMode, Here, Never, Protocol};
use behavior_actors::StopOnShutdown;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::proxy::StableProxy;
use behavior_actors::supervisor::roster::{
    self, EstablishedRoster, FailureReaction, InitialSource, Recovery, RecoveryPolicy,
};
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, RestartRelease, StartupLimit, WorkerSource, WorkerSubmission,
};

use super::roster::{
    AbsentPeer, GroupProtocol, PeerProxies, SelectMember, SharedProtocol, StartPeers, every_proxy,
};
use super::{GroupContext, GroupRecipes, MemberList, RosterOf, SupervisorGroup};
use crate::address::{ApplicationAddresses, MailAddr};
use crate::application::actor::RegisteredActor;
use crate::application::custody::NodeVitalSigns;
use crate::application::identity::{AppIdentity, ApplicationIdentity};
use crate::application::inspect::ActorNodeKind;
use crate::application::registration::{
    Registration, RegistrationSlot, SelectActor, Standalone, StartEntry, StartRegistrations,
    Started, StartupRefusal,
};
use crate::application::root::{LaunchOn, Outermost, ShutdownLane, start_root_with_host};
use crate::application::supervision::{
    RecordedRoster, RosterCommand, SettledSupervisor, track_roster, unrouted_lifecycle,
};
use crate::application::vital_signs::RosterVitalSigns;
use crate::application::{Custody, actor_name};
use crate::launch::keep_unread;
use crate::topology::AppSpaces;
use crate::worker_preparation::{PrepareInContext, WorkerPreparationStart};

/// [`Registration`] kind of a [`SupervisorGroup`].
pub enum SupervisorGroupRegistration {}

/// The position of a [`SupervisorGroup`] member in an application's
/// registrations: inside the group registered at this slot, at
/// `MemberIndex` among its members.
///
/// The compiler infers it; write `app.actor::<A, _>()`.
pub struct InGroup<MemberIndex> {
    member: PhantomData<fn() -> MemberIndex>,
}

/// What every role of a group runs: its composed behavior, stopped by the
/// shutdown its stable proxy forwards.
type GroupWorker<Members, All> = StopOnShutdown<<Members as GroupRecipes<All>>::Composed>;
type GroupSupervisor<Members, All> =
    RecordedRoster<GroupWorker<Members, All>, GroupSource<Members, All>>;

/// Builds each role's worker from the group's recipes and its established
/// stable proxies, on the first start and on every restart.
pub(crate) struct GroupSource<Members, All> {
    members: Members,
    allocations: ApplicationAddresses,
    roster: PhantomData<fn() -> All>,
}

impl<Members, All> GroupSource<Members, All>
where
    Members: GroupRecipes<All>,
    All: SharedProtocol,
{
    /// Build `role`'s worker with references to every member's stable
    /// proxy, or refuse it when a member no longer has one.
    fn worker(
        &self,
        role: usize,
        roster: &EstablishedRoster<usize, GroupProtocol<All>>,
    ) -> Result<WorkerSubmission<GroupWorker<Members, All>, ImmediateStartup>, AbsentPeer> {
        let proxies = every_proxy::<All>(roster)?;
        let peers = PeerProxies::of(&proxies, &self.allocations).ok_or(AbsentPeer { role })?;
        let group = GroupContext { peers };
        Ok(WorkerSubmission::immediate(StopOnShutdown::new(
            self.members.compose(role, &group),
        )))
    }
}

impl<Members, All> WorkerSource<usize, GroupWorker<Members, All>, ImmediateStartup>
    for GroupSource<Members, All>
where
    Members: GroupRecipes<All>,
    All: SharedProtocol,
{
    type WorkerRejection = AbsentPeer;
    type SourceRejection = Never;
}

impl<Members, All>
    PrepareInContext<
        usize,
        GroupWorker<Members, All>,
        ImmediateStartup,
        EstablishedRoster<usize, GroupProtocol<All>>,
    > for GroupSource<Members, All>
where
    Members: GroupRecipes<All>,
    All: SharedProtocol,
    GroupWorker<Members, All>: Behavior + Send,
{
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Build the member only when the preparation future is polled."
    )]
    async fn prepare_first_in(
        &mut self,
        role: &usize,
        proxies: &EstablishedRoster<usize, GroupProtocol<All>>,
    ) -> WorkerPreparationStart<GroupWorker<Members, All>, ImmediateStartup, AbsentPeer, Never>
    {
        match self.worker(*role, proxies) {
            Ok(worker) => WorkerPreparationStart::Submitted(worker),
            Err(absent) => WorkerPreparationStart::WorkerRejected(absent),
        }
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Build the member only when the preparation future is polled."
    )]
    async fn prepare_next_in(
        &mut self,
        role: &usize,
        proxies: &EstablishedRoster<usize, GroupProtocol<All>>,
    ) -> Result<WorkerSubmission<GroupWorker<Members, All>, ImmediateStartup>, AbsentPeer> {
        self.worker(*role, proxies)
    }
}

impl<Members> RegistrationSlot for SupervisorGroup<Members>
where
    Members: MemberList,
    RosterOf<Members>: StartPeers<RosterOf<Members>, Here>,
{
    type Key = RosterOf<Members>;
    type Started = <RosterOf<Members> as StartPeers<RosterOf<Members>, Here>>::Started;
    type Start = Standalone;

    fn holds(actor: TypeId) -> bool {
        <RosterOf<Members> as SharedProtocol>::holds(actor)
    }

    fn repeated(earlier: fn(TypeId) -> bool) -> Option<&'static str> {
        <RosterOf<Members> as SharedProtocol>::repeated(earlier)
    }
}

impl<Members, Identity> StartEntry<Identity> for SupervisorGroup<Members>
where
    Members: GroupRecipes<RosterOf<Members>>,
    RosterOf<Members>: StartPeers<RosterOf<Members>, Here>,
    Identity: AppIdentity,
    GroupWorker<Members, RosterOf<Members>>:
        Behavior<Protocol = GroupProtocol<RosterOf<Members>>> + Send,
    StableProxy<GroupWorker<Members, RosterOf<Members>>, ImmediateStartup>: Behavior<
            Protocol = GroupProtocol<RosterOf<Members>>,
            Event: Send,
            Sends: Send,
            Error: Send,
            Ph: Send,
            Birth: BirthMode<Child: Send>,
        >,
    GroupSupervisor<Members, RosterOf<Members>>: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
    <GroupSupervisor<Members, RosterOf<Members>> as Behavior>::Protocol:
        Protocol<Addr = MailAddr, Msg = RosterCommand<GroupProtocol<RosterOf<Members>>>>,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        let size = <RosterOf<Members> as SharedProtocol>::SIZE;
        self.restarts
            .budgets(self.strategy, size, actor_name::<RosterOf<Members>>())
            .map(|_countable| ())
    }

    fn start<'a>(
        self,
        custody: &'a mut Custody,
        _identity: &'a Identity::Running,
    ) -> impl Future<Output = Result<Self::Started, StartupRefusal>> + Send + 'a {
        start_group(self, custody)
    }
}

/// Start the group's supervisor, hold until every member has a ready worker,
/// and return each member's client.
async fn start_group<Members>(
    group: SupervisorGroup<Members>,
    custody: &mut Custody,
) -> Result<<RosterOf<Members> as StartPeers<RosterOf<Members>, Here>>::Started, StartupRefusal>
where
    Members: GroupRecipes<RosterOf<Members>>,
    RosterOf<Members>: StartPeers<RosterOf<Members>, Here>,
    GroupWorker<Members, RosterOf<Members>>:
        Behavior<Protocol = GroupProtocol<RosterOf<Members>>> + Send,
    StableProxy<GroupWorker<Members, RosterOf<Members>>, ImmediateStartup>: Behavior<
            Protocol = GroupProtocol<RosterOf<Members>>,
            Event: Send,
            Sends: Send,
            Error: Send,
            Ph: Send,
            Birth: BirthMode<Child: Send>,
        >,
    GroupSupervisor<Members, RosterOf<Members>>: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
    <GroupSupervisor<Members, RosterOf<Members>> as Behavior>::Protocol:
        Protocol<Addr = MailAddr, Msg = RosterCommand<GroupProtocol<RosterOf<Members>>>>,
{
    let actor = actor_name::<RosterOf<Members>>();
    let size = <RosterOf<Members> as SharedProtocol>::SIZE;
    let SupervisorGroup {
        strategy,
        restarts,
        members,
    } = group;
    let budgets = restarts.budgets(strategy, size, actor)?;
    let allocations = custody.host().allocations.clone();
    let source = GroupSource::<Members, RosterOf<Members>> {
        members,
        allocations: allocations.clone(),
        roster: PhantomData,
    };
    let roles =
        OrderedRoles::new(0, 1..size).map_err(|_repeated| StartupRefusal::Duplicate { actor })?;
    let signs = RosterVitalSigns::of(size);
    let supervisor: GroupSupervisor<Members, RosterOf<Members>> =
        StopOnShutdown::new(SettledSupervisor::new(
            roster::deferred(
                source,
                roles,
                roster::Config {
                    startup: StartupLimit::new(1)
                        .map_err(|_zero| StartupRefusal::NoWorkers { actor })?,
                    recovery: Recovery::permanent(
                        InitialSource,
                        RecoveryPolicy {
                            strategy,
                            limit: budgets.enforced.limit(),
                            delay: RestartRelease::immediate(),
                        },
                    ),
                    failure: FailureReaction::StopSupervisor,
                    shutdown: ActorDrainPolicy::WaitForActorGraph,
                    diagnostics: DiagnosticDisposition::terminate(),
                },
            )
            .publish_lifecycle(unrouted_lifecycle())
            .build_deferred(),
            Arc::clone(&signs),
        ));
    let host = Arc::clone(&custody.host().spaces);
    let kind = ActorNodeKind::SupervisorGroup {
        strategy,
        max_restarts: budgets.declared.maximum,
        window: budgets.declared.window,
    };
    // Members are described once every proxy is known, below.
    let node = NodeVitalSigns::Roster {
        kind,
        signs,
        members: Vec::new(),
    };
    // The supervisor launches from the heap: inline, every layer of the
    // launch would hold it once more in the application's start future.
    let root = Box::pin(start_root_with_host::<_, _, Outermost>(
        actor,
        supervisor,
        host,
        keep_unread,
        &custody.host().with_lanes(RosterOf::<Members>::LANES),
    ))
    .await
    .map_err(|refusal| refusal.of(actor))?;
    let mut started = track_roster(actor, root, node, custody)?;
    let mut proxies = Vec::with_capacity(size);
    for role in 0..size {
        let proxy = started
            .ready(role)
            .await
            .ok_or(StartupRefusal::Stopped { actor })?;
        proxies.push(proxy);
    }
    let peers = PeerProxies::<RosterOf<Members>>::of(&proxies, &allocations)
        .ok_or(StartupRefusal::Stopped { actor })?;
    let mut members = Vec::with_capacity(size);
    <RosterOf<Members> as StartPeers<RosterOf<Members>, Here>>::describe(&peers, &mut members);
    custody.describe_members(started.address, members);
    Ok(
        <RosterOf<Members> as StartPeers<RosterOf<Members>, Here>>::started(
            &peers,
            &started.termination,
        ),
    )
}

impl<Members, Store, Identity> Registration<Store, Identity, SupervisorGroupRegistration>
    for SupervisorGroup<Members>
where
    Self: StartEntry<Identity> + RegistrationSlot<Start = Standalone>,
    Identity: ApplicationIdentity,
{
    type Entry = Self;

    fn entry(self, _store: &Store) -> Self {
        self
    }
}

impl<A, MemberIndex, Slot, Older> SelectActor<A, InGroup<MemberIndex>> for (Slot, Older)
where
    A: RegisteredActor,
    Slot: RegistrationSlot,
    Slot::Started: SelectMember<A, MemberIndex>,
    Older: StartRegistrations,
{
    fn started(running: &Self::Running) -> &Started<A> {
        running.0.member()
    }
}
