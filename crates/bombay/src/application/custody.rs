//! The runtime resources and lifecycle custody of one application.

use core::future::{Future, poll_fn};
#[cfg(feature = "durable")]
use core::num::NonZeroUsize;
use core::pin::Pin;
#[cfg(feature = "durable")]
use core::sync::atomic::AtomicBool;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
#[cfg(feature = "durable")]
use std::sync::OnceLock;

use behavior::Protocol;
use behavior_actors::ShutdownRejection;
use communication::UserOccupancy;
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::task::JoinError;
use tokio::time::{Instant, timeout_at};

#[cfg(feature = "durable")]
use super::follower::{FollowerEndSlot, StopTurn, TaskStop};
use super::inspect::{
    ActorNodeKind, ActorNodeSnapshot, ActorNodeStatus, ApplicationStopState, EntityFamilyKind,
    EntityFamilySnapshot, GroupMemberSnapshot, MailboxSnapshot, SupervisionTreeSnapshot,
};
#[cfg(feature = "durable")]
use super::job_queue::JobQueueRefusal;
use super::lifecycle::ShutdownSignal;
#[cfg(feature = "durable")]
use super::projection::ProjectionRefusal;
#[cfg(feature = "durable")]
use super::projection_sink::HeldSinks;
#[cfg(feature = "durable")]
use super::registration::StartupRefusal;
use super::root::RootHost;
use super::shutdown_budget::ShutdownBudget;
#[cfg(feature = "durable")]
use super::state_table::StateTableRefusal;
use super::vital_signs::{DynamicVitalSigns, PoolVitalSigns, RosterVitalSigns, stopped_status};
use crate::address::MailAddr;
#[cfg(feature = "durable")]
use crate::durable::follow::DrainWindow;
#[cfg(feature = "durable")]
use crate::durable::job::JobQueueKeys;
#[cfg(feature = "durable")]
use crate::durable::mnesis_port::StreamScope;
#[cfg(feature = "durable")]
use crate::durable::projection::CheckpointId;
use crate::entity::{EntityHost, EntityMetricState};
use crate::launch::ReportedJoin;
use crate::local::endpoint::ActorRef as Endpoint;
use crate::observe::Observation;
#[cfg(feature = "durable")]
use crate::ports::identity::ProtocolName;
#[cfg(feature = "durable")]
use crate::terminal::RetiredFollower;
use crate::terminal::{
    AbandonedEntry, ActorNotificationReceipts, RetiredActor, RetiredFamily,
    RetirementNotificationError, RetirementPhase, ShutdownReport, UnreadMail,
};
use crate::termination::{
    ActorFailureAssessment, ActorRetirementReport, RetirementAssessment, Termination,
};
#[cfg(feature = "durable")]
use mnesis_store::StreamKey;

pub(crate) type ShutdownRequest = Arc<dyn Fn() -> Result<(), ShutdownRejection> + Send + Sync>;
/// Retires one family by the given instant.
pub(crate) type FamilyRetiring =
    Box<dyn FnOnce(Instant) -> Pin<Box<dyn Future<Output = RetiredFamily> + Send>> + Send + Sync>;
pub(super) type ActorJoin =
    Box<dyn FnOnce(JoinAfter) -> Pin<Box<dyn Future<Output = ReportedJoin> + Send>> + Send + Sync>;
/// Samples one mailbox of any message type; `None` once it stopped admitting.
pub(crate) type MailboxProbe = Arc<dyn Fn() -> Option<UserOccupancy> + Send + Sync>;

/// Sample `endpoint`'s mailbox without keeping its actor alive.
pub(crate) fn mailbox_probe<P>(endpoint: Endpoint<P>) -> MailboxProbe
where
    P: Protocol<Addr = MailAddr, Msg: Send + 'static> + 'static,
{
    Arc::new(move || endpoint.occupancy())
}

/// One member of a supervisor group as its supervisor's node reports it.
pub(crate) struct MemberNode {
    pub(crate) name: &'static str,
    pub(crate) address: MailAddr,
    pub(crate) mailbox: MailboxProbe,
}

/// How one started root is reported and where its counters are read.
pub(crate) enum NodeVitalSigns {
    /// A root that publishes no counters.
    Plain(ActorNodeKind),
    /// A fixed supervisor: one supervised actor, or a group with `members`.
    Roster {
        kind: ActorNodeKind,
        signs: Arc<RosterVitalSigns>,
        members: Vec<MemberNode>,
    },
    /// A worker pool or keyed pool.
    Pool {
        kind: ActorNodeKind,
        signs: Arc<PoolVitalSigns>,
    },
    /// A dynamic supervisor.
    Dynamic {
        kind: ActorNodeKind,
        signs: Arc<DynamicVitalSigns>,
    },
}

/// One entity family as the application reports it.
pub(crate) struct FamilyNode {
    pub(crate) name: &'static str,
    pub(crate) kind: EntityFamilyKind,
    pub(crate) metrics: Arc<EntityMetricState>,
}

/// One hosted family: how it is reported and how it retires.
struct HostedFamily {
    node: FamilyNode,
    retire: FamilyRetiring,
}

/// How the actor being joined was asked to stop.
pub(crate) enum JoinAfter {
    /// Its shutdown request was submitted or found it already stopping.
    ShutdownRequest,
    /// Its shutdown request unwound, which proves no submission; the join
    /// requests owner cancellation so it cannot wait forever.
    Unwound,
}

/// One started registration's lifecycle custody.
pub(crate) struct RunningActor {
    pub(crate) actor: &'static str,
    pub(crate) address: MailAddr,
    pub(crate) request_shutdown: ShutdownRequest,
    pub(crate) termination: Observation<Termination<MailAddr>>,
    pub(crate) retirement: Observation<ActorRetirementReport>,
    pub(crate) join: ActorJoin,
    pub(crate) mailbox: MailboxProbe,
    pub(crate) node: NodeVitalSigns,
}

impl RunningActor {
    /// Report this root as `node` instead of as a single actor.
    pub(crate) fn reported_as(mut self, node: NodeVitalSigns) -> Self {
        self.node = node;
        self
    }

    fn snapshot(&self) -> ActorNodeSnapshot {
        let status = self
            .termination
            .try_get()
            .map_or(ActorNodeStatus::Running, |outcome| stopped_status(&outcome));
        let mut node = ActorNodeSnapshot {
            name: self.actor.to_owned(),
            address: self.address,
            kind: ActorNodeKind::Singleton,
            status,
            mailbox: (self.mailbox)().map(MailboxSnapshot::from),
            restarts: 0,
            failures: 0,
            unavailable_rejections: 0,
            active_children: 0,
            pool_rejected: 0,
            pool_returned: 0,
            members: Vec::new(),
        };
        match &self.node {
            NodeVitalSigns::Plain(kind) => node.kind = kind.clone(),
            NodeVitalSigns::Roster {
                kind,
                signs,
                members,
            } => {
                node.kind = kind.clone();
                node.members = members
                    .iter()
                    .zip(signs.roles())
                    .enumerate()
                    .map(|(role_index, (member, role))| GroupMemberSnapshot {
                        role_index,
                        name: member.name.to_owned(),
                        address: member.address,
                        // A supervisor that stopped publishes nothing more:
                        // the members it left running stopped with it.
                        status: match role.status.read() {
                            ActorNodeStatus::Running => status,
                            published => published,
                        },
                        restarts: role.restarts.read(),
                        failures: role.failures.read(),
                        unavailable_rejections: role.unavailable_rejections.read(),
                        proxy_mailbox: (member.mailbox)().map(MailboxSnapshot::from),
                    })
                    .collect();
                // Each event counts for the supervisor before it counts for
                // its role, and the roles are read first: the supervisor's
                // counts are never behind the members' in one snapshot.
                node.restarts = signs.restarts.read();
                node.failures = signs.failures.read();
                node.unavailable_rejections = signs.unavailable_rejections.read();
                if !matches!(status, ActorNodeStatus::Running) {
                    let terminal = signs.terminal_status.read();
                    if !matches!(terminal, ActorNodeStatus::Running) {
                        node.status = terminal;
                    }
                }
            }
            NodeVitalSigns::Pool { kind, signs } => {
                node.kind = kind.clone();
                node.restarts = signs.restarts.read();
                node.failures = signs.retired_roles.read();
                node.pool_rejected = signs.rejected.read();
                node.pool_returned = signs.returned.read();
            }
            NodeVitalSigns::Dynamic { kind, signs } => {
                node.kind = kind.clone();
                node.restarts = signs.restarts.read();
                node.failures = signs.failures.read();
                node.active_children = signs.active_children.read();
            }
        }
        node
    }
}

/// One log follower and the slot its custodian names its end in.
#[cfg(feature = "durable")]
pub(super) struct RunningFollower {
    pub(super) custodian: RunningActor,
    pub(super) stop: TaskStop,
    pub(super) stop_turn: StopTurn,
    pub(super) end: FollowerEndSlot,
}

/// One state table's request custodian.
#[cfg(feature = "durable")]
pub(super) struct RunningTable {
    pub(super) custodian: RunningActor,
    pub(super) stop: TaskStop,
    /// How many started store calls the custodian left unfinished at the
    /// deadline. Written before it stops and read after it was joined.
    pub(super) unfinished: Arc<OnceLock<NonZeroUsize>>,
}

/// The custodian that withdraws a faulted node from the mesh.
#[cfg(all(feature = "durable", feature = "remote"))]
pub(super) struct RunningWithdrawal {
    pub(super) custodian: RunningActor,
    pub(super) stop: TaskStop,
}

/// One durable table claimed exclusively by a state table or table projector.
#[cfg(feature = "durable")]
pub(crate) struct ClaimedTable {
    pub(crate) owner: &'static str,
    pub(crate) key: StreamKey,
}

/// What one durable registration holds exclusively in the application's store.
#[cfg(feature = "durable")]
pub(crate) enum StoreClaim {
    /// The stream key space a hosted aggregate writes.
    Streams {
        aggregate: &'static str,
        scope: StreamScope,
    },
    /// The checkpoint a hosted projection or sink replaces.
    Checkpoint {
        projection: &'static str,
        name: ProtocolName,
        checkpoint: CheckpointId,
    },
    /// An operational state table written directly through `StateTable<T>`.
    StateTable {
        schema: &'static str,
        key: StreamKey,
    },
    /// The table and the intake checkpoint of a job queue.
    JobQueue {
        queue: &'static str,
        keys: JobQueueKeys,
    },
    /// One checkpoint plus every state table owned exclusively by a `TableProjector`.
    TableProjection {
        projection: &'static str,
        name: ProtocolName,
        checkpoint: CheckpointId,
        tables: Vec<ClaimedTable>,
    },
}

#[cfg(feature = "durable")]
impl StoreClaim {
    fn checkpoint_entry(&self) -> Option<(&'static str, &ProtocolName, &CheckpointId)> {
        match self {
            Self::Checkpoint {
                projection,
                name,
                checkpoint,
            }
            | Self::TableProjection {
                projection,
                name,
                checkpoint,
                ..
            } => Some((projection, name, checkpoint)),
            // An intake's checkpoint key has a prefix of its own, so only the same
            // queue can hold it.
            Self::Streams { .. } | Self::StateTable { .. } | Self::JobQueue { .. } => None,
        }
    }

    fn visit_tables(
        &self,
        mut visit: impl FnMut(&'static str, &StreamKey) -> Result<(), StartupRefusal>,
    ) -> Result<(), StartupRefusal> {
        match self {
            Self::StateTable { schema, key } => visit(schema, key),
            Self::JobQueue { queue, keys } => visit(queue, &keys.table),
            Self::TableProjection { tables, .. } => {
                for claimed in tables {
                    visit(claimed.owner, &claimed.key)?;
                }
                Ok(())
            }
            Self::Streams { .. } | Self::Checkpoint { .. } => Ok(()),
        }
    }

    fn validate_internal(&self) -> Result<(), StartupRefusal> {
        if let Self::TableProjection { tables, .. } = self {
            for (idx, first) in tables.iter().enumerate() {
                for second in &tables[idx + 1..] {
                    if first.key == second.key {
                        return Err(StartupRefusal::StateTable(
                            StateTableRefusal::DuplicateTable {
                                first: first.owner,
                                second: second.owner,
                            },
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// Refuse `later` when it claims what this earlier registration holds.
    pub(crate) fn admit(&self, later: &Self) -> Result<(), StartupRefusal> {
        if let (
            Self::Streams {
                aggregate: first,
                scope: held,
            },
            Self::Streams {
                aggregate: second,
                scope,
            },
        ) = (self, later)
            && held == scope
        {
            return Err(StartupRefusal::SharedStreamSpace { first, second });
        }
        if let (Some((_first_proj, _first_name, held)), Some((projection, name, checkpoint))) =
            (self.checkpoint_entry(), later.checkpoint_entry())
            && held == checkpoint
        {
            return Err(StartupRefusal::Projection(
                ProjectionRefusal::DuplicateCheckpoint {
                    projection,
                    name: name.clone(),
                },
            ));
        }
        if let (Self::JobQueue { queue: first, keys }, Self::JobQueue { queue, keys: next }) =
            (self, later)
            && keys.name == next.name
        {
            return Err(StartupRefusal::JobQueue {
                queue,
                refusal: JobQueueRefusal::DuplicateQueue {
                    name: next.name.clone(),
                    first,
                },
            });
        }
        self.visit_tables(|first_owner, held_key| {
            later.visit_tables(|second_owner, next_key| {
                if held_key == next_key {
                    return Err(self.shared_table(later, first_owner, second_owner));
                }
                Ok(())
            })
        })
    }

    /// The refusal of `later`, one of whose tables this registration holds.
    const fn shared_table(
        &self,
        later: &Self,
        first: &'static str,
        second: &'static str,
    ) -> StartupRefusal {
        let (queue, owner) = match (self, later) {
            (_, Self::JobQueue { queue, .. }) => (*queue, first),
            (Self::JobQueue { queue, .. }, _) => (*queue, second),
            _ => {
                return StartupRefusal::StateTable(StateTableRefusal::DuplicateTable {
                    first,
                    second,
                });
            }
        };
        StartupRefusal::JobQueue {
            queue,
            refusal: JobQueueRefusal::TableClaimed { owner },
        }
    }
}

/// The runtime resources and lifecycle custody of one application, whatever
/// it registered.
pub(crate) struct Custody {
    host: RootHost,
    /// What every hosted entity or aggregate family runs on.
    entities: EntityHost,
    /// Every started root in start order; retirement walks it backwards.
    actors: Vec<RunningActor>,
    /// Every log follower. They produce work for the families, so they retire
    /// after the actors and before the families.
    #[cfg(feature = "durable")]
    internal_pre_family: Vec<RunningFollower>,
    /// The followers among them that wait for the mesh routes.
    #[cfg(feature = "durable")]
    held_sinks: HeldSinks,
    /// When the followers must have finished what they started; `None` until
    /// retirement begins.
    #[cfg(feature = "durable")]
    drain_deadline: watch::Sender<Option<Instant>>,
    /// Every state table's request custodian. A draining family still writes
    /// its tables, so they retire after the families.
    #[cfg(feature = "durable")]
    internal_post_family: Vec<RunningTable>,
    /// When the state tables must have answered every request; `None` until
    /// retirement begins.
    #[cfg(feature = "durable")]
    tables_deadline: watch::Sender<Option<Instant>>,
    /// The mesh fault-withdrawal custodian. It outlives the tables, so a fault
    /// while they drain still withdraws the node.
    #[cfg(all(feature = "durable", feature = "remote"))]
    mesh_withdraw: Option<RunningWithdrawal>,
    /// How long the retirement of all of these may take.
    budget: ShutdownBudget,
    /// Every hosted entity or aggregate family in start order; retires after every actor.
    families: Vec<HostedFamily>,
    /// Exclusive store claims across eager and deferred registrations.
    #[cfg(feature = "durable")]
    store_claims: Vec<StoreClaim>,
    /// Latched when a hosted store escalates under `StoreFaultEscalation::FailClosedShutdown` (`B5`).
    #[cfg(feature = "durable")]
    pub(super) store_faulted: Arc<AtomicBool>,
    /// Optional mesh discovery withdrawal trigger for `FailClosedShutdown` (`B5`).
    #[cfg(feature = "durable")]
    pub(super) mesh_withdraw_tx: Option<tokio::sync::mpsc::Sender<()>>,
    /// Latched once any `StopHandle` requests the stop.
    pub(crate) stop: watch::Sender<bool>,
    /// The termination of every tracked actor, for signals taken before it started.
    terminations: watch::Sender<Vec<Observation<Termination<MailAddr>>>>,
}

impl Custody {
    /// Custody of an application that has started nothing yet.
    pub(super) fn new(host: RootHost, entities: EntityHost, budget: ShutdownBudget) -> Self {
        let (stop, _unobserved) = watch::channel(false);
        let (terminations, _unobserved) = watch::channel(Vec::new());
        Self {
            host,
            entities,
            actors: Vec::new(),
            #[cfg(feature = "durable")]
            internal_pre_family: Vec::new(),
            #[cfg(feature = "durable")]
            held_sinks: HeldSinks::new(),
            #[cfg(feature = "durable")]
            drain_deadline: watch::channel(None).0,
            #[cfg(feature = "durable")]
            internal_post_family: Vec::new(),
            #[cfg(feature = "durable")]
            tables_deadline: watch::channel(None).0,
            #[cfg(all(feature = "durable", feature = "remote"))]
            mesh_withdraw: None,
            budget,
            families: Vec::new(),
            #[cfg(feature = "durable")]
            store_claims: Vec::new(),
            #[cfg(feature = "durable")]
            store_faulted: Arc::new(AtomicBool::new(false)),
            #[cfg(feature = "durable")]
            mesh_withdraw_tx: None,
            stop,
            terminations,
        }
    }

    /// The type name of every started root, in start order.
    pub(super) fn actor_names(&self) -> impl Iterator<Item = &'static str> {
        self.actors.iter().map(|running| running.actor)
    }

    /// The first started root, in start order, that has terminated.
    pub(super) fn first_terminated(&self) -> Option<&'static str> {
        self.actors
            .iter()
            .find(|running| running.termination.try_get().is_some())
            .map(|running| running.actor)
    }

    pub(crate) fn shutdown_signal(&self) -> ShutdownSignal {
        ShutdownSignal::observing(&self.stop, &self.terminations)
    }

    pub(crate) const fn host(&self) -> &RootHost {
        &self.host
    }

    pub(crate) const fn entities(&self) -> &EntityHost {
        &self.entities
    }

    /// Own one started root's lifecycle.
    pub(crate) fn track(&mut self, actor: RunningActor) {
        self.terminations
            .send_modify(|terminations| terminations.push(actor.termination.clone()));
        self.actors.push(actor);
    }

    /// Name the members of the supervisor group whose root is at `group`,
    /// once each member's stable proxy is known.
    pub(crate) fn describe_members(&mut self, group: MailAddr, described: Vec<MemberNode>) {
        if let Some(NodeVitalSigns::Roster { members, .. }) = self
            .actors
            .iter_mut()
            .find(|running| running.address == group)
            .map(|running| &mut running.node)
        {
            *members = described;
        }
    }

    /// Own one log follower, which retires before the families.
    #[cfg(feature = "durable")]
    pub(super) fn track_follower(&mut self, follower: RunningFollower) {
        self.internal_pre_family.push(follower);
    }

    #[cfg(feature = "durable")]
    pub(super) const fn held_sinks(&mut self) -> &mut HeldSinks {
        &mut self.held_sinks
    }

    /// Let the sinks that waited for the mesh routes catch up, unless the
    /// application is asked to stop meanwhile.
    #[cfg(feature = "durable")]
    pub(super) async fn release_held_sinks(&mut self) -> Result<(), StartupRefusal> {
        let stopped = self.shutdown_signal();
        tokio::select! {
            released = self.held_sinks.release() => released,
            () = stopped.resolved() => Err(StartupRefusal::Stopped { actor: "App" }),
        }
    }

    /// How long a follower may finish what it started once it is stopped.
    #[cfg(feature = "durable")]
    pub(super) fn drain_window(&self) -> DrainWindow {
        DrainWindow::new(self.drain_deadline.subscribe())
    }

    /// Own one state table's custodian, which retires after the families.
    #[cfg(feature = "durable")]
    pub(super) fn track_table(&mut self, table: RunningTable) {
        self.internal_post_family.push(table);
    }

    /// Observe the instant every state table must have answered by.
    #[cfg(feature = "durable")]
    pub(super) fn tables_deadline(&self) -> watch::Receiver<Option<Instant>> {
        self.tables_deadline.subscribe()
    }

    /// Own the mesh fault-withdrawal custodian and its trigger. The
    /// application starts it at most once.
    #[cfg(all(feature = "durable", feature = "remote"))]
    pub(super) fn track_mesh_withdraw(&mut self, withdrawal: RunningWithdrawal) {
        self.mesh_withdraw = Some(withdrawal);
    }

    #[cfg(feature = "durable")]
    pub(crate) fn attach_store_fault_monitor(
        &self,
        monitor: &crate::durable::fault_escalation::StoreFaultMonitor,
    ) {
        monitor.attach_app_custody(
            &self.stop,
            &self.store_faulted,
            self.mesh_withdraw_tx.as_ref(),
        );
    }

    /// Own one hosted entity or aggregate family's retirement and report it
    /// as `node`.
    pub(crate) fn retire_family(&mut self, node: FamilyNode, retire: FamilyRetiring) {
        self.families.push(HostedFamily { node, retire });
    }

    /// A point-in-time view of every started root and hosted family.
    pub(super) fn inspect(&self) -> SupervisionTreeSnapshot {
        let stop_state = if *self.stop.borrow() {
            ApplicationStopState::StopRequested
        } else {
            ApplicationStopState::Active
        };
        SupervisionTreeSnapshot {
            stop_state,
            nodes: self.actors.iter().map(RunningActor::snapshot).collect(),
            families: self
                .families
                .iter()
                .map(|HostedFamily { node, .. }| {
                    let metrics = node.metrics.snapshot();
                    EntityFamilySnapshot {
                        name: node.name.to_owned(),
                        kind: node.kind,
                        active_residents: metrics.residents,
                        activations: metrics.activations,
                        hydration_failures: metrics.hydration_failures,
                        launch_failures: metrics.launch_failures,
                        capacity_refusals: metrics.capacity_refusals,
                        evicted_idle: metrics.evicted_idle,
                        forced_retirements: metrics.forced_retirements,
                        peak_hydrations: metrics.peak_hydrations,
                    }
                })
                .collect(),
        }
    }

    #[cfg(feature = "durable")]
    pub(crate) fn claim_store(&mut self, claim: StoreClaim) -> Result<(), StartupRefusal> {
        claim.validate_internal()?;
        for held in &self.store_claims {
            held.admit(&claim)?;
        }
        self.store_claims.push(claim);
        Ok(())
    }

    /// The runtime this application was started on.
    pub(super) fn runtime(&self) -> Handle {
        self.entities.executor.clone()
    }

    /// Retire everything in phases, each in reverse start order, within the
    /// shutdown budget. Any thread may poll it.
    pub(super) async fn retire(self) -> Retired {
        on_runtime(self.runtime(), self.retire_in_phases()).await
    }

    async fn retire_in_phases(self) -> Retired {
        let deadlines = self.budget.deadlines(Instant::now());
        let mut pass = RetirementPass::default();
        let mut rows = Vec::with_capacity(self.actors.len());
        for running in self.actors.into_iter().rev() {
            rows.extend(
                pass.retire_by(deadlines.before_reserve, RetirementPhase::Actors, running)
                    .await,
            );
        }
        rows.reverse();
        let report = ShutdownReport::new(rows);
        #[cfg(feature = "durable")]
        let report = {
            self.drain_deadline.send_replace(Some(deadlines.drain));
            let followers = pass
                .retire_followers(deadlines.before_reserve, self.internal_pre_family)
                .await;
            report.with_followers(followers)
        };
        let mut families = Vec::with_capacity(self.families.len());
        for HostedFamily { node, retire } in self.families.into_iter().rev() {
            let family = retire(deadlines.total).await;
            if let Some(aborted) = family.abandoned_tasks() {
                pass.abandoned.push(AbandonedEntry::new(
                    node.name,
                    RetirementPhase::Families,
                    aborted,
                ));
            }
            families.push(family);
        }
        families.reverse();
        let report = report.with_families(families);
        #[cfg(feature = "durable")]
        {
            // The custodians own the replies of their started requests, so each
            // is told the instant instead of being dropped at it.
            self.tables_deadline.send_replace(Some(deadlines.total));
            for RunningTable {
                custodian,
                stop: _until_joined,
                unfinished,
            } in self.internal_post_family.into_iter().rev()
            {
                let label = custodian.actor;
                pass.retire_internal(custodian).await;
                if let Some(unfinished) = unfinished.get() {
                    pass.abandoned.push(AbandonedEntry::new(
                        label,
                        RetirementPhase::StateTables,
                        unfinished.get(),
                    ));
                }
            }
        }
        #[cfg(all(feature = "durable", feature = "remote"))]
        if let Some(RunningWithdrawal {
            custodian,
            stop: _until_joined,
        }) = self.mesh_withdraw
        {
            let _joined_or_abandoned = pass
                .retire_internal_by(deadlines.total, RetirementPhase::MeshWithdrawal, custodian)
                .await;
        }
        #[cfg(feature = "durable")]
        if self
            .store_faulted
            .load(core::sync::atomic::Ordering::Acquire)
        {
            pass.fail_internally(ActorFailureAssessment::FailuresFound);
        }
        let RetirementPass {
            unjoined,
            internal_failures,
            abandoned,
        } = pass;
        Retired {
            report: report
                .with_internal_failures(internal_failures)
                .with_abandoned(abandoned),
            unjoined,
            internal_failures,
        }
    }
}

/// Poll `work` inside `runtime`, whose timers and I/O it needs, whatever
/// thread polls the returned future.
pub(super) fn on_runtime<Work: Future>(
    runtime: Handle,
    work: Work,
) -> impl Future<Output = Work::Output> {
    // Boxed because every shutdown future embeds this one, and a retirement is large.
    let mut work = Box::pin(work);
    poll_fn(move |context| {
        let _entered = runtime.enter();
        work.as_mut().poll(context)
    })
}

/// What one retirement pass found beside the joined rows.
struct RetirementPass {
    unjoined: Option<Unjoined>,
    internal_failures: ActorFailureAssessment,
    abandoned: Vec<AbandonedEntry>,
}

impl Default for RetirementPass {
    fn default() -> Self {
        Self {
            unjoined: None,
            internal_failures: ActorFailureAssessment::NoFailuresFound,
            abandoned: Vec::new(),
        }
    }
}

/// Whether an internal custodian was joined in time.
#[cfg(feature = "durable")]
enum InternalRetirement {
    Joined,
    Abandoned,
}

impl RetirementPass {
    /// Retire one actor, or stop waiting for it at `deadline`. An actor that is
    /// ready to retire still does after the instant has passed: the timeout
    /// polls the join before it looks at the clock.
    async fn retire_by(
        &mut self,
        deadline: Instant,
        phase: RetirementPhase,
        running: RunningActor,
    ) -> Option<RetiredActor> {
        let entry = AbandonedEntry::new(running.actor, phase, 0);
        match timeout_at(deadline, self.retire_one_actor(running)).await {
            Ok(retired) => Some(retired),
            Err(_elapsed) => {
                self.abandoned.push(entry);
                None
            }
        }
    }

    /// Retire the followers in reverse start order, and report those that joined in
    /// start order.
    #[cfg(feature = "durable")]
    async fn retire_followers(
        &mut self,
        deadline: Instant,
        running: Vec<RunningFollower>,
    ) -> Vec<RetiredFollower> {
        for follower in &running {
            if follower.stop_turn == StopTurn::Together {
                follower.stop.request();
            }
        }
        let mut followers = Vec::with_capacity(running.len());
        for RunningFollower {
            custodian,
            stop: _until_joined,
            stop_turn: _,
            end,
        } in running.into_iter().rev()
        {
            let label = custodian.actor;
            let retired = self
                .retire_internal_by(deadline, RetirementPhase::Followers, custodian)
                .await;
            if let InternalRetirement::Joined = retired {
                followers.push(RetiredFollower::new(label, end.get().copied()));
            }
        }
        followers.reverse();
        followers
    }

    #[cfg(feature = "durable")]
    async fn retire_internal_by(
        &mut self,
        deadline: Instant,
        phase: RetirementPhase,
        custodian: RunningActor,
    ) -> InternalRetirement {
        match self.retire_by(deadline, phase, custodian).await {
            Some(retired) => {
                self.fail_internally(retired.retirement().failures());
                InternalRetirement::Joined
            }
            None => InternalRetirement::Abandoned,
        }
    }

    /// Retire a custodian that bounds its own retirement.
    #[cfg(feature = "durable")]
    async fn retire_internal(&mut self, custodian: RunningActor) {
        let retired = self.retire_one_actor(custodian).await;
        self.fail_internally(retired.retirement().failures());
    }

    #[cfg(feature = "durable")]
    const fn fail_internally(&mut self, failures: ActorFailureAssessment) {
        self.internal_failures = self.internal_failures.combine(failures);
    }

    async fn retire_one_actor(&mut self, running: RunningActor) -> RetiredActor {
        // A registered mailbox waker can unwind the request; the actor is
        // still joined and every earlier actor still retires.
        let (request, after) = match catch_unwind(AssertUnwindSafe(|| (running.request_shutdown)()))
        {
            // Already stopping or stopped is the state this request asks for.
            Ok(
                Ok(())
                | Err(ShutdownRejection::AlreadyStopping | ShutdownRejection::AlreadyStopped),
            ) => (
                ActorFailureAssessment::NoFailuresFound,
                JoinAfter::ShutdownRequest,
            ),
            Err(_waker_panic) => (ActorFailureAssessment::FailuresFound, JoinAfter::Unwound),
        };
        let ReportedJoin {
            joined,
            notifications,
            unread,
        } = (running.join)(after).await;
        let published = running.retirement.try_get();
        let (disposal, join_error) = match joined {
            Ok(Ok(())) => (ActorFailureAssessment::NoFailuresFound, None),
            Ok(Err(actor_task)) => (ActorFailureAssessment::FailuresFound, Some(actor_task)),
            Err(error) if published.is_none() && self.unjoined.is_none() => {
                self.unjoined = Some(Unjoined {
                    actor: running.actor,
                    address: running.address,
                    error,
                });
                (ActorFailureAssessment::FailuresFound, None)
            }
            Err(error) => (ActorFailureAssessment::FailuresFound, Some(error)),
        };
        let retirement = published
            .unwrap_or_else(|| {
                ActorRetirementReport::new(
                    RetirementAssessment::NotEstablished,
                    ActorFailureAssessment::Incomplete,
                )
            })
            .with_failures(disposal.combine(request));
        let notifications = notifications.unwrap_or_else(|error| ActorNotificationReceipts {
            termination: Err(RetirementNotificationError::ReceiptClosed {
                error: error.clone(),
            }),
            retirement: Err(RetirementNotificationError::ReceiptClosed { error }),
        });
        RetiredActor::new(
            running.actor,
            running.address,
            retirement,
            notifications,
            unread.unwrap_or_else(|_lost| UnreadMail::lost()),
            join_error,
        )
    }
}

pub(super) struct Unjoined {
    pub(super) actor: &'static str,
    pub(super) address: MailAddr,
    pub(super) error: JoinError,
}

/// Every started actor's joined evidence after one retirement pass.
pub(crate) struct Retired {
    pub(super) report: ShutdownReport,
    pub(super) unjoined: Option<Unjoined>,
    pub(super) internal_failures: ActorFailureAssessment,
}

impl Retired {
    /// Nothing started, so nothing retired.
    pub(crate) fn empty() -> Self {
        Self {
            report: ShutdownReport::new(Vec::new()),
            unjoined: None,
            internal_failures: ActorFailureAssessment::NoFailuresFound,
        }
    }

    /// The report with every join failure on its actor's row.
    pub(crate) fn into_report(self) -> ShutdownReport {
        let Self {
            mut report,
            unjoined,
            internal_failures: _,
        } = self;
        if let Some(Unjoined { address, error, .. }) = unjoined {
            report.restore_join_error(address, error);
        }
        report
    }
}
