//! A point-in-time view of everything one application runs.

use core::fmt;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::sync::Arc;

use arc_swap::ArcSwapOption;
use behavior_actors::supervisor::roster::Strategy;
use communication::UserOccupancy;
#[cfg(any(feature = "remote", feature = "durable"))]
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::custody::{FamilyNode, MailboxProbe, MemberNode, NodeVitalSigns};
#[cfg(feature = "durable")]
use super::follower::FollowerEndSlot;
use super::vital_signs::stopped_status;
use crate::address::MailAddr;
use crate::observe::Observation;
#[cfg(feature = "durable")]
use crate::terminal::FollowerEndKind;
use crate::termination::Termination;

#[cfg(any(feature = "remote", feature = "durable"))]
#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde hands a `serialize_with` function its field by reference"
)]
fn serialize_address<Format>(
    address: &MailAddr,
    serializer: Format,
) -> Result<Format::Ok, Format::Error>
where
    Format: Serializer,
{
    address.0.serialize(serializer)
}

#[cfg(any(feature = "remote", feature = "durable"))]
fn deserialize_address<'de, Format>(deserializer: Format) -> Result<MailAddr, Format::Error>
where
    Format: Deserializer<'de>,
{
    u64::deserialize(deserializer).map(MailAddr)
}

/// Whether the application was asked to stop.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    any(feature = "remote", feature = "durable"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum ApplicationStopState {
    /// No stop was requested.
    Active,
    /// A [`StopHandle`](crate::StopHandle) or a signal requested the stop.
    StopRequested,
}

/// Where one actor is in its life.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    any(feature = "remote", feature = "durable"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum ActorNodeStatus {
    /// It runs, or its supervisor is replacing its worker.
    Running,
    /// Its supervisor removed it from the group and keeps running.
    Retired,
    /// It stopped by its own designation or was collected.
    StoppedNormal,
    /// It failed, panicked, or stopped after exhausting its restart limit.
    StoppedFailed,
    /// Its owner cancelled it.
    StoppedCancelled,
}

/// One mailbox's occupancy.
///
/// `depth` is sampled while senders and the actor run, so it is an estimate
/// bounded by `capacity`. It counts messages admitted and not yet read,
/// including a send that reserved its place and has not finished writing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    any(feature = "remote", feature = "durable"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct MailboxSnapshot {
    /// Messages admitted and not yet read.
    pub depth: usize,
    /// Messages the mailbox holds before it refuses or makes senders wait.
    pub capacity: usize,
    /// Messages the actor took out of this mailbox since it was created,
    /// including those returned unread when it retired.
    pub messages_processed: u64,
}

impl From<UserOccupancy> for MailboxSnapshot {
    fn from(occupancy: UserOccupancy) -> Self {
        Self {
            depth: occupancy.depth(),
            capacity: occupancy.capacity(),
            messages_processed: occupancy.dequeued(),
        }
    }
}

/// One member of a [`SupervisorGroup`](crate::SupervisorGroup).
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(
    any(feature = "remote", feature = "durable"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct GroupMemberSnapshot {
    /// Declaration order within the group, from zero.
    pub role_index: usize,
    /// The member's actor type.
    pub name: String,
    /// The stable address its [`ActorRef`](crate::ActorRef) delivers to
    /// across restarts.
    #[cfg_attr(
        any(feature = "remote", feature = "durable"),
        serde(
            serialize_with = "serialize_address",
            deserialize_with = "deserialize_address"
        )
    )]
    pub address: MailAddr,
    /// The last status the group's supervisor published for it, or the
    /// supervisor's own status once the supervisor stopped.
    pub status: ActorNodeStatus,
    /// Replacement workers that became ready.
    pub restarts: u64,
    /// Workers that failed, including a failure that exhausted the group's
    /// restart limit.
    pub failures: u64,
    /// Messages that arrived while the member had no ready worker.
    pub unavailable_rejections: u64,
    /// The mailbox behind [`Self::address`], while it still admits.
    pub proxy_mailbox: Option<MailboxSnapshot>,
}

/// How one started root actor runs.
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(
    any(feature = "remote", feature = "durable"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum ActorNodeKind {
    /// One actor that is not restarted.
    Singleton,
    /// One actor restarted from its initial state.
    Supervised {
        /// Restarts allowed within `window`.
        max_restarts: u32,
        /// The sliding window `max_restarts` is counted in.
        window: Duration,
    },
    /// One supervised actor that also folds a periodic tick.
    Periodic {
        /// Time between ticks.
        interval: Duration,
        /// Restarts allowed within `window`.
        max_restarts: u32,
        /// The sliding window `max_restarts` is counted in.
        window: Duration,
    },
    /// One supervised actor fed by a mesh topic.
    TopicSubscriber {
        /// The subscribed topic.
        topic: String,
        /// Restarts allowed within `window`.
        max_restarts: u32,
        /// The sliding window `max_restarts` is counted in.
        window: Duration,
    },
    /// Several actors restarted together under one strategy.
    SupervisorGroup {
        /// Which members restart when one stops.
        strategy: Strategy,
        /// Recoveries allowed within `window` (`one_for_one` and `one_for_all`
        /// admit `max_restarts` recoveries; `rest_for_one` scales its
        /// replacement budget by group size, admitting at least `max_restarts`
        /// full-cascade recoveries).
        max_restarts: u32,
        /// The sliding window `max_restarts` is counted in.
        window: Duration,
    },
    /// Identical workers sharing one queue.
    Pool {
        /// Workers in the pool.
        workers: usize,
        /// Jobs the queue holds before it refuses or makes callers wait.
        backlog: usize,
    },
    /// Identical workers, each serving the keys routed to it.
    KeyedPool {
        /// Workers in the pool.
        workers: usize,
        /// Jobs each worker's queue holds.
        role_backlog: usize,
        /// Distinct keys the pool tracks at once.
        binding_capacity: usize,
    },
    /// Children started and stopped by key while the application runs.
    DynamicSupervisor,
    /// The actor that settles a pool's refused and returned calls.
    OutcomeSettler,
    /// The actor that admits or refuses the calls of a rate-limited one.
    RateLimiter,
    /// The actor that groups the calls of a batching pool.
    Batcher {
        /// The most calls one batch holds.
        max_items: usize,
        /// The most partitions it holds calls for at once.
        max_partitions: usize,
    },
    /// A behavior started with [`RunningApp::launch`](crate::RunningApp::launch).
    Launched,
    /// A single-flight circuit breaker started with
    /// [`OpenApp::circuit_breaker`](crate::OpenApp::circuit_breaker).
    CircuitBreaker {
        /// Consecutive failed attempts that open the circuit.
        threshold: u32,
        /// How long the circuit stays open before it admits one recovery probe.
        reset_after: Duration,
    },
}

/// One root actor the application started.
///
/// A registration starts one, except a pool, which also starts the
/// [`OutcomeSettler`](ActorNodeKind::OutcomeSettler) that settles its calls.
/// A rate limit adds a [`RateLimiter`](ActorNodeKind::RateLimiter), and
/// batching a [`Batcher`](ActorNodeKind::Batcher). A circuit breaker is one
/// [`CircuitBreaker`](ActorNodeKind::CircuitBreaker) root.
///
/// The counters a kind does not publish stay zero: supervisors and pools
/// count `restarts` and `failures`, only supervisors count
/// `unavailable_rejections`, only a dynamic supervisor counts
/// `active_children`, and only pools count `pool_rejected` and
/// `pool_returned`.
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(
    any(feature = "remote", feature = "durable"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ActorNodeSnapshot {
    /// The registered actor type, or the group's member types.
    pub name: String,
    /// The address of the registration's root actor.
    #[cfg_attr(
        any(feature = "remote", feature = "durable"),
        serde(
            serialize_with = "serialize_address",
            deserialize_with = "deserialize_address"
        )
    )]
    pub address: MailAddr,
    /// How the registration runs.
    pub kind: ActorNodeKind,
    /// Where the root actor is in its life.
    pub status: ActorNodeStatus,
    /// The root actor's mailbox, while it still admits.
    pub mailbox: Option<MailboxSnapshot>,
    /// Replacement workers that became ready, over every member or worker.
    pub restarts: u64,
    /// Workers that failed, over every member, including a failure that
    /// exhausted the restart limit. For a pool, the worker roles it
    /// permanently gave up on.
    pub failures: u64,
    /// Messages that arrived while a member had no ready worker.
    pub unavailable_rejections: u64,
    /// Children a dynamic supervisor runs now.
    pub active_children: u64,
    /// Calls a pool refused: its queue rejected them, or its mailbox was
    /// full.
    pub pool_rejected: u64,
    /// Calls a pool returned unrun after admitting them.
    pub pool_returned: u64,
    /// The members of a supervisor group, in declaration order.
    pub members: Vec<GroupMemberSnapshot>,
}

/// What an entity family hosts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    any(feature = "remote", feature = "durable"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum EntityFamilyKind {
    /// Actors activated by key on their first message.
    VirtualActors,
    /// Event-sourced aggregates, one serialized actor per ID.
    DurableAggregate,
    /// Entities stored whole, one serialized actor per ID.
    DurableState,
}

/// One family of actors activated on demand.
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(
    any(feature = "remote", feature = "durable"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct EntityFamilySnapshot {
    /// The hosted actor or aggregate type.
    pub name: String,
    /// What the family hosts.
    pub kind: EntityFamilyKind,
    /// Residents active now.
    pub active_residents: usize,
    /// Activations that completed.
    pub activations: usize,
    /// Activations whose state could not be loaded.
    pub hydration_failures: usize,
    /// Activations whose actor could not be launched.
    pub launch_failures: usize,
    /// Activations refused because the family was full.
    pub capacity_refusals: usize,
    /// Idle residents retired to make room for a new one.
    pub evicted_idle: usize,
    /// Residents retired without a clean stop.
    pub forced_retirements: usize,
    /// The most activations that loaded state at once.
    pub peak_hydrations: usize,
}

/// A point-in-time view of everything one application runs.
///
/// Each value is read on its own while the application runs, so two fields
/// of one snapshot can describe slightly different moments. A supervisor's
/// own `restarts`, `failures` and `unavailable_rejections` are never behind
/// the same counts of its members in one snapshot.
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(
    any(feature = "remote", feature = "durable"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct SupervisionTreeSnapshot {
    /// Whether the application was asked to stop.
    pub stop_state: ApplicationStopState,
    /// Every started root actor, in start order.
    pub nodes: Vec<ActorNodeSnapshot>,
    /// Every entity family, in start order.
    pub families: Vec<EntityFamilySnapshot>,
    /// Every projection, sink, saga, job queue and other follower of the store, in start
    /// order.
    #[cfg(feature = "durable")]
    pub followers: Vec<FollowerSnapshot>,
}

/// One task that follows the store beside the actors.
///
/// Under [`StoreFaultEscalation::ReturnErrorOnly`](crate::durable::StoreFaultEscalation) an
/// application goes on after such a task has failed. Only this snapshot, and the report of
/// the shutdown, tell that it did.
#[cfg(feature = "durable")]
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FollowerSnapshot {
    /// The projection, saga, queue or table the task follows for.
    pub name: String,
    /// Why it no longer follows, or `None` while it does.
    pub end: Option<FollowerEndKind>,
}

impl SupervisionTreeSnapshot {
    /// The view of an application that has retired everything.
    pub(super) const fn retired() -> Self {
        Self {
            stop_state: ApplicationStopState::StopRequested,
            nodes: Vec::new(),
            families: Vec::new(),
            #[cfg(feature = "durable")]
            followers: Vec::new(),
        }
    }
}

/// A cloneable, lock-free reader of an application's live [`SupervisionTreeSnapshot`].
///
/// Obtain one from [`OpenApp::supervision_tree_reader`](crate::OpenApp::supervision_tree_reader)
/// or [`RunningApp::supervision_tree_reader`](crate::RunningApp::supervision_tree_reader) and
/// clone it into watchdog actors or local diagnostic endpoints before
/// `RunningApp::run_until_shutdown_signal` or `RunningApp::serve` consumes the application.
///
/// Every reader observes actors, group members, families and followers registered before or
/// after it was cloned, reflects [`ApplicationStopState::StopRequested`] once a
/// [`StopHandle`](crate::StopHandle) requests a stop, and returns an empty retired snapshot
/// once the application shuts down or rolls back.
#[derive(Clone)]
pub struct SupervisionTreeReader {
    registry: Arc<ArcSwapOption<InspectRegistry>>,
    stop_requested: Arc<AtomicBool>,
}

impl SupervisionTreeReader {
    const fn new(
        registry: Arc<ArcSwapOption<InspectRegistry>>,
        stop_requested: Arc<AtomicBool>,
    ) -> Self {
        Self {
            registry,
            stop_requested,
        }
    }

    /// Read every started actor and entity family as one point-in-time
    /// [`SupervisionTreeSnapshot`].
    #[must_use]
    pub fn read(&self) -> SupervisionTreeSnapshot {
        let stop_state = if self.stop_requested.load(Ordering::Acquire) {
            ApplicationStopState::StopRequested
        } else {
            ApplicationStopState::Active
        };
        self.registry
            .load()
            .as_ref()
            .map_or_else(SupervisionTreeSnapshot::retired, |registry| {
                registry.snapshot(stop_state)
            })
    }
}

impl fmt::Debug for SupervisionTreeReader {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SupervisionTreeReader")
            .field("retired", &self.registry.load().is_none())
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub(super) struct InspectableActor {
    pub(super) actor: &'static str,
    pub(super) address: MailAddr,
    pub(super) termination: Observation<Termination<MailAddr>>,
    pub(super) mailbox: MailboxProbe,
    pub(super) node: NodeVitalSigns,
}

impl InspectableActor {
    /// How this root stopped, or `Running` while it has not.
    fn stopped(&self) -> ActorNodeStatus {
        self.termination
            .try_get()
            .map_or(ActorNodeStatus::Running, |outcome| stopped_status(&outcome))
    }

    /// What a root that stopped as `stopped` is reported as: a fixed supervisor that
    /// gave up failed, however its own behavior then stopped.
    fn reported(&self, stopped: ActorNodeStatus) -> ActorNodeStatus {
        match (&self.node, stopped) {
            (NodeVitalSigns::Roster { signs, .. }, stopped)
                if !matches!(stopped, ActorNodeStatus::Running) =>
            {
                match signs.terminal_status.read() {
                    ActorNodeStatus::Running => stopped,
                    terminal => terminal,
                }
            }
            (_, stopped) => stopped,
        }
    }

    /// The status the supervision tree reports for this root.
    pub(super) fn status(&self) -> ActorNodeStatus {
        self.reported(self.stopped())
    }

    fn snapshot(&self) -> ActorNodeSnapshot {
        let status = self.stopped();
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
                node.status = self.reported(status);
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

#[cfg(feature = "durable")]
#[derive(Clone)]
pub(super) struct InspectableFollower {
    pub(super) name: &'static str,
    pub(super) end: FollowerEndSlot,
}

#[cfg(feature = "durable")]
impl InspectableFollower {
    fn snapshot(&self) -> FollowerSnapshot {
        FollowerSnapshot {
            name: self.name.to_owned(),
            end: self.end.get().copied(),
        }
    }
}

#[derive(Clone, Default)]
struct InspectRegistry {
    nodes: Vec<InspectableActor>,
    families: Vec<FamilyNode>,
    #[cfg(feature = "durable")]
    followers: Vec<InspectableFollower>,
}

impl InspectRegistry {
    fn snapshot(&self, stop_state: ApplicationStopState) -> SupervisionTreeSnapshot {
        SupervisionTreeSnapshot {
            stop_state,
            nodes: self.nodes.iter().map(InspectableActor::snapshot).collect(),
            families: self
                .families
                .iter()
                .map(|node| {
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
            #[cfg(feature = "durable")]
            followers: self
                .followers
                .iter()
                .map(InspectableFollower::snapshot)
                .collect(),
        }
    }
}

pub(super) struct InspectPublication {
    registry: Arc<ArcSwapOption<InspectRegistry>>,
}

impl InspectPublication {
    pub(super) fn new() -> Self {
        Self {
            registry: Arc::new(ArcSwapOption::from_pointee(InspectRegistry::default())),
        }
    }

    pub(super) fn reader(&self, stop_requested: &Arc<AtomicBool>) -> SupervisionTreeReader {
        SupervisionTreeReader::new(Arc::clone(&self.registry), Arc::clone(stop_requested))
    }

    pub(super) fn snapshot(&self, stop_state: ApplicationStopState) -> SupervisionTreeSnapshot {
        self.registry
            .load()
            .as_ref()
            .map_or_else(SupervisionTreeSnapshot::retired, |registry| {
                registry.snapshot(stop_state)
            })
    }

    pub(super) fn track(&self, actor: &InspectableActor) {
        self.registry.rcu(|current| {
            current.as_ref().map(|registry| {
                let mut next = InspectRegistry::clone(registry);
                next.nodes.push(actor.clone());
                Arc::new(next)
            })
        });
    }

    pub(super) fn describe_members(&self, group: MailAddr, described: &[MemberNode]) {
        self.registry.rcu(|current| {
            current.as_ref().map(|registry| {
                let mut next = InspectRegistry::clone(registry);
                if let Some(NodeVitalSigns::Roster { members, .. }) = next
                    .nodes
                    .iter_mut()
                    .find(|running| running.address == group)
                    .map(|running| &mut running.node)
                {
                    *members = described.to_vec();
                }
                Arc::new(next)
            })
        });
    }

    pub(super) fn track_family(&self, family: &FamilyNode) {
        self.registry.rcu(|current| {
            current.as_ref().map(|registry| {
                let mut next = InspectRegistry::clone(registry);
                next.families.push(family.clone());
                Arc::new(next)
            })
        });
    }

    #[cfg(feature = "durable")]
    pub(super) fn track_follower(&self, follower: &InspectableFollower) {
        self.registry.rcu(|current| {
            current.as_ref().map(|registry| {
                let mut next = InspectRegistry::clone(registry);
                next.followers.push(follower.clone());
                Arc::new(next)
            })
        });
    }
}

impl Drop for InspectPublication {
    fn drop(&mut self) {
        self.registry.store(None);
    }
}

#[cfg(all(test, any(feature = "remote", feature = "durable")))]
mod tests {
    use core::time::Duration;

    use behavior_actors::supervisor::roster::Strategy;
    use serde_json::{from_value, json, to_value};

    use super::{
        ActorNodeKind, ActorNodeSnapshot, ActorNodeStatus, ApplicationStopState,
        GroupMemberSnapshot, MailboxSnapshot, SupervisionTreeSnapshot,
    };
    #[cfg(feature = "durable")]
    use super::{FollowerEndKind, FollowerSnapshot};
    use crate::address::MailAddr;

    #[test]
    fn a_snapshot_survives_serialization_with_each_address_as_its_number() {
        let snapshot = SupervisionTreeSnapshot {
            stop_state: ApplicationStopState::Active,
            nodes: vec![ActorNodeSnapshot {
                name: String::from("Inventory, Orders"),
                address: MailAddr(7),
                kind: ActorNodeKind::SupervisorGroup {
                    strategy: Strategy::RestForOne,
                    max_restarts: 3,
                    window: Duration::from_secs(60),
                },
                status: ActorNodeStatus::Running,
                mailbox: Some(MailboxSnapshot {
                    depth: 2,
                    capacity: 64,
                    messages_processed: 11,
                }),
                restarts: 1,
                failures: 1,
                unavailable_rejections: 0,
                active_children: 0,
                pool_rejected: 0,
                pool_returned: 0,
                members: vec![GroupMemberSnapshot {
                    role_index: 0,
                    name: String::from("Inventory"),
                    address: MailAddr(u64::MAX),
                    status: ActorNodeStatus::Running,
                    restarts: 1,
                    failures: 1,
                    unavailable_rejections: 0,
                    proxy_mailbox: None,
                }],
            }],
            families: Vec::new(),
            #[cfg(feature = "durable")]
            followers: vec![FollowerSnapshot {
                name: String::from("ledger"),
                end: Some(FollowerEndKind::StoreFault),
            }],
        };

        let encoded = to_value(&snapshot).expect("the snapshot serializes");
        assert_eq!(encoded["nodes"][0]["address"], json!(7));
        assert_eq!(
            encoded["nodes"][0]["members"][0]["address"],
            json!(u64::MAX)
        );
        let decoded: SupervisionTreeSnapshot =
            from_value(encoded).expect("the snapshot deserializes");
        assert_eq!(decoded, snapshot);
    }
}
