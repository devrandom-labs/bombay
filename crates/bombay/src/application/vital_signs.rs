//! Lock-free counters a running registration records its lifecycle into.
//!
//! Every counter is one independent statistic: no reader combines two of
//! them into an invariant, so each is written and read on its own. The one
//! ordering kept is that a role's restart is counted before the role takes
//! calls again.

use core::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::collections::BTreeSet;
use std::sync::Arc;

use behavior::{Behavior, BehaviorAddr, EndpointAddress, EstablishedRecipient, Protocol};
use behavior_actors::composition::replies::ReplyRoutes;
use behavior_actors::proxy::StableProxy;
use behavior_actors::supervisor::directory::UnexpectedExit;
use behavior_actors::supervisor::roster::{FixedDiagnostic, FixedLifecycle, FixedLifecycleEvent};
use behavior_actors::worker::{StartupPlan, WorkerSource};
use behavior_actors::{Crash, Exit};
use tokio::sync::broadcast;

use super::actor::LocalTrySendError;
use super::inspect::ActorNodeStatus;
use crate::address::MailAddr;

/// One monotonic event count.
#[derive(Debug, Default)]
pub(crate) struct Tally {
    count: AtomicU64,
}

impl Tally {
    pub(crate) fn record(&self) {
        self.count.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn read(&self) -> u64 {
        self.count.load(Ordering::Acquire)
    }
}

/// How many of something exist now.
#[derive(Debug, Default)]
pub(crate) struct Gauge {
    level: AtomicU64,
}

impl Gauge {
    pub(crate) fn raise(&self) {
        self.level.fetch_add(1, Ordering::AcqRel);
    }

    /// Lower the level, holding at zero when a lowering is observed without
    /// its raising.
    pub(crate) fn lower(&self) {
        let mut level = self.level.load(Ordering::Acquire);
        while let Some(lowered) = level.checked_sub(1) {
            match self.level.compare_exchange_weak(
                level,
                lowered,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(current) => level = current,
            }
        }
    }

    pub(crate) fn read(&self) -> u64 {
        self.level.load(Ordering::Acquire)
    }
}

/// The last lifecycle status a supervisor published for one member.
#[derive(Debug)]
pub(crate) struct StatusCell {
    status: AtomicU8,
}

impl StatusCell {
    const RUNNING: u8 = 0;
    const RETIRED: u8 = 1;
    const STOPPED_NORMAL: u8 = 2;
    const STOPPED_FAILED: u8 = 3;
    const STOPPED_CANCELLED: u8 = 4;

    const fn running() -> Self {
        Self {
            status: AtomicU8::new(Self::RUNNING),
        }
    }

    fn publish(&self, status: ActorNodeStatus) {
        let encoded = match status {
            ActorNodeStatus::Running => Self::RUNNING,
            ActorNodeStatus::Retired => Self::RETIRED,
            ActorNodeStatus::StoppedNormal => Self::STOPPED_NORMAL,
            ActorNodeStatus::StoppedFailed => Self::STOPPED_FAILED,
            ActorNodeStatus::StoppedCancelled => Self::STOPPED_CANCELLED,
        };
        self.status.store(encoded, Ordering::Release);
    }

    pub(crate) fn read(&self) -> ActorNodeStatus {
        match self.status.load(Ordering::Acquire) {
            Self::RETIRED => ActorNodeStatus::Retired,
            Self::STOPPED_NORMAL => ActorNodeStatus::StoppedNormal,
            Self::STOPPED_FAILED => ActorNodeStatus::StoppedFailed,
            Self::STOPPED_CANCELLED => ActorNodeStatus::StoppedCancelled,
            _ => ActorNodeStatus::Running,
        }
    }
}

/// Whether one role takes calls: not from the moment a replacement of its ready
/// worker is built until that replacement is recorded as ready.
#[derive(Debug)]
pub(crate) struct AdmissionCell {
    phase: AtomicU8,
}

impl AdmissionCell {
    /// No worker of the role was recorded as ready yet.
    const UNSTARTED: u8 = 0;
    const SERVING: u8 = 1;
    const RECOVERING: u8 = 2;

    const fn unstarted() -> Self {
        Self {
            phase: AtomicU8::new(Self::UNSTARTED),
        }
    }

    /// A worker of the role was recorded as ready.
    fn serve(&self) {
        self.phase.store(Self::SERVING, Ordering::Release);
    }

    /// A replacement of the role's ready worker is on its way. A role that
    /// still waits for its first worker has no stale one to keep calls from.
    fn recover(&self) {
        let _unstarted_or_recovering_already = self.phase.compare_exchange(
            Self::SERVING,
            Self::RECOVERING,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    fn admits(&self) -> bool {
        self.phase.load(Ordering::Acquire) != Self::RECOVERING
    }
}

/// A call came for a role whose replacement is on its way.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("member {role} of the supervisor is being replaced")]
pub(crate) struct RoleRecovering {
    pub(crate) role: usize,
}

/// The status a terminal outcome leaves an actor in.
pub(crate) const fn stopped_status(outcome: &Result<Exit<MailAddr>, Crash>) -> ActorNodeStatus {
    match outcome {
        Ok(Exit::Normal | Exit::Collected) => ActorNodeStatus::StoppedNormal,
        Err(Crash::Cancelled) => ActorNodeStatus::StoppedCancelled,
        Ok(Exit::LinkDied(_) | Exit::SupervisionFailed(_)) | Err(_) => {
            ActorNodeStatus::StoppedFailed
        }
    }
}

/// What a fixed supervisor published about one of its roles.
#[derive(Debug)]
pub(crate) struct RoleVitalSigns {
    pub(crate) restarts: Tally,
    pub(crate) failures: Tally,
    pub(crate) unavailable_rejections: Tally,
    pub(crate) status: StatusCell,
    admission: AdmissionCell,
}

impl RoleVitalSigns {
    fn new() -> Self {
        Self {
            restarts: Tally::default(),
            failures: Tally::default(),
            unavailable_rejections: Tally::default(),
            status: StatusCell::running(),
            admission: AdmissionCell::unstarted(),
        }
    }

    pub(crate) fn admits(&self) -> bool {
        self.admission.admits()
    }
}

/// What a fixed supervisor published: one count across every role, and the
/// same count for each role in role order.
#[derive(Debug)]
pub(crate) struct RosterVitalSigns {
    pub(crate) restarts: Tally,
    pub(crate) failures: Tally,
    pub(crate) unavailable_rejections: Tally,
    pub(crate) terminal_status: StatusCell,
    roles: Box<[RoleVitalSigns]>,
}

impl RosterVitalSigns {
    pub(crate) fn of(roles: usize) -> Arc<Self> {
        Arc::new(Self {
            restarts: Tally::default(),
            failures: Tally::default(),
            unavailable_rejections: Tally::default(),
            terminal_status: StatusCell::running(),
            roles: (0..roles).map(|_role| RoleVitalSigns::new()).collect(),
        })
    }

    pub(crate) fn roles(&self) -> &[RoleVitalSigns] {
        &self.roles
    }

    /// Keep calls from `role` until its replacement is recorded as ready.
    ///
    /// The supervisor replaces the members of one recovery one after another,
    /// so a member that waits its turn still runs the worker its peers'
    /// replacements must not reach.
    pub(crate) fn recovering(&self, role: usize) {
        if let Some(signs) = self.roles.get(role) {
            signs.admission.recover();
        }
    }

    /// Admit one call for `role`, or count it as one that arrived while the
    /// role had no ready worker.
    pub(crate) fn admit(&self, role: usize) -> Result<(), RoleRecovering> {
        let Some(signs) = self.roles.get(role) else {
            return Ok(());
        };
        if signs.admission.admits() {
            return Ok(());
        }
        self.unavailable_rejections.record();
        signs.unavailable_rejections.record();
        Err(RoleRecovering { role })
    }
}

/// Derives, inside its supervisor's transition, what each published
/// lifecycle message changes, and records that change outside every
/// transition before the message is disposed.
pub(crate) trait ObserveLifecycle<Message>: Send + 'static {
    /// What one message changes.
    type Observation: Send + 'static;

    /// Derive what `message` changes. Runs in the transition: it reads and
    /// updates only the observer's own state.
    fn observe(&mut self, message: &Message) -> Self::Observation;

    /// Record one change. Runs outside every transition.
    fn record(observation: Self::Observation);
}

/// Pure pre-transition input observer for [`SettledSupervisor`](super::supervision::SettledSupervisor).
pub(crate) trait ObserveSupervisorEvent<Event> {
    fn before_transition(&mut self, _event: &Event) {}
}

/// Records nothing.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Unobserved;

impl<Message> ObserveLifecycle<Message> for Unobserved {
    type Observation = ();

    fn observe(&mut self, _message: &Message) {}

    fn record(_unobserved: ()) {}
}

/// What one fixed-supervisor lifecycle message changes about its role.
pub(crate) enum RoleChange {
    Started,
    Restarted,
    /// The worker stopped; `Some` when the role will not be recovered.
    Stopped {
        outcome: ActorNodeStatus,
        terminal: Option<ActorNodeStatus>,
    },
    Unavailable,
    Retired,
}

/// One role's change and where it is recorded.
pub(crate) struct RoleObservation {
    signs: Arc<RosterVitalSigns>,
    role: usize,
    change: RoleChange,
}

impl<Event> ObserveSupervisorEvent<Event> for Arc<RosterVitalSigns> {}

impl<Worker, Plan> ObserveLifecycle<FixedLifecycle<usize, Worker, Plan>> for Arc<RosterVitalSigns>
where
    Worker: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    type Observation = RoleObservation;

    fn observe(&mut self, message: &FixedLifecycle<usize, Worker, Plan>) -> RoleObservation {
        let (role, change) = match message.event() {
            FixedLifecycleEvent::Started { role, .. } => (role, RoleChange::Started),
            FixedLifecycleEvent::Restarted { role, .. } => (role, RoleChange::Restarted),
            FixedLifecycleEvent::WorkerStoppedIneligible { role, stopped } => {
                let outcome = stopped_status(&stopped.outcome);
                let terminal = Some(stopped_status(&stopped.outcome));
                (role, RoleChange::Stopped { outcome, terminal })
            }
            FixedLifecycleEvent::WorkerStoppedAfterAdmission { role, stopped, .. } => {
                let outcome = stopped_status(&stopped.outcome);
                (
                    role,
                    RoleChange::Stopped {
                        outcome,
                        terminal: None,
                    },
                )
            }
            FixedLifecycleEvent::Unavailable { role, .. } => (role, RoleChange::Unavailable),
            FixedLifecycleEvent::MemberRetired { role } => (role, RoleChange::Retired),
        };
        RoleObservation {
            signs: Arc::clone(self),
            role: *role,
            change,
        }
    }

    fn record(observation: RoleObservation) {
        let roster = &observation.signs;
        let Some(signs) = roster.roles.get(observation.role) else {
            return;
        };
        match observation.change {
            RoleChange::Started => {
                signs.status.publish(ActorNodeStatus::Running);
                signs.admission.serve();
            }
            RoleChange::Restarted => {
                roster.restarts.record();
                signs.restarts.record();
                signs.status.publish(ActorNodeStatus::Running);
                // Last: whoever is answered by the replacement was admitted
                // after its restart was counted.
                signs.admission.serve();
            }
            RoleChange::Stopped { outcome, terminal } => {
                if matches!(outcome, ActorNodeStatus::StoppedFailed) {
                    roster.failures.record();
                    signs.failures.record();
                }
                if let Some(status) = terminal {
                    signs.status.publish(status);
                }
            }
            RoleChange::Unavailable => {
                roster.unavailable_rejections.record();
                signs.unavailable_rejections.record();
            }
            RoleChange::Retired => signs.status.publish(ActorNodeStatus::Retired),
        }
    }
}

/// What one fixed-supervisor diagnostic changes about its supervisor and role.
pub(crate) enum DiagnosticChange {
    RecoveryDenied {
        role: usize,
        outcome: ActorNodeStatus,
    },
    TerminalFailure {
        role: usize,
    },
    SupervisorFailure,
    Unrecorded,
}

/// One fixed-supervisor diagnostic change and where it is recorded.
pub(crate) struct DiagnosticObservation {
    signs: Arc<RosterVitalSigns>,
    change: DiagnosticChange,
}

impl<Worker, Plan, Source, StatusReplies, CapabilityReplies>
    ObserveLifecycle<FixedDiagnostic<usize, Worker, Plan, Source, StatusReplies, CapabilityReplies>>
    for Arc<RosterVitalSigns>
where
    Worker: Behavior<Protocol: Protocol<Addr = MailAddr>> + Send,
    Plan: StartupPlan,
    Source: WorkerSource<usize, Worker, Plan>,
    StatusReplies: ReplyRoutes,
    CapabilityReplies: ReplyRoutes,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
    EstablishedRecipient<Worker::Protocol>: Send,
{
    type Observation = DiagnosticObservation;

    fn observe(
        &mut self,
        message: &FixedDiagnostic<usize, Worker, Plan, Source, StatusReplies, CapabilityReplies>,
    ) -> DiagnosticObservation {
        let change = match message {
            FixedDiagnostic::RecoveryDenied(denied) => DiagnosticChange::RecoveryDenied {
                role: *denied.role(),
                outcome: stopped_status(&denied.stopped().outcome),
            },
            FixedDiagnostic::ProxyOutcomeFailed(failed) => DiagnosticChange::TerminalFailure {
                role: *failed.role(),
            },
            FixedDiagnostic::ProxyInputRejected(failed) => DiagnosticChange::TerminalFailure {
                role: *failed.role(),
            },
            FixedDiagnostic::WorkerPreparationFailed(failed) => DiagnosticChange::TerminalFailure {
                role: *failed.role(),
            },
            FixedDiagnostic::RestartScheduleFailed(failed) => DiagnosticChange::TerminalFailure {
                role: *failed.role(),
            },
            FixedDiagnostic::UnexpectedInput { .. } => DiagnosticChange::SupervisorFailure,
            FixedDiagnostic::WorkerUnavailable(_) => DiagnosticChange::Unrecorded,
        };
        DiagnosticObservation {
            signs: Arc::clone(self),
            change,
        }
    }

    fn record(observation: DiagnosticObservation) {
        let roster = &observation.signs;
        match observation.change {
            DiagnosticChange::RecoveryDenied { role, outcome } => {
                if matches!(outcome, ActorNodeStatus::StoppedFailed) {
                    roster.failures.record();
                }
                roster
                    .terminal_status
                    .publish(ActorNodeStatus::StoppedFailed);
                if let Some(signs) = roster.roles.get(role) {
                    if matches!(outcome, ActorNodeStatus::StoppedFailed) {
                        signs.failures.record();
                    }
                    signs.status.publish(outcome);
                }
            }
            DiagnosticChange::TerminalFailure { role } => {
                roster
                    .terminal_status
                    .publish(ActorNodeStatus::StoppedFailed);
                if let Some(signs) = roster.roles.get(role) {
                    signs.status.publish(ActorNodeStatus::StoppedFailed);
                }
            }
            DiagnosticChange::SupervisorFailure => {
                roster
                    .terminal_status
                    .publish(ActorNodeStatus::StoppedFailed);
            }
            DiagnosticChange::Unrecorded => {}
        }
    }
}

/// Pure per-key recovery ledger for [`DynamicSupervisor`](behavior_actors::supervisor::directory::DynamicSupervisor).
pub(crate) struct DynamicRecoveryLedger<Key> {
    unrecovered_keys: BTreeSet<Key>,
}

impl<Key: Clone + Ord> DynamicRecoveryLedger<Key> {
    pub(crate) const fn new() -> Self {
        Self {
            unrecovered_keys: BTreeSet::new(),
        }
    }

    pub(crate) fn clear_key(&mut self, key: &Key) -> Option<u64> {
        self.unrecovered_keys
            .remove(key)
            .then_some(self.unrecovered_keys.len() as u64)
    }

    pub(crate) fn worker_stopped(
        &mut self,
        key: &Key,
        disposition: UnexpectedExit,
    ) -> (DynamicChange, Option<u64>) {
        match disposition {
            UnexpectedExit::KeepEmpty => {
                let updated = self
                    .unrecovered_keys
                    .insert(key.clone())
                    .then_some(self.unrecovered_keys.len() as u64);
                (DynamicChange::ChildFailed, updated)
            }
            UnexpectedExit::Retire => (DynamicChange::ChildFailedPermanently, None),
        }
    }
}

/// What a worker pool published about its workers and refused about its
/// calls.
#[derive(Debug, Default)]
pub(crate) struct PoolVitalSigns {
    /// Replacement workers that became ready.
    pub(crate) restarts: Tally,
    /// Worker roles the pool permanently gave up on.
    pub(crate) retired_roles: Tally,
    /// Failed worker stops whose replacement has not yet finished startup.
    pub(crate) unrecovered_stops: AtomicU64,
    /// Calls the pool refused: its queue rejected them, or its mailbox was
    /// full.
    pub(crate) rejected: Tally,
    /// Calls the pool returned unrun after admitting them.
    pub(crate) returned: Tally,
}

impl PoolVitalSigns {
    /// Count a call the pool's full mailbox refused.
    pub(crate) fn count_full<Call>(&self, refused: &LocalTrySendError<Call>) {
        if matches!(refused, LocalTrySendError::Full(_)) {
            self.rejected.record();
        }
    }
}

/// What a dynamic supervisor published about its children.
#[derive(Debug, Default)]
pub(crate) struct DynamicVitalSigns {
    pub(crate) active_children: Gauge,
    pub(crate) restarts: Tally,
    pub(crate) failures: Tally,
    pub(crate) unrecovered_keys: AtomicU64,
    pub(crate) permanently_unrecovered: Tally,
}

/// What one dynamic-supervisor lifecycle message changes.
pub(crate) enum DynamicChange {
    ChildStarted,
    ChildRestarted,
    ChildFailed,
    ChildFailedPermanently,
    ChildRetired,
    UnrecoveredChildRetired,
    Unrecorded,
}

/// One dynamic-supervisor change, where it is recorded, and what the callers waiting for a
/// child are told.
pub(crate) struct DynamicObservation<News> {
    pub(crate) signs: Arc<DynamicVitalSigns>,
    pub(crate) change: DynamicChange,
    pub(crate) unrecovered_keys: Option<u64>,
    pub(crate) news: Option<News>,
    pub(crate) audience: broadcast::Sender<News>,
}

impl<News> DynamicObservation<News> {
    pub(crate) fn record(self) {
        // Refused only when nobody waits, and then nobody has to know.
        if let Some(news) = self.news {
            drop(self.audience.send(news));
        }
        if let Some(count) = self.unrecovered_keys {
            self.signs.unrecovered_keys.store(count, Ordering::Release);
        }
        match self.change {
            DynamicChange::ChildStarted => self.signs.active_children.raise(),
            DynamicChange::ChildRestarted => self.signs.restarts.record(),
            DynamicChange::ChildFailed => self.signs.failures.record(),
            DynamicChange::ChildFailedPermanently => {
                self.signs.failures.record();
                self.signs.permanently_unrecovered.record();
            }
            DynamicChange::ChildRetired => self.signs.active_children.lower(),
            DynamicChange::UnrecoveredChildRetired => {
                self.signs.active_children.lower();
                self.signs.permanently_unrecovered.record();
            }
            DynamicChange::Unrecorded => {}
        }
    }
}
