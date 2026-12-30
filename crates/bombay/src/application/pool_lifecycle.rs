//! Records what each worker pool publishes about its workers.

use core::sync::atomic::Ordering;
use std::sync::Arc;

use behavior::{
    Behavior, BehaviorAddr, Delivery, EndpointAddress, InterpreterRequests, MessageProtocol,
    Protocol, Recipient, SendEffects,
};
use behavior_actors::composition::replies::ReplyRoutes;
use behavior_actors::pool::queue::{FifoEvent, FifoRequests};
use behavior_actors::pool::router::{KeyedEvent, KeyedRequests};
use behavior_actors::pool::{Assignment, PoolLifecycle, PoolLifecycleEvent};
use behavior_actors::worker::StartupPlan;

use super::inspect::ActorNodeStatus;
use super::supervision::{LifecycleObservation, SettleLifecycle, SettledSupervisor};
use super::vital_signs::{
    ObserveLifecycle, ObserveSupervisorEvent, PoolVitalSigns, stopped_status,
};
use crate::address::MailAddr;

/// The lifecycle route every recorded pool is built with.
pub(crate) type WorkerLifecycleRoute = Recipient<MessageProtocol<MailAddr, PoolLifecycle<usize>>>;
/// A pool whose worker lifecycle is recorded into its vital signs.
pub(crate) type RecordedPool<Pool> = SettledSupervisor<Pool, PoolObserver>;

/// Pure per-pool state tracking failed worker stops whose replacement has not yet finished startup.
pub(crate) struct PoolObserver {
    signs: Arc<PoolVitalSigns>,
    unrecovered_stops: u64,
    dirty_unrecovered: Option<u64>,
}

impl PoolObserver {
    pub(crate) const fn new(signs: Arc<PoolVitalSigns>) -> Self {
        Self {
            signs,
            unrecovered_stops: 0,
            dirty_unrecovered: None,
        }
    }

    fn note_stop_failure(&mut self) {
        self.unrecovered_stops += 1;
        self.dirty_unrecovered = Some(self.unrecovered_stops);
    }

    fn flush(&mut self) -> Option<PoolObservation> {
        self.dirty_unrecovered
            .take()
            .map(|unrecovered_stops| PoolObservation {
                signs: Arc::clone(&self.signs),
                change: PoolChange::Unrecorded,
                unrecovered_stops: Some(unrecovered_stops),
            })
    }
}

impl<Role, W, P, Job, WorkerResult, PreparationStart, PreparationReturn, Replies: ReplyRoutes>
    ObserveSupervisorEvent<
        FifoEvent<Role, W, P, Job, WorkerResult, PreparationStart, PreparationReturn, Replies>,
    > for PoolObserver
where
    W: Behavior<Protocol: Protocol<Addr = MailAddr, Msg = Assignment<Job>>>,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    fn before_transition(
        &mut self,
        event: &FifoEvent<
            Role,
            W,
            P,
            Job,
            WorkerResult,
            PreparationStart,
            PreparationReturn,
            Replies,
        >,
    ) {
        if let FifoEvent::WorkerStopped(stopped) = event
            && matches!(
                stopped_status(&stopped.outcome),
                ActorNodeStatus::StoppedFailed
            )
        {
            self.note_stop_failure();
        }
    }
}

impl<Role, W, P, Key, Job, WorkerResult, PreparationStart, PreparationReturn>
    ObserveSupervisorEvent<
        KeyedEvent<Role, W, P, Key, Job, WorkerResult, PreparationStart, PreparationReturn>,
    > for PoolObserver
where
    W: Behavior<Protocol: Protocol<Addr = MailAddr, Msg = Assignment<Job>>>,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    fn before_transition(
        &mut self,
        event: &KeyedEvent<Role, W, P, Key, Job, WorkerResult, PreparationStart, PreparationReturn>,
    ) {
        if let KeyedEvent::WorkerStopped(stopped) = event
            && matches!(
                stopped_status(&stopped.outcome),
                ActorNodeStatus::StoppedFailed
            )
        {
            self.note_stop_failure();
        }
    }
}

enum PoolChange {
    Restarted,
    RoleRetired,
    Unrecorded,
}

pub(crate) struct PoolObservation {
    signs: Arc<PoolVitalSigns>,
    change: PoolChange,
    unrecovered_stops: Option<u64>,
}

impl ObserveLifecycle<PoolLifecycle<usize>> for PoolObserver {
    type Observation = PoolObservation;

    fn observe(&mut self, message: &PoolLifecycle<usize>) -> PoolObservation {
        let change = match message.event() {
            PoolLifecycleEvent::Restarted { .. } => {
                if let Some(next) = self.unrecovered_stops.checked_sub(1) {
                    self.unrecovered_stops = next;
                    self.dirty_unrecovered = Some(next);
                }
                PoolChange::Restarted
            }
            PoolLifecycleEvent::RoleRetired { .. } => PoolChange::RoleRetired,
            PoolLifecycleEvent::RestartAdmitted { .. }
            | PoolLifecycleEvent::BindingEvicted { .. } => PoolChange::Unrecorded,
        };
        PoolObservation {
            signs: Arc::clone(&self.signs),
            change,
            unrecovered_stops: self.dirty_unrecovered.take(),
        }
    }

    fn record(observation: PoolObservation) {
        if let Some(count) = observation.unrecovered_stops {
            observation
                .signs
                .unrecovered_stops
                .store(count, Ordering::Release);
        }
        match observation.change {
            PoolChange::Restarted => observation.signs.restarts.record(),
            PoolChange::RoleRetired => observation.signs.retired_roles.record(),
            PoolChange::Unrecorded => {}
        }
    }
}

/// The route a recorded pool publishes its lifecycle through.
///
/// `PoolLifecycleRoute` is sealed and has no unrouted sink;
/// [`SettledSupervisor`] replaces this logical-delivery lane with a local
/// [`LifecycleObservation`] before any delivery to
/// `MailAddr::APPLICATION_ROOT` occurs.
pub(crate) fn unrouted_worker_lifecycle() -> WorkerLifecycleRoute {
    Recipient::global(MailAddr::APPLICATION_ROOT)
}

impl<
    WorkerObservations,
    WorkerInitializations,
    WorkerStartups,
    CustomerOutcomes,
    CancelReplies,
    WorkerAssignments,
    WorkerPreparations,
    RestartSchedules,
    WorkerShutdowns,
    Diagnostics,
> SettleLifecycle<PoolObserver>
    for FifoRequests<
        WorkerObservations,
        WorkerInitializations,
        WorkerStartups,
        CustomerOutcomes,
        CancelReplies,
        WorkerAssignments,
        WorkerPreparations,
        RestartSchedules,
        WorkerShutdowns,
        Vec<Delivery<MessageProtocol<MailAddr, PoolLifecycle<usize>>>>,
        Diagnostics,
    >
where
    FifoRequests<
        WorkerObservations,
        WorkerInitializations,
        WorkerStartups,
        CustomerOutcomes,
        CancelReplies,
        WorkerAssignments,
        WorkerPreparations,
        RestartSchedules,
        WorkerShutdowns,
        InterpreterRequests<LifecycleObservation<PoolLifecycle<usize>, PoolObserver>>,
        Diagnostics,
    >: SendEffects,
{
    type Settled = FifoRequests<
        WorkerObservations,
        WorkerInitializations,
        WorkerStartups,
        CustomerOutcomes,
        CancelReplies,
        WorkerAssignments,
        WorkerPreparations,
        RestartSchedules,
        WorkerShutdowns,
        InterpreterRequests<LifecycleObservation<PoolLifecycle<usize>, PoolObserver>>,
        Diagnostics,
    >;

    fn settle_lifecycle(self, observer: &mut PoolObserver) -> Self::Settled {
        FifoRequests {
            worker_observations: self.worker_observations,
            worker_initializations: self.worker_initializations,
            worker_startups: self.worker_startups,
            customer_outcomes: self.customer_outcomes,
            cancel_replies: self.cancel_replies,
            worker_assignments: self.worker_assignments,
            worker_preparations: self.worker_preparations,
            restart_schedules: self.restart_schedules,
            worker_shutdowns: self.worker_shutdowns,
            lifecycle: observed(self.lifecycle, observer),
            diagnostics: self.diagnostics,
        }
    }
}

impl<
    WorkerObservations,
    WorkerInitializations,
    WorkerStartups,
    CustomerOutcomes,
    BindingReplies,
    WorkerAssignments,
    WorkerPreparations,
    RestartSchedules,
    WorkerShutdowns,
    Diagnostics,
> SettleLifecycle<PoolObserver>
    for KeyedRequests<
        WorkerObservations,
        WorkerInitializations,
        WorkerStartups,
        CustomerOutcomes,
        BindingReplies,
        WorkerAssignments,
        WorkerPreparations,
        RestartSchedules,
        WorkerShutdowns,
        Vec<Delivery<MessageProtocol<MailAddr, PoolLifecycle<usize>>>>,
        Diagnostics,
    >
where
    KeyedRequests<
        WorkerObservations,
        WorkerInitializations,
        WorkerStartups,
        CustomerOutcomes,
        BindingReplies,
        WorkerAssignments,
        WorkerPreparations,
        RestartSchedules,
        WorkerShutdowns,
        InterpreterRequests<LifecycleObservation<PoolLifecycle<usize>, PoolObserver>>,
        Diagnostics,
    >: SendEffects,
{
    type Settled = KeyedRequests<
        WorkerObservations,
        WorkerInitializations,
        WorkerStartups,
        CustomerOutcomes,
        BindingReplies,
        WorkerAssignments,
        WorkerPreparations,
        RestartSchedules,
        WorkerShutdowns,
        InterpreterRequests<LifecycleObservation<PoolLifecycle<usize>, PoolObserver>>,
        Diagnostics,
    >;

    fn settle_lifecycle(self, observer: &mut PoolObserver) -> Self::Settled {
        KeyedRequests {
            worker_observations: self.worker_observations,
            worker_initializations: self.worker_initializations,
            worker_startups: self.worker_startups,
            customer_outcomes: self.customer_outcomes,
            binding_replies: self.binding_replies,
            worker_assignments: self.worker_assignments,
            worker_preparations: self.worker_preparations,
            restart_schedules: self.restart_schedules,
            worker_shutdowns: self.worker_shutdowns,
            lifecycle: observed(self.lifecycle, observer),
            diagnostics: self.diagnostics,
        }
    }
}

/// Turn each lifecycle delivery into the observation recorded in its place.
fn observed(
    deliveries: Vec<Delivery<MessageProtocol<MailAddr, PoolLifecycle<usize>>>>,
    observer: &mut PoolObserver,
) -> InterpreterRequests<LifecycleObservation<PoolLifecycle<usize>, PoolObserver>> {
    let mut observations: Vec<_> = deliveries
        .into_iter()
        .map(|delivery| LifecycleObservation::of(delivery.message, observer))
        .collect();
    if let Some(flushed) = observer.flush() {
        observations.push(LifecycleObservation::recorded(flushed));
    }
    InterpreterRequests::new(observations)
}
