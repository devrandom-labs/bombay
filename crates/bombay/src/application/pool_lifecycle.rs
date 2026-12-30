//! Records what each worker pool publishes about its workers.

use std::sync::Arc;

use behavior::{Delivery, InterpreterRequests, MessageProtocol, Recipient, SendEffects};
use behavior_actors::pool::PoolLifecycle;
use behavior_actors::pool::queue::FifoRequests;
use behavior_actors::pool::router::KeyedRequests;

use super::supervision::{LifecycleObservation, SettleLifecycle, SettledSupervisor};
use super::vital_signs::{ObserveLifecycle, PoolVitalSigns};
use crate::address::MailAddr;

/// The lifecycle route every recorded pool is built with.
pub(crate) type WorkerLifecycleRoute = Recipient<MessageProtocol<MailAddr, PoolLifecycle<usize>>>;
/// A pool whose worker lifecycle is recorded into its vital signs.
pub(crate) type RecordedPool<Pool> = SettledSupervisor<Pool, Arc<PoolVitalSigns>>;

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
    Lifecycle,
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
    Observer,
> SettleLifecycle<Observer>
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
        Vec<Delivery<MessageProtocol<MailAddr, Lifecycle>>>,
        Diagnostics,
    >
where
    Lifecycle: Send + 'static,
    Observer: ObserveLifecycle<Lifecycle>,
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
        InterpreterRequests<LifecycleObservation<Lifecycle, Observer>>,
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
        InterpreterRequests<LifecycleObservation<Lifecycle, Observer>>,
        Diagnostics,
    >;

    fn settle_lifecycle(self, observer: &mut Observer) -> Self::Settled {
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
    Lifecycle,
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
    Observer,
> SettleLifecycle<Observer>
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
        Vec<Delivery<MessageProtocol<MailAddr, Lifecycle>>>,
        Diagnostics,
    >
where
    Lifecycle: Send + 'static,
    Observer: ObserveLifecycle<Lifecycle>,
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
        InterpreterRequests<LifecycleObservation<Lifecycle, Observer>>,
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
        InterpreterRequests<LifecycleObservation<Lifecycle, Observer>>,
        Diagnostics,
    >;

    fn settle_lifecycle(self, observer: &mut Observer) -> Self::Settled {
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
fn observed<Lifecycle, Observer>(
    deliveries: Vec<Delivery<MessageProtocol<MailAddr, Lifecycle>>>,
    observer: &mut Observer,
) -> InterpreterRequests<LifecycleObservation<Lifecycle, Observer>>
where
    Lifecycle: Send + 'static,
    Observer: ObserveLifecycle<Lifecycle>,
{
    InterpreterRequests::new(
        deliveries
            .into_iter()
            .map(|delivery| LifecycleObservation::of(delivery.message, observer))
            .collect(),
    )
}
